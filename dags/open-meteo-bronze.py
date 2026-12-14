"""
DAG: bronze_open_meteo
Capa BRONZE de nuestro pipeline medallion.

Paso 1 (extract_data_from_api): trae el clima actual de varias ciudades
desde Open-Meteo y guarda UN archivo Parquet por corrida, con la respuesta
de la API intacta (como texto JSON) más la metadata de ingesta.

Paso 2 (load_to_redshift): carga en Redshift los archivos de Bronze que todavía
no estén en la tabla raw. Lee Parquet (formato actual) y JSON (histórico).

Reglas de oro de Bronze:
  1. No se modifica el dato original (el payload se guarda tal cual llegó).
  2. Se agrega metadata de ingesta (cuándo, de dónde, con qué parámetros).
  3. Solo se agregan datos nuevos, nunca se pisan los anteriores.

Idempotencia de la extracción:
  - El archivo tiene un nombre FIJO por corrida (derivado del run_id). Si Airflow
    reintenta la tarea, el reintento SOBRESCRIBE el archivo en vez de crear otro.
  - Se escribe todo o nada: primero se piden las 4 ciudades a la API y recién
    al final se escribe el archivo, de forma atómica (archivo temporal + rename).
    Un fallo a mitad de camino no deja archivos incompletos ni corruptos.
"""

import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from airflow.sdk import Asset, dag, get_current_context, task

# Asset: representa "la tabla raw en Redshift". Cuando load_to_redshift termina
# bien, Airflow registra que este Asset se actualizó, y eso dispara el DAG de dbt.
RAW_OPEN_METEO_ASSET = Asset("redshift_raw_open_meteo")


# ----------------------------------------------------------------------
# Configuración: API
# ----------------------------------------------------------------------
API_URL = "https://api.open-meteo.com/v1/forecast"

CURRENT_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
]

CITIES = {
    "buenos_aires": {"latitude": -34.61, "longitude": -58.38},
    "cordoba": {"latitude": -31.42, "longitude": -64.18},
    "rosario": {"latitude": -32.95, "longitude": -60.65},
    "mendoza": {"latitude": -32.89, "longitude": -68.83},
}

AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME", os.path.expanduser("~/airflow"))
BRONZE_ROOT = Path(os.environ.get("BRONZE_PATH", f"{AIRFLOW_HOME}/data/bronze"))
BRONZE_DIR = BRONZE_ROOT / "open_meteo"

# ----------------------------------------------------------------------
# Configuración: Redshift
# ----------------------------------------------------------------------
# Id de la Connection creada en la UI de Airflow (Admin -> Connections).
# La contraseña vive ahí, NUNCA en el código.
REDSHIFT_CONN_ID = "redshift_pda"
REDSHIFT_SCHEMA = "2026_ranfis_romero_schema"
# Comillas dobles obligatorias: el schema empieza con un número
RAW_TABLE = f'"{REDSHIFT_SCHEMA}".raw_open_meteo'


# ----------------------------------------------------------------------
# Funciones auxiliares (fuera del DAG: se pueden probar por separado)
# ----------------------------------------------------------------------
def safe_file_name(text: str) -> str:
    """
    Convierte un run_id en un nombre de archivo válido.
    Ej: 'scheduled__2026-12-13T21:00:00+00:00' -> 'scheduled__2026-12-13T21_00_00_00_00'
    (Windows no permite ':' ni '+' en nombres de archivo, y la carpeta está montada desde Windows.)
    """
    return re.sub(r"[^A-Za-z0-9_-]+", "_", text).strip("_")


def parquet_schema():
    """Esquema EXPLÍCITO del archivo Bronze: tipos fijos, sin que nadie tenga que adivinar."""
    import pyarrow as pa

    return pa.schema([
        ("source", pa.string()),
        ("endpoint", pa.string()),
        ("request_params", pa.string()),            # JSON como texto
        ("city", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
        ("http_status", pa.int32()),
        ("payload_json", pa.string()),              # respuesta de la API, intacta
    ])


def write_parquet_atomic(records: list[dict], path: Path) -> None:
    """
    Escribe el Parquet de forma atómica: primero a un archivo temporal y después
    lo renombra. os.replace es atómico en el mismo disco: quien lea la carpeta
    ve el archivo anterior o el nuevo completo, nunca uno a medio escribir.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(path.name + ".tmp")   # no termina en .parquet: el cargador lo ignora
    table = pa.Table.from_pylist(records, schema=parquet_schema())
    pq.write_table(table, tmp_path)
    os.replace(tmp_path, path)


def to_utc_text(value) -> str:
    """Fecha (texto ISO o datetime) -> texto UTC sin zona, que es lo que espera TIMESTAMP de Redshift."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def rows_from_bronze_file(path: Path, source_file: str) -> list[tuple]:
    """
    Lee un archivo de Bronze y devuelve filas (city, ingested_at, source_file, payload).
    Soporta los DOS formatos: Parquet (actual) y JSON (histórico).
    Esto es compatibilidad hacia atrás: no hace falta migrar los archivos viejos.
    """
    if path.suffix == ".parquet":
        import pyarrow.parquet as pq

        return [
            (r["city"], to_utc_text(r["ingested_at"]), source_file, r["payload_json"])
            for r in pq.read_table(path).to_pylist()
        ]

    # Formato histórico: un JSON por ciudad con _metadata + payload
    try:
        record = json.loads(path.read_text())
    except json.JSONDecodeError as e:
        # Error con nombre y apellido: decimos QUÉ archivo está roto
        raise ValueError(f"Archivo JSON inválido: {path} -> {e}") from e
    meta = record["_metadata"]
    return [(meta["city"], to_utc_text(meta["ingested_at"]), source_file,
             json.dumps(record["payload"]))]


# ----------------------------------------------------------------------
# DAG
# ----------------------------------------------------------------------
@dag(
    dag_id="bronze_open_meteo",
    description="Ingesta cruda de clima actual desde Open-Meteo (capa Bronze)",
    schedule="@hourly",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["bronze", "open-meteo", "aprendizaje"],
)
def bronze_open_meteo():

    @task
    def extract_data_from_api() -> str:
        """Pide las 4 ciudades a la API y guarda UN Parquet con nombre fijo por corrida."""
        context = get_current_context()
        dag_run = context["dag_run"]

        # 1. Pedir TODAS las ciudades primero (en memoria).
        #    Si una falla, la tarea falla sin haber escrito nada.
        records = []
        for city, coords in CITIES.items():
            params = {**coords, "current": ",".join(CURRENT_VARS), "timezone": "UTC"}

            response = requests.get(API_URL, params=params, timeout=30)
            response.raise_for_status()
            response.json()   # valida que sea JSON; si no, falla acá y no en la carga

            records.append({
                "source": "open-meteo",
                "endpoint": API_URL,
                "request_params": json.dumps(params),
                "city": city,
                "ingested_at": datetime.now(timezone.utc),
                "http_status": response.status_code,
                "payload_json": response.text,       # el texto EXACTO que devolvió la API
            })

        # 2. Ruta DETERMINÍSTICA: depende de la corrida, no del reloj.
        #    - Partición: fecha programada de la corrida (run_after), no "ahora".
        #      Así un reintento después de medianoche cae en la MISMA carpeta.
        #    - Nombre: derivado del run_id. Un reintento sobrescribe el mismo archivo.
        partition = BRONZE_DIR / f"ingest_date={dag_run.run_after:%Y-%m-%d}"
        file_path = partition / f"run_{safe_file_name(dag_run.run_id)}.parquet"

        # 3. Escribir todo junto y de forma atómica
        write_parquet_atomic(records, file_path)
        print(f"Guardado: {file_path} ({len(records)} ciudades)")
        return str(file_path)

    @task(outlets=[RAW_OPEN_METEO_ASSET])
    def load_to_redshift() -> int:
        """
        Carga incremental e idempotente:
          - Pregunta a Redshift qué archivos ya están cargados (columna source_file).
          - Inserta SOLO los que faltan (Parquet nuevos y JSON históricos).
        Si la tarea se reintenta, no duplica nada.
        """
        # Imports dentro de la tarea: solo se cargan cuando la tarea corre.
        # Hook nativo de Redshift (proveedor Amazon), usa el driver redshift_connector
        from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

        hook = RedshiftSQLHook(redshift_conn_id=REDSHIFT_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        try:
            # 1. ¿Qué archivos ya cargamos antes?
            cur.execute(f"SELECT DISTINCT source_file FROM {RAW_TABLE}")
            already_loaded = {row[0] for row in cur.fetchall()}

            # 2. Recorrer Bronze (los dos formatos) y quedarnos con lo nuevo
            bronze_files = sorted(
                list(BRONZE_DIR.rglob("*.parquet")) + list(BRONZE_DIR.rglob("*.json"))
            )
            rows = []
            new_files = 0
            for path in bronze_files:
                # Ruta relativa: identifica al archivo sin depender de la máquina
                source_file = path.relative_to(BRONZE_ROOT).as_posix()
                if source_file in already_loaded:
                    continue
                rows.extend(rows_from_bronze_file(path, source_file))
                new_files += 1

            if not rows:
                print("No hay archivos nuevos para cargar.")
                return 0

            # 3. Insertar en bloques de 200 filas con un INSERT multi-fila.
            #    (En Redshift, un INSERT por fila es muy lento: conviene agrupar.)
            #    JSON_PARSE convierte el texto JSON en tipo SUPER.
            batch_size = 200
            row_template = "(%s, %s, %s, JSON_PARSE(%s))"

            for start in range(0, len(rows), batch_size):
                batch = rows[start:start + batch_size]
                placeholders = ", ".join([row_template] * len(batch))
                params = [value for row in batch for value in row]  # aplanar
                cur.execute(
                    f"INSERT INTO {RAW_TABLE} (city, ingested_at, source_file, payload) "
                    f"VALUES {placeholders}",
                    params,
                )

            # 4. Todo o nada: si algo falló antes, no se confirma ningún insert
            conn.commit()
            print(f"Cargadas {len(rows)} filas de {new_files} archivos nuevos en {RAW_TABLE}")
            return len(rows)

        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()

    # Orden de ejecución: primero extraer, después cargar
    extract_data_from_api() >> load_to_redshift()


bronze_open_meteo()