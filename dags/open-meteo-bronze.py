"""
DAG: bronze_open_meteo
Capa BRONZE de nuestro pipeline medallion.

Paso 1 (extract_data_from_api): trae el clima actual de varias ciudades
desde Open-Meteo y guarda la respuesta TAL CUAL llega en archivos JSON.

Paso 2 (load_to_redshift): carga en Redshift los archivos JSON que todavía
no estén en la tabla raw, para que dbt pueda transformarlos (Silver).

Reglas de oro de Bronze:
  1. No se modifica el dato original.
  2. Se agrega metadata de ingesta (cuándo, de dónde, con qué parámetros).
  3. Solo se agregan datos nuevos, nunca se pisan los anteriores.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from airflow.sdk import Asset, dag, task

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
    def extract_data_from_api() -> list[str]:
        """Llama a la API por cada ciudad y guarda el JSON crudo en Bronze."""
        ingested_at = datetime.now(timezone.utc)
        saved_files = []

        for city, coords in CITIES.items():
            params = {**coords, "current": ",".join(CURRENT_VARS), "timezone": "UTC"}

            response = requests.get(API_URL, params=params, timeout=30)
            response.raise_for_status()

            record = {
                "_metadata": {
                    "source": "open-meteo",
                    "endpoint": API_URL,
                    "request_params": params,
                    "city": city,
                    "ingested_at": ingested_at.isoformat(),
                    "http_status": response.status_code,
                },
                "payload": response.json(),
            }

            partition = BRONZE_ROOT / "open_meteo" / f"ingest_date={ingested_at:%Y-%m-%d}"
            partition.mkdir(parents=True, exist_ok=True)

            file_path = partition / f"{city}_{ingested_at:%Y%m%dT%H%M%S}.json"
            file_path.write_text(json.dumps(record, ensure_ascii=False, indent=2))

            saved_files.append(str(file_path))
            print(f"Guardado: {file_path}")

        return saved_files

    @task(outlets=[RAW_OPEN_METEO_ASSET])
    def load_to_redshift() -> int:
        """
        Carga incremental e idempotente:
          - Pregunta a Redshift qué archivos ya están cargados (columna source_file).
          - Inserta SOLO los que faltan.
        Así, la primera vez carga todo el histórico, y después solo lo nuevo.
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

            # 2. Recorrer los JSON locales y quedarnos con los nuevos
            rows = []
            for path in sorted((BRONZE_ROOT / "open_meteo").rglob("*.json")):
                # Ruta relativa: identifica al archivo sin depender de la máquina
                source_file = path.relative_to(BRONZE_ROOT).as_posix()
                if source_file in already_loaded:
                    continue

                try:
                    record = json.loads(path.read_text())
                except json.JSONDecodeError as e:
                    # Error con nombre y apellido: decimos QUÉ archivo está roto
                    raise ValueError(f"Archivo JSON inválido: {path} -> {e}") from e
                meta = record["_metadata"]

                # Redshift TIMESTAMP no guarda zona horaria: lo pasamos a UTC "plano"
                ingested_at_utc = (
                    datetime.fromisoformat(meta["ingested_at"])
                    .astimezone(timezone.utc)
                    .strftime("%Y-%m-%d %H:%M:%S")
                )

                rows.append((
                    meta["city"],
                    ingested_at_utc,
                    source_file,
                    json.dumps(record["payload"]),  # el payload intacto, como texto JSON
                ))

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
            print(f"Cargados {len(rows)} archivos nuevos en {RAW_TABLE}")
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
