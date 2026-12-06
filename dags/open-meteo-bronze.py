"""
DAG: bronze_open_meteo
Capa BRONZE de nuestro pipeline medallion.

Objetivo: traer el clima actual de varias ciudades desde Open-Meteo
y guardar la respuesta TAL CUAL llega (cruda), sin transformar nada.

Reglas de oro de Bronze:
  1. No se modifica el dato original (si mañana hay un error en Silver,
     siempre podemos reprocesar desde acá).
  2. Se agrega metadata de ingesta (cuándo, de dónde, con qué parámetros).
  3. Solo se agregan archivos nuevos, nunca se pisan los anteriores.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

# Compatibilidad: Airflow 3 usa airflow.sdk, Airflow 2 usa airflow.decorators
try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task


# ----------------------------------------------------------------------
# Configuración
# ----------------------------------------------------------------------
API_URL = "https://api.open-meteo.com/v1/forecast"

# Variables que pedimos del "estado actual" del clima
CURRENT_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
]

# Pensalas como "sensores": cada ciudad es un dispositivo que reporta
CITIES = {
    "buenos_aires": {"latitude": -34.61, "longitude": -58.38},
    "cordoba": {"latitude": -31.42, "longitude": -64.18},
    "rosario": {"latitude": -32.95, "longitude": -60.65},
    "mendoza": {"latitude": -32.89, "longitude": -68.83},
}

# Carpeta raíz del data lake local. Se puede cambiar con una variable de entorno.
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME", os.path.expanduser("~/airflow"))
BRONZE_ROOT = Path(os.environ.get("BRONZE_PATH", f"{AIRFLOW_HOME}/data/bronze"))


# ----------------------------------------------------------------------
# DAG
# ----------------------------------------------------------------------
@dag(
    dag_id="bronze_open_meteo",
    description="Ingesta cruda de clima actual desde Open-Meteo (capa Bronze)",
    schedule="@hourly",                      # una corrida por hora
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,                           # no recuperar corridas pasadas
    default_args={
        "retries": 2,                        # si la API falla, reintenta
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
            response.raise_for_status()      # si no es 200, falla la tarea -> retry

            # Envoltorio: metadata de ingesta + respuesta original intacta
            record = {
                "_metadata": {
                    "source": "open-meteo",
                    "endpoint": API_URL,
                    "request_params": params,
                    "city": city,
                    "ingested_at": ingested_at.isoformat(),
                    "http_status": response.status_code,
                },
                "payload": response.json(),  # <- el dato crudo, sin tocar
            }

            # Particionado por fecha de ingesta: facilita leer "solo lo de hoy"
            partition = BRONZE_ROOT / "open_meteo" / f"ingest_date={ingested_at:%Y-%m-%d}"
            partition.mkdir(parents=True, exist_ok=True)

            file_path = partition / f"{city}_{ingested_at:%Y%m%dT%H%M%S}.json"
            file_path.write_text(json.dumps(record, ensure_ascii=False, indent=2))

            saved_files.append(str(file_path))
            print(f"Guardado: {file_path}")

        return saved_files

    extract_data_from_api()


bronze_open_meteo()