"""
DAG: dbt_open_meteo
Capas SILVER (y luego GOLD) de nuestro pipeline medallion, ejecutadas con dbt.

¿Cuándo corre? No tiene horario fijo: se dispara cuando el DAG de Bronze
actualiza el Asset "redshift_raw_open_meteo" (es decir, cuando load_to_redshift
termina bien). Esto se llama "data-aware scheduling": se corre cuando hay
datos nuevos, no cuando marca el reloj.

dbt está instalado en un entorno virtual propio dentro de la imagen de Airflow
(/home/airflow/dbt_venv), separado de las librerías de Airflow para evitar
conflictos de versiones.
"""

from datetime import datetime, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag

# Mismo nombre que en el DAG de Bronze: así Airflow sabe que es el mismo Asset
RAW_OPEN_METEO_ASSET = Asset("redshift_raw_open_meteo")

DBT_BIN = "/home/airflow/dbt_venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/dbt"          # carpeta montada desde dbt/open_meteo
DBT_FLAGS = f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"


@dag(
    dag_id="dbt_open_meteo",
    description="Transformaciones Silver/Gold con dbt sobre los datos de Open-Meteo",
    schedule=[RAW_OPEN_METEO_ASSET],         # se dispara cuando Bronze se actualiza
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,                       # nunca dos dbt corriendo a la vez
    tags=["silver", "gold", "dbt", "aprendizaje"],
)
def dbt_open_meteo():

    # Instala/verifica los paquetes de packages.yml (dbt_utils).
    # Si ya están instalados, es rápido y no cambia nada: es idempotente.
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"{DBT_BIN} deps {DBT_FLAGS}",
    )

    # Construye los modelos y corre los tests, en el orden del grafo de dbt.
    # Código de salida: 0 si todo PASS o WARN, 1 si algún test con severidad
    # "error" falla -> la tarea de Airflow falla y te enterás.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build {DBT_FLAGS}",
    )

    dbt_deps >> dbt_build


dbt_open_meteo()
