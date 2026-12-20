"""
Test de integridad de DAGs.

Verifica que todos los archivos de dags/ se puedan importar sin errores
(sintaxis, imports que faltan, dependencias circulares entre tareas, etc.)
y que los DAGs esperados existan con sus tareas.

Es el test más importante en un repo de Airflow: si un DAG no importa,
Airflow lo ignora en silencio y el pipeline deja de correr.
"""

from pathlib import Path

import pytest

try:  # Airflow 3.1+
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # versiones anteriores
    from airflow.models import DagBag

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"

# DAG esperado -> tareas que debe tener
EXPECTED_DAGS = {
    "bronze_open_meteo": {"extract_data_from_api", "load_to_redshift"},
    "dbt_open_meteo": {"dbt_deps", "dbt_build"},
}


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_dags_cargan_sin_errores_y_tienen_sus_tareas(dagbag):
    # 1. Ningún archivo de dags/ debe fallar al importarse
    assert dagbag.import_errors == {}, f"Errores al importar DAGs: {dagbag.import_errors}"

    # 2. Se verifica quecada DAG esperado existe y tiene exactamente las tareas esperadas
    for dag_id, expected_tasks in EXPECTED_DAGS.items():
        dag = dagbag.dags.get(dag_id)  # .dags: lo parseado, sin consultar la base de Airflow
        assert dag is not None, f"No se encontró el DAG '{dag_id}'"
        assert set(dag.task_ids) == expected_tasks, (
            f"El DAG '{dag_id}' tiene tareas {set(dag.task_ids)}, se esperaban {expected_tasks}"
        )