# Imagen de Airflow + dbt
# IMPORTANTE: usá en AIRFLOW_IMAGE la MISMA versión que hoy figura en tu
# docker-compose.yaml (línea "image: ${AIRFLOW_IMAGE_NAME:-apache/airflow:X.Y.Z}")
ARG AIRFLOW_IMAGE=apache/airflow:3.4.0
FROM ${AIRFLOW_IMAGE}

# git: lo necesita "dbt deps" para descargar paquetes
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

# dbt en un entorno virtual SEPARADO de Airflow:
# así las dependencias de dbt no chocan con las de Airflow.
USER airflow
RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
       "dbt-core==1.12.8" "dbt-redshift==1.11.2"
