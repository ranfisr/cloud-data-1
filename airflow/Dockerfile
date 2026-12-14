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

# pyarrow (para escribir/leer Parquet en Bronze), en el entorno de Airflow.
# Se instala junto con "apache-airflow==<versión actual>" y el archivo de
# constraints oficial: así pip no puede cambiar ninguna librería de Airflow.
# AIRFLOW_VERSION y PYTHON_MAJOR_MINOR_VERSION ya vienen definidas en la imagen oficial.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" pyarrow \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_MAJOR_MINOR_VERSION}.txt"

# dbt en un entorno virtual SEPARADO de Airflow:
# así las dependencias de dbt no chocan con las de Airflow.
USER airflow
RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
       "dbt-core==1.12.8" "dbt-redshift==1.11.2"
