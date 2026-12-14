# Imagen de Airflow + dbt + pyarrow
# IMPORTANTE: AIRFLOW_IMAGE debe coincidir con la versión que usás (hoy 3.4.0)
ARG AIRFLOW_IMAGE=apache/airflow:3.4.0
FROM ${AIRFLOW_IMAGE}

# git: lo necesita "dbt deps" para descargar paquetes
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# pyarrow (para escribir/leer Parquet en Bronze), en el entorno de Airflow.
# Se instala junto con "apache-airflow==<versión actual>" y el archivo de
# constraints oficial: así pip no puede cambiar ninguna librería de Airflow.
# AIRFLOW_VERSION viene definida en la imagen oficial; la versión de Python
# (ej: 3.13) se la preguntamos al propio Python de la imagen.
RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
    && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" pyarrow \
       --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# dbt en un entorno virtual SEPARADO de Airflow:
# así las dependencias de dbt no chocan con las de Airflow.
RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
       "dbt-core==1.12.8" "dbt-redshift==1.11.2"