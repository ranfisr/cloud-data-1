FROM python:3.12-slim

# git: lo necesita dbt para descargar paquetes (dbt deps)
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

# Versiones fijas y estables: el entorno es reproducible
RUN pip install --no-cache-dir "dbt-core==1.12.8" "dbt-redshift==1.11.2"

WORKDIR /usr/app
ENTRYPOINT ["dbt"]