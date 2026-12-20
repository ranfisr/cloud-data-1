# Cloud-Data-1 · Pipeline de clima con arquitectura Medallion

Pipeline de datos de punta a punta que ingesta el clima actual de cuatro ciudades argentinas desde la API pública de [Open-Meteo](https://open-meteo.com/), lo almacena en las capas **Bronze → Silver → Gold** y lo modela como un **esquema estrella** en Amazon Redshift.

Proyecto de aprendizaje: además del código, este README documenta las decisiones de diseño y los problemas reales que se encontraron en los datos y cómo se resolvieron.

---

## Tabla de contenidos

- [Arquitectura](#arquitectura)
- [Stack](#stack)
- [Estructura del repositorio](#estructura-del-repositorio)
- [Puesta en marcha](#puesta-en-marcha)
- [Cómo funciona el pipeline](#cómo-funciona-el-pipeline)
- [Modelo dimensional (Gold)](#modelo-dimensional-gold)
- [Calidad de datos](#calidad-de-datos)
- [CI](#ci)
- [Documentación de dbt](#documentación-de-dbt)
- [Decisiones de diseño](#decisiones-de-diseño)
- [Problemas encontrados y lecciones aprendidas](#problemas-encontrados-y-lecciones-aprendidas)
- [Mejoras pendientes](#mejoras-pendientes)

---

## Arquitectura

```mermaid
flowchart LR
    API[Open-Meteo API] -->|cada hora| EXT

    subgraph AF1[Airflow · DAG bronze_open_meteo]
        EXT[extract_data_from_api] --> LOAD[load_to_redshift]
    end

    EXT -->|1 Parquet por corrida| FILES[(Bronze local<br/>Parquet / JSON)]
    FILES --> LOAD
    LOAD -->|INSERT + JSON_PARSE| RAW[(Bronze en Redshift<br/>raw_open_meteo · SUPER)]
    LOAD -. actualiza Asset .-> AF2

    subgraph AF2[Airflow · DAG dbt_open_meteo]
        DEPS[dbt_deps] --> BUILD[dbt_build]
    end

    RAW --> SILVER[(Silver<br/>silver_weather_measurements)]
    BUILD -. ejecuta .-> SILVER
    SILVER --> GOLD[(Gold<br/>esquema estrella)]
```

| Capa | Dónde vive | Qué contiene |
|---|---|---|
| **Bronze** | Archivos locales + tabla `raw_open_meteo` en Redshift | La respuesta de la API **sin modificar** (columna `SUPER`) más metadata de ingesta |
| **Silver** | `silver_weather_measurements` | Una fila por ciudad y hora de medición: JSON aplanado, tipado, con unidades y sin duplicados |
| **Gold** | `dim_city`, `dim_date`, `dim_hour`, `fact_weather_measurements` | Modelo dimensional listo para análisis |

## Stack

| Herramienta | Versión | Uso |
|---|---|---|
| Apache Airflow | 3.4.0 | Orquestación (Docker Compose) |
| dbt Core + dbt-redshift | 1.12.8 / 1.11.2 | Transformaciones, tests y documentación |
| dbt_utils | 1.4.x | Tests y macros adicionales |
| Amazon Redshift | — | Data warehouse |
| PyArrow | (constraints de Airflow) | Archivos Parquet en Bronze |
| GitHub Actions | — | CI |

## Estructura del repositorio

```
Cloud-Data-1/
├── .github/workflows/ci.yml        # CI: integridad de DAGs + dbt parse
├── airflow/Dockerfile              # ÚNICA imagen: Airflow + pyarrow + dbt (en venv propio)
├── dags/
│   ├── open-meteo-bronze.py        # DAG bronze_open_meteo (extracción + carga)
│   └── dbt_open_meteo.py           # DAG dbt_open_meteo (Silver + Gold)
├── dbt/
│   └── open_meteo/                 # Proyecto dbt
│       ├── dbt_project.yml
│       ├── profiles.yml            # Sin secretos: la contraseña sale de REDSHIFT_PASSWORD
│       ├── packages.yml / package-lock.yml
│       ├── models/
│       │   ├── sources.yml         # Fuente raw + freshness
│       │   ├── silver/             # silver_weather_measurements (incremental)
│       │   └── gold/               # dimensiones + tabla de hechos
│       ├── seeds/cities.csv        # Catálogo de ciudades (origen del SCD2)
│       ├── snapshots/              # snp_cities (SCD tipo 2)
│       └── tests/                  # Tests singulares
├── tests/test_dags.py              # Test de integridad de DAGs (pytest)
├── docker-compose.yaml
└── .env.example                    # Variables necesarias (sin valores reales)
```

## Puesta en marcha

### Requisitos

- Docker Desktop (en Windows, con WSL2)
- Acceso a un cluster de Redshift con permisos para crear tablas en un schema

### 1. Variables de entorno

Copiar `.env.example` a `.env` y completar:

| Variable | Descripción |
|---|---|
| `AIRFLOW_UID` | UID del usuario de Airflow (en Windows: `50000`) |
| `AIRFLOW_FERNET_KEY` | Clave de cifrado de las conexiones de Airflow (ver abajo cómo generarla) |
| `REDSHIFT_PASSWORD` | Contraseña de Redshift (la usan Airflow y dbt) |

> **Importante:** la `AIRFLOW_FERNET_KEY` tiene que ser fija. Si cambia, Airflow no puede descifrar las conexiones guardadas.

Generar la Fernet key:

```bash
docker run --rm apache/airflow:3.4.0 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Crear la tabla raw en Redshift

```sql
CREATE TABLE "<tu_schema>".raw_open_meteo (
    city         VARCHAR(50),
    ingested_at  TIMESTAMP,
    source_file  VARCHAR(255),
    payload      SUPER,
    loaded_at    TIMESTAMP DEFAULT GETDATE()
);
```

### 3. Levantar Airflow

```bash
docker compose build
docker compose up -d
```

UI en <http://localhost:8080>.

### 4. Crear la conexión a Redshift

En **Admin → Connections**, crear `redshift_pda` de tipo **Amazon Redshift** con host, base de datos, usuario, contraseña y puerto `5439`.

### 5. Instalar los paquetes de dbt

```bash
docker compose run --rm dbt deps
```

### 6. Activar los DAGs

Activar `bronze_open_meteo` y `dbt_open_meteo` en la UI. Desde ahí el pipeline corre solo cada hora.

## Cómo funciona el pipeline

### Bronze: `bronze_open_meteo` (cada hora)

1. **`extract_data_from_api`** pide el clima actual de las 4 ciudades y guarda **un archivo Parquet por corrida** en `data/bronze/open_meteo/ingest_date=YYYY-MM-DD/`. La columna `payload_json` guarda el texto exacto que devolvió la API.
2. **`load_to_redshift`** inserta en `raw_open_meteo` los archivos que todavía no estén cargados (compara por `source_file`). Lee Parquet (formato actual) y JSON (histórico).

Al terminar, la tarea de carga actualiza el **Asset** `redshift_raw_open_meteo`, que dispara el DAG de dbt.

### Silver y Gold: `dbt_open_meteo` (disparado por datos)

Ejecuta `dbt deps` y `dbt build`, que construye seeds, snapshots y modelos **y corre sus tests**, en orden de dependencias.

También se puede lanzar a mano desde la UI (**Trigger**) con parámetros:

| Parámetro | Equivale a | Ejemplo |
|---|---|---|
| `select` | `--select` | `dim_city`, `cities+`, `fact_weather_measurements` |
| `full_refresh` | `--full-refresh` | Reconstruir un modelo incremental desde cero |

### Comandos útiles para desarrollo

```bash
docker compose run --rm dbt build                                   # todo
docker compose run --rm dbt build --select silver_weather_measurements
docker compose run --rm dbt build --full-refresh --select <modelo>
docker compose run --rm dbt source freshness
```

## Modelo dimensional (Gold)

```mermaid
erDiagram
    fact_weather_measurements }o--|| dim_city : city_key
    fact_weather_measurements }o--|| dim_date : date_key
    fact_weather_measurements }o--|| dim_hour : hour_key

    fact_weather_measurements {
        varchar measurement_id PK
        varchar city_key FK
        int date_key FK
        int hour_key FK
        decimal temperature_c
        decimal apparent_temperature_c
        int relative_humidity_pct
        decimal precipitation_mm
        decimal wind_speed_kmh
        boolean is_heat_alert
    }
    dim_city {
        varchar city_key PK
        varchar city_name
        varchar province
        varchar region
        decimal heat_alert_threshold_c
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    dim_date {
        int date_key PK
        date full_date
        varchar day_name
        varchar month_name
        boolean is_weekend
        varchar season
    }
    dim_hour {
        int hour_key PK
        varchar hour_label
        varchar day_period
    }
```

| Tabla | Tipo | Grano | Materialización |
|---|---|---|---|
| `fact_weather_measurements` | Hechos (transaccional) | Una fila por ciudad y medición | Incremental |
| `dim_city` | Dimensión, **SCD tipo 2** | Una fila por versión de cada ciudad | Table (sobre snapshot) |
| `dim_date` | Dimensión generada | Un día | Table |
| `dim_hour` | Dimensión generada | Una hora del día (0 a 23) | Table |

### SCD tipo 2 en `dim_city`

El atributo que cambia en el tiempo es el **umbral de alerta por calor** (`heat_alert_threshold_c`), que mantiene el negocio en `seeds/cities.csv`. Los valores iniciales son ilustrativos, no oficiales.

- El snapshot `snp_cities` detecta cambios en el CSV y guarda cada versión con su vigencia.
- La tabla de hechos hace un **join point-in-time**: cada medición se asocia a la versión de la ciudad vigente en ese momento, con el intervalo semiabierto `[valid_from, valid_to)`.
- Así, `is_heat_alert` se calcula con el umbral que regía **cuando se tomó la medición**. Cambiar un umbral no altera las alertas del pasado.

Para ver el SCD2 en acción: cambiar un umbral en `cities.csv`, correr `dbt build --select cities+` y consultar `dim_city`.

## Calidad de datos

| Tipo de test | Ejemplos |
|---|---|
| Genéricos | `unique` y `not_null` en claves, `accepted_values` en ciudades |
| `dbt_utils` | `accepted_range` (humedad 0 a 100, temperatura -20 a 50 °C), `unique_combination_of_columns` |
| Integridad referencial | `relationships` entre la tabla de hechos y cada dimensión |
| SCD2 | Una sola versión vigente por ciudad (`unique` con `where: is_current`) |
| Singular | `assert_ingestion_after_measurement`: ninguna fila ingestada antes de su medición (severidad `warn`) |
| Freshness | Advertencia si Bronze no se actualiza en 2 h, error a las 6 h |

Los tests con severidad `error` frenan la construcción de los modelos que dependen de ellos, así Gold nunca se construye sobre datos inválidos.

## CI

GitHub Actions corre en cada push y pull request a `main` (`.github/workflows/ci.yml`):

1. **Integridad de DAGs**: pytest carga `dags/` con Airflow 3.4.0 y verifica que no haya errores de importación y que cada DAG tenga sus tareas.
2. **`dbt parse`**: valida el proyecto dbt (sintaxis, `ref`, `source`, YAML de tests) sin conectarse a Redshift.

## Documentación de dbt

```bash
docker compose run --rm dbt docs generate --static
```

Genera `dbt/open_meteo/target/static_index.html`: un único archivo HTML con todos los modelos, columnas, tests y el **grafo de linaje**, que se abre directo en el navegador.

Para servirla con el sitio interactivo:

```bash
docker compose run --rm -p 8081:8080 dbt docs serve --host 0.0.0.0 --port 8080 --no-browser
```

y abrir <http://localhost:8081>. Se usa el 8081 porque el 8080 lo ocupa Airflow.

## Decisiones de diseño

| Decisión | Motivo |
|---|---|
| **Una sola imagen** para Airflow y para el servicio `dbt` de desarrollo | Las versiones de dbt y Python se definen en un solo lugar: lo que se prueba a mano es exactamente lo que ejecuta Airflow |
| Bronze guarda la respuesta **sin modificar** (`SUPER` en Redshift, texto en Parquet) | Se puede reprocesar Silver desde cero si cambia la lógica |
| **Un Parquet por corrida**, con nombre derivado del `run_id` | Los reintentos sobrescriben en vez de duplicar (extracción idempotente) |
| Escritura **atómica** (archivo temporal + `os.replace`) | Una falla nunca deja archivos incompletos o corruptos |
| Carga incremental por `source_file` en un solo `commit` | Idempotente y todo o nada |
| Deduplicación en Silver por **hora de medición**, no de ingesta | La hora de medición viene de la fuente; la de ingesta depende del reloj del contenedor |
| Silver incremental filtra por **`loaded_at`** con 3 h de margen | `loaded_at` lo pone Redshift (reloj confiable); el margen evita perder filas |
| La tabla de hechos incremental filtra por `dbt_processed_at` de Silver | Si Silver se reconstruye, la tabla de hechos se reprocesa sola |
| Las dimensiones **no** son incrementales | Son chicas; reconstruirlas es más simple. El historial lo guarda el snapshot |
| `on_schema_change='fail'` en modelos incrementales | Un cambio de columnas exige un `--full-refresh` consciente |
| Asset de Airflow en vez de horario para dbt | dbt corre cuando hay datos nuevos, no "por las dudas" |
| Parámetros del DAG pasados como **variables de entorno** | Evita inyección de comandos en `BashOperator` |
| dbt en un **entorno virtual separado** dentro de la imagen de Airflow | Sus dependencias no chocan con las de Airflow |
| Versiones fijas (dbt, Airflow, paquetes) | Entornos reproducibles |

## Problemas encontrados y lecciones aprendidas

| Problema | Cómo se detectó | Solución |
|---|---|---|
| **Duplicados por reintentos**: copias de la misma medición separadas por ~2 min | Consulta de duplicados en Bronze (2 min = `retry_delay`) | Nombre de archivo fijo por corrida |
| **Corridas incompletas** | El test singular dio 26 filas, que no es múltiplo de 4 ciudades | Pedir todas las ciudades antes de escribir |
| **Archivo JSON corrupto** ("Extra data") | Falló la carga a Redshift | Escritura atómica; mensajes de error con el nombre del archivo |
| **Reloj del contenedor atrasado** (WSL2 tras suspender la PC) | Filas ingestadas *antes* de su medición | Test singular con `warn`; Silver usa relojes confiables. Se corrige con `wsl --shutdown` |
| **Fernet key no fija**: conexiones ilegibles tras recrear contenedores | Error 500 en la UI e `InvalidToken` | Clave fija en `.env` |
| **Permisos** entre el contenedor dbt (root) y Airflow (UID 50000) | `Permission denied` en `logs/dbt.log` | El contenedor dbt usa el mismo UID que Airflow |
| **Sesgo de muestreo**: menos datos de madrugada y mañana | Conteo de mediciones por franja horaria con `dim_hour` | Documentado; propuesta de métrica de completitud |
| **Palabras reservadas** (`snapshot`) como nombres en SQL | Error de sintaxis en Redshift | Nombres descriptivos (`city_versions`) |
| **`AVG` de enteros trunca** en Redshift | Revisión de tipos | Castear a `DECIMAL` antes de promediar |

## Mejoras pendientes

- [ ] Caché de dependencias en el CI (archivos `requirements` + `cache: pip`)
- [ ] `fact_weather_daily`: tabla de hechos agregada con completitud diaria
- [ ] Compactación de los Parquet de Bronze (por día o mes)
- [ ] Bronze en S3 y carga con `COPY ... FORMAT AS PARQUET`

---

Datos meteorológicos: [Open-Meteo](https://open-meteo.com/), bajo licencia [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
