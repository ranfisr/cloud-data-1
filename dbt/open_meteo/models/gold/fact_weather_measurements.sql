-- Hechos: mediciones de clima.
-- Grano: una fila por ciudad y medición (mismo grano que Silver).
-- Materialización INCREMENTAL: en cada corrida procesa solo las filas que
-- Silver insertó o reemplazó desde la última corrida de esta tabla.

-- Configuración:
--   unique_key: si una medición ya existe en la tabla de hechos, se reemplaza
--   on_schema_change=fail: si cambian las columnas, exige un --full-refresh
{{ config(
    materialized='incremental',
    unique_key='measurement_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

with measurements as (

    select * from {{ ref('silver_weather_measurements') }}

    {% if is_incremental() %}
    -- Filas que Silver procesó DESPUÉS de la última corrida de esta tabla.
    -- dbt_processed_at lo pone Redshift (reloj confiable).
    -- Si Silver se reconstruye con --full-refresh, TODAS sus filas tienen
    -- fecha nueva y esta tabla se reprocesa entera, sin hacer nada especial.
    where dbt_processed_at > (select max(silver_processed_at) from {{ this }})
    {% endif %}

),

cities as (

    select * from {{ ref('dim_city') }}

)

select
    m.measurement_id,

    -- Claves foráneas a las dimensiones
    c.city_key,                                                   -- versión de la ciudad VIGENTE al medir
    to_char(m.measured_at_local, 'YYYYMMDD')::integer             as date_key,
    extract(hour from m.measured_at_local)::integer               as hour_key,

    -- Momento exacto (útil para análisis finos y para auditar)
    m.measured_at_utc,
    m.measured_at_local,

    -- Medidas
    m.temperature_c,
    m.apparent_temperature_c,
    m.relative_humidity_pct,
    m.precipitation_mm,
    m.wind_speed_kmh,

    -- Indicador calculado con el umbral que regía EN ESE MOMENTO (gracias al SCD2)
    (m.temperature_c >= c.heat_alert_threshold_c)                 as is_heat_alert,

    -- Control del proceso incremental
    m.dbt_processed_at                                            as silver_processed_at,
    getdate()                                                     as dbt_processed_at

from measurements m
left join cities c
    on  c.city = m.city
    -- Join "point-in-time" con intervalo semiabierto [valid_from, valid_to)
    and m.measured_at_utc >= c.valid_from
    and m.measured_at_utc <  c.valid_to