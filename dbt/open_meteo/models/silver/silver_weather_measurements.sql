-- Silver: una fila por ciudad y hora de medición, tipada y sin duplicados.
-- Materialización INCREMENTAL: en cada corrida procesa solo lo cargado
-- recientemente en Bronze y lo combina con lo que ya existe.

-- Configuración:
--   unique_key: si llega un measurement_id que ya existe, se reemplaza (no se duplica)
--   delete+insert: borra las filas con esos ids y vuelve a insertarlas
--   on_schema_change=fail: si cambian las columnas, exige un --full-refresh consciente
{{ config(
    materialized='incremental',
    unique_key='measurement_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

with source as (

    select * from {{ source('open_meteo', 'raw_open_meteo') }}

    {% if is_incremental() %}
    -- Solo en corridas incrementales (la tabla ya existe):
    -- filas cargadas en Redshift desde la última corrida, con 3 horas de margen.
    -- Usamos loaded_at (reloj de Redshift, confiable) y NO ingested_at
    -- (reloj del contenedor, que vimos que puede atrasarse).
    where loaded_at > (
        select dateadd(hour, -3, max(loaded_at)) from {{ this }}
    )
    {% endif %}

),

-- 1 a 3: aplanar el JSON, tipar y renombrar con unidades
flattened as (

    select
        city,
        payload.latitude::decimal(9, 6)                              as latitude,
        payload.longitude::decimal(9, 6)                             as longitude,
        payload.elevation::decimal(7, 1)                             as elevation_m,

        replace(payload.current.time::varchar, 'T', ' ')::timestamp  as measured_at_utc,

        payload.current.temperature_2m::decimal(5, 2)                as temperature_c,
        payload.current.apparent_temperature::decimal(5, 2)          as apparent_temperature_c,
        payload.current.relative_humidity_2m::integer                as relative_humidity_pct,
        payload.current.precipitation::decimal(6, 2)                 as precipitation_mm,
        payload.current.wind_speed_10m::decimal(6, 2)                as wind_speed_kmh,

        ingested_at,
        source_file,
        loaded_at
    from source

),

-- 5: deduplicar DENTRO del lote que estamos procesando
--    (entre lotes distintos, los duplicados los resuelve unique_key)
deduplicated as (

    select
        *,
        row_number() over (
            partition by city, measured_at_utc
            order by loaded_at desc, ingested_at desc
        ) as row_num
    from flattened

)

select
    md5(city || '|' || measured_at_utc::varchar)                    as measurement_id,

    city,
    initcap(replace(city, '_', ' '))                                 as city_name,
    latitude,
    longitude,
    elevation_m,

    measured_at_utc,
    convert_timezone('UTC', 'America/Argentina/Buenos_Aires', measured_at_utc) as measured_at_local,

    temperature_c,
    apparent_temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_kmh,

    ingested_at,
    source_file,
    loaded_at,
    getdate()                                                        as dbt_processed_at

from deduplicated
where row_num = 1