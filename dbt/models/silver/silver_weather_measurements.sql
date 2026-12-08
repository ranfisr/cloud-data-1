-- Silver: una fila por ciudad y hora de medición, tipada y sin duplicados

with source as (

    select * from {{ source('open_meteo', 'raw_open_meteo') }}

),

-- 1 a 3: aplanar el JSON, tipar y renombrar con unidades
flattened as (

    select
        city,
        payload.latitude::decimal(9, 6)                              as latitude,
        payload.longitude::decimal(9, 6)                             as longitude,
        payload.elevation::decimal(7, 1)                             as elevation_m,

        -- "2026-12-08T15:00" (texto JSON) -> 2026-12-08 15:00:00 (TIMESTAMP)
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

-- 5: numerar las copias de una misma medición; la más reciente recibe un 1
deduplicated as (

    select
        *,
        row_number() over (
            partition by city, measured_at_utc
            order by ingested_at desc
        ) as row_num
    from flattened

)

select
    -- 6: clave única de la medición
    md5(city || '|' || measured_at_utc::varchar)                    as measurement_id,

    city,
    initcap(replace(city, '_', ' '))                                 as city_name,
    latitude,
    longitude,
    elevation_m,

    -- 4: UTC para guardar, hora local para el negocio
    measured_at_utc,
    convert_timezone('UTC', 'America/Argentina/Buenos_Aires', measured_at_utc) as measured_at_local,

    temperature_c,
    apparent_temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_kmh,

    -- 7: trazabilidad
    ingested_at,
    source_file,
    loaded_at,
    getdate()                                                        as dbt_processed_at

from deduplicated
where row_num = 1