-- Dimensión ciudad (SCD tipo 2): una fila por VERSIÓN de cada ciudad.

with city_versions as (

    select * from {{ ref('snp_cities') }}

),

-- Coordenadas, tomamos las más recientes
latest_coordinates as (

    select city, latitude, longitude, elevation_m
    from (
        select
            city, latitude, longitude, elevation_m,
            row_number() over (partition by city order by measured_at_utc desc) as row_num
        from {{ ref('silver_weather_measurements') }}
    ) t
    where row_num = 1

)

select
    -- Clave subrogada POR VERSIÓN: cada versión de una ciudad tiene su propia clave
    {{ dbt_utils.generate_surrogate_key(['s.city', 's.dbt_valid_from']) }} as city_key,

    s.city,
    s.city_name,
    s.province,
    s.region,
    s.heat_alert_threshold_c,
    c.latitude,
    c.longitude,
    c.elevation_m,

    -- La primera versión no tiene fecha de inicio asi que usamos una fecha muy lejana en el pasado
    case
        when row_number() over (partition by s.city order by s.dbt_valid_from) = 1
            then '1900-01-01'::timestamp
        else s.dbt_valid_from
    end                                                  as valid_from,

    -- La versión vigente "no tiene fin": usamos una fecha muy lejana, si cambia se coloca la fecha de fin real
    coalesce(s.dbt_valid_to, '9999-12-31'::timestamp)    as valid_to,
    (s.dbt_valid_to is null)                             as is_current

from  city_versions s
left join latest_coordinates c on c.city = s.city