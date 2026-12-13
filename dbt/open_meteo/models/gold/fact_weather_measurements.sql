-- Hechos: mediciones de clima.
-- Grano: una fila por ciudad y medición (mismo grano que Silver).
-- Contiene claves hacia las dimensiones + medidas numéricas.

with measurements as (

    select * from {{ ref('silver_weather_measurements') }}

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
    (m.temperature_c >= c.heat_alert_threshold_c)                 as is_heat_alert

from measurements m
left join cities c
    on  c.city = m.city
    -- Join "point-in-time": la versión cuya vigencia contiene el momento de la medición.
    -- Intervalo semiabierto [valid_from, valid_to): evita que una medición
    -- justo en el instante del cambio coincida con DOS versiones.
    and m.measured_at_utc >= c.valid_from
    and m.measured_at_utc <  c.valid_to