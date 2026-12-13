-- Dimensión fecha: un calendario generado, una fila por día.
-- No viene de la API: se construye. Incluye días SIN mediciones,
-- lo que permite detectar huecos en los datos.

with days as (

    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2026-11-01' as date)",
        end_date="dateadd(day, 366, current_date)"
    ) }}

)

select
    to_char(date_day, 'YYYYMMDD')::integer                  as date_key,     -- 20261213
    date_day::date                                          as full_date,

    extract(year from date_day)::integer                    as calendar_year,
    extract(quarter from date_day)::integer                 as calendar_quarter,
    extract(month from date_day)::integer                   as calendar_month,
    case extract(month from date_day)::integer
        when 1 then 'enero'      when 2 then 'febrero'    when 3 then 'marzo'
        when 4 then 'abril'      when 5 then 'mayo'       when 6 then 'junio'
        when 7 then 'julio'      when 8 then 'agosto'     when 9 then 'septiembre'
        when 10 then 'octubre'   when 11 then 'noviembre' when 12 then 'diciembre'
    end                                                     as month_name,

    extract(day from date_day)::integer                     as day_of_month,
    extract(dow from date_day)::integer                     as day_of_week,  -- 0 = domingo
    case extract(dow from date_day)::integer
        when 0 then 'domingo'   when 1 then 'lunes'    when 2 then 'martes'
        when 3 then 'miércoles' when 4 then 'jueves'   when 5 then 'viernes'
        when 6 then 'sábado'
    end                                                     as day_name,
    extract(dow from date_day)::integer in (0, 6)           as is_weekend,

    -- Estaciones meteorológicas del hemisferio SUR (por mes)
    case
        when extract(month from date_day)::integer in (12, 1, 2)  then 'verano'
        when extract(month from date_day)::integer in (3, 4, 5)   then 'otoño'
        when extract(month from date_day)::integer in (6, 7, 8)   then 'invierno'
        else 'primavera'
    end                                                     as season

from days