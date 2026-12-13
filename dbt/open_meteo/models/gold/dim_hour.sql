-- Dimensión hora del día: 24 filas fijas (0 a 23), en hora LOCAL.

with hours as (

    -- generate_series(24) genera los números del 1 al 24
    {{ dbt_utils.generate_series(upper_bound=24) }}

)

select
    (generated_number - 1)::integer                                     as hour_key,    -- 0..23
    lpad((generated_number - 1)::varchar, 2, '0') || ':00'              as hour_label,  -- '07:00'
    case
        when generated_number - 1 between 0  and 5  then 'madrugada'
        when generated_number - 1 between 6  and 11 then 'mañana'
        when generated_number - 1 between 12 and 18 then 'tarde'
        else 'noche'
    end                                                                 as day_period
from hours