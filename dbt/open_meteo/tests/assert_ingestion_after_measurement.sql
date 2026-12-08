-- Una medición no puede haberse ingestado ANTES de ocurrir.
-- Si pasa, el reloj del servidor de ingesta estaba mal (ej: WSL2 tras una suspensión).
-- Severidad warn: avisa, pero no frena el pipeline.

{{ config(severity='warn') }}

select
    city,
    source_file,
    ingested_at,
    replace(payload.current.time::varchar, 'T', ' ')::timestamp as measured_at_utc
from {{ source('open_meteo', 'raw_open_meteo') }}
where ingested_at < replace(payload.current.time::varchar, 'T', ' ')::timestamp