-- stg_steam_data.sql
with raw as (
    select
        app_id,
        data::jsonb as data
    from {{ source('raw', 'steam_data') }}
)

select
    app_id,
    data,
    data->'price_overview' as price_overview
from raw
