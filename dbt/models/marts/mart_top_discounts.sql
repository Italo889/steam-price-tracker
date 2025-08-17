-- mart_top_discounts.sql
with stg as (
    select
        app_id,
        (data->'price_overview'->>'initial')::numeric as original_price,
        (data->'price_overview'->>'final')::numeric as discount_price,
        case
            when (data->'price_overview'->>'initial')::numeric is null then null
            when (data->'price_overview'->>'initial')::numeric = 0 then 0
            else round((( (data->'price_overview'->>'initial')::numeric - (data->'price_overview'->>'final')::numeric)
                         / (data->'price_overview'->>'initial')::numeric)*100, 2)
        end as discount_pct
    from {{ ref('stg_steam_data') }}
)

select
    app_id,
    original_price,
    discount_price,
    discount_pct,
    current_timestamp as updated_at
from stg
where discount_price is not null
