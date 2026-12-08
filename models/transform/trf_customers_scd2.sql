{{ config(materialized='table') }}

with daily_versions as (
    select
        *,
        date(updated_at) as valid_from
    from {{ source('landing', 'customers') }}
    qualify row_number() over (
        partition by customer_id, date(updated_at)
        order by updated_at desc
    ) = 1
),

version_bounds as (
    select
        *,
        date_sub(
            lead(valid_from) over (
                partition by customer_id
                order by valid_from
            ),
            interval 1 day
        ) as valid_to
    from daily_versions
)

select
    to_hex(md5(concat(
        cast(customer_id as string), '|', cast(valid_from as string)
    ))) as customer_sk,
    *,
    valid_to is null as is_active
from version_bounds