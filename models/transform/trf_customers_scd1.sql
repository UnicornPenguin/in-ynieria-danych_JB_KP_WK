{{ config(materialized='view') }}

select *
from {{ source('landing', 'customers') }}
qualify row_number() over (
    partition by customer_id
    order by updated_at desc
) = 1