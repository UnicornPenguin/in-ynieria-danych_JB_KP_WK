{{ config(materialized='view') }}

with base as (
    select * except (customer_sk)
    from {{ ref('trf_customers_scd2') }}
),

calendar_bounds as (
    select min(valid_from) as first_day, max(valid_from) as last_day
    from base
),

dates as (
    select reference_date, last_day
    from calendar_bounds
    cross join unnest(generate_date_array(first_day, last_day)) as reference_date
)

select base.*, dates.reference_date
from base
join dates
    on dates.reference_date between base.valid_from
                                and coalesce(base.valid_to, dates.last_day)