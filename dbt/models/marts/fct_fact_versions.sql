{{ config(materialized='incremental', unique_key='fact_key', incremental_strategy='delete+insert') }}
-- Every reported version of every fact, in filing order, with the value it replaced.
-- Incremental: when a new quarter lands, only facts touched by it are recomputed,
-- and all of their versions are rebuilt so ordering stays correct (delete+insert on fact_key).
with scope as (
    select * from {{ ref('int_comparable_facts') }}
    {% if is_incremental() %}
    where fact_key in (
        select fact_key from {{ ref('int_comparable_facts') }}
        where source_quarter > (select max(source_quarter) from {{ this }})
    )
    {% endif %}
)
{%- set w = 'partition by fact_key order by filed_date, accepted_at, adsh' %}
select
    fact_key, cik, tag, period_end, duration_quarters, adsh, form, is_amendment,
    filed_date, accepted_at, source_quarter, amount,
    row_number() over ({{ w }}) as version_no,
    lag(amount) over ({{ w }})      as previous_amount,
    lag(adsh) over ({{ w }})        as previous_adsh,
    lag(form) over ({{ w }})        as previous_form,
    lag(filed_date) over ({{ w }})  as previous_filed_date
from scope
