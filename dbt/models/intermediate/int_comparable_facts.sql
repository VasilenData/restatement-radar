-- One row per (filing, fact). A fact is a company + concept + period end + duration,
-- so the same fact reported again in a later filing can be compared value to value.
select
    md5(concat_ws('|', s.cik, n.tag, n.period_end, n.duration_quarters)) as fact_key,
    s.cik,
    n.tag,
    n.period_end,
    n.duration_quarters,
    n.amount,
    s.adsh,
    s.form,
    s.is_amendment,
    s.filed_date,
    s.accepted_at,
    s.source_quarter
from {{ ref('stg_sec__numbers') }} n
join {{ ref('stg_sec__submissions') }} s using (adsh)
