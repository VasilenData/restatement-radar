-- Every fact's versions must be numbered 1..n with no gaps or duplicates.
select fact_key
from {{ ref('fct_fact_versions') }}
group by fact_key
having min(version_no) <> 1 or max(version_no) <> count(*)
