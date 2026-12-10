-- Every change row must equal an independent recomputation from the versions table.
with expected as (
    select fact_key, version_no from {{ ref('fct_fact_versions') }}
    where version_no > 1 and amount <> previous_amount
)
select coalesce(e.fact_key, c.fact_key) as fact_key
from expected e
full outer join {{ ref('fct_reported_changes') }} c using (fact_key, version_no)
where e.fact_key is null or c.fact_key is null
