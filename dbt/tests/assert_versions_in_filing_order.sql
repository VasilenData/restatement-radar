-- A later version can never have been filed before the one it replaced.
select fact_key, version_no
from {{ ref('fct_fact_versions') }}
where version_no > 1 and previous_filed_date > filed_date
