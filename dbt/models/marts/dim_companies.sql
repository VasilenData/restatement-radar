-- Latest known name per company in the loaded window.
-- nulls last is DuckDB's default; Snowflake puts nulls first in a descending sort.
select cik, company_name, filed_date as last_filed_date, filings
from (
    select cik, company_name, filed_date,
           count(*) over (partition by cik) as filings,
           row_number() over (partition by cik order by filed_date desc, accepted_at desc nulls last, adsh desc) as rn
    from {{ ref('stg_sec__submissions') }}
)
where rn = 1
