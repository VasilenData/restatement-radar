-- Incremental builds must not lose or duplicate facts: versions reconcile 1:1 with the input.
select 'missing_or_extra' as problem, abs(a.n - b.n) as difference
from (select count(*) as n from {{ ref('int_comparable_facts') }}) a,
     (select count(*) as n from {{ ref('fct_fact_versions') }}) b
where a.n <> b.n
