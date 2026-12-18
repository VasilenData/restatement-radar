-- Periodic reports only: annual and quarterly reports and their amendments.
select
    adsh,
    cast(cik as bigint)                              as cik,
    name                                             as company_name,
    form,
    form like '%/A'                                  as is_amendment,
    {{ parse_yyyymmdd('filed') }}          as filed_date,
    try_cast(accepted as timestamp)                  as accepted_at,
    {{ try_parse_yyyymmdd('period') }}     as period_end,
    try_cast(fy as integer)                          as fiscal_year,
    fp                                               as fiscal_period,
    prevrpt = '1'                                    as was_later_amended,
    quarter                                          as source_quarter
from {{ source('sec', 'submissions') }}
where form in ('10-K', '10-K/A', '10-Q', '10-Q/A')
