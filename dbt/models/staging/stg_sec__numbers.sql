-- Company-level US-dollar values on the standard taxonomies.
-- Excluded on purpose: dimensional breakdowns (segments), co-registrant values,
-- non-USD units and company-specific extension tags, which are not comparable across filings.
select
    adsh,
    tag,
    cast(strptime(ddate, '%Y%m%d') as date) as period_end,
    cast(qtrs as integer)                   as duration_quarters,
    cast(value as double)                   as amount,
    quarter                                 as source_quarter
from {{ source('sec', 'numbers') }}
where segments is null
  and coreg is null
  and uom = 'USD'
  and (version like 'us-gaap/%' or version like 'srt/%')
  and value is not null
