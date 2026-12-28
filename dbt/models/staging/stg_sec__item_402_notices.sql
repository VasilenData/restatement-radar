-- Official restatement notices: 8-K (or 8-K/A) filings whose Items field contains 4.02, one row per company.
select
    notice_adsh,
    cast(cik as bigint)        as cik,
    cast(notice_date as date)  as notice_date,
    notice_form
from {{ source('sec', 'item_402_notices') }}
