-- Rows returned are failures.
select cik, status, first_flag_date, days_to_flag
from {{ ref('mart_restatement_recall') }}
where (status in ('caught_via_amendment', 'caught_via_later_report') and (first_flag_date is null or days_to_flag < 0))
   or (status not in ('caught_via_amendment', 'caught_via_later_report') and first_flag_date is not null)
