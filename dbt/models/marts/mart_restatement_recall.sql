-- Recall against the SEC's own record: one row per company whose first Item 4.02 notice falls inside the
-- cohort window, with whether the radar flagged it and, if not, what the data shows instead.
-- The cohort window starts recall_lookback_days after the first filing in the data, so every notice in it
-- has two years of earlier reports the radar can compare a restated figure against.
with window_bounds as (
    select
        {{ dbt.dateadd('day', var('recall_lookback_days'), 'min(filed_date)') }} as cohort_start,
        max(filed_date) as last_filed
    from {{ ref('stg_sec__submissions') }}
),

ranked as (
    select
        n.*,
        row_number() over (partition by n.cik order by n.notice_date, n.notice_adsh) as rn,
        count(*) over (partition by n.cik) as notices_in_window
    from {{ ref('stg_sec__item_402_notices') }} n
    cross join window_bounds w
    where n.notice_date between w.cohort_start and w.last_filed
),

notices as (
    select cik, notice_date, notice_adsh, notice_form, notices_in_window
    from ranked
    where rn = 1
),

later_reports as (
    select n.cik, min(s.filed_date) as first_later_report, count(*) as later_reports
    from notices n
    join {{ ref('stg_sec__submissions') }} s
        on s.cik = n.cik and s.filed_date >= n.notice_date
    group by n.cik
),

flags as (
    -- material changes, filed on or after the notice, to periods that ended before it
    select
        n.cik,
        {{ count_where('c.is_material') }} as material_changes,
        {{ count_where('c.is_material and c.is_amendment') }} as amendment_changes,
        min(case when c.is_material then c.filed_date end) as first_flag_date
    from notices n
    join {{ ref('fct_reported_changes') }} c
        on c.cik = n.cik and c.filed_date >= n.notice_date and c.period_end < n.notice_date
    group by n.cik
),

rereported as (
    select
        n.cik,
        count(*) as rereported_values,
        {{ count_where('v.amount <> v.previous_amount') }} as changed_values
    from notices n
    join {{ ref('fct_fact_versions') }} v
        on v.cik = n.cik and v.filed_date >= n.notice_date and v.period_end < n.notice_date and v.version_no > 1
    group by n.cik
)

select
    n.cik,
    d.company_name,
    n.notice_date,
    n.notice_adsh,
    n.notice_form,
    n.notices_in_window,
    l.first_later_report,
    coalesce(l.later_reports, 0)      as later_reports,
    coalesce(f.material_changes, 0)   as material_changes,
    coalesce(f.amendment_changes, 0)  as amendment_changes,
    f.first_flag_date,
    {{ dbt.datediff('n.notice_date', 'f.first_flag_date', 'day') }} as days_to_flag,
    coalesce(r.rereported_values, 0)  as rereported_values,
    coalesce(r.changed_values, 0)     as changed_values,
    case
        when d.cik is null then 'not_in_data'
        when l.cik is null then 'no_later_report'
        when coalesce(f.amendment_changes, 0) > 0 then 'caught_via_amendment'
        when coalesce(f.material_changes, 0) > 0 then 'caught_via_later_report'
        when coalesce(r.changed_values, 0) > 0 then 'changed_below_threshold'
        when coalesce(r.rereported_values, 0) > 0 then 'rereported_unchanged'
        else 'nothing_rereported'
    end as status
from notices n
left join {{ ref('dim_companies') }} d on d.cik = n.cik
left join later_reports l on l.cik = n.cik
left join flags f on f.cik = n.cik
left join rereported r on r.cik = n.cik
