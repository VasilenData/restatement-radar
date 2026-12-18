-- Facts whose value differs from the version reported before, with a plain-English reason.
with diffs as (
    select
        *,
        amount - previous_amount                                     as change_amount,
        case when previous_amount <> 0
             then (amount - previous_amount) / abs(previous_amount) end as change_pct,
        case when previous_amount <> 0 and amount <> 0
             then {{ log10('abs(amount / previous_amount)') }} end            as log_ratio
    from {{ ref('fct_fact_versions') }}
    where version_no > 1 and amount <> previous_amount
)
select
    *,
    case
        when amount = -previous_amount then 'sign_flip'
        when log_ratio is not null and round(log_ratio) in (-6, -3, 3, 6)
             and abs(log_ratio - round(log_ratio)) < 0.0005 then 'scale_error'
        when abs(change_pct) < {{ var('materiality_threshold') }} then 'minor'
        when is_amendment then 'amendment'
        else 'recast_in_later_report'
    end as change_type,
    coalesce(abs(change_pct) >= {{ var('materiality_threshold') }}, true) as is_material
from diffs
