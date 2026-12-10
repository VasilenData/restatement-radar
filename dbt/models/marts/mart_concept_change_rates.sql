-- For headline concepts: how often a value reported again comes back materially different.
with rereported as (
    select tag, count(*) as values_rereported
    from {{ ref('fct_fact_versions') }}
    where version_no > 1
    group by tag
),
changed as (
    select
        tag,
        count(*)                                        as values_changed,
        median(abs(change_pct))                         as median_abs_change_pct,
        count(*) filter (where change_type = 'amendment')   as via_amendment,
        count(*) filter (where change_type = 'scale_error') as scale_errors,
        count(*) filter (where change_type = 'sign_flip')   as sign_flips
    from {{ ref('fct_reported_changes') }}
    where is_material
    group by tag
)
select
    c.tag,
    c.label,
    c.statement,
    coalesce(r.values_rereported, 0)                                    as values_rereported,
    coalesce(x.values_changed, 0)                                       as values_changed,
    round(100.0 * coalesce(x.values_changed, 0) / nullif(r.values_rereported, 0), 2) as pct_changed,
    x.median_abs_change_pct,
    coalesce(x.via_amendment, 0)                                        as via_amendment,
    coalesce(x.scale_errors, 0)                                         as scale_errors,
    coalesce(x.sign_flips, 0)                                           as sign_flips
from {{ ref('headline_concepts') }} c
left join rereported r using (tag)
left join changed x using (tag)
order by values_rereported desc
