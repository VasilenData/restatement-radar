-- Per company: how much of what it reported was later reported differently.
select
    d.cik,
    d.company_name,
    count(*) filter (where v.version_no > 1)                                    as values_rereported,
    count(c.fact_key) filter (where c.is_material)                              as material_changes,
    count(c.fact_key) filter (where c.change_type = 'amendment')                as amendment_changes,
    count(c.fact_key) filter (where c.change_type = 'scale_error')              as scale_errors,
    count(c.fact_key) filter (where c.change_type = 'sign_flip')                as sign_flips
from {{ ref('dim_companies') }} d
join {{ ref('fct_fact_versions') }} v on v.cik = d.cik
left join {{ ref('fct_reported_changes') }} c
       on c.fact_key = v.fact_key and c.version_no = v.version_no
group by all
