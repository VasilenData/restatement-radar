-- Per company: how much of what it reported was later reported differently.
select
    d.cik,
    d.company_name,
    {{ count_where('v.version_no > 1') }}                                    as values_rereported,
    {{ count_where('c.is_material', 'c.fact_key') }}                              as material_changes,
    {{ count_where("c.change_type = 'amendment'", 'c.fact_key') }}                as amendment_changes,
    {{ count_where("c.change_type = 'scale_error'", 'c.fact_key') }}              as scale_errors,
    {{ count_where("c.change_type = 'sign_flip'", 'c.fact_key') }}                as sign_flips
from {{ ref('dim_companies') }} d
join {{ ref('fct_fact_versions') }} v on v.cik = d.cik
left join {{ ref('fct_reported_changes') }} c
       on c.fact_key = v.fact_key and c.version_no = v.version_no
group by all
