select c.day, c.weekday, c.is_holiday,
       count(a.idempotency_key) as admissions,
       coalesce(sum(a.length_of_stay), 0) as planned_bed_days,
       coalesce(sum(a.readmitted_flag), 0) as readmissions
from {{ ref('dim_calendar') }} c
left join {{ ref('fact_admissions') }} a on a.admission_date = c.day
where c.day <= (select max(admission_date) from {{ ref('fact_admissions') }})
group by c.day, c.weekday, c.is_holiday
