select * from {{ ref('daily_demand') }}
where admissions < 0 or planned_bed_days < 0 or readmissions > admissions
