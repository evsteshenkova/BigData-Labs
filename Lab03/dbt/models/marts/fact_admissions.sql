select a.*, c.weekday, c.is_holiday
from {{ ref('stg_admissions') }} a
join {{ ref('dim_calendar') }} c on a.admission_date = c.day
