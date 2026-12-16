select cast(day as date) as day, weekday, is_holiday
from {{ source('raw', 'calendar') }}
