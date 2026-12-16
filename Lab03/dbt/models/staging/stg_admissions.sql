select idempotency_key, patient_id, cast(admission_date as date) as admission_date,
       age, gender, blood_pressure, cholesterol, bmi,
       {{ yes_to_int('diabetes') }} as diabetes_flag,
       {{ yes_to_int('hypertension') }} as hypertension_flag,
       medication_count, length_of_stay, discharge_destination,
       {{ yes_to_int('readmitted_30_days') }} as readmitted_flag
from {{ source('raw', 'admissions') }}
