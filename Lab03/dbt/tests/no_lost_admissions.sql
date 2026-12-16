select s.idempotency_key from {{ ref('stg_admissions') }} s
left join {{ ref('fact_admissions') }} f using (idempotency_key)
where f.idempotency_key is null
