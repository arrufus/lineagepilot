{{ config(tags=['nightly_checks'], severity='warn') }}
select d.customer_id
from {{ ref('dim_customers') }} d left join {{ ref('customer_ltv') }} l using (customer_id)
where l.customer_id is null
