select o.order_id
from {{ ref('fct_orders') }} o left join {{ ref('stg_payments') }} p using (order_id)
where p.order_id is null
