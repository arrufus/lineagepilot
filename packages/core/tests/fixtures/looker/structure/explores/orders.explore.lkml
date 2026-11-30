include: "/views/orders.view"

explore: orders {
  from: orders
  extends: [order_base]
}

explore: order_base {
  extension: required
  join: customers {
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }
}
