include: "/views/orders.view.lkml"

view: +orders {
  dimension: is_large {
    type: yesno
    sql: ${amount} > 500 ;;
  }
  measure: +count {
    label: "Number of orders"
  }
}

view: order_base {
  extension: required
  dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
}

view: archived_orders {
  extends: [order_base]
  sql_table_name: archive.orders ;;
}

explore: +orders {
  join: order_summary {
    relationship: one_to_one
    sql_on: ${orders.customer_id} = ${order_summary.customer_id} ;;
  }
}
