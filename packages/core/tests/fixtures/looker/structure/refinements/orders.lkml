include: "/views/orders.view"

view: +orders {
  dimension: status {
    sql: ${TABLE}.status ;;
  }

  measure: revenue {
    sql: ${TABLE}.amount_usd ;;
  }
}
