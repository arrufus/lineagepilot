view: orders {
  sql_table_name: impact_shop.main.orders ;;

  dimension: order_id {
    primary_key: yes
    type: number
    sql: ${TABLE}.order_id ;;
  }

  dimension: customer_id {
    type: number
    sql: ${TABLE}.customer_id ;;
  }

  # The column the acceptance scenario renames
  dimension: order_total {
    type: number
    sql: ${TABLE}.order_total ;;
  }

  measure: revenue {
    type: sum
    sql: ${order_total} ;;
  }
}
