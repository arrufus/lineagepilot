# A view whose table is chosen per user when Looker runs a query: an unknown, under Liquid
view: regional_orders {
  derived_table: {
    sql: SELECT order_id, order_total
      FROM {% if _user_attributes['region'] == 'eu' %}main.orders_eu{% else %}main.orders{% endif %} ;;
  }

  dimension: order_id {
    sql: ${TABLE}.order_id ;;
  }
}
