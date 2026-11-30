view: customer_facts {
  derived_table: {
    sql:
      SELECT customer_id, SUM(amount) AS lifetime_spend
      FROM analytics.orders
      WHERE {% condition order_region %} orders.region {% endcondition %}
        AND created_at >= {% date_start order_date %}
      GROUP BY 1 ;;
  }

  filter: order_region {
    type: string
  }

  dimension: lifetime_spend {
    type: number
    sql: ${TABLE}.lifetime_spend ;;
  }
}
