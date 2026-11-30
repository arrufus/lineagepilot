view: customer_facts {
  derived_table: {
    sql:
      SELECT
        o.customer_id,
        COUNT(*) AS order_count,
        SUM(o.amount) AS lifetime_amount,
        MIN(o.created_at) AS first_order_at
      FROM ${orders.SQL_TABLE_NAME} AS o
      WHERE {% condition order_region %} o.region {% endcondition %}
        AND o.created_at >= {% date_start created_date %}
      GROUP BY 1
      ;;
    datagroup_trigger: nightly
    indexes: ["customer_id"]
  }

  dimension: customer_id {
    primary_key: yes
    sql: ${TABLE}.customer_id ;;
  }

  dimension: order_count {
    type: number
    sql: ${TABLE}.order_count ;;
  }

  dimension: lifetime_amount {
    type: number
    sql: ${TABLE}.lifetime_amount ;;
  }

  dimension_group: first_order {
    type: time
    timeframes: [date, month]
    sql: ${TABLE}.first_order_at ;;
  }

  dimension: is_repeat {
    type: yesno
    sql: ${order_count} > 1 ;;
  }
}
