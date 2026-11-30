# Orders, one row per order
view: orders {
  sql_table_name: @{schema}.orders ;;
  label: "Orders"

  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
    link: {
      label: "Open in admin"
      url: "https://admin.example.com/orders/{{ value | url_encode }}"
    }
    link: {
      label: "Customer"
      url: "/dashboards/12?customer={{ orders.customer_id._value }}"
    }
  }

  dimension: customer_id {
    type: number
    hidden: yes
    sql: ${TABLE}."CUSTOMER_ID" ;;
  }

  dimension: status {
    type: string
    sql: ${TABLE}.status ;;
    html: {% if value == 'returned' %}
        <span style="color: red">{{ rendered_value }}</span>
      {% else %}{{ rendered_value }}{% endif %} ;;
  }

  dimension: amount_band {
    type: tier
    tiers: [0, 10, 50, 100, 500]
    style: integer
    sql: ${amount} ;;
  }

  dimension_group: created {
    type: time
    timeframes: [raw, time, date, week, month, quarter, year]
    sql: ${TABLE}.created_at ;;
    datatype: timestamp
  }

  dimension: amount {
    type: number
    value_format_name: usd
    sql: ${TABLE}.amount / 100.0 ;;
  }

  parameter: currency {
    type: unquoted
    default_value: "usd"
    allowed_value: { label: "Dollars" value: "usd" }
    allowed_value: { label: "Euros" value: "eur" }
  }

  filter: order_region {
    type: string
    suggest_dimension: status
  }

  measure: count {
    type: count
    drill_fields: [detail*]
  }

  measure: total_amount {
    type: sum
    sql: ${amount} ;;
    filters: [status: "-returned", created_date: "30 days"]
  }

  measure: returned_share {
    type: number
    sql: 1.0 * ${count_returned} / NULLIF(${count}, 0) ;;
    value_format: "0.0%"
  }

  measure: count_returned {
    type: count
    filters: [status: "returned"]
  }

  set: detail {
    fields: [id, customer_id, status, created_date, amount]
  }
}
