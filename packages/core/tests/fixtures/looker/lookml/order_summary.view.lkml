# A native derived table, built from an explore
view: order_summary {
  derived_table: {
    explore_source: orders {
      column: customer_id { field: orders.customer_id }
      column: total { field: orders.total_amount }
      derived_column: rank {
        sql: RANK() OVER (ORDER BY total DESC) ;;
      }
      bind_filters: {
        from_field: order_summary.created_date
        to_field: orders.created_date
      }
      filters: [orders.status: "complete"]
    }
    persist_for: "24 hours"
  }

  dimension: customer_id { primary_key: yes }
  dimension: total { type: number value_format_name: usd }
  dimension: rank { type: number }
}
