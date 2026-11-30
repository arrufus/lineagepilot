include: "base.view"

view: customers {
  extends: [base]
  sql_table_name: analytics.customers ;;

  dimension: name {
    label: "Customer name"
  }

  dimension: region {
    sql: {% if customers.region._in_query %} ${TABLE}.region {% else %} 'all' {% endif %} ;;
  }

  measure: count {
    type: count
  }
}
