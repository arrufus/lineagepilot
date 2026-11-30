connection: "warehouse"

include: "/views/*.view"
include: "/refinements/orders.lkml"
include: "/explores/orders.explore"
include: "//core/views/*.view"
include: "//ga_block/views/sessions.view"
include: "/views/missing.view"
include: "/**/*.dashboard"

explore: customers {
  join: orders {
    sql_on: ${customers.id} = ${orders.customer_id} ;;
    relationship: one_to_many
  }
}

view: +orders {
  sql_table_name: @{orders_table} ;;
}
