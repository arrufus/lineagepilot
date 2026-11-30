include: "/views/*.view.lkml"

explore: order_items {
  from: orders
  view_name: order_items
  fields: [ALL_FIELDS*, -order_items.customer_id]
  join: customers {
    sql_on: ${order_items.customer_id} = ${customers.id} ;;
    relationship: many_to_one
  }
}
