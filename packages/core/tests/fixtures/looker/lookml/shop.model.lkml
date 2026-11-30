connection: "warehouse"

include: "/views/*.view.lkml"
include: "/explores/*.explore.lkml"
include: "//shared/views/calendar.view.lkml"

datagroup: nightly {
  sql_trigger: SELECT MAX(loaded_at) FROM etl.loads ;;
  max_cache_age: "24 hours"
}

persist_with: nightly

access_grant: can_see_amounts {
  user_attribute: department
  allowed_values: ["finance", "leadership"]
}

explore: orders {
  label: "Orders"
  description: "Orders, with their customers"
  always_filter: {
    filters: [orders.created_date: "90 days"]
  }
  access_filter: {
    field: orders.region
    user_attribute: region
  }

  join: customers {
    type: left_outer
    relationship: many_to_one
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }

  join: customer_facts {
    relationship: one_to_one
    sql_on: ${customers.id} = ${customer_facts.customer_id} ;;
    fields: [customer_facts.order_count, customer_facts.is_repeat]
  }

  join: order_owner {
    from: customers
    view_label: "Owner"
    sql_on: ${orders.owner_id} = ${order_owner.id} ;;
    relationship: many_to_one
    required_access_grants: [can_see_amounts]
  }

  aggregate_table: daily_totals {
    query: {
      dimensions: [orders.created_date]
      measures: [orders.count, orders.total_amount]
      timezone: "UTC"
    }
    materialization: {
      datagroup_trigger: nightly
    }
  }
}

explore: customers {
  view_name: customers
  sql_always_where: ${customers.is_test} = FALSE ;;
  conditionally_filter: {
    filters: [customers.created_date: "1 year"]
    unless: [customers.id]
  }
}
