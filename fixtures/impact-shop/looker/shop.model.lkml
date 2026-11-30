# The Phase 9 acceptance scenario (task 9.9): a LookML view and explore on the mart, orders
connection: "warehouse"

include: "*.view"

explore: orders {
  label: "Orders"
}
