view: scoped {
  sql_table_name: @{by_user}.events ;;

  dimension: id {
    sql: ${TABLE}.id ;;
  }

  dimension: kind {
    sql: ${TABLE}.@{undefined_constant} ;;
  }
}
