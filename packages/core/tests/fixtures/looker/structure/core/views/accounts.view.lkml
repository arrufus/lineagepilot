view: accounts {
  sql_table_name: @{core_schema}.accounts ;;

  dimension: id {
    sql: ${TABLE}.id ;;
  }
}
