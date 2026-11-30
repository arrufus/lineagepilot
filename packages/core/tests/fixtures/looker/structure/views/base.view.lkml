view: base {
  extension: required
  sql_table_name: {% if _user_attributes['env'] == 'dev' %} dev.customers {% else %} analytics.customers {% endif %} ;;

  dimension: id {
    primary_key: yes
    sql: ${TABLE}.id ;;
  }

  dimension: name {
    sql: ${TABLE}.name ;;
  }
}
