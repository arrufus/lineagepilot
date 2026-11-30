project_name: "shop"

constant: schema {
  value: "analytics"
}

constant: orders_table {
  value: "@{schema}.orders"
}

constant: by_user {
  value: "{{ _user_attributes['schema'] }}"
}

local_dependency: {
  project: "core"
  override_constant: core_schema {
    value: "shop_core"
  }
}

remote_dependency: ga_block {
  url: "https://github.com/example/ga_block"
  ref: "v1.0"
}
