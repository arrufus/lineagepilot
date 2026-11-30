project_name: "shop"

constant: schema {
  value: "analytics"
  export: override_optional
}

constant: table_suffix {
  value: "{{ _user_attributes['suffix'] }}"
}

local_dependency: {
  project: "shared"
  override_constant: schema {
    value: "shared_analytics"
  }
}

remote_dependency: marketing {
  url: "https://github.com/example/marketing-lookml"
  ref: "4c2b1f0"
}

localization_settings: {
  default_locale: en
  localization_level: permissive
}
