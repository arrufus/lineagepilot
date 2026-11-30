# Awkward but valid LookML: every form the grammar allows
view:: doubled_colons { label :"spaced colon" }
view: tight{dimension:a{type:number sql:${TABLE}.a;;}}
view: negatives {
	dimension: offset {
		precision: - 5
		sort_order: -1
	}
}
view: lists {
  e1: []
  e2: [ ]
  values: [a, "b c", d]
  leading: [, a, b]
  trailing: [a, b,]
  both: [,a,]
  pairs: [x: "1", y: z, sql: SELECT 1 ;;]
  spread: [
    a,  # a comment inside a list
    b
    , c
  ]
}
view: values {
  empty_block: { }
  hash_inside: a#b
  semicolon_inside: string;
  quote_inside: a"b
  bracket_inside: a[b
  quoted: "say \"hi\" and a \\ backslash"
  multiline: "first
second"
  braces_in_string: "{ } [ ] , : ;; #"
  unicode: "naïve ✓ — ü"
  sql:SELECT "#" AS not_a_comment, '{' AS brace;;
  html:

    <b>{{ value }}</b>
  ;;
  expression: ${a} + ${b} ;;
}  # a comment after a brace
# the last line is a comment
