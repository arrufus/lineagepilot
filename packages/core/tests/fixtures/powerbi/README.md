# Power BI Project fixtures (tasks 9.6 and 9.7)

**Unconfirmed.** These files were written by hand from Microsoft's documentation, its published
JSON schemas and two Microsoft sample projects, as decided on 26 November 2026 (LP-253.6). Nobody
has opened and saved them in Power BI Desktop, which runs only on Windows, and on 1 January 2027
it was decided to leave them so (LP-253.17). The README and the guide say so. If they are ever
opened in Desktop, commit what it saves over these files, and treat any difference as a finding for
task 9.6 (the model) or 9.7 (the report).

What can be checked without Desktop is (LP-40d): each JSON file here, and in
`fixtures/impact-shop/powerbi`, is valid by the schema its `$schema` names. The schemas are in
`schema/`, pinned by commit and hash with every schema they refer to, from
[microsoft/json-schemas](https://github.com/microsoft/json-schemas), and
`tests/readers/powerbi/test_pbir_schema.py` validates the files against them offline. So do the
files the tests' helpers write. TMDL and the legacy `model.bim` and `report.json` have no schema
there, and a valid file can still be one Desktop would change when it saves it.

## What is here

- `shop/`: a Power BI Project, `Shop.pbip`, with its semantic model saved as TMDL
  (`Shop.SemanticModel/definition/`) and its report saved as PBIR (`Shop.Report/definition/`).
- `shop-bim/`: the same semantic model saved as TMSL, in `model.bim` (D-j), and the same report
  saved in the legacy format, `Shop.Report/report.json`.

The TMDL files use tabs and CRLF line endings, as Desktop writes them, and the JSON files 2-space
indentation (`.gitattributes` keeps them byte for byte). Every PBIR file with a `$schema` was
checked against Microsoft's schemas at commit `1abf6c6` of microsoft/json-schemas (27 November
2026).

## The model

| Table | Partition | What it reads |
|---|---|---|
| `Orders` | Snowflake navigation, then `Table.RenameColumns` and `Table.TransformColumnTypes` | `SHOP_DB.MARTS.FCT_ORDERS`: `ORDER_ID`, `CUSTOMER_ID`, `ORDER_DATE` and `AMOUNT`, renamed, and `STATUS` as it is |
| `Customers` | `Value.NativeQuery` on the Snowflake database `SHOP_DB` | `marts.dim_customers`: `customer_id`, `customer_name` and `region`, through the SQL's aliases |
| `Sales Targets` | `Sql.Database(Server, Database)`, both parameters, then a SQL Server navigation step, `Table.SelectColumns` and `Table.RenameColumns` | `ShopPlanning.dbo.SalesTargets`, by the literal parameter `Database` (D-l) |

- `Orders[Amount Band]` is a calculated column on `Orders[Amount]`.
- `[Total Sales]` reads `Orders[Amount]`, and `[Sales vs Target]` reads `[Total Sales]` and
  `'Sales Targets'[Target Amount]`. A comment in it names `'Orders'[STATUS]`, which must not be
  read.
- `relationships.tmdl` joins `Orders[Customer ID]` to `Customers[Customer ID]`. Relationships say
  nothing of what the model reads, so they are not read.

## The report

| Page | Visual | What it reads |
|---|---|---|
| Overview | a bar chart, sorted by its measure | `Customers[Region]` and `[Total Sales]` |
| Overview | a card | `[Sales vs Target]` |
| Overview | the page's filter | `Orders[Order Date]` |
| Details | a table, with a filter of its own | `Orders[Order ID]`, `Sum(Orders[Amount])` and `Customers[Customer Name]`; `Orders[Amount Band]` |
| Details | a text box | nothing |
| Both | the report's filter | `Orders[STATUS]` |

## Sources

- Microsoft's sample project, written by Desktop 2.128 (April 2024):
  <https://github.com/microsoft/Analysis-Services/tree/master/pbidevmode/fabricps-pbip/SamplePBIP>.
- The fabric-cicd sample, written by Desktop 2.140 (February 2025):
  <https://github.com/microsoft/fabric-cicd/tree/main/sample/workspace/ABC.SemanticModel>.
- The TMDL overview: <https://learn.microsoft.com/en-us/analysis-services/tmdl/tmdl-overview>.
- The Power BI Project's semantic model folder:
  <https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-dataset>.
- The Power BI Project's report folder:
  <https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report>, and Microsoft's
  report schemas: <https://github.com/microsoft/json-schemas/tree/main/fabric/item/report>.
- Microsoft's PBIR samples in microsoft/fabric-toolbox and microsoft/BCApps, and its legacy
  `report.json` samples in microsoft/Analysis-Services (`SamplePBIP/Sales.Report`) and
  microsoft/fabric-cicd.
- The connectors' pages: <https://learn.microsoft.com/en-us/power-query/connectors/snowflake>,
  <https://learn.microsoft.com/en-us/power-query/connectors/databricks-azure>,
  <https://learn.microsoft.com/en-us/power-query/connectors/google-bigquery> and
  <https://learn.microsoft.com/en-us/powerquery-m/sql-database>.

## What no Microsoft page shows, and so is a guess here

- Snowflake's navigation steps (`{[Name="…",Kind="Database"]}`, then `Schema`, then `Table`): they
  follow the Databricks page, which does show them. BigQuery's are guessed the same way.
- The target of `Value.NativeQuery` on Snowflake, a database (`{[Name="SHOP_DB"]}[Data]`).
- Whether Desktop writes `$schema` with `definition.pbism`'s version `4.0`, and the
  `compatibilityLevel` 1567.
- The step name `#"Removed Other Columns"`.
- `model.bim`'s top level, and `"kind": "m"` on a shared expression.
- `cultures/en-US.tmdl`, which Desktop writes, is left out.
- In the report: the theme's `reportVersionAtImport`, the choice of `cardVisual` and
  `clusteredBarChart`, the legacy `config`'s version 5.59, and the legacy filters' `howCreated`
  numbers.
