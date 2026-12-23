# Power BI held-out corpus

These labels are for scoring the Power BI Project reader on repositories it was not built from. They were made blind, before the reader existed. The reader was measured on them once, after it was frozen, on 30 November 2026 (task 9.9).

## The result

**On 646 links in 11 unseen repositories, the frozen reader got 437 right: a miss rate of 32.2%. It made 4 false positives, 0.6% of the links. Three of the repositories read their dbt models through connectors the reader does not read (task 9.6), and hold 139 of the 208 misses; without them, 69 of 495 links are missed, 13.9%.**

The sample is small: 11 repositories, two of them tool examples with synthetic projects, and one of them is 30% of the links. Read every figure with its sample size, per repository and per unit.

| What the reader did | Links | |
|---|---|---|
| Correct: the right unit, reading exactly the labelled dbt nodes, or nothing where nothing is right | 437 | 67.6% |
| Said "unknown" where only unknown is right | 1 | 0.2% |
| Said "unknown", at the line that caused it | 28 | 4.3% |
| Linked the unit, but to no dbt node, with no unknown at it | 129 | 20.0% |
| Said nothing: no node, no unknown | 18 | 2.8% |
| Linked, with nodes missing or extra | 28 | 4.3% |
| Linked where the label expects no read: a false positive | 4 | 0.6% |
| An unknown where the label expects no read | 1 | 0.2% |
| Unknowns no label expects | 0 | |

The default setting, the whole workspace, gives the same result as the labels' folders, link for link.

| Reader | Correct | Miss rate | Sample |
|---|---|---|---|
| **Phase 9, frozen** | **437 of 646** | **32.2%** | **11 repositories, labelled blind** |
| Without the 86 labels marked `UNSURE:` | 430 of 560 | 23.0% | |
| Without the three repositories on PostgreSQL, Athena and Trino | 425 of 495 | 13.9% | 8 repositories |
| Links that expect `resolved` only | 371 of 574 | 35.4% | 66 of the 71 that expect `none` are right |
| Looker, Phase 9, for comparison | 452 of 493 | 8.3% | [../looker/](../looker/README.md) |
| Lightdash, Phase 9, for comparison | 1,565 of 1,722 | 8.9% | [../lightdash/](../lightdash/README.md) |

| Repository | Links | Correct | Misses | Connector |
|---|---|---|---|---|
| dhruvpuri-goswami/LineageLens | 191 | 151 | 39, 30 of them `UNSURE:` | Snowflake |
| eric-data-ai/amazon-voc-pipeline | 91 | 85 | 6 | BigQuery |
| joeip0411/job_listing | 79 | 7 | 72 | Athena, not read |
| Boaxes/Pets-Central | 69 | 65 | 4 | Snowflake |
| AyanMulaskar223/olist-modern-analytics-platform | 53 | 49 | 4 | Snowflake |
| Artem-ne-Artem/pp_flights | 52 | 3 | 49 | PostgreSQL, not read |
| nick-st-coder/olist-intelligence | 38 | 35 | 3 | BigQuery |
| garcialuis23/2024_medalists_all | 24 | 20 | 4 | Snowflake |
| sonbaoharryson/Data_Engineer_JobPulse_Project | 20 | 2 | 18 | Trino, not read |
| vilim-cro/Financial-Transactions-Analytics-Platform | 16 | 16 | 0 | BigQuery |
| exploreomni/Data-Model-Accelerator | 13 | 4 | 9 | Snowflake, native query |

| Unit | Links | Correct | Miss rate |
|---|---|---|---|
| `table` | 186 | 97 | 47.8% |
| `measure` | 398 | 298 | 25.1% |
| `page` | 62 | 42 | 30.6%, and 1 rightly unknown |


## Why it misses

Every link's outcome is in [results/rescored.json](results/rescored.json). The 208 misses have these causes:

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 139 | Every miss in the three repositories whose tables read through `PostgreSQL.Database`, `AmazonAthena.Databases` or `Trino.Contents`. Task 9.6 reads four connectors. Each table that reads through another is an unknown that names its connector; the tables built on those, such as automatic date tables, and the measures and pages on them read nothing. 28 of the links are unknowns, 111 read nothing | Unknown, or nothing | LP-d6m, the owner's decision |
| 30 | LineageLens's tables read Snowflake views dbt does not build, followed to dbt models only through the views' committed DDL: all marked `UNSURE:`, with the measures and pages on them | Nothing | None: the labels are unsure |
| 17 | A measure that counts a table's rows names the table alone, `COUNTROWS('Orders')`. By 9.6 that reads rows only, so the measure reads nothing; the labels' convention is that it reads the table's nodes. Measures and pages built on such measures miss the same nodes | Nothing, or nodes missing | LP-ngf, fixed: [After the fixes](#after-the-fixes) |
| 9 | A native query's columns over CTEs cannot be traced, so each reads all four of its sources (exploreomni) | Extra nodes | LP-f9r and LP-8xgs, fixed: [After the fixes](#after-the-fixes) |
| 5 | A table that joins another table's query by `Table.NestedJoin`, after local Excel files, is not linked, nor are the 4 pages on it (eric-data-ai) | Nothing, or nodes missing | LP-9r9, fixed: [After the fixes](#after-the-fixes) |
| 3 | A field parameter: the reader reads its `NAMEOF` measures through its display column, where the labels read them through the table. 2 are false positives | **False positive** (2), nothing (1) | LP-wl7, fixed: [After the fixes](#after-the-fixes) |
| 2 | Two columns the M computes, under `Table.TransformColumnNames(Kept, Text.Lower)`, which the reader does not follow, so they read their table whole. The measures on them are false positives (Boaxes) | **False positive** | LP-1mi, fixed: [After the fixes](#after-the-fixes) |
| 2 | Report-level measures in `reportExtensions.json` are not read (LineageLens) | Nothing | LP-hd1, fixed: [After the fixes](#after-the-fixes) |
| 1 | A calculated `CALENDARAUTO()` table, marked `UNSURE:` (eric-data-ai) | Nothing | None |

**The false positives are 4 of 646 links, 0.6%,** under G2's ceiling of 2%: two field-parameter measures and two measures on columns M computes.

## Columns

The labels map 1,355 fields to dbt columns: each table's columns, each measure's, and each page's. The reader reads the same columns for 555 of them, 41.0%; 54.6% of the 1,016 outside the three repositories on connectors it does not read.

| Fields | What the reader read |
|---|---|
| 555 | The labelled dbt columns |
| 350 | No dbt column: 339 in the three repositories on connectors the reader does not read, 11 in LineageLens |
| 205 | A dbt column the manifest does not document, with an unknown that says so: nick-st-coder and vilim-cro, which commit no catalog |
| 172 | Their tables whole, after a step the reader does not follow: 146 in Boaxes (`Table.TransformColumnNames`; LP-1mi, fixed: [After the fixes](#after-the-fixes)), 19 in exploreomni (the native query), 7 elsewhere |
| 38 | Nothing: the unit is one the reader did not find |
| 25 | Other dbt columns than the label's |
| 10 | A field the reader does not find |

## After the fixes

The fixes below were made after reading this corpus, so **the runs are not new out-of-sample results**, and they are on a changed reader, not the frozen one. A reader tuned on this corpus needs a fresh one to measure it.

### Column names lowercased, and data written in the query (LP-1mi, 20 December 2026)

Boaxes lowercases each table's column names with `Table.TransformColumnNames(Kept, Text.Lower)`. Columns are matched in any case, so a step that only changes their case keeps each column's source. The reader now follows it with `Text.Lower`, `Text.Upper` or `Text.Proper`, written alone or as `each Text.Lower(_)`. Any other function over the names still makes the columns unknown.

The two false positives were not that step's. `dim_store`'s `tile_x` and `tile_y` come from a `#table` written in the query, merged by `Table.NestedJoin` and expanded. The reader did not know the nested table's columns, so they read `dim_stores` whole. A table written in the query reads nothing from dbt, so the columns expanded from it now read no dbt column.

[results/after-column-case.json](results/after-column-case.json) has the run, on the reader `75efb83b…7d39`. The two measures on those columns, Tile Column and Tile Row, are now correct: they read nothing, as labelled. So 439 links are correct, 206 are misses, 31.9%, and the false positives are 2 of 646, 0.3%, both the field parameter's (LP-wl7). At column level, 571 fields are right, where 555 were. 128 fewer read their tables whole, 44 where there were 172. Of Boaxes's 146, 16 now read the labelled columns and 112 a column its manifest does not document. The other 18 still read their tables whole: they are in two tables appended to a second query with `Table.Combine`, and in two columns of `dim_date` added with `Table.AddColumn`.

### A measure that counts a table's rows (LP-ngf, 20 December 2026)

`COUNTROWS('Orders')` names a table alone. Task 9.6 read that as the table's rows and not its columns, so such a measure read no dbt node. The labels' convention is that it reads the table's nodes: a change to the model, or its removal, changes the count. A measure now reads at node level each table it names alone and names none of the columns or measures of. A change to any of that table's columns then reaches the measure, and its table of measures reads the table. A table the measure also names a column of, as `SUMX(Orders, Orders[Amount])` does, is still read through that column only.

A calculated column that counts a table's rows reads nothing at node level, as the labels have it. Boaxes's `dim_date[has_normal_volume]`, `CALCULATE(COUNTROWS(fct_sale_line)) >= 100`, "reads no dbt column" in its label, and the measures built on it read `dim_date` only. Reading it as the measures are read would put 4 of those links wrong.

[results/after-table-rows.json](results/after-table-rows.json) has the run, on the reader `ad33e05e…2d8d`. The 17 links the issue named change outcome, from miss to correct, in the 5 repositories it named: 16 measures and a page. None goes the other way. So 456 links are correct, 189 are misses, 29.3%, and the 2 false positives are as they were. The columns are as in the last run: a count of rows reads no column.

### Measures a report defines (LP-hd1, 21 December 2026)

A PBIR report can define measures of its own, in `definition/reportExtensions.json`, each on a table of its model. The reader now reads them as the model's measures are read: each is a measure of its table, reads what its DAX names, of the model and of the report's other measures, and the pages that use it read it. A page may name such a measure with `"Schema": "extension"`, as Microsoft's schema has it, or without, as LineageLens does.

[results/after-report-measures.json](results/after-report-measures.json) has the run, on the reader `285c31d4…7112`. LineageLens's two, Net Sales Label and Discount Alert Colour, change from miss to correct, as `heuristic`, the confidence of the table name they reach. None goes the other way. So 458 links are correct, 187 are misses, 28.9%, and the 2 false positives are as they were. At column level 574 fields are right, where 571 were: the two measures' columns, and the Executive Overview page's, which uses Discount Alert Colour.

### Field parameters (LP-wl7, 21 December 2026)

A field parameter is a calculated table of rows like `("Total Orders", NAMEOF([Total Orders]), 0)`. Its fields column, the one with the `ParameterMetadata` extended property, holds the fields; the others hold each row's name and order. The reader read the whole table's DAX into each column, so the display column read the measures, and so did the measures that show the selected field's name. It now reads the fields through the fields column only, and the table reads the tables those fields read, through the measures they name, as the labels' convention has it.

[results/after-field-parameters.json](results/after-field-parameters.json) has the run, with LP-hd1's change too, on the reader `651c245a…7f3e`. The 3 links the issue named change from miss to correct, in AyanMulaskar223/olist-modern-analytics-platform: the `Performance Metrics` table, which now reads `fct_order_items`, and the measures `Title Product Performance` and `Title State Distribution`, which read nothing. None goes the other way. So 461 links are correct, 184 are misses, 28.5%, and **no link is a false positive**, where 2 were. The columns are as in the last run: 574 fields are right. The other field parameters score as before: LineageLens's two were right already, as their measures are on a table that reads dbt, and pp_flights's five read through a connector the reader does not read.

### A file's data joined to a dbt table (LP-9r9, 22 December 2026)

eric-data-ai's `AsinProduct` starts from `fData`, a folder of Excel files. It then merges `bAsinReview`, whose query reads `dim_asinreview`, with `Table.NestedJoin(..., {"ASIN"}, bAsinReview, {"ASIN"}, "bAsinReview", JoinKind.RightOuter)`. The reader returned a join whose first table is no dbt table's as no dbt table's, so it dropped the second table. A join, nested or not, now reads what its second table reads when its first is data of the query's own. The first table's columns read no dbt column, except its keys in an `Inner` or `RightOuter` join. Each value such a join keeps in them is one of the second table's keys, so each key reads the second table's key.

[results/after-file-joins.json](results/after-file-joins.json) has the run, on the reader `004cc49b…be3b` at `5bd9068`. The 5 links the issue named change from miss to correct. One is the table `AsinProduct`, which now reads `dim_asinreview`. The others are the four pages Overview, Scene Analysis, Friction Analysis and Motivation Analysis, which use its `ASIN`. None goes the other way. So 466 links are correct, 179 are misses, 27.7%, and no link is a false positive. At column level 579 fields are right, where 574 were. The labels map the pages' `AsinProduct.ASIN` to `dim_asinreview`'s, as the key now reads it, and the table's own fields.

### Columns through CTEs that select a star (LP-f9r, 22 December 2026)

exploreomni's `Invoices` is a native query over four sources. Its CTE `invoice_versions` is `SELECT *, ROW_NUMBER() OVER (PARTITION BY TENANT_ID, INVOICE_ID ORDER BY SEQUENCE DESC) AS RN FROM RAW.INVOICE_CDC`, and `invoices` is `SELECT * FROM invoice_versions WHERE RN = 1 AND NOT IS_DELETED`. Without a catalog, sqlglot's lineage stops at the first, so none of the columns that come through `invoices` was traced. Each read all four sources whole. The tracer (`readers/common/sql_columns.py`) now traces such a column on the query as written: to the select's column of its name, or through its one `*` to its one source, by name. A CTE's name means the nearest `WITH` that defines it.

[results/after-cte-stars.json](results/after-cte-stars.json) has the run, on the reader `9c90e31b…9a28` at `21b8933`. The measure `Paid Cents` changes from miss to correct: it now reads `PAYMENT_CDC` alone. None goes the other way. So 467 links are correct, 178 are misses, 27.6%, and no link is a false positive. At column level 589 fields are right, where 579 were. 10 of `Invoices`'s 13 columns are right, where 1 was, and so is `Paid Cents`'s. 29 fields read their tables whole, where 44 did.

The issue's other 8 measures still read extra nodes, through `Net Cents`. `Invoices` adds `NET_CENTS` after the query with `Table.AddColumn(Source, "NET_CENTS", each [AMOUNT_CENTS] + …)`, and the reader gives a column that `Table.AddColumn` adds an unknown source. So it still reads the query's four sources. Those are LP-8xgs. The Looker corpus scores as before: 460 of 493 links, and the same rows.

### A column `Table.AddColumn` adds (LP-8xgs, 22 December 2026)

`Invoices` adds two columns after its native query: `NET_CENTS`, `each [AMOUNT_CENTS] + (if [ADJUSTMENT_CENTS] = null then 0 else [ADJUSTMENT_CENTS])`, and `INVOICE_MONTH`, `each Date.StartOfMonth([INVOICE_DATE])`. The reader gave a column that `Table.AddColumn` adds an unknown source, so each read the query's four sources. It now reads the columns its `each` names, through the steps before it, when the `each` is made of them, values, operators, `if`, `try` and the library's functions of values. An `each` that names the row whole, another step, or a function of the model's own M, as eric-data-ai's `fxMatchType` is, still gives an unknown source.

[results/after-added-columns.json](results/after-added-columns.json) has the run, on the reader `ab3b6c3e…cebc` at `7dfc62b`. The 8 measures change from miss to correct: Revenue Cents, Outstanding Cents, Payment Rate, All Segment Revenue Cents, Share All Segments, Posted Revenue Cents, Posted Intersection Cents and Scenario Revenue Cents. None goes the other way. So 475 links are correct, 170 are misses, 26.3%, and no link is a false positive. At column level 602 fields are right, where 589 were:

- all 13 of `Invoices`'s columns;
- the 8 measures, and the page Billing Overview;
- olist-modern-analytics-platform's `Date`, whose `Day Name` is added from `Day No`.

Boaxes's two `dim_date` columns now read the dbt columns their `each` names. They are not in its manifest's docs, as Boaxes commits no catalog, so they still miss. 22 fields read their tables whole, where 29 did.

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`e5c3d07`) before any scoring rule was written or a label read: `096deeee…`, over the reader and its linkers, the shared reading code, the parsers it reads with and the SQL dialects. Every run below has that hash.
2. **The dbt graph.** The reader links M navigation and native SQL to the relations of the dbt manifest. LineageLens commits two manifests, with their catalogs, which are used as they are. For the other projects the scorer writes the manifest `dbt parse` would write from the files ([../dbt_files.py](../dbt_files.py)) and indexes it as the extension does. The target database and schema each project builds into are recorded in [targets.json](targets.json), each with where it was found: a committed profile or its example, `.env.example`, or, where no file says, the database and schema the M navigation names, as the user's real manifest would. The owner chose this on 30 November 2026.
3. **Scored on the graph,** as for Looker and Lightdash ([../bi.py](../bi.py) and [tool.py](tool.py)). A table reads what its partitions read, and a calculated table what its DAX names; the read says which columns are a calculated table's own. A measure and a page read what their fields reach, and a bare table all of that table. An unknown about a whole file answers a label in that file's folder that expects unknown: a report bound to the service is unknown at its `definition.pbir`, beside its pages.
4. **Two scans:** in the folders each label names, and with the default, the whole workspace.
5. **The scorer, corrected after reading the first run.** [results/first.json](results/first.json) is the first run of the reader on that hash: 412 correct, 233 misses (36.1%) and 4 false positives. Reading it showed that a measure or page whose columns the manifest does not document read no dbt node, though the reader names the node in its unknown ("model.olist.fact_orders has no column 'price' in the catalog or the docs"), and the labels' measures and pages read their tables' nodes through each column. The scorer now counts the node the reader names there; the column is still counted as not documented. [results/rescored.json](results/rescored.json) is the same reader on the same clones, scored with the fix, and is the result reported here. Between the two runs 25 links changed outcome, all in nick-st-coder and vilim-cro and all from miss to correct.

## Counts

**11 repositories, 646 links: 186 tables, 398 measures, 62 pages.**

| `unit` | resolved | none | unknown | Links |
|---|---|---|---|---|
| `table` | 163 | 23 | 0 | 186 |
| `measure` | 353 | 45 | 0 | 398 |
| `page` | 58 | 3 | 1 | 62 |
| **All** | **574** | **71** | **1** | **646** |

86 links are marked `UNSURE:`.

| Repository | Model | Report | `definition.pbir` | `definition.pbism` | Tables | Measures | Pages | resolved | none | unknown | `UNSURE:` |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Artem-ne-Artem/pp_flights | TMDL | PBIR | 4.0 | 4.2 | 14 | 35 | 3 | 48 | 4 | 0 | 48 |
| AyanMulaskar223/olist-modern-analytics-platform | TMDL | PBIR | 4.0 | 4.2 | 12 | 33 | 8 | 47 | 6 | 0 | 0 |
| Boaxes/Pets-Central | TMDL | PBIR | 4.0 | 4.2 | 9 | 54 | 6 | 67 | 2 | 0 | 0 |
| dhruvpuri-goswami/LineageLens | TMDL | PBIR and report.json | 4.0 and 1.0 | 4.2 | 38 | 126 | 27 | 187 | 3 | 1 | 37 |
| eric-data-ai/amazon-voc-pipeline | TMDL | PBIR | 4.0 | 4.2 | 12 | 73 | 6 | 46 | 45 | 0 | 1 |
| exploreomni/Data-Model-Accelerator | TMSL | PBIR | 4.0 | 1.0 | 3 | 9 | 1 | 12 | 1 | 0 | 0 |
| garcialuis23/2024_medalists_all | TMDL | PBIR | 4.0 | 4.2 | 8 | 13 | 3 | 23 | 1 | 0 | 0 |
| joeip0411/job_listing | TMDL | report.json | 4.0 | 4.0 | 55 | 22 | 2 | 72 | 7 | 0 | 0 |
| nick-st-coder/olist-intelligence | TMDL | PBIR | 4.0 | 4.2 | 6 | 29 | 3 | 38 | 0 | 0 | 0 |
| sonbaoharryson/Data_Engineer_JobPulse_Project | TMDL | PBIR | 4.0 | 4.2 | 16 | 2 | 2 | 18 | 2 | 0 | 0 |
| vilim-cro/Financial-Transactions-Analytics-Platform | TMDL | PBIR | 4.0 | 4.2 | 13 | 2 | 1 | 16 | 0 | 0 | 0 |

### Formats

- **Semantic models: 14.** 13 are TMDL (`*.SemanticModel/definition/*.tmdl`) and 1 is TMSL (`model.bim`, `definition.pbism` version 1.0). The `definition.pbism` versions are 4.2 (12 models), 4.0 (1) and 1.0 (1).
- **Reports: 19.** 17 are PBIR (`*.Report/definition/`). 2 are the legacy `report.json`: `joeip0411/job_listing`, bound `byPath` with `definition.pbir` version 4.0, and LineageLens's RegionalScorecard, bound `byConnection` (a live connection) with version 1.0. All the other reports are version 4.0 and bound `byPath`.
- **PBIR schema versions in `$schema` URLs:**
  - `definitionProperties` (definition.pbir): 2.0.0
  - `page`: 1.0.0, 2.0.0, 2.1.0
  - `visualContainer`: 1.0.0, 2.0.0, 2.4.0, 2.5.0, 2.7.0, 2.9.0, 2.11.0, 2.12.0, 2.14.0. Version 2.14.0 was not yet published in microsoft/json-schemas when the labels were made.
  - `report`: 3.0.0 to 3.3.0
  - `pagesMetadata`: 1.0.0, 1.1.0
  - `versionMetadata`: 1.0.0
  - `bookmark`: 1.4.0, 2.0.0
  - `bookmarksMetadata`: 1.0.0
  - `reportExtension`: 1.0.0
  - `visualContainerMobileState`: 2.2.0
  - Also: `semanticModel/definitionProperties` 1.0.0 and `pbipProperties` 1.0.0
  - Some projects declare no `$schema` in `definition.pbir` or `definition.pbism`.
- **Connectors of the tables that read dbt:** Snowflake in 5 repositories, BigQuery in 3, and PostgreSQL, Amazon Athena and Trino in 1 each. 7 tables use `Value.NativeQuery`.

Each label records its forms in `formats`, as described in [Label format](#label-format).

## How it was chosen

1. **Formats from Microsoft's documentation.** The forms were read from learn.microsoft.com:
   - Power BI Desktop projects: the project, the semantic model folder and the report folder;
   - the TMDL overview;
   - Microsoft's JSON schemas in microsoft/json-schemas, `fabric/item/...`.

   `formats_read_from` in [repos.json](repos.json) lists the pages and what each says.
2. **Six GitHub code searches, written down before any was run.** They ran on 2026-11-26, in this order, with `--limit 100`:
   1. `Snowflake.Databases` in `.tmdl` files
   2. `GoogleBigQuery.Database` in `.tmdl` files
   3. `Databricks.Catalogs` in `.tmdl` files
   4. `Value.NativeQuery` in `.tmdl` files
   5. `datasetReference` in files named `definition.pbir`
   6. `Snowflake.Databases` in files named `model.bim`
3. **Hits taken in the order returned.** None was skipped for being easy or hard. Each search stopped at its third repository taken, or ran dry at its last hit.
4. **The bar.** A repository was taken only if it holds a Power BI Project (`.pbip`, `*.SemanticModel`, `*.Report`) and a dbt project, and at least one table's partition reads a relation that the repository's own dbt project builds or declares as a source. Power Query parameters were resolved at their literal values. A repository was also turned down if it was:
   - a fork;
   - an unchanged copy of a Microsoft or dbt Labs sample;
   - over 200 MB of files at HEAD;
   - holding only `.pbix` files.

   Repositories in the microsoft, MicrosoftDocs, PowerBI, pbi-tools and dbt-labs organisations were passed over and not counted.
5. **Stopping points.**

   | Search | Stopped | Taken |
   |---|---|---|
   | 1 | after hit 18 | 3 |
   | 2 | after hit 9 | 3 |
   | 3 | ran dry at hit 100 | 0 |
   | 4 | after hit 40 | 3 |
   | 5 | ran dry at hit 100 | 1 |
   | 6 | ran dry at hit 17 | 1 |

   That is 11 repositories, past the aim of 10, so no further search was needed.
6. **Turned down.** 114 candidates were turned down, and 4 Microsoft repositories were passed over.
   - 111 had no dbt project.
   - `hquantran/soccer-analytics` has a dbt project, but its only Power BI content is a loose `.tmdl` file.
   - `sigmacomputing/sigma-migration-skills` has `model.bim` fixtures, but no Power BI Project reads its only dbt project.
   - `simon-jd/SponsorAtlas` was taken at search 4, hit 18, and labelled, then turned down before any label was kept. Its tables read local Parquet snapshots at the literal value of the parameter `SourceMode` (`"Parquet"`). Only the other branch, `"Snowflake"`, queries the dbt marts. Search 4 then went on to hit 40.

   10 of the repositories examined also hold `.pbix` files, but none of them has a dbt project. No repository holding only `.pbix` files was seen: code search matches text, so such a repository cannot be a hit.
7. **Pinned and fetched as data.** Each repository is pinned to the 40-character SHA of its default branch's HEAD when it was checked. It was fetched the way [../score.py](../score.py) `fetch` does:
   - `git init`, `remote add`, then `GIT_LFS_SKIP_SMUDGE=1 git fetch --depth 1 origin <sha>` and a checkout of `FETCH_HEAD`;
   - no submodules;
   - `core.hooksPath` set to an empty folder;
   - into a scratch folder outside this repository.

   Nothing from a repository was imported, executed or installed. [repos.json](repos.json) has the searches, every hit examined, the stopping points, each candidate turned down with its reason, the totals and the conventions.

## How it was labelled

1. **Blind.** The labeller read only:
   - this repository's corpus layout and scorer;
   - the Airflow corpus's method;
   - three sections of the Dagster corpus's README ("How it was chosen", "How it was labelled" and "Label format") and its `repos.json`;
   - Microsoft's documentation and schemas;
   - the candidate repositories' own files.

   It did not read the reader, its design, its tests or any other corpus's labels or results.
2. **Every unit.** Every table, every measure (including report-level measures in `reportExtensions.json`) and every report page in the scan paths is a link. That includes units that read nothing from dbt, so that a link found where none should be can be counted.
3. **Tables by eye.** The dbt nodes each table's partition reads, and the dbt columns each of its columns reads, were worked out by eye. The labeller read:
   - the M: navigation steps, shared expressions, references to other queries, renames, added columns;
   - the native SQL;
   - the dbt project's own rules: `dbt_project.yml` `+database`, `+schema` and `+alias`, `config()` blocks, an overridden `generate_schema_name`, a committed profile or other committed configuration, and a committed `target/manifest.json`.

   Where a name comes only from an environment variable or an uncommitted profile, the reason says it was not checked.
4. **Measures and pages followed mechanically, then checked.** The labeller's own scripts did the following:
   - read TMDL, TMSL, PBIR and `report.json` as text;
   - tokenised DAX references;
   - followed measures through measures to columns, and pages through every field reference in their visuals.

   Every set they gave was checked by eye. The scripts are not the reader.
5. **`unknown` only where the files cannot tell.** One page expects `unknown`. Its report is bound by a live connection to a model in the Power BI service.
6. **`UNSURE:`** marks doubtful matches:
   - **pp_flights, 48 links.** Its tables read `dbt_rep.<model>`, while the committed dbt profile would build `bookings_rep.<model>`.
   - **LineageLens, 37 links.** Its tables read Snowflake views that dbt does not build, followed to the dbt models their committed DDL selects from.
   - **amazon-voc-pipeline, 1 link.** A `CALENDARAUTO()` table.

   Measures, pages and calculated tables whose dbt nodes come through an `UNSURE:` table inherit the mark.
7. **Conventions.** The rules for names, lines, column mapping, field parameters, calculated tables, DAX references, page fields and `expect` are listed in `conventions` in [repos.json](repos.json).

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name", "url": "https://github.com/owner/name", "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "scan": {"paths": ["<folders holding the Power BI Project, relative to the root>"], "workspace": "."},
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "formats": {"model": "tmdl | tmsl", "report": "pbir | report.json", "pbir_version": "<definition.pbir version>",
              "pbism_version": "<definition.pbism version>", "schemas": ["<every $schema URL in the projects' JSON files>"]},
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "powerbi_projects": ["<folders holding a .pbip, *.SemanticModel or *.Report>"],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": [
    {"id": "<unit>:<semantic model or report>/<name>", "unit": "table | measure | page",
     "name": "<as Power BI shows it>", "file": "<path>", "line": 0,
     "nodes": ["<model name, or source:<source>.<table>>"], "other_nodes": [],
     "fields": {}, "model_fields": [], "columns": [{"node": "...", "column": "..."}],
     "report": null, "semantic_model": "<the semantic model folder>",
     "expect": "resolved | none | unknown", "unknown_reason": null, "reason": "<how it was worked out; starts with UNSURE: when unsure>"}
  ]
}
```

When a repository mixes forms or versions, `formats` joins them with ` + `. `pbism_version` is a key added to the requested format. `other_nodes` would hold seeds and snapshots as `seed.<name>` and `snapshot.<name>`, but no Power BI table in the corpus reads one.

## The units

| `unit` | What it is | Its fields |
|---|---|---|
| `table` | Each table of a semantic model: the declaration in its `.tmdl` file, or its object in `model.bim` | `nodes`: the dbt nodes its partitions read. `fields`: for every column, `{"<column>": [{"node", "column"}]}`: the dbt columns it reads through its `sourceColumn` and the M renames, or through its DAX if it is calculated. A column read from no dbt column maps to `[]`. `columns` is left empty. |
| `measure` | Each DAX measure of a semantic model, and each report-level measure in a PBIR report's `reportExtensions.json` | `model_fields`: its direct DAX references, written `'Table'[Column]`, `[Measure]` or `'Table'` for a bare table. `nodes` and `columns`: what it reaches through them, following measures. |
| `page` | Each report page: a PBIR `page.json`, or a `sections[]` entry of `report.json` | `report` and `semantic_model`, the latter from `definition.pbir` `datasetReference`. `fields`: for each visual, by name, every `Table.Field` it uses: query, sort, filters, formatting. Page-level filters are listed under `page.json`. `nodes` and `columns`: what those fields reach. |

The tables come in these kinds:

| Kind | Tables |
|---|---|
| M navigation, including M that reads another query or a view | 107 |
| Native-query partitions | 7 |
| Power BI auto date tables (`LocalDateTable_*`) | 48 |
| Date table templates | 4 |
| Field parameters | 8 |
| Calculation groups | 3 |
| Measures-only tables | 4 |
| Other calculated tables | 5 |

Two of the measures are report-level.

`expect` is:
- `resolved` when the unit reaches at least one dbt node;
- `none` when it reaches none: a table reading Excel files or a non-dbt table, a calculation group, a measure over such tables;
- `unknown` when the files cannot tell.

## Limits

- **One labeller, not two.** Nobody checked the labels independently, and 86 are marked `UNSURE:`.
- **Uneven weight.** `dhruvpuri-goswami/LineageLens` holds 191 of the 646 links: it is a lineage tool's synthetic samples, with four semantic models and nine reports. `pp_flights`'s 52 links rest almost entirely on one doubtful schema match. `joeip0411/job_listing` has 42 auto date tables. Pooled results should also be read per repository.
- **Two repositories are tool examples with synthetic projects.** `exploreomni/Data-Model-Accelerator` and LineageLens meet the bar and were taken in order. Their projects may be tidier, or deliberately trickier, than projects in use.
- **Few rightly unknown links.** Only 1 link expects `unknown`, so the corpus says little about how a reader handles links that are rightly unknown.
- **The mix leans to Snowflake and BigQuery,** and to TMDL and PBIR. The Databricks search ran dry, and only one TMSL model and two legacy `report.json` reports are in it.
- **Some choices are conventions, recorded in `repos.json`:**
  - a bare table reference in DAX reaches all of that table's nodes;
  - a field parameter's display column reads nothing;
  - links through a view outside dbt count, marked `UNSURE:`;
  - a parameter is resolved at its literal value. That turned `simon-jd/SponsorAtlas` down: at the literal value its tables read local files.

  A reader built on other reasonable choices will differ on these links. The `UNSURE:` marks let the score be read without them.
- **The labels hold names, paths and short quotes from public repositories.** Review them before this repository goes public.
