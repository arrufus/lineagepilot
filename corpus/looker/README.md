# Looker held-out corpus

Ten public repositories that hold LookML and the dbt project it reads, labelled blind with the links a careful person expects. The Looker reader was measured on them once, after it was frozen, on 30 November 2026 (task 9.9).

The four planned searches gave 4 repositories, short of the aim of 10. [Amendment 1](#amendment-1) continued the one productive search and brought the corpus to 10.

## The result

**On 493 links in 10 unseen repositories, the frozen reader got 452 right: a miss rate of 8.3%. It made 2 false positives, 0.4% of the links.**

| What the reader did | Links | |
|---|---|---|
| Correct: the right unit, reading exactly the labelled dbt nodes, or nothing where nothing is right | 452 | 91.7% |
| Said "unknown", at the line that caused it | 7 | 1.4% |
| Said nothing: no node, no unknown | 29 | 5.9% |
| Linked, with nodes missing | 3 | 0.6% |
| Linked where the label expects no read: a false positive | 2 | 0.4% |
| Unknowns no label expects | 0 | |

The default setting, the whole workspace, gives the same result as the labels' folders, link for link.

| Reader | Correct | Miss rate | Sample |
|---|---|---|---|
| **Phase 9, frozen** | **452 of 493** | **8.3%** | **10 repositories, labelled blind** |
| Without the 16 labels marked `UNSURE:` | 436 of 477 | 8.6% | |
| Without `Prithv10/edc-looker-etl-qa-branch` | 92 of 97 | 5.2% | One repository holds 396 of the 493 links |
| Links that expect `resolved` only | 369 of 408 | 9.6% | 85 links expect `none`, and 83 of them are right |
| Dagster, Phase 8, for comparison | 16 of 110 | 85.5% | [../dagster/](../dagster/README.md) |
| Airflow, Phase 5, for comparison | 17 of 106 | 84.0% | [../airflow/](../airflow/README.md) |

The sample is thin where it matters. One repository is 80% of the links, and none expects `unknown` (see [Limits](#limits)). So read the results per repository and per unit too:

| Repository | Links | Correct | Misses |
|---|---|---|---|
| Prithv10/edc-looker-etl-qa-branch | 396 | 360 | 36 |
| bachirdw/dbt.notlimitail-unlimitail- | 30 | 30 | 0 |
| Kaelio/ktx | 23 | 23 | 0 |
| ayush-ranjan-official/people-analytics-warehouse | 12 | 11 | 1 |
| OBBoO/ga4-dbt-lookml-project | 8 | 8 | 0 |
| ragurajakrishnan15/connecthub-product-analytics | 8 | 8 | 0 |
| jondiaz10/baseball-analytics-portfolio | 5 | 5 | 0 |
| kile-wei/looker_ecommerce | 5 | 5 | 0 |
| Hiflylabs/dbt_snowflake_artifacts | 4 | 0 | 4 |
| Mondertime/THC_Astrafy | 2 | 2 | 0 |

| Unit | Links | Correct | Miss rate |
|---|---|---|---|
| `view` | 200 | 175 | 12.5% |
| `explore` | 270 | 255 | 5.6% |
| `dashboard` | 23 | 22 | 4.3% |

Seven repositories are fully right. Of the 369 correct links that read dbt, 306 are `heuristic`, matched by a partial name, and 63 `inferred`, by a full one.

## Why it misses

Every link's outcome is in [results/rescored.json](results/rescored.json). The 41 misses have these causes:

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 31 | Prithv10's LookML reads its dbt models in several targets: most views in `gcp-us-central-1-qa-04-323821.spark_edcast_qa`, and 16 in per-customer datasets such as `aws-us-east-1-prod-01.edc_prod_analytics_customer_1998`. One manifest has one target, so those 16 views, the 13 explores on them alone, and 2 explores that join them are not linked | **Nothing** (29), nodes missing (2) | None: a limit of one manifest, as in the extension |
| 4 | Liquid inside one part of a table's name, `{{ _user_attributes['dataset'] }}_ARTIFACTS."MODEL_DAGS_DIM"`, makes the whole name unknown (Hiflylabs) | Unknown | LP-idv, fixed: [After the fixes](#after-the-fixes) |
| 3 | Liquid as a derived table's qualifier, `FROM {{_user_attributes['database']}}.c1_content_latest_metadata_vw`, is unknown, though `sql_table_name` matches the same as a partial name | Unknown | LP-idv, fixed: [After the fixes](#after-the-fixes) |
| 2 | A view name declared in two files, one reading a dbt model and one a table dbt does not build, is one node: the second is linked to the first's model | **False positive** | LP-kta |
| 1 | A LookML dashboard on an explore with `view_name: fct_headcount_daily` names its fields `fct_headcount_daily.x`, which the reader does not find in the explore | Nodes missing, 48 unknowns at the dashboard | LP-v8n, fixed: [After the fixes](#after-the-fixes). The dashboard still missed 1 node, for another cause (LP-qezc, fixed too) |

**The false positives are 2 of 493 links, 0.4%,** under G2's ceiling of 2%. Both are the same view name declared twice.

## Columns

The labels map 5,809 fields to the dbt columns they read. The reader reads the same columns for 407 of them, 7.0%. That figure mostly measures what the corpus's manifests document:

| Fields | What the reader read |
|---|---|
| 407 | The labelled dbt columns |
| 3,911 | A dbt column the manifest does not document, with an unknown that says so ("run dbt docs generate"). The repositories commit no catalog, and Prithv10's YAML documents 1 column of its 277 models |
| 958 | Nothing: the field's view is one of the 16 the reader did not link, above |
| 492 | No dbt column and no unknown. 428 are in Prithv10, every one from a measure whose filter is in the older block form, `filters: { field: performance_metric value: "..." }`: 136 such measures, about 38 that add them up, and 254 dashboard fields on them (LP-ngp, fixed: [After the fixes](#after-the-fixes)). 64 are Hiflylabs's fields, whose views are unknown (LP-idv, fixed: [After the fixes](#after-the-fixes)) |
| 41 | A field the reader does not find: 25 on the `view_name:` dashboard above (LP-v8n, fixed: [After the fixes](#after-the-fixes)), 16 in Prithv10 |

Of the 940 fields whose view the reader linked and whose dbt column the manifest documents, 407 are right: 43.3%. Without Prithv10, 406 of 627 fields are right, and 132 of the others name columns the manifest does not document. Two repositories are right field for field: OBBoO/ga4-dbt-lookml-project (104 of 104) and bachirdw/dbt.notlimitail-unlimitail- (67 of 67).

## After the fixes

The fixes below were made after reading this corpus, so **the runs are not new out-of-sample results**. A reader tuned on this corpus needs a fresh one to measure it, as the Airflow reader had.

### A measure's filters in the block form (LP-ngp, 20 December 2026)

`filters: { field: performance_metric value: "Total Completions" }` is the older form of `filters: [performance_metric: "Total Completions"]`, written once for each field. The reader now reads the fields it names as it reads the list form's, in either form or both, and through extends and refinements.

[results/after-block-filters.json](results/after-block-filters.json) has the run, on the reader `e1a80203…77b1`. Column level only, as expected: no link changes outcome, so both scans still give 452 correct, 41 misses and the 2 false positives. Of Prithv10's 428 fields that read no dbt column, 410 now read the labelled column. Prithv10's YAML does not document it, so these count under the 3,911's reason, now 4,321, and not as correct. Of the other 18, 17 are fields of the derived tables whose SQL has a Liquid qualifier, above (LP-idv), in their views or on dashboards. The last is a measure on a field its view does not have. 82 fields read no dbt column, where 492 did.

### A base view named by its `view_name:` (LP-v8n, 20 December 2026)

`explore: headcount { view_name: fct_headcount_daily }` makes `fct_headcount_daily` the explore's base view, and a dashboard on the explore names its fields `fct_headcount_daily.x`. The reader now finds the base view's fields by its `view_name:`, and still by the explore's own name.

[results/after-view-name.json](results/after-view-name.json) has the run, on the reader `bb3aef52…1169`. Again no link changes outcome: 452 correct, 41 misses and the 2 false positives. The dashboard hr_overview is still a miss, but it now misses 1 of its 8 nodes, where it missed 4. The one left is `dim_employee`, which only `tenure_band` reaches. That is a `case:` dimension, and the reader does not read its `when:` conditions: it reads a column named like the dimension, which the table does not have (LP-qezc). So `tenure_band` counts under "no catalog", and the reason's 4,321 is now 4,322. 28 of the dashboard's 29 fields read the labelled columns, where 4 did. In all, 431 fields are right, where 407 were, and 16 are not found, where 41 were, all in Prithv10.

### A `case:` dimension's `when:` conditions (LP-qezc, 20 December 2026)

A `case:` dimension has no `sql:`. Looker builds its SQL from the `sql` of each `when:`. The reader read such a dimension as a field with no SQL, so it read a column named like the dimension, which the table does not have. It now reads each `when:`'s SQL, and gives a `case:` dimension no column of its own name. Each `when:` is kept, where the second had merged onto the first as a refinement would. A refinement's `case:` takes the place of the base's.

[results/after-case-dimensions.json](results/after-case-dimensions.json) has the run, on the reader `94e3b751…785f`. One link changes outcome, from miss to correct: the dashboard hr_overview reads its 8 nodes, `dim_employee` through `tenure_band`, and its 29 fields. So 453 links are correct, 40 are misses, and the 2 false positives are as they were. All 23 dashboards are right, and ayush-ranjan-official/people-analytics-warehouse is the eighth repository to be right throughout. The corpus's two `case:` dimensions, `tenure_band` and `tenure_band_at_exit`, now read the labelled columns, in their views and on the dashboard: 434 fields are right, where 431 were.

### Liquid in a table's leading parts, in part or in a derived table (LP-idv, 20 December 2026)

The owner's decision of 28 November 2026 matched a `sql_table_name` whose leading parts are all Liquid, as a partial name. It now holds in two more places. One is where Liquid is only some of a leading part, as in Hiflylabs's `{{ _user_attributes['dbt_database'] }}.{{ _user_attributes['dataset'] }}_ARTIFACTS."MODEL_DAGS_DIM"`. The other is a derived table's SQL, where all its Liquid is in its tables' leading parts, as in Prithv10's `FROM {{_user_attributes['database']}}.c1_content_latest_metadata_vw`. Each such table is read as a partial name, and a derived table's columns are traced through it. Liquid anywhere else, in a condition, a column or a table's own name, still leaves the table unknown, and the Liquid is an unknown in every case.

[results/after-liquid-qualifiers.json](results/after-liquid-qualifiers.json) has the run, on the reader `13712712…2bb8`. The 7 links the issue named change outcome, from unknown to correct: Hiflylabs's 4 views and Prithv10's 3 derived tables. So 460 links are correct, 33 are misses, 6.7%, and the 2 false positives are as they were. No miss is now an unknown. The 33 are the 31 of the one-manifest limit above and the 2 links of the view declared twice (LP-kta). Hiflylabs is the ninth repository to be right throughout.

At column level, 441 fields are right, where 434 were. Of the 82 fields that read no dbt column, 81 now read the labelled column: Hiflylabs's 64, and Prithv10's 17 on its derived tables, in their views and on dashboards. Most of those columns are not in their manifest's docs, so the "no catalog" reason is now 4,393. The one left is a Prithv10 measure on `${latest_day_of_active_engagement_date}`, a field its view does not have.

### A derived table over a native derived table's table (LP-vyq, 21 December 2026)

Prithv10 builds each of its top-20 lists in two steps. The first is a native derived table, and the second a derived table whose SQL reads it: `SELECT count, journey_title, ROW_NUMBER () OVER(ORDER BY count DESC) AS rank_step2 FROM ${ndt_top_20_journey_step1.SQL_TABLE_NAME}`. The reader could not trace a column of another view's table, so each of the second step's fields read its tables whole, with an unknown: 51 in all, in 16 views. A derived table's column from `${view.SQL_TABLE_NAME}` is now that view's table's column. The reader follows it through the other view's own table, as a field of that view would read it. Through a native derived table, it reads the explore field the column names. Through a table of dbt's, it reads the dbt column, and through another derived table, the columns its SQL traces to. If the views read each other's tables in a loop, or the other view's table is not known, the field still reads its own view's tables whole, with the unknown.

[results/after-native-derived.json](results/after-native-derived.json) has the run, on the reader `ea4ae6e9…b983` at `68a0934`. The scores are the same as the run before, link for link and field for field: 460 correct, 33 misses and the 2 false positives. The 51 fields now read the fields they come from, such as `ndt_top_20_journey_step2.rank_step2`, which reads `count` of the explore `g3_groups_structured_content_performance_data_explorer_vw`. They have no unknown, and no field in the corpus is still untraced. Their labelled columns are not in Prithv10's manifest's docs, so they still count under "no catalog", as before.

## Questions the plan left to the corpus

- **A constant that is not literal before a table's name** (task 9.3): none. The one repository with `@{constants}` before its tables defines them literally in its `manifest.lkml`, and its views are right.
- **An unqualified column over two tables of a derived table** (task 9.4): none. All 51 derived-table columns the reader could not trace are in second steps over a native derived table, `SELECT count, ... FROM ${ndt_step1.SQL_TABLE_NAME}`. A catalog would not help them; tracing through the native derived table's columns would (LP-vyq, fixed: [After the fixes](#after-the-fixes)).

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`e5c3d07`) before any scoring rule was written or a label read: `a9fe1f0a…`, over the reader and its linker, the shared reading code, the parsers it reads with and the SQL dialects. Every run below has that hash.
2. **The dbt graph.** The reader links LookML to the relations of the dbt manifest. None of the ten repositories commits one, only two commit a profile, and none can be run. So the scorer writes, for each dbt project, the manifest `dbt parse` would write from its files ([../dbt_files.py](../dbt_files.py)), and indexes it as the extension does. The target database and schema each project builds into are recorded in [targets.json](targets.json), each with where it was found: a committed profile or sample profile, a README or wiki, `.env.example`, or, where no file says, the qualifier the LookML writes for the project's models, as the user's real manifest would. The owner chose this on 30 November 2026. The writer reproduces impact-shop's real manifest, and chienazazaz/sado_analytics_services's committed one (182 models, 205 sources), relation for relation.
3. **Scored on the graph.** Each view, explore and dashboard the reader adds is a record ([../bi.py](../bi.py) and [tool.py](tool.py)). A link is correct when its record reads exactly the labelled models and sources. Seeds and snapshots are compared apart, and so are columns. A link that expects `none` is correct when nothing of dbt is read for it.
4. **Two scans, as for Dagster:** in the folders each label names, and with the default, the whole workspace.
5. **The scorer, corrected after reading the first run.** [results/first.json](results/first.json) is the first run of the reader on that hash: 414 correct, 79 misses and 39 false positives. Reading it showed two places where the scorer did not follow the labels' definitions:
   - A view's nodes are the relations its table reads, following `${view.SQL_TABLE_NAME}`, and a native derived table reads no table (see [The units](#the-units)). The scorer had also followed the reads the linker adds from a view to the views its fields name, and from a native derived table to its explore's views, which are there so that impact reaches them. The read says which of a view's reads are its table's, and the scorer now counts only those.
   - An unknown at one of a view's fields made the whole view unknown, so a view that rightly reads no table, with one untraceable column, was a miss.

   Two fixes to the column measure changed no link's outcome: a field of a unit with no record had been "not found", and a dashboard's timeframe field, `created_date`, is now matched to its dimension group, `created`. [results/rescored.json](results/rescored.json) is the same reader on the same clones, scored with the fixes, and is the result reported here. Between the two runs 38 links changed outcome, each from miss to correct: 37 native derived tables, and 1 view whose fields name other views. No link went from correct to miss.

## Amendment 1

> Amendment 1, approved by the product owner on 2026-11-26 after the shortfall was reported: query 4 continues from hit 51, in the order its saved results returned, with the same acceptance criteria and exclusions, taking every qualifying repository until the corpus holds 10 repositories or the saved hits (to 298) run out. No hit is skipped for being easy or hard. Queries 1-3 are unchanged.

- **How it came.** The coordinating agent relayed it to the labeller after the first report. It was written into this README and [repos.json](repos.json) before any hit after 50 was evaluated.
- **The search was not run again.** The saved results of query 4 were used. Each candidate's default-branch HEAD was read again when it was chosen; all six were unchanged from the pre-check.
- **Done.** Query 4 was evaluated from hit 51 in its saved order. It stopped after hit 219, when the corpus held 10 repositories. Hits 51 to 219 gave:
  - 6 repositories taken;
  - 15 turned down: 13 with no dbt project, and 2 unchanged copies of a repository already taken;
  - 9 passed over, because an earlier query had already turned them down.

  Hits 220 to 298 were not evaluated.
- **Labelled after the amendment:** 40 links, all of those in the six repositories marked "Amendment 1" in the table below.
- **Corrections to the first four.** Three of the labeller's rules were corrected while the new repositories were labelled, and re-applied to every repository:
  - a dimension with `case:` reads what its `when:` conditions read, and has no default column;
  - a dashboard element's `listen:` fields count among the fields it uses;
  - a dashboard's nodes include any node its fields' `sql` reaches through `${view.field}`.

  In the first four repositories only the `listen:` rule changed anything: the `fields` of 10 dashboards in Prithv10/edc-looker-etl-qa-branch gained the listened fields. No `nodes` and no `expect` changed.

## Counts

**493 links in 10 repositories.** 408 expect `resolved`, 85 expect `none`, none expect `unknown`. 16 are marked `UNSURE:`.

| Unit | Links | `resolved` | `none` | `unknown` |
|---|---|---|---|---|
| `view` | 200 | 124 | 76 | 0 |
| `explore` | 270 | 263 | 7 | 0 |
| `dashboard` | 23 | 21 | 2 | 0 |

| Repository | Views | Explores | Dashboards | Links | `UNSURE:` | Found by | Taken under |
|---|---|---|---|---|---|---|---|
| Prithv10/edc-looker-etl-qa-branch | 142 | 232 | 22 | 396 | 16 | query 1, hit 182 | the plan |
| bachirdw/dbt.notlimitail-unlimitail- | 15 | 15 | 0 | 30 | 0 | query 4, hit 50 | the plan |
| Kaelio/ktx | 16 | 7 | 0 | 23 | 0 | query 4, hit 28 | the plan |
| ayush-ranjan-official/people-analytics-warehouse | 8 | 3 | 1 | 12 | 0 | query 4, hit 71 | Amendment 1 |
| OBBoO/ga4-dbt-lookml-project | 4 | 4 | 0 | 8 | 0 | query 4, hit 87 | Amendment 1 |
| ragurajakrishnan15/connecthub-product-analytics | 4 | 4 | 0 | 8 | 0 | query 4, hit 219 | Amendment 1 |
| jondiaz10/baseball-analytics-portfolio | 3 | 2 | 0 | 5 | 0 | query 4, hit 129 | Amendment 1 |
| kile-wei/looker_ecommerce | 3 | 2 | 0 | 5 | 0 | query 4, hit 145 | Amendment 1 |
| Hiflylabs/dbt_snowflake_artifacts | 4 | 0 | 0 | 4 | 0 | query 4, hit 42 | the plan |
| Mondertime/THC_Astrafy | 1 | 1 | 0 | 2 | 0 | query 4, hit 79 | Amendment 1 |

386 candidates were turned down, 378 of them because they hold no dbt project. The searches, the stopping points and every candidate taken, passed over or turned down, with its reason, are in [repos.json](repos.json).

## How it was chosen

1. **Four searches, written down before any ran.** They were GitHub code searches, run on 2026-11-26 in this order with `--limit 300`:
   1. `sql_table_name` in `.lkml` files;
   2. `derived_table` in `.lkml` files;
   3. `project_name` in files named `manifest.lkml`;
   4. `dbt` in `.lkml` files.
2. **In the order returned.** A repository was examined at its first hit. None was skipped for being easy or hard. One already taken or turned down under an earlier search was passed over.
3. **A fixed stop.** Each search was to stop at its third repository taken. One whose 300 hits ran out first was recorded as dry, not extended.
   - Queries 1 to 3 ran dry, with 1, 0 and 0 repositories taken.
   - Query 4 reached its third repository at hit 50.
   - Amendment 1 then continued query 4 from hit 51 to hit 219.
4. **The bar.** A repository was taken only if it holds both LookML and the dbt project whose relations that LookML reads. At least one view's table had to be a relation built by, or declared as a source in, its own dbt project. It also had to be:
   - a public repository, and not a fork;
   - not in Looker's or Google's organisations (`looker`, `looker-open-source`, `llooker`, `GoogleCloudPlatform`, `google`) or dbt Labs' (`dbt-labs`);
   - not an unchanged copy of a Looker Block, tutorial or example, or of a repository already taken;
   - no more than 200 MB of files at HEAD, as in the Airflow and Dagster corpora.
5. **A bulk pre-check first.** Every repository in a search's hits was pre-checked through the GitHub API before the hits were evaluated: fork flag, default branch and HEAD, license, and the tree's `dbt_project.yml` files, `.lkml` files and total size. Five trees came back truncated and were walked folder by folder. The pre-check was not used to take or turn down a hit past a stopping point.
6. **Pinned.** Each repository is pinned to the 40-character SHA of its default branch's HEAD when it was chosen.
7. **Fetched as data,** the way [../score.py](../score.py) `fetch` does. That is `git init`, `remote add`, `GIT_LFS_SKIP_SMUDGE=1 git fetch --depth 1 origin <sha>` and a checkout of `FETCH_HEAD`, with no submodules and `core.hooksPath` set to an empty folder. Nothing from a repository was imported, executed or installed.

## How it was labelled

1. **Blind.** The labeller read only the corpus layout, the scorer, the Airflow corpus's method, the Dagster corpus's selection and label format, Looker's documentation and the repositories' own files. No reader exists yet.
2. **Every unit in the LookML.** Each view, explore and LookML dashboard is a link, including:
   - views in files no model includes;
   - views over tables that are not dbt relations;
   - native derived tables;
   - test fixtures that read nothing from dbt.

   These are the links that expect `none`. A link found where none is expected can then be counted as a false positive.
3. **Looker's rules, from Looker's documentation** (docs.cloud.google.com/looker/docs):
   - the default table of a view;
   - `${TABLE}`, `${field}`, `${view.field}` and `${view.SQL_TABLE_NAME}`;
   - the default `sql` of a field;
   - refinements, `extends`, `include:` paths and `@{constants}`;
   - explore and join `from:`;
   - the format of LookML dashboards.

   The rules relied on are listed in `conventions` in [repos.json](repos.json).
4. **dbt's rules, from the project files:**
   - `dbt_project.yml` folder configs, applied only under the project's own name;
   - `config()` blocks;
   - YAML properties in the resource paths;
   - a project's own `generate_schema_name`;
   - `enabled: false`;
   - a committed `profiles.yml`, where there is one.

   Two repositories commit a `profiles.yml`: its outputs' schemas, with `env_var()` defaults, are the target schemas, and a written schema must be one of them. In the other eight a model's target schema is not in the files. There a table is matched by its name, and a written schema only has to agree with what the dbt files fix: a source's schema, a custom schema that the project's `generate_schema_name` uses as it is, or `<target>_<custom>` under dbt's default.
5. **By script, then by eye.** A script of the labeller's own, which is not the reader, drafted every link. It used the `lkml` package from PyPI, sqlglot for derived-table and model SQL, and PyYAML, in a scratch virtualenv outside this repository. The checks by eye:
   - **The three small repositories taken under the plan:** every unit.
   - **The six taken under Amendment 1:** every view's nodes, every explore and dashboard against its file, and every field whose `sql` is not a bare `${TABLE}.col`. The bare ones were checked by a script that compares the column written with the column labelled.
   - **Prithv10/edc-looker-etl-qa-branch:** every view's nodes, every derived table and every view labelled `none`. For fields, explores and dashboards, a sample: ten views' fields against their files (eight field by field, two by a sample of their fields), the field coverage of three views built from a base and up to 32 refinements, four explores against their model files, and two dashboards against their files.
6. **Unknown only when the files cannot tell.** In this sample Liquid only ever sets the database or dataset of a table whose name is written out, for example ``{{_user_attributes['database']}}.u2_users_lxp_roles_vw``. Those tables are matched by name, and the reason says so. So no link expects `unknown`.
7. **`UNSURE:`.** The 16 links so marked are two views whose table matches only a disabled dbt model, and the 12 explores and 2 dashboards that read those views.

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name", "url": "https://github.com/owner/name", "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "scan": {"paths": ["<folders holding the LookML, relative to the root>"], "workspace": "."},
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "lookml_projects": ["<LookML project roots: the folders absolute include: paths start from>"],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": [
    {"id": "<unit>:<name>, unique in this repository", "unit": "view | explore | dashboard",
     "name": "...", "file": "<path>", "line": 0,
     "nodes": ["<model name>", "source:<source_name>.<table_name>"],
     "other_nodes": ["seed.<name>", "snapshot.<name>"],
     "fields": {"<field>": [{"node": "...", "column": "..."}]},
     "views": [], "explores": [], "lookml_model": null,
     "expect": "resolved | none | unknown", "unknown_reason": null, "reason": "..."}
  ]
}
```

- **`id`:**
  - `view:<name>`, or `view:<name>@<file>` when a view name has a base declaration in more than one file;
  - `explore:<model>.<explore>`, with `@<model file>` appended when two LookML projects in one repository have a model of the same name;
  - `dashboard:<name>`.
- **`line`:** the 1-based line of the `view:` or `explore:` keyword, or of `- dashboard:`. A view built from a base and refinements has the base's line; each refinement's `file:line` is in `reason`.
- **`nodes`:** sorted. One repository's views read a dbt source. No view reads a seed or snapshot, so `other_nodes` is always empty.
- **`fields`:** a column reached through `${view.field}` in another view is recorded under that view's node. So a field can name a node that is not among its own view's `nodes`.
- **Columns:** written as dbt's YAML or SQL writes them, or failing that as the LookML writes them. Compare them case-insensitively.
- **`reason`:** how each link was worked out. It starts with `UNSURE:` when unsure.
- **`out_of_scope`:** files that look like LookML but that Looker does not read as LookML. These are a model in a file named `Looker.model`, a `- dashboard:` document in a `.yml` file, and two `.dashboard.lookml` files in lkml block syntax. Also listed: dbt property files outside the resource paths, which dbt does not parse.

## The units

| `unit` | What it is | Fields |
|---|---|---|
| `view` | Each base `view:` declaration in any `.lkml` file, with its refinements (`view: +name`) and `extends:` applied. A refinement or an extending view is labelled under the view it defines. | `nodes`: the dbt nodes whose relation its `sql_table_name`, or its default table (the view's name), or its `derived_table: sql:` reads, following `${view.SQL_TABLE_NAME}`. A native derived table (`explore_source:`) reads an Explore, not a table: no nodes, `none`. `fields`: each dimension, dimension group, measure, filter or parameter that reads a dbt column, with the columns. The columns come through `${TABLE}.col`, bare columns, `${field}` and `${view.field}` followed within LookML, a `case:` dimension's `when:` conditions, and a measure's `filters:`. In a derived-table view, a column counts only when the SQL passes it straight through from a dbt relation. |
| `explore` | Each `explore:` in a `.model.lkml` file | `lookml_model`: the model file's name. `views`: the base view (`from:`, `view_name:`, else the explore's name), then each joined view (`from:`, else the join's name). `nodes`: the union of those views' nodes. |
| `dashboard` | Each `- dashboard:` entry in a `.dashboard.lookml` file, once, however many models include the file | `explores`: `<model>.<explore>` for each element and field filter. `fields`: each `view.field` name the elements and filters use, `listen:` included, mapped to the dbt columns it reads (`[]` if none). `nodes`: the nodes of each explore's base view, of the views its fields come from, and of any view those fields' `sql` reaches. Looker joins only the views a query needs. |

## Limits

- **Ten only after an amendment, and mostly from one search.** LookML repositories on GitHub rarely hold the dbt project they read.
  - Queries 1 to 3 met 368 distinct repositories outside the passed-over organisations. Only 7 had a `dbt_project.yml`, five of them copies of Dagster's source tree, and only one of the 7 had LookML that reads its own dbt project.
  - 9 of the 10 repositories come from query 4, LookML that mentions dbt, 6 of them under Amendment 1. That search favours projects whose LookML was written with dbt in mind, often generated from it or kept beside it as a portfolio.
- **One repository is most of the corpus.** Prithv10/edc-looker-etl-qa-branch holds 396 of the 493 links. 232 of them are explores repeated across six regional model files, and its custom-field views are each built from a base and as many as 32 refinements. The six repositories added under Amendment 1 hold 40 links. Pooled results should also be read per repository.
- **All the `none` and `UNSURE:` links are in the first four repositories.** The six added under Amendment 1 have only `resolved` links. They are small, clean projects where every view reads one dbt relation.
- **Two of the first four are not ordinary LookML projects.**
  - **Kaelio/ktx** is a tool whose demo bundle holds LookML views over its own dbt models. Its other LookML is test fixtures that read nothing from dbt.
  - **Hiflylabs/dbt_snowflake_artifacts** is a dbt package. Its model and dashboard are in files Looker does not read, so it has views and no explores.

  Both meet the bar as stated.
- **No `unknown` links.** The corpus cannot say how a reader handles links that are rightly unknown. All of its Liquid sits in a table's qualifier.
- **Schemas are mostly not checked.** Eight of the ten repositories commit no `profiles.yml`, so their models' target schema is unknown from the files. Tables are matched by name. Every match in this corpus is to a single relation, so the 16 `UNSURE:` labels are all the disabled-model case. A careful person might instead link a table to the disabled model of the same name.
- **Derived tables are traced only for pass-through columns.** A field over a computed column (an aggregate, a window function, an expression) in a derived table's SQL is left out of `fields`. The view's `nodes` still name the relations the SQL reads.
- **One labeller, and mostly a script.** Nobody checked the labels independently. In the large repository, fields were checked by sample, not one by one.
- **The labels hold names, paths and short quotes from third-party repositories.** Seven of the ten have no license and are read as data only. Review them before this repository goes public, as for the other corpora.
