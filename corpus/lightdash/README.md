# Lightdash held-out corpus

Repositories for measuring the Lightdash reader on projects it was not built from. They were chosen and labelled blind, before the reader existed. The reader was measured on them once, after it was frozen, on 30 November 2026 (task 9.9).

**11 repositories, 1,722 links:** 301 tables, 984 metrics, 101 dimensions, 192 joins, 125 charts and 19 dashboards. 1,698 links expect `resolved`, 19 `none` and 5 `unknown`. None is marked `UNSURE:`. Six of the repositories hold chart or dashboard YAML.

Lightdash is pinned to **3.240.3** (tag commit `cc8c2da8`, published 2026-11-12T22:05:14Z). It is the newest release published on or before 12 November 2026.

## The result

**On 1,722 links in 11 unseen repositories, the frozen reader got 1,565 right: a miss rate of 8.9%. It made no false positives, and gave 4 of the 5 links that expect `unknown` an unknown.**

| What the reader did | Links | |
|---|---|---|
| Correct: the right unit, reading exactly the labelled dbt nodes, or nothing where nothing is right | 1,565 | 90.9% |
| Said "unknown" where only unknown is right | 4 | 0.2% |
| Said nothing: no node, no unknown | 116 | 6.7% |
| Linked, reading more models than the label, with an unknown at it or at a field it is built on | 37 | 2.1% |
| False positives: a link where there was none | 0 | |
| Unknowns no label expects | 0 | |

The default setting, the whole workspace, gives the same result as the labels' folders, link for link.

| Reader | Correct | Miss rate | Sample |
|---|---|---|---|
| **Phase 9, frozen** | **1,565 of 1,722** | **8.9%** | **11 repositories, labelled blind** |
| Without `chienazazaz/sado_analytics_services` | 429 of 580 | 26.0% | One repository holds 1,142 of the links, and 6 of them are missed |
| Links that expect `resolved` only | 1,546 of 1,698 | 9.0% | All 19 that expect `none` are right |
| Looker, Phase 9, for comparison | 452 of 493 | 8.3% | [../looker/](../looker/README.md) |

One repository is two thirds of the corpus, and it is nearly all metrics. So read the results per repository and per unit too:

| Repository | Links | Correct | Misses |
|---|---|---|---|
| chienazazaz/sado_analytics_services | 1,142 | 1,136 | 6 |
| farrux05-ai/b2b-saas-revops-intelligence | 137 | 115 | 22 |
| luutuankiet/life_admin_dbt | 110 | 58 | 52 |
| luutuankiet/ticktick-py-dbt | 102 | 83 | 19 |
| GuyMartial24/ecoshop-analytics | 73 | 59 | 14 |
| ToGiaBaoKDL/mini-lakehouse | 57 | 33 | 24 |
| dpguthrie/snowflake-dbt-demo-project | 39 | 27 | 12 |
| shinji03/dbt_to_lightdash | 22 | 17 | 1, and 4 rightly unknown |
| konamata/seismotracker | 21 | 21 | 0 |
| thanhENC/e2e-data-platform | 13 | 10 | 3 |
| DalgoT4D/dbt_lightdash | 6 | 6 | 0 |

| Unit | Links | Correct | Miss rate |
|---|---|---|---|
| `metric` | 984 | 981 | 0.3% |
| `table` | 301 | 210 | 30.2% |
| `join` | 192 | 192 | 0% |
| `chart` | 125 | 82 | 31.2%, and 4 rightly unknown |
| `dimension` | 101 | 87 | 13.9% |
| `dashboard` | 19 | 13 | 31.6% |

Metrics and joins, read from the manifest's `meta`, are nearly all right. The misses are in which models are tables, in charts and dashboards the reader does not find, and in fields whose SQL it cannot fully read. Of the 1,546 correct links that read dbt, 1,545 are `declared` and 1 `inferred`.

## Why it misses

Every link's outcome is in [results/rescored.json](results/rescored.json). The 153 misses have these causes:

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 91 | A model with YAML columns and no Lightdash `meta`, and no chart on it, is a table in Lightdash but not in the reader, by D-i (approved 26 November 2026). In 7 repositories | **Nothing**, by design | LP-bss, the owner's decision |
| 24 | Charts and dashboards in a subfolder of `charts/` or `dashboards/`, `content/charts/engineering/daily-events.yml`, as `lightdash download` can write them by space, are not found (ToGiaBaoKDL/mini-lakehouse: 21 charts and 3 dashboards) | **Nothing** | LP-jx5 |
| 37 | The SQL names something the reader cannot resolve, so the field reads its tables' models whole, joins included: a Lightdash parameter, `${ld.parameters.fct_tasks.count_grain}`, read as a column (10 links, life_admin_dbt), or an interval of a joined date column, `${due_date.date_id_day}`, whose type only the warehouse gives (9 links, both luutuankiet repositories). 18 more fields, charts and dashboards are built on such fields | Unknown, and more models than the label | LP-l76, LP-kpl |
| 1 | A dashboard whose two tiles name charts the repository does not have (shinji03/dbt_to_lightdash), which the label expects to be unknown | **Nothing** | LP-zii |

Of the 5 links that expect `unknown`, the 4 charts on intervals their column does not have are unknown at the field.

## Columns

The labels map 1,636 fields to dbt columns: each metric's and dimension's columns, and each chart field's. The reader reads the same columns for 1,532 of them, 93.6%. A join's `sql_on` columns are read by its table for all its joins together, and a table's columns are the manifest's, so neither is scored.

| Fields | What the reader read |
|---|---|
| 1,532 | The labelled dbt columns |
| 38 | A dbt column the manifest does not document, with an unknown that says so (life_admin_dbt) |
| 31 | Nothing: the chart is one the reader did not find, above |
| 25 | No dbt column: 22 chart fields on intervals of joined date columns (ticktick-py-dbt), and 3 in GuyMartial24/ecoshop-analytics |
| 10 | Its tables whole, after one of the fields above (ticktick-py-dbt) |

## Questions the plan left to the corpus

- **Lightdash YAML models** (`lightdash/models/`, task 9.5): none. No repository in the corpus holds a Lightdash YAML model (`type: model`), so nothing here argues for reading them.

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`e5c3d07`) before any scoring rule was written or a label read: `1541db92…`, over the reader and its linker, the shared reading code, the parsers it reads with, the SQL dialects and the dbt parser, whose `meta` Lightdash reads. Every run below has that hash.
2. **The dbt graph.** The reader reads tables, dimensions, metrics and joins from the manifest's `meta`. One repository commits a current manifest: chienazazaz/sado_analytics_services's `prod/manifest.json`, with its catalog, which the labels agree with. For the others the scorer writes the manifest `dbt parse` would write from the files ([../dbt_files.py](../dbt_files.py)) and indexes it as the extension does. Lightdash does not read relation names, so [targets.json](targets.json) needs only each project's adapter, whose dialect its SQL is parsed in, and the value of the Jinja that decides two projects' `enabled`, as the labels evaluated it. The owner chose this on 30 November 2026.
3. **Scored on the graph,** as for Looker ([../bi.py](../bi.py) and [tool.py](tool.py)). Tables, charts and dashboards are the reader's nodes; metrics and custom dimensions are its tables' columns; a join is an entry of the manifest's `meta.joins`, right when the reader's table reads the joined model.
4. **Two scans:** in the folders each label names, and with the default, the whole workspace.
5. **One manifest changed after reading the first run.** [results/first.json](results/first.json) is the first run of the reader on that hash: 1,492 correct, 226 misses (13.1%), no false positives. It used farrux05-ai/b2b-saas-revops-intelligence's committed `state/manifest.json`, a v12 manifest, as `targets.json` then said. Reading the run showed it is slim CI's state, generated on 16 August 2026, a month before the pinned commit, and it lacks the `meta` the files have there: 67 of the repository's metrics. The labels describe the files, and a user's manifest is as new as their files, so that project's manifest is now written from its files, like the others. A fix to the column measure changed no link's outcome: a chart field built on a field that reads its tables whole now says so. [results/rescored.json](results/rescored.json) is the same reader on the same clones, and is the result reported here. Between the two runs 73 links changed outcome, all in farrux05-ai and all from miss to correct.

| Repository | Search | Links | Tables | Metrics | Dimensions | Joins | Charts | Dashboards | `none` | `unknown` |
|---|---|---|---|---|---|---|---|---|---|---|
| thanhENC/e2e-data-platform | 1 | 13 | 5 | 4 | 1 | 3 | 0 | 0 | 0 | 0 |
| dpguthrie/snowflake-dbt-demo-project | 1 | 39 | 22 | 7 | 0 | 10 | 0 | 0 | 0 | 0 |
| DalgoT4D/dbt_lightdash | 1 | 6 | 1 | 5 | 0 | 0 | 0 | 0 | 0 | 0 |
| chienazazaz/sado_analytics_services | 2 | 1,142 | 143 | 780 | 68 | 151 | 0 | 0 | 17 | 0 |
| luutuankiet/life_admin_dbt | 2 | 110 | 38 | 16 | 16 | 9 | 28 | 3 | 0 | 0 |
| konamata/seismotracker | 2 | 21 | 2 | 17 | 2 | 0 | 0 | 0 | 0 | 0 |
| farrux05-ai/b2b-saas-revops-intelligence | 3 | 137 | 38 | 77 | 0 | 3 | 14 | 5 | 0 | 0 |
| shinji03/dbt_to_lightdash | 3 | 22 | 1 | 4 | 0 | 0 | 14 | 3 | 2 | 5 |
| ToGiaBaoKDL/mini-lakehouse | 4 | 57 | 5 | 28 | 0 | 0 | 21 | 3 | 0 | 0 |
| GuyMartial24/ecoshop-analytics | 4 | 73 | 23 | 26 | 0 | 5 | 18 | 1 | 0 | 0 |
| luutuankiet/ticktick-py-dbt | 4 | 102 | 23 | 20 | 14 | 11 | 30 | 4 | 0 | 0 |

## How it was chosen

1. **Four GitHub code searches,** written down before any was run. They were run on 2026-11-26, in this order:
   1. `"metrics:" "type: count_distinct" "meta:" extension:yml`: a column-level metrics block with a Lightdash metric type;
   2. `additional_dimensions extension:yml`;
   3. `spotlight filename:lightdash.config.yml`;
   4. `metricQuery exploreName extension:yml`: chart files.
2. **One revision, recorded before any candidate was examined.** `gh search code` returned nothing for any query of more than one term, so all four searches went through the REST endpoint (`gh api -X GET search/code`) with the same text. The lightdash organisation filled 49 of the first search's first 50 hits. So pages of 50 were read in order, until the third repository was taken or 500 hits had been read.
3. **Hits were taken in the order returned,** and none was skipped for being easy or hard. A repository was taken only if it met all of these:
   - it holds a dbt project whose YAML carries Lightdash meta;
   - any chart and dashboard YAML is in the same repository as that project;
   - it is not a fork;
   - it is not in the `lightdash` or `dbt-labs` organisations (those are passed over, not counted);
   - it is not a copy of a Lightdash or dbt Labs demo. Copies that change only names, formatting or non-Lightdash meta count as copies, as do copies whose only Lightdash meta is Lightdash's own example meta;
   - its files at HEAD total no more than 200 MB.
4. **Each search stopped at its third repository taken.** Search 3 ran dry after 13 hits with two taken. The stopping points, the hits passed over and the 9 candidates turned down, with reasons, are in [repos.json](repos.json). Five of the nine copy Lightdash's own demo or source tree.
5. **Each repository is pinned to the HEAD of its default branch when it was chosen.**
6. **The repositories were fetched as data,** the way [../score.py](../score.py) `fetch` does:
   - in a fresh repository: `git init`, `git remote add`, a shallow fetch of the SHA, then a checkout of `FETCH_HEAD`;
   - with `GIT_LFS_SKIP_SMUDGE=1`, no submodules, and `core.hooksPath` set to an empty folder.

   Nothing from a repository was imported, executed, installed or built. dbt and the Lightdash CLI were not run.

## How it was labelled

1. **Blind.** The labeller read only the corpus layout, the scorer, the Airflow method, the Dagster selection record and label format, Lightdash's source and documentation, and the repositories' own files. It read no reader, design or test.
2. **Lightdash's rules, from its source at the pin.** The labeller read:
   - the dbt-to-explore translation (`packages/common/src/compiler/translator.ts`, `exploreCompiler.ts`, `referenceLookup.ts`, `types/dbt.ts`, `dbt/metricFlow.ts`);
   - field IDs (`utils/item.ts`);
   - the charts-as-code types (`types/contentAsCode/`);
   - the backend's manifest filtering and dbt profile;
   - the CLI's `compile`, `download` and dbt-version handlers;
   - the docs.lightdash.com references for dimensions, metrics, joins, tables and dashboards as code.

   Every rule relied on is in `conventions` in [repos.json](repos.json).
3. **Every unit, including those that read nothing.** Every table, Lightdash metric, SQL dimension, join, chart and dashboard in a repository's dbt project and Lightdash content is a link. Definitions on models that Lightdash never sees are links with `expect: none`: models that are disabled, or YAML entries with no SQL file.
4. **dbt's rules, from the project files.** These decide which models exist, are enabled and are not ephemeral: `dbt_project.yml` folder configs, YAML `config:` and SQL `config()` blocks, with dbt's precedence. In two repositories `enabled` is Jinja on the environment. It was evaluated only from the repository's own Lightdash deploy files: `DBT_DOMAIN=all` in one workflow, and target `prod` in another, which is also the target of Lightdash's own generated profile.
5. **With a script of the labeller's own, then by eye.** A Python script reads the YAML and SQL as text, applies the rules above and writes each link with its reason. It is not the reader. The check by eye:
   - every declaration line was checked against its file;
   - the ten smaller repositories (580 links) were read through in the script's report and spot-checked against their files;
   - chienazazaz/sado_analytics_services (1,142 links) is too large to read whole. A sample of 22 links was read against its YAML, and the whole set was compared with its committed `prod/manifest.json`. Table columns, metric, join and dimension names, and disabled and ephemeral models are all equal;
   - dpguthrie's committed manifest also matches its table columns.
6. **`unknown` only where the files cannot tell.** All five are charts or a dashboard in shinji03/dbt_to_lightdash:
   - four charts use `order_date_month` or `order_date_year`, but the column's `time_intervals` is `['DAY', 'WEEK']`;
   - one dashboard names two SQL charts that are not in the repository.

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "scan": {"paths": ["<folders holding the dbt project and the Lightdash files, relative to the root>"], "workspace": "."},
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "lightdash_pin": "3.240.3 (tag commit cc8c2da842558a9c99fcc9ec5d33108c2f96f4f6, published 2026-11-12T22:05:14Z)",
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "lightdash_content": ["<folders holding chart or dashboard YAML, or empty>"],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": [
    {
      "id": "<unit>:<name>, unique in this repository",
      "unit": "table | metric | dimension | join | chart | dashboard",
      "name": "<the name Lightdash gives it: model, field, alias or chart slug>",
      "file": "<path>", "line": 0,
      "nodes": ["<dbt model names>"],
      "columns": ["<table: column names>", {"node": "<metric, dimension, join: the model>", "column": "<column>"}],
      "fields": {"<chart field ID>": {"node": "...", "column": "..."}},
      "explore": "<chart: its explore, else null>",
      "charts": ["<dashboard: its chart slugs>"],
      "expect": "resolved | none | unknown",
      "unknown_reason": null,
      "reason": "<how it was worked out; starts with UNSURE: when unsure>"
    }
  ]
}
```

Every link has every key; keys a unit does not use are empty or null. Where two content files share a slug, as in luutuankiet/ticktick-py-dbt's two download folders, the id is `chart:<slug>@<file>` (or `dashboard:...`).

## The units

| `unit` | What it is | `nodes` | `columns`, `fields`, `charts` |
|---|---|---|---|
| `table` | A dbt model Lightdash makes into a table: enabled, not ephemeral, with at least one YAML column | the model | the YAML column names, each a dimension |
| `metric` | A metric in Lightdash `meta`, column-level or model-level, under `meta` or `config.meta` | the model, and any other model its SQL reads | `{node, column}` for every column it reads, followed through other fields and its filters |
| `dimension` | A column's `meta.dimension.sql`, or an additional dimension (column-level or model-level) | the model, and any other model its SQL reads | `{node, column}` for every column it reads |
| `join` | A `meta.joins` entry | the base model and the joined model | `{node, column}` for every column its `sql_on` reads |
| `chart` | A chart YAML as `lightdash download` writes it | the explore's model, the models its fields read, and the joins needed to reach them | `explore`; `fields`: each field ID it uses (dimensions, metrics, filters, sorts, custom fields; not table calculations) mapped to `{node, column}`, a list of them, or a `null` column |
| `dashboard` | A dashboard YAML | the union of its charts' nodes and its filters' tables | `charts`: the chart slugs on its tiles |

`expect` is one of:

- `resolved`: the files say which nodes and columns;
- `none`: by Lightdash's rules the unit reads no dbt node. This covers a definition on a model Lightdash does not see, and a dashboard with no chart and no filter;
- `unknown`: the unit names something the project does not have at the pinned commit, or Jinja decides a value the files cannot settle.

The conventions, in [repos.json](repos.json), settle the following:

- how references resolve: `${TABLE}`, `${field}`, `${table.field}` (an alias, or a joined model's own name), metric filters, column names written as plain SQL, and parameters;
- how field IDs are formed: `<table>_<field>`, with `<table>_<dimension>_<interval>` for intervals;
- where `meta` is read;
- which interval dimensions exist;
- lines, case and ids.

**Not labelled, listed in each file's `out_of_scope`:**

- MetricFlow semantic models and metrics. Lightdash 3.240.3 turns them into metrics, but they are not Lightdash `meta`. There are 21 semantic models and 115 metrics, in farrux05-ai and chienazazaz.
- Legacy dbt metrics, which Lightdash no longer reads (dpguthrie).
- Seeds. Lightdash compiles them as join targets but never gives them an explore.
- Models of installed packages, which are not committed.
- Exposures and space files.
- In shinji03/dbt_to_lightdash, a vendored copy of Lightdash's own source tree under `lightdash/`, which holds Lightdash's demo dbt projects. Only its `lightdash/charts` and `lightdash/dashboards` are this repository's.

## Limits

- **One repository is two thirds of the corpus.** chienazazaz/sado_analytics_services has 1,142 of the 1,722 links, 780 of them metrics, and no chart. Pooled figures should also be read per repository and per unit. Without it there are 580 links, 144 of them charts and dashboards.
- **Few links are rightly unknown.** 5 links are `unknown`, all in one repository, and 19 are `none`. The corpus says little about how a reader handles links it should not resolve.
- **One labeller, not two.** Nobody checked the labels independently. None is marked `UNSURE:`. The judgement calls are recorded as conventions instead:
  - a metric's filters add the columns they filter;
  - plain-SQL column names count;
  - a join's `nodes` are only its two models;
  - Jinja `enabled` is evaluated from the repository's own deploy files.

  A reader that differs on one of these differs on a convention, not on the files.
- **Settings outside the repository are taken at their defaults.** These are the project's Tables configuration, any dbt selector, and warehouse column types. Where a type comes from the warehouse, interval fields are accepted for either a date or a timestamp. One repository deploys with `--skip-warehouse-catalog`, and its types come from `meta.dimension.type`, as the CLI does.
- **Two repositories share an owner.** luutuankiet/life_admin_dbt and luutuankiet/ticktick-py-dbt have 2 of 159 files in common.
- **One project is old.** dpguthrie/snowflake-dbt-demo-project is written for dbt 1.3: it has legacy metrics, `dbt-labs/metrics <1.4.0`, and a manifest from dbt 1.3.4. Lightdash's CLI still deploys dbt 1.3 with a warning, but the git connection offers dbt 1.4 or later. It is labelled by Lightdash's rules as if it compiles.
- **Charts can lag their project.** Charts are downloaded from a running instance and can fall out of step with the YAML. Four shinji03 charts use fields the project no longer has, and they are `unknown` for that reason.
- **The repositories are third-party.** They are fetched at a pinned commit, read as text and never run. The labels hold names, paths and short quotes. Review them before this repository goes public, as for the other corpora. Seven of the eleven repositories have no licence file and are read as data only.
