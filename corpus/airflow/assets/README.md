# Airflow assets held-out corpus

Twelve public repositories that hold a dbt project and Airflow DAGs that use assets (Airflow 3) or datasets (Airflow 2) linked to it. Each is labelled by hand with the links a careful person expects between the tasks that declare assets, the DAGs scheduled on assets, and the dbt project's nodes. The labels were made blind, before any reader for Airflow assets was run on them. This is the third corpus of the Airflow tool, beside `corpus/airflow/` and `corpus/airflow/fresh/`.

| | |
|---|---|
| Repositories | 12: three each from searches 1, 2, 4 and 5; seven on Airflow 3, five on Airflow 2 |
| Links | 64: 37 tasks with assets, 27 DAGs scheduled on assets |
| By `expect` | 40 `resolved`, 22 `none`, 2 `unknown` |
| Marked `UNSURE:` | 19 |
| Candidates turned down | 59 |

## The result

Scored on 22 December 2026, when the reader was written (task 11.3, LP-256.3), as `results/assets-in-the-scanner.json`.

**On 64 units in 12 unseen repositories, the reader got 42 right: a miss rate of 34.4%. It made no false link. Of the 40 units that expect a link to dbt, it found 20.**

| What the reader did | Units | |
|---|---|---|
| Correct: exactly the labelled `writes`, `reads` and `runs` | 20 | 31.3% |
| Correct: nothing, where nothing is right | 22 | 34.4% |
| A link to only some of the labelled nodes | 7 | 10.9% |
| No link and no unknown, where a link is right | 13 | 20.3% |
| No unknown, where only unknown is right | 2 | 3.1% |
| False links: a unit, or a node, no label expects | 0 | |

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **All 12 repositories** | **42 of 64** | **34.4%** | **20 of 40** |
| Without the 19 labels marked `UNSURE:` | 35 of 45 | 22.2% | 13 of 23 |

Of the 20 links, 14 are `heuristic` and 6 `inferred`, by the weakest edge each rests on. Both scans, in the folders the labels' files are in and with the default `**/dags`, give the same numbers.

| Repository | Units | Correct | Misses | Links found |
|---|---|---|---|---|
| simcetin/DWH | 11 | 11 | 0 | 6 of 6 |
| abyssnlp/artemis | 8 | 6 | 2 | 6 of 8 |
| owshq-academy/ws-airflow-pipelines-modernos | 8 | 5 | 3 | 0 of 3 |
| wujjwalreddy/Enterprise-Real-Time-Stock-Market-Analytics-Platform | 8 | 5 | 3 | 0 of 3 |
| Rafid-Bin-Sadeque/de-agent | 6 | 0 | 6 | 0 of 6 |
| merettearula1/data-engineering-team-13 | 5 | 5 | 0 | 4 of 4 |
| jimvekemans/dbt-workshop | 5 | 2 | 3 | 0 of 1 |
| stailer37/impacta-labs | 5 | 1 | 4 | 1 of 5 |
| DanhTrannn/dk-ecommerce-data-platform | 2 | 1 | 1 | 0 of 1 |
| Swagatd/gcphandson | 2 | 2 | 0 | 1 of 1 |
| alexeyserdtse/hm_retail_analytics | 2 | 2 | 0 | 1 of 1 |
| klaudiawolinska/airflow-openaq-medallion | 2 | 2 | 0 | 1 of 1 |

### Why it misses

Every miss is a link left out, never a wrong one. They fall into six groups:

- **6: a scheme of the project's own.** `de-agent`'s assets are `warehouse://raw/orders` and the like. The mapping note's D-x has no rule for a scheme that is neither a provider's, nor `x-`, nor a file or an object store, so the reader names no table. Five tasks miss their `writes`, and a schedule its `reads` from them (LP-eo65).
- **4: a catalog and a schema with no table.** `impacta-labs`'s datasets are `bronze.sales_db`, `silver.retail` and `gold.marts`. The labels, all `UNSURE:`, read each as naming every relation in that schema. The reader reads a two-part name as a schema and a table, as D-x says, and finds none (LP-j798).
- **4: dbt that the reader does not read.** A `@task` that runs dbt from Python (`Enterprise-Real-Time-Stock-Market-Analytics-Platform`: the task, and the two schedules that depend on what it runs), and tasks a helper makes in a comprehension (`dk-ecommerce-data-platform`). These were unknowns or misses before assets, in the dbt reader.
- **3: astro-sdk's tables.** `aql.load_file(output_table=Table(...))` makes its table an outlet: astro-sdk's `Table` is a `Dataset`. The reader does not read astro-sdk, so two tasks and a schedule's `reads` miss (LP-pbwn).
- **3: what depends on an Airflow Variable.** In `dbt-workshop`, a task and a schedule exist only while a Variable is set, and the labels expect unknowns at them. The reader's unknowns are at the Variable's helper, not at them. A third schedule's asset is made by a helper, `make_asset(...)`, whose `s2://` URI names no table the reader knows (LP-58v6). The default `**/dags` does not reach this repository's main DAG folder, which is inside the dbt project's folder, and reads 1 of its 7 DAG files (LP-x4cu). It scores the same there only because its three misses are misses in both scans.
- **2: Cosmos's own assets.** In `artemis`, a Cosmos task's outlet, and a schedule on the alias Cosmos gives it, are known only from Cosmos's source, which the reader does not model (LP-mz77).

### How it was scored

The labels describe what is linked, so the scan is linked into each dbt project's graph, as the extension links it, and each unit's lists are read back from it (`../tool.py`). Each project's graph is indexed from a manifest written from its files (`../../dbt_files.py`), with the target in `targets.json`. Its values were recorded from each repository's own files before the reader was run on the corpus, and not from the labels. While the DAG files are scanned, that manifest is put in the project's `target/`, where dbt parse leaves it and where a Cosmos `manifest_path` names it. `results/first-run.json` is a first run without that step, in which the Cosmos DAGs of `artemis` and `DWH` had only the unknown "declared manifest not found": 35 of 64. That run also showed that an `AssetAlias` was listed on its task without a word, against the rule that what is not read is never left out silently (LP-4dz6). An alias is now an unknown too. Nothing else was changed after the corpus was seen.

`targets.json` does not express three things, each noted in its `source`. `dbt-workshop`'s `generate_database_name` prefixes a custom database with the environment. A model there is defined twice, one copy disabled, and the stand-in keeps the disabled one. ClickHouse and SingleStore quote with backticks and name a relation in two parts. None of the misses above turns on them (LP-alc5).

### After the OpenLineage reader

On 22 December 2026 (task 11.7), the corpus was scored again as a check, as `results/after-openlineage.json`. The Airflow reader's hash had changed, to `6019916c…`, because its linker now detaches and reattaches the OpenLineage reader's guests (D-ai, 11.6). Every unit scores as before, in both scans: 42 of 64, with no false link. The corpus was seen in 11.3, so this is a regression check, not a held-out result.

## How it was chosen

1. **The plan came first.** The searches, the acceptance criteria, the exclusions and the stopping rule were written on 2026-12-21 before any search ran, and were not changed after. They are in `repos.json` (`search_plan`, `acceptance_criteria`, `excluded`, `stopping_rule`).
2. Five GitHub code searches in Python files, run once each on 2026-12-21, in this order, 100 hits each at most:
   1. `"from airflow.sdk import" Asset dbt`
   2. `"from airflow.datasets import" Dataset dbt`
   3. `"from cosmos" Dataset`
   4. `"from cosmos" Asset`
   5. `outlets dbt`
3. **How the searches were sent.** The planned `gh search code` commands each returned 0 hits, kept as returned in `hits/q<N>.json`. `gh search code` (gh 2.93.0) wraps any query argument that contains a space in double quotes, so each planned query reached the API as one exact phrase, which no file holds; this was seen with `GH_DEBUG=api` on queries outside the plan. So each planned string was sent unchanged, once, to the endpoint gh itself calls: `gh api -X GET search/code -f q='<planned string> language:python' -f per_page=100 -f page=1`, where `language:python` is the plan's `--language python` as gh appends it. The responses, cut to each hit's repository, name, path, sha and URL, in their order, are `hits/q<N>_planned.json`, and the hit numbers come from them. One rate-limit error was met and the same command retried. The plan was not widened.
4. Hits were taken in order. None was skipped for being easy or hard. Hits in the apache, astronomer and dbt-labs organisations, and repositories already examined, were passed over and are not counted as rejections; so are repositories of the first and second Airflow corpora, though none was reached.
5. A repository was taken only if it is not a fork; holds a `dbt_project.yml` of its own; holds DAG files that use assets or datasets; has at least one asset or dataset produced or consumed by a task that runs dbt, or naming a relation a dbt node builds or a dbt source reads, or scheduling a DAG that runs dbt; totals 200 MB or less at HEAD; and can be fetched. Unchanged copies of templates, tutorials and examples were to be turned down; none of the taken repositories is one (`Swagatd/gcphandson` keeps the Astro CLI's project skeleton, with DAGs and a dbt project of its own).
6. Pass 1 read each search until it took two repositories; pass 2 went round the searches one repository at a time until twelve were taken. Search 1 stopped after hit 4, search 2 after hit 4, search 4 after hit 46 and search 5 after hit 7. Search 3's 100 hits are NVIDIA Cosmos world-model repositories, not Airflow; it was read to its 100th hit and took none. The stopping points, the hits passed over and the 59 candidates turned down, with reasons, are in `repos.json`.
7. Each repository is pinned to the 40-character SHA of its default branch's HEAD when it was checked.
8. The repositories were fetched as data, each into its own empty folder: `git init`, `remote add`, a shallow fetch of the SHA without submodules, and checkout of `FETCH_HEAD`, with hooks off (`-c core.hooksPath=/dev/null`, the hooks folder removed), `protocol.file.allow=never`, and LFS smudging off (`GIT_LFS_SKIP_SMUDGE=1`, LFS filters emptied). Nothing from a repository was imported, executed, installed or built: no Airflow, no dbt, no Cosmos.

## How it was labelled

1. **Blind.** The labeller read only the corpus layout, the scorer, the earlier corpora's method and format (Databricks, GitHub Actions, Airflow, Dagster), Airflow's, Cosmos's, dbt's and GitHub's public documentation, the source of Airflow and Cosmos where URI normalisation or Cosmos's emitted assets mattered, Astronomer's runtime release notes, and the repositories' own files. It did not read any reader, its design or its tests.
2. **The versions each repository pins.** Each repository is labelled by the Airflow and Cosmos versions it pins or locks: a Dockerfile image tag (Astro Runtime tags mapped to Airflow with Astronomer's runtime list), requirements or a lock file. Airflow 3.0.6, 3.1.0, 3.3.0 (twice), 3.3.2 and 3.4.0 (twice); Airflow 2.6.3, 2.8.1, 2.10.0, 2.10.5 and 2.11.2. The asset and dataset rules were read in Airflow's source at those versions (`task-sdk/src/airflow/sdk/definitions/asset/__init__.py`, `airflow/datasets/__init__.py`), and Cosmos 1.6.0, 1.14.0, 1.15.0 and 1.16.0 at their tags. The fallback (Airflow 3.1, or 2.10/2.11) was for repositories that pin none; none needed it. Where it would change a uri, the label says so: Airflow 2.8.1 keeps a dataset uri as written, 2.10 adds `/` for an empty path.
3. **Every unit.** A unit is a task that declares assets or datasets in `outlets` or `inlets` (`asset_task:<dag_id>.<task_id>`, with TaskGroup prefixes), or a DAG scheduled on assets or datasets (`asset_schedule:<dag_id>`). A task with no assets is not a unit. Tasks with no assets, DAGs on clock schedules, Cosmos-made tasks whose assets no file names, test fixtures and the like are listed in `out_of_scope`.
4. **Assets as written and as resolved.** Each asset is recorded as written and as Airflow resolves it under the pinned version (name, uri, extra), with where it is defined. An asset names a dbt relation when its uri spells the relation's identifier with its schema, and database where there is one; layer and event names (`delta://gold`, `dwh://seeds_loaded`, `dbt_load`) name none. Assets that only exist at run time (added to an alias from run results) or come from Airflow Variables make the link `unknown`.
5. **The links.** On a task, `writes` lists the dbt nodes whose relation an outlet names (a source's table gives the source), `reads` those an inlet names, and `runs` the nodes its own dbt commands run. On a schedule, `reads` lists the nodes whose relation a scheduled-on asset names and those its producer tasks run or write, and `runs` what the DAG's own tasks run. Producers are named by `asset_task` id.
6. **dbt's rules, from the project files.** Node sets were worked out with a script of the labeller's own. It reads `dbt_project.yml`, SQL `config()` blocks, YAML properties and `ref()`/`source()` calls (and a project macro that wraps `ref()`), applies the project's `generate_database_name`, `generate_schema_name` and `generate_alias_name` macros as written, and applies dbt's selection syntax (fqn, path, tag, resource type, graph operators, `--exclude`) and each command's resource types. A Cosmos DAG or task group runs the models, seeds and snapshots its `RenderConfig` selects. Commands were followed through the DAG's helpers to the dbt project the container mounts. Environment values were taken from the repository's compose and Docker files, else the code's defaults.
7. **Checked by eye.** The labels were drafted by that script from a hand-written specification per repository, then every link was checked against the files; line numbers and an extra line per helper were checked mechanically. The conventions are listed in `repos.json`.

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "pins": {"airflow": "<version used, from which file, what was read>", "cosmos": "<version, or null>", "dbt": "<as the repository installs it>"},
  "airflow": {"version_used": "3.4.0", "from": "<file that pins it>", "semantics": "<the asset or dataset rules applied>"},
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "dbt_project_names": {"<folder>": "<project name>"},
  "dbt_targets": {"<folder>": "<profile, target, database and schema used, and why>"},
  "dbt_sources": [{"id": "source.<project>.<source>.<table>", "relation": "<database.schema.identifier>", "from": "<where each part came from>"}],
  "dbt_relations": {"<model, seed or snapshot unique id>": "<relation>"},
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": ["<one object per unit, below>"]
}
```

A task with assets:

```json
{
  "id": "asset_task:<dag_id>.<task_id>", "unit": "asset_task",
  "file": "<file of the operator call or @task decorator>", "line": 0, "lines": ["<a helper's call site, when a helper makes the task>"],
  "dag_id": "...", "task_id": "<with TaskGroup prefixes>", "operator": "BashOperator | @task | PythonOperator | ...",
  "loop": "<when made in a loop: what it loops over>",
  "outlets": ["<asset records, below>"], "inlets": [],
  "dbt_commands": [{"as_written": "...", "resolved": "<the command as it runs>", "project_path": "<dbt project folder>"}],
  "writes": [], "reads": [], "runs": [],
  "expect": "resolved | none | unknown",
  "notes": "<how it was worked out; contains UNSURE: when unsure>"
}
```

A DAG scheduled on assets:

```json
{
  "id": "asset_schedule:<dag_id>", "unit": "asset_schedule",
  "file": "<file of the schedule= argument>", "line": 0, "lines": ["<the DAG() call, when a helper makes the DAG>"],
  "dag_id": "...", "schedule_as_written": "[ASSET_A, ASSET_B]",
  "condition": {"all": ["<uri>", "..."]},
  "assets": ["<asset records, each with producers: [asset_task ids]>"],
  "dag_runs_dbt": true,
  "writes": [], "reads": [], "runs": [],
  "expect": "resolved | none | unknown",
  "notes": "..."
}
```

An asset record:

```json
{
  "as_written": "<the expression in the outlet or schedule>", "kind": "Asset | Dataset | AssetAlias | DatasetAlias",
  "defined_at": "<file:line>", "args_as_written": "Asset(\"...\")",
  "name": "<Asset and aliases>", "uri": "<Asset and Dataset, as resolved>", "extra": {},
  "names_relation": "<the relation it names, or null>",
  "producers": ["<schedules only>"],
  "assets_added_at_run_time": ["<aliases only: what the code adds to it>"],
  "uri_note": "<where the version changes the uri>"
}
```

`writes`, `reads` and `runs` hold dbt unique IDs (`model.<project>.<name>`, `seed.`, `snapshot.`, `source.<project>.<source>.<table>`). Tests are never listed. A `none` or `unknown` link has empty lists, and an `unknown` link's notes say why. `condition` is `"unknown"` when the assets come from an Airflow Variable.

## Limits

- **One labeller, not two.** Nobody checked the labels independently. 19 are marked `UNSURE:`: 7 because a schedule's producer is a marker task (an `EmptyOperator`, a `dbt run-operation`) that runs after its DAG's dbt tasks, and the rule counts only what the producer runs or writes, so `reads` is empty; 5 because a dataset names a catalog and schema without a table and is read as naming every relation in it; 3 because a `bigquery://` uri is not in the provider's form and is read as dataset and table; 2 because a Cosmos task's alias name was worked out from Cosmos's source; and 2 because a task or a schedule exists only while an Airflow Variable is set.
- **Thin on conditions and assets.** Every schedule is a plain list. No label covers `AssetAny`, `AssetAll`, `|` or `&`, `DatasetOrTimeSchedule` or `AssetOrTimeSchedule`, an `@asset` function, or a task with `inlets`. Only one repository names a Cosmos-emitted alias in its files.
- **Search 3 reached nothing.** Its hits are NVIDIA Cosmos repositories, so Cosmos on Airflow 2 comes from one repository found by search 2, whose datasets Cosmos adds at run time.
- **Few rightly unknown links.** Only 2 links expect `unknown`, both in one repository, so the corpus says little about links a reader should not resolve.
- **Node sets are stand-ins.** Two repositories commit dbt manifests (`Swagatd/gcphandson`, and `Rafid-Bin-Sadeque/de-agent` as test fixtures of its demo project); they agree with the labels' nodes and relations. Every set comes from the project files through the labeller's script. Jinja in `enabled:` and in project vars was evaluated by hand against the environment the deploy files set.
- **Defaults only.** Environment variables and dbt targets are taken at the values the repository's deploy files set, else the code's defaults (one repository runs three Airflows, for dev, val and prd; the labels use dev). Airflow Variables are taken as unset.
- **Versions.** The repositories pin Airflow 2.6.3 to 3.4.0, two of them older than the 2.10 and 2.11 lines the brief named. The brief named Airflow 3.1 as the newest 3.x release at least two weeks old on 2026-12-21; GitHub's release list gives 3.4.0. No repository needed the fallback, and the rules that matter here are the same at 3.1.8 and 3.4.0.
- **Licences.** Seven repositories have no licence file. They were read as data only. The labels quote names, paths and short fragments, not code, but scoring fetches the repositories.
- **Search counts.** The planned `gh search code` commands returned 0 hits because of how gh quotes them; the hits used are those of the same strings sent to the API unquoted. Both are kept.
