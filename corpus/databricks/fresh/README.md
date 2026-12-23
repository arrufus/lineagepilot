# Databricks bundles: a fresh corpus for search 2

Four public repositories that hold a dbt project and a Databricks bundle that runs it, or that defines pipelines beside it. They are the repositories the original corpus's search 2 would have taken had it run as its plan meant. Each is labelled by hand with the links a careful person expects between the bundle's job tasks and pipeline datasets and the dbt project's nodes. The labels were made blind, before any reader for bundles was run on them.

| | |
|---|---|
| Repositories | 4, all from search 2 |
| Links | 100: 46 job tasks, 54 pipeline datasets |
| By unit | job tasks: 20 `notebook_task`, 7 `sql_task`, 6 `dbt_task`, 5 `pipeline_task`, 3 `run_job_task`, 2 `spark_python_task`, 1 `for_each_task`, 1 `condition_task`, 1 `dashboard_task`; pipeline datasets: 31 in two Python pipelines, 23 in one SQL pipeline |
| By `expect` | 34 `resolved`, 65 `none`, 1 `unknown` |
| Marked `UNSURE:` | 23 |
| Candidates turned down | 1 |

The selection record is [repos.json](repos.json): the plan, the replay of every query, the repositories, the rejection and the conventions. The search's hits are in [../hits/q2_planned.json](../hits/q2_planned.json). The labels are in [labels/](labels/), one file per repository, and each dbt project's target is in [targets.json](targets.json).

## The result

Scored once, on 21 December 2026, with the reader as it is on `main` at `591071d` (`b23a0d72…c1d4`), unchanged after the labels were seen: [results/first.json](results/first.json). The reader was not built from these repositories, so the result is out of sample.

**On 100 links in 4 repositories, the reader got 78 right and gave the one link that expects `unknown` an unknown: a miss rate of 21.0%. It made no false positives. Of the 34 links that expect a link to dbt, it found 17.**

| What the reader did | Links | |
|---|---|---|
| Correct: exactly the labelled dbt nodes, or nothing where nothing is right | 78 | 78.0% |
| Said "unknown" where only unknown is right | 1 | 1.0% |
| Said "unknown" where a careful person can tell | 11 | 11.0% |
| Said nothing: no link, no record and no unknown | 8 | 8.0% |
| Linked to the wrong dbt nodes | 2 | 2.0% |
| False positives: a link where there was none | 0 | |
| Unknowns no label expects | 0 | |

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **All 4 repositories** | **78 of 100** | **21.0%** | **17 of 34** |
| Without `abdullahhasan42/northstar-logistics-dbx-dbt`, the largest | 47 of 58 | 17.2% | 3 of 12 |
| Without the 23 labels marked `UNSURE:` | 61 of 77 | 19.5% | 16 of 28 |

| Repository | Links | Correct | Misses | Links found |
|---|---|---|---|---|
| abdullahhasan42/northstar-logistics-dbx-dbt | 42 | 31 | 11 | 14 of 22 |
| syukrifadzil/spark-to-databricks-migration | 28 | 21 | 7 | 1 of 8 |
| alexeyban/databricks-lab | 27 | 26 | 1 | 2 of 3 |
| SanmariV/DE-agent-databricks-test2 | 3 | 0 | 2, and 1 rightly unknown | 0 of 1 |

The 21 misses, by what the reader would need:

- **Python a task runs** (6): two notebooks that are not SQL notebooks, each run by two tasks, and two `spark_python_task` files that name dbt. LP-e9bc reads a Python notebook's `%sql` cells, and LP-p38q a Python file that runs dbt or reads its tables.
- **Datasets made in a `for` loop** (6): a Python pipeline defines each entity's views, streaming table and `create_auto_cdc_flow` in a loop over a literal list, so none of its 5 datasets is found, and the job task that refreshes the pipeline links to nothing, without an unknown (LP-jgu2).
- **`CREATE FLOW`** (3): a flow into a streaming table is an unknown, where the label expects no link to dbt (LP-8mq).
- **`run_job_task`** (2, both `UNSURE:`): a task that runs another job of the bundle links to nothing, without an unknown (LP-yn14). Fixed for one since, and the other is now a wrong node set: see [After the first run](#after-the-first-run).
- **`EXECUTE IMMEDIATE`** (2): a SQL task that rebuilds its serving views from a string and a session variable is read in part (LP-2yac).
- **A `for_each_task` over a literal list** (1): read as inputs known only at run time (LP-1r8j).
- **A dbt project from the job's Git source** (1, `UNSURE:`): an unknown, where the label takes the repository's own project.

The scorer was fixed before this run, not the reader. `../../dbt_files.py` did not write a model's versions, and `../../bi.py` named both versions of `rpt_on_time_performance` by the model's name, so a first count gave 76. It now writes each version as dbt 1.12.6's `dbt parse` does, which a test checks, and names a version `<name>.v<version>`, as its unique ID ends and the labels name it.

## After the first run

The runs below are on a reader changed after this corpus was read, so **none is a new out-of-sample result.** The result to quote is the first.

### A task that runs a job (LP-yn14, 22 December 2026)

Each task of the job a `run_job_task` runs is now `part_of` that task, so impact reaches the task from what they run, read and write, and goes on to what runs after it. The edge is `inferred` when the task gives the job parameters of its own, which are named in a note and not read. The job's file is the file it runs.

**The scorer gained a rule with this change.** It counted only a unit's own edges, and a `run_job_task` has none. So it could not score the convention this corpus added, that a `run_job_task` is labelled with what the tasks of the job it runs do. It now gives a unit what its parts do, each part as its own unit is scored, and leaves out what only a test or an ephemeral model of them all is linked to. `test_corpus_score_databricks.py` checks the rule. No other unit has parts.

| | First | Before LP-yn14 | After |
|---|---|---|---|
| Correct | 78 | 80 | 81 |
| Rightly unknown, of 1 | 1 | 1 | 1 |
| Misses | 21 (21.0%) | 19 (19.0%) | 18 (18.0%) |
| Links to dbt found, of 34 | 17 | 19 | 20 |
| False positives | 0 | 0 | 0 |

- **Before LP-yn14**, at `d4bf8d1` (`5c192fc6…1442`), the reader already got 80. LP-p38q had made it read the Python notebooks the two northstar jobs run: both jobs' `parity` became correct, and both jobs' `ingest_autoloader` turned from an unknown into the wrong node set.
- **`dvdrental-orchestrator.run_vault_gold`** in `alexeyban/databricks-lab` is now correct, as `inferred`.
- **`northstar_nightly.run_main`** now has what the job it runs does, but the wrong node set. Its label is the union of the labels of `northstar_main`'s tasks, and three of those tasks are misses of their own: `ingest_autoloader`, `serving_switch` (`EXECUTE IMMEDIATE`, LP-2yac) and the `for_each_task` `row_count_checks` (LP-1r8j). It is right only when they are. Its seeds and snapshots are wrong as `serving_switch`'s are, so 3 links have the wrong other nodes, up from 2.
- The third, `dvdrental-orchestrator.run_silver`, expects no link and has none, before and after.

Every other link's outcome and reason is as before. All three `run_job_task`s are marked `UNSURE:`, so the miss rate without those labels is unchanged at 16.9%. [results/after-run-job-tasks.json](results/after-run-job-tasks.json) has this run, on the reader `1d89a883…f962` at `99c9be2`.

### A Python notebook's `%sql` and `%run` cells (LP-e9bc, 22 December 2026)

A job's Python notebook now has its `%sql` cells read as a SQL notebook's, and its `%run`s followed, each notebook put in its place. No notebook that a task of this corpus runs has a `%sql` or `%run` cell, and every link's outcome and reason is as it was: 81 correct, 18 misses. [results/after-notebook-cells.json](results/after-notebook-cells.json) has the run, on the reader `e9111d3d…4003` at `1a36cac`.

### A job's Jupyter notebooks (LP-ux23, 22 December 2026)

A job's Jupyter notebook is now read as its language says, and a `%run` follows into one. In `alexeyban/databricks-lab`, 17 tasks run a Jupyter notebook. Each was one unknown, a notebook that is not read, and each is now read.
- **The 15 silver tasks** share one notebook, `NB_process_to_silver_generic.ipynb`, which runs five helper notebooks with `%run`. They are followed, so those tasks write the helpers' monitoring tables. The table each builds is still unknown, as it comes from a loop over its configuration.
- **The gold task, `run_gold_pump_token_risk`,** has its tables read, with nothing left unknown.
- **The bronze task, `kafka_to_bronze`,** is read, with four unknowns left in its Python.

None of these tables is a dbt node, and every link's outcome and reason is as it was: 81 correct, 18 misses. [results/after-jupyter.json](results/after-jupyter.json) has the run, on the reader `d31a5fba…d82b` at `88fa0ab`.

### A pipeline's Jupyter notebooks at their lines (LP-7q3b, 22 December 2026)

Each line of a pipeline's Jupyter notebook is now mapped to its line in the file. No pipeline of this corpus reads a Jupyter notebook, and every result is as it was. [results/after-pipeline-jupyter-lines.json](results/after-pipeline-jupyter-lines.json) has the run, on the reader `022fd0c6…f148` at `bcd26e8`.

### A for_each_task over a literal list (LP-1r8j, 22 December 2026)

A `for_each_task` whose inputs are a literal JSON list now has its task read once for each input, with `{{input}}` filled in. In `abdullahhasan42/northstar-logistics-dbx-dbt`, the job `northstar_main` has the task `row_count_checks`. It runs the notebook `check_entity.py` once for each of seven feeds, and the notebook reads that feed's bronze table. Its link was a miss, an unknown. It is now correct, `inferred`, so 82 of the 100 links are correct and 17 are misses. [results/after-for-each.json](results/after-for-each.json) has the run, on the reader `a5495ce8…3731` at `a02eba5`.

### What EXECUTE IMMEDIATE runs (LP-2yac, 22 December 2026)

Each text a SQL task's `EXECUTE IMMEDIATE` may run is now read, with its session variables followed. In `abdullahhasan42/northstar-logistics-dbx-dbt`, `serving_switch.sql` sets `source_schema` to `dbt_marts` or `gold` by a `CASE` on a configuration value. It then creates each `northstar.serving` view with `EXECUTE IMMEDIATE`, over `northstar.' || source_schema || '.<mart>`. The two tasks that run it, `northstar_main.serving_switch` and `northstar_serving_switch.serving_switch`, were each a wrong node set. They now read twelve models and a seed as `heuristic`: eleven marts in `dbt_marts`, the staging model `int_quarantine_records` and the seed `decision_assumptions`. They also read the `gold` and `silver` tables, which are no dbt nodes. Each is now correct. The other nodes of `northstar_nightly.run_main` now match too, but it is still a miss, for its own node set. 84 of the 100 links are correct and 15 are misses. [results/after-execute-immediate.json](results/after-execute-immediate.json) has the run, on the reader `03359e2f…d2f1` at `61faf5f`.

### A pipeline's SQL flows (LP-8mq, 22 December 2026)

A pipeline's `CREATE FLOW`, `AUTO CDC`, `APPLY CHANGES` and a streaming table's own `FLOW` are now read as what fills the table: the source after `FROM`, or the flow's query. In `abdullahhasan42/northstar-logistics-dbx-dbt`, `silver.sql` fills three streaming tables by flows. `shipments` and `customers_history` are each filled by an `AUTO CDC` flow, from `shipments_versions` and `customers_changes`. `quarantine` is filled by two `INSERT … BY NAME` flows. Each table had an unknown where its label expects no link, a miss. Each now reads the pipeline's own datasets that its flows read, and is correct. 87 of the 100 links are correct and 12 are misses, a miss rate of 12.0%. Without the 23 labels marked `UNSURE:`, 68 of 77 are correct, and the miss rate is 10.4%. [results/after-sql-flows.json](results/after-sql-flows.json) has the run, on the reader `3fc490cc…c5f9` at `2dcfeaa`.

## Why this corpus

The original plan's search 2, `gh search code 'pipeline_task dbt_task' --language yaml`, returned no hits. gh sends a query argument that holds a space to the API wrapped in quotes (seen with `GH_DEBUG=api`), so GitHub searched for the exact phrase rather than both words in a YAML file. On 21 December 2026 the coordinator ran that one search once as it was meant, through the endpoint gh calls (`gh api -X GET search/code -f q='pipeline_task dbt_task language:yaml' -F per_page=100`), and saved its 95 hits as returned.

This corpus is what that search takes. The original corpus is unchanged, and its four repositories that the replay no longer reaches stay in it (see below).

## How it was chosen

1. **The original plan, unchanged.** The searches, acceptance criteria, exclusions and stopping rule are the original corpus's, written on 2026-12-13 before any search ran ([../repos.json](../repos.json)).
2. **The whole selection replayed.** Pass 1 read each search until it took two repositories. Pass 2 went round the searches one repository at a time until twelve were taken. Searches 1, 3, 4 and 5 kept the outcome the original recorded for each hit. Search 2's hits were judged afresh, in their saved order, and none was skipped for being easy or hard.
3. **Search 2 took four.** Hits 4 and 5 were taken in pass 1, hit 6 in round 1 and hit 7 in round 2. Then search 3 took the twelfth repository in round 2, so hits 8 to 95 were not evaluated. Hit 1 was turned down because the repository has no bundle. Hit 2 is in the same repository. Hit 3 is in a repository the original corpus took, so it was passed over.
4. **Four repositories displaced.** The replay stops in round 2, so it does not reach the original's rounds 3 and 4. Those repositories stay in the original corpus and were not labelled again: `anirvandecodes/job-ready-dbt-databricks-data-engineering-project`, `GonzalezSanchez/iot-monitoring-platform`, `AnselmoBorges/pocdabdbt` and `datarootsio/databricks-training-trainees`.
5. **Checked, pinned and fetched as the original was.** Each candidate was checked with `gh api` and its tree listed at the default branch's HEAD. Each repository is pinned to that commit's 40-character SHA. It was fetched as data, with hooks, submodules, LFS and the file protocol off. Nothing from a repository was imported, executed, installed or built.

## How it was labelled

In the original corpus's [label format](../README.md#label-format) and conventions. The conventions added for unit types and cases the original had no example of are marked as added in `repos.json`: `run_job_task`, `for_each_task`, `sql_task`, `condition_task` and `dashboard_task` units, datasets defined in a loop or under a qualified name, versioned models, widget names, and maintenance SQL.

1. **Blind.** The labeller read the corpus layout, the scorer's files, the original corpus's method and three of its labels for their format. It also read Databricks', dbt's and GitHub's public documentation and the repositories' own files. It did not read any reader, its design, its tests or its results.
2. **The CLI's rules.** Each bundle was loaded under the target the Databricks CLI picks with no `-t`. Every target is recorded.
3. **Every unit of each bundle.** That means each job task, including the orchestration tasks, and each pipeline dataset, temporary views included. Only one ingest wholly upstream of what dbt reads is in `out_of_scope`.
4. **The code each task runs.** Notebooks, scripts and SQL files were read with their parameters at their defaults.
5. **dbt's side from the project files.** It comes from `dbt_project.yml`, `config()` blocks, YAML properties and `ref()`/`source()` calls, worked out with a script of the labeller's own. No repository commits a profile or a current manifest.
6. **Checked.** Every link was checked by eye against the files. Every `line`, `pipeline_line` and node name was checked mechanically.

## Limits

- **One labeller, not two.** 23 labels are marked `UNSURE:`:
  - 16 turn on one question in `alexeyban/databricks-lab`: whether a notebook widget takes a job parameter whose name differs in case. The labels say it does not, and say what the other reading gives.
  - 2 more are `run_job_task`s, a unit the original conventions do not cover. The third `run_job_task` is among the 16.
  - 2 run from a Git source whose URL is an unset variable. One of them is also a `dbt build --target` in a generated profile.
  - 3 cover a `DROP TABLE` counted as a write, `OPTIMIZE` and `DESCRIBE HISTORY` counted as reads, and serving views built from a value read at run time.
- **Uneven.** Two repositories hold 70 of the 100 links. 42 of the 54 pipeline datasets touch no dbt node. One repository has only 3 links.
- **Few rightly unknown links.** Only 1 link expects `unknown`.
- **Gaps that remain.** No label covers a `dlt`-module pipeline, a pipeline dataset that reads a dbt model, or a Python file or wheel task that runs dbt. The original corpus has the last.
- **Node sets are stand-ins.** They come from the project files. Both versions of a versioned model are named `<name>.v<version>`.
- **Targets the files do not give.** In `alexeyban/databricks-lab` the dbt tasks set no catalog, so `targets.json` takes `workspace`, which the rest of that repository names. In `SanmariV/DE-agent-databricks-test2` the task's catalog is a `TODO(...)` placeholder, kept as written.
- **Licences.** One repository has no licence file. It was read as data only.
