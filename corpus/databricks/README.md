# Databricks Asset Bundles held-out corpus

Twelve public repositories that hold a dbt project and a Databricks Asset Bundle that runs it, or that defines pipelines beside it. Each is labelled by hand with the links a careful person expects between the bundle's job tasks and pipeline datasets and the dbt project's nodes. The labels were made blind, before any reader for bundles was run on them. The reader was measured on them on 16 December 2026, once it was frozen.

| | |
|---|---|
| Repositories | 12: six from search 1, six from search 3 |
| Links | 76: 50 job tasks, 26 pipeline datasets |
| By `expect` | 41 `resolved`, 32 `none`, 3 `unknown` |
| Marked `UNSURE:` | 18 |
| Candidates turned down | 7 |

The selection record is [repos.json](repos.json): the plan, the queries with every hit examined, the repositories, the rejections and the conventions. The raw search results are in [hits/](hits/). The labels are in [labels/](labels/), one file per repository.

## The result

Scored once, on 16 December 2026, after the reader was frozen (task 10.9).

**On 76 links in 12 unseen repositories, the frozen reader got 42 right: a miss rate of 43.4%. It made no false positives. Of the 41 links that expect a link to dbt, it found 14.**

| What the reader did | Links | |
|---|---|---|
| Correct: exactly the labelled dbt nodes, or nothing where nothing is right | 42 | 55.3% |
| Said "unknown" where only unknown is right | 1 | 1.3% |
| Said "unknown" where a careful person can tell | 16 | 21.1% |
| Only counted the task, in the status, as one whose code is not read | 4 | 5.3% |
| Said nothing | 13 | 17.1% |
| False positives: a link where there was none | 0 | |
| Unknowns no label expects | 0 | |

**It is silent too often.** For 13 links it gives no link, no unknown and no count. Each is a Python file, a wheel or a Python notebook in a job where nothing else touches dbt. The reader leaves such a job out of the graph, so what it did not read there goes unsaid, also when the Python runs dbt. That was fixed after this score, before the release: see [After the freeze](#after-the-freeze).

**Read it without the largest repository too.** `kiranskmr/workflows_automation` holds 39 of the 76 links and 35 of the 42 right answers, 26 of them datasets and tasks that rightly link to nothing. Without it the reader got 7 of 37 right, a miss rate of 78.4%, and found 5 of the 31 links.

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **All 12 repositories** | **42 of 76** | **43.4%** | **14 of 41** |
| Without `kiranskmr/workflows_automation` | 7 of 37 | 78.4% | 5 of 31 |
| Without the 18 labels marked `UNSURE:` | 41 of 58 | 27.6% | 14 of 27 |

| Repository | Links | Correct | Misses | Links found |
|---|---|---|---|---|
| kiranskmr/workflows_automation | 39 | 35 | 4 | 9 of 10 |
| randypitcherii/shareables | 9 | 1 | 8 | 1 of 7 |
| SteveRobbinson/next-station | 7 | 0 | 7 | 0 of 7 |
| AnselmoBorges/pocdabdbt | 4 | 0 | 4 | 0 of 4 |
| ShamenParis/databricks-dabs-playbook | 3 | 1 | 2 | 1 of 2 |
| getcommunityone/open-navigator | 3 | 3 | 0 | 1 of 1 |
| kamalendubiswas-db/dbt-dss-demo | 3 | 0 | 2, and 1 rightly unknown | 0 of 2 |
| thangbuiq/reversed-ats-platform | 3 | 0 | 3 | 0 of 3 |
| GonzalezSanchez/iot-monitoring-platform | 2 | 1 | 1 | 1 of 2 |
| DataGobes/jev-demos | 1 | 0 | 1 | 0 of 1 |
| anirvandecodes/job-ready-dbt-databricks-data-engineering-project | 1 | 0 | 1 | 0 of 1 |
| datarootsio/databricks-training-trainees | 1 | 1 | 0 | 1 of 1 |

| Unit | Links | Correct | Misses |
|---|---|---|---|
| A pipeline's dataset | 26 | 26 | 0 |
| `dbt_task` | 17 | 5 | 11, and 1 rightly unknown |
| `notebook_task` | 16 | 9 | 7 |
| `spark_python_task` | 11 | 1 | 10 |
| `python_wheel_task` | 5 | 0 | 5 |
| `pipeline_task` | 1 | 1 | 0 |

Where the reader can tell which dbt project a `dbt_task` runs, it has the right nodes each time: all 5. The other 11 stop before that, at where the project is. All 14 links it found are `inferred`.

## Why it misses

Every link's outcome is in [results/rescored.json](results/rescored.json). The 33 misses have these causes:

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 15 | The task runs a Python file or wheel, whose code is not read, by design (D-n): 10 `spark_python_task`s and 5 `python_wheel_task`s. Eight of them run dbt through a Python runner | **Nothing** for 11, in jobs that are left out; the other 4 are counted in the status | LP-4dz6, LP-p38q |
| 12 | The job checks its code out from Git when it runs (`source: GIT`): 9 `dbt_task`s and 3 notebooks, in 3 repositories. In two of the three the Git URL is the repository itself. All 12 labels are marked `UNSURE:` for this | Unknown | LP-oous |
| 2 | `project_directory` is `${workspace.file_path}/` or `${workspace.root_path}/files/`, where the bundle's own files are deployed. Each is the main dbt task of its repository | Unknown | LP-t8tc |
| 2 | The notebook is Python, and only SQL notebooks are read. One of the two touches no dbt node | Unknown | LP-p38q |
| 2 | The same, in a job that is left out | **Nothing** | LP-4dz6 |

## After the freeze

The plan's definition of done forbids silence, so the 13 silent links were fixed before 0.6.0 (LP-4dz6). Nothing else in the reader was changed.

- **A task that was not read and names dbt is an unknown,** and its job is in the graph. The word is looked for in the task's key, in what the task is given, and in the Python file or notebook it runs, when that is in the bundle. Of a path only the file's name counts, and comment lines do not.
- **Any other task that was not read is counted in the status,** also when its job is left out.

| | Frozen | After |
|---|---|---|
| Correct | 42 | 42 |
| Rightly unknown, of 3 | 1 | 3 |
| Unknown, where a careful person can tell | 16 | 24 |
| Only counted | 4 | 7 |
| Silent | 13 | 0 |
| Misses | 33 (43.4%) | 31 (40.8%) |
| False positives | 0 | 0 |
| Unknowns no label expects | 0 | 0 |

Of the 13, ten are now unknown: the eight tasks that run dbt through a Python runner, and the two Python notebooks. The other three are counted: their Python reads or writes a table of the dbt project, and nothing in the task or its file names dbt.

[results/after-silent-fixes.json](results/after-silent-fixes.json) has this run, on the reader `710bc70d…ae42` at `73aff6e`. **It is not a new out-of-sample result:** the fix was made after reading this corpus. The result to quote is the frozen one.

### The bundle's own files (LP-t8tc, LP-pvr6)

After 0.6.0 the reader learnt that a path where the bundle is deployed, such as `${workspace.file_path}/`, is the bundle's own folder in the repository.

| | Frozen | After |
|---|---|---|
| Correct | 42 | 44 |
| Rightly unknown, of 3 | 1 | 3 |
| Misses | 33 (43.4%) | 29 (38.2%) |
| Links to dbt found, of 41 | 14 | 16 |
| False positives | 0 | 0 |

Both links are right now, the main dbt task of each repository: `project_directory` is `${workspace.file_path}/` in one and `${workspace.root_path}/files/` in the other.

A third link is as right as before, for another reason. `dbt_retry` in `kamalendubiswas-db/dbt-dss-demo` was unknown for its folder. With the folder known it became silent, as `dbt retry` was read as a command that runs nothing. It is now an unknown of its own: what it runs again is known only when it runs.

Every other link's outcome and reason is as before, and so is every link of the GitHub Actions corpus, whose reader shares the code for dbt commands. No DAG of the two Airflow corpora runs `dbt retry`. [results/after-own-files.json](results/after-own-files.json) has this run, on the reader `e7d4def4…b4b3` at `825abaf`. Like the run above, **it is not a new out-of-sample result.**

### A job's Git source that is its own repository (LP-oous)

Then the reader learnt that a job whose `git_source` is the repository the bundle is in checks out files that are here. Its tasks' paths are read from the repository's root, `inferred` and with a note that names the branch the job checks out.

| | Frozen | After LP-t8tc | After |
|---|---|---|---|
| Correct | 42 | 44 | 50 |
| Rightly unknown, of 3 | 1 | 3 | 3 |
| Misses | 33 (43.4%) | 29 (38.2%) | 23 (30.3%) |
| Links to dbt found, of 41 | 14 | 16 | 22 |
| False positives | 0 | 0 | 0 |

Of the 12 tasks that check their code out from Git, 8 are in the two repositories whose `git_url` is the repository itself: the four dbt tasks of `AnselmoBorges/pocdabdbt` and four of `SteveRobbinson/next-station`.

- **Six are right now.**
- **Two run the right model but miss a table.** Next-station's `railway_stations_bronze` and `population_grid_bronze` were unknown and are now a wrong node set. Their labels also expect the source their model's table is. The task's `catalog: main` and `schema: bronze` build `main.bronze.stg_railway_stations`, which the project declares as the source `bronze.stg_railway_stations`. The reader did not read a `dbt_task`'s `catalog` and `schema` (LP-uf2r, [fixed since](#a-dbt-tasks-catalog-and-schema-lp-uf2r)).
- **The other four are still unknown.** They are in `kiranskmr/workflows_automation`, whose `git_url` is `${var.git_url}`, which nothing sets.

All 12 labels are marked `UNSURE:`, so the miss rate without them is unchanged, 20.7%. Every other link's outcome and reason is as before. [results/after-git-source.json](results/after-git-source.json) has this run, on the reader `c393d4d3…35d5` at `cffbc9f`. Like the runs above, **it is not a new out-of-sample result.**

### A dbt task's catalog and schema (LP-uf2r)

With a `warehouse_id`, Databricks makes a `dbt_task`'s dbt profile from the task's `catalog` and `schema`, so the models it runs build there. The manifest in the graph was built with the project's own target. The reader now works out the table each model, seed and snapshot builds under the task's profile, as dbt's own macros name it: its custom database or the catalog; the schema, or `<schema>_<custom schema>`; and its alias. A source that reads that table is loaded by the task, `heuristic`, with a note naming the catalog and schema. A source is matched by its full name, or else by its schema and name, since one with no database of its own reads the profile's catalog. Nothing is matched where the project has its own `generate_schema_name` or `generate_database_name`.

| | After LP-oous | After |
|---|---|---|
| Correct | 50 | 52 |
| Misses | 23 (30.3%) | 21 (27.6%) |
| False positives | 0 | 0 |

The two are next-station's `railway_stations_bronze` and `population_grid_bronze`. Each now loads the source its model's table is, `bronze.stg_railway_stations` and `bronze.stg_population_grid`. Their labels are marked `UNSURE:`, so the miss rate without those is unchanged, 20.7%. Every other link's outcome and reason is as before. [results/after-task-profile.json](results/after-task-profile.json) has this run, on the reader `e1b4ada5…7952` at `1da738d`. **It is not a new out-of-sample result.**

### The Python a job runs (LP-p38q)

Then the reader learnt to read the Python of a `spark_python_task` and of a Python notebook: the tables it reads and writes through `spark.table`, `spark.read.table`, `spark.sql`, `saveAsTable`, `insertInto`, `DeltaTable.forName` and the like, with widgets taken from the task's parameters, or at their defaults as `heuristic`.

| | Frozen | After LP-oous | After LP-uf2r | After |
|---|---|---|---|---|
| Correct | 42 | 50 | 52 | 55 |
| Rightly unknown, of 3 | 1 | 3 | 3 | 3 |
| Misses | 33 (43.4%) | 23 (30.3%) | 21 (27.6%) | 18 (23.7%) |
| Links to dbt found, of 41 | 14 | 22 | 24 | 27 |
| False positives | 0 | 0 | 0 | 0 |

- **Three are right now.** `iot_pipeline.silver_wap` in `GonzalezSanchez/iot-monitoring-platform` was counted only; it reads a table that one relation's name ends with, so it is `heuristic`. `task_c_validate_output` in `databricks-dabs-playbook` and `notebook_task` in `kamalendubiswas-db/dbt-dss-demo` were unknown, as Python notebooks. Both are still unknown for another part as well: the first names dbt in what it prints, and the second has a `%sh` cell.
- **Ten keep their outcome, with new words for why.** Eight run dbt through a Python runner: the reader now reads their Python, but not how it runs dbt, and says so. Six of them are misses, and two are rightly unknown, as their selection is known only when they run. `task_a_setup_data` in `databricks-dabs-playbook` names dbt, so it is still unknown where its label expects no link. `jev_semantic_tests` in `DataGobes/jev-demos` runs SQL in a loop whose tables are known only when it runs.

Without the `UNSURE:` labels the miss rate is 15.5%, from 20.7%. [results/after-task-python.json](results/after-task-python.json) has this run, with LP-uf2r's change too, on the reader `7c0637f6…ead9` at `5643005`. Like the runs above, **it is not a new out-of-sample result.**

### A task that runs a job (LP-yn14)

Then each task of the job a `run_job_task` runs became part of it, and the scorer scores such a task by its parts (see [fresh/README.md](fresh/README.md#a-task-that-runs-a-job-lp-yn14-22-december-2026)). No task of this corpus is a `run_job_task`, and every link's outcome and reason is as it was at `d4bf8d1`, the reader before the change: 55 correct, 3 rightly unknown and 18 misses (23.7%), with no false positives. [results/after-run-job-tasks.json](results/after-run-job-tasks.json) has this run, on the reader `1d89a883…f962` at `99c9be2`.

### A pipeline_task's datasets (LP-0zan)

Then each dataset of a pipeline became part of the `pipeline_task` that refreshes it, so impact reaches the task from what the datasets read. The scorer already gave such a task what its pipeline's datasets do, so every link's outcome and reason in this corpus and the fresh one is as it was. [results/after-pipeline-parts.json](results/after-pipeline-parts.json) and [fresh/results/after-pipeline-parts.json](fresh/results/after-pipeline-parts.json) have the runs, on the reader `9b185214…7be7` at `3c9f20e`.

### A Python notebook's `%sql` and `%run` cells (LP-e9bc)

Then a job's Python notebook had its `%sql` cells read as a SQL notebook's, and its `%run`s followed. Each notebook that a `%run` names is read in its place, in the notebook's own context. Every link's outcome and reason in this corpus and the fresh one is as it was. In `getcommunityone/open-navigator`, `serving_sync.ingest_neon_to_uc` runs `./serving_tables`, which defines the list of tables it writes in a loop. That task was only counted, and now writes each of them, none of which is a dbt node. The `%sh` cell of `kamalendubiswas-db/dbt-dss-demo`'s setup notebook is still an unknown. [results/after-notebook-cells.json](results/after-notebook-cells.json) and [fresh/results/after-notebook-cells.json](fresh/results/after-notebook-cells.json) have the runs, on the reader `e9111d3d…4003` at `1a36cac`. **It is not a new out-of-sample result.**

### A job's Jupyter notebooks (LP-ux23)

Then a job's Jupyter notebook was read as its language says, and a `%run` was followed into one. Every link's outcome and reason is as it was. One task of this corpus runs a Jupyter notebook, `daily_gsheets_sync.run_sync` in `randypitcherii/shareables`. It was an unknown, a notebook that is not read. It is now read, names no table and leaves nothing unknown, so it is counted as code that may reach a table in a way that is not followed. [results/after-jupyter.json](results/after-jupyter.json) has the run, on the reader `d31a5fba…d82b` at `88fa0ab`. **It is not a new out-of-sample result.**

### A pipeline's Jupyter notebooks at their lines (LP-7q3b)

Then each line of a pipeline's Jupyter notebook was mapped to its line in the file. No pipeline of this corpus reads a Jupyter notebook, and every result is as it was. [results/after-pipeline-jupyter-lines.json](results/after-pipeline-jupyter-lines.json) has the run, on the reader `022fd0c6…f148` at `bcd26e8`. **It is not a new out-of-sample result.**

### A for_each_task over a literal list (LP-1r8j)

Then a `for_each_task` whose inputs are a literal JSON list had its task read once for each input. No job of this corpus has one, and every result is as it was. [results/after-for-each.json](results/after-for-each.json) has the run, on the reader `a5495ce8…3731` at `a02eba5`. **It is not a new out-of-sample result.**

### What EXECUTE IMMEDIATE runs (LP-2yac)

Then each text a SQL task's `EXECUTE IMMEDIATE` may run was read, from its session variables. No task of this corpus has one, and every result is as it was. [results/after-execute-immediate.json](results/after-execute-immediate.json) has the run, on the reader `03359e2f…d2f1` at `61faf5f`. **It is not a new out-of-sample result.**

### A pipeline's SQL flows (LP-8mq)

Then a pipeline's `CREATE FLOW`, `AUTO CDC`, `APPLY CHANGES` and a streaming table's own `FLOW` were read as what fills the table. No pipeline of this corpus has one, and every result is as it was. [results/after-sql-flows.json](results/after-sql-flows.json) has the run, on the reader `3fc490cc…c5f9` at `2dcfeaa`. **It is not a new out-of-sample result.**

## The fresh corpus: search 2 as it was meant (LP-6vp4)

`gh search code` puts quotes around a query argument that holds a space, so search 2, `pipeline_task dbt_task`, looked for that exact phrase and found nothing. It was run again on 21 December 2026, once, through the endpoint gh calls (`gh api -X GET search/code -f q='pipeline_task dbt_task language:yaml'`), and returned 95 hits: [hits/q2_planned.json](hits/q2_planned.json). The plan, replayed with those hits in place and every other hit's recorded outcome, takes 4 repositories from search 2, which displace 4 of this corpus's 12 from the round-robin. Those 4 were labelled blind into [fresh/](fresh/README.md); this corpus is kept as it was.

On them the reader, unchanged since `591071d`, got 78 of 100 links right and found 17 of the 34 links to dbt: a miss rate of 21.0%, with no false positives ([fresh/results/first.json](fresh/results/first.json)). Its misses are Python that tasks run, datasets made in a loop, `CREATE FLOW`, `run_job_task`, `EXECUTE IMMEDIATE` and a `for_each_task` over a literal list, each with an issue in [fresh/README.md](fresh/README.md).

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`f9b428b`) before any scoring rule was written or a label read: `ca356130…`, over the reader and its linker, the shared reading code, the parsers it reads with and the dbt parser. Both runs below have that hash.
2. **The dbt graph.** No repository commits a manifest, so the scorer writes the one `dbt parse` would write from each project's files ([../dbt_files.py](../dbt_files.py)) and indexes it as the extension does. What the files cannot say, such as the catalog and schema, is in [targets.json](targets.json) with where it was found. It was recorded from the repositories' files, and committed (`9501476`), before the reader was run on them.
3. **Scored on the graph.** Each unit's dbt nodes are compared with the label's three lists: what it runs, reads and writes. The rules are in [tool.py](tool.py).
4. **One scan,** with the default setting, the whole workspace.
5. **One fault of the scorer, corrected after reading the first run.** [results/first.json](results/first.json) is the first run: 33 correct, 42 misses (55.3%) and no false positives. Reading it showed that the manifest writer did not know that dbt reads a Databricks source's `catalog` as its `database`. `kiranskmr/workflows_automation`'s eight source tables were written in the wrong catalog, so nothing that reads them could match. [results/rescored.json](results/rescored.json) is the same reader on the same files, and is the result reported here. Nine links changed, all in that repository and all from miss to correct: its eight `base_` datasets, and the task that refreshes their pipeline.
6. **One of its reasons, corrected too.** The first two runs called all the unread Python "counted only", from what the reader read. The status counts it only in a job that is in the graph, so the scorer now looks there. 11 of the 33 misses have another reason for it, and no link's outcome changed.

## How it was chosen

1. **The plan came first.** The searches, the acceptance criteria, the exclusions and the stopping rule were written on 2026-12-13 before any search ran, and were not changed after. They are in `repos.json` (`search_plan`, `acceptance_criteria`, `excluded`, `stopping_rule`).
2. Five GitHub code searches, run once each on 2026-12-13 with `gh search code`, in this order, 100 hits each at most:
   1. `dbt_task` in YAML files
   2. `pipeline_task dbt_task` in YAML files
   3. `dbt` in files named `databricks.yml`
   4. `"from pyspark import pipelines"` in Python files
   5. `"CREATE OR REFRESH"` in SQL files
3. Hits were saved as returned, numbered in that order and taken in that order. None was skipped for being easy or hard. Hits in the databricks, databrickslabs, databricks-industry-solutions, databricks-demos and dbt-labs organisations, and repositories already seen, were passed over and are not counted as rejections.
4. A repository was taken only if it is not a fork; holds a `dbt_project.yml` of its own; holds a `databricks.yml` with a top-level `bundle:`; has a bundle that, with its includes, runs dbt from a job task or defines `resources.pipelines`; holds the dbt project that bundle runs or that its pipelines sit beside; totals 200 MB or less at HEAD; and can be fetched. Unchanged copies of templates, tutorials and examples (`databricks bundle init` output, `databricks/bundle-examples`, jaffle_shop) were turned down; two such copies were compared with the template's tree, file by file, by blob SHA.
5. Pass 1 read each search until it took two repositories; pass 2 went round the searches one repository at a time until twelve were taken. Search 1 stopped after hit 17 and search 3 after hit 19. Search 2 returned no hits, because gh sent it as one quoted phrase (see [fresh/](fresh/README.md)); searches 4 and 5 returned 5 and 1, and none qualified. The stopping points, the hits passed over and the 7 candidates turned down, with reasons, are in `repos.json`.
6. Each repository is pinned to the 40-character SHA of its default branch's HEAD when it was checked.
7. The repositories were fetched as data: `git init`, `remote add`, a shallow fetch of the SHA without submodules, and checkout of `FETCH_HEAD`, with hooks off (`-c core.hooksPath=/dev/null`, the hooks folder removed), `protocol.file.allow=never`, and LFS smudging off (`GIT_LFS_SKIP_SMUDGE=1`, LFS filters emptied). Nothing from a repository was imported, executed, installed or built: no dbt, no Databricks CLI, no notebooks.

## How it was labelled

1. **Blind.** The labeller read only the corpus layout, the scorer, the Airflow and Dagster corpora's method and format, Databricks', dbt's and GitHub's public documentation, the Databricks CLI's source where its behaviour mattered, and the repositories' own files. It did not read any reader, its design or its tests.
2. **The CLI's rules.** Each bundle was loaded as the Databricks CLI loads it: `include:` globs expanded with Go's `filepath.Glob`; the target the CLI picks with no `-t` (none defined gives one named `default`, one is picked, several need `default: true`); variables from target values, then defaults, with lookups resolved only at deploy time. Every target is recorded, and links say when another target would change them.
3. **Every unit of an in-scope bundle.** A bundle is in scope when it holds, names or runs a dbt project, or has a unit that touches a dbt node. Each of its job tasks and pipeline datasets is a link, `none` when it touches no dbt node. Tasks wholly upstream of what dbt reads, other bundles, CI, Terraform and the like are listed in `out_of_scope`.
4. **The code each task runs.** Notebooks, scripts and wheel entry points were read to find the tables a task reads and writes and, where a task runs dbt itself, the dbt commands it runs (`commands_derived`). Job parameters and widgets were taken at their declared defaults.
5. **dbt's rules, from the project files.** Node sets were worked out with a script of the labeller's own. It reads `dbt_project.yml`, SQL `config()` blocks, YAML properties and `ref()`/`source()` calls, and applies dbt's selection syntax and each command's resource types. Jinja `enabled:` values were evaluated by hand against the environment the task sets. dbt source tables follow dbt's defaults and dbt-databricks's `catalog` alias.
6. **Unknown only when the files cannot tell.** Three links are `unknown`: a `dbt retry`, and two jobs whose selection is `state:modified+` only when a manifest can be downloaded at run time.
7. **Checked by eye.** The labels were drafted by that script from a hand-written specification per repository, then every link in all twelve repositories was checked against the files; line numbers were also checked mechanically. The conventions are listed in `repos.json`.

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "pins": {"databricks_cli_version": null, "pipelines": "<channel, or null>", "dbt": "<as the job's environment or libraries write it>"},
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "targets": {
    "<bundle's databricks.yml>": {
      "bundle_name": "...", "include": ["..."],
      "targets": {"<name>": {"default": true, "mode": "development", "variables": {}, "overrides_resources": ["jobs"], "presets": null}},
      "chosen_without_t": "<target name>", "why": "<the CLI's rule that picked it>",
      "variables_that_matter": {"<var>": {"value": "...", "from": "default | target | unset | lookup"}},
      "notes": "..."
    }
  },
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": ["<one object per unit, below>"]
}
```

A job task:

```json
{
  "id": "job_task:<job key>.<task_key>", "unit": "job_task",
  "bundle": "<databricks.yml>", "file": "<file defining the task>", "line": 0,
  "job": "<job key>", "task_key": "...", "task_type": "dbt_task | notebook_task | spark_python_task | python_wheel_task | pipeline_task | ...",
  "task_as_written": {}, "commands_as_written": ["<dbt_task only>"], "commands_derived": ["<dbt commands a notebook or script runs>"],
  "project_directory": "<dbt_task only>", "profiles_directory": null, "source": "GIT | WORKSPACE | null",
  "depends_on": ["<task_key>"], "run_if": null, "job_schedule": {}, "job_git_source": null,
  "resolved_under_target": "<target>", "task_resolved": {},
  "project_path": "<dbt project folder>", "package": "<dbt project name>",
  "expect": "resolved | none | unknown", "unknown_reason": null,
  "runs": {"models": [], "other_nodes": []},
  "reads": {"models": [], "other_nodes": [], "sources": []},
  "writes": {"sources": []},
  "varies_by_target": [{"target": "...", "what": "..."}],
  "reason": "<how it was worked out; starts with UNSURE: when unsure>"
}
```

A pipeline dataset:

```json
{
  "id": "pipeline_table:<pipeline key>.<dataset>", "unit": "pipeline_table",
  "bundle": "...", "file": "<file defining the dataset>", "line": 0,
  "pipeline": "<pipeline key>", "pipeline_file": "...", "pipeline_line": 0,
  "dataset": "...", "dataset_type": "...",
  "pipeline_catalog_as_written": "...", "pipeline_schema_as_written": null, "pipeline_target_as_written": "...",
  "resolved_under_target": "...", "pipeline_catalog": "...", "pipeline_schema": "...",
  "full_name": "<catalog.schema.name, or null when temporary>",
  "project_path": "...", "package": "...",
  "expect": "resolved | none | unknown", "unknown_reason": null,
  "loads": {"sources": []},
  "reads": {"models": [], "other_nodes": [], "sources": []},
  "varies_by_target": [],
  "reason": "..."
}
```

What the lists mean:

| List | For a job task | For a pipeline dataset |
|---|---|---|
| `runs` | the dbt nodes its dbt commands build | (none) |
| `reads` | dbt relations and dbt source tables its own code reads; empty for a task that runs dbt | dbt relations and dbt source tables its query reads directly |
| `writes` / `loads` | dbt sources whose tables it writes | dbt sources whose table is the dataset |

Models are named in `models`. Seeds, snapshots and functions go in `other_nodes` as `seed.<name>`, `snapshot.<name>` and `function.<name>`. Sources are `<source>.<table>`. Tests are never listed. A link with `"expect": "none"` or `"unknown"` has empty lists, and an `unknown` link has an `unknown_reason`. A `resolved` link with every list empty is a task that runs dbt but builds no node, and its reason says so.

Counts by unit and type: 50 job tasks (`dbt_task` 17, `notebook_task` 16, `spark_python_task` 11, `python_wheel_task` 5, `pipeline_task` 1) and 26 pipeline datasets, all in one SQL pipeline. Of the 26 tasks that run dbt, 17 are `dbt_task`s and 9 run dbt from a notebook or a Python script.

## Limits

- **One labeller, not two.** Nobody checked the labels independently. 18 are marked `UNSURE:`: 12 because a task with `source: GIT` runs a branch at run time, not the pinned files (in one bundle from a Git URL the files do not give); 2 because a table named with two parts has a catalog the files do not set; 1 because a notebook branches on parameters taken at their defaults; 1 because it lists a dbt function a command builds; and 2, plus one of the Git ones, on what counts as touching a dbt node (an unrelated bundle reading Databricks system tables that a dbt project declares as sources, tables copied from another database, governance DDL on a dbt model).
- **Pipelines are thin.** The two searches aimed at pipelines took nothing. All 26 pipeline datasets come from one repository's SQL pipeline in the legacy syntax (`CREATE OR REFRESH [TEMPORARY] LIVE TABLE`, `LIVE.` references, `target:`). No label covers a Python pipeline, a streaming table, a pipeline with `schema:`, or a dataset that is a dbt source's table.
- **One repository is half the corpus.** `kiranskmr/workflows_automation` holds 39 of the 76 links, 29 of them `none`. Read pooled results per repository too.
- **Few rightly unknown links.** Only 3 links expect `unknown`, so the corpus says little about links a reader should not resolve.
- **Node sets are stand-ins.** No repository commits a dbt manifest, so every set comes from the project files through the labeller's script. Where a `ref()` sits inside a macro the script cannot see it. Jinja in `enabled:` was evaluated by hand.
- **Tasks were read, not run.** What a notebook, script or wheel reads and writes comes from reading its code with the job's parameters at their defaults.
- **Default targets only.** Each link is labelled under the target the CLI picks with no `-t`. Other targets are recorded, and noted on a link only where its lists would change.
- **Versions.** Several bundles pin no Databricks CLI version, and several dbt pins are ranges. One project runs dbt v2 (`dbt-oss` 2.0.11). The labels use the rules of the versions read.
- **Licences.** Five repositories have no licence file, and `GonzalezSanchez/iot-monitoring-platform`'s LICENSE reserves all rights and forbids use or copying without written permission. They were read as data only. The labels quote names, paths and short fragments, not code, but scoring fetches the repositories.
- **Search counts.** `gh search code` returned 0 hits for search 2, and 5 and 1 for searches 4 and 5, although matching files exist: one taken repository has a job file with both `pipeline_task` and `dbt_task`, and pipeline SQL with `CREATE OR REFRESH`. The results were kept as returned, as the plan says, so these searches did not reach the repositories they were meant for.
