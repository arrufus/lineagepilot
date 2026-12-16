# LineagePilot

See what is upstream and downstream of the model you are editing, and what a change to it would reach, from the dbt artifacts already in your workspace. LineagePilot runs locally: no server, no account, no warehouse connection.

> **What to expect.** What LineagePilot shows is accurate as far as it goes, and it says where it could not tell: what it could not check is listed under **Unknowns**. A task whose code it does not read, and that does not mention dbt, is counted. The Airflow linkage is the part to judge carefully. On 35 task links in 12 repositories it had never seen, it linked 15 correctly and listed 19 of the other 20 as unknown. One was wrong, and it made no link where there was none. See [Airflow](#airflow). The Dagster linkage, new in 0.4.0, made no wrong link on 110 links in 12 repositories it had never seen, but linked only 16: it reads dagster-dbt's own APIs, and lists most of what projects build with their own helpers as unknown. See [Dagster](#dagster). The readers of Looker, Lightdash and Power BI are new in 0.5.0. On repositories they had never seen, Looker got 452 of 493 links right, Lightdash 1,565 of 1,722, and Power BI 437 of 646, most of whose misses are in projects on databases it does not read yet. Across the three, 6 links were made where there was none. See [Looker](#looker), [Lightdash](#lightdash) and [Power BI](#power-bi). The readers of Databricks and GitHub Actions are new in 0.6.0, and the samples are small. On repositories they had never seen they made no link where there was none, but found only 14 of the 41 Databricks links to dbt, and 14 of the 38 from GitHub workflows. See [Databricks](#databricks) and [GitHub Actions](#github-actions).

## What you get

- **CodeLens** on each model file and on each entry in a YAML properties file: everything downstream, for example `↓ 14 models · 1 exposure · 2 metrics · 3 Airflow tasks · PII`. Click it to see the downstream in the Lineage view.
- **Hovers** on `ref()` and `source()` calls, and on the columns of the model you are editing: the direct upstream and downstream, with how each link is known (declared in the manifest, inferred from compiled SQL) and the column-lineage state.
- **Problems**: conformance and PII rules, each linked to its documentation. Results LineagePilot could not check are shown as "Not checked", never as passes. PII findings are *indicators*, from tags, names and lineage, not verified exposure.
- **Lineage view** in the activity bar: the upstream and downstream of the open file, one level at a time. Click a node to open it. A DAG file, Databricks bundle, GitHub workflow, LookML view or Power BI table shows what was read in it, also when it is beside the dbt project, such as at the root of the repository.
- **Pipelines view** in the activity bar, grouped by tool: for Airflow, the DAGs and tasks that run or read the open model, those of the open DAG file, or all of them; for Dagster, the code locations, with their dbt asset definitions, jobs, schedules and the assets that read dbt; for Databricks, the bundles' jobs and declarative pipelines, with their tasks and datasets; for GitHub Actions, the workflows and their jobs. Each comes with how sure the link is and why, then what could not be read. Click one to open its file at the line. All these files are only ever parsed, never imported or run. See [Airflow](#airflow), [Dagster](#dagster), [Databricks](#databricks) and [GitHub Actions](#github-actions).
- **Consumers view** in the activity bar, grouped by tool: what reads the open model from outside dbt, such as a metric, a Looker view, a Lightdash chart or a Power BI report page, and which of its columns. With a LookML view or a Power BI table open, what reads that. LookML, Lightdash charts and Power BI Projects are only ever parsed. See [Looker](#looker), [Lightdash](#lightdash) and [Power BI](#power-bi).
- **Lineage graph** (**Show Lineage Graph**, or the graph icon on a node in the Lineage view): the model, or one of its columns, with everything around it to the depth you choose. Filter by kind and tool, highlight by name, and press **+** on a node at the edge to see further. Click a node for its details, its columns and its links, with a preview of its file beside the graph; double-click to open it, or **Impact** to see everything a change could reach. Solid edges are declared in the manifest, dashed ones inferred from SQL. The graph follows your theme and works from the keyboard: Tab to a node, the arrow keys to follow its edges (the view moves along with them), Enter for details, O to open.
- **Change Impact Review** (**Review Changes**, or the compare icon on the Lineage view): what your branch and working tree change, against the merge-base with the default branch or a base you choose. It shows each changed model and its columns as a diff, then what that reaches, grouped by models, exposures and the dbt semantic layer (down to the metrics whose measures read a changed column), then the pipelines that run them and the consumers that read them, each by tool, then, when a source changed, what loads it, then owners, each with how sure it is and what says so, then an **Unknowns** section for everything that could not be checked. **Copy as Markdown** puts it on the clipboard for your pull request; `lineagepilot review` prints the same text for the same inputs. See [Reviewing a change](#reviewing-a-change).
- **Status bar**: node count and manifest age, or a warning when model files are newer than the manifest.
- **Commands** (LineagePilot: …): Show Lineage Graph, Analyze Impact of Current Model, Review Changes, Refresh dbt Artifacts, Re-index Lineage, Export Lineage Graph (JSON, Mermaid, DOT, GraphML, Cypher), Export PII Inventory (Markdown, CSV), Show Status, Restart Language Server, Show Output, Open Sample Project, Apply the Sample Change.

## Requirements

- A dbt project with `target/manifest.json`, from `dbt parse`, `dbt compile` or `dbt docs generate`. Manifest schema v12 (dbt 1.8 to 1.12, and Fusion) is supported.
- For column lineage: compiled SQL (`dbt compile`) and `target/catalog.json` (`dbt docs generate`). Without them, column lineage shows as *unknown* and impact falls back to whole models.
- The dbt semantic layer is read from the manifest, written either way, with measures or in dbt 1.12's newer form. dbt Fusion leaves it out of the manifest (as of Fusion 2.0.9), so with Fusion no metrics are shown.
- **Python 3.10 or later.** LineagePilot looks, in order, at the `lineagePilot.python.interpreterPath` setting, the Python extension's selected interpreter, `python3` on `PATH` (`py -3` on Windows), and Pythons installed by [uv](https://docs.astral.sh/uv/). If it finds none and uv is installed, it offers to have uv download one; nothing is downloaded without your consent.

Large projects index in the background: the model-level lineage is ready in seconds, and column lineage follows. The index is cached, so reopening a project is fast.

LineagePilot runs in VS Code 1.93 or later, and in editors built on it, such as Cursor, Windsurf and VSCodium. Where there is no Python extension, it finds Python on `PATH` or through the setting.

## Install

LineagePilot is on the **VS Code Marketplace** and **Open VSX**. Search the Extensions view for **LineagePilot**, or from a terminal:

```
code --install-extension lineagepilot.lineagepilot
```

Editors built on VS Code install it from whichever of the two they use.

**Without a connection to either**, download `lineagepilot-<version>.vsix` from the latest release on GitHub, <https://github.com/arrufus/lineagepilot/releases/latest>. Its SHA-256 is in `SHA256SUMS` beside it: `shasum -a 256 lineagepilot-<version>.vsix` on macOS and Linux, `Get-FileHash lineagepilot-<version>.vsix` in PowerShell. Install it with **…** › **Install from VSIX…** in the Extensions view, or `code --install-extension lineagepilot-<version>.vsix`. An extension installed from a file does not update itself: install the newer file the same way.

The same VSIX works on macOS, Linux and Windows: the language server is pure Python and ships inside it.

## Get started

When it is installed, VS Code opens the **Get Started with LineagePilot** walkthrough. Open it again at any time with **Help** › **Welcome**, or **Welcome: Open Walkthrough…** in the Command Palette. It covers Python, your dbt artifacts, the sample project, lineage, the review, your pipelines, and what reads your models in BI tools.

**No dbt project to hand?** **LineagePilot: Open Sample Project** copies a small project written for LineagePilot to a folder you choose and opens it. It has real dbt 1.12 artifacts, three Airflow DAG files, two Dagster code locations, a Databricks bundle, GitHub Actions workflows, LookML, a Lightdash chart, a Power BI Project and a prepared change, and needs neither dbt, Airflow, Dagster, the Databricks CLI nor any BI tool:

1. Trust the folder when VS Code asks. The review needs Git, which Restricted Mode turns off.
2. Open `models/marts/orders.sql` for the CodeLens, hovers, the Lineage, Pipelines and Consumers views and the graph.
3. In **Source Control**, initialize a repository and commit everything.
4. **LineagePilot: Apply the Sample Change** renames a column of the mart, and puts the manifest `dbt compile` would write in `target/`.
5. **LineagePilot: Review Changes** shows what the rename reaches: four models, a dashboard, the metrics and the saved query of the dbt semantic layer, four Airflow tasks, the Dagster definitions, job and schedule that run the models, with the assets that read them, three tasks of a Databricks job and three datasets of a pipeline, three jobs of a GitHub workflow, and the Looker view and explore, the Lightdash chart, and the Power BI table and report page that read the renamed column, all with their owners, and seven unknowns.

The sample's own `README.md` says what each file is for.

## Reviewing a change

A review compares what a changed model's compiled SQL selects with a baseline, so **run `dbt compile` after your edit**. Until you do, the review says the file is newer than the manifest, marks its columns unknown and lists everything below it at model level. **Run dbt compile** on the review does it for you.

The baseline is, in order:

1. the manifest in `lineagePilot.baseline.manifestPath`, typically the production one you use for dbt's `--state`. This is the one to set if you can: it knows what is deployed, and works with no `catalog.json`.
2. `target/catalog.json`, which lists what the warehouse held when `dbt docs generate` last ran. If you built the changed model before that, a rename no longer shows as a change.
3. nothing: the model's columns are marked unknown.

What the rows mean:

- **Column** rows are traced from a changed column through compiled SQL.
- **Model level** rows depend on a changed model, but no changed column is traced to them. They are listed because comparing column names cannot rule out a change in how an unchanged column is computed.
- **Confidence** uses the graph's line styles: solid when an artifact declares the link, dashed when parsing inferred it, dotted when a pattern suggested it.

What goes under **Unknowns**, rather than being left out: a changed macro or `dbt_project.yml` (which models they affect is not worked out), a new file the manifest has not seen, a downstream model whose SQL cannot be parsed, and a change to a properties file, which is listed but not followed downstream because it documents the data rather than changing it.

A changed file that a reader read, such as a DAG file, a LookML view or a Power BI table, lists what the reader found in it, and what is below that at model level: a DAG file its DAG and tasks, each with what it runs, the tasks it follows and what it loads. That works anywhere in the workspace, so DAG files at the root of the repository beside a dbt project in a folder are reviewed too, by their path from the project (`../dags/daily.py`). Files outside the workspace are only counted.

## Workspace Trust

A cloned repository can contain anything, so in **Restricted Mode** LineagePilot only reads the project's artifacts:

- it never runs dbt (**Refresh dbt Artifacts** is unavailable);
- it never runs a Python interpreter from inside the workspace, not even to check its version;
- it uses only its built-in rules, not `.lineagepilot/rules.yml`;
- it cannot review changes, because VS Code turns its Git extension off, and the review says so rather than reporting that nothing changed.
- it does not apply the sample project's change, which writes files.

The interpreter and dbt executable settings are machine-scoped: a workspace's `.vscode/settings.json` cannot set them. VS Code also ignores a workspace's artifact size limit and baseline manifest in Restricted Mode.

## Settings

| Setting | Default | |
|---|---|---|
| `lineagePilot.python.interpreterPath` | empty | Python for the language server. Machine-scoped. |
| `lineagePilot.dbt.executablePath` | empty (`dbt` on `PATH`) | The dbt that **Refresh dbt Artifacts** runs. Machine-scoped. |
| `lineagePilot.index.columnLineage` | `true` | Trace lineage column by column. |
| `lineagePilot.index.maxArtifactMB` | `512` | Larger artifacts are not indexed. |
| `lineagePilot.baseline.manifestPath` | empty | The manifest **Review Changes** compares columns with. Absolute, or relative to the dbt project. |
| `lineagePilot.airflow.dagFolders` | `["**/dags"]` | Folders in the workspace that hold Airflow DAG files. `**/dags` finds any folder called `dags`, up to six levels down. A folder that is a link out of the workspace is not read. |
| `lineagePilot.dagster.paths` | `["."]` | Folders in the workspace that hold Dagster definitions. `.` is the whole workspace. A folder that is a link out of the workspace is not read. See [Dagster](#dagster). |
| `lineagePilot.databricks.paths` | `["."]` | Folders in the workspace that hold Databricks Asset Bundles. `.` is the whole workspace. A folder that is a link out of the workspace is not read. See [Databricks](#databricks). |
| `lineagePilot.githubActions.paths` | `["."]` | Folders in the workspace that hold a `.github/workflows` folder with GitHub Actions workflows. `.` is the workspace folder itself, not the folders inside it. See [GitHub Actions](#github-actions). |
| `lineagePilot.looker.paths` | `["."]` | Folders in the workspace that hold LookML. `.` is the whole workspace. Includes are followed only to LookML files found here. See [Looker](#looker). |
| `lineagePilot.looker.sqlDialect` | empty (the dbt adapter's) | The SQL dialect of the LookML's `sql_table_name` and derived tables. See [Looker](#looker). |
| `lineagePilot.lightdash.paths` | `["."]` | Folders in the workspace that hold the charts and dashboards `lightdash download` writes. `.` is the whole workspace. See [Lightdash](#lightdash). |
| `lineagePilot.powerbi.paths` | `["."]` | Folders in the workspace that hold Power BI Projects. `.` is the whole workspace. See [Power BI](#power-bi). |
| `lineagePilot.trace.server` | `off` | Log the messages to and from the language server. User settings only (in a remote window, the remote machine's). |

## Airflow

LineagePilot reads your DAG files as syntax, to work out which tasks run which models. It never imports or runs them, in any workspace, so airflow and cosmos need not be installed. It understands:

- Astronomer Cosmos `DbtDag` and `DbtTaskGroup`, and its single operators. A group is one link, with the task ids Cosmos should render for each model worked out from the manifest. This mapping is checked for Cosmos 1.11 and later.
- dbt commands in `BashOperator`, `KubernetesPodOperator`, `DockerOperator` and `SSHOperator`, including `cd x && dbt run`, several commands in one string, and `docker exec`.
- SQL operators: which dbt models' tables their SQL reads or writes.
- Task order, from `>>`, `<<`, `set_upstream`, `set_downstream` and `chain()`.
- Values from constants in other workspace files, `Path(__file__)`, environment variable defaults, local helper functions, and helper functions imported from other workspace files, one level deep.
- A path built on an environment variable with no default, such as `$AIRFLOW_HOME/dbt`, matched by the path after the variable.
- dbt run in a container: a path that matches no project is mapped through the task's bind mounts, or else to the workspace's only dbt project.

Links are labelled by how sure they are. **Most are `heuristic`**, because a path in a DAG file is usually a path inside a container, or depends on an environment variable's default. They are shown anyway, with the reason, because hiding them would hide most of the real ones.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed: tasks built in a loop or a factory, from a `manifest.json` read when Airflow parses the file, by a wrapper class or a helper two levels deep; selectors that need dbt's state; Jinja or shell variables; a remote manifest; a generated project; a DAG file that cannot load. [corpus/airflow/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/airflow/README.md) says how often the scanner gets it right on repositories it had never seen, and why it misses.

`lineagepilot airflow` prints the same scan on the command line.

## Dagster

LineagePilot reads your Dagster definitions as syntax, to work out which dbt models each asset definition, job and schedule runs, and which of your other assets read them. It never imports or runs them, in any workspace, so dagster and dagster-dbt need not be installed. It follows **dagster 1.13.29 and dagster-dbt 0.29.29**, and understands:

- dbt components: `DbtProjectComponent` in a `defs.yaml`, with its `project` (`{{ project_root }}` included), `select`, `exclude`, `selector` and `translation`.
- `@dbt_assets`, with `DbtProject(project_dir=…)` or a manifest path, and the older `load_assets_from_dbt_project` and `load_assets_from_dbt_manifest`, also inside a `@repository` function or wrapped in `with_resources`.
- Asset jobs, `define_asset_job`, whose selection is `AssetSelection` (`.all`, `.keys`, `.assets`, `.groups`, `.upstream`, `.downstream`, `|`, `&` and `-`), `build_dbt_asset_selection`, or a selection string such as `key:orders+` or `group:marts`.
- Schedules: `ScheduleDefinition`, `@schedule` and `build_schedule_from_dbt_selection`.
- Assets that read a dbt asset: `@asset(deps=…)`, `AssetIn`, the function's own parameters, `@multi_asset(specs=…)` and `AssetSpec(deps=…)`, by key or through `get_asset_key_for_model`.
- The code location each is in: a `dg` project's name, a `workspace.yaml` or `dagster_cloud.yaml` entry, `[tool.dagster]` in `pyproject.toml`, or else the module whose `Definitions(…)` call loads it.
- Values from constants and helpers in other workspace files, and environment variables read with a default.

Asset keys and groups follow dagster-dbt's defaults: `meta.dagster.asset_key`, `[schema, name]` or `[name]`, and `meta.dagster.group` or the dbt group. A component's `translation` is read when it is literal text and `{{ node.<field> }}` placeholders. These rules were checked against dagster-dbt itself.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a custom `DagsterDbtTranslator`;
- keys or selections worked out when Dagster loads;
- definitions made in a loop or a factory;
- a decorator of the workspace's own that makes dbt assets;
- assets loaded from a package outside the workspace;
- Python that runs dbt itself (`subprocess`, dbt's Python API, `DbtCliResource.cli` outside `@dbt_assets`, or Dagster Pipes);
- a legacy loader's groups, which changed between dagster-dbt versions.

A job or asset built on something that cannot be read is an unknown too, not left out. Answer them in the [annotation file](#the-annotation-file), with `tool: dagster`.

[corpus/dagster/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/dagster/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. **Expect it to do well on projects that use dagster-dbt's own APIs, and to list as unknowns definitions that a project builds with its own helpers.**

`lineagePilot.dagster.paths` sets the folders to look in. By default LineagePilot looks in the whole workspace, for `defs.yaml` files, `pyproject.toml` files with `[tool.dg]` or `[tool.dagster]`, and Python files that import Dagster. If you narrow it, keep the folder that holds your `dg` project's `pyproject.toml` or your `workspace.yaml` in it: without them, code locations cannot be named and a component's `{{ project_root }}` cannot be filled.

`lineagepilot review` and `lineagepilot impact` read Dagster too: `--dagster-path` sets the folders, and `--no-dagster` leaves Dagster out.

## Databricks

LineagePilot reads your Databricks Asset Bundles as text, to work out which dbt models each job and pipeline runs, reads or feeds. It never runs the Databricks CLI or any code in a bundle, and never connects to Databricks. It follows the **Databricks CLI 1.28.0**, and reads:

- **The bundle:** `databricks.yml` and the files its `include:` names, with variables, `${bundle.…}` and `${resources.…}` filled in where their values are literal.
- **One target,** the one the CLI picks when none is named: the bundle's only target, or the one marked `default: true`. That is usually your development target, as your dbt manifest usually is, so their table names line up. Where the CLI would refuse to choose, only the values outside the targets are read. **Review Changes** says which target was read.
- **Jobs** and the order of their tasks, with the job's schedule:
  - a `dbt_task`: the models each of its `commands` runs, in its `project_directory`;
  - a `sql_task` with a file, or a `notebook_task` with a SQL notebook: the dbt tables its SQL reads and writes;
  - a `pipeline_task` or `run_job_task`: the bundle's pipeline or job that it runs.
- **Spark Declarative Pipelines,** from the files, notebooks and folders in `libraries`:
  - in SQL: materialized views, streaming tables and views, also in the older `LIVE` syntax;
  - in Python: `pyspark.pipelines` and the older `dlt` module, with `spark.read.table`, `dlt.read`, `spark.sql` and the helpers a dataset's function calls.

A dataset that is a dbt source's table loads that source, so a change to the pipeline's code is reviewed through the source to the models below it. Tables are matched to your dbt relations by name: a full name is `inferred`, a partial name that exactly one relation ends with is `heuristic`.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a task whose code the job takes from Git when it runs (`source: GIT`, or a `git_source`);
- a path in the Databricks workspace, such as `${workspace.file_path}`;
- a task that runs a Python file, a wheel or a Python notebook and names dbt: in its key, in what it is given, or in the file itself;
- a Python notebook in a job that also runs dbt or reads its tables, whatever the notebook names;
- a saved query, dashboard or alert, a dbt Cloud job, and a loop (`for_each_task`);
- resources defined in Python (`databricks-bundles`);
- a pipeline's flows and change-data statements, and a table whose name is worked out when the pipeline runs;
- a selection that uses `state:` or `test_type:`.

**Python is not analysed, only searched for the word dbt.** Any other task that runs Python is counted, in the review and in the tooltip on **Databricks** in the Pipelines view. It may still read or write a table of your dbt project. To link such a task, or one that runs dbt from Python, declare it in the [annotation file](#the-annotation-file), with `tool: databricks`.

**One gap is known.** A pipeline whose only link to dbt is in a part that could not be read is left out, and nothing says so. Declare it too.

[corpus/databricks/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/databricks/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. The sample is small: 76 links in 12 repositories. 42 were right, and none was a link where there was none. Of the 41 that should lead to dbt, it found 14. One repository holds 39 of the links; without it, 7 of 37 were right. **Expect it to do well on `dbt_task`s whose project is in the repository and on SQL pipelines, and to miss jobs that run dbt from Python or take their code from Git.**

`lineagePilot.databricks.paths` sets the folders to look in: by default the whole workspace. `lineagepilot review` and `lineagepilot impact` read bundles too: `--databricks-path` sets the folders, and `--no-databricks` leaves Databricks out.

## GitHub Actions

LineagePilot reads your GitHub Actions workflows as text, to work out which dbt models each job runs. Nothing in them is run, and LineagePilot never connects to GitHub. It reads `.github/workflows/*.yml` and `*.yaml`, and understands:

- **Steps** whose `run:` runs dbt, with `working-directory` and `defaults.run`: several commands in one step, `cd x && dbt build`, `if` blocks, and wrappers such as `uv run` and `poetry run`.
- **`env:`** values set in the same file, as `$NAME` or `${{ env.NAME }}`. Such a link is `heuristic`, as an earlier step can set another value.
- **Local composite actions** and **reusable workflows** in the repository, followed one level.
- **The order** of the jobs, from `needs`, and the workflow's schedule, from `on.schedule`.

A workflow that runs on pull requests only checks a change, and breaks nothing in production. The Pipelines view lists it and says so. **Review Changes** counts it, without rows.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a `${{ … }}` expression in what dbt selects, such as an input or a secret, and a `matrix`;
- a script, a Python file or a task runner that a step names with dbt;
- an action or a workflow from another repository that runs dbt;
- a selection that uses `state:` or `test_type:`.

A job that runs a script or a container and says nothing of dbt is counted, in the review and in the tooltip on **GitHub Actions** in the Pipelines view. A job that only starts a task runner, such as `make` or `npm run`, without naming dbt is not counted. Answer unknowns, or declare such a job, in the [annotation file](#the-annotation-file), with `tool: github_actions`.

[corpus/github_actions/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/github_actions/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. The sample is small: 85 links in 10 repositories. 47 were right, and none was a link where there was none. Of the 38 that should lead to dbt, it found 14. **Expect it to do well on steps that run `dbt` themselves.** Most misses were one selector, `test_type:`, and one third-party action.

`lineagePilot.githubActions.paths` sets the folders that hold a `.github/workflows`: by default the workspace folder itself, not the folders inside it, since GitHub runs only the workflows at a repository's root. `lineagepilot review` and `lineagepilot impact` read workflows too: `--github-actions-path` sets the folders, and `--no-github-actions` leaves GitHub Actions out.

## Looker

LineagePilot reads your LookML as text, to work out which views, explores and LookML dashboards read which dbt models and columns. Nothing in it is run, and LineagePilot never connects to Looker. It reads:

- `.lkml` files: views, models, explores and refinements. It also reads LookML dashboards (`.dashboard.lookml`), and `manifest.lkml` for a project's constants and the local projects it imports.
- `include:`, `extends:`, refinements (`view: +orders`) and `@{constants}` with literal values, as Looker applies them. An include from a project imported with `local_dependency` is followed when that project is in the workspace.
- A view's table, from the first of these it has:
  - its `sql_table_name`;
  - its `derived_table: sql:`;
  - for a native derived table, the views of its explore;
  - else the table named like the view, as Looker does.

  `${other_view.SQL_TABLE_NAME}` reads that view's table.
- A view's fields: dimensions, dimension groups, measures, filters and parameters. They read through `${TABLE}.column`, bare columns, `${field}`, `${view.field}` and a measure's `filters`. A field with no SQL reads the column named like it. A derived table's columns are traced through its SQL, CTEs and subqueries included.
- Explores, with the views they join, and LookML dashboards, with the fields their elements and filters use.

A table's name is matched to the relations in your dbt manifest. A full name links as `inferred`. A partial name, such as `analytics.orders`, links as `heuristic`, and only when exactly one relation ends with it. A name that matches no relation reads nothing from dbt, and its view is not listed. A field reads a dbt column only if the manifest's docs or the catalog have it: run `dbt docs generate` for column-level links.

SQL is parsed in the dbt project's dialect, from the adapter in its `manifest.json`, because the dialect of Looker's connection is not in the files. Set `lineagePilot.looker.sqlDialect` when Looker reads another database than dbt builds, or when the adapter's dialect reads your SQL wrongly.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- Liquid, which Looker fills in when it runs a query. When Liquid stands only for the leading parts of a `sql_table_name`, such as `{{ _user_attributes['schema'] }}.orders`, the rest of the name is still matched as a partial name;
- a constant that is not literal;
- an include from a `remote_dependency`;
- a partial table name that several relations end with;
- SQL that cannot be parsed. A field whose SQL cannot be read is said to read its view's tables whole;
- a name the reader cannot find, such as a view, a field or an explore;
- a file that cannot be parsed, or one over a cap: 2 MB a file, 64 MB of LookML in all, 5,000 files.

Answer them in the [annotation file](#the-annotation-file). **Looks and dashboards saved in the Looker instance are not in the files**, so they are not listed; the review says so whenever it lists Looker.

[corpus/looker/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/looker/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. On 493 links in 10 repositories, 452 were right, and 2 were links where there was none. **Your manifest has one target.** LookML that reads the same models in other databases, such as production while your manifest is built for development, does not match them.

`lineagePilot.looker.paths` sets the folders to look in: by default the whole workspace. Includes are followed only to LookML files found in those folders. `lineagepilot review` and `lineagepilot impact` read LookML too: `--looker-path` sets the folders, `--looker-sql-dialect` the dialect, and `--no-looker` leaves Looker out.

## Lightdash

LineagePilot reads Lightdash from two places, and never connects to it. It reads tables, dimensions, metrics and joins from your dbt manifest's `meta`, as Lightdash builds them. It reads charts and dashboards from the YAML that `lightdash download` writes. It follows **Lightdash 3.240.3**, and reads:

- **Tables.** A dbt model is a Lightdash table when its `meta` or `config.meta`, on the model or a column, sets a Lightdash key (`metrics`, `dimension`, `additional_dimensions` or `joins`), or when a downloaded chart is on it. Lightdash makes every model a table unless your project's settings in Lightdash say otherwise, and those settings are not in the files.
- **Dimensions and metrics.** A plain dimension is the model's own column. A metric, an additional dimension, or a dimension with SQL of its own reads the columns its SQL names: `${TABLE}.column`, a bare column, `${dimension}`, and `${table.field}` of a joined table. Date and timestamp columns have interval dimensions, such as `order_date_month`, by `meta.dimension.type` or the catalog's type, and `time_intervals`.
- **Joins** read the models they join, and the columns of their `sql_on`. `meta.explores` adds explores with joins of their own.
- **Charts** read their dimensions, metrics, filters and sorts, their custom metrics and dimensions, the fields their table calculations name, and their merged queries. **Dashboards** read their chart tiles, the charts that name them, and their filters.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a SQL chart, or a chart on a virtual view;
- SQL that cannot be read, such as a subquery. The field is said to read its explore's models whole;
- a field the explore does not have, or a joined model the project does not have;
- a file whose `version` is not 1, a file that cannot be parsed, or one over a cap: 2 MB a file, 64 MB in all, 10,000 files.

Answer them in the [annotation file](#the-annotation-file). **Charts and dashboards that were not downloaded with `lightdash download` are not in the files**, so they are not listed; the review says so whenever it lists Lightdash. Not read: Lightdash's own YAML models (`type: model`), and the MetricFlow metrics Lightdash turns into its own.

[corpus/lightdash/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/lightdash/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. On 1,722 links in 11 repositories, 1,565 were right, and none was a link where there was none. Metrics and joins were nearly all right. Most misses were models with no Lightdash `meta`, which are not tables here, as above.

`lineagePilot.lightdash.paths` sets the folders to look in: by default the whole workspace, where LineagePilot reads the `.yml` files directly in a folder named `charts` or `dashboards`, but not `*.space.yml` or `*.language.map.yml`. A chart in a subfolder of `charts`, which `lightdash download` can write by space, is not read yet. `lineagepilot review` and `lineagepilot impact` read Lightdash too: `--lightdash-path` sets the folders, and `--no-lightdash` leaves Lightdash out.

## Power BI

LineagePilot reads Power BI Projects (`.pbip`), the folders Power BI Desktop saves a report and its semantic model in. Power Query M is followed step by step and never run. DAX is read only for the names it gives. LineagePilot never connects to the Power BI service. It reads:

- **The semantic model:** each `*.SemanticModel` folder (or `*.Dataset`), as TMDL in `definition/`, or as `model.bim`. That is its tables, columns, measures and partitions.
- **Where a table's data comes from,** through the navigation of four connectors: `Snowflake.Databases`, `Databricks.Catalogs`, `GoogleBigQuery.Database` and `Sql.Database`. Native SQL in `Value.NativeQuery`, or in `Sql.Database`'s `Query` option, is parsed in the connector's dialect.
- **The steps after the navigation:** steps that select, remove, rename or retype columns with literal lists; steps that change only rows or values; `Table.Group`'s keys; and a `Table.NestedJoin` that is expanded. Shared queries and other tables' queries are followed too. A Power Query parameter with a literal value is filled in, as `heuristic`, since a deployment can set another value.
- **Columns and measures:** a data column reads the dbt column its `sourceColumn` names, through those steps. A calculated column, a measure or a calculated table reads what its DAX names: `'Table'[Column]`, `Table[Column]` and `[Measure]`. A table named alone, as in `COUNTROWS(Orders)`, reads its rows, not its columns.
- **The report:** each `*.Report` folder, as PBIR in `definition/` or the older `report.json`, with the model its `definition.pbir` names by path. Each page reads the fields its visuals and filters use. PBIR is read up to the versions LineagePilot knows, and a newer minor version too.

Tables are matched to your dbt relations as LookML's are: a full name is `inferred`, a partial name that exactly one relation ends with is `heuristic`. A column reads a dbt column only if the manifest's docs or the catalog have it.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a connector other than the four, such as `PostgreSQL.Database`, `AmazonAthena.Databases` or `Trino.Contents`. The unknown names it;
- M built from a function, or from text joined when it runs, and a parameter with no literal value;
- a step the reader does not follow, such as one that adds a column. The columns it may change are unknown, and read their table whole;
- a dataflow, a model built on another model in the service, and a report bound to a model in the service;
- native SQL that cannot be parsed, a file that cannot be parsed, a PBIR file of a newer major version, and a file over a cap (4 MB for a TMDL or PBIR file, 32 MB for `model.bim` or `report.json`, 64 MB and 20,000 files in all);
- a `.pbix` file, which is binary: **save it as a Power BI Project (`.pbip`)** to include it.

Answer them in the [annotation file](#the-annotation-file). **Reports in the Power BI service, and models published from `.pbix` files, are not in the files**, so they are not listed; the review says so whenever it lists Power BI. Not read: relationships, roles, perspectives, bookmarks, and the DAX of measures defined in a report.

[corpus/powerbi/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/powerbi/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. The sample is small: 646 links in 11 repositories. 437 were right, and 4 were links where there was none. Most misses were in the three repositories on PostgreSQL, Athena and Trino; without them, 425 of 495 were right.

`lineagePilot.powerbi.paths` sets the folders to look in: by default the whole workspace. Keep a report's folder and its model's folder both in it. `lineagepilot review` and `lineagepilot impact` read Power BI Projects too: `--powerbi-path` sets the folders, and `--no-powerbi` leaves Power BI out.

## The annotation file

What LineagePilot cannot read, you can declare in `.lineagepilot/lineage.yml` at the root of the dbt project: a path inside a container, what a task does, an unknown you have answered, and what reads your models from outside dbt.

```yaml
path_map:
  /usr/local/airflow/dbt: .       # a path in a DAG file, and where that is, relative to the project
pipelines:
  - pipeline_id: finance_gl       # a DAG
    tool: airflow                 # the default
    owner: finance-eng
    tasks:
      - task_id: load_gl
        consumes: [model.finance.stg_accounts, analytics.staging.raw_transactions]
        produces: [analytics.facts.gl]
consumers:                        # what reads your models, when no file in the repository says so
  - id: tableau:finance/gl_overview
    owner: finance-analytics
    consumes:
      - model.finance.fct_gl            # the whole model
      - model.finance.fct_gl#amount     # one column of it
acknowledged:                     # unknowns you have answered
  - file: dags/factory.py
```

- **References** are a dbt node's ID, a table's name (`analytics.facts.gl`), or a model's name when only one model has it. A table found by part of its name is shown as `heuristic`.
- **What a task `produces:`** into a dbt source, or into a table a source reads, it loads: the task is above the source, and **Review Changes** lists it under **Upstream** when the source changes. A `produces:` of a model means the task runs it. An Airflow SQL task's write is read the same way.
- **A consumer** is shown in the **Consumers** view, the lineage graph, CodeLens and **Review Changes**, under its tool. Start its `id` with the tool (`tableau:`), or give it a `tool:`. A consumer that names only columns is listed only when one of those columns changes; one that names a model is listed whenever the model changes.
- **What cannot be used**, such as a name that matches no node or a column the model does not list, is shown as an unknown. Problems with the file itself, such as an entry with no `id`, are in the tooltip on **Airflow** in the **Pipelines** view.
- **A Looker, Lightdash or Power BI consumer** is declared with the ID LineagePilot gives it, such as `looker:dashboard.revenue`, `lightdash:chart.weekly-sales` or `powerbi:table.Sales/Orders`. It takes the place of what the reader found for that ID, or is added if the reader found nothing: what it names is what it reads, and the reader's unknowns about it are answered. The IDs are in the Consumers view's tooltips. `acknowledged` answers any of these readers' unknowns by `file`, or `file` and `line`.
- **A Dagster task** is declared with `tool: dagster`: its `pipeline_id` is the code location, and its `task_id` the asset or definition. `acknowledged` answers a Dagster unknown by `file` and `line`, by code location (`dag_id`) or by task (`task_id`).
- **A Databricks task** is declared with `tool: databricks`: its `pipeline_id` is `<bundle>/job/<job>` or `<bundle>/pipeline/<pipeline>`, by their keys in the bundle, and its `task_id` the task's `task_key` or the dataset. **A GitHub Actions job** is declared with `tool: github_actions`: its `pipeline_id` is the workflow's file name, such as `dbt.yml`, and its `task_id` the job's ID. For both, `transforms:` names the models the task runs.
- **`.lineagepilot/airflow.yml`**, the file's name before 0.3.0, is still read. When both files exist, `lineage.yml` is read, and the status says the other was ignored.

The file is read with every tool's files, and read again whenever it changes.

## Custom rules

Put a rule pack in `.lineagepilot/rules.yml` at the root of the dbt project to add rules, turn built-in ones off or change their severity. Problems in the pack show in the Problems panel on the pack file. The built-in rules are listed in [rules.md](https://github.com/arrufus/lineagepilot/blob/main/docs/rules.md).

## Troubleshooting

**LineagePilot: Show Output** has the details behind every problem below. **LineagePilot: Show Status** lists each dbt project with its state, node count and Python.

The status bar:

- **Lineage: no Python**: install Python 3.10 or later, or set `lineagePilot.python.interpreterPath`. The output lists every interpreter LineagePilot tried and why each was passed over. In Restricted Mode, an interpreter inside the workspace (a committed `.venv`) is never used.
- **Lineage: no dbt project**: no `dbt_project.yml` in the open folders. A project in a subfolder is found too, but not under `node_modules`, `target`, `dbt_packages` or a virtual environment.
- **Lineage: lineage unknown: …**: there is no `target/manifest.json`, it is not a dbt manifest, or it is larger than `lineagePilot.index.maxArtifactMB` (512 MB). Run `dbt parse`, or raise the limit in your user settings.
- **Lineage: … files newer than the manifest**: run **Refresh dbt Artifacts** (or `dbt parse`) so the lineage matches your edits.
- **Lineage: index failed: …**: the output has the error. **LineagePilot: Restart Language Server** tries again.
- **The language server keeps stopping**: once it has stopped more than 5 times in 3 minutes, it is not restarted automatically. Use **Restart Language Server**, and if it stops again, report it with the output (below).
- **The language server speaks lineage protocol …**: the extension and its server come from different builds. Reinstall LineagePilot.

In the editor:

- **No CodeLens**: check that `editor.codeLens` is on. A model the manifest does not know yet, such as a new file, has none until you run `dbt parse`.
- **Columns show as unknown**: column lineage needs compiled SQL (`dbt compile`) and `target/catalog.json` (`dbt docs generate`). A model whose SQL cannot be parsed stays unknown, and the review lists it under Unknowns.
- **Refresh dbt Artifacts is unavailable**: the workspace is not trusted, and dbt never runs in Restricted Mode. Otherwise, when dbt is not on `PATH`, set `lineagePilot.dbt.executablePath` in your user settings. On Windows it must point at `dbt.exe`, not a batch file.
- **The Pipelines view shows nothing under Airflow**: LineagePilot looks in folders called `dags`. Set `lineagePilot.airflow.dagFolders` if yours are elsewhere. DAG files over 2 MB are not read, nor more than 5,000 files. **No task in the DAG files read runs dbt** means it read them and found nothing that runs dbt: see [Airflow](#airflow) for what it understands, and use the [annotation file](#the-annotation-file) for the rest.
- **The Pipelines view shows nothing under Dagster**: LineagePilot looks in the whole workspace, unless `lineagePilot.dagster.paths` says otherwise, for `defs.yaml` files, `pyproject.toml` files with `[tool.dg]` or `[tool.dagster]`, and Python files that import Dagster. A Dagster definition that no `Definitions` call or defs folder is found to load is shown in a code location named after its file, and the tooltip on **Dagster** says how many are.
- **The Pipelines view shows nothing under Databricks**: LineagePilot looks in the whole workspace, unless `lineagePilot.databricks.paths` says otherwise, for folders with a `databricks.yml`. A job or pipeline is listed only when something in it runs dbt, or reads or writes a table of your dbt project. So is one with a task that was not read and names dbt. Any other task that was not read is only counted: declare it in the [annotation file](#the-annotation-file). If a pipeline that feeds a source is missing, check that the `catalog` and `schema` of the target that was read are the source's.
- **The Pipelines view shows nothing under GitHub Actions**: LineagePilot reads the `.github/workflows` at the workspace's root. If you opened a folder above or below your repository's root, set `lineagePilot.githubActions.paths` to the folder that holds `.github`. A workflow is listed only when a step in it names dbt.
- **The Consumers view shows nothing under Looker, Lightdash or Power BI**: LineagePilot looks in the whole workspace, unless `lineagePilot.looker.paths`, `lineagePilot.lightdash.paths` or `lineagePilot.powerbi.paths` says otherwise. A view, chart or table whose tables are none of your dbt project's relations reads nothing from it and is not listed; the review counts them. Check that the database and schema your BI files name are the ones your manifest's target builds into: LookML that reads production does not match a manifest built for development. A Lightdash model is a table only when its `meta` sets a Lightdash key or a downloaded chart is on it. A Power BI table on a connector other than the four is an unknown, and a `.pbix` file is never read.

In the review:

- **It says it cannot tell what changed**: the workspace is in Restricted Mode, Git is turned off (`git.enabled`), or the project is not in a Git repository. Trust the workspace, turn Git on, or commit the project.
- **Columns unknown**: the review says why. Most often the model changed after the manifest was written (run `dbt compile`), or nothing can say what it selected before (set `lineagePilot.baseline.manifestPath`, or run `dbt docs generate`).
- **No default branch**: it tries `origin/HEAD`, `origin/main`, `origin/master`, `main` and `master`. Use **Change base** to pick another. A shallow clone needs fetching first.

## Reporting a problem

Open an issue at <https://github.com/arrufus/lineagepilot/issues>. Its forms ask for what helps:

- your LineagePilot, VS Code and Python versions, and your operating system;
- the output of **LineagePilot: Show Output**. For a problem with a request, set `lineagePilot.trace.server` to `messages` first, and reproduce it;
- the dbt version and manifest schema, from **Show Status**.

The output and the trace can contain model names, paths and SQL from your project. Read them, and remove anything you cannot share, before you paste them: issues are public.

**A review that changed a decision** has a form of its own: tell us when a row made you hold a merge, fix a dashboard first or ask an owner. LineagePilot counts nothing and sends nothing, so that form is how we learn which parts of the review matter.

**A security problem** does not go in an issue. Report it privately, as [SECURITY.md](https://github.com/arrufus/lineagepilot/blob/main/SECURITY.md) describes.

## Licence

MIT. LineagePilot includes code from other open source packages, under their own licences: see `THIRD_PARTY_NOTICES.md` in the extension's folder.
