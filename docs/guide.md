# LineagePilot

See what is upstream and downstream of the model you are editing, and what a change to it would reach, from the dbt artifacts already in your workspace. LineagePilot runs locally: no server, no account, no warehouse connection.

> **What to expect.** What LineagePilot shows is accurate as far as it goes, and it says where it could not tell: what it could not check is listed under **Unknowns**. A task whose code it does not read, and that does not mention dbt, is counted. The Airflow linkage is the part to judge carefully. On 35 task links in 12 repositories it had never seen, it linked 15 correctly and listed 19 of the other 20 as unknown. One was wrong, and it made no link where there was none. See [Airflow](#airflow). The Dagster linkage, new in 0.4.0, made no wrong link on 110 links in 12 repositories it had never seen, but linked only 16: it reads dagster-dbt's own APIs, and lists most of what projects build with their own helpers as unknown. See [Dagster](#dagster). The readers of Looker, Lightdash and Power BI are new in 0.5.0. On repositories they had never seen, Looker got 452 of 493 links right, Lightdash 1,565 of 1,722, and Power BI 437 of 646, most of whose misses are in projects on databases it does not read yet. Across the three, 6 links were made where there was none. See [Looker](#looker), [Lightdash](#lightdash) and [Power BI](#power-bi). The readers of Databricks and GitHub Actions are new in 0.6.0, and the samples are small. On repositories they had never seen they made no link where there was none, but found only 14 of the 41 Databricks links to dbt, and 14 of the 38 from GitHub workflows. See [Databricks](#databricks) and [GitHub Actions](#github-actions). The readers of Airflow 3 assets, dlt, Meltano and OpenLineage files are new in 0.7.0. On repositories they had never seen, they found 20 of 40 links to dbt from Airflow assets, 17 of 512 from dlt, 4 of 50 from Meltano and 3 of 40 from OpenLineage files. Only Meltano made links where there was none, 4, since fixed. See [Airflow](#airflow), [dlt](#dlt), [Meltano](#meltano) and [OpenLineage](#openlineage).

## What you get

- **CodeLens** on each model file and on each entry in a YAML properties file: everything downstream, for example `↓ 14 models · 1 exposure · 2 metrics · 3 Airflow tasks · PII`. Click it to see the downstream in the Lineage view.
- **Hovers** on `ref()` and `source()` calls, and on the columns of the model you are editing: the direct upstream and downstream, with how each link is known (declared in the manifest, inferred from compiled SQL) and the column-lineage state.
- **Problems**: conformance and PII rules, each linked to its documentation. Results LineagePilot could not check are shown as "Not checked", never as passes. PII findings are *indicators*, from tags, names and lineage, not verified exposure.
- **Lineage view** in the activity bar: the upstream and downstream of the open file, one level at a time. Click a node to open it. A DAG file, Databricks bundle, GitHub workflow, LookML view or Power BI table shows what was read in it, also when it is beside the dbt project, such as at the root of the repository.
- **Pipelines view** in the activity bar, grouped by tool: for Airflow, the DAGs and tasks that run or read the open model, those of the open DAG file, or all of them; for Dagster, the code locations, with their dbt asset definitions, jobs, schedules and the assets that read dbt; for Databricks, the bundles' jobs and declarative pipelines, with their tasks and datasets; for GitHub Actions, the workflows and their jobs; for dlt, the pipelines and the resources that load your sources; for Meltano, the jobs and schedules and their blocks; for OpenLineage, the jobs your event files show, with what they read and write. Each comes with how sure the link is and why, then what could not be read. Click one to open its file at the line. All these files are only ever parsed, never imported or run. See [Airflow](#airflow), [Dagster](#dagster), [Databricks](#databricks), [GitHub Actions](#github-actions), [dlt](#dlt), [Meltano](#meltano) and [OpenLineage](#openlineage).
- **Consumers view** in the activity bar, grouped by tool: what reads the open model from outside dbt, such as a metric, a Looker view, a Lightdash chart or a Power BI report page, and which of its columns. With a LookML view or a Power BI table open, what reads that. LookML, Lightdash charts and Power BI Projects are only ever parsed. See [Looker](#looker), [Lightdash](#lightdash) and [Power BI](#power-bi).
- **Lineage graph** (**Show Lineage Graph**, or the graph icon on a node in the Lineage view): the model, or one of its columns, with everything around it to the depth you choose. Filter by kind and tool, highlight by name, and press **+** on a node at the edge to see further. Click a node for its details, its columns and its links, with a preview of its file beside the graph; double-click to open it, or **Impact** to see everything a change could reach. Solid edges are declared, dash-dot ones observed in a run, dashed ones inferred and dotted ones a pattern's guess. The graph follows your theme and works from the keyboard: Tab to a node, the arrow keys to follow its edges (the view moves along with them), Enter for details, O to open.
- **Change Impact Review** (**Review Changes**, or the compare icon on the Lineage view): what your branch and working tree change, against the merge-base with the default branch or a base you choose. It shows each changed model and its columns as a diff, then what that reaches, grouped by models, exposures and the dbt semantic layer (down to the metrics whose measures read a changed column), then the pipelines that run them and the consumers that read them, each by tool, then, when a source or a file that loads one changed, what loads it, then owners, each with how sure it is and what says so, then an **Unknowns** section for everything that could not be checked. **Copy as Markdown** puts it on the clipboard for your pull request; `lineagepilot review` prints the same text for the same inputs. See [Reviewing a change](#reviewing-a-change).
- **Status bar**: node count and manifest age, or a warning when model files are newer than the manifest.
- **Commands** (LineagePilot: …): Show Lineage Graph, Analyze Impact of Current Model, Review Changes, Refresh dbt Artifacts, Re-index Lineage, Export Lineage Graph (JSON, Mermaid, DOT, GraphML, Cypher), Export PII Inventory (Markdown, CSV), Show Status, Restart Language Server, Show Output, Open Sample Project, Apply the Sample Change.

## Requirements

- A dbt project with `target/manifest.json`, from `dbt parse`, `dbt compile` or `dbt docs generate`. Manifest schema v12 (dbt 1.8 to 1.12, and Fusion) is supported.
- For column lineage: compiled SQL (`dbt compile`) and `target/catalog.json` (`dbt docs generate`). Without them, column lineage shows as *unknown* and impact falls back to whole models.
- The dbt semantic layer is read from the manifest, written either way, with measures or in dbt 1.12's newer form. dbt Fusion leaves it out of the manifest (as of Fusion 2.0.9), so with Fusion no metrics are shown, and **Review Changes** says so in its notes. What the semantic layer cannot read is an unknown at the line of its properties file that names the semantic model, field, metric or saved query.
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

**No dbt project to hand?** **LineagePilot: Open Sample Project** copies a small project written for LineagePilot to a folder you choose and opens it. It has real dbt 1.12 artifacts, four Airflow DAG files, two Dagster code locations, a Databricks bundle, GitHub Actions workflows, a dlt pipeline, a Meltano project, OpenLineage event files, LookML, a Lightdash chart, a Power BI Project and a prepared change, and needs neither dbt, Airflow, Dagster, the Databricks CLI, dlt, Meltano nor any BI tool:

1. Trust the folder when VS Code asks. The review needs Git, which Restricted Mode turns off.
2. Open `models/marts/orders.sql` for the CodeLens, hovers, the Lineage, Pipelines and Consumers views and the graph.
3. In **Source Control**, initialize a repository and commit everything.
4. **LineagePilot: Apply the Sample Change** renames a column of the mart, and puts the manifest `dbt compile` would write in `target/`.
5. **LineagePilot: Review Changes** shows what the rename reaches: four models, a dashboard, the metrics and the saved query of the dbt semantic layer, four Airflow tasks, the Dagster definitions, job and schedule that run the models, with the assets that read them, three tasks of a Databricks job and three datasets of a pipeline, three jobs of a GitHub workflow, the dbt that a dlt pipeline and a Meltano job run, a job whose OpenLineage events show it reading the mart, and the Looker view and explore, the Lightdash chart, and the Power BI table and report page that read the renamed column, all with their owners, and six unknowns.
6. Add a comment to `load/shop.py`, the dlt pipeline, and review again. The change is followed through the sources it loads to the models below them, and the pipeline's resources are listed under **Upstream**, with what each loads.

The sample's own `README.md` says what each file is for.

## Reviewing a change

A review compares what a changed model's compiled SQL selects with a baseline, so **run `dbt compile` after your edit**. Until you do, the review says the file is newer than the manifest, marks its columns unknown and lists everything below it at model level. **Run dbt compile** on the review does it for you.

The baseline is, in order:

1. the manifest in `lineagePilot.baseline.manifestPath`, typically the production one you use for dbt's `--state`. This is the one to set if you can: it knows what is deployed, and works with no `catalog.json`.
2. `target/catalog.json`, which lists what the warehouse held when `dbt docs generate` last ran. If you built the changed model before that, a rename no longer shows as a change.
3. nothing: the model's columns are marked unknown.

What the rows mean:

- **Column** rows are traced from a changed column through compiled SQL.
- **Model level** rows depend on a changed model, but no changed column is traced to them. They are listed because comparing column names cannot rule out a change in how an unchanged column is computed. With a baseline manifest, the model's compiled SQL is compared with the baseline's. If the query is the same, nothing below it is listed for its SQL. If it computes only some columns differently, only what reads those is listed, at column level. A change that may choose other rows, such as a new filter or join, or a change to the model's settings, keeps the model-level rows, and the review says why.
- **Confidence** uses the graph's line styles: solid when an artifact declares the link, dash-dot when a record of a run shows it, dashed when parsing inferred it, dotted when a pattern suggested it.

A changed macro is followed to the models, seeds and snapshots that call it, as the manifest's `depends_on.macros` lists them, directly or through other macros, and to the models materialized with a materialization it defines. They are listed as changed, their columns not compared, and what is below them is listed at model level.

What goes under **Unknowns**, rather than being left out: a changed `dbt_project.yml` (which models it affects is not worked out), a macro dbt calls itself such as `generate_schema_name`, a macro no model calls, a new file the manifest has not seen, a downstream model whose SQL cannot be parsed, and a change to a properties file, which is listed but not followed downstream because it documents the data rather than changing it.

A changed file that a reader read, such as a DAG file, a LookML view or a Power BI table, lists what the reader found in it, and what is below that at model level: a DAG file its DAG and tasks, each with what it runs, the tasks it follows and what it loads. That works anywhere in the workspace, so DAG files at the root of the repository beside a dbt project in a folder are reviewed too, by their path from the project (`../dags/daily.py`). Files outside the workspace are only counted.

## In a terminal and in CI

The command line the extension bundles is also on PyPI, to review a branch in a terminal or in CI without the editor. It needs Python 3.10 or later:

```bash
pip install lineagepilot
lineagepilot review --base main
```

`lineagepilot review` prints the review as Markdown, the same text as **Copy as Markdown** gives for the same inputs. The other commands are `lineagepilot impact`, `lineagepilot index` and `lineagepilot airflow`. `--json` gives machine-readable output, and `--help` each command's options. Like the extension, it never runs dbt or the repository's code, and makes no network connection. [lineagepilot-core on PyPI](https://pypi.org/project/lineagepilot-core/) says more.

**On each pull request,** the [LineagePilot review action](https://github.com/arrufus/lineagepilot-action) runs the same review on the manifest your workflow builds. It leaves the review as one comment, which it edits on each later push, and writes it to the job summary:

```yaml
      - run: dbt deps && dbt compile
      - uses: arrufus/lineagepilot-action@v0
```

Its README gives the whole workflow, the permissions it needs, how to compare columns with main's manifest, and what it does on a pull request from a fork.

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
| `lineagePilot.airflow.dagFolders` | `["**/dags"]` | Folders in the workspace that hold Airflow DAG files. `**/dags` finds any folder called `dags`, up to six levels down. If none of them holds a DAG file, the default reads the whole workspace, and only the files that make a DAG. A folder that is a link out of the workspace is not read. |
| `lineagePilot.dagster.paths` | `["."]` | Folders in the workspace that hold Dagster definitions. `.` is the whole workspace. A folder that is a link out of the workspace is not read. See [Dagster](#dagster). |
| `lineagePilot.databricks.paths` | `["."]` | Folders in the workspace that hold Databricks Asset Bundles. `.` is the whole workspace. A folder that is a link out of the workspace is not read. See [Databricks](#databricks). |
| `lineagePilot.dlt.paths` | `["."]` | Folders in the workspace that hold dlt pipelines. `.` is the whole workspace. A folder that is a link out of the workspace is not read. See [dlt](#dlt). |
| `lineagePilot.githubActions.paths` | `["."]` | Folders in the workspace that hold a `.github/workflows` folder with GitHub Actions workflows. `.` is the workspace folder itself, not the folders inside it. See [GitHub Actions](#github-actions). |
| `lineagePilot.meltano.paths` | `["."]` | Folders in the workspace that hold Meltano projects. `.` is the whole workspace. A folder that is a link out of the workspace is not read. See [Meltano](#meltano). |
| `lineagePilot.openlineage.paths` | `["."]` | Folders in the workspace that hold OpenLineage event files. `.` is the whole workspace. A folder that is a link out of the workspace is not read. See [OpenLineage](#openlineage). |
| `lineagePilot.looker.paths` | `["."]` | Folders in the workspace that hold LookML. `.` is the whole workspace. Includes are followed only to LookML files found here. See [Looker](#looker). |
| `lineagePilot.looker.sqlDialect` | empty (the dbt adapter's) | The SQL dialect of the LookML's `sql_table_name` and derived tables. See [Looker](#looker). |
| `lineagePilot.lightdash.paths` | `["."]` | Folders in the workspace that hold the charts and dashboards `lightdash download` writes. `.` is the whole workspace. See [Lightdash](#lightdash). |
| `lineagePilot.powerbi.paths` | `["."]` | Folders in the workspace that hold Power BI Projects. `.` is the whole workspace. See [Power BI](#power-bi). |
| `lineagePilot.trace.server` | `off` | Log the messages to and from the language server. User settings only (in a remote window, the remote machine's). |

## Airflow

LineagePilot reads your DAG files as syntax, to work out which tasks run which models. It never imports or runs them, in any workspace, so airflow and cosmos need not be installed. It understands:

- Astronomer Cosmos `DbtDag` and `DbtTaskGroup`, and its single operators. A group is one link, with the task ids Cosmos should render for each model worked out from the manifest. This mapping is checked for Cosmos 1.11 and later.
- dbt commands in `BashOperator`, `KubernetesPodOperator`, `DockerOperator` and `SSHOperator`, including `cd x && dbt run`, several commands in one string, `docker exec`, and a shell's `-c` with its options, such as `bash -cx` or `bash -euo pipefail -c`.
- SQL operators: which dbt models' tables their SQL reads or writes.
- Assets, and Airflow 2's datasets: a task's `outlets` and `inlets`, `@asset` and `@asset.multi` functions, and DAGs scheduled on assets, with `&`, `|`, `AssetOrTimeSchedule` and `Asset.ref`. An asset whose URI names a dbt node's table, in the form Airflow's provider gives it, such as `postgres://host/db/schema/table` or `bigquery://project/dataset/table`, links its task: an outlet on a source's table loads the source, an outlet on a model's table runs it, and an inlet reads it. The host is not compared. A name such as `raw.orders`, or a URI not in its provider's form, is matched by the table's name, as `heuristic`. A file, a bucket or a single word names no table, and is only listed on its task. An alias is listed too, and is an unknown, as its assets are known only when it runs. A DAG scheduled on an asset runs after each task whose outlets hold it, and either DAG brings the other into the graph. [corpus/airflow/assets/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/airflow/assets/README.md) says how often it gets them right.
- Task order, from `>>`, `<<`, `set_upstream`, `set_downstream` and `chain()`. A task with no DAG is in the DAG of the task they join it to, as in Airflow.
- Values from constants in other workspace files, `Path(__file__)`, environment variable defaults, local helper functions, and helper functions imported from other workspace files, one level deep. A change to a workspace module that a DAG file imports or reads in is a change to that file's DAGs and tasks.
- A path built on an environment variable with no default, such as `$AIRFLOW_HOME/dbt`, matched by the path after the variable.
- dbt run in a container: a path that matches no project is mapped through the task's bind mounts, or else to the workspace's only dbt project. A path such as `/usr/local/airflow/dbt/shop` also matches the project whose path here ends with its last folders; a project at the workspace's root has the workspace folder's name.
- A DockerOperator or pod for an image whose entrypoint is dbt, given only `run --target dev` or the like: read as dbt's, as `heuristic`.

Links are labelled by how sure they are. **Most are `heuristic`**, because a path in a DAG file is usually a path inside a container, or depends on an environment variable's default. They are shown anyway, with the reason, because hiding them would hide most of the real ones.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed: tasks built in a loop or a comprehension over anything but a literal list of up to 100 items (over a literal list, it is run once for each item, as Python runs it), or by a factory, from a `manifest.json` read when Airflow parses the file, by a wrapper class or a helper two levels deep; selectors that need dbt's state; a default selector that your manifest does not settle; Jinja or shell variables; a remote manifest; a generated project; a DAG file that cannot load. [corpus/airflow/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/airflow/README.md) says how often the scanner gets it right on repositories it had never seen, and why it misses.

`lineagepilot airflow` prints the same scan on the command line.

## Dagster

LineagePilot reads your Dagster definitions as syntax, to work out which dbt models each asset definition, job and schedule runs, and which of your other assets read them. It never imports or runs them, in any workspace, so dagster and dagster-dbt need not be installed. It follows **dagster 1.13.29 and dagster-dbt 0.29.29**, and understands:

- dbt components: `DbtProjectComponent` in a `defs.yaml`, with its `project` (`{{ project_root }}` included), `select`, `exclude`, `selector` and `translation`.
- `@dbt_assets`, with `DbtProject(project_dir=…)` or a manifest path, and the older `load_assets_from_dbt_project` and `load_assets_from_dbt_manifest`, also inside a `@repository` function or wrapped in `with_resources`.
- A decorator of your own whose call returns `multi_asset(specs=…)` of `build_dbt_specs(…)`, read with the selection it gives `build_dbt_specs`.
- Asset jobs, `define_asset_job`, whose selection is `AssetSelection` (`.all`, `.keys`, `.assets`, `.groups`, `.upstream`, `.downstream`, `|`, `&` and `-`), `build_dbt_asset_selection`, or a selection string such as `key:orders+` or `group:marts`.
- Schedules: `ScheduleDefinition`, `@schedule` and `build_schedule_from_dbt_selection`.
- Assets that read a dbt asset: `@asset(deps=…)`, `AssetIn`, the function's own parameters, `@multi_asset(specs=…)` and `AssetSpec(deps=…)`, by key or through `get_asset_key_for_model`.
- The code location each is in: a `dg` project's name, a `workspace.yaml` or `dagster_cloud.yaml` entry, `[tool.dagster]` in `pyproject.toml`, or else the module whose `Definitions(…)` call loads it.
- Values from constants and helpers in other workspace files, and environment variables read with a default. A change to a workspace module that a definitions file imports or reads in, such as the one with its `DbtProject`, is a change to what that file defines.

Asset keys and groups follow dagster-dbt's defaults: `meta.dagster.asset_key`, `[schema, name]` or `[name]`, and `meta.dagster.group` or the dbt group. A component's `translation` is read when it is literal text and `{{ node.<field> }}` placeholders. It may also choose its text with `{% if %}`, `{% elif %}` and `{% else %}`, when each tests one field of the node against a string, such as `node.get('resource_type') == 'snapshot'`. These rules were checked against dagster-dbt itself.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a custom `DagsterDbtTranslator`;
- keys or selections worked out when Dagster loads;
- definitions made in a loop or a comprehension over anything but a literal list of up to 100 items, or by a factory. Over a literal list, it is run once for each item, as Python runs it;
- any other decorator of the workspace's own that makes dbt assets;
- assets loaded from a package outside the workspace;
- a YAML selector that names another, if your manifest is from dbt 1.12 or later: dagster-dbt cannot load one;
- Python that runs dbt itself (`subprocess`, dbt's Python API, `DbtCliResource.cli` outside `@dbt_assets`, or Dagster Pipes), and a job or schedule over such an asset;
- a component whose `type` is a class of your workspace's own, when the project has dbt assets: its assets may depend on them, or, if it subclasses `DbtProjectComponent`, be them;
- a legacy loader's groups, which changed between dagster-dbt versions;
- a file that cannot be read: Python with a syntax error, a `defs.yaml` or `workspace.yaml` that is not YAML, a file over 2 MB or past what the scan reads, or one past the reader's limits. Each is an unknown about the whole file, in every review, as Airflow's are.

A job or asset built on something that cannot be read is an unknown too, not left out. Answer them in the [annotation file](#the-annotation-file), with `tool: dagster`. Acknowledge an unreadable file by its `file:`.

[corpus/dagster/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/dagster/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. **Expect it to do well on projects that use dagster-dbt's own APIs, and to list as unknowns definitions that a project builds with its own helpers.**

`lineagePilot.dagster.paths` sets the folders to look in. By default LineagePilot looks in the whole workspace, for `defs.yaml` files, `pyproject.toml` files with `[tool.dg]` or `[tool.dagster]`, and Python files that import Dagster. If you narrow it, to a package folder such as `src/shop`, the `pyproject.toml`, `workspace.yaml` and `dagster_cloud.yaml` files in the folders above it, up to the workspace's own, are read too, and watched. They name your code locations and fill a component's `{{ project_root }}`.

`lineagepilot review` and `lineagepilot impact` read Dagster too: `--dagster-path` sets the folders, and `--no-dagster` leaves Dagster out.

## Databricks

LineagePilot reads your Databricks Asset Bundles as text, to work out which dbt models each job and pipeline runs, reads or feeds. It never runs the Databricks CLI or any code in a bundle, and never connects to Databricks. It follows the **Databricks CLI 1.28.0**, and reads:

- **The bundle:** `databricks.yml` and the files its `include:` names, with variables, `${bundle.…}` and `${resources.…}` filled in where their values are literal.
- **One target,** the one the CLI picks when none is named: the bundle's only target, or the one marked `default: true`. That is usually your development target, as your dbt manifest usually is, so their table names line up. Where the CLI would refuse to choose, only the values outside the targets are read. **Review Changes** says which target was read.
- **Jobs** and the order of their tasks, with the job's schedule:
  - a `dbt_task`: the models each of its `commands` runs, in its `project_directory` or its `--project-dir`, also when that is written as where the bundle is deployed, such as `${workspace.file_path}/dbt`;
  - a `sql_task` with a file, or a `notebook_task` with a SQL notebook: the dbt tables its SQL reads and writes, and those an `EXECUTE IMMEDIATE` may run, from session variables set from literals and `CASE`. A table that only some of the texts it may run name is `heuristic`. A notebook may be in Databricks' source format or a Jupyter notebook (`.ipynb`), read as its language says;
  - a `spark_python_task`, or a `notebook_task` with a Python notebook: the dbt tables its Python reads and writes, through `spark.table`, `spark.read.table`, `spark.sql`, `saveAsTable`, `insertInto`, `DeltaTable.forName` and the like. The code is parsed, never run. A widget has the value the job's `parameters` or the task's `base_parameters` give it, or else its default, as `heuristic`. A notebook's `%sql` cells are read as a SQL notebook's, at their lines, with `${name}` filled in from the widgets. A `%run` of another notebook of the bundle is read in its place, as Databricks runs it in the notebook's own context: the notebook uses what it defines, with the widgets the `%run` gives as `$name=value`. Each table is at its line in its own file, and a change to a module the code imports, or to a notebook it `%run`s, is a change to the task;
  - a `pipeline_task` or `run_job_task`: the bundle's pipeline or job that it runs. The datasets of that pipeline are part of a `pipeline_task`, so a change to a model they read reaches it and what runs after it. The tasks of that job are part of a `run_job_task`, so a change to a model they run, read or write reaches it and what runs after it, and so does a change to the job's file. When it gives the job parameters of its own, they are not read: what the job does is read with the job's own, `inferred`, and a note says so;
  - a task whose code the job takes from Git when it runs (`source: GIT`, or a `git_source`), when that repository is the one your workspace is a checkout of: its paths are read from the repository's root, as `inferred`, with a note that names the branch the job checks out, which may not be the commit you have.
- **Spark Declarative Pipelines,** from the files, notebooks and folders in `libraries`:
  - in SQL: materialized views, streaming tables and views, also in the older `LIVE` syntax, and the flows that fill a streaming table: `CREATE FLOW`, `AUTO CDC`, `APPLY CHANGES` and a table's own `FLOW`. A change to a file of flows is a change to each dataset they fill;
  - in Python: `pyspark.pipelines` and the older `dlt` module, with `spark.read.table`, `dlt.read`, `spark.sql` and the helpers a dataset's function calls. A change to a workspace module that a source file imports or reads in is a change to each dataset that file defines or fills;
  - in a notebook, in SQL or Python: in Databricks' source format, or a Jupyter notebook (`.ipynb`), at the line in that file.
  - a managed ingestion pipeline's `ingestion_definition`: each table it copies, in its destination catalog and schema.

A dataset that is a dbt source's table loads that source, so a change to the pipeline's code is reviewed through the source to the models below it. Tables are matched to your dbt relations by name: a full name is `inferred`, a partial name that exactly one relation ends with is `heuristic`.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a task whose code the job takes from Git when it runs (`source: GIT`, or a `git_source`), from a repository other than the one your workspace is a checkout of;
- a path in the Databricks workspace, other than where the bundle's own files are deployed;
- a task that runs a Python file, a wheel or a Python notebook and names dbt: in its key, in what it is given, or in the file itself. How Python runs dbt is not read;
- in a task's Python, a table whose name is known only when the job runs, such as one from a `{{job.…}}` parameter, and a notebook's cells in another language, such as `%sh` or `%scala`. A `%run` that cannot be followed is one too: a notebook in the Databricks workspace or not in the bundle, a Scala or R notebook, one more than 4 notebooks deep, or one that runs a notebook that ran it;
- a notebook in Scala or R, Jupyter's included;
- a saved query, dashboard or alert, a dbt Cloud job, and a loop (`for_each_task`) whose inputs the job gives when it runs. One whose inputs are a literal JSON list is read once for each input, with `{{input}}` filled in;
- resources defined in Python (`databricks-bundles`);
- in a pipeline's SQL, a `MERGE`, an `UPDATE` or an `INSERT` that is not a flow's, and a table whose name is worked out when the pipeline runs;
- a whole schema, or a report, that a managed ingestion pipeline copies: which tables, only its source knows;
- a selection that uses `state:`, that is left to a default selector your manifest does not settle, or that matches nothing in your manifest: a model may be renamed, or be disabled there;
- `dbt retry` in a task that runs no model before it.

**A wheel is not read, and nor is a Python file outside the bundle.** Such a task is counted, in the review and in the tooltip on **Databricks** in the Pipelines view, and so is Python in which no table is found. It may still read or write a table of your dbt project. To link such a task, or one that runs dbt from Python, declare it in the [annotation file](#the-annotation-file), with `tool: databricks`.

**One gap is known.** A pipeline whose only link to dbt is in a part that could not be read is left out, and nothing says so. Declare it too.

[corpus/databricks/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/databricks/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. The sample is small: 76 links in 12 repositories. 42 were right, and none was a link where there was none. Of the 41 that should lead to dbt, it found 14. One repository holds 39 of the links; without it, 7 of 37 were right. **Expect it to do well on `dbt_task`s whose project is in the repository and on SQL pipelines, and to miss jobs that run dbt from Python or take their code from Git.**

`lineagePilot.databricks.paths` sets the folders to look in: by default the whole workspace. `lineagepilot review` and `lineagepilot impact` read bundles too: `--databricks-path` sets the folders, and `--no-databricks` leaves Databricks out.

## GitHub Actions

LineagePilot reads your GitHub Actions workflows as text, to work out which dbt models each job runs. Nothing in them is run, and LineagePilot never connects to GitHub. It reads `.github/workflows/*.yml` and `*.yaml`, and understands:

- **Steps** whose `run:` runs dbt, with `working-directory` and `defaults.run`: several commands in one step, `cd x && dbt build`, `if` blocks, and wrappers such as `uv run` and `poetry run`.
- **`env:`** values set in the same file, as `$NAME`, `${NAME:-default}` or `${{ env.NAME }}`. Such a link is `heuristic`, as an earlier step can set another value.
- **Where the repository is checked out**: `${{ github.workspace }}`, a script's `$GITHUB_WORKSPACE`, and in a job with a `container:`, `/__w/<repository>/<repository>`, where the runner mounts the workspace, in `working-directory`, in `env:` values and in scripts.
- **Local composite actions** and **reusable workflows** in the repository, followed one level.
- **Shell scripts in the repository** that a step runs, as `./ci/build.sh`, `bash ci/build.sh` or `source ci/build.sh`, followed one level. The script's dbt commands are the step's. They run from the step's directory, with what `env:` sets and `$GITHUB_WORKSPACE`, and each link's notes name the script. A step that does not name dbt has its script read only when a dbt command is found in it. After a `cd`, `pushd` or `popd` in the step to a path it writes out, the script is read where that moves to, and its dbt commands run there. A script is not read after a move to a place known only when the step runs, such as `cd $DIR`, when it is outside the repository or named by a variable `env:` does not set, when its `#!` line names a program other than a POSIX shell, or when the step sources it and runs dbt itself as well. A script that the script runs in turn is not read either.
- **`mwhitaker/dbt-action`**, from its `dbt_command` and `dbt_project_folder`, as `inferred`: the action splits the command into words, with no shell, and runs it in that folder of the repository.
- **dbt-coves**, Datacoves's command line, as its version 1.12.5 runs dbt. `dbt-coves dbt -- run -s orders` runs `dbt run -s orders` in its project directory: its `--project-dir`, the `dbt.project_dir` of `.dbt_coves/config.yml`, `DBT_PROJECT_DIR` or `DATACOVES__DBT_HOME`. `dbt-coves blue-green` runs `dbt build --fail-fast` where the step runs, with the selection of its `--dbt-selector`, or else the config's `blue_green.dbt_selector`; with neither, it builds the whole project. The config is read from `DATACOVES__DBT_HOME`, or the step's directory, or `--config-path`.
- **The order** of the jobs, from `needs`, and the workflow's schedule, from `on.schedule`.

A workflow that runs on pull requests only checks a change, and breaks nothing in production. The Pipelines view lists it and says so. **Review Changes** counts it, without rows.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a `${{ … }}` expression in what dbt selects, such as an input or a secret, and a `matrix`;
- a script that cannot be read, a Python file or a task runner that a step names with dbt. A Python file in the workspace counts only if its code names dbt; a secret's name, or an Nx project's in `project:target`, does not count. In a script that is read, the same holds, and the unknown names the script;
- `docker compose up` of a service whose command or entrypoint names dbt, or whose environment sets a `DBT_` variable, in its compose file;
- an action or a workflow from another repository that runs dbt, other than `mwhitaker/dbt-action`;
- a selection that uses `state:`, that is left to a default selector your manifest does not settle, or that matches nothing in your manifest: a model may be renamed, or be disabled there. `dbt-coves blue-green` uses one when it defers: with `--defer`, the config's `defer`, or `MANIFEST_FOUND=true`;
- a program whose name starts `dbt-` that LineagePilot does not know, such as `dbt-osmosis`, and a `dbt-coves` command it cannot read.

A job that runs a script or a container and says nothing of dbt is counted, in the review and in the tooltip on **GitHub Actions** in the Pipelines view. A job that only starts a task runner, such as `make` or `npm run`, without naming dbt is not counted. Answer unknowns, or declare such a job, in the [annotation file](#the-annotation-file), with `tool: github_actions`.

[corpus/github_actions/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/github_actions/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. The sample is small: 85 links in 10 repositories. 47 were right, and none was a link where there was none. Of the 38 that should lead to dbt, it found 14. **Expect it to do well on steps that run `dbt` themselves.** Most misses were one selector, `test_type:`, and one third-party action, `mwhitaker/dbt-action`. Both are read now.

`lineagePilot.githubActions.paths` sets the folders that hold a `.github/workflows`: by default the workspace folder itself, not the folders inside it, since GitHub runs only the workflows at a repository's root. `lineagepilot review` and `lineagepilot impact` read workflows too: `--github-actions-path` sets the folders, and `--no-github-actions` leaves GitHub Actions out.

## dlt

LineagePilot reads your [dlt](https://dlthub.com/) pipelines' Python as text, to work out which dbt sources each one loads. Nothing in them is imported or run, LineagePilot never connects to a destination, and it never reads `.dlt/secrets.toml`, `.env` or environment variables. It follows **dlt 1.33.0**, and reads:

- **Which `dlt` a file imports.** `import dlt` is dlthub's library or Databricks' declarative pipelines. A file that a Databricks bundle's pipeline names as a source is Databricks' code (see [Databricks](#databricks)). Any other file is dlthub's when it uses dlthub's names on the module, such as `dlt.pipeline` or `@dlt.resource`, and none of Databricks', such as `@dlt.table`.
- **Pipelines:** `dlt.pipeline(...)`, with its `pipeline_name`, `destination` and `dataset_name`, through variables, functions, loops over literal lists and the workspace modules a file imports. Two calls with one name are one pipeline. With no name, it is named as dlt names it: `dlt_` and the script's name.
- **What each run loads:** the resources of `pipeline.run(...)`, from `@dlt.resource`, `@dlt.transformer`, `@dlt.source` and `with_resources`, and from `rest_api_source`, `rest_api`, `sql_database` and `sql_table` where their configuration is literal. A decorator may also be one that a function of the file returns, such as `@_resource_for(table_name)` where `_resource_for` returns `dlt.resource(name=table_name)`. A resource whose `name=` cannot be worked out is an unknown.
- **Each resource's table:** its `table_name`, or a later `apply_hints(table_name=…)`, or else `table_name` on `run`, or else its name. **Its dataset:** `dataset_name` on `run` or on `dlt.pipeline`, or else `.dlt/config.toml`, or else dlt's default, the pipeline's name and `_dataset`, with `dataset_name_layout` applied. Both are named as dlt's naming convention names them, long names shortened as the destination needs: snake case, unless the configuration or the destination names `direct`, `duck_case`, `sql_ci_v1`, `sql_cs_v1` or `s3_tables`.
- **`.dlt/config.toml`,** in the script's folder or the nearest folder above it, for what the code leaves out: the arguments of `dlt.pipeline`, and the naming convention.
- **dlt's dbt runner,** `dlt.dbt.package(pipeline, location)` with `run_all`, `run` or `test`, whose dbt commands are read as a DAG's are.
- **Dagster's `@dlt_assets`,** from `dagster_dlt` or the older `dagster_embedded_elt.dlt`: a run of its `dlt_source` by its `dlt_pipeline`, as `DagsterDltResource.run` makes it. A file that imports only Dagster's integration is read too. When the source or the pipeline is not known, the decorator is an unknown.

Each resource is a task of its pipeline that loads the dbt source on its table, so a change to the source is reviewed with what loads it. Tables are matched by their dataset and name: dlt takes the database from credentials, which are never read. A match is `inferred` when the code gives both, and `heuristic` when the dataset is dlt's default or from `.dlt/config.toml`, where an environment variable may set another, or when only the table's name is known. Also:
- a source on a child table, `<table>__<child>`, is loaded by the resource it comes from, `heuristic`, unless `max_table_nesting` is below its depth;
- a source on `_dlt_loads`, `_dlt_version` or `_dlt_pipeline_state` is loaded by the pipeline's `_dlt` task;
- `sql_database` with no `table_names` loads each source in its dataset that no other resource loads by name, `heuristic`, as its tables come from the database;
- the dbt runner `orchestrates` each model and seed its commands run, when its location is your dbt project.

A pipeline that loads nothing dbt reads is counted, not shown: one into `filesystem`, a vector store, `dummy` or a destination of your own, or into a dataset no source reads.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a file that uses both dlthub's names and Databricks' on `dlt`;
- a pipeline's name, a dataset, a resource or a REST API configuration known only when the pipeline runs;
- a `table_name` that is a function, and `dlt.mark.with_table_name`;
- a pipeline with `dev_mode=True`, which gives each run a dataset of its own, so its tables load nothing;
- a table that is a dbt model's, which dbt builds, and a name that several relations end with;
- a naming convention of your own, or one dlt refuses with the destination;
- a dbt runner whose project is cloned from Git, or is another dbt project.

A file that imports `dlt` and uses none of its names is not read, and nor is one that does not import `dlt`, even if it runs a pipeline another file makes. Declare what such a file loads in the [annotation file](#the-annotation-file), with `tool: dlt`: its `pipeline_id` is the pipeline's name, and its `task_id` the resource's.

`lineagePilot.dlt.paths` sets the folders to look in: by default the whole workspace. `lineagepilot review` and `lineagepilot impact` read dlt pipelines too: `--dlt-path` sets the folders, and `--no-dlt` leaves dlt out.

## Meltano

LineagePilot reads your [Meltano](https://meltano.com/) projects as text, to work out which dbt sources each job loads and which dbt models it runs. Nothing in them is run, LineagePilot never connects to the Meltano Hub or a warehouse, and it never reads `.env`, `.meltano/` or environment variables. It follows **Meltano 4.4.1**, and reads, for each `meltano.yml`:

- **The project's files:** `meltano.yml`, the YAML files its `include_paths` name, and the lock files in its `plugins/` folder, which `meltano add` and `meltano lock` write. A plugin with no lock file takes its definition from the Meltano Hub as it was on 17 December 2026, as `heuristic`, since `meltano add` takes the Hub of its own day.
- **The environment:** `default_environment`, whose `config` and extras are laid over the plugins' own, as Meltano does. The review names it. Values that only another environment sets are not read.
- **Jobs and schedules:** each job is a pipeline, and each block in its `tasks` is a task, in order. An extractor and its loader, with any mappers between them, is `<extractor>-to-<loader>`; a plugin's command is `<plugin>:<command>`. A schedule's `interval` is its job's schedule. A schedule in Meltano's older form, with an `extractor` and a `loader`, is a pipeline of its own.
- **Which streams an extractor sends:** its `select` extra, with `!` and the wildcards `*`, `?` and `[…]`, then the `metadata` extra's `selected` and the `select_filter` extra, as Meltano applies them. With the `catalog` extra, the catalog file is read instead. A wildcard on Widen's `tap-rest-api-msdk`, or a plugin that inherits from it, selects among the streams its `streams` setting names, since the tap sends no others.
- **What stream maps do:** in the extractor's `stream_maps`, a block's mappers and an SDK loader's, `__alias__` renames a stream, `__source__` adds one, and `null` drops it.
- **Each stream's table,** by its loader's rule: singer-sdk's SQL sink (through MeltanoLabs' `target-snowflake`, with its `schema`, `database` and `use_raw_stream_names`), z3z1ma's `target-bigquery` with its `dataset`, and the PipelineWise rule of transferwise's `pipelinewise-target-snowflake` and MeltanoLabs' `target-duckdb`, with `default_target_schema` and `schema_mapping`. Each is checked against the loader's code at a pinned version. `$MELTANO_EXTRACT__LOAD_SCHEMA` is the extractor's `load_schema`, by default its namespace; `$MELTANO_PROJECT_ROOT` and `$MELTANO_ENVIRONMENT` are read too.
- **A dbt utility's commands,** such as `dbt-duckdb:build`, from `meltano.yml`, the lock file or the Hub, run in its `project_dir`, and read as a DAG's dbt commands are.

Each block is a task of its job that loads the dbt source on each stream's table, so a change to the source is reviewed with what loads it, and a dbt utility's command `orchestrates` each model it runs. Each block runs after the one before it. Tables are matched by their schema and name: most loaders take the database from credentials, which are never read. A match is `inferred` when `meltano.yml`, a lock file or a catalog gives the stream and its schema, and `heuristic` when the Hub does, or when only the table's name is known. Also:
- an extractor that selects by a wildcard, such as the default `*.*`, with no catalog in the workspace, loads each source in its loader's schema that no other stream of Meltano's names, `heuristic`, as its streams come from the tap's catalog. A table that another extractor's stream would have is left out, even when no job runs that extractor;
- an extractor that no job or schedule runs, in a project with one loader, is paired with that loader, `heuristic`, in the pipeline `plugins`: many projects run `meltano run` from a script or another orchestrator.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a loader other than those above, which the unknown names with its variant;
- a setting that holds a variable other than Meltano's own, which comes from the shell or `.env`;
- an extractor that no job or schedule runs, in a project with several loaders, which the unknown names;
- a mapper whose `stream_maps` are not in the project, and an alias that is an expression;
- a stream into a table that is a dbt model's, which dbt builds, and a name that several relations end with;
- a schedule whose `transform` runs Meltano's legacy dbt transformer, and a transformer in a job;
- a job that names a plugin the project does not have, and a dbt utility's command whose project is another dbt project.

A command of any other plugin, such as an orchestrator or a utility that is not dbt's, is counted, not read. Declare what it does, or answer an unknown, in the [annotation file](#the-annotation-file), with `tool: meltano`: its `pipeline_id` is the pipeline's ID after `meltano:`, such as `./job/daily`, and its `task_id` the block's name.

`lineagePilot.meltano.paths` sets the folders to look in: by default the whole workspace. `lineagepilot review` and `lineagepilot impact` read Meltano projects too: `--meltano-path` sets the folders, and `--no-meltano` leaves Meltano out.

## OpenLineage

LineagePilot reads the [OpenLineage](https://openlineage.io/) events that your workspace keeps in files, to work out which dbt sources each job loads and which dbt nodes it reads. The events are only read: nothing in them is run, LineagePilot never connects to a lineage backend or a warehouse, and it never fetches a URL in an event, such as its `schemaURL` or a facet's. It follows **OpenLineage 1.55.0**, whose spec is 2-0-2, and reads:

- **The files:** each JSON or JSON Lines file in the folders set whose name, or the name of a folder it is in, has `openlineage` in it, in any case: `run.openlineage.jsonl`, `openlineage_events.json`, or `events.jsonl` in `openlineage_events/`. A file holds an event, a list of events, or an event a line, as the client's file transport appends them. It is read only when its first event has OpenLineage's `schemaURL`. A file named `*.openlineage.json` or `*.openlineage.jsonl` that is not read says why in the summary, and any other JSON file is passed over. Hidden files and folders are not read, nor are tools' own folders, such as `target/` and `logs/`.
- **Run events and job events:** each names a job, by its namespace and name, and the datasets it reads and writes. A run event, of any `eventType`, shows what a run did, so its links are `observed`. A job event declares what a job does, so its links are `declared`. A job's datasets are the union of its events', in every file.
- **Dataset events:** their `symlinks` facet applies to the same dataset in the file's run and job events.
- **Three facets:** `parent`, for a run's root job, `jobType`, for a job's integration and type, and `symlinks`, for the tables a dataset is. No other facet is read. An event of the spec's major version 1 or 2 is read, and the keys a newer version adds are ignored. An event of another major version is an unknown that names it.

Each root job is a pipeline, `openlineage:<namespace>/<name>`: the root that a run's `parent` facet names, or else its parent, or else the job itself. Each job with inputs or outputs is a task in it. Its outputs load the dbt sources on their tables, and its inputs read the dbt nodes whose relations they are. A pipeline is shown when one of its tasks reads or writes a dbt relation. Any other is counted, not shown. A task's row in the review names the file its events are read from, with the date of that file's newest event, so a file that is out of date can be told. Each link's evidence names its file and its newest event.

Datasets are matched to dbt's relations by the naming of OpenLineage's spec and Python client at 1.55.0. That covers Snowflake, BigQuery, Databricks (`unitycatalog://`, and the `databricks://` of Airflow's provider), Postgres, Redshift, Trino, Athena, SQL Server, Fabric, and Hive, whose `<database>.<table>` is dbt-spark's schema and table. The host, account and port of a namespace are not compared, only the relation's parts, in the dbt adapter's case. A name with fewer parts than its platform's, such as a table's alone, is matched as `heuristic`. A file's path, in `s3`, `gs`, `abfss`, `wasbs`, `dbfs`, `hdfs` or `file`, names no table, unless its `symlinks` facet names a `TABLE` that is one. A dataset in any other namespace is counted on its task, not matched. That includes Kafka's, and DuckDB's, which OpenLineage's naming leaves out. So is a dataset that matches no dbt relation.

**Airflow.** A job of Airflow's OpenLineage integration, whose `jobType` has the integration `AIRFLOW`, is named `<dag_id>.<task_id>`. When the Airflow reader has that task, the job's datasets are links of that task, `observed`, beside what its DAG file says, and the job has no task of its own. With the Airflow reader off, or no such task, it is a task like any other. Whichever of the two readers reads first, and whichever reads again, the graph is the same. A job of OpenLineage's dbt integration is counted, not read: the manifest says what dbt builds.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- an output into a dbt model's relation, which dbt builds;
- a name that several relations end with, and a dataset whose symlinks name different dbt relations;
- a line that is not JSON or not UTF-8, an object that is no event, and an event with no OpenLineage `schemaURL`;
- an event of another major version of the spec;
- a namespace or a name over 1,000 characters, a line over 4 MB, a job's datasets past 2,000, and the rest of a file past 100,000 events.

A file over 16 MB, the files past 128 MB in all, 100,000 events or 2,000 files, the jobs past 10,000, and a file that links out of the workspace are not read, and the summary says so.

Declare what a job does, or answer an unknown, in the [annotation file](#the-annotation-file), with `tool: openlineage`: its `pipeline_id` is the pipeline's ID after `openlineage:`, such as `default/ingest`, and its `task_id` the task's name. Acknowledge an unknown about a file by its `file:` and `line:`.

`lineagePilot.openlineage.paths` sets the folders to look in: by default the whole workspace. `lineagepilot review` and `lineagepilot impact` read OpenLineage files too: `--openlineage-path` sets the folders, and `--no-openlineage` leaves OpenLineage out.

## Looker

LineagePilot reads your LookML as text, to work out which views, explores and LookML dashboards read which dbt models and columns. Nothing in it is run, and LineagePilot never connects to Looker. It reads:

- `.lkml` files: views, models, explores and refinements. It also reads LookML dashboards (`.dashboard.lookml`), and `manifest.lkml` for a project's constants and the local projects it imports.
- `include:`, `extends:`, refinements (`view: +orders`) and `@{constants}` with literal values, as Looker applies them. An include from a project imported with `local_dependency` is followed when that project is in the workspace.
- A view's table, from the first of these it has:
  - its `sql_table_name`;
  - its `derived_table: sql:`;
  - for a native derived table, the views of its explore;
  - else the table named like the view, as Looker does.

  `${other_view.SQL_TABLE_NAME}` reads that view's table. A derived table's column from it reads what that view's table's column reads: for a native derived table, the explore field the column names.
- A view's fields: dimensions, dimension groups, measures, filters and parameters. They read through `${TABLE}.column`, bare columns, `${field}`, `${view.field}`, a measure's `filters` and a `case:` dimension's `when:` conditions. A field with no SQL reads the column named like it. A derived table's columns are traced through its SQL, CTEs and subqueries included, as is a `SELECT *` beside other columns.
- Explores, with the views they join, and LookML dashboards, with the fields their elements and filters use.

A table's name is matched to the relations in your dbt manifest. A full name links as `inferred`. A partial name, such as `analytics.orders`, links as `heuristic`, and only when exactly one relation ends with it. A name that matches no relation reads nothing from dbt, and its view is not listed. A field reads a dbt column only if the manifest's docs or the catalog have it: run `dbt docs generate` for column-level links.

SQL is parsed in the dbt project's dialect, from the adapter in its `manifest.json`, because the dialect of Looker's connection is not in the files. Set `lineagePilot.looker.sqlDialect` when Looker reads another database than dbt builds, or when the adapter's dialect reads your SQL wrongly.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- Liquid, which Looker fills in when it runs a query. When Liquid is only in the leading parts of a table's name, such as `{{ _user_attributes['schema'] }}.orders` or `{{ db }}.{{ dataset }}_raw.orders`, in a `sql_table_name` or a derived table's SQL, the rest of the name is still matched as a partial name;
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
- **Dimensions and metrics.** A plain dimension is the model's own column. A metric, an additional dimension, or a dimension with SQL of its own reads the columns its SQL names: `${TABLE}.column`, a bare column, `${dimension}`, and `${table.field}` of a joined table. A parameter, `${ld.parameters.name}`, or a user attribute, `${lightdash.attributes.name}`, is a value, not a column. Date and timestamp columns have interval dimensions, such as `order_date_month`, by `meta.dimension.type` or the catalog's type, and `time_intervals`. A name such as `${due.date_id_day}`, on a column whose type only the warehouse knows, is read as that column, as `heuristic`, if the table has no field of that name.
- **Joins** read the models they join, and the columns of their `sql_on`. `meta.explores` adds explores with joins of their own. A chart also reads the models Lightdash joins to its query without using a field of them: a join that a used join's `sql_on` names, and so on, a join marked `always: true`, and the joins that the explore's `sql_filter` or `sql_where` and its required and default filters name.
- **Charts** read their dimensions, metrics, filters and sorts, their custom metrics and dimensions, the fields their table calculations name, and their merged queries. **Dashboards** read their chart and SQL chart tiles, the charts that name them, and their filters.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a SQL chart, or a chart on a virtual view;
- a dashboard tile that shows a chart not in the files;
- SQL that cannot be read, such as a subquery. The field is said to read its explore's models whole;
- a field the explore does not have, or a joined model the project does not have;
- a file whose `version` is not 1, a file that cannot be parsed, or one over a cap: 2 MB a file, 64 MB in all, 10,000 files.

Answer them in the [annotation file](#the-annotation-file). **Charts and dashboards that were not downloaded with `lightdash download` are not in the files**, so they are not listed, except as a dashboard's tile; the review says so whenever it lists Lightdash. Not read: Lightdash's own YAML models (`type: model`), and the MetricFlow metrics Lightdash turns into its own.

[corpus/lightdash/README.md](https://github.com/arrufus/lineagepilot/blob/main/corpus/lightdash/README.md) says how often the reader gets it right on repositories it had never seen, and why it misses. On 1,722 links in 11 repositories, 1,565 were right, and none was a link where there was none. Metrics and joins were nearly all right. Most misses were models with no Lightdash `meta`, which are not tables here, as above.

`lineagePilot.lightdash.paths` sets the folders to look in: by default the whole workspace, where LineagePilot reads the `.yml` files in a folder named `charts` or `dashboards`, but not `*.space.yml` or `*.language.map.yml`. A `.yml` file in a subfolder of one, as content kept by space is, is read as `lightdash upload` reads it: as a chart or a dashboard by its `contentType`, and not at all otherwise. `lineagepilot review` and `lineagepilot impact` read Lightdash too: `--lightdash-path` sets the folders, and `--no-lightdash` leaves Lightdash out.

## Power BI

LineagePilot reads Power BI Projects (`.pbip`), the folders Power BI Desktop saves a report and its semantic model in. Power Query M is followed step by step and never run. DAX is read only for the names it gives. LineagePilot never connects to the Power BI service. It reads:

- **The semantic model:** each `*.SemanticModel` folder (or `*.Dataset`), as TMDL in `definition/`, or as `model.bim`. That is its tables, columns, measures and partitions.
- **Where a table's data comes from,** through the navigation of four connectors: `Snowflake.Databases`, `Databricks.Catalogs`, `GoogleBigQuery.Database` and `Sql.Database`. Native SQL in `Value.NativeQuery`, or in `Sql.Database`'s `Query` option, is parsed in the connector's dialect, and its columns are traced through its CTEs and subqueries.
- **The steps after the navigation:** steps that select, remove, rename or retype columns with literal lists, or change only the case of their names (`Table.TransformColumnNames` with `Text.Lower`); steps that change only rows or values; `Table.Group`'s keys; a `Table.AddColumn` whose `each` reads the row's columns through operators and the library's functions of values, such as `each Date.StartOfMonth([Order Date])`; and a `Table.NestedJoin` that is expanded. A table built from files and joined to a dbt table reads that table, and its join keys read the dbt table's keys in an inner or right outer join. Shared queries and other tables' queries are followed too. A Power Query parameter with a literal value is filled in, as `heuristic`, since a deployment can set another value.
- **Columns and measures:** a data column reads the dbt column its `sourceColumn` names, through those steps. A calculated column, a measure or a calculated table reads what its DAX names: `'Table'[Column]`, `Table[Column]` and `[Measure]`. A table named alone, as in `COUNTROWS(Orders)`, reads its rows, not its columns: a measure that names a table alone and none of its columns reads the whole table, so a change to any of its columns reaches the measure. A calculated column's count of rows reads no column. A field parameter reads its fields through its fields column only: its names and its order read nothing.
- **The report:** each `*.Report` folder, as PBIR in `definition/` or the older `report.json`, with the model its `definition.pbir` names by path. Each page reads the fields its visuals and filters use. A measure the report defines in PBIR's `reportExtensions.json` is a measure of its table, read as the model's are. PBIR is read up to the versions LineagePilot knows, and a newer minor version too.

Tables are matched to your dbt relations as LookML's are: a full name is `inferred`, a partial name that exactly one relation ends with is `heuristic`. A column reads a dbt column only if the manifest's docs or the catalog have it.

What cannot be read is listed as an unknown, at the line that caused it, rather than guessed:
- a connector other than the four, such as `PostgreSQL.Database`, `AmazonAthena.Databases` or `Trino.Contents`. The unknown names it;
- M built from a function, or from text joined when it runs, and a parameter with no literal value;
- a step the reader does not follow, such as one that adds a column. The columns it may change are unknown, and read their table whole;
- a dataflow, a model built on another model in the service, and a report bound to a model in the service;
- native SQL that cannot be parsed, a file that cannot be parsed, a PBIR file of a newer major version, and a file over a cap (4 MB for a TMDL or PBIR file, 32 MB for `model.bim` or `report.json`, 64 MB and 20,000 files in all);
- a `.pbix` file, which is binary: **save it as a Power BI Project (`.pbip`)** to include it.

Answer them in the [annotation file](#the-annotation-file). **Reports in the Power BI service, and models published from `.pbix` files, are not in the files**, so they are not listed; the review says so whenever it lists Power BI. Not read: relationships, roles, perspectives, bookmarks, and the measures a report in the older `report.json` defines.

**The reader was never checked against files Power BI Desktop saved for it.** Its test fixtures were written by hand, from Microsoft's documentation, its published JSON schemas and its sample projects, and no one has opened and saved them in Desktop. The JSON files are valid by Microsoft's schemas, but TMDL has no schema. The corpus below is of projects in 11 public repositories, nine of them real projects and two tool examples, so it is the better guide to how the reader does. If LineagePilot reads a project of yours differently from what this section says, [open an issue](https://github.com/arrufus/lineagepilot/issues).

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
- **What cannot be used**, such as a name that matches no node or a column the model does not list, is shown as an unknown. Problems with the file itself, such as an entry with no `id`, are in the tooltip on **Airflow** in the **Pipelines** view, whatever tool the entry is for: the Airflow reader reads the file for all of them.
- **A Looker, Lightdash or Power BI consumer** is declared with the ID LineagePilot gives it, such as `looker:dashboard.revenue`, `lightdash:chart.weekly-sales` or `powerbi:table.Sales/Orders`. It takes the place of what the reader found for that ID, or is added if the reader found nothing: what it names is what it reads, and the reader's unknowns about it are answered. The IDs are in the Consumers view's tooltips. `acknowledged` answers any of these readers' unknowns by `file`, or `file` and `line`.
- **The dbt semantic layer's unknowns** are answered by `acknowledged` with the properties file, a path in the workspace such as `models/marts/semantic.yml`, or the file and the `line` the unknown names.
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
- **The Pipelines view shows nothing under Airflow**: LineagePilot looks in folders called `dags`, and, if none holds a DAG file, in the whole workspace. Set `lineagePilot.airflow.dagFolders` if yours are elsewhere. DAG files over 2 MB are not read, nor more than 5,000 files. **No task in the DAG files read runs dbt** means it read them and found nothing that runs dbt: see [Airflow](#airflow) for what it understands, and use the [annotation file](#the-annotation-file) for the rest.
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
