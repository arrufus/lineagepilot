# VS Code Extension Design

**Status**: Direction approved 1 November 2026 (decisions D-1, D-3 and D-4 in section 15). Engineering details may still change at gate G0.
**Date**: 1 November 2026
**Name**: LineagePilot, chosen 1 November 2026. On that date nothing used the name on the VS Code Marketplace or Open VSX, and `lineagepilot`, `lineagepilot-core` and `lineagepilot-lsp` were free on PyPI. A trademark search is still needed before the public release.
**Companion**: [implementation_plan.md](implementation_plan.md)

---

## 1. Summary

Data Capsule is currently a hosted metadata server. This design turns it into a local VS Code extension that answers one question in the place where the change is made:

> If I change this dbt model or column, what breaks across downstream models, exposures and Airflow tasks, and how sure are we?

For the MVP, the extension reads only the dbt artifacts already in the workspace. It needs no server, no database and no credentials. It runs the existing Python parsers in a local language server and shows impact in five places:

- CodeLens
- Hovers
- The Problems panel
- A lineage graph
- A change-impact review that can be pasted into a pull request

**Reused**:
- The dbt, SQL and annotation parsers (about 2,800 lines, already independent of the database).
- The conformance rules that apply to dbt.
- The PII heuristics.
- The graph exporters.
- The ReactFlow lineage components (about 2,300 lines).

**Retired**:
- The FastAPI server, PostgreSQL schema, Next.js app, API-key authentication and BFF proxy.
- The CRUD-only entities (contracts, policies, SLAs, products, glossary).

---

## 2. Positioning

### What already exists (checked 1 November 2026)

| Tool | What it covers | Gap relevant to us |
|---|---|---|
| dbt Labs official VS Code extension [S1, S2] | Free. Model lineage. Requires the Fusion engine. Column lineage is marketed, but the official supported-features table lists it as "coming soon". | dbt only. No orchestration awareness. Fusion only. |
| dbt Power User (Altimate) [S3] | Model and column lineage, project health checks. Works with dbt Core. | dbt only. No dedicated change-impact review. |
| Altimate Code Actions, Atlan dbt action [S4] | Impact of dbt changes posted to pull requests. | GitHub Actions, not in the editor. dbt only. Atlan's action needs an Atlan instance. |
| Cartographer CLI [S5] | Maps a diff to dbt models and Airflow tasks. | A CLI with an MCP server, not an editor extension. Early version (0.9). |
| Airflow VS Code extension [S6] | Triggers DAGs, views logs. | No dbt or lineage awareness. |

### Implication

dbt-only lineage in the editor is **table stakes, not a differentiator**. We build it because users expect it, but the product wins only on three things that, as far as the search found, no single extension does together:

1. **Impact across tools.** Show which Airflow DAGs and tasks orchestrate or consume a dbt model, alongside its downstream models and exposures.
2. **A change-impact review of the working diff.** It shows explicit evidence and explicit unknowns, and can be exported to the pull request.
3. **Works on dbt Core artifacts, offline**, with no SaaS account.

Architecture conformance and PII indicators are supporting features, surfaced as diagnostics.

**Main competitive risk:** dbt Labs or Astronomer (who make Cosmos) adding Airflow awareness. The plan therefore validates the cross-tool wedge with users at gate G0, before the expensive phases.

---

## 3. Goals and non-goals

### MVP goals

| # | Goal |
|---|---|
| G1 | Index a dbt project from `target/manifest.json` and `catalog.json`, in both trusted and restricted workspaces. |
| G2 | Model- and column-level lineage through CodeLens, hover, a tree view and a graph webview. |
| G3 | A change-impact review of the branch and working-tree diff, with evidence classes and Markdown export. |
| G4 | Link dbt nodes to Airflow tasks by statically analysing DAG files in the workspace and by reading annotation files. |
| G5 | Conformance and PII indicators as diagnostics, using five result states (section 5.3). |
| G6 | Run in VS Code, Cursor, Windsurf and VSCodium, published to both the Marketplace and Open VSX. |

### Non-goals for the MVP

- A multi-user server, authentication or tenancy.
- Warehouse connections, including Snowflake.
- Live Airflow REST (post-MVP option).
- Catalog, glossary, contracts, policies, SLAs, data products, redundancy "savings" and impact-simulation percentages. The commercial review flagged the last two as unmeasured heuristics (F13).
- Editing dbt files, beyond trivial quick fixes after the MVP.
- AI features and BI connectors.

---

## 4. Architecture

```mermaid
flowchart LR
  subgraph VSCode["VS Code extension host (TypeScript)"]
    Client["LSP client<br/>vscode-languageclient"]
    Views["Tree views · status bar<br/>commands"]
    Git["vscode.git API"]
    Web["Webview panels<br/>React + ReactFlow"]
  end
  subgraph Sidecar["Python language server (stdio)"]
    LSP["lineagepilot_lsp<br/>pygls"]
    Core["lineagepilot_core<br/>parsers · graph · analysis · exporters"]
    Snap[("Snapshot cache<br/>storageUri")]
  end
  subgraph WS["Workspace files (untrusted input)"]
    Dbt["dbt_project.yml<br/>target/manifest.json<br/>catalog.json"]
    Dags["Airflow DAG .py files<br/>annotation YAML"]
    Rules[".lineagepilot/rules.yml"]
  end
  Client <-- "LSP + lineage/* requests" --> LSP
  LSP --> Core
  Core --> Snap
  Core -. reads .-> Dbt
  Core -. AST only, never executed .-> Dags
  Core -. reads .-> Rules
  Web <-- "postMessage (schema-validated)" --> Views
  Views --> Client
  Git --> Views
```

**Process model**: one language server per dbt project, that is per folder with a `dbt_project.yml` in any workspace folder. Usually that is one per workspace folder; a repository with several dbt projects gets one each, so a failure in one never affects another (task 2.1). Multi-root workspaces work the same way. The transport is **stdio only**: the extension never opens a network port.

The server is told at initialise which project it serves, whether the workspace is trusted, and where to cache snapshots (`context.storageUri`). It indexes in a child process (section 11), and the editor watches the files for it: `target/manifest.json` and `catalog.json` (re-index, debounced), `dbt_project.yml` (follow moved paths, and read every reader again, as they read its `flags:`), the files dbt reads to build the manifest (the staleness warning), `.lineagepilot/rules.yml` at the project root (re-run the rules), and each reader's files and the annotation file, `.lineagepilot/lineage.yml` or `airflow.yml`. A changed file is read again by the readers that own it, and the annotation file by every reader. So is each project's `selectors.yml`, by which the readers run its YAML selectors and find its default one, and the `dbt_project.yml` of each other project in the workspace, outside the folders no reader walks (LP-qd5l). A server started again takes no scan kept from before either changed, as its stamp holds them (LP-dbg).

Folders are watched as well (LP-3wq).
- **Why the readers' globs miss them.** VS Code reports a deleted or renamed folder as one event, for the folder alone, and sends it only to a watcher whose glob matches the folder itself. On Linux it may also report a new folder and miss the files written into it at once, as a checkout writes them (LP-4uf).
- **What the server watches.** Each folder that holds a file a reader read, each folder above it, and the workspace's root. It watches what is created or deleted in them, as one pattern.
- **Who reads again.**
  - A deleted folder: the readers that read a file in it.
  - A new folder: the readers whose folders it is in, if it is in a folder they read files in, or at the root.
- **Not seen:** a new folder elsewhere whose files went unreported, and a folder moved in from outside the workspace. They are read at the next change, or on **Re-index Lineage**.

### 4.1 Components

| Component | Language | Responsibility |
|---|---|---|
| `extension/` | TypeScript | Activation, interpreter discovery, language-server lifecycle, commands, tree views, status bar, git integration, webview host. After the MVP, also connector secrets in SecretStorage. |
| `extension/webview/` | React | Lineage graph and column lineage, built from the existing ReactFlow components, and the change-impact review, a page of its own with no graph to pay for. |
| `packages/lsp` (`lineagepilot_lsp`) | Python (pygls) | Standard LSP features (CodeLens, hover, diagnostics), plus the custom `lineage/*` requests. |
| `packages/core` (`lineagepilot_core`) | Python | Parsers, `MetadataGraph`, analysis (lineage, impact, rules, PII) and exporters. Editor-agnostic and headless, so it can also run in CI. |

### 4.2 Decision D-2: why a Python language server

| Option | For | Against |
|---|---|---|
| **A. Python LSP sidecar (recommended)** | Reuses the parsers and sqlglot. LSP gives diagnostics, hover and CodeLens natively. The same server can serve Neovim and JetBrains (via LSP4IJ) later. dbt Core and Airflow users already have Python. | Needs Python 3.10 or later. Two languages to maintain. |
| B. TypeScript rewrite | No Python dependency. | No TypeScript SQL parser comes close to sqlglot's dialect coverage. Means rewriting about 5,000 lines of parsing, at roughly 2–3× the effort. |
| C. Embed the FastAPI server on localhost | Maximum reuse. | Drags in PostgreSQL and SQLAlchemy. A local HTTP port reintroduces the DNS-rebinding and CSRF class of problems the BFF proxy had. Heavy dependencies. |
| D. Thin client to a hosted server | Smallest extension. | Keeps all the server's security and operations debt. Contradicts the reason for the pivot. |

**Risk for option A**: users who run only dbt Fusion may not have Python installed. Mitigation:
- Offer a uv-managed interpreter (downloaded only with the user's consent).
- Keep the core behind a stable JSON protocol, so the hot path could later be ported without changing the extension.

### 4.3 Decision D-2a: storage

The core keeps an in-memory `MetadataGraph`, rebuilt from the artifacts. It is snapshotted to `context.storageUri` using stdlib `sqlite3` or JSON, keyed by the manifest hash. The snapshots serve two purposes: fast warm starts, and stored baselines for change review.

There is no PostgreSQL and no ORM. With a single user, the artifacts are the source of truth. Removing the ORM also removes the field-name drift behind the review's findings F05 (obsolete `ColumnLineage` fields) and F06 (a row dictionary passed where a URN was expected).

### 4.4 Decision D-2b: packaging the Python side

Bundle **pure-Python** dependencies into `bundled/libs` with:

```
pip install --target bundled/libs --implementation py --only-binary=:all: --no-deps --require-hashes -r requirements.lock
```

This is the pattern Microsoft's Python tools extension template uses [S7], and it gives a single universal VSIX with no per-platform builds.

Spike S1 found that the template's command is not enough. Without `--only-binary=:all:`, pip silently builds sdists: PyYAML came out macOS-only, with a native `_yaml.so` in a "universal" bundle. The bundler (`scripts/bundle_libs.py`, from S1) therefore does four more things:
- It builds PyYAML, which has no pure wheel, from its hash-pinned sdist, with `PYYAML_FORCE_LIBYAML=0` and no build isolation. The only build dependency is a hash-pinned setuptools.
- It installs every locked package regardless of environment markers. That way, Python 3.10 backports such as `exceptiongroup` are present whichever Python builds the bundle.
- It fails the build on any compiled file or non-`py3-none-any` wheel tag.
- It writes `BUNDLE.json`, listing versions and hashes.

The packaged VSIX is checked again before release.

| Kept at runtime | Dropped |
|---|---|
| `sqlglot`; `pygls` with `lsprotocol`, `cattrs` and `attrs` (plus `typing_extensions` and `exceptiongroup`); `PyYAML` as a pure-Python build; `orjson` only if it is already importable (stdlib `json` otherwise) | fastapi, uvicorn, sqlalchemy, asyncpg, alembic, pydantic, httpx, snowflake-connector, typer, rich, structlog, prometheus, opentelemetry |

S1 measured the result: 8 packages, a 1.36 MB VSIX, and 0 compiled files. Startup to the first CodeLens takes about 0.45 s cold and 0.23 s warm.

**Launch**: the server runs as `python -I bundled/tool/lsp_server.py`, with the extension's directory as its working directory, and puts `bundled/libs` first on `sys.path`. Isolated mode keeps a workspace `yaml.py`, the user site-packages and `PYTHON*` variables from shadowing the bundle.

**Interpreter resolution, in order**:
1. The `lineagePilot.python.interpreterPath` setting. It is machine-scoped, so a workspace cannot set it (section 10). If it is set but unusable, that is an error, not a silent fallback.
2. The active environment from the Python extension, via `@vscode/python-extension`.
3. `python3` on `PATH` (on Windows, `py -3` and then `python`). On macOS, VS Code takes `PATH` from the login shell.
4. A Python that uv has already installed, found with `uv python find --no-project` and no download; then, only if the user agrees, one that uv downloads (`uv python install 3.13`).

In an untrusted workspace, a candidate inside a workspace folder is never run, not even to probe its version (section 10). Commands found on `PATH` are resolved to absolute paths first, so a workspace directory on `PATH` cannot slip a `python3` past the check (task 2.4); the setting gets the same check, and so does uv itself.

Minimum Python version: 3.10.

---

## 5. Core data model

### 5.1 Identity

This answers the review's F09: today, URNs from different sources do not reconcile.

| Node kind | ID |
|---|---|
| dbt node (model, source, seed, snapshot, exposure) | Logical: the dbt `unique_id`, for example `model.shop.orders` |
| Physical relation | Normalised `database.schema.identifier`, taken from `relation_name` |
| Column | `<node id>#<column name>`, normalised to the adapter's case rules |
| Airflow DAG / task | `airflow:<dag_id>` / `airflow:<dag_id>.<task_id>`, plus the file path |

Logical-to-physical mappings are stored as explicit edges, so a dbt model and the warehouse table it builds stay connected without colliding.

### 5.2 Edges and evidence

| Edge | Meaning |
|---|---|
| `depends_on` | dbt node → dbt node (from the manifest) |
| `derives` | column → column, with a transformation type |
| `materialises` | logical node → physical relation |
| `orchestrates` | Airflow task → dbt node(s) it runs; `transformation` says how (`dbt run`, `dbt, through Cosmos`, a SQL task's `writes` into a model, or an annotation's `produces`, `transforms`, `validates`). Control flow: a change is not carried on through it to what the task loads (LP-5d3) |
| `loads` | task → the dbt source whose table it fills: an annotation's `produces:` of a source or of the table a source reads, or a SQL task's write into one (LP-7yh, LP-d1q). A table that dbt builds, as a seed can, and a source reads is the source's, for a write. Followed only along data flow (LP-5d3) |
| `consumes` | a consumer, or a task, → the dbt node or column it reads: a SQL task's `reads`, an annotation's `consumes:`, a Dagster asset that reads a model. Data flow: a change to what a task reads reaches what the task loads (LP-2r6) |
| `task_depends_on` | Airflow task → the task that runs after it, and a task → the group it is in |

Every edge and every finding carries an evidence record:

| Field | Values |
|---|---|
| `origin` | `manifest`, `compiled_sql`, `catalog`, `dag_static`, `annotation` |
| `confidence` | `declared` (the artifact states it), `inferred` (derived by parsing), `heuristic` (pattern-based) |
| `artifact_version` | Manifest `generated_at`, `dbt_version` and the hash of the source file |
| `location` | File and range, used for navigation |

**Unresolved references are first-class records**, shown to the user and never silently dropped. The review's F07 found output columns being dropped this way, with only a debug log line.

### 5.3 Rule results

Every rule produces one of five results: `pass`, `fail`, `not_applicable`, `unsupported` or `unknown`.

- The score denominator **excludes** `unsupported` and `unknown`.
- Coverage is always shown next to the score.
- In the Problems panel, failures show with the rule's severity, `unknown` results as information ("Not checked") and `unsupported` ones as hints, each linking to its rule in [rules.md](rules.md) (task 2.2).

This fixes the review's F11 (unsupported checks counted as passes). Rule packs live in a workspace file, `.lineagepilot/rules.yml`, so custom rules persist by construction. That fixes F10 (custom rules lost after the request that created them).

---

## 6. Data sources

### 6.1 dbt (MVP)

- **Discovery**: find projects by `dbt_project.yml`. Read `target/manifest.json`, `catalog.json` if present, and compiled SQL from the manifest's `compiled_code` or `target/compiled/`.
- **Staleness**: if a model file is newer than the manifest, the status bar warns.
- **Refresh**: the "Refresh dbt artifacts" command runs `dbt parse` or `dbt compile`. It is available in **trusted workspaces only** and always uses a user-configured executable, never a workspace-configured one.
- **Column lineage**: `sqlglot.lineage` over compiled SQL, using the dialect from `adapter_type` and a schema built from `catalog.json`. Spike S2 found that the existing `sql_column_parser` returns a single `*` for 86–100% of compiled dbt models, so it is not reused. `sqlglot.lineage` with a catalog schema resolved 91–99% of columns, in at most 0.35 s per model. A model that cannot be parsed, or that has no catalog, shows as `unknown`, not as having no lineage.
- **Versions**: manifest schema **v12** is supported. Spike S2 found that dbt Core 1.8, 1.9, 1.10, 1.11 and 1.12 and Fusion 2.0.9 all write v12. The check uses `metadata.dbt_schema_version`, never `dbt_version`, because Fusion reports `dbt_version` 2.0.x.
  - A newer schema version gets a warning, a best-effort parse and structural checks; if the checks fail, the index is marked `unknown`.
  - An older one gets a warning that it is untested.
  - Fusion is stricter about YAML and omits some keys, such as column `data_type`, but none that the parser reads.

### 6.2 Airflow (MVP: static analysis)

DAG files are parsed with Python's `ast` module. **They are never imported or executed.** The scanner detects:

- Astronomer Cosmos `DbtDag` and `DbtTaskGroup`: the project path and select/exclude arguments.
- `BashOperator` and `KubernetesPodOperator` commands that invoke `dbt run`, `dbt build` or `dbt test --select ...`.
- SQL operators with literal SQL, resolved to table references with sqlglot.
- Task dependencies from `>>`, `<<`, `set_upstream`, `set_downstream` and `chain()`, where the operands resolve to known tasks.

Dynamic DAGs (loops, factories, templated selectors) produce `unknown` records rather than guesses.

**What spike S3 changed** (1 November 2026). Literal operands alone are not enough: a scanner limited to literals missed 19 of 84 links (22.6%) on the three sample repositories. The scanner therefore also resolves, still with the AST only:
- constants imported from other workspace modules;
- `Path(__file__)` arithmetic, and environment-variable defaults (confidence `heuristic`);
- one level of inlining for local helper functions called with literals;
- the working directory of a `BashOperator` (`cwd`).

Remapping container paths was the largest single fix, recovering 15 of the 84 links. It works two ways:
- `/usr/local/airflow`-style paths are matched to workspace folders by suffix, as `heuristic`.
- An explicit path map goes in the annotation file.

Other rules from S3:
- **Heuristic is the normal confidence.** 71 of the 75 correct links were `heuristic`, so the review shows heuristic links by default, labelled as such.
- **Cosmos links come from the manifest.** A Cosmos link is stored once, at group level. Its per-model task ids are derived from the manifest, including which models have tests. The mapping is pinned to a Cosmos version range, and the S3 README documents it.
- **dbt-loom external nodes are excluded.** They have no file, and linking them gives false positives.
- **Selector semantics follow the manifest's dbt version.** dbt 1.10 changed wildcard matching. A `dbt ls` conformance test runs in CI.
- **File discovery matches Airflow's.** That means the safe-mode heuristic, `.airflowignore`, and skipping dbt project folders.
- **Unknowns are named.** The categories: remote manifest (`s3://`, `gs://`, `abfs://`), tasks generated from `manifest.json` at parse time, wrapper class, loop or factory, generated project, unsupported selector, Jinja, and a DAG that cannot load. Each is reported at the call site.

S3's evidence is in-sample: the scanner was built while reading the same repositories. A held-out corpus of 10 or more repositories, labelled before tuning, is the Phase 5 exit test (beads LP-56q.5).

**What the held-out corpus found** ([corpus/airflow/README.md](../corpus/airflow/README.md)). On 106 links in 17 unseen repositories, the frozen scanner got 17 right, a miss rate of **84.0%**: 78 links were reported as unknown at the line that caused them, 9 left no record, 2 were wrong, and there were no false positives. So S3's 0% says little about other repositories. The scanner rarely misleads, but it often cannot tell. Three general gaps make up 62 of the 89 misses: `os.environ["AIRFLOW_HOME"]` with no default (LP-0o1), helpers imported from another file (LP-z2x) and container paths that match no project by their tail (LP-c05). After the freeze only the silent links were changed, into unknowns, because silence breaks the plan's definition of done. The correct count did not move. A tuned scanner needs a fresh corpus (LP-aax): this one has now been read.

**Reused**: `data_flow_annotations.py` (YAML mappings for anything the scanner cannot see). **New**: the `lineagepilot_core.airflow` package, with `dag_static.py` at its centre, grown from the spike. It takes over from `dbt_manifest_resolver.py`, whose selector rules were a simplification S3 showed to be wrong.

**What Phase 5 added to the spike** (task 5.1), none of it from reading the held-out corpus:

- **SQL operators.** The SQL of `SQLExecuteQueryOperator`, `SnowflakeOperator`, `PostgresOperator`, `BigQueryInsertJobOperator` and the like, literal or in a `.sql` file beside the DAG, is parsed with sqlglot in the project's dialect. A task `consumes` each dbt node whose table it reads, and loads or `orchestrates` each it writes into (§5.2), so a change to what it reads reaches the source it fills (LP-2r6). A name in full is `inferred`; part of a name is `heuristic`, and only counts if exactly one relation ends with it. A templated value such as `{{ ds }}` is fine; a templated table name is not.
- **Owners**, from `owner=` and `default_args`, for the review.
- **dbt inside another command**: `docker exec`, `docker compose run`, `kubectl exec`, `ssh`. The working directory there says nothing, so the project comes from `--project-dir`, or from being the only one.
- **A shell variable** in a selector (`--select $MODEL`) is as unknown as Jinja. It used to be taken for a model's name, and select nothing.
- **A `--target` or `--profiles-dir` in Jinja**, `--target {{ params.t }}`, decides nothing about which nodes run, which are the manifest's. It is a note, and the link is `heuristic`, as in Databricks and GitHub Actions (LP-n97b).
- **Any other operator that mentions dbt**, such as `DbtCloudRunJobOperator`, is an unknown rather than nothing.
- **Hostile input.** A crafted file can only get a wrong answer: strings and lists it builds are capped, each file has a budget of evaluation steps, a format string cannot reach attributes or allocate memory, and a symlink to a device or a FIFO cannot block. A failure on one file costs that file, and says so. `.airflowignore` patterns go through the safe regex (section 10) and are also read as globs, which Airflow 3 defaults to; a repository does not say which it runs on, and what is skipped is reported.

**What a `dbt test` task links to** (decided in Phase 5; S3 left it open). The selected models that have at least one test. dbt's eager indirect selection also runs tests that belong to other models, such as a `relationships` test whose other parent was not selected. Those are not linked: the task is about the models it was told to select, and the other parent's own tasks are what a reviewer needs for it.
- **Which tests it runs** is worked out as dbt does (LP-9329): the tests of what each part of the selection picks are added before the parts are combined, so `orders,test_type:unit` is the unit tests of `orders`, and an excluded model takes the tests it shares with it. Generic, singular and unit tests all count. A model with no test left is not linked.
- **A test selected without any node it tests,** by its name, its tag or `test_type:`, leads to the nodes it tests, for `dbt test` and `dbt build`. Otherwise `dbt test -s test_type:unit` would be read as running nothing.
- **Which tests come with a selected node** is dbt's indirect selection (LP-ishc): `eager`, the default, `cautious`, `buildable` or `empty`. So `dbt test -s orders --indirect-selection cautious` does not link `orders` if each of its tests also has a parent that is not selected.
  - It is read in dbt's order: a YAML selector's own `indirect_selection`, for that part alone; the `--indirect-selection` flag, or the operator argument that Cosmos and airflow-dbt-python make a flag of; `DBT_INDIRECT_SELECTION`, set before the command, by `export`, or in the `env` of a task or a workflow; then `flags:` in `dbt_project.yml`.
  - **dbt Fusion reads it otherwise** (2.0.9, LP-7747). The flag and the environment come before a YAML selector's own kind, and `flags:` in `dbt_project.yml` is not read at all. So with a manifest of Fusion's, `dbt test --selector x --indirect-selection eager` runs the tests of a part that says `empty`, and a link says that the project's kind is not read. Both were checked on one project, with each kind given each way, in dbt 2.0.9 and 1.12.6.
  - **Cosmos, given a manifest, reads no YAML selector's own kind** (LP-ao9g). Its parser makes the selector statements, as `RenderConfig(select=...)` gives them, so the tests are of the kind Cosmos is given.
  - One that is known only when the command runs makes a `dbt test` or `dbt build` unknown. For any other command it decides nothing.
  - **Not read:** the older `config:` in `profiles.yml`, what is set in `~/.dbt`, and a variable that a job's environment gets from elsewhere.

**What a `dbt retry` links to** (LP-pvr6). It runs again what failed, or was skipped, in an earlier run, so it is an unknown: `unsupported_selector`, as a `state:` selection is. After a command of the same task that runs the project's nodes it adds nothing, as those nodes are linked already. The task is an Airflow task, a Databricks task or a GitHub job.

**What a dbt command that selects nothing links to** (LP-66uw). Every node it can run, or, in a project whose `selectors.yml` marks a selector `default: true`, what that selector picks. dbt uses the default only when a command has no `--select`, `--exclude` or `--selector`. The link has a note with its name.
- **It is an unknown where the manifest cannot say which selector that is:**
  - a default written in Jinja, as dbt's documentation marks one for production alone: the manifest has what it was for its own target;
  - a manifest that does not agree with `selectors.yml`. dbt runs by the file, but when nothing else changed, its partial parse leaves the manifest's selectors as they were (dbt 1.9.10 and 1.12.6). The reason gives the command that brings them up to date. dbt Fusion never writes the mark in its manifest (2.0.9), so there `selectors.yml` alone says which it is;
  - in a stand-in manifest, a default selector defined in Jinja, or a `selectors.yml` that cannot be read. A stand-in reads `selectors.yml` itself, as a manifest has it; a selector whose definition has Jinja, which dbt renders and the stand-in does not, is there without its definition, so what runs by it is an unknown (LP-t2zz).
- **Cosmos** follows it where it asks `dbt ls`: with no manifest of its own, in `LoadMode.AUTOMATIC` and `DBT_LS`. From a manifest, or with its own parser, it takes every node. **Dagster** never does: dagster-dbt picks the nodes from the manifest, and gives dbt what it picked.

**Which definition of a YAML selector dbt runs** (LP-pwr6). dbt runs `--selector`, and the `selector:` method, by `selectors.yml`, and not by the manifest's copy, which its partial parse leaves as it was when nothing else changed (dbt 1.12.6). So beside a manifest that dbt made, `selectors.yml` is read too, and a link follows the file.
- **It says so where the two do not select the same,** with the command that brings the manifest up to date. What they select is compared, not what they say: dbt writes a string definition as a mapping, and before 1.12 puts a named selector's definition in place of its name.
- **A selector that only the manifest has is an unknown,** as dbt takes no such name. One that only the file has is followed, with a note.
- **A definition in Jinja is the manifest's,** as dbt rendered it for the manifest's target. If the manifest does not have it, it is an unknown.
- **A file that cannot be read, or that dbt would not take, leaves the manifest** as all there is to go by.
- **Cosmos and Dagster** read the manifest's copy, as they pick from the manifest themselves.

**What a YAML selector that names another picks** (LP-9xqb). It depends on the dbt that wrote the manifest, as dbt 1.12 changed it. Each rule below was checked against that dbt itself, on selectors made at random that name one another.
- **Before 1.12** (1.9.10 and 1.11.17), dbt puts the definition of the one that is named in its place. The `children`, the `parents` and the `exclude` written beside its name are ignored. `selector:` in `--select` or `--exclude` is an error in dbt, and an unknown here.
- **Since 1.12** (1.12.6), `selector` is a method like any other: those keys count, it takes wildcards, and `--select` and `--exclude` take it. A circle of names is an error in dbt, and an unknown here.
  - **dbt keeps only what the command runs of the one that is named, and follows its parents and children from there.** `dbt run` of a selector that names one of sources, with its children, runs nothing. `dbt test` runs the tests of the one that is named and not those of its children. `dbt build` follows both, but no source. A note on the link says how many nodes that leaves out, as it may surprise.
  - The tests of the parents and children it follows are not added, as they are for other methods.
- **dbt Fusion** (2.0.9) follows them from everything that was named, and adds their tests. It also reads an `exclude` beside a method in a `union` as that part's own, where dbt Core takes it as the whole union's.
- **Cosmos, from a manifest,** has a parser of its own, which does what dbt did before 1.12. **Dagster** runs dbt's parser on the manifest, with no selectors to look a name up in, so since dbt 1.12 such a selector stops Dagster from loading (dagster-dbt 0.29.29): an unknown.
- **What Cosmos's own parser makes of a selector** (LP-ao9g). From a manifest, Cosmos turns each YAML selector into one list of statements to select and one to exclude, and renders the first less the second (`YamlSelectors.parse`, Cosmos 1.13 to 1.16). This was read from Cosmos 1.16.1's source, and a link follows it. Where it differs from dbt:
  - A named selector inside a union or an intersection loses its `exclude`, as does a part that is itself a union. What an exclusion excludes is dropped from it.
  - A union inside an intersection is intersected: its parts are joined with commas, as the intersection's are.
  - `fqn: *` selects nothing beside other parts, and every node alone.
  - Cosmos fails on what its parser does not take, and the DAG does not load. That covers a method it does not know (`file`, `test_type`, `access`, `version` or `state`), a graph depth written as text, as dbt writes the depth of `2+orders`, two `exclude` parts in one list, or a selector named before it is defined. Each is an unknown that says so. An entry that is not a mapping with a name and a definition fails every selector of the manifest.
  - Before 1.13 Cosmos takes no `selector` from a manifest at all. The reader does not know which Cosmos a DAG runs, so it reads it as 1.16 does.

**Where DAG files are looked for.** `lineagePilot.airflow.dagFolders`, relative to the workspace folder. The default, `**/dags`, finds any folder called `dags` up to six levels down, because most monorepos keep theirs below something like `airflow/`. If none of them holds a DAG file, the default reads the workspace as the DAG folder, as git-sync puts a repository there, and takes only the files that make a DAG when they are loaded (LP-nqk). The workspace is what DAG files and the modules they import must be inside, and may be larger than the project: `dags/` beside `dbt/`. When no file is found the review says where it looked.

**The annotation file** is `.lineagepilot/lineage.yml` at the project root, the way out of every unknown. Phase 5 named it `.lineagepilot/airflow.yml` (task 5.2), which is still read. Since 0.3.0 the file serves every tool, and also declares consumers (D-14, task 7.4, [design_next_phase.md §7.3](design_next_phase.md#73-annotation-file)):

```yaml
path_map:                         # where a path in a DAG file really is, relative to the project
  /usr/local/airflow/dbt: .
pipelines:                        # what the scanner cannot see
  - pipeline_id: finance_gl
    owner: finance-eng
    tasks:
      - task_id: load_gl
        consumes: [model.finance.stg_accounts, analytics.staging.raw_transactions, stg_orders]
        produces:
          - urn: analytics.facts.gl
            operation: insert
acknowledged:                     # unknowns a person has answered
  - file: dags/factory.py
```

A reference is a dbt ID, a table name or a model's name if it is unique; one that matches nothing is an unknown, not dropped. What a task `produces:` into a dbt source, or into the table a source reads, it `loads`: it is upstream of the source. What it `produces:` into anything else dbt builds, it `orchestrates`, as before (LP-7yh, LP-d1q). What it `consumes:` it `consumes`, as for every reader's tasks, so a change to it reaches what the task loads (LP-2r6). An annotated task's own unknowns count as answered. It is data, like the manifest, so it loads in Restricted Mode too, and a path map cannot leave the workspace.

**Who reads it.** Each reader's child process reads the entries of its own tool: the DAG scan its `path_map` and Airflow's tasks, each other reader its tasks, consumers or acknowledgements. What no reader links is read once, in the language server's or the CLI's own process, on each graph and again when the file changes (`declared.annotate`, LP-zng). That covers the semantic layer's acknowledgements, the consumers of tools no reader reads, such as Tableau, and the file's problems. So those consumers do not wait for the DAG scan: they are linked when the DAG files cannot be read, or when the Airflow reader is turned off. The Airflow reader's summary still counts them and says the file's problems.

**A scan sits on top of the graph, and is never in a snapshot.** A DAG file changes far more often than the manifest, and re-indexing column lineage for it would cost seconds at best. So the language server reads DAG files in a child process of their own (section 11) and applies the result to whichever graph is loaded; the model-level and full graphs of one manifest share one scan. It starts again when a DAG file or the annotation file changes, and when a new manifest arrives, because selectors are evaluated over a manifest. A module imported from outside the DAG folders is not watched: **Re-index Lineage** picks that up. Only DAGs that touch this project become nodes, with all their tasks; a link to another dbt project in the workspace is left to that project's server, which reads the same files.

**After the MVP**: live Airflow through the existing REST parser, with connection settings that a workspace cannot override and tokens in SecretStorage (section 10).

### 6.3 Warehouses

Post-MVP. If the Snowflake parser returns, its SQL construction must be fixed first: bind parameters for values, quoted identifiers for names, and no caller-chosen role (beads DCS-x9w).

---

## 7. User experience

| Surface | Behaviour |
|---|---|
| Activation | `workspaceContains:**/dbt_project.yml`, or on command. |
| CodeLens (model SQL, `schema.yml`) | `↓ 14 models · 3 Airflow tasks · 1 exposure · PII`. Clicking opens the impact view for that node. A dbt exposure whose `url` names a dashboard, chart or page a reader found counts once, as that consumer, when both are downstream, as the review lists them in one row (LP-4fe). |
| Hover on `ref()` / `source()` and on select-list columns | Upstream and downstream summary, with the evidence class for each edge. |
| Sidebar tree views | **Lineage** (upstream and downstream of the active file) and **Airflow** (the DAGs and tasks that run or read the active file's nodes, or all of them when it has none, each with how sure the link is and why, then what could not be read). A file a reader read, such as a DAG file, is served from the project whose reader read it, also when it is beside the project in the workspace folder (U3). |
| Lineage graph webview | **Show Lineage Graph** (command palette, or a node in the Lineage view). Model and column modes, a depth and direction control, filters by node kind, a highlighting search, auto-layout and lazy expansion (+). Clicking a node shows its details and previews its file at the node's range beside the graph; double-click, O or **Open** opens it. Arrow keys follow the edges. Follows the VS Code theme. |
| Problems panel | Conformance and PII diagnostics on model and `schema.yml` files, each with its rule ID, mapped severity and a docs link. |
| **Change Impact Review** panel | **Review Changes** (command palette, or the compare icon on the Lineage view). **Change base** picks a branch or tag, defaulting to the merge-base with the default branch. Shows changed nodes with their columns as a diff, then downstream impact grouped by dbt models, exposures, Airflow tasks and owners, each row with how it was reached, its confidence (the graph's line styles) and its evidence, then an **Unknowns** section. **Run dbt compile** appears when a changed model is newer than the manifest, in a trusted workspace. **Copy as Markdown** copies the review for the pull request. It updates by itself when the index or the working tree changes, and only then: the Git status run each review starts with fires Git's change event too, which does not count (LP-l21). A review is shown as it ends, unless one that started later has been shown already. In Restricted Mode VS Code's Git extension is off, so the panel says it cannot tell what changed, and offers **Manage Workspace Trust**. |
| Status bar | `Lineage: 1,204 nodes · manifest 3 min old`, or a stale-artifact warning. |
| Commands | Show lineage · Analyze impact of current model · Review changes · Refresh artifacts · Export graph (JSON / Mermaid / DOT / GraphML / Cypher) · PII inventory (Markdown / CSV). In the JSON, GraphML and Cypher exports, each node has its `tool` and `subkind`, and each edge the `origins` its evidence was read from. So does each node of `lineagepilot impact --json`, by the edges it was reached through (LP-5vm). |

Navigation features that competitors already have (go-to-definition for `ref()`, model previews) stay out of the MVP. They would be added only if beta users ask, since they do not differentiate the product.

---

## 8. Change-impact review: algorithm

1. **Changed files**: diff from the merge-base with the default branch to the working tree, including untracked files, using the VS Code git API. The base is the first of `origin/HEAD`, `origin/main`, `origin/master`, `main` and `master` with a merge-base, or a ref the user picks, and it is always the merge-base of `HEAD` and that ref, so commits on the other branch do not count as this branch's changes.
2. **Files to nodes**: map changed files to nodes using the manifest's `original_file_path` and `patch_path` (for `schema.yml`). A renamed file also maps through its old path, while the manifest is older than the rename.
   - A file that defines a node (`definition`) is compared and followed downstream.
   - A YAML file that only describes nodes (`properties`) is listed but not followed. It documents the data rather than changing it, and one file often documents dozens of models. That is stated under **Unknowns**, for the case where it does change the data, such as the table a source reads.
   - A file no dbt node maps to maps to what a reader read in it, anywhere in the workspace (U3): a DAG file to its DAG and tasks, a LookML file to its views, a TMDL file to its table. A Databricks bundle's own `databricks.yml`, and each file it includes that defines no job or pipeline, such as its variables, maps to every job, pipeline, task and dataset of that bundle's in the graph (LP-255.10). So does a file that defines a job or pipeline and also sets a top-level key but `resources`, or a resource but a job or pipeline, such as a schema, since the bundle's others can use those (LP-07ti). Each is a `definition`, followed downstream at model level. A changed task also says what it runs, the tasks it follows and what it loads. A model's YAML is dbt's alone, though it can define a Lightdash table, which the model's change reaches anyway.
   - A macro file maps to the models, seeds and snapshots that call one of its macros, as the manifest's `depends_on.macros` lists them, directly or through the macros that call it, and to the models materialized with a materialization it defines (LP-a04). Each is changed, with the macro file as its `definition`; its columns are not compared, and what is below it is followed at model level. A macro dbt calls itself (`generate_schema_name`, `generate_alias_name`, `generate_database_name`), one no node calls, which a test, a hook or `dbt run-operation` may, and a macro file the manifest has not seen are **Unknowns**.
   - A file no node maps to is an **Unknown** if it could change one: a macro the manifest has no macros for, `dbt_project.yml` or `packages.yml`, a new model the manifest has not seen, or a deleted file no artifact knows. Anything else is listed under "other changed files". dbt's own output under `target/` is left out. A file outside the workspace, which no reader reads, is only counted.
3. **Column changes**: compare each changed node's current output columns, from compiled SQL, with a baseline. Baselines in priority order, per node:
   1. A baseline manifest from `lineagePilot.baseline.manifestPath` (typically the production manifest used for `--state`). Its compiled SQL gives what the node selected; a node it does not have is new. It is read in a child process, like an index, and only for the changed nodes. One that cannot be read is an **Unknown**, and the next baseline is used.
   2. Columns from `catalog.json`, which reflect what is actually deployed.
   3. Model level only, with every column marked `unknown`.

   Compiled SQL only counts if the manifest has seen the file's current text; otherwise the comparison would miss the very change under review, and report that nothing changed. So the file is compared with the manifest's `raw_code` by hash, stripped as dbt strips it and with line endings normalised: git checks the same file out with CRLF on Windows and LF elsewhere, and a manifest built on one must not call the file stale on the other. If they differ, the node's columns are `unknown` and the panel offers `dbt compile`. The check is on content, not modification times, so it gives the same answer in a fresh CI checkout, and undoing an edit clears it. It is not the manifest's own `checksum`, which on real dbt 1.12 and Fusion manifests matches neither the file nor `raw_code`. A snapshot's `raw_code` is only its block, so snapshots stay `unknown`.

   What a model selects is recorded on the graph at index time (`output_columns`), from the lineage trace or, without a catalog, from qualifying the SQL alone, which expands `select *` over a CTE but not over a table. So a developer who ran `dbt compile` but never `dbt docs generate` still gets a comparison against a baseline manifest. The comparison is by name, folded to the adapter's case rules, and by type where the baseline and the current graph both state one.
4. **Traverse downstream** on the current graph: use column edges where they exist, and fall back to model-level edges marked `inferred`. Two traversals are merged. Changed columns follow column lineage, which says what breaks. Then everything else below a changed node is listed at model level, with the reason, because comparing names cannot rule out a change in how an unchanged column is computed.

   A baseline manifest can narrow this (LP-85e, `analysis/sql_compare.py`). Its compiled SQL is compared with the compiled file of the changed model, when the same columns come out, the model's settings are the baseline's, and that file is the one the manifest describes. Settings that only document a model (`docs`, `group`, `meta`, `persist_docs`, `tags`) do not count, and the file is checked against a hash of the manifest's `compiled_code`, since a later compile of other models leaves an older file. Both queries are parsed, each relation a node of either graph is named as that node, so that `prod.marts.orders` and `dev.dbt_me.orders` are the same, and comments and the case of unquoted names are dropped:
   - The same query: nothing below the node is listed for its SQL.
   - The same query once each select's outputs are blanked: the selects are paired in order, and each output column whose expression differs, or that reads one through the selects below it, is computed differently. A name an output reads may be another output of the same select, as Snowflake, Databricks and DuckDB allow, so it reads both that output and a source's column of the name. Only those columns are followed, by column lineage.
   - Anything else may change every column, so the node is followed at model level as before, with the reason. That covers what the query reads, joins, filters, groups or orders. It covers a column computed differently read by anything of a select but its outputs (a filter, a join, its `USING`, a grouping, `QUALIFY`, a named `WINDOW`, an `ORDER BY` with a `LIMIT`), by a subquery, a `DISTINCT`, a set operation or a function that returns rows, such as `explode`. It also covers a `NATURAL` join, a select that now groups its rows, or no longer does, a grouping or order by position or `ALL`, a `*` whose list changed, a table function, and a column whose source is not known.

   The modified columns are named in the column diff's `reason`. A list of its own would need protocol 4. A removed column stays in the graph while the catalog lists it; once it is gone, nothing can be traced from it and its dependents are reached at model level.
5. **Cross into Airflow** through the `orchestrates` edges, then along `task_depends_on` to the tasks that run after. Group the results by DAG, and take owners from `meta.owner` or `group`, and for a task from `owner=` or `default_args`. Heuristic links are shown by default and labelled, with why: most correct links are heuristic (section 6.2), so hiding them would hide most of the real ones. A Cosmos DAG or group is one row, with the task ids derived for what it runs. Every unknown from the DAG files is listed in every review, because a task whose selector cannot be read may run any node; a task whose command cannot be read and does not mention dbt is only counted, or one line each would bury the rest. When DAG files were not read, the review says why (none found, still being read, or the reader failed) rather than that no task is impacted. A changed DAG file lists its DAG and tasks, as step 2 says (LP-o59).
6. **List what loads a changed source** under **Upstream** (LP-b1i). These are the tasks with a `loads` edge into the source, or into the table it reads, grouped by tool. Each row keeps its evidence's confidence, says what it loads, and has its owner in its own column; these owners are not added to **Owners**, which lists who to ask about what the change breaks. What a loader waits for is not listed. A task that runs downstream of the change and also loads tables says what it loads, but only on a path that reaches it through what it reads (LP-5d3). When a source changed and nothing loads it, the section says so.
7. **Emit a structured result** as JSON, rendered as Markdown. A headless CLI entry point (`lineagepilot review`) produces the identical output for CI.

The output is deterministic: the same inputs always give the same review, with stable sorting and IDs, so reviews can be compared across pull requests. It holds nothing about the machine or the time: paths are relative to the project, as the graph writes them, so a file beside it in the workspace starts with `../`; and the language server adds where to open each node as a separate field (`locations`), left out of `lineagepilot review --json` and the Markdown. An end-to-end test compares the panel's response with the command's output on the same repository, Markdown and JSON, and a golden file pins the text.

**Markdown is untrusted output.** Names, paths and reasons come from the workspace, and the text is pasted where other people read it and where GitHub renders it. So workspace text only reaches the page as a code span (in which nothing renders, and `@team` mentions nobody) or with its punctuation escaped and any mention broken up; control and bidirectional characters are removed. sqlglot's error messages carried terminal escape codes, which are stripped where they are made. A long list is cut, with a count, to stay under GitHub's limit of 65,536 characters on a comment. Hypothesis tests that any name keeps the tables and the structure intact.

---

## 9. Protocols

### Language server ↔ extension

Standard LSP, plus versioned custom requests. The client lists the `lineage/*` protocol versions it speaks in `initializationOptions.protocolVersions`; the server picks the newest it also speaks and returns it in `capabilities.experimental.lineagePilot.protocolVersion`, or null, in which case every `lineage/*` request fails with `ProtocolMismatch` while the standard features keep working (task 2.3).

| Method | Parameters | Returns |
|---|---|---|
| `lineage/status` | none | State, node and edge counts, artifact versions and ages, staleness, unresolved count |
| `lineage/graph` | `root` (node or column), `direction` (`upstream`, `downstream` or `both`), `depth` (1–10), `granularity`, optional `maxNodes` (at most 5,000) | Nodes with navigation targets, edges with evidence, unknowns, `truncated` |
| `lineage/impact` | `targets[]` (1–200), optional `maxDepth` | Impacted nodes with confidence and columns, counts, unknowns, the column-lineage stage |
| `lineage/export` | `format`, optional `root`, `direction`, `depth` | File name and text content |
| `lineage/nodesForFile` | `uri` | The nodes a file defines or documents (tree view, "Analyze impact of current model") |
| `lineage/node` | `id` (node or column) | The node, its columns (type, description, PII, test count) and its direct upstream and downstream counts (the graph's details panel and column picker; Phase 3) |
| `lineage/refresh` | none | Status |
| `lineage/indexUpdated` (notification) | Status | none |
| `lineage/reviewChanges` | `changedFiles[]` (at most 20,000: `uri`, `status`, `previousUri`), `baseline` (`ref`, `commit`, `manifestPath`) | A review result (section 8), and where to open each node |
| `lineage/pipelines` | `nodes` (at most 200, or null for all), optional `tools` | Each reader's status, and the pipelines and tasks that run or load them, each with how, confidence, notes and where to open it |
| `lineage/consumers` | `nodes` (1–200) | Each reader's status, and the consumers that read them, with the columns each reads |
| `lineage/airflow` | `nodes` (at most 200, or null for all) | Protocol 2 only. The DAGs and tasks touching them, each with how, confidence, notes and where to open it, the unknowns, and what the scan read |

Errors carry the protocol's codes: `NotReady` (-32001, no graph is loaded, with the reason), `UnknownNode` (-32002, the graph has no such ID, perhaps after a re-index) and `ProtocolMismatch` (-32003); malformed params get the standard `InvalidParams`.

`protocol/lineage-protocol.schema.json` is the single source. `protocol/generate.py` writes zod schemas for the extension and dataclass validators for the server from it, and CI fails if either is out of date. Each side validates everything it receives, and both are tested against the same contract examples (`protocol/examples.json`). Free text from the workspace is cut to 4,000 characters by the server. The schema is protocol 3, which the extension speaks; the server also speaks protocol 2, for one version (LP-jsw). A shipped protocol is frozen: `protocol/v2/` keeps protocol 2's schema as 0.5.1 shipped it, and the generator carries its definitions into the server; `protocol/v3/` keeps protocol 3's as 0.6.0 ships it, so a change to anything but a description is protocol 4. The server builds every answer in protocol 3. For a protocol 2 client it adds back protocol 2's `airflow` fields, then fits the answer to protocol 2's definitions: a key protocol 2 does not have goes, and so does a list item that needs a value protocol 2 does not have, such as a new origin. An answer with nothing left to send fails with `ProtocolMismatch`. No server speaks protocol 1 since protocol 3: a client that offers only protocol 1 is told to update, and `protocol/v1/` keeps its schema as a record. A test holds the core's enums to the schema's closed lists. The schema's only values the core does not write are reserved for the readers of Phase 11: the origins `dlt_static`, `meltano`, `openlineage` and `export`. The core has the confidence `observed` since LP-sn4, though no reader gives it yet. Since the client's validators are strict, a change to anything but a description is a new protocol (LP-qs3), and protocol 3 is frozen when it ships.

Every request carries a `params` object, even an empty one. Spike S1 found that vscode-languageclient omits `params` when none are given, and pygls 2.1 then fails to decode the request and never replies, so the call hangs. The server's decoder now treats a missing `params` as null, so such a request is answered with `InvalidParams` instead of hanging.

### Webview ↔ extension

`postMessage` with a typed, zod-validated message union (`extension/src/webviewMessages.ts`); each side validates everything it receives and drops what does not match. The webview never talks to the language server directly:

| From the webview | The extension |
|---|---|
| `ready` | Answers `init`: the project, the focus asked for (if any), the saved view settings and the index generation |
| `graph`, `impact`, `node` (with a request ID) | Forwards `lineage/graph`, `lineage/impact` or `lineage/node` and answers `graphResult`, `impactResult` or `nodeResult`, or `error` with the protocol's code |
| `openFile` (`location`, `preserveFocus`) | Opens the file at the location's range, in an editor group other than the graph's. A click sends `preserveFocus`: the file is previewed and the keyboard stays in the graph. Only `file:` URIs inside the workspace folder: a DAG file is often beside the project |
| `saveSettings` | Keeps the view settings (global state) |

The extension also sends `focus` (show another node; one panel per project) and `indexUpdated` (re-indexed: the view reloads).

The Change Impact Review has its own page and its own messages (`extension/src/reviewMessages.ts`), validated the same way:

| From the webview | The extension |
|---|---|
| `ready` | Answers `init` (the project, whether the workspace is trusted), then the last review, or runs one |
| `refresh`, `pickBase` | Reviews again; shows a quick pick of branches and tags and remembers the choice per project |
| `copyMarkdown` | Copies the text the server rendered. The message carries no text, so a page cannot put anything else on the clipboard |
| `openFile` (`location`) | As for the graph: only `file:` URIs inside the workspace folder, in another editor group |
| `showInGraph` (`id`) | Runs **Show Lineage Graph** on that node |
| `runCompile`, `manageTrust` | Runs **Refresh dbt Artifacts** with `compile`, the guarded command, refused in Restricted Mode; opens VS Code's trust editor |

The extension sends `reviewStarted`, then `reviewResult` or `reviewFailed` (with the kind of problem, such as `restricted` or `no_base`, and words for it), and `copied`.

Unless a panel retains its context, which costs memory, VS Code destroys a hidden webview's page and builds it again when it is shown. So the webview keeps its focus, depth and direction in VS Code's webview state (`setState`) and restores them, validated, when its page is rebuilt; and the panel treats a hidden page as not ready, holding a focus asked for meanwhile until the new page's `init`.

---

## 10. Security model

**Threat model**: the main untrusted input is **the workspace itself**. A cloned repository can contain a crafted manifest, SQL, DAG files, rule packs and `.vscode/settings.json`. The hosted server's network attack surface disappears with this design; the workspace becomes the attack surface instead.

| Control | Design |
|---|---|
| Workspace Trust | `capabilities.untrustedWorkspaces.supported = "limited"`. Restricted mode only reads and parses artifacts: no dbt execution, built-in rules only. The interpreter and dbt-executable settings are listed in `restrictedConfigurations`. |
| Workspace interpreters | A cloned repository can commit a `.venv`, and the Python extension may select it. In an untrusted workspace, the extension never runs an interpreter inside a workspace folder, not even to probe its version. It checks the candidate path before probing and the resolved `sys.executable` after. |
| Setting scopes | Interpreter path, dbt executable and any future connection URL are **`machine`-scoped**, so workspace settings cannot set them. This closes the class of the server's Airflow `base_url` credential exfiltration (DCS-99m), where whoever chose the URL received the credential. The baseline manifest path is `resource`-scoped, because a team may keep one in the repository, and listed in `restrictedConfigurations`, so an untrusted workspace cannot choose it. The server trace (`lineagePilot.trace.server`) is `machine`-scoped too, so a workspace cannot turn on the verbose log that the bug report form asks users to paste. |
| Git | The extension only reads, through `vscode.git`, which VS Code turns off in Restricted Mode: the review then says it cannot tell what changed. `lineagepilot review` runs read-only git commands with arguments, never a shell. A `git` found inside the project is refused, and a ref cannot be taken for an option. Nothing in the repository's `.git` can make these commands run a program: `core.fsmonitor`, hooks (`git diff` writes the index, which runs `post-index-change`), every configured filter driver, external diff, textconv and the pager are off, a submodule's work tree is not opened, and the objects a partial clone lacks are not fetched (LP-SEC-07). A `.git` folder that arrived with the files, from an archive or a shared folder (a clone never copies one), is still unsafe to run git in: other git commands, and other tools that run git, can run what it names. To check a changed file against the manifest the review reads it only if it is a regular file inside the project and under 5 MB: a repository can hold a symlink to `/dev/zero`, which reports size 0 and never ends. |
| Secrets (post-MVP connectors) | Held only in VS Code SecretStorage, never in settings or environment variables. Each secret is bound to the host it was entered for. |
| Network | No listener, stdio only. No outbound network in the MVP. There is no telemetry (decision D-7). If it is ever added, it must respect `vscode.env.isTelemetryEnabled`. The closed beta's opt-in usage counts, which stayed on the user's machine, were removed at the first public release (0.2.0); on activation the extension deletes any it had stored. |
| Code execution | DAG files are analysed with the AST only; user Python is never imported. Every integration test configuration, Restricted Mode included, has a DAG file that leaves a marker if it is ever imported or run. dbt runs only on an explicit user command in a trusted workspace. |
| DAG files | Read as bytes, regular files inside the workspace only, under 2 MB. Strings and lists a file builds are capped, each file has a budget of evaluation steps, format strings cannot reach attributes or allocate memory, and no more than 5,000 files are read, nor more than 64 MB of them with the modules they import and the SQL files they name: each file past that is `limit`. Telling which Python files are DAGs reads at most 256 MB, and the scan says how many it left unchecked. A module is imported only from inside the workspace, as syntax. The scan runs in a child process with a time limit. Nothing about the machine reaches its result, and nothing from a file is echoed into it: an `.airflowignore` line that cannot be used is reported by its number. |
| Paths from the workspace | A path written in a DAG file, an annotation file, `dbt_project.yml` or the manifest, or met as a symlink, is followed only while it stays inside the workspace (for a dbt node, the project). It is checked as a string before any filesystem call, then each symlink's target is read and checked before it is followed, so nothing outside is ever passed to `stat` or `open`: on Windows a `stat` of `//host/share` can open an SMB connection and send the user's credentials. The DAG folder setting is a relative pattern of bounded length and wildcards, matched one path component at a time with `fnmatch`. `lineagePilot.openNode`, like the webviews' `openFile`, opens only `file:` URIs inside a workspace folder. |
| Untrusted YAML | Every YAML file is parsed through one module, `safe_yaml`: `dbt_project.yml`, properties files, annotation files, rule packs, and the files of the Dagster, Databricks, GitHub Actions, Looker, Lightdash and Meltano readers. It has a budget on alias expansion and on nesting depth, which a "billion laughs" file or deep nesting exceeds. The alias budget is 1,000,000 nodes and 32 MiB of text, each use of an alias counted in full. Either is reported as a YAML error, as is a scalar its tag or form cannot be, such as the date `2020-99-99` (12.3). A value from such a file is cut short before it is put in a message. |
| Resource limits | Manifest size cap (configurable). Parsing runs in a worker with a per-statement time budget for sqlglot. Each child process (the index, each reader's scan, the baseline) has a memory limit of 16 times the artifact cap the user sets, at least 4 GB and at most three quarters of the machine's memory: `RLIMIT_AS` on Linux, and on every platform the process that started it watching its memory and stopping it past the limit, the only limit on macOS and Windows (a Job Object made killed children hang the server's tests on Windows CI). A reading that fails does not end the watch: it reads again while the child runs, and logs a warning after three failures in a row (LP-q9h). At most three readers' child processes run at once, beside the indexer's (LP-aua). They decode each manifest once, through a view of it the first one writes under an operating-system lock, and a scan kept between starts is taken without a child (LP-dbg). The CLI's `review` and `impact` read each reader's files in the same child, with the same time and memory limits, three at a time, so the CI Action does not parse a pull request's files in its own process (LP-id8). Its `airflow` command, which prints the DAG scan as it is, still reads in its own process. The server reads a reader's scan of at most 128 MB. Column lineage computed on demand is traced on a thread of its own, one model at a time, and a request waits for it only within its 250 ms budget. Rule-pack and `.airflowignore` regexes are at most 200 characters and are matched only against text of at most 512. A pattern is refused if its backtracking could grow faster than that text: a repeat or alternatives inside a repeat (atomic groups and possessive repeats included), two repeats or alternatives in a row that can take the same text, alternatives that can match the same text, or a backreference. Python's `re` cannot be interrupted and re2 cannot be bundled, so this bounds each match before it starts, at a few milliseconds; a pattern whose match ever takes over 50 ms is also switched off. This closes the ReDoS class (DCS-61r, LP-SEC-06). |
| Webview | CSP of `default-src 'none'; script-src 'nonce-…'; style-src ${webview.cspSource} 'unsafe-inline'; img-src ${webview.cspSource} data:`, with a fresh nonce for each page. `localResourceRoots` is limited to the bundled webview build. No remote resources. React rendering only, no `innerHTML`. zod runs `jitless` in the webview: otherwise it probes for `eval` with `new Function`, which the CSP reports as a violation. Every message is validated both ways; `openFile` opens only `file:` URIs inside the workspace folder. The review's page copies nothing itself: the extension copies the server's text. |
| Exporters | Escaping for each format is fixed **before** export ships: Cypher uses parameters or JSON escaping; XML escapes every field; DOT uses quoted, escaped IDs; Mermaid uses generated IDs; CSV neutralises leading formula characters. This closes LP-auw, LP-aml and LP-l1s. |
| Supply chain | `package-lock.json` and `uv.lock` with hashes; bundled libraries installed with `--require-hashes`; the released VSIX built without npm install scripts, apart from esbuild's; in CI, `npm audit` (what ships, and the tools that build, publish and test it), `pip-audit`, and gitleaks over the whole git history; a reproducible VSIX, whose build provenance is attested once the repository is public; the publisher account protected with 2FA; publishing only from CI. |
| Carry-over | **The leaked Snowflake key must still be rotated (DCS-hov).** Pivoting does not retract a key that is already public. |

### The review of every reader before 1.0 (12.3)

The audit before 0.2.0 (LP-SEC-01 to 07) saw one reader. Before 1.0, each of the twelve readers, and the code they share, was reviewed against the classes above (LP-257.3). Those are paths and links outside the workspace, code running, time or memory without bound, and patterns that backtrack. Each finding was checked by hand, then fixed and tested. None was left filed. The changelog lists them reader by reader, and PRs #261, #262, #264, #265 and #266 list each with what it did before. What they changed holds for any reader:

- **Paths.** A path a reader takes from a file is checked with `resolve_inside` before any filesystem call, as the paths row says. The review found that rule broken in the dlt, Airflow, Databricks and GitHub Actions readers: `lexists`, `isdir` or a walk reached a path, or a link, before it was checked.
- **Templates.** `{{ }}`, `{% %}`, `{# #}`, `${{ }}`, `config(` and `tags=[` are found in one pass with `str.find`. The lazy patterns they replace took time quadratic in a run of openings with no closing: 5 s for 140 KB of `config(`. Each scan agrees with its old pattern on 200,000 random texts.
- **Strings a file builds.** An f-string, `.format()`, `%` or `.join()` the evaluator runs, a Meltano or Databricks variable, and a Power BI `&` are measured before they are built. Past their cap each is an unknown. A string or a list that a file only writes, too long to keep, is an unknown too.
- **Nesting.** Each walk of what a file nests has a depth limit, or is a loop. The standard library's `RecursionError`, from JSON nested 100,000 deep for one, is the parser's own error: `_json.TooDeep`, or `YAMLTooDeep`.
- **Values of another type.** A manifest section or field of another type than dbt writes is read as empty or missing. A YAML scalar its tag or form cannot be, such as the date `2020-99-99`, is a YAML error. Before, each raised an error the readers did not catch.
- **One item of many.** The Dagster, Databricks and GitHub Actions readers make a problem of a job, workflow, file or selection they fail on, and read the rest. Before, one crafted item took out all their lineage.
- **Files.** A JSON file is opened without blocking, and read only if it is then a regular file. A FIFO put where a manifest was checked no longer stalls the read. The stand-in manifest reads at most 64 MB of a project's files.
- **Text kept.** An unknown's subject, reference and reason are cut to 4,000 characters where it is made, as the views already cut them, so a snapshot does not keep a file's text whole.
- **Tests.** Each parser has a Hypothesis test that any input is read or refused with the parser's own error, never another. Each linear rewrite is checked against the pattern it replaced. A probe reproduced each finding before it was fixed, and a test of it came with the fix.

---

## 11. Performance budgets

Spike S2 measured these on 1 November 2026, on an Apple M4 Max with native arm64 CPython. Each "measured" cell shows the worst of Python 3.10 and 3.13. "Fixed" means the parser with its per-column lineage loop replaced by a dictionary lookup (beads LP-58r.2).

| Operation | Budget | Measured, 5,000 models |
|---|---|---|
| Cold index, 2,000-model manifest | ≤ 5 s | 3.07 s as-is; 0.89 s fixed |
| Cold index, 5,000 models (reference) | none set | 16.5 s as-is (misses even the 2,000-model budget); 2.16 s fixed |
| Warm start from snapshot | ≤ 1 s | 0.18 s from JSON; SQLite is slower (0.22 s). 0.53–0.56 s in `lineagepilot_core` for the full graph with column lineage, a 64 MB snapshot (task 1.8) |
| CodeLens and hover | ≤ 100 ms p95 | under 0.01 ms (lookup only) |
| Model-level impact | ≤ 300 ms | 0.38 ms; 3–5 ms from the source with the largest closure (651 nodes) in `lineagepilot_core`, and 16–25 ms for all 14 columns of that source at column level (task 1.4) |
| Column lineage for one model | ≤ 2 s | ≤ 0.35 s with `sqlglot.lineage` (section 6.1); 3 ms median in `lineagepilot_core` (task 1.9) |
| Graph webview | 500 nodes stay interactive | Layout (dagre) 85 ms for 500 nodes and 960 edges. Search, selection and the arrow keys do not lay the graph out again. In Chrome: every interaction answers within 86 ms, and zooming holds 57–59 fps on a 60 Hz display (below) |
| Language server memory, 5,000 models | ≤ 500 MB RSS | 106 MB for a server that loads the snapshot. The indexer peaks at 0.66–1.06 GB in a separate child process. With column lineage in the graph (127,000 columns, 97,000 `derives` edges) a warm start peaks at 387–405 MB (task 1.8). |

**Column lineage for every model is too slow for the cold index**: 8.2 s at 2,000 models and 20.5 s at 5,000 on Python 3.13, 28.6 s at 5,000 on 3.10 (task 1.9, including adding the edges). So the indexer publishes the model-level graph first and adds column lineage after it, model by model; a query that needs a model's columns before then computes that model on demand.

**The server freezes its heap once the graph is loaded** (`gc.collect(); gc.freeze()`). Without that, Python 3.10's full garbage collections over a 5,000-model graph paused impact queries for 200–285 ms, near the 300 ms budget; with it the worst query took 4.4 ms (task 1.4).

**The language server, end to end** (tasks 2.1–2.3, `packages/lsp/scripts/server_budgets.py`, 5,000 models, Python 3.13, 2 November 2026):

| Measure | Cold (empty cache) | Warm (cached snapshot) |
|---|---|---|
| Lineage ready (process start to status "ready") | 3.7 s (model level) | 0.86 s |
| Column lineage complete | 26.7 s | 0.86 s |
| Diagnostics published (25,856 in 218 files) | 4.8 s | 1.5 s |
| CodeLens p95 | 0.64 ms | 0.65 ms |
| Impact, worst of 20 sources | 0.5 ms | 0.4 ms |
| Server memory | 576 MB | 482 MB |

To meet the warm-start budget, the server loads a current snapshot itself instead of starting the indexer (which would load it only to find it current), and says "ready" before running the rules, which follow within half a second. The graph being replaced is collected before the next one loads. After a cold index the server still stays about 95 MB above a warm start, because Python keeps memory it has used: 15% over the 500 MB budget at 5,000 models, until the server restarts (beads LP-dtt; fixed by snapshot format 3, below the DAG scan's table).

So **indexing runs in a child process**, never on the server's event loop: an `await`ed parse stalls the loop for about 2 s at 5,000 models, and a thread still leaves stalls of 100–520 ms. The server loads the indexer's snapshot. The indexer is stopped past its memory limit, and past 10 minutes, or 2 s a megabyte of the manifest and catalog when that is longer (LP-16z). dbt itself takes 40–54 s (Core) or about 12 s (Fusion) to parse 5,000 models, so "Refresh dbt artifacts" runs asynchronously, with progress.

**The Change Impact Review** (Phase 4, `packages/lsp/scripts/server_budgets.py`, a 5,000-model project built with dbt 1.12, Python 3.13, an Apple M4, 5 November 2026). No budget was set for a review; these show it fits inside the 300 ms set for impact. Each review here finds no column changed, so it makes one model-level traversal; a changed column adds the column traversal measured above (16–25 ms for all 14 columns of the largest source).

| Measure | Result |
|---|---|
| A review of 1, 10 and 100 changed models | 1.6, 3.0 and 41.5 ms |
| The same 10 against a baseline manifest, first time (132 MB, read in a child process) | 2.5 s |
| Again, with the manifest and the changed nodes unchanged | 3.1 ms |
| What `output_columns` holds in a loaded graph (96,103 names, 7,256 unique) | 1.2 MB; the snapshot grows from 61.1 to 62.6 MB |
| Warm start, before and after adding it | 0.79 and 0.81 s (budget 1 s) |
| Peak server memory, on Linux (`VmHWM`), running those reviews | 375 MB cold, 372 MB warm; before Phase 4, with no reviews, 363 and 360 MB (budget 500 MB) |

**The DAG scan** (Phase 5, `packages/lsp/scripts/server_budgets.py`, the same 5,000-model project, Python 3.13, 6 November 2026). Deliberately heavy: 51 DAG files, 2,000 shell tasks each with its own selector, and a Cosmos DAG over every model, which gives 6,437 links. (All 6,437 came from the shell tasks, it turned out on 10 December: the Cosmos DAG matched no project, and linked nothing. See "All six readers on" below.) Linux is the project's container on an Apple M4; memory there is `VmHWM`, as for Phase 4.

| Measure | macOS | Linux |
|---|---|---|
| Lineage ready, warm | 0.86 s | 1.18 s |
| The scan linked, warm, from process start | 2.1 s | 2.8 s |
| The scan linked, cold, from process start | 5.1 s | 6.6 s |
| CodeLens p95 | 0.9 ms | 1.3 ms |
| Impact, worst of 20 sources | 0.7 ms | 1.4 ms |
| A review of 1 and of 100 changed models | 1.3 and 92 ms | 1.2 and 112 ms |
| Peak server memory, cold and warm (budget 500 MB) | 608 and 511 MB | 379 and 374 MB |

On Linux, the scan adds about 4 MB to Phase 4's 375 and 372 MB. macOS reads higher throughout, as it did before Phase 5 (576 and 482 MB in the table above), and was over the budget here, until snapshot format 3 (below). A review of 100 models takes about twice as long as in Phase 4, because each now also walks the tasks, and stays inside the 300 ms set for impact.

**The measurement found two faults, both fixed before the freeze.** The first scan took about 60 s, half its time limit, because each selector walked all 15,000 nodes twice: names without a wildcard now come from an index, and each method's answer is kept per manifest, on the same answers (44 of 44 against real dbt). And the server kept the scan after linking it, about 30 MB: it now lets go once the full graph of a manifest is linked.

**The server's memory is within budget on macOS too** (LP-dtt, the Entry phase's task E.5, 16 November 2026, the same heavy measurement on an Apple M4 Max with Python 3.13). What Python kept was not the graph: loading a snapshot decoded the whole 66 MB file into a 315 MB tree before the graph existed, and the server kept that peak, so the graph cost 372 MB of memory for 205 MB of objects. Snapshot format 3 writes JSON lines, a header and then batches of 1,000 records, and the server decodes a batch at a time.

| Measure, 5,000 models, macOS | Format 2 | Format 3 |
|---|---|---|
| Server memory, cold and warm (budget 500 MB) | 608 and 511 MB | 388–392 and 384 MB |
| Lineage ready, warm (budget 1 s) | 0.87 s | 0.90–0.91 s |
| Column lineage complete, cold | 26.6 s | 26.5–26.7 s |
| A review of 100 changed models | 130 ms | 128–134 ms |

**Every reader on** (Phase 7, task 7.10, `packages/lsp/scripts/server_budgets.py`, 18 November 2026). The same kind of 5,000-model project, rebuilt with spike S2's generator and dbt 1.12.6, on an Apple M4 with Python 3.14. Each reader gets a heavy workload of its own:

- Airflow, as in Phase 5: 51 DAG files, 2,000 shell tasks and a Cosmos DAG over every model, which gives 6,437 links (from the shell tasks alone, as above).
- The dbt semantic layer: a semantic model on 1,207 of the 1,251 marts, 3,751 metrics (one on each mart filtered on a dimension computed by an expression), 121 saved queries. That is 8,999 fields and 13,603 column-level reads, written in 13 YAML files, 2.1 MB in all. The graph grows from 13,056 nodes to 20,186.

Three runs with every reader on, and one with none (memory on macOS is the current RSS, not the peak):

| Measure | Every reader on | No reader | Budget |
|---|---|---|---|
| Lineage ready, warm | 0.94–0.95 s | 0.84 s | 1 s |
| Lineage ready, cold | 3.55–3.65 s | 3.13 s | none at 5,000 models |
| The Airflow scan linked, warm and cold | 2.2 s and 4.8–4.9 s | | |
| The semantic layer read from the manifest, and linked (in one process) | 24 ms and 210–219 ms | | |
| CodeLens p95, on model files | 1.2–1.3 ms | 0.6 ms | 100 ms |
| CodeLens on a semantic YAML file, about 400 entries | 23–28 ms | | 100 ms |
| Impact, worst of 20 sources | 1.1–1.2 ms | 0.6 ms | 300 ms |
| A review of 100 changed models | 250–258 ms | 50–51 ms | 300 ms |
| A review of 100 changed marts | 45–54 ms | 17–22 ms | |
| Server memory | 374–443 MB | 353–356 MB | 500 MB |

Every budget holds, the review of 100 models with the least room: 85% of its 300 ms. About 90 ms of it is the core's review of nearly 4,000 impacted rows, about 90 ms is reading the semantic YAML's entries the first time a node in them is placed, and the rest is sending a 4.7 MB answer to the client. The readers add about 0.1 s to the warm start: 7,000 more nodes in the snapshot.

**The measurement found two faults, both fixed before the numbers above.**

- *Placing thousands of rows.* A review places every row it lists, so the panel can open it: nearly 4,000 here. Each was checked from the project's root with about 10 `lstat` calls, 247 ms in all. A request now places its nodes in one batch (`Locator.batch`): each folder is checked once, then each file with one `lstat`, and nothing is kept after the request.
- *Positions in large YAML files.* PyYAML's composer is pure Python in the extension, and read the semantic layer's 2.1 MB of YAML in 1.4 s, on the first request that placed a semantic node and on each CodeLens request on such a file. `block_yaml.py` reads dbt's plain block YAML a line at a time, in 89 ms. It hands PyYAML anything else it does not read, and gives exactly PyYAML's positions (a differential test on 600 generated files).

Before the fixes, a review of 100 models took 425–442 ms; with the semantic YAML written out as a project would have it, 1.2 s.

**After merging the Entry phase** (18 November 2026). The numbers above are from the private line before the merge, which wrote a snapshot as one JSON document, as format 2 did. The merge brought in LP-dtt's batched snapshots and E.1–E.3's scanner fixes. The harness was run on the trees before and after the merge, alternating, twice each, on the same machine:

| Measure, every reader on | Before the merge | After the merge | Budget |
|---|---|---|---|
| Lineage ready, warm | 0.94 s | 0.94 s | 1 s |
| A review of 100 changed models | 252–261 ms | 231–251 ms | 300 ms |
| Server memory | 423–443 MB | 331–416 MB | 500 MB |
| The Airflow scan linked, warm | 2.2 s | 2.2–2.4 s | |

The merge slows nothing that has a budget, and it brings LP-dtt's memory saving to the larger graph. The warm start has 6% of room, and a busy machine takes it. Four earlier runs of the merged tree were made while other work was running. They took 0.98–1.04 s for the warm start and 245–306 ms for a cold review of 100 models, and one of them missed both budgets. So a missed budget is checked by running both trees again, alternating, on an idle machine, before it is taken for a regression.

**All six readers on** (LP-rpj, the window's task W.3, `packages/lsp/scripts/server_budgets.py`, 10 December 2026). The same kind of 5,000-model project, rebuilt with spike S2's generator and dbt 1.12, on an Apple M4 with Python 3.14.2. The harness now gives each reader of the server its workload's folder as its paths setting, and a reader that is not chosen none, so `--readers none` turns every reader off. It times each reader until it has linked, and asks for CodeLens and impact one after the other from "ready" until every reader has linked. Memory is now the server's own peak (`ru_maxrss`), on macOS as on Linux; the macOS tables above give the current RSS. Each reader has a heavy workload, and each reads it whole: every reader links, with no unknowns.

- **Airflow** as in Phase 5, its Cosmos DAG now linked: 11,440 links.
- **The semantic layer** as in Phase 7.
- **Dagster:** 10 code locations, each a dbt asset definition over a tenth of the model folders, 200 jobs that each select a model and what is downstream of it, each on a schedule, and an asset that reads each of its marts. 9,864 links.
- **Looker:** a view on each of the 1,250 marts, with 22,989 dimensions and measures on its numbers; an explore on each, joining the next mart; 100 dashboards of 10 elements. 7,250 links.
- **Lightdash:** the 1,250 marts as tables, through the manifest's `meta`, with 4,861 metrics and a join each; 2,000 charts and 200 dashboards as code. 24,773 links.
- **Power BI:** 10 projects, each a TMDL semantic model over a tenth of the marts that renames a column, and a report of 20 pages of 10 visuals. 5,250 links.

The graph grows from 13,056 nodes to 32,965. Three runs with every reader on, and one with none:

| Measure | Every reader on | No reader | Budget |
|---|---|---|---|
| Lineage ready, warm | 0.94–0.97 s | 0.88 s | 1 s |
| Lineage ready, cold | 3.60–3.71 s | 3.40 s | none at 5,000 models |
| Every reader linked, warm and cold | 5.25–5.39 s and 8.46–8.64 s | | |
| Each reader linked, cold: Airflow, Dagster, Looker, Lightdash, Power BI | 6.1–6.9, 8.5–8.6, 6.9–7.0, 6.3–6.5 and 6.6–6.8 s | | |
| Requests answered from "ready" until every reader has linked | 618–1,010 | 1 | |
| CodeLens p95 in that time | 0.93–1.04 ms | | 100 ms |
| CodeLens, the worst in that time: the first request after "ready" | 1.97–2.29 s | 2.15–2.26 s | |
| **Impact, the worst in that time** | **615–1,183 ms** | 172–212 ms | 300 ms |
| CodeLens p95, on model files, after | 3.3–6.0 ms | 0.6 ms | 100 ms |
| CodeLens on the semantic YAML, 13 files and 5,079 lenses, the worst file | 23–29 ms | | 100 ms |
| Impact, worst of 20 sources | 2.8–3.1 ms | 0.6 ms | 300 ms |
| A review of 1 and of 10 changed models | 3.8–4.0 ms and 10–41 ms | 2.2–2.6 ms and 4–5 ms | |
| **A review of 100 changed models** | **530–548 ms** | 60–63 ms | 300 ms |
| A review of 100 changed marts | 101–114 ms | 22–30 ms | |
| **Server memory at its peak** | **668–687 MB** | 376–381 MB | 500 MB |

The warm start holds, with 3–6% of room, as before. Dagster links last: reading its 10 locations takes 3.2–3.6 s in one process. It has no budget of its own, and these times are its reference, as the DAG scan's are for Airflow.

**Three budgets are missed, and a fourth stall shows in the worst case. Each is reported to the owner, as W.3 requires (LP-qji, LP-6ny, LP-8as and LP-uf9):**

- *Impact while the readers link* (LP-qji). The server links each reader's scan on its event loop (`apply_scan`), so a request waits until a link is done. In one process at this size, Lightdash's link takes 0.51 s, and Looker's and Power BI's 0.17 s each. Lightdash's includes parsing SQL with sqlglot, which LP-1l6 (G3) has since moved to its child process. The scan's JSON is decoded in a thread, but the decoding holds the GIL.
- *A review of 100 changed models* (LP-6ny). It takes about twice as long as with only Airflow and the semantic layer: one run of today's code with those two, on 18 November's workload (its Cosmos DAG linking nothing), gave 249–254 ms, as then, so nothing has slowed since. The Cosmos DAG and the four new readers add rows: every model now has a Cosmos task and a Dagster asset downstream, many have Dagster jobs, and every mart has a Looker view, a Lightdash table and a Power BI table, each with its dashboards, charts and visuals. A profile of an earlier run put more of the time into placing rows in their files than into the core's review.
- *Memory* (LP-8as). With those two readers the peak was 444–458 MB, and with none 376–381 MB. With all six, the peak is already 550–581 MB once every reader has linked, before any request; the reviews and lenses after add about 100–130 MB.
- *The first request after "ready"* (LP-uf9), with or without readers. The server says "ready" and then evaluates the rules and places their 25,856 diagnostics on its event loop in one go, which takes about 2 s at 5,000 models; the code's comment says 0.4 s. CodeLens's p95 hides it among a thousand requests. With no reader, the one request asked for is that one.

**The rules no longer hold the server after "ready"** (LP-uf9, 10 December 2026). The work that follows a graph runs a slice of about 10 ms at a time, and requests are answered between slices:
1. the PII index, which a CodeLens no longer waits for: a lens shows "PII" once the index is built, just as it says while a reader is still reading;
2. the rules' evaluation;
3. placing their diagnostics. Each file is now placed once, not once for each finding: 0.1 s of work at 5,000 models, against 0.73 s;
4. sending the diagnostics.

The same harness, three runs with every reader on and one with none:

| Measure | Every reader on | No reader | Before, every reader on and none |
|---|---|---|---|
| CodeLens, the worst from "ready" until every reader has linked | 386–627 ms | 261–306 ms | 1.97–2.29 s and 2.15–2.26 s |
| Impact, the worst in that time | 331–651 ms | 101–119 ms | 615–1,183 ms and 172–212 ms |
| Requests answered in that time | 1,312–1,572 | 2 | 618–1,010 and 1 |
| The last diagnostics sent, warm and cold | 2.16–2.21 s and 4.87–5.54 s | 1.79 s and 4.10 s | 2.70–2.74 s and 5.57–5.75 s; 2.92 s and 5.45 s |
| Lineage ready, warm | 0.95–0.96 s | 0.86 s | 0.94–0.97 s and 0.88 s |

The other measures are as before.

What still holds a request is the readers' links (LP-qji). Even with no files to read, Lightdash's link takes about 160 ms: it goes through every model's `meta` for the tables dbt declares. Each reader's status update takes 5–22 ms, mostly counting all 112,493 edges by kind, which the status does not use. With no reader's files, readers finishing together held the loop for 217–299 ms. So LP-qji now carries CodeLens's target too: within 100 ms from "ready" until every reader has linked, with every reader on and with none.

**The readers' links no longer hold a request** (LP-qji, 10 December 2026). Three changes, each measured with the same harness:

1. **Each scan is linked a slice at a time, one reader after another**, like the rules. A reader whose scan is still to be linked is still reading, as the status and CodeLens say, and its summary says its files are still being read. A new scan of a reader being linked starts its link again. A graph that is replaced stops the links and keeps the scans for the next graph. The status no longer counts the edges by kind, which took 10 ms each time it was sent. Impact then held, but CodeLens did not: in three runs with every reader on and one with none, its worst was 128–227 ms and 143–155 ms, and impact's 120–198 ms and 170–183 ms.
2. **The rules and the links take turns:** one slice of about 10 ms at each turn of the event loop, however many runs are going (`slices.py`). Before, each run took a slice at each turn. CodeLens's worst was then 121–135 ms and 133–143 ms, in one run each.
3. **The server reads each message from the client whole** (`stdio.py`). pygls read the `Content-Length` line, the `Content-Type` line, the blank line and then the body on a thread, one read at a time. Each read comes back to the event loop, which takes a turn or two, and while work runs each turn holds a slice. A message waited about eight turns, 80–90 ms. Read whole, it waits two. The reader reads no further than the body the header gives the length of, so it never waits for a message the client sends only once this one is answered.

Three runs with every reader on and one with none:

| Measure | Every reader on | No reader | Before (LP-uf9), every reader on and none |
|---|---|---|---|
| CodeLens, the worst from "ready" until every reader has linked | 50–95 ms | 37–46 ms | 386–627 ms and 261–306 ms |
| Impact, the worst in that time | 71–107 ms | 53–57 ms | 331–651 ms and 101–119 ms |
| Requests answered in that time | 1,513–1,826 | 14 | 1,312–1,572 and 2 |
| Every reader linked, warm and cold | 5.01–5.39 s and 8.01–8.55 s | | 5.17–5.23 s and 8.17–8.48 s |
| The last diagnostics sent, warm and cold | 2.34–2.83 s and 5.22–5.66 s | 1.81 s and 4.19 s | 2.16–2.21 s and 4.87–5.54 s; 1.79 s and 4.10 s |
| Lineage ready, warm | 0.91–0.96 s | 0.85 s | 0.95–0.96 s and 0.86 s |

The diagnostics are sent up to 0.6 s later: the rules now share turns with the links. The other measures are as before. Two budgets are still missed: a review of 100 changed models, 527–546 ms (LP-6ny), and peak memory, 675–693 MB (LP-8as).

CodeLens's worst, 95 ms in one cold run, has little room. A trace of the slowest requests shows what they wait for:

- **A scan being decoded.** It is decoded on a thread, but `json.loads` of a scan of 6–9 MB holds the GIL for 26–44 ms, and the event loop waits that long. Decoding a scan a batch at a time (LP-8as, for memory) would also shorten this.
- **Garbage collection.** Collections of the young objects take 5–10 ms.
- **Impact's own time.** The first impact after a link builds the downstream index again: up to 70 ms of its own, within its 300 ms.

**Peak memory with every reader on is within its budget** (LP-8as, 10 December 2026). The peak came once every reader had linked, as the harness exported the whole graph and asked for its reviews: 675–693 MB. Four changes, each measured with the same harness:

1. **A reader's scan is held as the file its child process wrote, and decoded only as it is linked, one scan at a time.** Decoded, a scan takes 4 to 6 times its size, and the readers finish together: on a cold start, the decoded scans took about 130 MB at once. A scan's file is deleted once it is linked on the full graph, when a later scan fails, when the reader's files change and on refresh (LP-ey9).
2. **The graph keeps one copy of what its records share.** At 5,000 models with every reader on: an edge holds its ends' own ID strings, not equal copies, 38 MB; a column holds its node's, 13 MB; nodes and columns without tags, meta, test types, stats or a primary key share one empty list or mapping, which cannot be changed, 64 MB; and columns share a name, a type or a description equal to another's, 23 MB. In one process with tracemalloc, the graph with every reader linked took 343 MB and now takes 234 MB: 134 MB for dbt's own graph, 100 MB for the readers' links. Sharing a column's text costs about 20 ms of a warm start's snapshot load.
3. **A message is written a piece at a time** (`stdio.py`). pygls escaped a message whole, joined its header to it and encoded the whole: a whole graph's export, 19 MB of JSON at this size, took 63 MB more as it was sent, and now takes 23 MB. A long string in a reply's result is escaped a piece at a time, and each piece is written as it is made. The JSON export makes each node and edge a mapping only as it writes it: made all at once, they took 17 MB more while the text was written.
4. **A reply of the server's own is written as it is.** pygls's converter copied a `lineage/*` result whole before writing it, and a review's result is large. This also took about 100 ms from a review of 100 models.

Measured as they were made, in three runs with every reader on: with 1 and the IDs and the empties of 2, the peak was 527–596 MB, and 320–327 MB with no reader; with the rest of 2 and with 3, 483–506 MB; with 4, as below.

Three runs with every reader on and one with none:

| Measure | Every reader on | No reader | Before (LP-qji), every reader on and none |
|---|---|---|---|
| **Server memory at its peak, cold and warm** | **486–489 MB and 433–479 MB** | 284 and 305 MB | 675–693 MB and 385 MB |
| A review of 100 changed models | 431–489 ms | 47–51 ms | 527–546 ms and 57–59 ms |
| CodeLens, the worst from "ready" until every reader has linked | 40–55 ms | 36–40 ms | 50–95 ms and 37–46 ms |
| Impact, the worst in that time | 64–94 ms | 32–64 ms | 71–107 ms and 53–57 ms |
| Every reader linked, warm and cold | 5.17–5.65 s and 8.49–8.95 s | | 5.01–5.39 s and 8.01–8.55 s |
| The last diagnostics sent, warm and cold | 2.24–2.40 s and 5.18–5.53 s | 1.88 s and 4.21 s | 2.34–2.83 s and 5.22–5.66 s; 1.81 s and 4.19 s |
| **Lineage ready, warm** | **0.94–1.00 s** | 0.90 s | 0.91–0.96 s and 0.85 s |

The other measures are as before. Every reader links 0.2–0.5 s later: each scan is decoded in turn as it is linked, where before they were decoded as their readers finished.

Two budgets have little room or none:

- *The warm start* read 1.00 s in one run, the budget. The harness rounds to the hundredth, so it may have been a few milliseconds over (LP-3ck). The sharing in item 2 costs a few tens of milliseconds of it, where before it had 3–6% of room.
- *Memory* has 11–14 MB of room on a cold start, and 21–67 MB warm. A cold start ends larger: the model-level graph and its links come first, and Python keeps the memory they used. In one traced run, the server took 445 MB once every reader had linked on the full graph, against 359 MB warm. The rest of the peak is the export and the review on top. What is left to save: the export's text is copied once more to end it with a line break, 19 MB; a scan decoded a batch at a time (LP-ey9); and the evidence the linkers make, an artifact record and a location for each edge, many equal to another's, 16 MB in all. Phase 10's two readers each add to the peak.

**The warm start has its room back** (LP-3ck, 10 December 2026). Timed stage by stage, a warm start took 0.97–0.98 s: 0.26–0.29 s to import the server, of which lsprotocol's types take 0.10 s; 0.055 s to hash the manifest and catalog, 146 MB here; 0.50 s to load the snapshot; 0.035 s for the first collection after the load, which went through the 730,000 objects it made; and 0.10 s to collect the new graph in full as it was frozen. Two changes:

1. **A new graph is frozen, not collected again.** The graph it replaces is collected as it is released (`release_graph`), and a warm start has none, so nothing is left for the second collection to find. With no graph, what was there is still collected.
2. **A load freezes what it built before the collector runs again** (`indexing.load_frozen`).

Three runs with every reader on and one with none:

| Measure | Every reader on | No reader | Before (LP-8as), every reader on and none |
|---|---|---|---|
| **Lineage ready, warm** | **0.81–0.86 s** | 0.78 s | 0.94–1.00 s and 0.90 s |
| Server memory at its peak, cold and warm | 476–491 MB and 442–466 MB | 291 and 293 MB | 486–489 MB and 433–479 MB; 284 and 305 MB |
| A review of 100 changed models | 423–518 ms | 48 ms | 431–489 ms and 47–51 ms |

The other measures are as before. What is left of a warm start is the imports, the hashes and the load itself.

**A review of 100 changed models is within its budget** (LP-6ny, 10 December 2026). With every reader on, the review's 100 staging models impact 10,191 rows, and its answer is 10.3 MB of JSON. With Phase 7's two readers it was about 4,000 rows and 4.7 MB. Timed in one process, with its YAML already read, the review took 353 ms. In the server, on a quiet machine, its handler took 222–239 ms and writing the answer 39 ms. The harness's client took 36–50 ms more to decode it, as pygls calls Python for each JSON object it reads. A review's first read of the semantic layer's YAML added about 40 ms to the handler. Five changes, each timed in one process, from 353 ms:

1. **The collector waits while a request builds its answer** (`collector_paused`). A review's 10,000 rows made enough objects for Python to collect the young ones over and over, each time going through more of them: about 100 ms. The requests that place many nodes now run with the collector off, and turn it on again after if it was on: graph, impact, Airflow, pipelines, consumers and review. What a request made is then collected once, in 4–6 ms, as the graph is frozen. 253 ms.
2. **Impact's confidences are found in one pass.** A row's confidence is the strongest, over the paths that reach it, of the path's weakest step. It was found by going over every row again until none changed. It is now found as Dijkstra's algorithm finds shortest paths, with the three levels for distances: each step's level is worked out once, and a row is taken again only when a stronger path reaches it. 225 ms.
3. **Rows are made with less work.** A row reached one way takes its origins as they are, and only rows reached more than one way are sorted and merged. Kinds and levels are looked up, not searched for, and an edge with one piece of evidence gives it directly. 210 ms.
4. **A file is found once in a request.** A review places its rows in far fewer files than rows. The locator now finds each file, and writes its URI, once in a request, using strings rather than path objects until the file is found. As before, nothing is kept after the request, so a file that becomes a link is checked afresh. 188–195 ms.
5. **The YAML that places nodes is read ahead.** Sources, exposures and the semantic layer are placed by their entries in YAML. Once a graph's diagnostics are sent, the server reads those files, one at a time, in the slices the rules run in (LP-uf9). It finds each file and reads it in the same slice, as a request does. At this size, that is 37 files in about 80 ms, kept in 1.6 MB until a file changes. A review asked sooner reads the files it needs itself, as before. `block_yaml` also reads them faster: the semantic layer's 13 files, 2.07 MB, in 72 ms against 81.

With 1 to 4, three runs with every reader on gave 304–326 ms; with 5, as below. In every change, the answers of five reviews and two impacts at this size were the same as before, byte for byte.

Three runs with every reader on and one with none:

| Measure | Every reader on | No reader | Before (LP-3ck), every reader on and none |
|---|---|---|---|
| **A review of 100 changed models, cold and warm** | **262–268 ms and 267–273 ms** | 42 ms | 438–518 ms and 423–449 ms; 48 ms |
| A review of 100 changed marts, cold and warm | 76–79 ms and 69–73 ms | 20 ms | 95–101 ms and 86–98 ms; 20 ms |
| A review of 10 changed models, cold | 9–10 ms | 4 ms | 39–41 ms; 4 ms |
| Server memory at its peak, cold and warm | 491–494 MB and 468–476 MB | 297 and 278 MB | 476–491 MB and 442–466 MB; 291 and 293 MB |
| Lineage ready, warm | 0.84–0.89 s | 0.79 s | 0.81–0.86 s and 0.78 s |

The other measures are as before. A review of 100 models has 27–38 ms of room. About 75–90 ms of it is the answer's size: writing it, and the harness's client decoding it.

Memory has 6–9 MB of room on a cold start, against 9–24 MB in LP-3ck's runs. Runs with 1 to 4 and without the read-ahead peaked at 488–493 MB, so the 1.6 MB read ahead is not what took it. The cold peaks vary by about 15 MB from run to run. Each of Phase 10's two readers adds to the peak.

**The owner's decision: every budget stays as set** (LP-4ue, 11 December 2026). Each miss reported above has been fixed to its budget, so none is set again. The latest numbers, three runs with every reader on, Phase 10's two among them (LP-1uhu, 20 December 2026, below):

| Budget | Latest | Least room |
|---|---|---|
| Impact while the readers link, ≤ 300 ms (LP-qji) | 37–44 ms | 256 ms |
| CodeLens from "ready" until every reader has linked, ≤ 100 ms (LP-qji, LP-uf9) | 35–46 ms | 54 ms |
| A review of 100 changed models, ≤ 300 ms (LP-6ny, LP-4vk) | 226–252 ms | 48 ms |
| Server memory at its peak, ≤ 500 MB (LP-8as, LP-1uhu) | 421–428 MB cold, 425–429 MB warm | 71 MB |
| Lineage ready, warm, ≤ 1 s (LP-3ck) | 0.79–0.80 s | 0.20 s |

The review and memory have the least room, about a sixth of each budget. Memory had 4 MB before LP-1uhu, below.

**A scan is decoded a batch at a time** (LP-ey9, 11 December 2026). A reader's child process writes its scan as JSON lines, as a snapshot is (`readers/common/scan_file.py`): a header with each of the scan's lists named and counted, and the rest of the scan, then each list's records in batches of about 64 KB. The server decodes only the header, on a thread. A linker takes each list a record at a time, and a batch is decoded in the link's step that first needs it. A record is let go once linked, unless the linker keeps it:

- *Airflow* no longer copies its lists to drop names too long to show. It counts them as it takes them.
- *Dagster, Lightdash and Power BI* take each list as they come to it. Lightdash takes its charts twice, once for its tables and once for themselves, and each pass decodes them again.
- *Looker* merges a view's fields as it reads each model's version of the view, and keeps only the version's table. Before, it kept every version whole until the fields were read.

Batches are decoded with the standard library, as the server decoded a scan before. orjson, where it can be imported, took 60 MB to decode Airflow's 4 MB scan, whose Cosmos DAG over every model is one record of 1.4 MB. A test links every reader's scan from a file of one record a batch, and finds the graph the same as from the scan decoded whole, field for field.

Each reader's scan of this workload, linked in one process on this project's graph, decoded whole and then a batch at a time:

| Reader | Scan | Peak above the graph | Decoding before the link | Longest step |
|---|---|---|---|---|
| Airflow | 4.0 MB | 16.6 MB, now 8.4 MB | 12 ms, now 0.1 ms | 12 ms, now 5–6 ms |
| Dagster | 2.3 MB | 16.4 MB, now 11.1 MB | 7–8 ms, now 0.1 ms | 7–8 ms, now 3 ms |
| Looker | 9.0 MB | 87.5 MB, now 61.6 MB | 36–37 ms, now 0.4–0.5 ms | 44–51 ms, now 25 ms |
| Lightdash | 2.0 MB | 60.5 MB, now 54.0 MB | 5–6 ms, now 0.4 ms | 64–67 ms, now 65 ms |
| Power BI | 6.1 MB | 57.8 MB, now 36.1 MB | 31–37 ms, now 0.9 ms | 90–99 ms, now 63 ms |

What each link leaves in the graph is the same: 6.9, 11.1, 43.3, 17.1 and 32.8 MB.

The same harness on this machine, Python 3.13.3, with the 1 November artifacts of the 5,000-model project. The earlier runs in this section used a rebuild of them. Three runs of `main` and three of this change, taken in turn, so that the machine's drift falls on both:

| Measure, every reader on | Before | After |
|---|---|---|
| **Server memory at its peak, cold and warm** | **467–474 MB and 461–474 MB** | **459–470 MB and 455–467 MB** |
| CodeLens, the worst from "ready" until every reader has linked, cold and warm | 40–62 ms and 46–63 ms | 34–68 ms and 35–44 ms |
| Impact, the worst in that time, cold and warm | 53–61 ms and 45–52 ms | 39–47 ms and 43–45 ms |
| Requests answered in that time, cold and warm | 1,937–2,054 and 1,940–1,969 | 2,068–2,308 and 1,959–2,082 |
| A review of 100 changed models, cold and warm | 275–293 ms and 259–262 ms | 258–293 ms and 256–262 ms |
| Lineage ready, warm | 0.80 s | 0.79–0.82 s |

The other measures are as before. The peak comes as the harness exports the graph and asks for its reviews, after every link, so what the links save shows there only as the memory Python kept from them. Three earlier runs of each, before and then after, gave 486–490 MB against 463–470 MB cold. The review of 100 models read 279–308 ms in those after runs. The lineage-ready time, which comes before any reader links, was slower by as much, so it was the machine. Run in turn, the review is as before.

**What still holds a step is the collector.** The longest steps in the table are collections of the objects the link has made since the graph was last frozen. In two more runs of those three readers alone, Looker's took 18–21 ms, Lightdash's 37–48 ms and Power BI's 50–58 ms. With the collector off, none of their steps took 10 ms. CodeLens's worst while the readers link, 68 ms in one cold run, is one of them (LP-5lr).

**The collector waits while a reader links** (LP-5lr, 21 December 2026). A link's steps now run with the collector paused, as a request does (`collector_paused`), and what they made is frozen after the link, as before. Each reader's scan of this workload was linked in one process on Python 3.13.3, after the graph was frozen as the server freezes it: two runs each for the steps, and one for the peak, which `tracemalloc` slows:

| Reader | Longest steps, collector on | Collector paused | Peak above the graph, on and paused |
|---|---|---|---|
| Looker | 14 ms | 5–6 ms | 60.2 and 60.3 MB |
| Lightdash | 20–21 ms | 7 ms | 52.5 and 52.6 MB |
| Power BI | 11 ms | 2 ms | 34.0 and 34.0 MB |

The other readers' longest steps were 5 ms or less either way. A link leaves no cycle to collect. In the server, a collection after each of the seven links, in a cold and a warm start, found nothing to free, and took up to 50 ms (Power BI, cold) and 19–30 ms for Looker. So none is made. The pauses are counted, so a request whose pause begins and ends while a link runs leaves the collector paused, and a stopped link ends its own.

**No SQL is parsed in the server** (LP-1l6, 11 December 2026). Lightdash's linker parsed the SQL of its tables' and charts' fields with sqlglot on the server's event loop, outside the child process's limits, which §7.2 and LP-SEC-05 rule out (G3). The child process now parses it (`readers/lightdash/sql.py`), and the scan says what each expression names: a field, a column, another alias's column, or why it cannot be read. The linker finds those names in the graph as before, and parses nothing.

- *The tables' SQL is in the models' `meta`,* in the manifest. The child finds it without decoding the file, as it finds the adapter: it looks for the bytes of each `sql` and `sql_on` key and decodes just the value. At this size that takes 0.11 s and 51 MB, where decoding the 138 MB manifest whole takes 0.45 s and 665 MB. It finds 2,478 expressions.
- *The child's read* of this workload takes 1.41–1.42 s and 114–115 MB, against 1.20–1.29 s and 77–80 MB. *The link,* in one process, takes 0.44 s, against 0.56 s, and leaves the same graph, byte for byte. The old linker and the new give the same for 49 expressions, the hard ones among them, in four dialects and three explores: 588 cases.
- *Two things change.* A column named like the linker's placeholders, `lp_ref_7`, no longer stops the link with an error. A column whose name is not a word, as a seed's `Order ID`, is read as that column when its dimension has no SQL of its own: no manifest has that SQL, which `tables` writes.
- *SQL the child did not read is an unknown,* when the files were read with another manifest or none. A new manifest is read again.

The harness, three runs of `main` and three of this change, taken in turn: no budget missed, and the same as before but for the requests answered while the readers link, 2,267–2,315 cold and 2,204–2,333 warm, against 1,974–2,128 and 1,987–2,040. Every reader has linked 7.82–8.00 s after the start, against 7.95–8.02 s; the peak is 470–472 MB cold and 468–477 MB warm, against 471–475 MB and 467–476 MB.

**The readers' child processes take turns, three at a time** (LP-aua, 11 December 2026). The server started every reader's child at once, beside the indexer's, and gave each a memory limit from the core's default artifact size, 1 GB, not from the user's setting: 16 GB each on this machine, where the indexer has 8 GB. Each child walks the workspace, and Airflow's and Dagster's each decode the manifest, about 745 MB each at this size. Phase 10 takes the readers from five to seven.

- *A child starts only with a turn,* and the readers share three. A reader waiting for one is still reading, as the status says. Its time limit starts with its child, not with its wait. A reader started again or stopped while it waits gives up its place, and starts no child for that scan.
- *Each child is given the user's artifact size,* as the indexer and the baseline are, so its memory limit is the indexer's: 8 GB with the default 512 MB.

The harness, three runs of `main` and three of each cap, taken in turn. The memory of all the processes, the server and its children, was sampled with `ps` every 50 ms:

| Measure, every reader on | `main`, no cap | Two at once | Three at once |
|---|---|---|---|
| **Every reader linked, cold and warm** | **8.25–8.82 s and 4.86–5.06 s** | 9.28–9.86 s and 5.91–6.35 s | **8.19–8.39 s and 4.78–5.01 s** |
| **All the processes at their peak, cold and warm** | **2,338–2,396 MB and 1,907–1,921 MB** | 2,148–2,157 MB and 1,681–1,698 MB | **2,265–2,296 MB and 1,798–1,814 MB** |
| Child processes at once, cold and warm | 6 and 5 | 3 and 2 | 4 and 3 |
| Server memory at its peak, cold and warm | 468–471 MB and 464–474 MB | 470–475 MB and 472–479 MB | 474–475 MB and 470–474 MB |
| Requests answered while the readers link, cold and warm | 2,227–2,346 and 2,240–2,265 | 3,772–3,951 and 3,665–3,805 | 2,152–2,302 and 2,046–2,180 |

Three at a time take no longer than all at once. Dagster's read is the longest, 3.5 s alone, and it starts in the first three, so the others finish within it. Two at a time take a second longer, as Power BI waits for Dagster. The peak falls by only about 100 MB, because Airflow's and Dagster's children, which take the most, still run together. What the cap bounds is what more readers add. The other measures are as before: CodeLens's and impact's worst while the readers link, 36–59 ms and 38–51 ms; a review of 100 changed models, 285–296 ms; lineage ready warm, 0.83–0.88 s. That review missed its budget in the first run of `main`, 328 ms cold, and in the first run with two at a time. This machine has 16 cores, so five children at once hardly contended. On fewer cores they would contend more, which was not measured.

**On Windows CI the extension's tests that make every reader read again slowed with the cap, but the readers were not the cause** (LP-l21, 11 December 2026). Two acceptance tests change a DAG file or the annotation file, then wait for the review to follow. On Windows they took 7.7–14.4 s in 4 runs before the cap, and 8.9–51 s, with two failures, in 9 runs after it. The server's log now says how long each read waited for a turn and took, and when it was linked. In 2 runs on Windows, Python 3.10 and 3.13:

- *The readers:* a child took 0.5–2.9 s, and the two readers in the second wave waited 0.7–2.9 s for a turn. Airflow's reader, which the tests wait for, never waited: 56 reads. Linking took at most 0.09 s, and every reader was linked 1.6–2.7 s after each of 16 changes.
- *The review:* each review starts with Git's status, which fires Git's change event whether anything changed or not. So the panel reviewed again a second later, for ever, and it dropped a review that a later one had overtaken. A review's Git commands took 0.5–6.4 s there, so few reviews reached the page. The second wave of children kept the runner busy for longer, which is the likely reason the cap made it worse.

The panel now ignores the event from its own status run, and shows each review as it ends unless a later one has been shown. With that, the two tests take 8.3–11.7 s on Windows and 3.5–6.5 s elsewhere, and a review left alone does not run again. The cap stays at three.

**A review with every reader on is within its budget again** (LP-4vk, 16 December 2026). With Phase 10's two readers, the review of 100 changed models was at its budget: `main` gave 284–303 ms, over it in one run of three. Its answer has 10,618 rows, 3,200 of them tasks, and is 10.9 MB of JSON. Four changes, timed in one process, from 219 ms to 160 ms:

1. **A file is placed with less work.** Below a folder that is known to hold no link on its way from the root, a folder is looked at once, not followed from the root again: 4,263 looks at the disk in place of 7,243. A link, or anything else, still gets the full check. Paths stay strings until a caller needs a path object, and a folder's URI is written once for its files. 45 ms is now 27.
2. **The Markdown's words are worked out once for a table,** and its rows written once, not again for each number of rows tried until the review fits a comment. 33 ms is now 13.
3. **Impact reads each node's outgoing edges once,** not once for each kind it follows. 66 ms is now 56.
4. **A row's evidence is written straight to JSON.** 37 ms is now 33.

The answers of two reviews at this size, 10.9 MB and 29.1 MB, are the same as before, byte for byte. Three runs of `main` and three of this change, taken in turn:

| Measure, every reader on | Before | After |
|---|---|---|
| **A review of 100 changed models, cold and warm** | **284–303 ms and 286–298 ms** | **240–259 ms and 243–251 ms** |
| A review of 100 changed marts, cold and warm | 86–102 ms and 86 ms | 74–78 ms and 75–76 ms |
| Server memory at its peak, cold and warm | 491–497 MB and 493–497 MB | 487–496 MB and 491–496 MB |
| CodeLens, the worst from "ready" until every reader has linked, cold and warm | 37–42 ms and 36–42 ms | 35–40 ms and 38–51 ms |
| Impact, the worst in that time, cold and warm | 39–49 ms and 38–48 ms | 39–41 ms and 44–48 ms |
| Every reader linked, cold and warm | 8.85–9.79 s and 5.53–5.73 s | 9.01–9.19 s and 5.59–5.65 s |
| Lineage ready, warm | 0.79–0.83 s | 0.80–0.83 s |

No budget is missed, and no reader leaves a file unread or an unknown. The machine was busy with other programs: in three more runs of this change, at a load average above 6, the review took 253–294 ms, and one warm start of the three took 1.03 s, against its 1 s.

**The measurement found faults in its own workloads, fixed before the numbers above.** The harness now reports a reader that linked nothing or left unknowns, and `--check` fails on one.

- *Airflow's Cosmos DAG linked nothing, since Phase 5.* It named a container path, which the reader matches by its last folder names against the project's path in the workspace. Here the project is the workspace's root, which has no folder names to match (LP-z4f). The DAG now names the project where it is, as a local Airflow does: 5,003 more links. Since then a project at the workspace's root is matched by the workspace folder's name, as a container path often ends with the repository's.
- *Dagster's definitions were all unknown.* Each selected 500 models by name, past the reader's limit of 10,000 characters for a selector, so its definitions, jobs and schedules were unknown, 4,012 unknowns, and nothing linked. Each now selects its folders with `path:`.
- *A versioned mart* was written twice: Looker rightly refused the explore defined twice, and Dagster's `get_asset_key_for_model` on its name was unknown (LP-zju). A tool now reads a versioned model's latest version only. The Dagster reader has since taken the first node of the name in `manifest.json`, as `get_asset_key_for_model` does.

With 4,012 Dagster unknowns, every request was slower (LP-y3w), so the first runs measured that and not the readers' work. From "ready" until every reader had linked, 1 to 24 requests were answered, against 618–1,010 here. The first lens on a semantic YAML file took 390 ms, against 23–29 ms. Impact on the worst of 20 sources took 11.5–13 ms, against about 3 ms. The CodeLens p95 in that time, the only measure there that has a budget, read 56 ms to 2.4 s, against about 1 ms. Only the workloads changed between those runs and these, and the fixed ones do more: the Cosmos DAG's 5,003 links among them. A project whose jobs are all built in code would see the same. The cause is found below (LP-y3w).

**Peak memory has room for Phase 11's readers** (LP-1uhu, 20 December 2026). With every reader on, the server peaked at 489–497 MB, against its budget of 500 MB. The peak was reached after every reader had linked. A copy of the harness that read the peak after each request showed the climb on a cold start:
- **After linking:** 398 MB.
- **After the whole graph's export:** 467 MB.
- **After the review of 100 changed models:** 485 MB.

With the export left out, the same review added 2 MB. So the review grew on what the export left in Python's memory. Four changes:

1. **An edge takes the last evidence of its origin, or that evidence's artifact record or location, where they are equal.** A linker makes an artifact record and a location for each edge, and the next edge's are mostly the same: one file's, or one line's. At 5,000 models with every reader on, 265,757 edges held 147,569 pieces of evidence, with only 90,579 distinct values among them. Sharing equal values frees 19 MB by `sys.getsizeof`. Looker, Lightdash, Power BI and the manifest's own edges make most of the copies, and nearly every copy equals the last evidence of its origin. So the graph keeps one piece of evidence for each origin, not a table of every value; such a table would cost about half of what it saves. A snapshot's evidence is already one object with its equals, so a load only checks that it is the same object. The full check would add 10 ms to a 0.4 s load.
2. **An edge's single piece of evidence is held in a tuple,** shared with the last edge of its origin when it is the same piece. A list for each edge took 16 MB. Past 8 pieces the evidence is a list again, appended to in place (LP-SEC-05).
3. **A long string in a reply is escaped only as it is written** (`stdio.Escaped`). Its length is measured first, by escaping it once and keeping no piece. Escaped all at once, the 21 MB export took 28 MB more beside the text, until the message was written.
4. **The JSON export is sent without its last line break,** which the extension adds as it saves the file, so the file is the same. Adding the break in the server copied the whole 21 MB text at the height of the export. Neither 3 nor 4 helps much alone: while one copy is still made, the export's peak hardly moves.

Change 1 alone, in one run: 487 MB cold and 485 MB warm. With all four, read step by step on a cold start:
- **After linking:** 389 MB.
- **After the export:** 412 MB, which added 23 MB where it had added 69.
- **After the review of 100 changed models:** 432 MB.

Three runs of `main` and three of this change, taken in turn, on an Apple M4 Max with Python 3.13.3:

| Measure, every reader on | Before | After |
|---|---|---|
| **Server memory at its peak, cold and warm** | **489–497 MB and 493–496 MB** | **421–428 MB and 425–429 MB** |
| A review of 100 changed models, cold and warm | 243–271 ms and 241–244 ms | 246–252 ms and 226–232 ms |
| A review of 100 changed marts, cold and warm | 75–90 ms and 74–75 ms | 80–82 ms and 75 ms |
| CodeLens, the worst from "ready" until every reader has linked, cold and warm | 38–45 ms and 33–57 ms | 35–38 ms and 41–46 ms |
| Impact, the worst in that time, cold and warm | 38–39 ms and 38–47 ms | 38–39 ms and 37–44 ms |
| Every reader linked, cold and warm | 8.87–9.47 s and 5.53–5.77 s | 8.93–9.16 s and 5.56–5.74 s |
| Lineage ready, warm | 0.78–0.85 s | 0.79–0.80 s |

Memory now has 71 MB of room, where it had 3 MB. No budget is missed, and no reader leaves a file unread or an unknown.

**Thousands of reader unknowns no longer slow CodeLens** (LP-y3w, 20 December 2026). The workload of 10 December, with every Dagster definition, job and schedule unknown, is now `server_budgets.py --unknown-jobs`: 4,010 unknowns. Measured on `main` with it:
- **From "ready" until every reader had linked,** the server answered 2,379–2,501 requests, and CodeLens took about 2 ms at p95. Changes since 10 December had fixed that part.
- **CodeLens on the semantic layer's YAML** took 842–850 ms at p95, against its budget of 100 ms. The harness did not check that budget.
- **Impact on the worst of 20 sources** took 7.3–7.5 ms. Without the unknowns, it takes about 2 ms.

The cause: every unknown from a reader of pipelines is listed in every impact (task 8.9). A lens counts an impact for each entry of its file, about 400 in the largest YAML file. Listing and sorting 4,010 unknowns took 1.2 ms of each impact's 1.3 ms, and a lens shows none of them. Two changes:

1. **An impact can leave out the unknowns** (`impact(..., unknowns=False)`). It reaches the same nodes, without the unknowns or the pipelines on pull requests that they may run. A lens's counts, and a hover's, use it.
2. **The harness checks CodeLens on the semantic layer's YAML** against its budget of 100 ms, when that reader is on. `--unknown-jobs` measures with the unknowns.

One run of `main` and two of this change, on an Apple M4 Max with Python 3.13.3:

| Measure, every Dagster job unknown | Before | After |
|---|---|---|
| **CodeLens on the semantic YAML at p95, cold and warm** | **842 ms and 850 ms** | **18.8–19.0 ms and 18.3–19.8 ms** |
| CodeLens at p95, from "ready" until every reader has linked, cold and warm | 2.15 ms and 2.09 ms | 0.90–0.96 ms and 0.81–1.08 ms |
| CodeLens at p95 after that, cold and warm | 3.98 ms and 3.72 ms | 2.29–2.34 ms and 2.16–2.32 ms |
| Impact, the worst of 20 sources, cold and warm | 7.5 ms and 7.3 ms | 7.6–8.0 ms and 7.5–8.0 ms |
| A review of 100 changed models, cold and warm | 230 ms and 219 ms | 226–233 ms and 216–221 ms |

With the usual workload, in one run of this change, CodeLens on the semantic YAML took 20.1 ms and 25.0 ms at p95, and no budget is missed. Impact still lists every unknown from a reader of pipelines: at 4,010 unknowns, each answer carries 1.35 MB of them (LP-g9ja).

**A warm start takes each reader's scan as it was kept** (LP-dbg, 21 December 2026). Until now a warm start with nothing changed read every reader again, and Airflow's and Dagster's children each decoded the manifest, about 745 MB each (LP-aua). Two changes:

1. **Each manifest is decoded once for every reader's child.** The first child to read it writes a view of it, the nodes as rows, to a folder the readers share (`readers/common/manifest_views.py`). The others wait for it under an operating-system lock and read the view, which costs a fraction of the decode. A view is named after the manifest's path, size, times and file ID, so a manifest that changes gets a new one. The eight most recent are kept, in the server's storage folder, or for the CLI in a temporary folder that `review` and `impact` delete. A view that cannot be written or read is skipped, and the manifest is decoded as before.
2. **A scan is kept between starts when the server has a storage folder.** Its name is a hash of the readers' code, the request, the manifest, and the workspace's stamp for that reader (`readers/common/stamp.py`). The stamp is taken before the scan is read: the path, size and modification time of each file the reader owns, and of each file no reader owns. A link is stamped by where it leads, never followed. A reader starting finds the scan kept under the name it would read now, and takes it without a child. Files that change give another name. A reader's files changing, or **Re-index Lineage**, deletes its kept scan. So does a link that fails; a kept scan that cannot be linked is read again once. The dbt project's own model paths are left out of the stamp unless a reader owns the file, because the server does not read the readers again when a model changes.

Three runs of `main` and three of this change, alternating, on an Apple M4 Max with Python 3.13.3: 5,000 models, every reader on, `server_budgets.py`. Other work ran on the machine meanwhile, so the review of 100 changed models missed its 300 ms budget on both branches (280–427 ms). Compare the two columns with each other, not with the runs above.

| Measure, 5,000 models, every reader on | `main` | This change |
|---|---|---|
| **Every reader linked, warm start** | **6.68–8.28 s** | **3.56–3.82 s** |
| Every reader linked, cold start | 10.46–12.62 s | 10.86–11.46 s |
| Lineage ready, warm start | 0.99–1.26 s | 0.98–1.02 s |
| **Peak memory of the server and its children, cold start** | **2,857–2,907 MB** | **1,585–1,649 MB** |
| Peak memory of the server and its children, warm start | 2,382–2,420 MB | 1,215–1,251 MB |
| Most child processes at once, warm start | 3 | 1 |
| The server's own peak | 409–427 MB | 418–431 MB |
| CodeLens at p95 while the readers link, warm start | 1.02–4.91 ms | 22.1–22.6 ms |
| CodeLens, the slowest while the readers link, warm start | 31.7–66.3 ms | 37.8–46.2 ms |

What is left of the warm start is the server linking each scan. CodeLens at p95 in that time rose, within its budget of 100 ms, because the time is now all linking: on `main` most of it was spent waiting on children, and requests then are fast. The slowest request did not change. Every read now waits for the workspace's stamp, about 0.15 s for the 12,463 files of this workspace on its own, and up to 0.5 s while the readers start together. A reader's read after a DAG file changes pays it too.

**The graph webview in a browser** (Phase 3 exit, beads LP-08j, `extension/webview/perf/`, 4 November 2026): the production bundle under the webview's CSP, in Chrome 156 on an Apple M4 with a 60 Hz display, in a 1600×913 page, on a layered graph of 500 models and 931 edges. Chrome is not VS Code's own Chromium, and this machine is slower than the M4 Max above, so the figures indicate rather than reproduce what the editor does.

| Measure | 500 nodes (8 runs) | 1,000 nodes (1 run) |
|---|---|---|
| First draw (graph received to nodes on screen) | 254–362 ms; the first run in a fresh browser profile is the slowest | 515 ms |
| Zooming in and out, every frame for 2 s | 57–59 fps; p95 frame 20–26 ms; worst frame 45–93 ms | 49 fps; p95 frame 41 ms |
| Select a node, until its details panel shows | 67–86 ms | 159 ms |
| Highlight by search, until the rest dim | 56–73 ms | 127 ms |
| Arrow key to the next node | 1–15 ms; 6–16 ms when that node is off screen and is brought into view | 15 ms |
| Long tasks over 50 ms | 2–3 per run, 55–79 ms: the select and the search | 5, up to 144 ms |
| CSP violations, console errors | none | none |

So 500 nodes stay interactive: every response is under 100 ms, and zooming keeps up with the display. Selection and search each re-render every node in one long task, so they grow with the graph and pass 100 ms somewhere between 500 and 1,000 nodes.

**The measurement found two faults, both fixed.** zod probes for eval with `new Function` when it builds an object schema; the CSP blocks it and zod catches the error, but the page still reported a CSP violation. The webview did set zod's jitless mode, which skips the probe, but only after its schemas were built, because imported modules run first: `webview/src/jitless.ts` now sets it, imported before anything else, and a unit test runs the bundle and fails if it asks for eval. And a graph over 200 nodes draws only what is on screen, so an arrow key towards a node off screen did nothing: the view now brings that node into view at the same zoom and focuses it.

---

## 12. Reuse map

The modules below live in the data-capsule repository, under `backend/src/` and `frontend/`. Ported code is copied into this repository, never imported from there.

### Backend

| Current module | Fate |
|---|---|
| `parsers/base.py`, `dbt_parser.py`, `dbt_config.py`, `sql_parser.py`, `data_flow_annotations.py`, `dbt_manifest_resolver.py` | **Move** to `lineagepilot_core` and **fix what spike S2 found** (beads LP-58r.2). Stdlib `json` becomes the fallback for `orjson`. The fixes: <br>• Replace the per-column lineage loop, which costs O(columns × nodes). <br>• Derive `has_tests` from `test.*` nodes; it is always False on real manifests today. <br>• Parse exposures. <br>• Keep source file paths and `patch_path`. <br>• Key nodes by `unique_id`, because versioned models collide today. <br>• Gate on the schema version. <br>• Remove the `print()` that would corrupt the LSP channel. |
| `parsers/sql_column_parser.py` | **Replace** with `sqlglot.lineage` plus a catalog schema (section 6.1, beads LP-58r.8). |
| `parsers/airflow_parser.py`, `airflow_config.py` (REST) | **Keep** for live mode after the MVP. Their configuration is reworked per section 10. |
| `parsers/snowflake_*` | **Park** until after the MVP; fix the SQL construction first. |
| `services/conformance.py` | **Port** the 12 dbt-native rules and remap 6 more (below) onto a graph protocol with five result states. **Drop** the 42 rules that depend on entities which exist only in the server. |
| `services/compliance.py` | **Port** PII detection and tracing as *indicators*, tracing **all** upstream paths rather than the first one (review F12). |
| `services/lineage.py`, `task_impact.py` | **Rewrite** over the in-memory graph. They are small, and the rewrite fixes F06 by construction. |
| `services/graph_export.py` | **Port**, with the escaping fixes from section 10. |
| `services/impact_simulation.py`, `redundancy.py`, `slo.py`, `temporal_impact.py` | **Drop.** They rest on unmeasured heuristics (review F13). |
| `models/`, `repositories/`, `alembic/`, `api/`, `database.py`, `cache.py`, `rate_limit.py`, `metrics.py`, `tracing.py`, `cli/` | **Retire.** The CLI is replaced by the core's headless entry point. |

### Conformance rules

- **Carried as-is (12)**: the five medallion rules (MED_001–005), four dbt rules (DBT_001–004) and three PII rules (PII_001–003).
- **Remapped to dbt equivalents (6)**:

  | Server rule | dbt equivalent |
  |---|---|
  | "Tables should have primary key" | `unique` + `not_null` tests on one column, or a contract primary-key constraint |
  | "Primary keys should have uniqueness rules" | A `unique` test |
  | "Foreign keys should have referential integrity rules" | A `relationships` test |
  | "Gold tables should have quality rules" | Has dbt tests |
  | "Tables should have ownership" | `meta.owner` or `group` |
  | "Tables should belong to domain" | `meta.domain` |

### Frontend

| Current component | Fate |
|---|---|
| `CapsuleNode`, `ColumnNode`, `LineageGraph`, `ColumnLineageGraph`, `ColumnDetailPanel`, `ImpactAnalysis`, `SettingsPanel`, `TaskImpactGraph`, `TaskImpactList`, `TaskImpactSummary` (about 2,300 lines) | **Port** to the webview. The `@/lib/api/*` hooks are replaced by a message transport, and `next/navigation` by `openFile` messages. Phase 3 ported the first seven: `LineageGraph` and `ColumnLineageGraph` became one graph with two modes, and `ImpactAnalysis` lost its risk levels and recommendations, which rested on unmeasured heuristics (review finding F13). The `TaskImpact*` components were not needed: the review page and the **Airflow** view show tasks, from the server's own shapes. |
| Every other Next.js page and component | **Retire.** |

---

## 13. Repository layout

LineagePilot has its own repository. It moved out of data-capsule, with its history, on 1 November 2026.

```
spikes/          Phase 0 spikes S1–S3 (throwaway code and their reports)
packages/core/   lineagepilot_core   (pyproject.toml, uv.lock)
packages/lsp/    lineagepilot_lsp    (pygls server; pyproject.toml, uv.lock)
fixtures/        dbt project workspaces shared by the core, server and extension tests
extension/       VS Code extension (package.json, src/, webview/, scripts/bundle_libs.py)
protocol/        the lineage/* JSON Schema, its generator and contract examples
corpus/          held-out corpora, a folder per tool with its labels and results, and one scorer (the Phase 5 exit, task 7.9)
docs/            this design and the implementation plan
```

The legacy server and dashboard stay frozen in the data-capsule repository, in `backend/` and `frontend/`. Phase 1 copies the reused parsers from there (section 12). Nothing here depends on that repository at runtime or in CI. An `import-linter` contract stops `lineagepilot_core` from importing `sqlalchemy`, `fastapi` or `pydantic`.

---

## 14. Testing strategy

| Layer | Tooling | Gate |
|---|---|---|
| Core | pytest; golden fixtures (a small shop-style dbt project, a project with Cosmos DAGs, a synthetic 5,000-model manifest); hypothesis property tests on every exporter, checking that output re-parses and is injection-free | ≥ 80% coverage |
| Language server | pytest-lsp, end to end over stdio | All features covered |
| Extension | mocha units; `@vscode/test-cli` integration tests on the fixture workspace (CodeLens counts, diagnostics, commands, the graph panel, restricted-mode refusals); ESLint, typed, for promises no one awaits and unused code (LP-el1) | ≥ 75% coverage, and ≥ 40% in each file |
| Webview | mocha with jsdom and React Testing Library; message-schema contract tests shared with the extension | ≥ 75% coverage, and ≥ 40% in each file |
| CI matrix | ubuntu, macOS and Windows × Python 3.10 and 3.13 on a push to main, in a release and in a run by hand. A pull request runs ubuntu only, to save the private repository's macOS and Windows minutes (LP-clc6). Package the VSIX and check a size budget. `npm audit`, `pip-audit`, gitleaks | ubuntu required for merge. macOS and Windows required for a release, which runs them on the tagged commit |

How the extension is tested (Phase 2):
- **Unit tests** use mocha in plain Node for the modules that do not import `vscode`: interpreter resolution, PATH lookup, restart backoff, the status bar, project discovery and the zod validators against the shared contract examples.
- **Integration tests** run with `@vscode/test-cli` in a real VS Code on a copy of `fixtures/pilot-shop`, a small project of our own, in four configurations: trusted with the interpreter from the setting, Restricted Mode, Python from `PATH`, and Python from the Python extension. Every workspace is hostile: its `.vscode/settings.json` points the interpreter and dbt at planted scripts that record if they ever run.
- **Restricted Mode**: `@vscode/test-electron` always passes `--disable-workspace-trust`, which makes every workspace trusted. The restricted configuration starts VS Code through a small wrapper that drops that argument.
- **A VS Code that does not exit**: every configuration starts VS Code through the same wrapper (`extension/scripts/vscode_launcher.mjs`). If VS Code is still running a minute after the tests' reporter has written its last line, the wrapper stops it and everything it started, and exits with the tests' result. On a Mac runner, VS Code's main process once stayed up after the extension host had exited, until the job's time limit (LP-a6jz).
- **Coverage**: unit and integration tests run together in one VS Code against the source build, so V8 coverage maps back to `src/*.ts`.
- **Locally**, the integration tests run headless in a Linux container (`extension/docker/`). A test window on a developer's desktop takes focus, and a stray keystroke can reload it, which ends the run.
- **The packaged server** is also tested directly: CI runs the language server's end-to-end tests against the VSIX's `bundled/tool/lsp_server.py`, on interpreters with nothing installed. On Windows this is the only run of the server's tests: in the server's own workflow its unit tests hang on Windows CI, in a way GitHub cannot stop, so that workflow covers Linux and macOS until beads LP-7t7 is fixed.

How the lineage view is tested (Phase 3):
- **React Testing Library** tests run in mocha on jsdom (`npm run test:webview-coverage`), not vitest: vitest 5 could not be installed with npm 10.9 (npm crashes resolving its dependencies). esbuild compiles each source file to CommonJS for them, unbundled, so c8 filters coverage by compiled path: with one bundle it would have to filter after remapping, and c8 12 then drops every branch and function count.
- jsdom lays nothing out, so the setup gives elements a size and reports it through a stand-in `ResizeObserver`. React Flow then measures and shows its nodes as in a browser, and the tests find them by role and accessible name, as a screen reader would.
- The tests drive the whole view through the real transport against a fake extension, which validates every message with the extension's own schemas.
- **In VS Code**, the integration tests open the panel and wait for the webview's own bundle to say it is ready and ask for its graph, which only happens if it loads under the CSP. They then check forwarding, opening the right file and range beside the graph, the refusals, and a page rebuilt after being hidden.
- **In a browser**, `extension/webview/perf/` runs the production bundle under the same CSP with a stand-in for VS Code and a 500-node graph, and measures the first draw, zooming, selection, search and the arrow keys (results in section 11).

How the Change Impact Review is tested (Phase 4):
- **On real artifacts.** `fixtures/impact-shop` is a small project of our own: a source, a staging model, a mart, its downstream models, an exposure, owners by `meta.owner` and by `group`, and a model dbt compiles but nothing can parse. `make_fixture.py` builds it with real dbt on DuckDB, in two states: as deployed, and after renaming the column and running only `dbt compile`, with the old catalog. So the tests see what a developer's workspace holds, not a hand-edited manifest.
- **In the core**, on those artifacts: the mapping, every baseline and its fallbacks, staleness, and the aggregation. A golden file pins the Markdown; other tests reverse the input, change the hash seed across processes and check that nothing about the machine gets in. Git is exercised on real repositories.
- **Over stdio**, the panel's request and `lineagepilot review` run on the same repository and must agree, Markdown and JSON.
- **In the page**, React Testing Library drives it against a fake extension that validates every message with the extension's own schemas.
- **In VS Code**, against the real `vscode.git`: the `review` configuration runs the acceptance scenario on `fixtures/impact-shop`, and the other configurations run the panel's wiring on `fixtures/pilot-shop`, including that Restricted Mode has no git and says so.

How the Airflow linkage is tested (Phase 5):
- **On fixtures written for it**, one DAG file per pattern, from spike S3, with its tests kept as they were: they are the evidence that the port behaves. New tests cover what a crafted workspace can do, each named unknown category, SQL operators, owners, annotations and the path map.
- **Selectors against real dbt.** `scripts/selector_conformance.py` compares the engine with `dbt ls` on 76 expressions, on 12 again with each kind of indirect selection, on 7 in a project that marks a default selector, and on 13 selections through selectors that name others, as `dbt run`, `dbt test` and `dbt build` each select them: the models each picks and the tests a command would run. It runs in CI, with dbt 1.12.6 and 1.9.10, so on both sides of the changes in 1.10 and 1.12. dbt 1.9 refuses 6 of those 13, which are asked of 1.12 alone. An offline test holds both sets of answers.
- **On `fixtures/impact-shop`**, the acceptance scenario: a Cosmos group that consumes the mart, a shell task, a SQL task and a task in a loop. A golden file pins the Markdown.
- **Over stdio**, the panel and `lineagepilot review` must agree with the tasks in; a changed DAG file, a changed annotation file and a new manifest each start a new scan; a file that would write a marker when run never does.
- **In VS Code**, every workspace is planted with such a file, and the acceptance scenario runs with the real `vscode.git`.
- **On a held-out corpus**, labelled blind before the scanner was frozen (`corpus/airflow/`, the Phase 5 exit). It needs third-party repositories, so it is run by hand, not in CI.

**Acceptance scenario**, adapted from the commercial review. The fixture is a source, a staging model, a mart, an exposure, and a Cosmos DAG task that consumes the mart. Rename a mart column, then confirm that:

- The review lists the affected downstream models, the exposure, the Airflow task and its owner.
- A deliberately unparseable model appears under **Unknowns**.
- Restricted mode still shows lineage but refuses to run dbt.

---

## 15. Decisions

### Decided (1 November 2026)

| # | Decision | Consequences |
|---|---|---|
| D-1 | **Retire the hosted server.** | Server-only beads issues closed as won't-fix: DCS-bjo, DCS-99m, DCS-cez, DCS-12y, DCS-sv1, DCS-l9p, DCS-9iq. Folded into plan tasks: DCS-ko1 (lockfile → 1.1) and DCS-61r (safe regexes → 1.5). Moved under Phase 1 as the exporter work (task 1.7): LP-auw, LP-aml, LP-l1s. Deferred until a Snowflake connector returns: DCS-x9w. **Still urgent: DCS-hov (rotate the leaked key).** |
| D-3 | **Static Airflow analysis plus annotation files in the MVP.** | Section 6.2. This is the wedge. |
| D-4 | **Name: LineagePilot.** | Python packages `lineagepilot_core` and `lineagepilot_lsp`; CLI `lineagepilot`; settings prefix `lineagePilot.*`. Before the public release: run a trademark search, create the publisher ID, and keep "dbt" out of the name per dbt Labs' trademark guidelines. |

### Decided (8 November 2026, for Phase 6)

| # | Decision | Consequences |
|---|---|---|
| D-5 | **Licence: MIT**, for the extension, `lineagepilot_core` and `lineagepilot_lsp`. | `LICENSE` at the root and in each package. Open VSX accepts the VSIX, and `check_vsix.py --release` passes. The VSIX carries `THIRD_PARTY_NOTICES.md` for the npm and Python code it bundles. Any paid tier would be a separate product or service, such as the CI Action in the backlog. The business model stays undecided. |
| D-7 | **No telemetry.** For the beta only: opt-in usage counts, shared by hand. | **Revised 13 November 2026:** the usage counts and **Copy Usage Counts** were removed at the first public release (0.2.0), with the walkthrough's beta step and the weekly check-in form. On activation, 0.2.0 to 0.5.1 deleted any counts 0.1.x stored; later versions do not look for them (LP-kex). No telemetry still holds, and so does the no-network promise. What the beta had: off by default. When the user turns it on in their own settings, the extension counts, by week and on the machine only, the days a dbt project was open and how often the review was opened and copied. **Copy Usage Counts** puts them on the clipboard for the beta's weekly check-in. Turning counting off deletes them, at once if the extension is running, or else when it next starts. The no-network promise holds. Gate G1 is scored from the check-ins, and the counts corroborate them ([beta.md](beta.md)). |
| — | **The closed beta gets a VSIX from GitHub releases**, not from a registry. | The release pipeline builds and tests one VSIX on a tag and attaches it to a GitHub release. The Marketplace and Open VSX jobs stay off until the public release after G1 ([release.md](release.md)). |

### Decided (13 November 2026, at Gate G1)

| # | Decision | Consequences |
|---|---|---|
| — | **Gate G1 passed**, by the product owner's judgment (LP-7er.4). | No check-ins were filed as GitHub issues, so the tally in [beta.md](beta.md) was not used. The public release comes before the next phase ([design_next_phase.md](design_next_phase.md)). |
| — | **The first public release is 0.2.0, marked Preview** on the Marketplace, with no pre-release channel. | `"preview": true` in the extension's manifest. The release notes and READMEs state the Airflow scanner's held-out result. **Revised 21 November 2026 (LP-7ah):** LineagePilot is no longer a Preview from 0.4.0. `"preview"` has been `false` since 16 November, so 0.3.0 was not marked Preview either, though its release notes call it one. The READMEs no longer do, and they still state each reader's held-out result. |
| — | **D-7 revised: the usage counts are removed** (above). | No telemetry, and no counting of any kind. |
| — | **The source is published as a new public repository**, `arrufus/lineagepilot`, from a copy of this history with the unlicensed fixtures filtered out. This repository becomes a private archive. | Replacing the fixtures in a new commit would leave them in the history, and in pull request refs GitHub keeps. The steps are in [release.md](release.md#publishing-the-source). |

### Decided (16 November 2026, before Phase 7)

Proposed in [design_next_phase.md](design_next_phase.md) §11 and approved as proposed. They govern phases 7–11 of [implementation_plan_next_phase.md](implementation_plan_next_phase.md).

| # | Decision | Consequences |
|---|---|---|
| D-8 | **Tools are chosen by popularity with dbt teams, weighted towards tools whose definitions are declarative files in the repository** (design_next_phase.md §5). | Phases 7–11 in the proposed order: the dbt semantic layer, Dagster, BI (Looker, Power BI, Lightdash), Databricks Asset Bundles and GitHub Actions, then upstream. Phases 8 and 9 can be swapped, and the answer to Q1 (which tools teams run) can reorder phases 8–11. |
| D-9 | **A generic graph model**: `pipeline`, `task` and `consumer` kinds, each with a `tool` field, and new edges `loads`, `consumes` and `part_of`. Airflow IDs are unchanged. | Task 7.1. Snapshots change with the model, so `SNAPSHOT_FORMAT` is bumped and its test records the new model, which keeps a rollback safe. |
| D-10 | **A tool that lives in a service is read from an export file the user makes**, never by connecting to it. | The export-file route (design_next_phase.md §6.8), by demand, from the G2 window. The export's path is a machine-scoped setting, and the review states the export's date. |
| D-11 | **The confidence `observed`**, for facts read from records of runs, such as OpenLineage run events and exports of query history. | Task 11.1. No rule and no traversal treats it as `declared`. **It ranks below `declared` and above `inferred`** (the owner's decision, 20 December 2026, LP-sn4): a run shows that the data flowed, once, which is firmer than parsing and less than a definition. The one order is `CONFIDENCE_ORDER` in `graph/model.py`. The graph draws it dash-dot. |
| D-12 | **No live connectors in phases 7–11.** | Revisited if the export route proves too awkward in use. Beyond Phase 11 the question stays open, with Q4: whether the no-network promise is permanent. |
| D-13 | **No second transformation framework**, such as SQLMesh or Dataform, in phases 7–11. | Revisited on demand (design_next_phase.md §6.9). |
| D-14 | **The annotation file is `.lineagepilot/lineage.yml`**, and `.lineagepilot/airflow.yml` is still read. | Task 7.4. `pipelines` take a `tool`, which defaults to `airflow`, and a new `consumers` section declares what reads a model when no file says so. |
| — | **Q3: the CI GitHub Action comes after phases 7–11.** | It stays in the backlog. |
| — | **The Entry phase's result was read, and the work proceeds to Phase 7.** On the second held-out corpus the miss rate is 57.1%, the same for 0.2.0 and the Entry scanner, because the sample barely holds the patterns the Entry fixes address ([corpus/README.md](../corpus/README.md#a-second-corpus-after-the-entry-fixes-lp-aax)). | The new causes it found (LP-244 to LP-249) stay in the backlog, as candidates for the G2 window. |

### Decided (10 December 2026, at Gate G2)

| # | Decision | Consequences |
|---|---|---|
| — | **Gate G2 passed**, by the product owner's judgment (LP-254), before the window's end on 28 December. | Quality was measured: false positives are at most 0.6% of links. Use and value rest on what teams testing LineagePilot told the owner offline: its reviews drove comments on their pull requests and improved their impact analysis. Nothing was filed through the `decision` form. The work continues into phases 10 and 11 ([design_next_phase.md](design_next_phase.md) §10), in the plan's order, since Q1 is unanswered. |

### Decided (31 December 2026, for the CI Action)

The owner approved these as recommended, for task 12.1 of [implementation_plan_final_phases.md](implementation_plan_final_phases.md).

| # | Decision | Consequences |
|---|---|---|
| D-15 | **The CLI reaches CI through PyPI.** The public repository's release run publishes `lineagepilot-core` at the extension's version, with PyPI's trusted publishing from the `registries` environment, so no token is stored. A package named `lineagepilot` requires it at the same version, so `pip install lineagepilot` works and no one else can take the name. | The owner adds a pending publisher on PyPI for each of the two. `verify_release.py` checks both versions on PyPI. The Action installs the core with `--require-hashes`, from hashes it carries. The CLI works in any CI, not only GitHub's. |
| D-16 | **The Action never runs dbt.** The user's workflow builds the manifest. The Action takes its path, `manifest` (default `target/manifest.json`), and an optional `baseline-manifest`. | No adapter, profile or warehouse credentials reach the Action, and none of the pull request's macros run beside them. The docs give a workflow that saves main's manifest as the next pull request's baseline. Without a baseline, columns are compared with `catalog.json` or not at all, as in the editor. |
| D-17 | **One comment, edited on each push, and the job summary on every run.** An input fails the job on a chosen finding, and is off by default. | The comment needs `pull-requests: write`. A pull request from a fork gets a read-only token, so it gets the summary alone, and the summary says why. The docs never suggest `pull_request_target` with the pull request's own checkout, which gives a fork's files a token that can write. |
| D-18 | **The Action is free, under MIT, and released with 1.0.** | A paid tier, if one comes, would be a hosted service, as D-5 leaves room for, and is not part of 1.0. The business model stays undecided. |
| D-19 | **The Action has its own public repository, `arrufus/lineagepilot-action`**, because GitHub Marketplace lists an action only from a repository of its own. | Its source and tests stay in this repository, under `action/`. Each release copies what the action runs there, with a `core.txt` that pins that version's `lineagepilot-core` by its SHA-256. It tags the version and moves the major version's tag to it: `v0` while LineagePilot is 0.x, then `v1` (`extension/scripts/action_release.py`, the release's `action-repository` job). The tests stay here, beside the fixtures they need. Listing it on the Marketplace is the owner's step: GitHub asks the publisher to accept its terms. |

### Open

| # | Decision | Recommendation |
|---|---|---|
| D-2 | Python sidecar or TypeScript rewrite | **Python sidecar** (section 4.2). Spikes S1 and S2 confirm or overturn this at gate G0. |
| D-6 | How far to support Fusion | Support Fusion manifests. Revisit Python-free operation if Fusion-only users are a large share of the beta. |

---

## 16. Risks

| Risk | Likelihood / impact | Mitigation |
|---|---|---|
| The official dbt extension adds cross-tool impact | Medium / High | Validate the wedge at G0, ship the review early, keep dbt Core support. |
| Fusion-only users have no Python | Medium / Medium | uv-managed interpreter with consent. A stable protocol keeps a later port possible. |
| Jinja-heavy models with no compiled SQL | High / Medium | Column lineage shows `unknown`; prompt the user to compile; state this coverage in the review. |
| Dynamic DAGs defeat static analysis | High / Medium | Annotation files, explicit unknowns, and the live REST mode after the MVP. |
| A dependency is not pure Python | Low / Medium | Spike S1. Replace it, make it optional, or fall back to platform-specific VSIXs. |
| Large graphs are slow in the webview | Medium / Low | Depth caps, clustering by layer, and lazy expansion. |

---

## Sources

- **[S1]** dbt Fusion supported features: <https://docs.getdbt.com/docs/fusion/supported-features>
- **[S2]** dbt VS Code extension: <https://www.getdbt.com/lp/vs-code-extension>
- **[S3]** dbt Power User: <https://github.com/AltimateAI/vscode-dbt-power-user>
- **[S4]** Altimate Code Actions: <https://github.com/AltimateAI/altimate-code-actions>
- **[S5]** Cartographer: <https://pypi.org/project/brownfield-cartographer/0.9.0/>
- **[S6]** Airflow VS Code extension: <https://github.com/necatiarslan/airflow-vscode-extension>
- **[S7]** Microsoft Python tools extension template: <https://github.com/microsoft/vscode-python-tools-extension-template>
- Commercial review: *Data Capsule Code & Commercial Review*, 1 November 2026, findings F05–F13.
