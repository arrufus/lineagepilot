# Dagster held-out corpus

Twelve public repositories that run dbt from Dagster, labelled by hand with the links a careful person expects. The Dagster reader was measured on them once, after it was frozen, on 22 November 2026 (task 8.9).

| | |
|---|---|
| Repositories | 12, three from each of four searches |
| Links | 110: 109 `resolved`, 1 `unknown` |
| Marked `UNSURE:` | 2 |
| Candidates turned down | 16 |

The selection record is [repos.json](repos.json). The labels are in [labels/](labels/), one file per repository.

## The result

**On 110 links in 12 unseen repositories, the frozen reader got 16 right with its default setting: a miss rate of 85.5%. In the folders the labels name, it got 8 right: 92.7%. It made no false positives.**

It was never wrong. But for most links it said nothing at all:

| What the reader did | Default setting (the whole workspace) | | The labels' folders | |
|---|---|---|---|---|
| Correct: right unit, project and model set | 16 | 14.5% | 8 | 7.3% |
| Said "unknown", at the line that caused it | 25 | 22.7% | 18 | 16.4% |
| Said nothing at all | 69 | 62.7% | 84 | 76.4% |
| Wrong (a model set, a project, or a unit's identity) | 0 | | 0 | |
| False positives: a link where there was none | 0 | | 0 | |
| Unknowns no label expects | 14 | | 14 | |

So the reader would not mislead a reviewer: every link it gave was right. On repositories like these it would rarely help one, and, unlike the Airflow scanner on its first corpus, it mostly does not say what it could not read. The silent links break the definition of done ("every unknown at the line that caused it").

| Reader | Correct | Miss rate | Sample |
|---|---|---|---|
| **Phase 8, frozen, default setting** | **16 of 110** | **85.5%** | **12 repositories, labelled blind** |
| Phase 8, frozen, the labels' folders | 8 of 110 | 92.7% | The same, with `lineagePilot.dagster.paths` set to each label's folders |
| Default setting, without the 2 labels marked `UNSURE:` | 16 of 108 | 85.2% | |
| Default setting, without `edwinweber/dbt_duckdb_demo_public` | 16 of 57 | 71.9% | One repository holds 53 of the 110 links, and none of them is right |
| Airflow, Phase 5, for comparison | 17 of 106 | 84.0% | [../airflow/](../airflow/README.md) |
| Airflow, the Entry phase, for comparison | 15 of 35 | 57.1% | [../airflow/fresh/](../airflow/README.md#a-second-corpus-after-the-entry-fixes-lp-aax) |

By unit, with the default setting:

| Unit | Links | Correct | Miss rate |
|---|---|---|---|
| `dbt_assets` | 17 | 8 | 52.9% |
| `job` | 28 | 3 | 89.3% |
| `schedule` | 9 | 2 | 77.8% |
| `asset` (downstream of dbt) | 52 | 3 | 94.2% |
| `dbt_cli` | 4 | 0 | 100% |

Five repositories are fully right with the default setting: `srdp-hub/srdp` (4 of 4), `shawnmartin-py/plex-ingest` (5 of 5), and three with one link each. All 16 correct links are `heuristic`: no repository commits a dbt manifest, so each project is read through the stand-in manifest. In the default scan, one correct link has a different set of seeds or snapshots from its label.

## Why it misses

Every link's outcome is in [results/rescored.json](results/rescored.json). With the default setting, the 94 misses have these causes:

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 48 | Jobs (10), schedules (2) and downstream assets (36) over dbt assets the reader could not read: `edwinweber`'s, below | **Nothing** | LP-ios |
| 12 | An asset built by a factory imported from another workspace file, `build_dc_export_asset(...)` | **Nothing** (11), unknown under another name (1) | LP-9zx |
| 7 | Jobs made in a `for` loop by a factory | Unknown (`loop_or_factory`) | LP-8yt |
| 5 | Jobs that run dbt only through an asset that calls the dbt CLI, and their schedules | **Nothing** | LP-3d5, now unknowns ([below](#the-last-silent-cases-lp-3d5)) |
| 5 | dbt assets from a repository decorator that wraps `@multi_asset(specs=build_dbt_specs(...))` | Unknown (`python_dbt_call`, on the code location) | LP-9kf |
| 4 | Python that runs dbt itself, with a literal command (`dbt_cli`) | Unknown (`python_dbt_call`), by design (task 8.8) | LP-8yt |
| 4 | Two jobs that select a component's assets by group or key, where its `translation` sets the group with a Jinja `{% if %}`, and their schedules | Unknown (`custom_translator`; `not_literal` for the schedules) | LP-8yt |
| 4 | `@dbt_assets` whose manifest path comes from a helper, `path_config.DBT_DIR.joinpath(...)`, and the job and schedule over them | Unknown (`not_literal`) | LP-8yt |
| 3 | `load_assets_from_dbt_project` inside a `@repository` function, and the job and schedule over it | **Nothing** | LP-xpx |
| 1 | A short module trips "expression nesting too deep for the static evaluator", reported as a problem at line 0 | **Nothing** at the line | LP-odu |
| 1 | Expected unknown: a custom component type whose `AssetSpec` deps name dbt assets | **Nothing** | LP-3d5, now found ([below](#the-last-silent-cases-lp-3d5)) |

**The labels' folders did worse than the default** by 8 links (LP-ms8, now fixed: [below](#a-narrowed-setting-lp-ms8)). Set to a package folder such as `src/plex_ingest`, `lineagePilot.dagster.paths` leaves out the `pyproject.toml` with `[tool.dg]` and the `workspace.yaml` at the repository's root. Then `{{ project_root }}` cannot be filled, code locations are named after files, and jobs lose their location's dbt assets. A user who narrows the setting gets the worse figure.

**The unknowns no label expects** are 13 assets upstream of dbt in `DevelopmentFinanceObservatory/pipelines`, whose deps name keys that no asset is known to make, and one job in `srdp-hub/srdp` (LP-8yt).

### How to read the number

- **No false positives** keeps the reader under G2's ceiling of 2%, so by the plan's rule it may ship turned on. Whether to keep a reader with this miss rate is the product owner's decision at the phase exit (design_next_phase §12: "Drop a reader whose corpus result is poor rather than carry it").
- **One repository is half the corpus.** `edwinweber/dbt_duckdb_demo_public` has 53 of the 110 links, and 48 of them miss for one reason. Without it, the default setting gets 16 of 57.
- **The labels are demanding.** They count what a careful person can work out from the whole repository: factories read by hand, loops expanded, and a dbt CLI command's selection. The reader reads definitions as syntax, by design, and a factory or a loop is an unknown.
- **Only 1 link expected unknown,** so this says little about how the reader handles links it should not resolve.

## How it was run

1. **The labels came first.** They were committed unread by the reader's author (`8f0441f`, PR #22), before any Dagster reader code.
2. **Frozen, then read.** The reader's hash was recorded in [tool.py](tool.py) and committed (`111c47f`) before the scorer was written and before anyone on the scanning side opened a label or a repository:

   | | |
   |---|---|
   | Reader | `readers/dagster/`, `readers/common/`, and the YAML, JSON and annotation parsers, at `be8453e` |
   | `reader_sha256` | `ecb8dfdaebd77dd79e6a8c21e914b08614e5a466bd91240abaaa9961882d3136` |
   | Scorer | [tool.py](tool.py), written from the label format above (`861f586`) |
   | Run | [results/first.json](results/first.json), the first and only run of the reader on that hash |

3. **A scorer bug, found reading the run.** The scorer had left out the unknowns the reader puts on a whole code location, where it found no asset to put them on. They are still at a line, so they answer a label at that place. The fix (`ee91e2b`) changed only miss reasons and unknown counts: 5 links in each scan went from "not found" to "only an unknown at its place", and no link's outcome changed between correct and miss. [results/rescored.json](results/rescored.json) is the same reader on the same clones, scored with the fix, and is the result reported here.
4. **The reader was not changed.** Both runs record the frozen hash.

To reproduce, check out `ee91e2b` and:

```sh
export UV_PYTHON_PREFERENCE=only-managed
uv run --project packages/core python corpus/score.py fetch dagster
uv run --project packages/core python corpus/score.py hash dagster      # ecb8dfda…3136
uv run --project packages/core python corpus/score.py run dagster my-run
```

## After the freeze

The plan's definition of done forbids silence, so the four causes that left links silent were fixed before 0.4.0 (LP-ios, LP-9zx, LP-xpx, LP-odu, PR #36). Each pattern is now read, or an unknown at the line that causes it:

- **A decorator of the workspace's own that makes dbt assets** (`edwinweber`): a function under a decorator the reader does not know, whose body runs dbt through a dbt resource's `cli`, is a dbt asset definition that cannot be read (`wrapper`). The jobs, schedules and assets built on it, or that select every asset, or by key or by group, in its code location, are unknowns, not left out.
- **A factory imported from another file** (`DevelopmentFinanceObservatory`): each call is a definition of its own, in the calling file's code location. All of one factory's assets had one key, and all but one were dropped as duplicates.
- **A `@repository` function** (`flyanakin`): it is read as Dagster runs it, and what it returns is loaded. A legacy loader wrapped in `with_resources` takes its variable's name. A legacy loader's default groups changed between dagster-dbt versions, so a job that selects by group over one is an unknown when it matches none.
- **A package that imports from itself** (`lelouvincx`): `from . import x` in an `__init__.py` is the submodule `x`. The shared evaluator recursed until Python stopped it. The DAG scan's output is unchanged on both Airflow corpora but for 83 spurious records of this in a virtualenv one repository commits, and both score as before.

With the default setting:

| | Frozen | After |
|---|---|---|
| Correct | 16 | 18: `flyanakin`'s and `lelouvincx`'s definitions, which were silent |
| Unknown, at the line | 25 | 86 |
| Silent | 69 | 6: LP-3d5's two patterns, filed as P2 |
| Misses | 94 (85.5%) | 92 (83.6%) |
| False positives | 0 | 0 |
| Unknowns no label expects | 14 | 44 |

In the labels' folders, 10 are correct (90.9% missed) and 22 silent: LP-3d5's 6, and 16 jobs and schedules in `Odunpo`, `vbalalian`, `Cam0505`, `plex-ingest` and `flyanakin`. A narrowed setting leaves out the `workspace.yaml` or the `dg` project's `pyproject.toml` that names their code location, so each is put in a location of its own file, where there is no dbt asset for it to select (LP-ms8).

The extra unknowns no label expects, 30 with the default setting, are the cost of not being silent. In the labels' folders, where each one is recorded, there are 25 more (39, from 14):
- 11 are assets that `DevelopmentFinanceObservatory`'s factories make, whose dependencies cannot be read, which the duplicate keys had hidden;
- 10 are jobs in `edwinweber` that select by group, in a code location whose dbt asset definitions cannot be read, so they may run them, and 2 are its assets;
- 2 are elsewhere: an asset in `Odunpo` and a schedule in `flyanakin`.

None is a false positive.

[results/after-silent-fixes.json](results/after-silent-fixes.json) has this run, on the reader `efa4a424…27f2` at `046aa6f`. **It is not a new out-of-sample result:** the fixes were made after reading this corpus, so a reader tuned on it needs a fresh corpus to measure it, as the Airflow reader had. Nothing else was tuned: the other causes in [Why it misses](#why-it-misses) are filed, not fixed.

### The shared dbt commands (task 10.3)

Task 10.3 moved the Airflow reader's code for dbt commands to `readers/common/dbt_commands.py` (LP-85x). The Dagster reader takes only its list of the node types dbt can select, which is the list it had. [results/shared-dbt-commands.json](results/shared-dbt-commands.json) equals [results/after-silent-fixes.json](results/after-silent-fixes.json), apart from the commit and the reader's hash. The reader's whole output was also compared, byte for byte, with the code on `main` before the change: both scans of every repository, and impact-shop's Dagster files. None of it changed.

### The shell parser and selector (task 10.3)

Task 10.3 taught the shared selector `group:`, `access:`, `version:` and `state:modified` (LP-nrk). The Dagster reader runs its definitions' selections through it. [results/shell-and-selector.json](results/shell-and-selector.json) equals [results/shared-dbt-commands.json](results/shared-dbt-commands.json), apart from the commit and the reader's hash. The reader's whole output was also compared, byte for byte, with the code on `main`: both scans of every repository, and impact-shop's Dagster files. None of it changed.

### The bundle pieces (task 10.3)

Task 10.3's last shared pieces are for Databricks bundles and GitHub workflows (LP-96p). The Pipelines view now takes a task's pipeline only from its `pipeline` property, which every Dagster node sets, and never from its ID. [results/bundle-pieces.json](results/bundle-pieces.json) equals [results/shell-and-selector.json](results/shell-and-selector.json), apart from the commit and the reader's hash. The reader's whole output was also compared, byte for byte, with the code on `main`: both scans of every repository, and impact-shop's Dagster files. So were impact-shop's whole graph and its Pipelines view, with every reader on. None of it changed.

### The last silent cases (LP-3d5)

The six links that were still silent with the default setting were two patterns. Both are now unknowns:

- **A job whose only dbt is an asset that runs dbt from Python** (`Cam0505`, 4 jobs and a schedule). The asset was already a `python_dbt_call` unknown, but a job over it was left out, as a job that selects no dbt asset is. Such a job is now an unknown at its line that names the asset (`it runs dbt_geo_models, an asset that runs dbt from Python`), and so is its schedule. A job that also selects dbt assets keeps their nodes and says it may run more.
- **A component of a type of the workspace's own** (`vbalalian`'s `CustomOmniComponent`). It was not mentioned. When the project has dbt asset definitions, a `defs.yaml` whose `type` is a class found in the workspace is now a `wrapper` unknown about its assets, at the file's line. That answers the one label that expects an unknown. A type whose module names `DbtProjectComponent` may make dbt assets, so it is a dbt asset definition that cannot be read. A library's component type, such as Sling's, is still left out.

With the default setting:

| | Before | After |
|---|---|---|
| Misses | 92 (83.6%) | 91 (82.7%) |
| Silent | 6 | 0 |
| Unknown, at the line | 86 | 91 |
| Expected unknown found | 0 of 1 | 1 of 1 |
| False positives | 0 | 0 |
| Unknowns no label expects | 44 | 44 |

In the labels' folders, misses go from 100 to 99 and silent links from 22 to 18. All 18 are LP-ms8's: the narrowed setting leaves out the `workspace.yaml` that names their code location. That now includes `Cam0505`'s `beverage_dim_job` and its schedule.

[results/after-silent-cases.json](results/after-silent-cases.json) has this run, on the reader `dac8f23d…7e9f` at `4512f9f`. It is not out of sample either.

### A narrowed setting (LP-ms8)

The labels' folders did worse than the default because a narrowed `lineagePilot.dagster.paths` left out the files that name code locations: the `pyproject.toml` with `[tool.dg]` and the `workspace.yaml` above the folder. When the folders hold Dagster files, the reader now also reads those files, with `dagster_cloud.yaml`, in the folders above them, up to the workspace's own.

In the labels' folders:

| | Before | After |
|---|---|---|
| Correct | 10 | 18 |
| Misses | 99 (90.0%) | 91 (82.7%) |
| Silent | 18 | 0 |
| False positives | 0 | 0 |
| Unknowns no label expects | 39 | 35 |

These now equal the default setting's figures, except that `DevelopmentFinanceObservatory`'s narrower folder gives 9 fewer unexpected unknowns. Eight links are now right:
- `plex-ingest`'s five;
- a definition each in `DevelopmentFinanceObservatory` and `vbalalian`, whose `{{ project_root }}` is now filled;
- `DevelopmentFinanceObservatory`'s export asset.

Of the 18 silent links, `plex-ingest`'s job and schedule are among the eight, and the other 16 are now unknowns at their lines.

[results/after-narrowed-paths.json](results/after-narrowed-paths.json) has this run, on the reader `87671af4…e57b` at `f0e8de0`. It is not out of sample either.

### A decorator over `build_dbt_specs` (LP-9kf)

`edwinweber`'s five dbt asset definitions are made by a decorator of its own, `_dbt_multi_asset(select=…, name=…)`. It returns `multi_asset(name=name, specs=specs)` of dagster-dbt's `build_dbt_specs(manifest=…, select=select, exclude=DBT_DEFAULT_EXCLUDE, …)`, with each spec given extra `deps` by `merge_attributes`. They were `wrapper` unknowns, and so was every job over them. The reader now follows the decorator's call with its arguments, so each is a dbt asset definition with the selection it gives `build_dbt_specs`, named by the multi_asset's `name`. Specs changed one by one stay the same specs only when what changes leaves their keys and groups alone (`deps`, `tags`, `metadata`, `owners`, `kinds`, `description`).

| | Before | After |
|---|---|---|
| Correct | 18 | 27: `edwinweber`'s 5 definitions, 3 jobs and a schedule |
| Misses | 91 (82.7%) | 82 (74.5%) |
| False positives | 0 | 0 |
| Unknowns no label expects | 44 | 44 |

It is the same in the labels' folders. `edwinweber` still misses 44 of its 53 links. 35 are assets that a loop makes (`loop_or_factory`); 7 jobs and a schedule build their dbt selection with `" ".join(…)` of a list of model names, which the evaluator did not work out (`not_literal`, LP-90cq, now fixed: [below](#lists-worked-out-lp-90cq)); one asset's `deps` is a comprehension. Its custom translator, `DddDbtTranslator`, hides the definitions' keys, so jobs and assets that name them would be `custom_translator` unknowns even when the rest is read.

### Lists worked out (LP-90cq)

`edwinweber`'s 7 jobs and a schedule select `" ".join(configuration_variables.MODELS)`, or `_dbt_select_with_cv(names)`, which is `" ".join(names + [f"{m}_cv" for m in names])`. The module of constants makes some of its names with a comprehension over another module's helper, `normalize_danish_name(...)`. The shared evaluator now works out a comprehension over literal lists and dicts, a dict's `keys()`, `values()` and `items()` included, when all it makes is data: strings, numbers, paths, and lists and dicts of them. It stops at 1,000 values. Anything else is the unknown it was. A module read for its constants may follow another module's helper, one level, and keeps what it returns only when that is data. `str.replace()` with a count, `str.startswith()` and `str.endswith()` are worked out too. A value made from an environment variable's default keeps its confidence and its note through `.split()`, `.join()` and `.format()`.

| | Before | After |
|---|---|---|
| Correct | 27 | 35: `edwinweber`'s 7 jobs and a schedule |
| Misses | 82 (74.5%) | 74 (67.3%) |
| False positives | 0 | 0 |
| Unknowns no label expects | 44 | 44 |

It is the same in the labels' folders. The Airflow, Databricks and GitHub Actions corpora score exactly as before, link for link. `edwinweber` still misses 36 of its 53 links: 35 assets that two factory functions make (`loop_or_factory`, LP-8yt), and an asset whose `deps` is a comprehension of `AssetKey`s, which is not data. A job over a selection built on an environment variable's default resolved, but as `inferred` and with no note: the Dagster reader did not carry a selection's confidence (LP-aw2c, now fixed: [below](#a-selection-built-on-a-guess-lp-aw2c)). [results/after-comprehensions.json](results/after-comprehensions.json) has this run, on the reader `a545c0d7…8873`, this change on `17d8b3b`. It is not out of sample.

[results/after-build-dbt-specs.json](results/after-build-dbt-specs.json) has this run, on the reader `9f5c5dbd…81bb` at `bf4254e`. It is not out of sample either.

### A for-loop or a comprehension over a literal list (LP-nle4)

Two things now run once for each item, as Python runs them:
- a `for` over a literal list, tuple, set or dict, or over a dict's `items()`, `keys()` or `values()`, of up to 100 items;
- a list, set or generator comprehension over one that makes a definition, a job, a schedule, an asset or a spec.

Each pass's result is its own, with a key of its own, so a job that selects two of them runs both. Before, a comprehension was worked out only when everything it made was plain data (LP-90cq). The Databricks reader already ran such loops for a pipeline's datasets (LP-7qk).

| | Before | After |
|---|---|---|
| Correct | 35 | 35 |
| Misses | 74 (67.3%) | 74 (67.3%) |
| False positives | 0 | 0 |
| Unknowns no label expects | 35 | 33 |

36 rows changed, all in `edwinweber`, and none became right:
- **35 export assets** come from `[_make_export_silver_asset(name) for name in _ALL_SILVER_TABLES]` and its gold twin. They are now each read, with the key each reads.
- **`barrier_dbt_gold_complete`** has a `deps` comprehension of `AssetKey`s, now read the same way.

Each is still an unknown, but the unknown is now the real one. Before, it was `loop_or_factory`. Now it is `custom_translator`, which names the dbt asset definitions whose keys might be the ones read: their keys come from a `DagsterDbtTranslator` of the repository's own. With the default folders it is the same, and the unknowns no label expects go from 44 to 42.

`Odunpo/lakehouse-prototype`'s jobs are unchanged: they come from a loop over `conf.create_job_configurations(asset_configs)`, worked out when Dagster loads, and are still `loop_or_factory` unknowns. The Airflow, Databricks and GitHub Actions corpora score exactly as before, link for link.

[results/after-literal-loops.json](results/after-literal-loops.json) has this run, on the reader `0e6cd803…d736` at `077d8a9`. It is not out of sample either.

### A translation's `{% if %}`, and snapshots in YAML (LP-8yt)

LP-8yt listed four kinds of unknowns this corpus found that could be narrowed. One is done:
- **`vbalalian/estore-analytics`'s** component sets `group_name` to `{% if node.get('resource_type') == 'snapshot' %}dbt_snapshots{% else %}dbt_models{% endif %}`. A key or group template may now choose its text with `{% if %}`, `{% elif %}` and `{% else %}` on one field of the node, so the template is rendered for each node. That alone made `dbt_job` and its schedule right. The snapshot job and its schedule select the snapshots by key, and the repository has no `target/manifest.json`. The stand-in manifest read only `{% snapshot %}` blocks, and these snapshots are written in YAML, as dbt 1.9 allows. So those two would have gone from an unknown to nothing. The stand-in now reads a snapshot written in YAML, with its config, and both are right. The definition's own row now matches its other nodes too, as the snapshots are among them.

| | Before | After |
|---|---|---|
| Correct | 35 | 39 |
| Misses | 74 (67.3%) | 70 (63.6%) |
| False positives | 0 | 0 |
| Other nodes wrong | 1 | 0 |

The other three are left as they are:
- **`Cam0505/4DStack`'s** manifest is `DBT_DIR.joinpath("target", "manifest.json")`. `DBT_DIR` is under `get_project_root()`, which checks which of three folders exists when the code runs. One is a container's path, one is the folder above the repository, and one is the working directory. The code does not say which one holds the project. Its assets that run dbt through `context.resources.dbt.cli([...])` with a literal command stay `python_dbt_call` unknowns. Reading such a command is LP-8m3w. Here the resource's project is that same `DBT_DIR`, so they would stay unknowns with a narrower reason.
- **`Odunpo/lakehouse-prototype`'s** jobs are made from a YAML file that its code opens when Dagster loads it, through pydantic models and two factories. Reading a file the code opens at load time waits on the owner's decision 141 (LP-gxbd, LP-kgrb).
- **`DevelopmentFinanceObservatory/pipelines`'s** 12 misses are assets that its own factories make from built specs. One dependency of each is a starred element of a value worked out in Python.

The Airflow, Databricks and GitHub Actions corpora, fresh and original, score exactly as before, link for link. [results/after-yaml-snapshots.json](results/after-yaml-snapshots.json) has this run, on the reader `81cc0510…83b3` at `031ceec`. It is not out of sample.

### A factory that defines a generator (LP-jd7k)

The shared evaluator took a function for a generator when a `yield` was anywhere in it, even in a function defined inside it. So a factory that defines an asset whose body yields, and returns it, was never run: what it made was not read, and nothing was said of it. A function is now a generator only for a `yield` of its own, as Python decides it. The change was made for dlt's corpus, where Dagster's `@dlt_assets` is defined in such factories.

| | Before | After |
|---|---|---|
| Correct | 39 | 39 |
| Misses | 70 (63.6%) | 70 (63.6%) |
| False positives | 0 | 0 |
| Unknowns no label expects | 33 | 41 |

No row changed. The 8 new unknowns are all in `DevelopmentFinanceObservatory/pipelines`, one for each call of `build_raw_table_assets(...)`, and say "the asset's key is not known here". The factory's `@multi_asset` names its specs' keys `raw_table.asset`, an attribute of the dataclass instances it is given, which the evaluator does not follow. The labels list these raw-table assets as out of scope, upstream of the dbt sources. Before, the reader said nothing of them. With the default folders the unknowns no label expects go from 42 to 50.

The Airflow corpora, fresh, original and assets, and the Databricks and GitHub Actions corpora score exactly as before, link for link. [results/after-generator-factories.json](results/after-generator-factories.json) has this run, on the reader `7bdddd5b…3b76`, this change on `1061c31`. It is not out of sample.

## How it was chosen

1. Four GitHub code searches, run on 2026-11-20 in this order, 50 hits each:
   1. `"from dagster_dbt import" dbt_assets language:Python`
   2. `DbtProjectComponent` in files named `defs.yaml`
   3. `load_assets_from_dbt_project language:Python` (the older dagster-dbt API)
   4. `dagster_dbt define_asset_job language:Python`
2. Hits were taken in the order returned. None was skipped for being easy or hard.
3. A repository was taken only if it uses Dagster with dagster-dbt (or runs dbt from Dagster code), holds its dbt project itself, is not in the `dagster-io` organisation, is not a fork, and is not a copy of a Dagster or dbt Labs tutorial or example.
4. As in the Airflow corpora, a repository whose files total over 200 MB at HEAD was turned down as too large to fetch for scoring.
5. Each search stopped at its third repository. The stopping points, the hits passed over and the 16 candidates turned down, with reasons, are in [repos.json](repos.json).
6. Each repository is pinned to the HEAD commit of its default branch when it was chosen.
7. The repositories were fetched as data, the way [../score.py](../score.py) `fetch` does. The sandbox refused `git -c` options, so fetch and checkout ran in fresh repositories with only git's `.sample` hooks and no global hooks path, and LFS smudging was turned off with `GIT_LFS_SKIP_SMUDGE=1`. Nothing from a repository was imported, executed or installed.

## How it was labelled

1. **Blind.** The labeller read only the corpus layout, the scorer, the Airflow corpora's method and format, and the repositories' own files. It did not read the reader, its design or its tests.
2. **Every unit in the Dagster code.** Each dbt asset definition, job, schedule, downstream asset and dbt CLI call found in the Dagster code is a link, registered or not. Units made in a loop are one link each.
3. **Dagster's rules, from Dagster's source.** dagster-dbt's defaults were read from its source at the pinned versions: the default select `fqn:*`, seeds and snapshots as assets, no asset for an ephemeral model, the default asset key `[schema, name]`, the old default group `fqn[1]`, the default schedule name `<job>_schedule`.
4. **dbt's rules, from the project files.** Model sets were worked out with a script of the labeller's own. It reads `dbt_project.yml`, SQL `config()` blocks, YAML properties and `ref()`/`source()` calls, and applies dbt's selection syntax. Every set was then checked by eye.
5. **Unknown only when the files cannot tell.** One link is `unknown`: its assets come from a service's state outside the repository.
6. The conventions for names, lines, factories and registration are listed in [repos.json](repos.json).

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "scan": {"paths": ["<folders holding the Dagster code, relative to the root>"], "workspace": "."},
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "dagster_pins": {"dagster": "<as written, or null>", "dagster-dbt": "<as written, or null>"},
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": [
    {
      "id": "<unit>:<name>, unique in this repository",
      "unit": "dbt_assets | job | schedule | asset | dbt_cli",
      "api": "<the construct, e.g. @dbt_assets, DbtProjectComponent, load_assets_from_dbt_project, define_asset_job, ScheduleDefinition, @asset deps>",
      "name": "<function, job, schedule or asset name, or the defs.yaml's folder>",
      "file": "<path>", "line": 0,
      "registered_in": "<the file whose Definitions (or repository) includes it, or null if it is not registered>",
      "project_path": "<the dbt project folder>", "package": "<the dbt project's name>",
      "selection_as_written": "<select/exclude, the job's selection or the command, verbatim; or null>",
      "deps_as_written": ["<for unit asset: its deps as written>"],
      "expect": "resolved | unknown",
      "unknown_reason": null,
      "models": ["<model names, not unique IDs>"],
      "other_nodes": [],
      "reason": "<how it was worked out; starts with UNSURE: when unsure>"
    }
  ]
}
```

The units:

| `unit` | What it is | `models` means |
|---|---|---|
| `dbt_assets` | A definition of dbt assets: an `@dbt_assets` function, a `DbtProjectComponent` in a `defs.yaml`, `load_assets_from_dbt_project`, or another dagster-dbt construct | the models whose assets it defines, after its select and exclude |
| `job` | A job that runs dbt: `define_asset_job` over dbt assets, or one that runs a `dbt_cli` asset | the models it materialises |
| `schedule` | A schedule whose job runs dbt | the models it runs |
| `asset` | A non-dbt asset that depends directly on a dbt asset | the models it depends on directly |
| `dbt_cli` | An op or asset that runs the dbt CLI itself, outside dagster-dbt's asset definitions | the models its command selects |

Seeds and snapshots go in `other_nodes`, as `seed.<name>` and `snapshot.<name>`. Sources are never models. A link with `"expect": "unknown"` has an `unknown_reason` and empty `models`. Sensors, automation conditions, asset checks, assets upstream of dbt and Dagster code unrelated to dbt are listed in `out_of_scope`, not in `links`.

Counts by unit: 17 `dbt_assets`, 28 `job`, 9 `schedule`, 52 `asset`, 4 `dbt_cli`. Four links are not registered in any `Definitions`.

## Limits

- **One labeller, not two.** Nobody checked the labels independently. 2 are marked `UNSURE:`.
- **Model sets are stand-ins.** No repository commits a dbt manifest, so every set comes from the project files through the labeller's script. Where a model's `ref()` sits inside a macro, the script cannot see it; no label here depends on such an edge.
- **One repository dominates.** `edwinweber/dbt_duckdb_demo_public` holds 53 of the 110 links, 36 of them assets made in loops by two factories. Read pooled results per repository too.
- **Almost no rightly unknown links.** Only 1 link expects `unknown`, so the corpus says little about how the reader handles links it should not resolve.
- **Some repositories pin nothing.** Two list `dagster` and `dagster-dbt` without versions, and two others pin different versions in different files. Their labels use the rules of the versions read; for these projects the versions give the same sets.
- **The fetch differed slightly** from `score.py` (hooks and LFS, above). The files checked out are the same.
- **Factories were resolved by reading them.** Labels for units built by repository helpers (export assets, job factories, model lists derived from constants) come from reading those helpers and the data they read in the repository, not from running them.

### A selection built on a guess (LP-aw2c)

The Dagster reader took a job's confidence from its dbt assets alone. A job whose selection came from an environment variable's default was `inferred`, with no note, as in `build_dbt_asset_selection([shop], dbt_select=os.getenv("MODELS", "stg_orders"))`. Each selection is now as sure as the values it is made from, and it keeps their notes. Those values are a selection string, `dbt_select`, `dbt_exclude` or `dbt_selector`, a key, a group, or a depth. The confidence and notes pass through `|`, `&`, `-`, `.upstream()` and `.downstream()` to the job and to its schedule. An asset definition a selection names is not counted here, because the job already takes its assets' confidence. Every corpus scores exactly as before, link for link: none of its labelled jobs is built on a guess.

### A branch an environment variable's default skips (LP-km8q)

The shared evaluator takes the branch that an environment variable's default chooses, as in `if os.getenv("DBT_ON", "false") == "true":`. The Dagster reader read nothing of the other branch and said nothing about it: a `@dbt_assets` there gave no definition and no unknown. Each dbt definition in such a branch is now an unknown at its line, as one under a test on a variable with no default already was. That covers `@dbt_assets` and the `load_assets_from_dbt_*` loaders, and the unknown names the test. The branch is not read, as Airflow's is since LP-246: a definition belongs to the whole code location, so reading one would change what every job there selects. Every corpus scores exactly as before.
