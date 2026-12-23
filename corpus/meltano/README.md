# Meltano held-out corpus

Twelve public repositories that hold a Meltano project and a dbt project, where Meltano runs the dbt project or loads the tables its sources read. Each is labelled by hand with the links a careful person expects: from each stream a Meltano extractor emits and a loader writes to the dbt sources that read its table, and from each Meltano job task or schedule that runs dbt to the dbt nodes it runs. The labels were made blind, before any reader for Meltano was written.

| | |
|---|---|
| Repositories | 12: ten in pass 1, two from each of five searches, and two in pass 2 |
| Links | 56: 37 `meltano_stream`, 19 `meltano_dbt_run` |
| By `expect` | 50 `resolved` (31 streams, 19 dbt runs), 6 `none` (streams), 0 `unknown` |
| Marked `UNSURE:` | 3 |
| Candidates turned down | 6 |

The selection record is [repos.json](repos.json): the plan, the queries with every hit examined, the repositories, the rejections and the conventions. The raw search results are in [hits/](hits/). The labels are in [labels/](labels/), one file per repository.

## The result

Scored once on 22 December 2026 (task 11.7, LP-256.7), with the reader frozen at `bfa5058`, as `results/frozen.json`.

**On 56 units in 12 unseen repositories, the reader got 10 right: a miss rate of 82.1%. Of the 50 units that expect a link to dbt, it found 4. It made 4 false links, 7.1% of the links, over G2's ceiling of 2%.**

| What the reader did | Units | |
|---|---|---|
| Correct: exactly the labelled nodes | 4 | 7.1% |
| Correct: nothing, where nothing is right | 6 | 10.7% |
| A stream into `target-postgres`, whose naming it does not read | 24 | 42.9% |
| A dbt run through Meltano's legacy transformer, which it does not read | 15 | 26.8% |
| A stream of a wildcard selection, known only from the tap's catalog | 5 | 8.9% |
| A stream no job runs, in a project with several loaders | 1 | 1.8% |
| A dbt run whose project path matches no dbt project: an unknown at its line | 1 | 1.8% |
| False links: a stream or a table no label expects | 4 | 7.1% |

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **All 12 repositories** | **10 of 56** | **82.1%** | **4 of 50** |
| Without the 3 labels marked `UNSURE:` | 9 of 53 | 83.0% | 3 of 48 |
| Streams (`meltano_stream`) | 7 of 37 | 81.1% | 1 of 31 |
| dbt runs (`meltano_dbt_run`) | 3 of 19 | 84.2% | 3 of 19 |

Of the 4 links, 2 are `inferred` and 1 `heuristic`, by the weakest edge each rests on. The fourth is a dbt run in a project that holds no node of its own, which rightly builds nothing.

| Repository | Units | Correct | Misses | Links found | False links |
|---|---|---|---|---|---|
| GendarmerieNationale/barometre-numerique-etl | 15 | 0 | 15 | 0 of 15 | 0 |
| pnadolny13/meltano_example_implementations | 9 | 0 | 9 | 0 of 9 | 0 |
| Matatika/example-github-analytics | 7 | 4 | 3 | 0 of 3 | 0 |
| khadar1020/lana-bank | 7 | 0 | 7 | 0 of 7 | 0 |
| quantile-development/dagster-ext | 4 | 0 | 4 | 0 of 4 | 0 |
| sbalnojan/meltano-example-eltm | 3 | 0 | 3 | 0 of 3 | 0 |
| EJOOSTEROP/mimodast | 2 | 1 | 1 | 1 of 2 | 4 |
| Matatika/example-dbt-test-results-analytics | 2 | 1 | 1 | 0 of 1 | 0 |
| Matatika/matatika-examples | 2 | 2 | 0 | 1 of 1 | 0 |
| archiewood/analytics_monorepo | 2 | 2 | 0 | 2 of 2 | 0 |
| danthelion/airtag-locator | 2 | 0 | 2 | 0 of 2 | 0 |
| jsal13/mlops_toys | 1 | 0 | 1 | 0 of 1 | 0 |

### Why it misses

45 of the 46 misses have a reason the reader gives, but it gives it where no one sees it: the pipeline links to no dbt node, so it is left out of the graph, and its unknowns are only counted (LP-gowk). The one shown in the review is mimodast's, below.

- **24: `target-postgres`.** 23 streams in 5 repositories are loaded by its transferwise variant, the Hub's default, and 1 by Matatika's variant. The mapping note reads five loaders' naming, and these are not among them (D-ag; LP-9413).
- **15: the legacy dbt transformer.** A `transformers:` plugin (`dbt`, `dbt-postgres`, `dbt-bigquery`) run by `meltano elt --transform=run`, or by a legacy schedule's `transform: run`, in 5 repositories. The reader says it does not read what this runs (LP-sc5f).
- **5: wildcard selections.** lana-bank's extractors select `*.*` and `public-*.*`, so the streams are known only from the tap's catalog, and the schema the loader writes each one to depends on the stream's name. The reader says so.
- **1: no job runs the extractor.** In mlops_toys the project has two loaders, so which one loads the stream is not known. The reader says so.
- **1: the dbt project is not where the utility looks.** In mimodast, the dbt utility's project is `transform/`, but the project is in `meltano_transform/`, and only the Dockerfile copies it. The reader gives an unknown at `meltano.yml:207`, with the `path_map` annotation that answers it.

### The false links

All 4 are in mimodast's job `usgs-to-duckdb-rpt`. Its extractor `stg_usgs` selects `*.*` and configures one stream, `stg_usgs_earthquakes`, which the reader links rightly. It also linked the block, `heuristic`, to the four sources `gie_stage.stg_gie_storage`, `_company`, `_country` and `_region` in the same schema. Those are the streams of another extractor, `tap-rest-api-gie`, which no job runs. Under the proposed rule, a reader over 2% false positives does not ship turned on by default until that is fixed (LP-8c3m).

## After the freeze

### Streams a tap's config names, and other extractors' tables (LP-8c3m, 23 December 2026)

The 4 false links put the reader over G2's 2%, so they were fixed before 0.7.0. Two things changed:

- **A tap whose config names its streams.** Widen's `tap-rest-api-msdk` 1.4.2 makes one stream for each entry of its `streams` setting, named by its required `name`, and no other (`tap_rest_api_msdk/tap.py`, `discover_streams`). On that tap, and on a plugin that inherits from it, a wildcard now selects among those streams, by Meltano's rules, at the line of each name. So `stg_usgs`'s `*.*` sends `stg_usgs_earthquakes` alone, and is no longer D-ab's. A name from the shell, an entry with no name, or another variant leaves D-ab as it was.
- **Another extractor's tables.** D-ab's sources "that nothing else loads by name" now leave out the tables an extractor's streams would have when no job runs it and the project's several loaders leave which one loads them unknown.

The first is enough for mimodast; the second keeps such a table out of a wildcard that is still D-ab's. Nothing else in the reader was changed.

| | Frozen | After |
|---|---|---|
| Correct | 10 | 10 |
| Misses | 46 (82.1%) | 46 (82.1%) |
| Without the labels marked `UNSURE:` | 44 (83.0%) | 44 (83.0%) |
| Links to dbt found, of 50 | 4 | 4 |
| False positives | 4 (7.1%) | 0 |

Every link's outcome and reason is as before. `stg_usgs_earthquakes` is still linked `heuristic`, as its loader `target-duckdb-usgs` names no variant, so the Hub's default gives its naming. [results/after-configured-streams.json](results/after-configured-streams.json) has this run, on the reader `ca8d9ac5…920b` at `97dca4c`. **It is not a new out-of-sample result:** the fix was made after reading this corpus. The result to quote is the frozen one.

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`f65d90e`) before any scoring rule was written or a label read: `48a41a0c…`, over the reader, its linker and its table of the Hub, the shared reading code, the parsers it reads with, the dbt parser and the graph's model.
2. **The dbt graph.** No repository commits a manifest, so the scorer writes the one `dbt parse` would write from each project's files ([../dbt_files.py](../dbt_files.py)) and indexes it as the extension does. What the files cannot say, such as the database and schema, is in [targets.json](targets.json) with where each value was found. It was recorded from the repositories' files, and committed (`feaf72f`), before the reader was run on them. Packages are not installed, so a node that only a package defines is not in the graph.
3. **Some targets are stand-ins or guesses:**
   - `GendarmerieNationale/barometre-numerique-etl`: the profile takes its database and schema from a `.env` file that is not committed. The target holds the likeliest values: `cyberimpact_dwh`, the database the loader is given and the build script creates, and `analytics`, the dbt transformer's default schema.
   - `Matatika/example-dbt-test-results-analytics` and `Matatika/example-github-analytics`: no file gives the warehouse's database, which the Matatika platform supplies, so the variable's name, `TARGET_POSTGRES_DBNAME`, stands in. The target, `postgres_transferwise`, is the loader's namespace, which Meltano passes to the dbt transformer.
   - `Matatika/matatika-examples`: `example_local_data_import_workspace/transform` has no dbt transformer. Its database is a placeholder, `your_database`, and its schema a variable's name. Neither of the repository's two dbt projects holds a node of its own, so their targets change no link.
   - `khadar1020/lana-bank`: the dbt dataset is `dbt_${USER}`, and the sources' dataset `${USER}_dataset`, from the repository's `.envrc`. The user `user` stands in.
   - `EJOOSTEROP/mimodast`: the dbt project is in `meltano_transform/`. Only the Dockerfile copies it to `transform/`, where the dbt utility looks by default. The scorer does not tell the reader where the project is, so what the reader finds there is its own answer.
   - In the three Matatika repositories, the models are in git packages that are not installed. The graph has only what each project holds, and the links are scored on that.
4. **Scored on the graph.** For each dbt project a label names, the reader's scan runs once, with the default setting, the whole workspace, as the server runs it for that project. Its linker then adds it to that project's graph. A unit is matched by what the reader records. A stream is matched by its Meltano project, its extractor-to-loader block, and its stream's name or, where no stream of the block has that name, its table. A dbt run is matched by its job and its `<plugin>:<command>` task, and a legacy schedule's by its schedule. Each unit's dbt nodes are compared with the label's lists: the sources a stream writes, and the nodes a dbt run builds with the sources its seeds write. A dbt run is compared in the graph of its project, and a stream in the graphs of the projects of the sources it writes. The rules are in [tool.py](tool.py).
5. **Each miss has a reason** taken from what the reader said: an unknown at the unit, its pipeline or its file; a pipeline the reader leaves out of the graph, as it touches no dbt node, so that its unknowns are only counted; a command it does not read; a wrong node set or project; or nothing at all. Every stream, table from the tap's catalog and command that the reader links and no label names is a false positive.

## How it was chosen

1. **The plan came first.** The searches, the acceptance criteria, the exclusions and the stopping rule were written on 2026-12-21 before any search ran, and were not changed after. They are in `repos.json` (`search_plan`, `acceptance_criteria`, `excluded`, `stopping_rule`).
2. Five GitHub code searches, run once each on 2026-12-21 with `gh search code`, in this order, 100 hits each at most:
   1. `dbt-postgres` in files named `meltano.yml` (100 hits, 98 repositories)
   2. `dbt-snowflake` in files named `meltano.yml` (100 hits, 82 repositories)
   3. `dbt-duckdb` in files named `meltano.yml` (14 hits, 14 repositories)
   4. `meltano` in files named `dbt_project.yml` (100 hits, 92 repositories)
   5. `dbt` in files named `meltano.yml` (100 hits, 74 repositories)
3. Hits were saved as returned, numbered in that order and taken in that order. None was skipped for being easy or hard. Hits in the meltano, MeltanoLabs, transferwise and dbt-labs organisations, and repositories already seen, were passed over and are not counted as rejections. Most of the early hits of searches 1, 2 and 5 are in `meltano/hub` and `meltano/meltano`.
4. A repository was taken only if it is not a fork; holds a `dbt_project.yml` of its own; holds a `meltano.yml` with a top-level `plugins:`; has Meltano run that dbt project (a dbt transformer or utility invoked by a job, a schedule or `transform:`), or has the dbt project's sources read tables a Meltano loader writes; keeps both in the same repository; totals 200 MB or less at HEAD; and can be fetched. Unchanged copies of templates, tutorials and examples were turned down. Three suspected copies were checked. Two share files with dbt-labs/jaffle_shop by blob SHA, but replace its seeds with sources that a Meltano project of their own loads. The third follows Meltano's getting-started guide and adds a model of its own.
5. Pass 1 read each search until it took two repositories; pass 2 went round the searches one repository at a time until twelve were taken, which happened in its first round. Search 1 stopped after hit 7, search 2 after hit 14, search 3 after hit 3, search 4 after hit 11 and search 5 after hit 36. The stopping points, the hits passed over and the 6 candidates turned down, with reasons, are in `repos.json`.
6. Each repository is pinned to the 40-character SHA of its default branch's HEAD when it was checked.
7. The repositories were fetched as data: `git init`, `remote add`, a shallow fetch of the SHA without submodules, and checkout of `FETCH_HEAD`, with hooks off (`-c core.hooksPath=/dev/null`, the hooks folder removed), `protocol.file.allow=never`, and LFS smudging off (`GIT_LFS_SKIP_SMUDGE=1`, LFS filters emptied). Nothing from a repository was imported, executed, installed or built: no Meltano, no dbt, no taps or targets, no scripts.

## How it was labelled

1. **Blind.** The labeller read only the corpus layout, the scorer, the earlier corpora's method and format, Meltano's documentation, Meltano's source at v4.4.1 and at the four versions repositories pin, the Meltano Hub's plugin definitions, the source of the taps, loaders and dbt extensions where a name or a default mattered, dbt's documentation, and the repositories' own files. It did not read any reader, its design or its tests.
2. **The versions the repository runs.** Each label follows the versions the repository itself pins or locks, for Meltano and for each extractor, loader, mapper and dbt extension. A pin can be a `pip_url`, a requirements file, a lock file or a container image tag. Four repositories pin Meltano: v2.1.0, v2.4.0 and v2.17.1 through a container image, and v3.5.1 through a requirements file. Where a repository pins nothing, or only a range or a branch, the label falls back. For Meltano that is v4.4.1 (2026-10-07), the newest release at least two weeks old on 2026-12-21. For a plugin it is its latest release, or its default branch's head. Each label's `pins` gives the version used and why. The four pinned Meltano versions apply every rule these labels use as v4.4.1 does. Each pinned tap and loader also names streams and tables as its latest release does. So no link's table or schema depends on the choice.
3. **Meltano's rules.** Each plugin's definition comes from `meltano.yml`, then the repository's lock files under `plugins/`, then the Hub at `0ca47f5`. Namespaces and `$MELTANO_EXTRACT__LOAD_SCHEMA` follow `project_plugin.py` and `tap.py`. `select:` patterns follow `catalog.py`. Job tasks are flattened as `task_sets.py` does. dbt runs in the plugin's `project_dir`. A legacy `meltano elt --transform=run` schedule runs `dbt clean`, `dbt deps` and the transformer's `run` command. Each project is labelled under its `default_environment`. Every environment is recorded, and links say when another environment would change them.
4. **Every unit of an in-scope project.** A Meltano project is in scope when it holds or runs a dbt project of the repository, or its loaders write tables one reads. Each stream of each extractor-loader pair it runs is a link, `none` when no dbt node of the repository reads its table. So is each job task or schedule that runs a dbt command. Pairs come from jobs and schedules. In five of the twelve repositories some pair has neither, and comes from the files: the only extractor and loader, a README or script, or a Matatika pipeline file. `pair_from` says which.
5. **The streams.** Stream sets come from `select:`, `metadata:` and committed catalogs. Where those are missing, they come from the tap's code in the repository or a tables-style setting. Six links cover a tap from another repository whose streams are discovered at run time. Each is one `<extractor>.*` unit. Five are resolved through the dbt sources that read their tables. One is `none`, because the repository's only dbt source reads none of the tap's tables. Five of the six units are of taps pinned at a tag. Their code at that tag was read too, and its streams agree with the label. Table names follow each loader's source, at the version in `pins`.
6. **dbt's rules, from the project files.** Node sets were worked out with a script of the labeller's own. It reads `dbt_project.yml`, SQL `config()` blocks, YAML properties, `ref()`/`source()` calls, seeds and snapshots. Each command's selection then follows dbt's rules and its resource types. dbt source relations follow dbt's defaults, with `env_var()` taken at the values Meltano exports.
7. **Unknown only when the files cannot tell.** No link is `unknown`: every stream set and node set could be told from the files.
8. **Checked by eye.** The labels were drafted by that script from a hand-written specification per repository. Every link in all twelve repositories was then checked against the files. Line numbers were also checked mechanically: each `line` holds what the label says, and each loader and plugin line names its plugin. Every ID in `writes`, `reads` and `runs` was checked against the label's `dbt_sources` and `dbt_nodes`. The conventions are listed in `repos.json`.
9. **The searches were sent as planned.** `gh search code` puts a query argument that contains a space in quotes, so the API gets it as one exact phrase. The workaround is to send the planned string to `search/code` with `gh api`. No planned query here contains a space: each is one word, with the file name given by `--filename`. With `GH_DEBUG=api`, gh sends such a word unquoted, with the qualifier after it (`q=<word>+filename:meltano.yml`). So the API got each query as planned, and none was run again.

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "pins": {"meltano": "<the version used, and why: the repository's pin, or the fallback v4.4.1>", "plugin_definitions": "<lock files, or the Hub at 0ca47f5>",
           "<tap, loader, mapper or dbt-ext>": "<the version used, and why>", "dbt": "<the adapter and version the repository asks for>"},
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "meltano_projects": {
    "<path of meltano.yml>": {
      "include_paths": null, "default_environment": "dev",
      "environments": {"<name>": {"config": {}, "env": {}}},
      "chosen_without_environment": "<environment the links are labelled under>", "why": "...",
      "jobs": {"<job>": ["<tasks as written>"]}, "schedules": {"<schedule>": {}},
      "notes": "..."
    }
  },
  "dbt_sources": [{"id": "source.<project>.<source>.<table>", "relation": "<database>.<schema>.<identifier>", "from": "<where each part came from>", "project_path": "<only with several dbt projects>"}],
  "dbt_nodes": [{"id": "model.<project>.<name>", "relation": "...", "from": "..."}],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": ["<one object per unit, below>"]
}
```

A stream:

```json
{
  "id": "meltano_stream:<extractor>.<stream>@<loader>", "unit": "meltano_stream",
  "meltano_project": "<meltano.yml>", "file": "<file with the extractor's entry>", "line": 0,
  "extractor": "...", "extractor_variant": "...", "inherit_from": null, "namespace": "...",
  "loader": "...", "loader_variant": "...", "loader_file": "...", "loader_line": 0,
  "stream": "<stream, or * when the set is discovered at run time>",
  "run_by": [{"kind": "job | schedule", "name": "...", "file": "...", "line": 0, "job": "<a schedule's job>"}],
  "pair_from": "job | schedule (legacy elt) | files: <which>",
  "select_as_written": null, "metadata_as_written": null, "catalog": null, "stream_set_from": "...",
  "load_schema": "<$MELTANO_EXTRACT__LOAD_SCHEMA>", "load_schema_from": "...",
  "loader_schema_as_written": "...", "resolved_under_environment": "...",
  "database": null, "database_from": "...", "table": "<schema.table as the loader writes it>", "table_naming": "<the loader's rule>",
  "writes": ["source.<project>.<source>.<table>"], "reads": [],
  "expect": "resolved | none | unknown", "unknown_reason": null,
  "varies_by_environment": [{"environment": "...", "what": "..."}],
  "notes": "<how it was worked out; starts with UNSURE: when unsure>"
}
```

A dbt run:

```json
{
  "id": "meltano_dbt:<job>.<plugin>:<command>", "unit": "meltano_dbt_run",
  "meltano_project": "...", "file": "...", "line": 0,
  "job": "<job, or null for a schedule>", "task_index": 0, "schedules": ["..."], "task_as_written": "...",
  "plugin": "...", "plugin_type": "transformers | utilities", "plugin_file": "...", "plugin_line": 0,
  "command": "...", "command_args": "...", "command_from": "...", "dbt_command": "<the dbt command line it comes to>",
  "models_setting": "<legacy transform only>",
  "project_dir": "...", "project_dir_from": "...", "profiles_dir": "...", "profile_target": "...",
  "resolved_under_environment": "...", "project_path": "<dbt project folder>", "package": "<dbt project name>",
  "runs": ["model.<project>.<name>", "seed.<project>.<name>"], "reads": [], "writes": [],
  "expect": "resolved | none | unknown", "unknown_reason": null, "varies_by_environment": [],
  "notes": "..."
}
```

What the lists mean:

| List | For a stream | For a dbt run |
|---|---|---|
| `writes` | dbt sources (or a dbt-built relation) whose table the loader writes for the stream | dbt sources whose table a `dbt seed` builds |
| `reads` | (empty) | (empty) |
| `runs` | (none) | the dbt nodes the command builds: models, seeds and snapshots, by dbt's selection rules and the command's resource types |

IDs are dbt unique IDs, and each one is in the label's `dbt_sources` or `dbt_nodes`. Tests are never listed. A link with `"expect": "none"` or `"unknown"` has empty lists, and an `unknown` link has an `unknown_reason`. A `resolved` dbt run with an empty `runs` is a command that builds no node of the repository, such as `deps`, `test`, or a run whose nodes are all in a package the repository does not hold, and its notes say so. In a repository with more than one in-scope Meltano project, IDs end in `#<folder of that meltano.yml>`. A legacy schedule's dbt run is `meltano_dbt:<schedule>.transform`.

## Limits

- **One labeller, not two.** Nobody checked the labels independently. 3 are marked `UNSURE:`:
  - One because the dbt project's folder is given only by a Dockerfile that copies it to where the dbt plugin looks.
  - One because a stream is named only in a Matatika pipeline's properties, not in Meltano's own configuration.
  - One that is `none`, for a tap whose streams are discovered, because the repository's only dbt source reads none of them.
- **No rightly unknown links.** No link expects `unknown`. Of the six `<extractor>.*` units, five are resolved through dbt sources that name the tables they load, and one is `none`. So the corpus says nothing about links a reader should leave unknown.
- **The links are uneven.** `GendarmerieNationale/barometre-numerique-etl` holds 15 of the 56 links. `pnadolny13/meltano_example_implementations` holds 9, in three near-identical jaffle-shop projects. Read pooled results per repository too.
- **One vendor's examples.** Three of the twelve repositories are Matatika's examples. In two of them, no Meltano job or schedule runs the streams' pairs. Those pairs come from Matatika's own pipeline files, or from the project having only one extractor and one loader. In all, five repositories have a pair with no job and no schedule, and 16 of the 37 stream links take their pair from the files.
- **Loaders are mostly Postgres.** 31 of the 37 stream links load into target-postgres, 27 of them through the transferwise variant. One repository loads into BigQuery and one into DuckDB. None loads into Snowflake, although search 2 asked for `dbt-snowflake`. Five dbt runs are legacy `meltano elt --transform=run` schedules, all in one repository.
- **Databases are sometimes unknown.** In 8 of the 37 stream links, 7 of them in the Matatika examples, the loader's database is not in the files: the Matatika platform supplies it, or the setting is unset or a placeholder. Those links match on schema and table, and the notes say so.
- **Node sets are stand-ins.** No repository commits a dbt manifest or a Singer catalog. Every node set comes from the project files through the labeller's script, and every stream set from `select:`, tap code or configuration. Where a `ref()` sits inside a macro, the script cannot see it.
- **Default environments only.** Each link is labelled under the project's `default_environment`. Other environments are recorded, and noted on a link only where its schema, table, database or nodes would change (9 links).
- **Versions.** Most repositories pin no Meltano version and few plugin versions, so most labels rest on the fallback versions. One uses a target-postgres variant the Hub no longer lists, `meltano`. Plugin definitions with no lock file come from today's Hub, not the Hub as it was when the repository was written. `pins` names every version used.
- **Licences.** Three repositories have no licence file. They were read as data only. The labels quote names, paths and short fragments, not code, but scoring fetches the repositories.
- **Search counts.** Search 3 returned only 14 hits. The other four returned 100 each, mostly from Meltano's own repositories. `khadar1020/lana-bank` is not a fork by GitHub's record, but it is a pushed copy of the upstream lana-bank repository, which no longer answers on GitHub. It was taken as found.
