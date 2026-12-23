# dlt held-out corpus

Twelve public repositories that hold dlt (dlthub's data load tool) pipeline code and a dbt project that reads what it loads, or that dlt's dbt runner runs. Each one is labelled by hand with the links a careful person expects between the tables dlt loads and the dbt project's nodes. The labels were made blind, before any dlt reader existed.

| | |
|---|---|
| Repositories | 12: six from search 2, five from search 3, one from search 4 |
| Links | 753: 752 dlt tables, 1 use of dlt's dbt runner |
| By `expect` | 512 `resolved`, 236 `none`, 5 `unknown` |
| Marked `UNSURE:` | 438, 430 of them in one repository |
| Candidates turned down | 21 |

The selection record is [repos.json](repos.json). It holds the plan, the queries with every hit examined, the repositories, the rejections, the shortfall and the conventions. The raw search results are in [hits/](hits/). The labels are in [labels/](labels/), one file per repository.

| Repository | Links | `resolved` | `none` | `unknown` | `UNSURE:` |
|---|---|---|---|---|---|
| mitodl/ol-data-platform | 567 | 430 | 137 | 0 | 430 |
| farrux05-ai/b2b-saas-revops-intelligence | 95 | 14 | 81 | 0 | 0 |
| wisemuffin/nsw-doe-data-stack-in-a-box | 38 | 22 | 12 | 4 | 0 |
| arsalann/data_playground | 23 | 23 | 0 | 0 | 0 |
| FriedrichtenHagen/marketing_data_engineering_project | 9 | 3 | 6 | 0 | 0 |
| Sital1/healthcare-data-engineering | 7 | 7 | 0 | 0 | 0 |
| Taidung/ripe-atlas-lakehouse | 4 | 4 | 0 | 0 | 4 |
| chaimaaAZ/Airbnb_etl_and_analytics_project | 4 | 4 | 0 | 0 | 4 |
| munimulislam/potato-platform | 2 | 2 | 0 | 0 | 0 |
| marci640/herding_cats | 2 | 2 | 0 | 0 | 0 |
| euanjohnston-dev/idealista_dbt_pipeline | 1 | 1 | 0 | 0 | 0 |
| AndrewStaus/data-platform | 1 | 0 | 0 | 1 | 0 |

## The result

Scored once on 22 December 2026 (task 11.7, LP-256.7), with the reader frozen at `bfa5058`, as `results/frozen.json`.

**On 753 units in 12 unseen repositories, the reader got 253 right: a miss rate of 66.4%. It made no false link. Of the 512 units that expect a link to dbt, it found 17. All 236 units that expect no link are right; none of the 5 that expect an unknown is.**

| What the reader did | Units | |
|---|---|---|
| Correct: exactly the labelled `writes`, `reads` and `runs` | 17 | 2.3% |
| Correct: nothing, where nothing is right | 236 | 31.3% |
| An unknown, on a pipeline left out of the graph because it touches no dbt node | 412 | 54.7% |
| Its run's destination, a filesystem, loads no table dbt reads | 18 | 2.4% |
| No link and no unknown: the pipeline is read, and the table is never found | 44 | 5.8% |
| No link and no unknown: no record of the run | 23 | 3.1% |
| A reverse ETL's reads: its destination, a custom `@dlt.destination`, loads no table dbt reads | 3 | 0.4% |
| False links: a table, a node or a run no label expects | 0 | |

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **All 12 repositories** | **253 of 753** | **66.4%** | **17 of 512** |
| Without the 438 labels marked `UNSURE:` | 253 of 315 | 19.7% | 17 of 74 |
| Without mitodl/ol-data-platform | 116 of 186 | 37.6% | 17 of 82 |
| Tables (`dlt_table`) | 252 of 752 | 66.5% | 16 of 511 |
| dlt's dbt runner (`dlt_dbt_run`) | 1 of 1 | 0% | 1 of 1 |

Of the 17 links, 15 are `inferred` and 2 `heuristic`, by the weakest edge each rests on. Every one of the 438 `UNSURE:` labels is a miss.

| Repository | Units | Correct | Misses | Links found |
|---|---|---|---|---|
| mitodl/ol-data-platform | 567 | 137 | 430 | 0 of 430 |
| farrux05-ai/b2b-saas-revops-intelligence | 95 | 92 | 3 | 11 of 14 |
| wisemuffin/nsw-doe-data-stack-in-a-box | 38 | 12 | 26 | 0 of 22 |
| arsalann/data_playground | 23 | 0 | 23 | 0 of 23 |
| FriedrichtenHagen/marketing_data_engineering_project | 9 | 9 | 0 | 3 of 3 |
| Sital1/healthcare-data-engineering | 7 | 0 | 7 | 0 of 7 |
| Taidung/ripe-atlas-lakehouse | 4 | 0 | 4 | 0 of 4 |
| chaimaaAZ/Airbnb_etl_and_analytics_project | 4 | 0 | 4 | 0 of 4 |
| marci640/herding_cats | 2 | 2 | 0 | 2 of 2 |
| munimulislam/potato-platform | 2 | 0 | 2 | 0 of 2 |
| euanjohnston-dev/idealista_dbt_pipeline | 1 | 1 | 0 | 1 of 1 |
| AndrewStaus/data-platform | 1 | 0 | 1 | 0 of 0 |

One repository decides the headline. mitodl holds 567 of the 753 units, and the reader links none of its 55 pipelines, so its 137 right answers are right by default. Without it, 37.6% are missed. In the four repositories where the reader linked a pipeline, it found 17 of their 20 links.

### Why it misses

- **392: a filesystem destination behind a lakehouse's catalog,** all marked `UNSURE:`.
  - mitodl's 55 pipelines come from one factory, `pipeline_for()`. Its pipeline name is `pipeline_name or source_name`, its destination a `filesystem` with a table layout, and its dataset `ol_warehouse_<profile>_raw`, from the active profile. The reader cannot name the pipeline, and the pipeline links to no dbt node, so it is left out of the graph (374).
  - Where it reads the destination, a filesystem, it says the run loads no table dbt reads (mitodl 14, Taidung 4). StarRocks and Trino read these tables through a lakehouse catalog (LP-29hu).
- **44: transformers and a decorator factory, silently.** The pipeline is read, but no run of it loads the table, and nothing says why. mitodl's `@dlt.transformer` resources, and its `_resource_for()`, which returns `dlt.resource(name=table_name, …)` (42); potato-platform's transformers (2) (LP-o1sl).
- **36: resources made by a generator, a helper's call or a loop.** arsalann's `_make_resource()` (23); chaimaaAZ's `mongodb()` source (4); a list built in a for-loop (wisemuffin, 2); a resource named by a loop's variable (Sital1, 7). The reader says each is not known, but leaves the pipeline out of the graph (LP-81b7).
- **23: Dagster's `@dlt_assets`, silently.** wisemuffin's sources are run by `@dlt_assets(dlt_source=…, dlt_pipeline=pipeline(…))`, which the reader does not read, and of which it says nothing (LP-jd7k).
- **3: a reverse ETL's reads.** In farrux, the three resources of `scripts/reverse_etl_dlt.py` query dbt marts through `snowflake.connector` and `duckdb`, and a custom `@dlt.destination` sends their rows to HubSpot's API. The labels expect each resource's `reads`. The reader reads a resource only for what it loads, and rightly says that the custom destination loads no table dbt reads (LP-eh38). *Corrected on 23 December 2026:* this said at first that the reader misread `destination = get_destination()` in `ingestion/stackflow_pipeline.py`. That call is read as `snowflake`, and that file's 11 links are right. The reason's wording, "the destination destination", led to the wrong diagnosis (LP-raph).
- **2: unknowns no one sees.** AndrewStaus's pipeline is built in a Dagster factory, and a wisemuffin resource's `table_name` is a function. The reader gives the unknowns the labels expect, but on pipelines it leaves out of the graph.

67 of the 500 misses say nothing at all: the 44 and the 23. In 412 more, the reader knows why it cannot link, but the pipeline touches no dbt node, so it is only counted among the unlinked, and the reason is never shown (LP-gowk). That is also why the 5 `unknown` labels are missed: in 4, the reader gave the unknown on a pipeline it left out.

## After the freeze

### A custom destination's reason (LP-raph, 23 December 2026)

A run into a function under `@dlt.destination` is left out of the graph, rightly, as that destination hands each batch to the project's own code. Its reason said "the destination destination loads no table dbt reads", since a custom destination's type is `destination`, and that read as a variable's name taken for a destination. It now names the function: "the custom destination made with `@dlt.destination` on `hubspot_api_destination()` hands each batch to the project's own code, and loads no table dbt reads". Nothing else in the reader was changed.

Only the 3 farrux rows' detail changed. Every link's outcome and reason is as frozen: 253 of 753 right, 66.4% missed, no false positive. [results/after-custom-destination.json](results/after-custom-destination.json) has this run, on the reader `76090f62…5912` at `8bbb006`. **It is not a new out-of-sample result.**

### Dagster's `@dlt_assets`, and factories of generators (LP-jd7k, 23 December 2026)

Two changes, scored together:
- **`@dlt_assets(dlt_source=…, dlt_pipeline=…)` is a run of that source by that pipeline,** as `DagsterDltResource.run` makes it in dagster-dlt 0.29.35. It is read from `dagster_dlt` or the older `dagster_embedded_elt.dlt`, and a file that imports only Dagster's integration is dlthub's (D-v). When the source or the pipeline is not known, the decorator is an unknown.
- **A function is a generator only for a `yield` of its own.** The shared evaluator took a function for a generator when a `yield` was anywhere in it, even in a function it defines. So a factory that defines a resource or an asset and returns it was never run. This also changes the Python that Airflow, Dagster and Databricks read: only the Dagster corpus changed, with 8 more unknowns that no label expects, and no row changed (see [its README](../dagster/README.md#a-factory-that-defines-a-generator-lp-jd7k)).

| | Frozen | After |
|---|---|---|
| Correct | 253 | 278 |
| Misses | 500 (66.4%) | 475 (63.1%) |
| Without `UNSURE:` labels | 62 missed (19.7%) | 37 missed (11.7%) |
| Links to dbt found | 17 of 512 | 42 of 512 |
| Silent misses | 67 | 6 |
| False positives | 0 | 0 |

Here is what changed:
- **potato-platform's 2 tables are right,** `inferred`. Its sources are run by `@dlt_assets`, in a file that imports only `dagster_dlt`. The reader already read their `resource | transformer` pipes, so these were LP-jd7k's, not LP-o1sl's.
- **arsalann's 23 are right,** `inferred`. `_make_resource()` defines an `@dlt.resource` and returns it, and the source calls it for each item of a literal list. It was taken for a generator itself, the reason "not known: generator function `_make_resource()`" (LP-81b7).
- **wisemuffin's 23 are read, and still missed:**
  - 16 are found with another table name. Its resources are named like `raw__nsw_doe_datansw__enrolments_primary`. dlt 1.33.0, which the reader follows, keeps the `__`. The project pins dlt 1.2.0, which collapses it, and its dbt sources read `raw_nsw_doe_datansw_enrolments_primary`. The change came in dlt 1.4.1 (LP-5m9x).
  - 3 are found in another dataset: `dataset_name` is `os.getenv(…, "schema_not_set")`, and the reader takes the default, `heuristic`, as it never reads the environment.
  - 3 are still silent: the resources a loop over `queries` appends. The run has an unknown for each ("what a call() gives, is not a resource the reader knows"). The scorer ties a run's unknowns to a label only at the label's run places, and this run is at the decorator's line.
  - 1, a resource whose `table_name` is a function, is now an unknown counted on a pipeline left out of the graph.
- **mitodl's 427 misses are now unknowns in the graph.** Its Dagster project runs each `ol_dlt` source through `@dlt_assets`, most in the factory `build_ingest_assets()`, which is now followed. Each says its pipeline is not known: `from ol_dlt.sources import oll` is not followed to `src/ol_dlt/ol_dlt`, a package the project takes by a path in `tool.uv.sources` (LP-7i27). The scorer ties an unknown that is on no node to every label with a place in its file, so every row quotes the first, at line 126. 3 rows are still silent.

No false positive and no unknown that no label expects was added. [results/after-dlt-assets.json](results/after-dlt-assets.json) has this run, on the reader `2e151791…ce4c` at `fbbc1ca`, these changes on `2b141d9` and `1061c31`. The reader also has LP-raph's change above, which changes only farrux's 3 details. **It is not a new out-of-sample result:** the reader was changed after its misses on these repositories were seen. The result to quote is the frozen one.

### A decorator a function returns, and a name not known (LP-o1sl, 23 December 2026)

LP-o1sl listed mitodl's resources that its runs never loaded, with nothing said. LP-jd7k already read some of them: potato-platform's transformers, and google_ads' transformers made by a helper for each key of a literal dict. Two more things change here:
- **A decorator that a function of the file returns is dlt's.** zendesk makes each list table with `@_resource_for(table_name, "replace")`, where `_resource_for()` returns `dlt.resource(name=table_name, …)`. The reader knew a decorator only by dlt's own name, or by a name bound to `dlt.resource(…)`. So the function stayed a plain one, and the source said "a func value, is not a resource the reader knows".
- **A `name=` that is not known leaves the resource's name unknown.** dlt names a resource `name or get_callable_name(f)`. The reader named such a resource after its function, as `declared`.

Transformers of a resource the source yields, as youtube's are, and pipes renamed with `with_name()` and hinted with `apply_hints()` for each table, as edxorg_s3's are, were read already. They are now tested as mitodl writes them. `dlt.mark.with_hints(…, make_hints(table_name=…))`, google_ads' fetch log, stays an unknown by the reader's design.

No row changed: every link's outcome and reason is the one LP-jd7k's run above gives. mitodl runs these sources only through Dagster's `@dlt_assets`, on imports of `ol_dlt` that are not followed (LP-7i27). [results/after-decorator-factories.json](results/after-decorator-factories.json) has this run, on the reader `14cfa7f7…0ea8` at `b2f2d10`, this change on `4d1e550`. **It is not a new out-of-sample result:** the reader was changed after its misses on these repositories were seen. The result to quote is the frozen one.

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`f65d90e`) before any scoring rule was written or a label read: `09529a1a…`, over the reader and its linker, the Databricks reader, whose names decide which files are dlthub's, the shared reading code, the parsers it reads with, the dbt parser, and the graph's model and IDs.
2. **The dbt graph.** No repository commits a manifest of its files as they are pinned. Two commit an older one, for deferral or slim CI, which is not used. So the scorer writes the manifest `dbt parse` would write from each project's files ([../dbt_files.py](../dbt_files.py)) and indexes it as the extension does. What the files cannot say, such as the target's database and schema and the values of the Jinja the writer cannot evaluate, is in [targets.json](targets.json), with where each value was found. It was recorded from the repositories' own files, not from the labels, and committed (`feaf72f`) before the reader was run on them. Where no file gives an environment value, the variable's name stands in. Recording it showed that the manifest writer kept only the first YAML entry of a source that several files declare, which left out most of the source tables of `mitodl/ol-data-platform` and `wisemuffin/nsw-doe-data-stack-in-a-box`. The writer was fixed (`2ba480e`) before the reader was run on the corpus.
3. **Linked as the extension links it.** One server runs per dbt project. So each repository is read once for each dbt project its label names, with that project as the root and the repository as the workspace, and linked into that project's graph. Each unit's lists are read back from all of its graphs. A source's ID names its project, so a link made in another project's graph is a node the label does not list.
4. **One scan,** with the default setting, the whole workspace.
5. **Scored on the graph.** A `dlt_table`'s `writes` are the dbt sources that a resource of its pipeline `loads`. An edge belongs to the table whose name is the source's identifier, and the dataset decides between two labels of one pipeline with that name. Its `reads` are what the resource `consumes`. A `dlt_dbt_run`'s `runs` are what the runner's task `orchestrates`. What only its `test()` reaches, and ephemeral models, are listed apart, and seeds are compared apart. A label's pipeline is the reader's of that name and place, or of that name, or at that place, or the one that runs at its run. Edges to dlt's own `_dlt_*` tables are no unit's, as the labels say: they are counted, not scored. The rules are in [tool.py](tool.py), and are tested on synthetic repositories in `packages/core/tests/test_corpus_score_dlt.py`.
6. **Unknowns, and why a link is missed.** An unknown is a unit's when the reader gives it on the unit's resource, or on its pipeline at the label's places, its runs or its files. The reader leaves a pipeline that touches no dbt out of the graph, with its unknowns. Such an unknown answers no label, as the user does not see it. The miss's reason says whether the status counts it. Every miss has a reason taken from what the reader said, in this order:
   - an unknown in the graph;
   - a run whose destination, the reader says, loads no table dbt reads;
   - the table, found in its dataset but matched to no source;
   - an unknown left out of the graph, counted or not;
   - the table, found in another dataset;
   - the resource, found with another table;
   - the pipeline, found with no run that loads the table;
   - nothing at all.
7. **What the manifests do not express.** `targets.json` notes each in its `source`. dbt-starrocks quotes with backticks, and the writer quotes `mitodl/ol-data-platform`'s StarRocks relations with double quotes. The graph folds both kinds of quoted name to the same ID. `AndrewStaus/data-platform`'s own `generate_schema_name`, `generate_alias_name` and `generate_database_name` macros cannot be set, so its models' relations are not dbt's. A dlt table links to a source, whose relation comes from its YAML and the target, so neither changes which source a table can link to. The macros could hide or invent a clash between a dlt table and a model's table, which the reader reports as an unknown.

## How it was chosen

1. **The plan came first.** The searches, the acceptance criteria, the exclusions and the stopping rule were written on 2026-12-21, before any search ran. They were not changed afterwards. They are in `repos.json` (`search_plan`, `acceptance_criteria`, `excluded`, `stopping_rule`).
2. Five GitHub code searches were run once each on 2026-12-21 with `gh search code`, in this order, with at most 100 hits each:
   1. `"dlt.dbt.package"` in Python files
   2. `"_dlt_load_id"` in SQL files
   3. `"dlt.pipeline" dbt` in Python files
   4. `"_dlt_load_id"` in YAML files
   5. `"@dlt.resource"` in Python files

   Search 3 first returned nothing, because `gh` sent it as one exact phrase. It was sent again as planned, once, and its 100 hits were used. See item 7 of "How it was labelled".
3. Hits were saved as returned, numbered in that order and taken in that order. None was skipped for being easy or hard. Hits in the dlt-hub, dlthub, dbt-labs and databricks organisations were passed over and do not count as rejections. So were repositories already seen.
4. A repository was taken only if it met all of these:
   - It is not a fork.
   - It holds a `dbt_project.yml` of its own.
   - It holds dlthub dlt pipeline code. Databricks Delta Live Tables code, which also imports `dlt`, does not count.
   - A dbt project in it reads, as a dbt source, a table that one of its dlt pipelines loads, or is run by dlt's dbt runner.
   - It totals 200 MB or less at HEAD.
   - It can be fetched.

   Unchanged copies of templates, tutorials and examples were turned down. One such copy was compared with dlt-hub/dlt's tree by blob SHA.
5. Pass 1 read each search until it took two repositories. Pass 2 went round the searches one repository at a time and stopped at twelve. Search 1 returned no hits. Search 2 took two in pass 1, stopping after hit 11. Search 3 took two in pass 1, stopping after hit 25. Search 4's 3 hits gave one repository, and neither of search 5's 2 hits qualified. In pass 2, searches 2 and 3 took one repository each in rounds 1 to 3. In round 4 search 2 took the twelfth, at hit 44, and selection stopped. Search 2's hits 45 to 48 and search 3's hits 46 to 100 were not read. The stopping points, the hits passed over and the 21 candidates turned down, with reasons, are in `repos.json`.
6. Each repository is pinned to the 40-character SHA of its default branch's HEAD when it was checked.
7. The repositories were fetched as data. The steps were `git init`, `remote add`, a shallow fetch of the SHA without submodules, and checkout of `FETCH_HEAD`. Hooks were off (`-c core.hooksPath=/dev/null`), `protocol.file.allow=never` was set, and LFS smudging was off (`GIT_LFS_SKIP_SMUDGE=1`, LFS filters emptied). Nothing from a repository was imported, executed, installed or built: no dlt, no dbt, no Dagster, no Airflow, no scripts of theirs.

## How it was labelled

1. **Blind.** The labeller read only these:
   - the corpus layout and the scorer;
   - the earlier corpora's README, selection record and a few labels, for their format;
   - dlt's source at the tag of each version used (0.3.24, 1.2.0, 1.17.1, 1.29.1, 1.30.0, 1.32.0 and 1.33.0);
   - the repositories' own files.

   It did not read any reader, its design notes or its tests.
2. **The dlt version the repository runs.** A label describes what the repository actually runs.
   - If the repository pins or locks one dlt version, the label follows that version. This covers a lock file, a `==` in requirements or a Dockerfile, or a range that a committed lock settles. Its behaviour was read from dlt's source at that tag.
   - If it pins none, or only an open range, the label follows dlt 1.33.0 (released 2026-12-02). A virtualenv committed beside the code is not a pin.

   | Version | Repositories |
   |---|---|
   | 0.3.24 | `euanjohnston-dev/idealista_dbt_pipeline` (`requirements.txt`) |
   | 1.2.0 | `wisemuffin/nsw-doe-data-stack-in-a-box` (`requirements.txt`) |
   | 1.17.1 | `AndrewStaus/data-platform` (`uv.lock`) |
   | 1.29.1 | the `b2b_dlt/` pipelines of `farrux05-ai/b2b-saas-revops-intelligence` (`b2b_dlt/uv.lock`) |
   | 1.30.0 | `Sital1/healthcare-data-engineering` (Dockerfile), `munimulislam/potato-platform` (`pyproject.toml`, `uv.lock`) |
   | 1.32.0 | `Taidung/ripe-atlas-lakehouse` (`pyproject.toml`, `uv.lock`) |
   | 1.33.0, locked | `mitodl/ol-data-platform` (`src/ol_dlt/uv.lock`) |
   | 1.33.0, by default | `FriedrichtenHagen/marketing_data_engineering_project`, `chaimaaAZ/Airbnb_etl_and_analytics_project`, `marci640/herding_cats`, `arsalann/data_playground`, and the unpinned root project of `farrux05-ai/b2b-saas-revops-intelligence` |

   Each label's `pins` gives the version used, the reason, and the repository's requirement as written. Each link's `dlt_version` gives the version its names follow. From 1.17.1 on, the naming that decides these labels is the same as 1.33.0's:
   - snake_case, so `BalanceTransaction` becomes `balance_transaction`;
   - a table name broken on `__` and normalised part by part;
   - child tables `<parent>__<field>`;
   - the default dataset `<pipeline_name>_dataset`, and dev mode's datetime suffix on it;
   - DuckDB's default file `<pipeline_name>.duckdb`.

   dlt 1.2.0 differs in one way that matters here: it normalised a root table name whole, so `__` collapsed to `_`. In wisemuffin, the resource `raw__nsw_doe_datansw__class_size` loads `raw_nsw_doe_datansw_class_size`, the name its dbt sources use. The 14 links concerned name both versions' names in their notes. dlt 0.3.24's dbt runner runs the same steps as 1.33.0's.
3. **Every table a pipeline run loads.** Each table that a dlt pipeline run in the repository loads is a link, with `none` when no dbt source is that table. A run that the orchestrator defines only in some environments counts too. Child tables are links only when a dbt source names one. dlt's own `_dlt_*` tables are not links. Loads that are not dlt, resources that no run uses (a run in the repository's tests does not count), `skip` tables, other dbt projects and the like are listed in `out_of_scope`.
4. **What dbt reads, from the project files.** dbt sources were listed with a script of the labeller's own. It reads `dbt_project.yml`, the sources' YAML and the models' `config()`, `ref()` and `source()` calls. A dbt source's database and schema follow dbt's and the adapter's defaults:
   - dbt-duckdb's database is the file's stem;
   - Snowflake's unquoted identifiers ignore case;
   - a model's schema is `<target schema>_<custom schema>` unless the project overrides `generate_schema_name`;
   - `env_var()` values are taken from committed defaults, devcontainer, compose files and run scripts.

   A table links to a source when database, schema and identifier all match. Where the warehouse database comes from credentials that are not committed and no file ties it to dbt's, schema and identifier decide, and the link is marked `UNSURE:`. In `mitodl/ol-data-platform` both sides take the dataset from the environment: dlt from a deployment profile, dbt from its target. Its ids use dlt's default profile, `dev`, whose dataset `ol_warehouse_local_raw` is what the dbt target `starrocks_local` reads. Those links are marked `UNSURE:`.
5. **The dbt runner.** A `dlt_dbt_run` unit's `runs` lists the models its commands build. In dlt 0.3.24, `run_all()` runs `dbt deps`, `dbt seed` and `dbt run` with no selector, so it builds every enabled model that is not ephemeral, and the seeds. Tests are not listed.
6. **Unknown only when the files cannot tell.** Five links are `unknown`:
   - a pipeline factory that builds every name from YAML at run time;
   - two GitHub event resources whose table name is computed from each event;
   - two Google Analytics runs whose queries come from config that is not committed.
7. **Search 3, sent again.** `gh search code` wraps any query argument that contains a space in double quotes. So search 3, `"dlt.pipeline" dbt`, reached GitHub as the one exact phrase `"\"dlt.pipeline\" dbt"` and matched nothing. It is the only planned search with a space in it. The other four are one quoted term each, which `gh` sends unchanged, so they were not run again.
   - The workaround was to send the planned string unchanged, once, to the endpoint `gh` itself calls: `gh api -X GET search/code -f q='"dlt.pipeline" dbt language:python' -f per_page=100 -f page=1`. `language:python` is what `gh`'s `--language python` adds.
   - The response, cut to each hit's repository, name, path, sha and URL, in their order, is [hits/q3_planned.json](hits/q3_planned.json): a total count of 454, with 100 hits returned. Search 3's hit numbers refer to that file. The empty first run, `hits/q3.json`, is kept.
   - Selection was then redone with the same method and limits: the same pass order, the same target of twelve, and the plan not widened. Search 3's hits took their place in pass 1, after search 2.
   - That moved two earlier results. `PrathamGitHub/vegan-basket-analytics` (search 2, hit 48) and the rejection of `radium226/studies` (search 2, hit 45) now fall after the twelfth repository. Neither is in the corpus or the rejections. `Thanhhuong0209/DLT-Normalization` is now first met at search 3, hit 23, and is rejected there.
8. **Checked by eye.** A script of the labeller's own drafted the labels from a hand-written specification per repository. For `mitodl/ol-data-platform`, the specification reads the literal table lists of its sources and database specs with Python's `ast`. Every resource line was checked against the files. Each link's line, its pipeline line and its run line were also checked mechanically: the line must hold the decorator or call it names. The conventions are listed in `repos.json`.

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "pins": {"dlt": "<the repository's dlt requirement as written>", "dlt_labelled_against": "<version used>", "dlt_why": "<why that version>", "dbt": "<as the repository writes it>"},
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "dbt_sources": [{"id": "source.<project>.<source>.<table>", "relation": "<database.schema.identifier>", "from": "<where each part comes from>"}],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": ["<one object per unit, below>"]
}
```

A dlt table:

```json
{
  "id": "dlt_table:<pipeline_name>.<dataset_name>.<table_name>", "unit": "dlt_table", "dlt_version": "<the version its names follow>",
  "file": "<file of the resource>", "line": 0,
  "resource": "<resource name>", "resource_kind": "<decorator, dlt.resource() call, transformer, rest_api string, ...>",
  "table_name_as_written": null, "table_name": "<as that dlt version normalises it>",
  "pipeline_name": "...", "pipeline_name_from": "...",
  "dataset_name": "...", "dataset_name_from": "...",
  "destination": "...", "destination_from": "...",
  "relation": "<database.schema.table at the destination, or null>",
  "write_disposition": "append | replace | merge", "write_disposition_from": "...",
  "pipeline_file": "...", "pipeline_line": 0, "run_file": "...", "run_line": 0,
  "other_runs": [{"file": "...", "line": 0}],
  "writes": ["source.<project>.<source>.<table>"],
  "reads": ["model.<project>.<name>"],
  "expect": "resolved | none | unknown", "unknown_reason": null,
  "notes": "<how it was worked out; starts with UNSURE: when unsure>"
}
```

A use of dlt's dbt runner has the same fields where they apply, with `"unit": "dlt_dbt_run"`, the id `dlt_dbt:<file>:<line>` and the models it builds in `"runs": ["model.<project>.<name>"]`.

- `file` and `line` point at the resource's decorator or its `dlt.resource(` / `dlt.transformer(` call. For a `rest_api` resource named in a config list, they point at that name. For a decorator of the repository's own that returns `dlt.resource(...)`, a `sql_table(` call, or a pipe into a transformer renamed with `.with_name()`, they point at that line. For the runner, they point at the `dlt.dbt.package(` call.
- `pipeline_line` is the `dlt.pipeline(` call, or the `pipeline(` passed to Dagster's `@dlt_assets`, also when a factory of the repository's own wraps it.
- `run_line` is the `.run(` call, or `DagsterDltResource.run` in the asset's body, or `run_all(` for the runner. Other runs that load the same table through the same pipeline are in `other_runs`.
- A unit whose names are known only at run time uses `*` in its id, followed by `@<run_file>:<run_line>` when the id alone would not be unique.
- `writes` lists the dbt sources whose table the unit loads.
- `reads` lists dbt models that the resource's own code queries. These are the three reverse-ETL resources in `farrux05-ai/b2b-saas-revops-intelligence`, which read dbt marts and send rows to HubSpot.
- `runs` lists the models the runner builds. Only `euanjohnston-dev/idealista_dbt_pipeline` uses the runner.
- A link with `"expect": "none"` or `"unknown"` has empty lists. An `unknown` link has an `unknown_reason`.

## Limits

- **One labeller, not two.** Nobody checked the labels independently. 438 links are marked `UNSURE:`:
  - 430 in `mitodl/ol-data-platform`. dlt writes Iceberg tables to a filesystem destination and registers them in a catalog, and dbt reads them through that catalog. Both sides take the dataset from the environment, and dbt's default target reads views over the production tables instead.
  - 4 in `Taidung/ripe-atlas-lakehouse`, which loads files with dlt's filesystem destination. dbt reads them through Trino external tables over the same path.
  - 4 in `chaimaaAZ/Airbnb_etl_and_analytics_project`, whose Snowflake database comes from credentials that are not committed.
- **One repository is most of the corpus.** `mitodl/ol-data-platform` holds 567 of the 753 links: 430 `resolved`, all `UNSURE:`, and 137 `none`. Without it there are 186 links. `farrux05-ai/b2b-saas-revops-intelligence` holds 95 more, 81 of them `none`, from verified-source pipelines whose schemas no dbt source reads. Read results per repository too.
- **Versions.** Each label follows the dlt version the repository pins or locks, so the corpus mixes seven dlt versions. A reader that models only one will differ on the 14 wisemuffin tables, whose names under 1.2.0 have single underscores where 1.33.0 would keep double ones. Four repositories pin only an open range, as does one environment of a fifth. They are labelled against 1.33.0, which may not be what their users install.
- **One dbt runner.** Only one link is a `dlt_dbt_run`. Search 1, aimed at the runner, returned no hits, and the runner use was found by search 3.
- **Few destinations.** The destinations are DuckDB, Postgres, Snowflake, BigQuery, filesystem stores (one of them Iceberg tables in a catalog) and one custom destination. No label covers Redshift, Databricks or another warehouse.
- **Few rightly unknown links.** Only 5 links expect `unknown`, so the corpus says little about links a reader should not resolve.
- **Environment from files.** Datasets and databases set by environment variables are taken from committed defaults and devcontainer, compose, CI or run-script files. Where none is committed, the note says so.
- **Read, not run.** What a resource loads comes from reading its code. No pipeline was run, and no manifest or dlt schema was generated.
- **Licences.** Nine repositories have no licence file. They were read as data only. The labels quote names, paths and short fragments, not code, but scoring fetches the repositories.
- **Search counts.** `gh search code` returned far fewer hits than the limit for searches 2, 4 and 5 (48, 3 and 2), although matching files exist. Taken repositories hold `@dlt.resource` and `_dlt_load_id` in YAML beyond the hits returned. Those results were kept as returned, as the plan says. Search 3's empty first result was a quoting fault in `gh`, worked around as item 7 of "How it was labelled" describes.
