# OpenLineage files held-out corpus

Six public repositories that commit OpenLineage events as files and hold a dbt project whose relations those events name. Each is labelled by hand with the links a careful person expects between each OpenLineage job in the event files and the dbt project's nodes. The labels were made blind, before any reader for OpenLineage files exists. Every event in the sample is a test fixture, an example or a run output that its repository committed. None is a production event log.

| | |
|---|---|
| Repositories | 6: one from search 1, two from search 2, two from search 3, one from search 5 |
| Links | 165, all OpenLineage jobs (`ol_job`) |
| By `expect` | 40 `resolved`, 125 `none`, 0 `unknown` |
| Marked `UNSURE:` | 3 |
| Candidates turned down | 95 |

The selection record is [repos.json](repos.json). It holds the plan, the queries with every hit examined, the repositories, the rejections and the conventions. The raw search results are in [hits/](hits/), and the labels are in [labels/](labels/), one file per repository.

## The result

Scored once on 22 December 2026 (task 11.7, LP-256.7), with the reader frozen at `bfa5058`, as `results/frozen.json`. The sample is fixtures only, so this is a score on fixtures.

**On 165 units in 6 unseen repositories, the reader got 128 right: a miss rate of 22.4%. It made no false link and no unknown that no label expects. But of the 40 units that expect a link to dbt, it found 3. All 125 units that expect no link are right, and 78 of those are right because the reader never read the job.**

| What the reader did | Units | |
|---|---|---|
| Correct: exactly the labelled `reads` and `writes` | 3 | 1.8% |
| Correct: nothing, where nothing is right, a job it read | 47 | 28.5% |
| Correct: nothing, where nothing is right, a job it never read | 78 | 47.3% |
| No link and no unknown: its file is never found (D-ah) | 23 | 13.9% |
| Counted, not read: a job of OpenLineage's dbt integration (D-ai) | 10 | 6.1% |
| An unknown for writes into tables dbt builds (D-u) | 4 | 2.4% |
| False links: a unit, or a node, no label expects | 0 | |

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **All 6 repositories** | **128 of 165** | **22.4%** | **3 of 40** |
| Without the 3 labels marked `UNSURE:` | 128 of 162 | 21.0% | 3 of 37 |

All 3 links are `observed`: run events. One is an Airflow job's, on the Airflow reader's task (D-ai).

| Repository | Units | Correct | Misses | Links found |
|---|---|---|---|---|
| AlexanderNenninger/sverify | 59 | 54 | 5 | 0 of 5 |
| Vdtry-06/origin-trace | 46 | 44 | 2 | 1 of 3 |
| marmotdata/marmot | 35 | 27 | 8 | 0 of 8 |
| Ayycc/data-science-transformation-30 | 17 | 0 | 17 | 0 of 17 |
| Kart-rc/lineage-collection-plan | 7 | 3 | 4 | 2 of 6 |
| tunguyenn99/generative-analytical-insights | 1 | 0 | 1 | 0 of 1 |

The miss rate flatters the reader. Three quarters of the units expect no link. In sverify the reader reads no file at all, so its 54 right answers are right by default. The number to read is 3 of 40 links found.

### Why it misses

Every miss follows from a rule of the approved mapping note. None is a wrong link.

- **23: files the reader never finds (D-ah).** The reader takes `*.openlineage.json` and `*.openlineage.jsonl` files, and files in a folder named `openlineage`. These are `openlineage_events.jsonl` (Ayycc, 17), `events.jsonl` in a folder named `openlineage_events/` (sverify, 5) and `openlineage_events.json` (tunguyenn99, 1). The reader says nothing about them, so these misses are silent. 57 of sverify's 59 jobs are under that folder, and the reader reads none of its files, so none of its jobs is read (LP-bbm1).
- **10: jobs of OpenLineage's dbt integration (D-ai).** marmot (8) and origin-trace (2) commit events from `dbt-ol` runs. The reader counts such jobs without reading them, since the manifest already says what dbt builds, and the read's problems say how many. The labels expect what each job reads and writes.
- **4: writes into tables dbt builds (D-u).** In Kart-rc, a `dbt-ol` fixture's job writes models. The reader gives an unknown for an output into a table dbt builds, not a link, so these 4 are unknowns where the labels expect links.

## After the freeze

### File names with `openlineage` in them (LP-bbm1, 23 December 2026)

D-ah now takes a JSON or JSON Lines file whose name, or the name of a folder it is in, has `openlineage` in it, in any case. Before, the name had to end with `.openlineage.json` or `.openlineage.jsonl`, or the folder be named `openlineage`. Only a file with that ending still says why it is not read: any other JSON file there is passed over, as before. Nothing else in the reader was changed.

| | Frozen | After |
|---|---|---|
| Correct | 128 | 128 |
| Misses | 37 (22.4%) | 37 (22.4%) |
| Without the labels marked `UNSURE:` | 34 (21.0%) | 34 (21.0%) |
| Links to dbt found, of 40 | 3 | 3 |
| Misses with no word from the reader: files it never finds (D-ah) | 23 | 0 |
| Misses: jobs of dbt's integration, counted, not read (D-ai) | 10 | 26 |
| Misses: read, and left out: datasets in DuckDB or at a file's path (D-w) | 0 | 7 |
| Misses: unknowns for writes into tables dbt builds (D-u) | 4 | 4 |
| Right where nothing is right: a job it read | 47 | 50 |
| Right where nothing is right: a job it never read | 78 | 75 |
| False positives | 0 | 0 |

All 23 files are found and read now. None of their jobs links to dbt, but each miss now has the reader's reason:

- **sverify (5):** the 5 jobs are in `python/tests/openlineage_events/dbt_duckdb_project/events.jsonl`, and their `jobType` facet makes them jobs of OpenLineage's dbt integration, counted, not read (D-ai). Its other 31 candidate files are OpenLineage's own test events, copied without a `schemaURL`, and JSON schemas and facets, so they are passed over, as any JSON file that holds no events is. Its 54 right answers are still jobs never read.
- **Ayycc (17):** in `openlineage_events.jsonl`, 11 jobs are of dbt's integration by their `jobType` facet, counted, not read. The other 6 have datasets in the namespace `duckdb`, and 3 of them one at a file's path too. The mapping note's naming takes neither to name a table dbt reads, since neither OpenLineage's naming page nor its client names DuckDB (LP-m90b).
- **tunguyenn99 (1):** the same: the one job of `openlineage_events.json` has two datasets at files' paths and one in `duckdb`.

In origin-trace, three more jobs are read, and rightly link to nothing. Every other link's outcome and reason is as before. [results/after-file-names.json](results/after-file-names.json) has this run, on the reader `a8e8c521…fd26` at `719f798`. The hash takes in `readers/common`, which LP-jd7k changed later, so it is not the one this fix was first scored on, `8237f3dd…7d8f`; the rows are the same. **It is not a new out-of-sample result:** the fix was made after reading this corpus. The result to quote is the frozen one.

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`f65d90e`) before any scoring rule was written or a label read: `c3fdbbe9…`. It covers the reader and its linker, the Airflow reader whose tasks an Airflow job's datasets go on (D-ai), the shared reading and matching code, the parsers it reads with, the dbt parser, and the graph's model and IDs.
2. **The dbt graph.** No dbt project in the sample commits a manifest. marmot's committed manifests are its plugins' test data, in folders that hold no `dbt_project.yml`. So the scorer writes the manifest `dbt parse` would write from each project's files ([../dbt_files.py](../dbt_files.py)), and indexes it as the extension does. What the files cannot say, such as the database and schema, is in [targets.json](targets.json), with where each value was found. Every folder that holds a `dbt_project.yml` has an entry. The values were recorded from the repositories' files, and committed (`feaf72f`), before the reader was run on them.
3. **One value that decides a label.** marmot's `broken_orders` model is `config(enabled=var('include_broken'))`, and its project's vars set `include_broken: false`. So `dbt parse` with no `--vars` leaves the model out. The manifest the repository's run script keeps in `target/` leaves it out too: the failing run that passes `--vars '{include_broken: true}'` writes its manifest to `target-fail/`. The graph therefore has no `broken_orders`, though the events come from the run that built it. The value was recorded before any reader ran, so it stays. That label is one of the three marked `UNSURE:`.
4. **Both readers, as the extension runs them.** Each repository is read once for each of its dbt projects, with the default settings: the OpenLineage reader over the whole workspace, and the Airflow reader over `**/dags`. Both scans are linked into the project's graph, as the extension does, since it runs every reader by default. So a job of Airflow's integration puts its datasets on the Airflow reader's task wherever that reader has it (D-ai). Without the Airflow scan, such a job would be a task of its own with the same edges. The lists would be the same, but the graph would not be the one a user has.
5. **Scored on the graph.** A unit is a labelled `ol_job`. It is matched to the reader's job of the same namespace and name, as the events write them.
   - Its `reads` are its `consumes` edges, and its `writes` its `loads` edges, on its own task or, for an Airflow job, on the Airflow task, with OpenLineage's evidence.
   - A link is correct when both lists are the label's and the label has no `same_as`, since the graph has no link for the node a job is.
   - The reader says that an output into a table dbt builds is unknown (D-u). So a model, seed or snapshot in a label's `writes` is never linked.
   - A `none` link is correct when the reader links the job to nothing and says nothing is unknown about it, in any project. A job it does not read, or reads and leaves out of the graph, claims nothing.
   - The rules are in [tool.py](tool.py), and results are broken down by the kind of file a job's first event is in.
6. **Each miss has the reader's reason.** The reason says what the reader did with the job:
   - **not read:** a job of OpenLineage's dbt integration, which the reader counts and does not read (D-ai); no file of its events is named or placed as one the reader reads (D-ah); or its files were not read, as the read's problems or its unknowns about a file say;
   - **read and left out of the graph:** `unlinked`, with what the reader's notes say of its datasets (a namespace that names no table, such as DuckDB's; a file's path with no symlink to a table; a name that matches no dbt relation), or `opaque`, its unknowns counted and not shown;
   - **in the graph:** `unknown` with the unknown's category, `linked to nothing` with the notes, `wrong node set`, or `same_as` alone.
7. **Nothing is made up for.** The reader's naming does not take DuckDB's namespace to name a table, and it counts dbt's own jobs without reading them. Jobs like these are misses, with those reasons, as the reader leaves them.
8. **Projects are kept apart.** A link is compared in the graphs of the projects its `project_path` names, each kept by its folder. So sverify's two `shop` projects, whose unique IDs are the same, are never mixed. What a job links to in a project its label does not name is `also_linked_in`. A `none` link is about every project.
9. **False positives.** A false positive is a link no label expects:
   - a job no label names that links to a dbt node in any project;
   - a job whose label expects `none` that links to one, which is also that label's miss;
   - a labelled job's links in a project its label does not name.

   A job no label names that has only an unknown is an unexpected unknown.
10. **Tested before the run.** The scorer was tested on synthetic repositories and labels ([test_corpus_score_openlineage.py](../../packages/core/tests/test_corpus_score_openlineage.py)). It was also run on the reader's output for the fetched repositories, with labels written from that output. Neither used the corpus's labels.

## How it was chosen

1. **The plan came first.** The searches, the acceptance criteria, the exclusions and the stopping rule were written on 2026-12-21 before any search ran, and were not changed after. They are in `repos.json` (`search_plan`, `acceptance_criteria`, `excluded`, `stopping_rule`). The plan asked for 12 repositories and recorded any shortfall below 10.
2. **Five GitHub code searches,** each run once on 2026-12-21, in this order, with 100 hits each at most:
   1. `"integration/dbt" eventType schemaURL` in JSON files (events from openlineage-dbt)
   2. `openlineage.io RunEvent eventType` in JSON files
   3. `openlineage.io eventType` in `.jsonl` files
   4. `openlineage.io eventType` in `.ndjson` files
   5. `openlineage.io JobEvent` in JSON files
3. **The commands as written returned nothing.** Each `gh search code` command in the plan returned an empty list with no error ([hits/q1.json](hits/q1.json) to `q5.json`). `GH_DEBUG=api` showed the cause: gh puts double quotes around any query argument that contains a space, so the API received each query as one exact phrase. To run the searches the plan describes, each planned search string was sent once, unchanged, to the code-search endpoint that gh itself calls (`gh api -X GET search/code -f q=<string> -f per_page=100 -f page=1`). Its keywords were as written, and the command's `--language` or `--extension` flag became the `language:` or `extension:` qualifier. The responses, cut to each hit's repository, name, path, sha and URL, in their order, are `hits/q<N>_planned.json`, and every hit number in `repos.json` refers to them. No query, qualifier, limit or stopping point was changed.
4. **Hits were taken in order.** None was skipped for being easy or hard. Hits in the OpenLineage, MarquezProject, apache, dbt-labs and astronomer organisations were passed over, as were repositories already taken or turned down. These are not counted as rejections.
5. **What qualified.** A repository was taken only if it met all of these:
   - it is not a fork;
   - it holds a `dbt_project.yml` of its own;
   - it commits run events or JobEvents as `.json`, `.jsonl` or `.ndjson` files, its own fixtures and examples included;
   - at least one job's dataset names the relation of a node of that dbt project, or the job is itself one of its nodes;
   - it is not an unchanged copy of a template or example;
   - it totals 200 MB or less at HEAD;
   - it can be fetched.

   Repositories whose only OpenLineage files are the spec's schemas, or whose events exist only in code, were turned down. So were repositories whose events name no relation of their dbt project.
6. **Pass 1 read each search until it took two repositories.** Pass 2 then went round the searches one repository at a time. All six repositories came from pass 1, and pass 2 took none.

   | Search | Hits returned (of total) | Repositories in the hits | Taken | Stopped |
   |---|---|---|---|---|
   | 1 | 100 (of 191) | 7 | 1 | at hit 100 |
   | 2 | 100 (of 958) | 36 | 2 | at hit 100 (pass 1 ended at 48) |
   | 3 | 82 | 27 | 2 | at hit 82, the last (pass 1 ended at 48) |
   | 4 | 20 | 6 | 0 | at hit 20, the last |
   | 5 | 85 | 64 | 1 | at hit 85, the last |

   Selection stopped with every search exhausted or at its 100th hit. **That is a shortfall: 6 taken, below the 10 the plan asks for.** The plan was not widened. Of the 95 candidates turned down, 82 have no dbt project at all. Free-William/Derpybase holds both a dbt project and a dbt-ol fixture, and was turned down only for its size (454 MB). The reasons are in `repos.json`.
7. **Pinned.** Each repository is pinned to the 40-character SHA of its default branch's HEAD when it was checked.
8. **Fetched as data.** Sixteen candidates were fetched with `git init`, `remote add`, a shallow fetch of the SHA without submodules, and checkout of `FETCH_HEAD`. Hooks were off (`-c core.hooksPath=/dev/null`, the hooks folder removed), `protocol.file.allow=never` was set, and LFS smudging was off (`GIT_LFS_SKIP_SMUDGE=1`, LFS filters emptied). Nothing from a repository was imported, executed, installed or built.

## How it was labelled

1. **Blind.** The labeller read the corpus README and scorer, and the Databricks, GitHub Actions and Dagster corpora's method and format. It also read OpenLineage's spec, naming conventions and openlineage-dbt's source at the versions the events state, through `gh api`, plus the repositories' own files. It did not read any reader, its design or its tests.
2. **Versions the repository states.** Each event was read against the spec version its own `schemaURL` names. Where a job's or dataset's naming depends on the producer, it was also read against that producer's version, using openlineage-dbt's code and naming conventions at tag 1.24.0, 1.55.0 or 1.56.0. The current spec (2-0-2) and conventions (tag 1.56.0, the latest release) were used only where an event states no version. Each label's `pins` says which version was used and why. Postgres naming is the same at every tag read, and no tag has a DuckDB row.
3. **Every job is a unit.** Each job (namespace and name) in a taken repository's event files is a link, with inputs and outputs gathered across all its events. A job touching no dbt node is `none`. A job named only in another event's parent facet is not a unit, and nor is a nameless expected-event template. Spec schemas, facet examples, client configs, transcripts and events built in code are in `out_of_scope`.
4. **Datasets as written.** Inputs and outputs are listed exactly as the events write them, so a job whose events disagree on a host's case lists both spellings. A dataset names a dbt relation when two things hold:
   - its namespace names the warehouse the dbt target connects to (`postgres://{host}:{port}`, `duckdb://{path}`), or a host the repository's own files equate with it;
   - its name is the relation's `database.schema.identifier`, compared without regard to case.
5. **dbt's rules, from the project files.** Relations were worked out by a script of the labeller's own, from the project files under the target dbt picks by default. It used the values that env_var defaults or the repository's run scripts give, and applied each project's `generate_schema_name`, `+schema` and `+alias`, versioned models, seeds and sources with dbt's defaults. dbt-duckdb's database is the file's stem.
6. **What the lists mean.**
   - `reads` holds the nodes whose relation an input names. `writes` holds the nodes whose relation an output names, and a source's table counts as the source.
   - `same_as` is the node the job is itself: an openlineage-dbt model or seed job, a test job that dbt-ol's structured-logs mode names by the test's unique ID, a repository's own emitter's job typed as a dbt model, or a fixture's job named by a unique ID. Such a job's inputs and outputs are still listed. openlineage-dbt's per-model test job (`<model job>.test`) has no `same_as` and reads the model.
   - openlineage-dbt's parent job (`dbt-run-{project}`) and its per-statement SQL jobs are `none`.
7. **Unknown only when the files cannot tell.** No link needed `unknown`: every namespace and name could be matched, or ruled out, from the files.
8. **Checked by eye.** A script drafted the labels from a hand-written specification per repository. Every link in all six repositories was then checked against the files, and line numbers were also checked mechanically. Vendored OpenLineage fixtures were checked against OpenLineage's tree by blob SHA. The conventions are listed in `repos.json`.

## Label format

One JSON file per repository, `labels/<owner>_<name>.json`:

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "pins": {
    "openlineage": "<the spec version each group of events' schemaURL names, or the current one where none is stated, and why>",
    "naming": "<the producer and naming-convention versions read, and why>",
    "dbt": "<dbt and adapter versions as the repository pins them>"
  },
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "dbt_targets": {
    "<project folder>": {"profile": "...", "profiles_file": "...", "target": "...", "type": "postgres | duckdb",
                         "database": "...", "schema": "...", "generate_schema_name": "...", "models": "...",
                         "namespace_note": "<how the events' namespace was matched to this warehouse>"}
  },
  "dbt_sources": [{"id": "source.<project>.<source>.<table>", "relation": "<database.schema.identifier>", "from": "<where each part came from>"}],
  "event_files": [{"file": "<repo-relative path>", "kind": "<hand-written fixture, captured fixture, run output, example, vendored copy>"}],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": ["<one object per job, below>"]
}
```

A job:

```json
{
  "id": "ol_job:<namespace>/<name>", "unit": "ol_job",
  "file": "<first event file naming the job>", "line": 0,
  "namespace": "<as written>", "name": "<as written>",
  "event_files": [{"file": "...", "kind": "..."}],
  "events": 0, "event_types": ["START", "COMPLETE"],
  "schema_urls": ["<as written, or null>"], "producers": ["<as written, or null>"],
  "parent_jobs": ["<namespace>/<name> of the parent facet>"],
  "inputs": [{"namespace": "...", "name": "...", "nodes": ["<unique IDs whose relation it names>"]}],
  "outputs": [{"namespace": "...", "name": "...", "nodes": []}],
  "same_as": "<unique ID of the node the job is, or null>",
  "project_path": "<dbt project folder, or a list when it touches several>",
  "package": "<dbt project name, or a list>",
  "reads": ["<unique IDs>"],
  "writes": ["<unique IDs>"],
  "expect": "resolved | none | unknown", "unknown_reason": null,
  "notes": "<how it was worked out; starts with UNSURE: when unsure>"
}
```

| Field | Meaning |
|---|---|
| `file`, `line` | The first event, in sorted path order and then file order, that names the job as its own job. The line holds that event's job name. |
| `event_files` | Every file with an event of the job, sorted, so its first entry is `file`. |
| `inputs`, `outputs` | Each distinct dataset the job's events list, with the dbt nodes it names. Datasets named only inside facets are not counted. |
| `reads` | Nodes whose relation an input names. |
| `writes` | Nodes whose relation an output names. A source's table counts as the source. |
| `same_as` | The dbt node the job is itself. |

Nodes are dbt unique IDs: `model.<project>.<name>` (with `.v<N>` for a version), `seed.`, `snapshot.`, `test.` and `source.<project>.<source>.<table>`. A relation that is a model of one project and a source of another lists both. A `resolved` link has a `same_as`, `reads` or `writes`. A `none` link has none of these.

| Repository | Links | `resolved` | `none` | `UNSURE:` | Events | Warehouse |
|---|---|---|---|---|---|---|
| AlexanderNenninger/sverify | 59 | 5 | 54 | 2 | one captured dbt-ol build (structured logs), one hand-written fixture, 11 vendored OpenLineage fixtures | DuckDB |
| Vdtry-06/origin-trace | 46 | 3 | 43 | 0 | fixtures captured from its e2e run (dbt-ol, Airflow's provider), hand-written cases and examples | Postgres |
| marmotdata/marmot | 35 | 8 | 27 | 1 | fixtures captured from openlineage-dbt, duck_lineage and openlineage-spark, hand-written fixtures, one vendored fixture | DuckDB |
| Ayycc/data-science-transformation-30 | 17 | 17 | 0 | 0 | one run output of its own emitter, from the dbt manifests | DuckDB |
| Kart-rc/lineage-collection-plan | 7 | 6 | 1 | 0 | hand-written fixtures | Postgres |
| tunguyenn99/generative-analytical-insights | 1 | 1 | 0 | 0 | one run output of its own script | DuckDB |

## Limits

- **Fixtures only.** There is no production event log in the sample. The events are hand-written fixtures, fixtures captured from test runs, vendored copies of OpenLineage's own fixtures, and two run outputs that a repository's script wrote and committed. Only three repositories (origin-trace, marmot, sverify) hold events written by openlineage-dbt itself, and sverify's come from its structured-logs mode.
- **Small, and short of the plan.** Six repositories were taken against a plan of 12 and a floor of 10. The searches ran out (see above), and the plan was not widened.
- **Uneven.** origin-trace and sverify hold 105 of the 165 links, 97 of them `none`: jobs in hand-written or vendored fixtures that touch no dbt node. Read pooled results per repository too. Ayycc's 17 links are all `resolved`, and they come from a repository-specific emitter, not openlineage-dbt.
- **Two warehouses.** Four dbt targets are DuckDB and two are Postgres. No label covers Snowflake, BigQuery, Databricks, Redshift or Spark dbt targets. Those appear only in vendored fixtures, with no dbt project behind them. No resolved link involves a snapshot. One involves a quoted identifier (Kart-rc's source table `order`, quoted as a reserved word), and none a mixed-case or special-character identifier.
- **No `unknown` links,** so the corpus says nothing about datasets a reader should not resolve.
- **Namespace judgements.** These links turn on reading a namespace as the dbt target's warehouse, and each label's `dbt_targets` explains how:
  - Kart-rc's `postgres://astronomy-db` against a profile on `localhost`;
  - origin-trace's upper-case host, from a run that sets the host that way;
  - tunguyenn99's two-part name under a DuckDB file's namespace;
  - sverify's and marmot's relative DuckDB paths.
- **Two projects with one name.** sverify has two dbt projects named `shop` with the same relation `shop.main.orders`, so their unique IDs are the same strings. Its events were recorded for `python/tests/openlineage_events/dbt_duckdb_project` (its README), and are matched to that project only. A scorer that keys nodes by unique ID alone cannot tell the two apart. Use `project_path`.
- **One labeller, not two.** Nobody checked the labels independently. Three are marked `UNSURE:`:
  - marmot's `broken_orders` job, a model that is disabled under the project's default vars but enabled by the run that made the events;
  - two sverify test jobs whose `same_as` is a test's unique ID, with a hash suffix taken from the event rather than worked out from the files.
- **Relations are stand-ins.** They come from the project files through the labeller's script, not from a manifest dbt wrote. Where a relation is set in a macro, the script cannot see it.
- **Search counts.** The planned `gh search code` commands returned no hits because of how gh quotes a query. The hits used are the same search strings sent once through the API (see above). If only the commands' own output is accepted, this sample is empty.
- **Licences.** Kart-rc/lineage-collection-plan has no licence file, and was read as data only. The labels quote names, paths and short fragments, not code, but scoring fetches the repositories.
