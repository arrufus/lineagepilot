# Implementation plan: the final phases (the G2 window, phases 10 to 12)

**Status**: A draft for the product owner, 3 December 2026. Nothing in it is approved. Once approved, it replaces the Phase 10 and Phase 11 tables of [implementation_plan_next_phase.md](implementation_plan_next_phase.md). It keeps that plan's conventions: [How every reader phase runs](implementation_plan_next_phase.md#how-every-reader-phase-runs), and its [Definition of done](implementation_plan_next_phase.md#definition-of-done).
**Date**: 3 December 2026
**Companions**: [design_next_phase.md](design_next_phase.md) §6.6–6.8, §7 and §10; [design.md](design.md) §11 (budgets)

A bare section reference such as §6.6 points into design_next_phase.md. Paths without a package are under `packages/core/src/lineagepilot_core/`.

---

## Where things stand, 3 December 2026

- **Released:** phases 0 to 9 are done. 0.5.0 was released on 30 November 2026 with six readers: Airflow, the dbt semantic layer, Dagster, Looker, Lightdash and Power BI. CI on `main` is green.
- **Gate G2:** its four weeks run from 30 November to 28 December 2026 (LP-254). Phases 10 and 11 (LP-255, LP-256) block on it.
- **Not yet merged:** PR #55, which records 0.5.0 and closes Phase 9 in beads. It is mergeable.
- **No G2 evidence yet:** the public repository has no issues, so nothing has been filed through the "A review that changed a decision" form since 0.5.0.
- **What the code review found:** the code was read on 3 December 2026, the core, the server, the extension and the webview, and the most serious claims were checked against it.
  - 0.5.0 has **ten bugs**. One is a denial of service from a hostile workspace, and one drops Power BI's unknowns.
  - **Eight gaps** against the definition of done. The largest: the budgets have never been measured with every reader on.
  - **Phase 10 cannot start cleanly:** `loads` edges, which its pipelines write first, would leak impact through every task that runs a model.

  All of it is listed under [Gaps and pending steps](#gaps-and-pending-steps).

## Timeline

| Stage | Focus | Effort (one engineer) | Ends with |
|---|---|---|---|
| W | The G2 window: 0.5.1 with the shipped bugs fixed; the definition-of-done gaps; what phases 10 and 11 build on; Phase 10's corpora and mapping note; the first export route | Inside the window's 4 calendar weeks | 0.5.1; Gate G2 decided (LP-254) |
| 10 | Databricks Asset Bundles with Spark Declarative Pipelines; GitHub Actions; the Upstream section | 4–5 weeks | Release 0.6.0 |
| 11 | Upstream readers: Airflow 3 assets, dlt, Meltano, OpenLineage files | 3–4 weeks | Release 0.7.0 |
| 12 | 1.0: the CI Action, protocol 1 retired, hardening (approved 29 December 2026) | 3–4 weeks | Release 1.0.0 |

**Effort and dates**
- The efforts are the plan's own ranges.
- Phase 10 grows by a week, because the Upstream section and the shared reading pieces move into it from Phase 11 and from the readers (10.2, 10.3).
- Phases 7, 8 and 9 took 3, 3 and 5 calendar days, against 3–6 weeks each. If that pace holds, the calendar is set by what cannot be hurried: G2's four weeks, the owner's decisions and releases, and the teams' answers.
- **Targets at that pace, not commitments:**
  - 0.5.1 by mid-December;
  - G2 decided in the first week of January 2027 (the window ends over the holidays);
  - 0.6.0 by the end of January;
  - 0.7.0 by the end of February;
  - 1.0.0 in March.

**Order**
- G2 can reorder phases 10 and 11 (Q1).
- Phase 12 comes after both (Q3).
- If G2 says stop widening, Phase 12 follows the [deepening work](#if-g2-says-deepen) instead.

---

## Gaps and pending steps

Each item has an ID here so the tasks below can name it, and names its beads issue. Those without one already were filed on 3 December 2026.

### The owner's steps

| Item | Issue | Since | Needed by |
|---|---|---|---|
| Merge PR #55 (the 0.5.0 record and Phase 9's close) | LP-253 | 30 Nov | Now |
| Gather G2's evidence from the teams, and record it. **Done 10 December: G2 passed** ([Gate G2](#gate-g2)). | LP-254 | 30 Nov | 28 Dec |
| Decide on the budgets missed with every reader on (G1): fix each, or set a different budget. W.12 and Phase 10's readers wait for it ([Before Phase 10's readers](#before-phase-10s-readers)). By 10 December all four were fixed and within their budgets, but peak memory has only 6–9 MB of room on a cold start. **Done 11 December: every budget stays as set** (design.md §11). | LP-4ue (LP-qji, LP-6ny, LP-8as, LP-uf9) | 10 Dec | Phase 10 |
| Ask the teams which tools they run (Q1). It was due at the end of Phase 7, and phases 8 and 9 started without it. Asking it in the same conversations as G2 costs nothing extra. | LP-z6l (P1) | 20 Nov | G2 |
| Decide whether the Power BI reader reads PostgreSQL, Athena and Trino navigation: 139 of its 208 corpus misses | LP-d6m | 30 Nov | The window |
| Decide whether every model with YAML columns is a Lightdash table (D-i): 91 of its 153 misses | LP-bss | 30 Nov | The window |
| Publish 0.5.1 (W.2), as for every release | — | — | Mid-December |
| Open and save the hand-written Power BI fixtures in Power BI Desktop. 0.5.0 shipped them unconfirmed. | LP-253.17 | 26 Nov | 1.0 at the latest |
| Turn on GitHub's email privacy settings | LP-iga | 13 Nov | Any time |
| Q4 / D-12: is the no-network promise permanent? | design.md §15 | 16 Nov | 1.0, which states its promises |

### Dated: these fail on their own

- **D1. The npm audit gate's exception expires on 1 February 2027.** (LP-zl7) `GHSA-fc5q-39xc-vjpf` (picomatch, through vsce and ovsx) is accepted until then (`extension/scripts/npm_audit_gate.py`). After it, every push that touches `extension/` fails the build, likely during Phase 10 or its release. The gate's tests use fixed dates, so they will not warn.
- **D2. The minimatch advisory**, through vscode-languageclient, open since 2 November (LP-dy1). The two-week rule has allowed the fix since 10 November.
- **D3. Core's pip-audit exception expires on 8 January 2027.** (LP-ea4, LP-9cu) orjson 3.13.0's four advisories, `PYSEC-2026-4403` to `-4406`, were published 8 to 10 December 2026 with no fixed release. They are accepted until then in the audit step of `.github/workflows/lineagepilot-core.yml`. orjson is a dev dependency only, and never ships. After that date, every push that touches `packages/core/` fails `lint-and-audit`, unless a fixed orjson, two weeks old, is locked, or the exception is decided again.

### Bugs in what 0.5.0 ships

Most severe first.

- **B1. A hostile workspace can hang the server or exhaust its memory.** (LP-o6t)
  - **Where:** `project.py` and `rules/pack.py` check a file's size with `stat()`, then read it with `read_text()`, following links. They do not use `safe_io`.
  - **Effect:** a `dbt_project.yml` or `.lineagepilot/rules.yml` that is a link to a FIFO blocks the server's main process for ever. The review reproduced this in a scratch test. A link to `/dev/zero` has a size of 0, so it is read without end.
  - **Scope:** it happens in Restricted Mode too, and a target outside the workspace is not refused.
  - This is the one finding for [SECURITY.md](../SECURITY.md)'s process.
- **B2. Power BI's annotation unknowns are deleted when the Airflow reader links again.** (LP-otc)
  - **Cause:** `OTHER_READERS` in `readers/airflow/link.py` lists `dagster:`, `looker:` and `lightdash:`. Power BI, added after Lightdash, is missing. So `_airflow_unknown` claims, and removes, the unknowns that `declared.link_owned` makes for Power BI consumers in `lineage.yml`.
  - **Effect:** the server links each reader as its scan finishes, so a DAG edit, or simply Airflow finishing last, drops them. The CLI links Airflow first and keeps them, so the review page and the CLI can disagree.
- **B3. One reader's link error drops all lineage.** (LP-os6)
  - **Cause:** in the server, `apply_scan` calls `reader.link` with no error handling.
  - **Effect:** on the path that links a held scan into the full graph, an error surfaces as "the indexer could not run", and the graph is dropped. On the path where a reader's files changed, the reader stays "being read" for ever.
  - **Why now:** every new reader adds a linker that runs in the server's process.
- **B4. An unread reader looks like "nothing is affected".** (LP-vd1)
  - CodeLens says "↓ nothing downstream" while a reader is still reading or has failed (`packages/lsp/.../features.py`).
  - The Consumers view says "Nothing outside dbt is known to read this." (`extension/src/views/consumersTree.ts`).
  - **Why it is wrong:** the review page says "still being read" or "could not be read", and the client already has each reader's state in `status.readers`. The project's rule is that nothing unanalysed reads as nothing affected.
- **B5. Problems never reach the review.** (LP-gi7)
  - **What is not rendered:** a reader's `problems` and the project's `problems`. Only the Pipelines view shows them, five at most.
  - **Silently dropped, as a result:**
    - a `lineage.yml` pipeline whose tool is `looker`, `lightdash` or `powerbi` (`readers/airflow/scan.py`);
    - a templated `macro-paths` (`project.py`), so a changed macro becomes an "other file" instead of an unknown;
    - the annotation file's problems, under the CLI's `--no-airflow`.
- **B6. A moved target path leaves the readers on the old manifest.** (LP-m2b)
  - `reload_project` updates the index's project but not each reader runner's (`packages/lsp/.../server.py`, `readers.py`). So Airflow and Dagster evaluate selectors and asset keys against a stale or missing manifest.
  - The file watchers are also registered a second time under the same ID, without the first being removed.
- **B7. Airflow's folders are not bounded.** (LP-33j)
  - **Unbounded:** `lineagePilot.airflow.dagFolders` has no `maxItems` or `maxLength`, and its `clean_paths` has no cap. The other four readers allow 50 folders of 200 characters.
  - **Why it matters:** the setting is resource-scoped, so a workspace's own settings can give it thousands of patterns, each walked and watched. That fails the definition of done.
  - **Also:** `.` becomes the watch glob `./**/*.py`, where the other readers write `**`. VS Code probably does not match it, which is not confirmed.
- **B8. Lightdash ignores `acknowledged` for the unknowns it finds while linking** (LP-zul) (meta SQL, a missing field or join, a chart's field). Looker and Power BI pass the acknowledgements to their linkers. The README says `acknowledged` answers any reader's unknowns.
- **B9. An exposure folded into a BI row can vanish** (LP-t6n) (`analysis/review.py`, `_one_row`).
  - Past 50 matches it is neither listed in `sameAs` nor counted.
  - When the row has an owner of its own, the exposure's owner is lost.
  - LP-4fe is a different counting issue.
- **B10. In the Markdown, an unknown whose subject is a path is listed under "dbt"** (LP-cwr) whenever several tools have unknowns. An Airflow file's unknowns are an example (`export/review_markdown.py`).

### Gaps against the definition of done

- **G1. The budgets with every reader on have never been measured.** (LP-rpj)
  - **Coverage:** `server_budgets.py` has workloads for Airflow and the semantic layer only. Its `--readers none` does not turn the other readers off.
  - **What it misses:**
    - the warm start is timed before the readers link;
    - CodeLens and impact are timed only once every reader has settled.
  - **Dagster** has no scan budget at all, though 9.9's note says it does.
  - **Headroom:** with two readers, the review of 100 models already used 85% of its 300 ms.
  - **Measured 10 December 2026** (LP-rpj, closed; design.md §11, "All six readers on"). With all six readers on at 5,000 models, three budgets are missed:
    - impact while the readers link, 615–1,183 ms against 300 (LP-qji, closed: now 71–107 ms);
    - a review of 100 changed models, 530–548 ms against 300 (LP-6ny, closed: now 262–273 ms);
    - peak memory, 668–687 MB against 500 (LP-8as, closed: now 433–489 MB, with 11–14 MB of room on a cold start).
  - **The warm start lost its room with LP-8as,** 0.94–1.00 s against 1 s, and has it back: 0.81–0.86 s (LP-3ck, closed).
  - **And a stall:** the rules hold the server for about 2 s after "ready", with or without readers (LP-uf9). Everything else holds, the warm start with 3–6% of room. The rules now run in slices (LP-uf9, closed), and so do the readers' links (LP-qji, closed).
- **G2. Dagster's unreadable files are summary problems, not unknowns:** (LP-26n) a Python syntax error, the evaluator's budget, and a malformed or oversized `defs.yaml` or `workspace.yaml`. Every other reader makes these `syntax_error` or `limit` unknowns at the file. Together with B5, they never reach the review. **Done, 20 December:** each is a `syntax_error` or `limit` unknown about its file, named `dagster:` and its path, listed in every review and answered in `lineage.yml` by its file. A file too large to check is one when the workspace has Dagster files. More than 5,000 files, and those discovery left unchecked, stay problems, as Airflow's do.
- **G3. Lightdash parses SQL with sqlglot in the server** (LP-1l6), on the event loop, outside the child process's time and memory limits (`readers/lightdash/link.py`). The design (§7.2) and the server's own note on sqlglot (LP-SEC-05) both rule that out. **Done, 11 December:** the child process parses the SQL, the tables' found in the manifest without decoding it whole, and the linker parses none (design.md §11).
- **G4. The Python readers have no cap on total bytes.** (LP-3h5) Airflow and Dagster stop at 5,000 files of 2 MB; the BI readers stop at 64 MB in all. Over the limit, the whole reader is killed instead of each extra file being `limit`. **Done, 12 December:** each scan reads at most 64 MB of the files it parses, with the modules they import and Airflow's SQL files, and each file past that is `limit` (for Dagster a summary problem until G2 was done). Discovery reads at most 256 MB of Python to tell which files are DAGs or Dagster's, and says how many it left unchecked.
- **G5. Hostile coverage is uneven.** (LP-lny) **Done, 21 December:** filters nested past the limit are a `limit` unknown at the chart, and Lightdash's tests try them, an alias bomb and YAML nested too deeply. The Markdown injection tests give hostile names to a Looker, a Lightdash and a Power BI consumer, their `sameAs` exposures, each tool's problems and its unlinked line. The integration tests' workspace sets each reader's paths outside it in every form, thousands of times, and a real VS Code checks the server kept none, and at most 50 of any.
  - Lightdash's own tests have no deep-nesting or alias-bomb case.
  - Its filter depth limit drops filters silently instead of `limit`.
  - BI rows (consumers, `sameAs`, the boundary lines) are not in the Markdown injection tests.
  - Hostile reader `paths` settings are not tried in a real VS Code.
- **G6. The semantic layer's unknowns have no line and no category, and `acknowledged` cannot answer them.** (LP-xv6) A Fusion manifest's missing semantic layer is said only in the README, not at run time. **Done, 21 December:** each unknown is at the line of its properties file that names its node or field, found as the index builds the graph, reading only the files that hold one. Its reason gives its category. `acknowledged` answers it by file, or file and line, applied to the graph when it loads and each time the annotation file changes, since the cached graph is keyed by the manifest alone. A Fusion manifest with no semantic layer is a warning of the parse and a note of the review.
- **G7. The Power BI fixtures are not checked against the PBIR schemas they name.** (LP-40d) That check is offline, and it narrows LP-253.17 without Power BI Desktop. **Done 21 December:** the schemas are pinned in `tests/fixtures/powerbi/schema/`, and every fixture file, and what the tests' helpers write, is valid by its own. The helpers' `report.json` lacked its required `themeCollection`.
- **G8. The corpus evidence has small holes.** (LP-5hw)
  - The reader hashes leave out files the readers read: `_json.py`, `safe_yaml.py` and `data_flow_annotations.py` for Airflow, and `safe_yaml.py` for Power BI.
  - `fixtures/impact-shop/PROVENANCE.json` does not mention the hand-written BI folders.
  - 9.7 asked 9.8 to check Power BI's `logicalId`, and nothing records that check.
  - **Done 21 December:** every corpus's `HASH_FILES` holds the parsers and rules its reader and the shared reading code import, and what those import, which a test checks. Airflow's gained those three and two more, and every reader's gained `base.py` and `dbt_semantic.py`. The provenance names the hand-written LookML, Lightdash and Power BI files, and says Power BI Desktop has not confirmed the last. The `logicalId` check is recorded in the exposures section of [design_next_phase.md](design_next_phase.md): it is never the URL's report ID.

### Debts that grow with each reader

- **R1. Hard-coded lists of readers.** (LP-pd4) Each new reader must remember to update:
  - `OTHER_READERS` in Airflow's linker, `OWNED` in `declared.py` and `_other_tools` in the DAG scan;
  - `_PIPELINE_ORIGINS` in `analysis/impact.py`;
  - `READERS` in `server_budgets.py`;
  - the CLI's hand-written block per reader.

  B2 and part of B5 come from them. They can all be derived from the registry.
  - **Done, 11 December (LP-pd4).** The registry says which readers find pipelines and which find consumers, and what the readers of pipelines find (`PIPELINE_READERS`, `CONSUMER_READERS` and `PIPELINE_ORIGINS`). These take them from it:
    - Airflow's linker, for the other readers;
    - `declared.owned()`;
    - `_other_tools`, which read the registry already;
    - impact's unknowns;
    - the server's Pipelines and Consumers views.
  - **`server_budgets.py`'s workloads are code,** one for each reader. A test already fails when a reader has none, and now each workload is tested for every reader in the registry.
  - **The CLI's block per reader is LP-id8's** (R2), since it is how the CLI runs readers.
  - **A test across the readers:** what the annotation file declares for each reader but Airflow stays that reader's, whichever links last and with the Airflow reader off; impact lists every unknown from a reader of pipelines.
- **R2. The CLI does not run readers through the registry, or in a child process with limits** (LP-id8) (`cli.py`). That matters most for the CI Action (12.1), which runs on a pull request's code.
  - **Done, 12 December (LP-id8).** The CLI's `review` and `impact` run every reader in the registry, each in a child process with the server's time and memory limits, three at a time, and link them in the registry's order.
  - **One child for both.** The server and the CLI start the same child, `readers/child.py`, and say why a read gave nothing in the same words. The memory limit and its watch moved from the server to the core (`limits.py`, `children.py`), so the server's async watch and the CLI's thread share how memory is read.
  - **A failure costs one reader.** A reader that cannot be read or linked is "not analysed", with the reason, as on the panel. The others are still read; before, a link error stopped the CLI.
  - **Options from the registry.** Each reader's options come from the registry: `--<tool>-path`, `--no-<tool>`, and one per setting, such as `--looker-sql-dialect`. The names already in use stay, `--dag-folder` among them.
  - **Not changed:** `lineagepilot airflow`, which prints the DAG scan as it is, still reads in its own process.
- **R3. The server starts every reader's child at once, with no cap.** (LP-aua)
  - The children are not given the user's artifact size setting, so their memory limit comes from the core's default.
  - Each child walks the workspace, and the Airflow and Dagster children each parse the manifest again.
  - Scans are not cached, so every warm start runs all of them.
  - Phase 10 and 11 take this from five children to about nine.
  - **Done:** since 11 December (LP-aua), the children take turns, three at a time, and each is given the user's artifact size, so its memory limit is the indexer's. Each child still walks the workspace, Airflow and Dagster still decode the manifest, and scans are still not kept between starts. On Windows CI the extension's tests that make every reader read again slowed with the cap, but the readers were not the cause (LP-l21, design.md §11).
  - **Done, 21 December (LP-dbg):** each manifest is decoded once for every reader's child, through a view the first one writes, and each scan is kept between starts, under a name made from the workspace's stamp for that reader. At 5,000 models a warm start links every reader in 3.56–3.82 s, against 6.68–8.28 s, and the peak memory of the server and its children fell from about 2.9 GB to 1.6 GB (design.md §11). Each child still walks the workspace.
- **R4. A reader's scan, up to 128 MB of JSON, is decoded whole on a thread.** (LP-ey9) That holds the GIL, so the event loop stalls. It is also the peak in memory that snapshot format 3 was built to avoid. A scan held during a cold start is not released if a later scan fails. **Done:** a scan is released on failure since 10 December (LP-8as), and decoded a batch at a time as it is linked since 11 December (LP-ey9).
- **R5. With the default settings, editing any DAG file reads every reader again.** (LP-3wq) Dagster's `.` owns every `.py`, and a file with two owners restarts all of them (`packages/lsp/.../watch.py`). A deleted or renamed folder is a single event that no reader owns, so it is ignored. This may be behind LP-31y.
  - **Done, 11 December (LP-3wq).** A file is read again by the readers that own it, so a DAG file is read again by Airflow and Dagster, and not by Looker, Lightdash or Power BI.
  - **A deleted folder never reached the server.** VS Code sends it only to a watcher whose glob matches the folder itself, and every reader's globs match files.
  - **A new folder could lose its files on Linux** (LP-4uf). There VS Code may report a new folder and miss the files written into it at once, as a checkout writes them.
  - **The fix:**
    - Each reader now says which files its scan read (`files_read`, in the reader contract).
    - The server watches their folders, the folders above them and the workspace's root, as one pattern, for what is created or deleted in them.
    - A deleted folder is read again by the readers that read a file in it. A new one is read again by the readers whose folders it is in.
  - **Still not seen:** a folder moved in from outside the workspace, and a new folder elsewhere whose files went unreported.
- **R6. The annotation file is read by each reader** (LP-zng).
- **R7. Tables and settings are kept twice.** (LP-m5a)
  - Of the tables `kinds.ts` shares with `readers/tools.py`, only `BOUNDARIES` is held in step by a test.
  - A reader's setting touches five places in the extension.
  - The review page groups and orders rows by hand, apart from the Markdown, and already differs from it: "Tasks Cosmos should render", where the Markdown says "Derived".
  - The readers repeat helpers (`clean_paths`, `_files_under`, `_answered`, `_records`, the summary's JSON).
  - **Done, 12 December (LP-m5a).**
    - **The tool tables:** a test holds every table `kinds.ts` shares with `readers/tools.py` in step (`tests/readers/test_tools.py`). The core's workflow runs it when `kinds.ts` changes too.
    - **The settings:** one table in the extension, `SERVER_SETTINGS` in `settings.ts`, gives the server its options and the list of settings that restart it. Defaults are package.json's alone. One test checks every reader's paths setting, and another that the README lists every setting with its default. The core's `tests/readers/test_settings.py` fails when a reader's option is not in the table. A reader's new setting is now a row in the table, a setting in package.json and a line in the README.
    - **The review's rows:** the page orders and counts a tool's rows as the Markdown does, and both are checked against the same cases (`tests/fixtures/review/rows.json`). The page sorted rows that are not labelled by name alone, in the browser's collation; it now sorts them as the Markdown does, by kind first and by code point. All three places call the tasks Cosmos should render "Tasks Cosmos should render", the Markdown included.
    - **The helpers:** in `readers/common/`: `clean_paths` and `files_under` in `folders.py`; `objects` beside `strings` in `scan_file.py`; the checks on an unknown and `answered` in `records.py`; `clip` and the summary's JSON in `summary.py`. Dagster's `_answered` and `_well_formed`, and Looker's `_located` for content, check other fields, so they stay.
    - **F14 (LP-mwj)** keyed `ROW_WORDS` by tool, on 12 December.

 
- **R8. Protocol 2 has changed in place seven times since it shipped.** (LP-qs3)
  - There is no `protocol/v2/` snapshot, and no test that the core's enums match the schema's.
  - The server's end-to-end tests still ask for protocol 1 by default, which no shipped client speaks. That includes the four that run on Windows.
  - **Done, 13 December:** `protocol/v2/` is protocol 2 as 0.5.1 shipped it: 0.5.1 changed it in place once more, adding `readers` to `lineage/consumers`, so 0.5.0's would refuse the server's answers. A test fails if the schema changes anything but a description while it speaks only protocols 1 and 2, and another holds the core's `Origin`, `Confidence`, `EdgeKind`, `NodeKind` and four more to the schema's lists. The server's tests ask for protocol 2 by default and hold its answers to `protocol/v2/`; protocol 1 keeps its own tests.

 
- **R9. Windows.**
  - **LP-7t7:** the server's unit tests have not run on Windows CI since 2 November. The review found a likely cause:
    - the tests start children with `sys.executable`, which in a uv environment on Windows is a launcher;
    - from Python 3.12, asyncio's `wait()` waits for every pipe to close;
    - so a surviving grandchild blocks it.
  - **Not run on Windows:** the Airflow, BI-hostile, protocol-version and reader end-to-end tests.
  - **Flaky there:** LP-264 and LP-31y, both fixed since 11 December.
    - *LP-264:* from 10 December, when the work after "ready" began to run in slices between messages (LP-qji), the test's ten artifact changes made two reindexes in about half the extension's runs on Windows, Python 3.10, within the suite's 100 ms debounce. The test now uses the editor's 1 s.
    - *LP-31y:* the Change Impact Review reviewed for ever. Each review starts with Git's status, which fires Git's change event, so the panel reviewed again a second later. It also dropped a review that a later one had overtaken. On Windows a review's Git commands take seconds, so few reached the page, and a test waiting for the review to follow a change timed out. The reader cap made it worse (LP-l21, design.md §11). The panel now ignores the event from its own status run and shows each review as it ends.
- **R10. Untested runner paths:** (LP-q9h) a reader's timeout, a child stopped for memory, and a link error (B3). The server's memory watch stops silently if its first reading fails, which on macOS and Windows removes the only memory limit.
  - **Done, 11 December (LP-q9h).** Each path is tested, as are a scan that cannot be read and a failed read beside a reader that read.
  - **The memory watch** reads again after a failed reading while the child runs, and logs a warning after three failures in a row. It ends quietly once the child has exited.
  - **A scan that cannot be read** gives the system's words, such as "Permission denied", not only the error's type, and not the scan's path. An error the server does not expect is logged with its traceback.
  - **The end-to-end tests that wait for the readers before a review** fail with a timeout of their own when a reader never finishes. Before, they were handed a review taken while it still read.
- **R11. No scheduled CI.** (LP-zzu) The conformance jobs, against dbt, Dagster and `lkml`, run only on a push, at pinned versions. So a tool release that changes its format is found by a user, not by CI, though the design rates that risk high (§12).
- **R12. The extension's coverage gate counts total lines only,** (LP-el1) and nothing lints beyond `tsc --strict`. **Done 21 December:** each file must also reach 40% of its lines, in the integration tests' coverage and the webview's (the lowest today is 54%). `npm run lint` runs ESLint with typescript-eslint, typed, for floating promises and unused code, in the build job. The code had none of either.

### What phases 10 and 11 need first

- **Upstream.**
  - **U1. `loads` would leak impact through control flow.** (LP-5d3) Downstream of a model, traversal reaches the task that runs it (`orchestrates`). From that task it always follows `loads` (`analysis/traversal.py`).
    - In a scratch test, a change to a model run by one task marked a source loaded by a later task, and every model below that source, as `declared`. Upstream traversal leaks the same way.
    - It must be fixed before any reader writes `loads`, or G2's 2% false-positive ceiling is at risk.
    - **Done, 12 December:** a path that takes a step of control flow takes no `loads` after it, downstream; upstream, a path that comes through what a task loads takes no control flow after it (`traversal.closes`). `traverse` and `impact` both keep it, and a task first reached by control flow is expanded again when data reaches it. The scratch case is `tests/analysis/test_loads.py`, through traversal, impact, a changed column and the review.
  - **U2. Nothing writes `loads` yet, and `produces:` means `orchestrates`.** (LP-7yh) A `lineage.yml` task's `produces:` and an Airflow SQL task's writes become `orchestrates` edges. So a task that writes a source sits downstream of that source. Whether `produces:` of a source becomes `loads` changes what existing annotations mean: an owner's decision.
    - **Decided 13 December: `loads` (option A).** A `produces:` entry that names a dbt source, or a table that is a source's relation, becomes `loads`, and so does an Airflow SQL task's write into one. An entry that names a model stays `orchestrates`, since the task runs it. Each keeps the confidence it has today: `declared` for an annotation, the SQL's for a SQL task.
    - The alternatives were a new `loads:` key (B) or a flag on each entry (C). Both would have left every existing file with the task downstream of the table it writes.
    - The change of meaning is in the changelog of the release that makes it (10.2).
    - **Filed as LP-d1q.** The readers that write `loads` come after the review can show them (LP-b1i).
    - **Done, 13 December (LP-d1q).** The Airflow and Dagster linkers write `loads` for a `produces:` of a source or of its table, and the Airflow linker for a SQL task's write into one. They share one rule (`references.written`). A write resolves a table to the sources that read it before what builds it, so a table that dbt builds, as a seed can, and a source reads is the source's. impact-shop has an `ingest` DAG whose SQL task fills `raw_orders`. A golden review of a change to its source lists that task under Upstream, through the server and in a real VS Code. The changelog's Unreleased section says what changes for existing files.
    - **Found on the way:** an Airflow task's SQL `reads` and its annotation's `consumes:` are `orchestrates`, which LP-5d3 treats as control flow. So the models below what such a task loads are not reached from what it reads, as a Dagster task's are. Filed as LP-2r6.
  - **U3. Files beside the dbt project are lost.** (LP-0gs)
    - The review counts changed files outside the dbt project and drops them (`gitdiff.py`, `packages/lsp/.../methods.py`). It maps changed files only to manifest nodes (`analysis/review.py`).
    - The language client attaches only to `.sql` and `.yml` files under the project's root (`extension/src/server.ts`).
    - Bundles, workflows, dlt and Meltano usually sit at the repository root. So do many DAG folders today (LP-o59).
    - **The review's half done, 14 December (LP-0gs, LP-o59).**
      - A changed file anywhere in the workspace reaches the review, in the CLI and through the server. A file outside the workspace is only counted, now as `outsideWorkspace`. Protocol 2 still gets `outsideProject`.
      - A file no dbt node maps to maps to what a reader read in it: a DAG file to its DAG and tasks, a LookML file to its views, a TMDL file to its table. Each is followed downstream at model level. A changed task says what it runs, the tasks it follows and what it loads, on the review page and in the Markdown.
      - **Paths are relative to the project**, as the graph writes a reader's files, so a DAG file beside it is `../dags/daily.py`. W.7 said "workspace-relative paths". That would have split one review between two ways of writing a path: the graph, an impacted task's `file` and a reader's unknowns are all relative to the project, and protocol 2 shipped them so.
      - A monorepo with the project in `analytics/` and its DAG files at the root has a test through git, the CLI and the server, which agree.
      - **Still to do, the editor's half:** the language client attaches only to `.sql` and `.yml` files under the project's root, `projectOf` picks the innermost project, and opening a DAG file filters its own nodes out.
    - **The editor's half done, 14 December (LP-0gs).**
      - The server's `lineage/nodesForFile` maps a file beside the project as the review does, so a DAG file at the root is `../dags/daily.py`.
      - A file in no project is asked of each running project of its workspace folder, the nearest first, and the first whose graph has it answers (`projectsFor`). **Analyze Impact** and the other commands find their project the same way.
      - With no dbt node in the file, the **Pipelines** view shows the file's own pipelines and tasks, of its tools alone, and the **Consumers** view asks about what a reader read in it, save pipelines and tasks. A file with dbt nodes is asked about those alone, as before. A LookML view's or a TMDL table's fields that read its own columns are no longer listed as reading it.
      - **The language client's document selector is unchanged.** The views ask the server directly, and nothing the client serves (CodeLens, hover, diagnostics) is for a reader's file yet. Widening it would send each edit of every Python file to the server for nothing. A CodeLens on a task would be the reason to widen it.
      - The `monorepo` label runs a real VS Code on impact-shop in `analytics/`, with its DAG files, LookML and Power BI Project at the root. A DAG file there shows its DAG and tasks in the Lineage and Pipelines views, and a TMDL table the pages that read it. On main's extension, 4 of its 5 tests fail.
  - **U4. The review has no Upstream result** (LP-b1i) in its JSON, in the protocol's `ReviewResult`, in the Markdown's fixed list of parts, or on the page. The page also says a pipeline "runs" what it touches.
    - **Done, 13 December (LP-b1i).** A changed source lists its loaders under **Upstream**, in the JSON's `upstream`, the Markdown and the page, cut on its own and placed in the editor. A pipeline row's `loads` names what it loads on a path that reaches it through what it reads, and the page and the Markdown say "loads" beside "runs" and "runs after", rather than calling a load a run. A loader keeps its evidence's confidence. Its owner shows in its own row and not in **Owners**. The Markdown also gained words for protocol 3's six origins. Until LP-d1q, nothing writes `loads`, so the section is tested on graphs built in the tests.
  - **U5. The Pipelines view misses a load into a physical table** (LP-4mz) (`readers/views.py`), though traversal follows it.
    - **Done, 13 December (LP-4mz).** A task's `loads` edge into a physical table is about each source that reads the table, as traversal's `_loads` and `_loaded_by` have it. So the view lists the task for those sources, and its `nodes` names them. A table that no source reads is still listed as itself, in the view of every task. A task that only reads the table, and a model that builds it, are not what the load is about. No reader writes such an edge yet: LP-d1q's rule links a write to the source itself, so this is tested on graphs built in the tests.
- **Confidence.** One issue for both: LP-sn4.
  - **C1. Adding `observed` would crash three copies of the confidence order.** `graph/model.py`, `analysis/impact.py` and `readers/views.py` each rank with `.index` on a tuple of three, so a fourth value raises. A fourth copy, `CONFIDENCE_RANK`, would silently rank it weakest.
  - **C2. The graph webview draws any confidence it does not know as `declared`.** Its styles, legend and screen-reader text know three.
  - **Done, 20 December (LP-sn4).**
    - **The order:** `CONFIDENCE_ORDER` in `graph/model.py` is the only one: declared, observed, inferred, heuristic, with `strongest` and `weakest`. The owner put `observed` below `declared` and above `inferred`. Its copies are gone: in the edge's confidence, impact (whose levels were three lists), the views, the Looker, Lightdash and Airflow linkers, and the evaluator's `CONFIDENCE_RANK`, which now raises on a value it does not know.
    - **The rules:** MED_001 and MED_002 are no surer than the dependencies they read, so one only a run shows makes a finding `observed`. A test runs every rule with each dependency declared and then observed.
    - **The webview:** `CONFIDENCE_LINES` and `CONFIDENCE_ORDER` in `labels.ts` give each confidence its line, its legend row and the screen-reader text, so the compiler checks those. A test checks that `styles.css` and `theme.css` draw each line, and that the lines differ. `observed` is dash-dot. The README and the walkthrough name all four.
- **Wording.**
  - **L1. Row wording is keyed by subkind alone** (LP-mwj) (`ROW_WORDS`, in both languages). A Databricks `job`, a GitHub Actions `schedule` or an Airflow 3 `asset` would take Dagster's labels, order and heading.
    - **Done, 12 December (LP-mwj).** `ROW_WORDS` is keyed by tool, then subkind, in both languages, and only Dagster has rows in it. Another tool's `job`, `schedule` or `asset` is a task row, sorted by kind and name, and its part's column says "Task". A job's schedules sort under it only in a tool that labels both. The shared row cases now include a GitHub Actions job and schedule. What Dagster's rows show is unchanged.
  - **L2. A cron is shown only beside a `job`.** (LP-1wo)
    - **Done, 14 December (LP-1wo).** A row's cron is its own `cron` property, as a Dagster schedule's is, or else its pipeline's, found from its `pipeline` property as the Pipelines view finds it (`pipeline_of`). So a workflow's jobs and a Databricks job's tasks show the schedule their pipeline holds.
      - **What a reader writes:** `cron` on the pipeline node, as one cron or a list of them. The review joins a list with `; `, since a cron's own fields hold commas and spaces but no semicolon. The protocol's `cron` is still one name, so protocol 2 needs no change.
      - **How it shows:** the Markdown and the page show `cron` on its own where there is no `job`; a Dagster schedule's stays beside its job.
      - No reader writes a pipeline's cron yet, and an Airflow DAG's `schedule` is not read, so this is tested on graphs built as tasks 10.5 and 10.8 will build them.
- **Protocol.**
  - **P1. Every planned addition changes a closed list.** (LP-jsw) These are:
    - `observed`;
    - the origins `databricks_bundle`, `github_workflow`, `dlt_static`, `meltano`, `openlineage` and `export`;
    - an export's date;
    - an Upstream section.

    The generated client checks strictly, so each needs a schema change. That is the moment for protocol 3, which retires protocol 1. The client speaks only 2, but its schema still requires protocol 1's `airflow` fields and leaves protocol 2's optional.
    - **Done, 13 December (LP-jsw).** The schema is protocol 3, which the extension speaks; the server speaks 2 and 3, and a client offering only protocol 1 is told to update.
      - **Added:** the six origins, `observed`, an export's file and date on each reader's summary, the review's `upstream` (empty until 10.2), and `loads` on a pipeline row (empty until 10.2 fills it). All are required, as are the fields protocol 2 left optional.
      - **Gone:** the kinds `airflow_dag` and `airflow_task`, and the `airflow` fields of the status and the review. The core no longer writes the review's, so `lineagepilot review --json` is protocol 3's review without `locations`; 10.9's CHANGELOG must say so.
      - **Protocol 2:** the generator carries `protocol/v2/`'s definitions into the server, which adds back protocol 2's `airflow` fields and fits each answer to them. A key protocol 2 lacks goes, as does a list item needing a value it lacks, so whatever protocol 3 gains before it ships needs no change there.
      - **The enum test** allows the schema only the reserved values above beyond the core's. Protocol 3 is frozen as 0.6.0 ships it, in `protocol/v3/` (10.9): a change to anything but a description is protocol 4.
- **Shared reading code.**
  - **S1. Turning a dbt command into a project and a selection is inside the Airflow scanner** (LP-85x) (`readers/airflow/dag_static.py`), and Dagster has its own copy (`readers/dagster/selection.py`). Phase 10's two readers would make a third and fourth.
    - **Done, 13 December (LP-85x).** `readers/common/dbt_commands.py` turns a command into a project and the nodes it runs, from plain strings:
      - `find_project`: the path, the working directory, the container's mounts, and the workspace's only project;
      - `select_nodes`: what each command runs, `dbt test` as the selected nodes with a test, and a stand-in with no models said to be generated.
    - The Airflow scanner still turns the DAG file's values into those strings.
    - Dagster's `selection.py` was not a copy. A dbt asset definition has no command, and its records and asset keys are Dagster's. It takes only the node types dbt can select.
    - Both Airflow corpora and the Dagster corpus score as before, link for link, and every scan's output is unchanged byte for byte (the corpus READMEs, "The shared dbt commands").
  - **S2. The shell parser has gaps that GitHub Actions will hit.** (LP-nrk)
    - It takes no starting directory.
    - It does not see past `if … then` and `for … do`.
    - It does not know these wrappers: `uvx`, `pipx run`, `pdm run`, `hatch run`, and OpenLineage's `dbt-ol`.
    - It calls `${{ }}` "Jinja", and the category is chosen by matching that word.
    - The selector does not run `state:modified+`, the usual CI selection, or `group:`, `access:` or `version:`.
    - **Done, 14 December (LP-nrk).** In `readers/common/shell.py` and `selector.py`:
      - **A starting directory:** `find_dbt_in_shell`, `find_dbt_in_argv` and `parse_dbt_argv` take the directory the commands start in. `cd`, and a shell they start, move from it. A wrapper's option that moves the command moves it for that command alone: uv's `--directory`, Poetry's `-C`, `env -C`, `sudo -D`. pdm's `--working-dir` is taken from the pdm project's root, so it leaves the directory unknown.
      - **Reserved words:** `if`, `then`, `elif`, `else`, `do`, `while`, `until`, `!` and `{` before a command; the head of a `for`, `select` or `case` runs nothing; `function f` is skipped to its body.
      - **Wrappers, with their options:** `uv run`, `uv tool run`, `uvx`, `poetry run`, `pipenv run`, `pipx run`, `pdm run`, `hatch run` (its matrix filters and `ENV:command`), `env`, `sudo`, `exec` and `time`. OpenLineage's `dbt-ol` is read as dbt, with its own `--openlineage-dbt-job-name` skipped.
      - **Templates:** a reader says what its tool fills in. Airflow's is Jinja, as before; `GITHUB_EXPRESSION` is `${{ }}`, named "GitHub Actions expression", and a `{{ }}` without the `$` is the shell's own text. Each unknown carries the category of the syntax met (`DbtInvocation.unknowns()`), and the Airflow scanner no longer matches the word "Jinja".
      - **The selector:** `group:`, `access:` and `version:` as dbt-core 1.12 runs them. A stand-in manifest has versions but no groups or access levels, so those are unknown over one, never a guess. `state:modified`, with graph operators, in intersections, exclusions and YAML selectors, is the changed nodes when the caller gives them (`select(..., changed=...)`). Without them, the selection is unknown and says it is what changed (`Selection.state`). Other `state:` values stay unsupported.
      - **Checked:** 12 new expressions agree with real `dbt ls` on dbt 1.12.6 and 1.9.10, 55 of 55; the shop fixture gained a group and access levels for them. Both Airflow corpora and the Dagster corpus score as before, link for link (the corpus READMEs, "The shell parser and selector"). Every scan is unchanged byte for byte but one reason: the Cosmos fixture's `state:modified+` now says it selects what changed.
  - **S3. There is no shared `${var.x}` resolver.** (LP-96p) `**` include matching lives only in Looker's `includes.py`. PyYAML reads a workflow's `on:` key as `True`. `.databricks`, a bundle's deployment state, is not a folder scans skip. Task IDs are not escaped, so dotted workflow names are ambiguous.
    - **Done, 14 December (LP-96p).** Each piece follows the pinned tool's own source, the Databricks CLI at `v1.28.0`:
      - **`${...}` references** (`readers/common/bundle_references.py`): the syntax of `libs/dyn/dynvar/ref.go`, with `$${…}` escaped. `${var.x}` is the variable's default as the reader merges the target's into it, and the reader is told which variables it took. `${bundle.*}`, `${variables.*}` and `${resources.*}` are the configuration's. A lookup, a variable with no default, `${workspace.*}`, `${artifacts.*}` and an `id` are left as written, each with its reason. One reference alone keeps its value's type; inside a string, a value is written as Go's `fmt.Sprint` writes it. Cycles, depth, text and size are bounded, so references to lists of references cannot be a "billion laughs". The shell parser names one left unfilled a "Databricks bundle reference" (`shell.BUNDLE_REFERENCE`), where any other `${X}` stays a shell variable.
      - **Patterns** (`readers/common/globs.py`): Looker's `**` matcher, with its work budget, now shared, for a pipeline's `glob`, a folder that ends `/**`. Beside it, Go's `filepath.Match` and `Glob`, for a bundle's `include:`. **The CLI does not recurse on `**`**: it expands includes with Go's `filepath.Glob` (`bundle/config/loader/process_root_includes.go`), where `**` is two `*`, so `resources/**/*.yml` names the files one folder down. Task 10.4 reads includes as the CLI does.
      - **YAML 1.2** (`safe_yaml`, `core=True`): the core schema, as GitHub reads a workflow and the CLI reads a bundle (`go.yaml.in/yaml/v3` 3.0.6). `on`, `yes` and `off` are strings. `0777` is 777, and a date is a string. `<<` still merges. Tasks 10.4 and 10.8 read with it.
      - **`.databricks`** is a folder scans skip. The walks already left out hidden folders; now the server also does not read the root again when the CLI creates `.databricks` there. It holds `variable-overrides.json` too, which is set where the bundle is deployed, and is not read.
      - **IDs** (`graph/ids.py`): `pipeline_node_id`, `task_node_id` and `pipeline_property` build D-n's IDs, each name escaped as D-s says. The BI readers' `bi_name` is now `id_name`, unchanged. The Pipelines view takes a task's pipeline from its `pipeline` property only, never from its ID. A task with none is a pipeline of its own. Airflow's and Dagster's IDs are unchanged.
      - **Checked:** Go's own `filepath.Match` tests (go1.25.5) agree with the matcher, 56 of 56. The CLI's reference vectors agree with the syntax, 55 of 55. Neither is copied into the tests: the CLI is under the Databricks License. Both Airflow corpora and the Dagster corpus score as before, link for link (the corpus READMEs, "The bundle pieces"). Every scan of the two corpora and the fixtures is unchanged byte for byte, as are the whole graph, the Pipelines and Consumers views and the reader summaries of `impact-shop` and `pilot-shop` with every reader on.
      - **For the owner:** the CLI's license allows use "in connection with" Databricks' services. Task 10.4 plans to vendor the CLI's `bundle/schema/jsonschema.json` into the tests; whether that is fine under it is LP-w64.
  - **S4. For Phase 11:** (LP-0v2)
    - `import dlt` is either Databricks' pipelines or dlthub's library;
    - JSON has no reader with depth and size budgets, as `safe_yaml` is for YAML;
    - finding a JSON value's line is private to Power BI;
    - the evaluator needs a dbt `ProjectIndex` even where there is none.
    - **Done, 20 December (LP-0v2):**
      - **`safe_json`** (`parsers/safe_json.py`) sits beside `safe_yaml`.
        - **Budgets:** a text over 32 MB is refused before it is decoded. One nested more than 512 deep is refused however it was decoded. Without the budget, orjson stopped at 1,024 and the standard library, which takes what orjson refuses, went on to 5,000 and more on Python 3.13.
        - **Errors:** both refusals are `ValueError`s with a `lineno`, so Power BI's readers no longer catch `RecursionError` themselves.
      - **The line lookup** is `ValueLines` and `key_line`, used by both of Power BI's readers. They replace `_Lines`, `_Names` and two other helpers.
      - **The evaluator** takes a `Workspace` (`safe_io`), which `ProjectIndex` now subclasses. A reader with no dbt project to link to gives it the workspace, and `ModuleLoader` makes one if given none. Databricks' pipeline sources need nothing else. Airflow and Dagster still pass their `ProjectIndex`.
      - **dlt:** D-v, in [Phase 11's mapping note](design_next_phase.md#mapping-note-upstream-readers-phase-11), decides that a pipeline's source is Databricks' code, and that any other file is dlthub's if it uses only dlthub's names. The owner approved it with the rest of task 11.1 on 22 December.
- **The export route.** One issue for all five: LP-2aj.
  - **E1. The reader contract cannot read a trusted file outside the workspace**, and a reader's `settings` are not part of the contract. There is no origin `export` and no field for an export's date.
  - **E2. The server cannot watch the file.** Watchers and file routing are relative to the workspace.
  - **E3. An export node's absolute path would reach the pull request's text** through the review's `file` fields.
  - **E4. Looker's boundary line is fixed text,** and exposures cannot match a numeric Looker dashboard ID.
  - **E5. The extension has no place for it yet.**
    - There is no setting.
    - `restrictedConfigurations` takes no wildcards.
    - The panel refuses locations outside the workspace.
    - The review page shows no artifact dates at all.

### Clean-up before 1.0

- **K1. Protocol 1's shims.** (LP-kex)
  - In the core: legacy kinds, `AirflowSummary`, the review's `airflow` fields and `stats(legacy=)`.
  - In the server: `legacy.py`.
  - In the client: the `airflow_dag` and `airflow_task` kinds and styles, and `legacy.ts`, which only deleted 0.1.x's usage counts.
  - **A bug:** protocol 1's review loses an exposure folded into a BI row.
  - **Protocol 3 took most of it, 13 December (LP-jsw).** The review's `airflow` fields left the core, the client's kinds and styles went, and `legacy.py` is now protocol 2's, until protocol 4. Protocol 1's bug went with it. Left: `legacy_kind` and `stats(legacy=)`, which nothing calls now; `AirflowSummary`, which protocol 2's `airflow` fields still need; and `legacy.ts`.
  - **Done, 13 December (LP-kex).**
    - `legacy_kind` and `stats(legacy=)` are gone. Protocol 2's `lineage/airflow` names its own two kinds, in `readers/airflow/view.py`, and the review's row order and the exports no longer know them.
    - The review lists a reader once it has read into the graph or been marked not analysed. Airflow is no longer listed as "not analysed" in a graph no reader was asked to read. The server and the CLI mark every reader they do not link, so a review from either is as it was.
    - `legacy.ts` is gone. 0.2.0 to 0.5.1 deleted 0.1.x's usage counts on activation. Someone who goes from 0.1.x straight to a later version keeps the counts in VS Code's global state, where nothing reads them.
    - `AirflowSummary` stays, for protocol 2.
- **K2. Dead code.** (LP-s8k) `parsers/dbt_manifest_resolver.py`, which the shared selector replaced; `pii_exposure` and its kin; and a handful of functions only tests call. **Done 21 December:** they are gone, with `ParseResult`'s `domains` and `tags`, which nothing read, the stale comments and the test skip below Python 3.10. In the extension, the Lineage view uses the shared `escapeMarkdown` and `messageOf`, the webview messages use the protocol's `Granularity`, and the review page's origin labels are in `kinds.ts`.
- **K3. Exports and `impact --json` carry no tool, subkind or origin.** (LP-5vm) **Done 21 December:** the JSON, GraphML and Cypher exports give each node its `tool` and `subkind`, and each edge its `origins`. `impact --json` gives each node its `tool`, `subkind`, and the `origins` of the edges it was reached through. The published schema is still 12.4's.
- **K4. Version and limits.** (LP-16z) The server reports its version as `0.1.0.dev0`, and the indexer child has no time limit. **Done 21 December:** the core and the server say the extension's version, which a test and the release check hold them to. The indexer is stopped after 10 minutes, or 2 s a megabyte of the manifest and catalog when that is longer.
- **K5. The Marketplace text names Airflow and not dbt.** (LP-6nc) The description says "Airflow tasks", and the keywords include `airflow` but not `dbt`. The Pipelines view's welcome text, the walkthrough's review step and the README's note on annotation-file problems speak only of Airflow. **Done 21 December:** the description and keywords name dbt, column lineage and every tool read; the welcome text names each tool's pipelines; the README says the Airflow reader reads the annotation file for every tool. The walkthrough's review step already named them all.

### The readers' known follow-ups

These are filed and stay in the backlog, as candidates for the window or for deepening:
- **Airflow**: the decision LP-1o11; LP-o59, LP-4aw, LP-245, LP-x29, LP-249, LP-246, LP-vbch, LP-ppdq, LP-244, LP-247, LP-2cd and LP-nqk are done. The first corpus, in-sample, misses 20.8%; the second misses 11.4%, with the default DAG folders too.
- **Dagster**: LP-8yt; LP-3d5, LP-ms8, LP-9kf, LP-90cq, LP-aw2c and LP-km8q are done. In-sample after the fixes, 67.3% missed with either setting, and none silently.
- **Looker**: LP-kta and LP-vyq; LP-idv, LP-v8n and LP-ngp are done.
- **Lightdash**: LP-kpl and LP-zii, and the decision LP-bss; LP-jx5 and LP-l76 are done.
- **Power BI**: LP-hd1, LP-wl7, LP-f9r and LP-9r9, and the decision LP-d6m; LP-ngf and LP-1mi are done.
- **The review**: LP-a04 (a changed macro), LP-07a, LP-60p, LP-85e and LP-4fe.

---

## Stage W: the G2 window (now to 28 December 2026)

The window's rule is unchanged: work that pays off whichever way G2 goes. Phase 10's corpora and mapping note are the exception the plan already allows, because they are cheap to throw away.

| ID | Task | Done when |
|---|---|---|
| W.1 | **Housekeeping.** Merge PR #55. The items above were filed in beads on 3 December 2026. | PR #55 merged. |
| W.2 | **Release 0.5.1.** Fix B1 to B10, and the dated D1 and D2. For B1, read both files through `safe_io`'s regular-file check. For B4, CodeLens, the Consumers view, the status bar and **Show Status** show each reader's state. | Each bug has a test that failed before its fix; B1's also covers Restricted Mode. The acceptance golden file is unchanged unless a fix changes a row, which the CHANGELOG then says. 0.5.1 is on both registries. |
| W.3 | **The definition-of-done gaps, G1 to G8.** For G1, `server_budgets.py` gets workloads for Dagster, Looker, Lightdash and Power BI; `--readers` maps to the server's paths options; and it measures the time until every reader has linked, CodeLens and impact while scans link, and peak memory. For G3, Lightdash's SQL moves into its child process. | The design.md §11 budgets are measured with all six readers on, three runs, and recorded in §11. A budget that fails is fixed, or reported to the owner before Phase 10. G2 to G8 are each closed. |
| W.4 | **The server under more readers: R3, R4, R5 and R10.** A cap on concurrent reader children, and the user's memory setting passed to them; scans decoded a batch at a time and released on failure; a file with two owners re-read only by the reader whose patterns name it, and folder events routed; tests for a reader's timeout, memory stop and link error. | With all six readers on and a DAG file edited, only the readers that own it read again. The cold start with every reader on is measured before and after. |
| W.5 | **One list of readers: R1, R2 and R7.** Every list in R1 derived from the registry. The CLI runs readers through the registry, in child processes with the server's limits. A sync test for the tables shared by `kinds.ts` and `readers/tools.py`, with `ROW_WORDS` keyed by tool and subkind (L1). One settings table in the extension that feeds the server's settings and the restart list. The readers' repeated helpers lifted into `readers/common/`. | Adding a reader touches the registry, its module, and one line in each language's tool table. A test fails when the two tables differ. |
| W.6 | **The annotation file, read once** (LP-zng, R6). One read in the server and the CLI. Each linker gets its own tool's entries, and declared consumers stop depending on the Airflow reader. | LP-zng closed, and the acceptance golden file is unchanged. |
| W.7 | **Files beside the dbt project (U3).** Changed files anywhere in the workspace reach the review, as workspace-relative paths. A file a reader read maps to that reader's nodes: a DAG file to its tasks (LP-o59), a LookML file to its views, a TMDL file to its tables. The language client and the views serve reader files outside the project. | A changed DAG file, LookML view and TMDL table each list their nodes and what is below them, in the CLI and on the review page. Opening a DAG file at the repository root shows its tasks. LP-o59 closed. |
| W.8 | **Protocol 2, frozen (R8).** `protocol/v2/` holds protocol 2's schema as 0.5.1 shipped it (0.5.1 changed it in place once more); a test holds the core's enums to the schema's; the server's tests ask for protocol 2 by default, with protocol 1 kept to its own tests. | The next schema change is protocol 3 (10.2 or W.12, whichever comes first). |
| W.9 | **A scheduled drift watch (R11).** A weekly workflow runs the conformance scripts, for dbt's selectors, Dagster's keys and LookML, against each tool's newest release rather than the pinned one, and opens an issue when one disagrees. | One run passes, and a run with a deliberately wrong pin opens an issue. **Done, 21 December (LP-zzu):** a run by hand passed every check against each tool's newest release, and a run pinned to `dagster-dbt==0.25.0` failed the Dagster key check and opened an issue, which was then closed. The schedule's first run, the same morning, failed before any step ran, for want of a runner. |
| W.10 | **Phase 10's corpora (10.0).** Two corpora, labelled blind as Phase 9's were: Databricks bundles that run dbt or define Spark Declarative Pipelines, in `corpus/databricks/`; GitHub workflows that run dbt, in `corpus/github_actions/`. | 10 or more repositories each, or fewer with the searches and stopping points recorded in `repos.json`. The labels are committed before any Phase 10 reader code. **Done, 13 December (LP-ovy):** Databricks, 12 repositories and 76 links; GitHub Actions, 10 and 85. Each `repos.json` records its shortfalls: Databricks's 26 pipeline links all come from one repository's SQL pipeline, and GitHub Actions took 10 of 12 when one search found nothing. |
| W.11 | **Phase 10's mapping note, drafted.** Its questions are under [Phase 10](#phase-10-declarative-orchestrators-and-the-upstream-section). | The draft is in §7.1 for the owner to read with G2's result. **Done, 13 December: drafted and approved** ([design_next_phase](design_next_phase.md) §7.1, D-n to D-u; LP-2jr). |
| W.12 | **The first export route: the Looker content export** (§6.8, D-10; E1 to E5). A documented API call that the user runs with their own credentials. A machine-scoped setting, listed in `restrictedConfigurations`. The file read as untrusted JSON with the usual caps, through a new `safe_json` (S4), with origin `export`. The export's date in the review, in the Markdown and on the page, with the file's name and never its path. Looker's boundary line says what the export covers, and exposures match numeric dashboard IDs. | Saved Looks and dashboards from a fixture export are listed on a renamed column, with the export's date. A workspace setting cannot set the path. Editing the export file starts a new read. |
| W.13 | **Windows (R9).** Start test children with `worker.interpreter()`, bound the wait after a kill, and kill the process tree; then put the server's whole suite back in the `lineagepilot-lsp` workflow on `windows-latest` (LP-7t7). Fix LP-264 and LP-31y. | The whole server suite, the reader end-to-end tests included, passes on Windows three times in a row. |
| W.14 | **The Marketplace text (K5).** The description and keywords name dbt and the other tools, and the wording that names only Airflow is made general. | `release_check.py` passes. |
| W.15 | **The owner's decisions** LP-d6m and LP-bss, and the reader work they lead to. | Both decided. If either is yes, the reader is changed and its corpus scored again, in-sample, with both runs kept. |

**Order.**
1. W.1 first.
2. Then W.2, so the teams counting toward G2 use the fixed release.
3. Then W.3, W.4 and W.5, because the readers to come build on them, and W.5 removes B2's cause.
4. Then W.6 to W.9.
5. W.10 and W.11 run beside any of them.
6. W.12 is the largest. Start it once W.3 shows the budgets hold.

If time runs short, W.12 moves to the deepening work or to Phase 12, and W.13 to Phase 12.

**Not in the window:** the readers' known follow-ups, which are deepening work and wait for G2's answer.

**Status, 3 December 2026: W.2 is done, and 0.5.1 is released.** It was prepared on the branch `fix/0.5.1`, under the epic LP-bm1, and merged through #57. Each fix has a test that failed before it, and each is a commit of its own with its issue closed:
- **B1 to B10:** LP-o6t, LP-otc, LP-os6, LP-vd1, LP-gi7, LP-m2b, LP-33j, LP-zul, LP-t6n and LP-cwr.
- **D2 (LP-dy1):** the language client takes minimatch 11.0.9 through an npm override. `vscode-languageclient` 12, npm's own fix, is not two weeks old until 11 December.
- **D1 (LP-zl7):** npm no longer reports the picomatch advisory, so its acceptance is gone.
- **A new critical advisory, in `cross-spawn`,** would have failed every push to `extension/`. It reaches only the test tools. The gate now traces such an advisory through `package-lock.json`, and accepts it until 19 December, by when 7.1 is two weeks old (LP-dsv). **Done, 13 December:** the lock has cross-spawn 7.1.2, and the gate accepts nothing.
- **Filed on the way:** LP-j5h, `relative_to` resolving links on Windows.
- **What changed for users:**
  - B4 adds `readers` to protocol 2's `ConsumersResult`;
  - B10 names an Airflow file's unknown `airflow:<path>`;
  - B5 adds two problem lines to the acceptance golden file.

  The CHANGELOG's 0.5.1 section says each.
- **Tested:** the core, server, unit, webview and scripts suites, and the trusted, restricted and review suites in VS Code. The packaged VSIX passes `check_vsix.py`, and `release_check.py --tag v0.5.1` passes.
- **CI on #57** first failed on Windows, in two of B1's own tests: they wrote their file as text, which Windows writes with `\r\n`, and compared bytes. `71162a6` writes bytes. The extension's one other Windows failure there was the known flake LP-264.
- **Released 3 December 2026,** on the Marketplace and Open VSX, by the public repository's release run [47194523829](https://github.com/arrufus/lineagepilot/actions/runs/47194523829). `verify_release.py v0.5.1` passed.
  - **The path:** the private `main` at `3fb18cf` reached the public `main` as one commit, `60a6868`, through the public pull request #17. It was merged as `c53c484`, which the owner tagged `v0.5.1`.
  - **The release run:** all 31 of its jobs passed at the first attempt.
  - **Made public with it:** the final phases' plan and its issues, B1's with its fix.
  - **LP-bm1** is closed.

---

## Gate G2

The owner decides after 28 December 2026, on the three criteria of §10, and records the decision in LP-254.

| Criterion | Evidence on 3 December | Who gathers it |
|---|---|---|
| 1. Quality: at most 2% false positives | Met: Looker 0.4%, Lightdash 0%, Power BI 0.6%, Dagster 0% | Done (9.9) |
| 2. Use: 3 or more teams with Dagster, Looker or Power BI paste reviews over four weeks | None yet | The owner, asking the teams directly |
| 3. Value: one decision changed by a row from a tool other than dbt or Airflow | None filed | The `decision` issue form, and the owner |

- **Criterion 1 stands.** B2 and B5 hide unknowns, but neither adds a false positive. Score again after 0.5.1 only if a fix changes a link.
- **If G2 passes on judgment:** G1 passed on the owner's judgment, with no check-ins filed. If G2 passes the same way, LP-254 should record that, and what the judgment rested on, so the next gate can be measured.

**Decided 10 December 2026: G2 passed, by the owner's judgment, so the work continues with Phase 10, then Phase 11** (LP-254, closed). The owner closed the gate 18 days before the window's end.
- **What the judgment rested on:** confirmation given offline to the owner by some of the teams testing LineagePilot. Its reviews drove comments on their pull requests and improved their impact analysis.
- **Criterion 1** is measured, as in the table above.
- **Criteria 2 and 3** rest on that judgment. How many teams, which tools their stacks hold, and which decision a row from Dagster, Looker, Lightdash or Power BI changed are not recorded. Nothing was filed through the `decision` form: the public repository had no issues on 10 December.
- **Q1 (LP-z6l) is still unasked,** so phases 10 and 11 keep the plan's order. Its answer can still swap them.
- **In beads,** Phase 10 (LP-255) and Phase 11 (LP-256) no longer wait on the gate.

### If G2 says continue

Phase 10, then Phase 11, then Phase 12. Q1's answer can swap 10 and 11.

### If G2 says deepen

Stop widening, and spend Phase 10's weeks on what exists:
- the Airflow and Dagster miss rates, from the follow-ups above;
- LP-d6m and LP-bss, if not done in the window;
- column-level consumers;
- the export route for a second tool.

Then Phase 12. The Phase 10 corpora are kept for when widening resumes.

### If G2 says reorder

The teams' answers to Q1 set the order. Phase 11's ingestion tools could come first, or a tool from §6.9 could replace one of Phase 10's. If Phase 11 comes first, it starts with 10.2 and 10.3.

---

## Before Phase 10's readers

Written 10 December 2026, after G2 passed and the budgets were measured with all six readers on. Phase 10 adds two readers, the Databricks bundle reader and the GitHub Actions reader, and the first of them writes `loads` edges. **Everything below must be done before Phase 10's readers are written (10.4 to 10.8).** The column "Needed before" says when each is needed at the latest.

- **The gate in beads:** LP-540 depends on each item. When 10.4 to 10.8 are filed under LP-255, each depends on LP-540.
  - **Passed, 14 December:** F22 (LP-1wo) was the last item, so LP-540 is closed. Two things the gate does not hold still bear on the readers: Q1 (LP-z6l) can still swap phases 10 and 11, and LP-w64 decides whether 10.4's tests may vendor the bundle schema.
- **Phase 10's own first tasks are in the list:** 10.0 to 10.3. They are part of the phase, and the readers build on them.
- **What can start today, waiting on no decision:**
  - 10.3 (F21);
  - the corpora and the mapping note's draft (F1, F2);
  - F4, F5 and F8 to F10, which are needed whatever the owner decides about the budgets;
  - F11 to F15.

**The plan's own gates.**

| # | Item | Issue | Needed before | Done when |
|---|---|---|---|---|
| F1 | **The corpora** (W.10, 10.0): Databricks bundles and GitHub workflows that run dbt, labelled blind. | LP-ovy | 10.4 | 10 or more repositories each, or fewer with the searches and stopping points in `repos.json`. Labels committed. **Labelled, 13 December (LP-ovy).** |
| F2 | **The mapping note** (W.11, 10.1), with its questions answered: IDs, the bundle target, which workflows count, `loads` and its confidence, pinned versions. | LP-2jr | 10.4 | Approved by the owner. **Done, 13 December:** approved as recommended, D-n to D-u. The pins are the Databricks CLI 1.28.0 and its bundle schema, Spark 4.3.0's `pyspark.pipelines` and the `databricks-dlt` 0.3.0 stub, and SchemaStore's workflow schema of 19 November 2026. |

**The server can carry two more readers.**

The budgets miss with six readers, and each new reader adds to every miss: one more child process, one more scan to decode and link, more rows in a review. Each issue has measured numbers (design.md §11, "All six readers on").

| # | Item | Issue | Needed before | Done when |
|---|---|---|---|---|
| F3 | **The owner decides** each missed budget: fixed, or set again. | LP-4ue | F4 to F7 | Done, 11 December: every budget stays as set, and F4 to F7 are fixed to them (design.md §11). Memory has the least room, 6–9 MB on a cold start. |
| F4 | The rules stop holding the event loop for about 2 s after "ready". | LP-uf9 | 10.4 | Done, 10 December: the rules and the PII index run in slices of about 10 ms. What still holds a request after "ready" is the readers' links, F5. |
| F5 | Scans are linked off the event loop, with Lightdash's SQL in its child process (G3). | LP-qji, LP-1l6 | 10.4 | LP-qji done, 10 December: each scan is linked in slices, the rules and the links take turns, and a message from the client is read whole. While the readers link, impact's worst is 71–107 ms and CodeLens's 50–95 ms with every reader on, and 53–57 ms and 37–46 ms with none. LP-1l6 done, 11 December: Lightdash's SQL is parsed in its child process. Its link takes 0.44 s in one process, against 0.56 s, and its read 1.41 s, against 1.20–1.29 s; the server answers 2,204–2,333 requests while the readers link, against 1,974–2,128. |
| F6 | Memory: scans decoded a batch at a time, and released on failure (R4). | LP-8as, LP-ey9 | 10.4 | LP-8as done, 10 December: with every reader on, the peak is 486–489 MB cold and 433–479 MB warm. A scan is held as its file, decoded as it is linked, and let go on failure, on a change and on refresh; the graph keeps one copy of what its records share; and a message is written a piece at a time. The warm start lost its room, and has it back: 0.81–0.86 s (LP-3ck). LP-ey9 done, 11 December: each list of a scan is decoded a batch at a time as its reader links it, and each record let go once read. A link's peak above the graph fell from 16.6 to 8.4 MB for Airflow, 16.4 to 11.1 for Dagster, 87.5 to 61.6 for Looker, 60.5 to 54.0 for Lightdash and 57.8 to 36.1 for Power BI. With every reader on, the peak is 459–470 MB cold and 455–467 MB warm, against 467–474 MB and 461–474 MB for `main` in the same runs. A link's longest steps are now the collector's (LP-5lr). LP-5lr done, 21 December: a link's steps run with the collector paused, and its longest steps fell from 14 to 5–6 ms for Looker, 20–21 to 7 for Lightdash and 11 to 2 for Power BI, with the same peak. |
| F7 | A review of 100 changed models. | LP-6ny | 10.4 | Done, 10 December: 262–273 ms with every reader on, against 423–518 ms. The collector waits while a request builds its answer, impact's confidences are found in one pass, a file is found once in a request, and the YAML that places nodes is read ahead once the diagnostics are sent. Peak memory has 6–9 MB of room on a cold start. |
| F8 | Reader children capped, and given the user's memory setting (R3). Phase 10 takes them from five to seven. | LP-aua | 10.4 | Done, 11 December: three readers' children run at once, beside the indexer's, and each has the indexer's memory limit, 8 GB by default rather than 16 GB. With every reader on, every reader has linked 8.19–8.39 s cold and 4.78–5.01 s warm, against 8.25–8.82 s and 4.86–5.06 s with no cap. All the processes peak at 2,265–2,296 MB cold, against 2,338–2,396 MB, and 4 child processes run at once, against 6. Two at once would save about 120 MB more and take a second longer (design.md §11). |
| F9 | An edited file re-reads only the readers that own it, and folder events are routed (R5). Bundles and workflows are YAML that two more readers own. | LP-3wq | 10.4 | Done, 11 December: a file is read again by its owners only. The folders each reader read files in are watched, with what is created or deleted in them. A deleted folder is read again by the readers that read in it, and a new one by those whose folders it is in. A new reader gives the files its scan read (`files_read`). |
| F10 | A reader's timeout, memory stop and link error are tested, and the memory watch cannot stop silently (R10). | LP-q9h | 10.4 | Done, 11 December: each path is tested. A failed memory reading no longer ends the watch: it reads again while the child runs, and logs a warning after three failures in a row. A scan that cannot be read says why in the system's words. |

**Adding a reader is safe and touches few places.**

| # | Item | Issue | Needed before | Why |
|---|---|---|---|---|
| F11 | The lists of readers derived from the registry (R1). | LP-pd4 | 10.4 | Otherwise each new reader must update six lists by hand. B2 and part of B5 came from them. **Done, 11 December:** every list but the CLI's comes from the registry, and a test runs each reader through the lists. The CLI's is F12's. |
| F12 | The CLI runs readers through the registry, in child processes with limits (R2). | LP-id8 | 10.4 | Otherwise it parses the new readers' untrusted files in its own process, with no limits. **Done, 12 December:** `review` and `impact` read every reader in the server's child, with its limits, and take each reader's options from the registry. |
| F13 | Tool tables, reader settings and reader helpers kept in one place (R7). | LP-m5a | 10.4 | Otherwise a reader's setting touches five places in the extension. **Done, 12 December:** a test holds the tool tables in step, a reader's setting is a row in one table, the review page orders its rows as the Markdown does, and the readers' helpers are in `readers/common/`. |
| F14 | Review rows keyed by tool and subkind (L1). | LP-mwj | 10.5 | Otherwise a Databricks job or a GitHub schedule takes Dagster's labels. **Done, 12 December:** `ROW_WORDS` is keyed by tool in both languages; a Phase 10 reader adds its rows' words under its own tool. |
| F15 | A cap on the total bytes the Python readers read (G4). | LP-3h5 | 10.7 | Otherwise the Python pipelines reader inherits Airflow and Dagster's gap. **Done, 12 December:** the shared evaluator's `ModuleLoader` holds the scan's 64 MB (`MAX_TOTAL`), and discovery its own 256 MB (`MAX_CHECKED`), both a `Budget` from `readers/common/safe_io.py`; a reader built on the evaluator has both. |

**Phase 10's first tasks** (10.2 and 10.3).

| # | Item | Issue | Needed before | Why |
|---|---|---|---|---|
| F16 | **The owner decides** what `produces:` of a source means (U2). | LP-7yh, LP-d1q | 10.2 | It changes what existing annotation files mean. **Decided 13 December: `loads`** for a source or its table, and for an Airflow SQL task's write into one; `orchestrates` for a model. **Done 13 December (LP-d1q).** |
| F17 | `loads` is followed from a task only when that task is reached through what it reads (U1). | LP-5d3 | 10.6, the first reader to write `loads` | Otherwise impact leaks through every task that runs a model, and the 2% false-positive ceiling is at risk. **Done, 12 December:** a changed task, or one that reads what changed, loads what it loads; one reached through `orchestrates` or `task_depends_on` does not. Impact on the 5,000-model project with 2,000 chained tasks takes 0.6 ms more. |
| F18 | Protocol 2 frozen (R8), then protocol 3, which retires protocol 1 (P1, K1). | LP-qs3, LP-jsw, LP-kex | 10.4 | The new origins and the Upstream section change closed lists that the client checks strictly. **Protocol 2 frozen, 13 December (LP-qs3); protocol 3, 13 December (LP-jsw).** |
| F19 | Files beside the dbt project reach the review and the editor (U3). | LP-0gs | 10.4 | Bundles and workflows usually sit at the repository's root. **Done, 14 December.** |
| F20 | The Upstream section, and the Pipelines view's loads into a physical table (U4, U5). | LP-b1i, LP-4mz | 10.6 | A pipeline that loads a source has nowhere to be shown. **The Upstream section, 13 December (LP-b1i). The Pipelines view, 13 December (LP-4mz).** |
| F21 | The shared pieces: dbt commands, the shell parser and selector, and bundles' `${var.x}`, `**` includes and `.databricks` (S1 to S3). | LP-85x, LP-nrk, LP-96p | 10.4 | Otherwise both readers make a third and fourth copy of the dbt command code. **S1 done, 13 December (LP-85x); S2 and S3 done, 14 December (LP-nrk, LP-96p).** |
| F22 | A pipeline's cron shown whatever its subkind (L2). | LP-1wo | 10.8 | A workflow's schedule is not a `job`. **Done, 14 December.** |

**Not needed before Phase 10's readers.** These can run beside the phase or after it:
- **Q1 (LP-z6l):** cheap, and worth asking before Phase 10 starts. Its answer can still swap phases 10 and 11.
- **Done, 13 December:** the `cross-spawn` update (LP-dsv). The lock has 7.1.2, not 7.1.0 or 7.1.1: 7.1.1 broke batch files found on the PATH on Windows, and 7.1.2 fixed it. The gate's acceptance of the advisory is gone.
- **Dated:** orjson's advisories (LP-9cu, D3), accepted in core's audit until 8 January 2027. Builds that touch `packages/core/` fail after that.
- **The definition-of-done gaps of the current readers:**
  - G2, LP-26n;
  - G5, LP-lny;
  - G6, LP-xv6;
  - G7, LP-40d and LP-253.17;
  - G8, LP-5hw.
- **Other debts:**
  - the annotation file read once (R6, LP-zng);
  - Windows (R9: LP-7t7, LP-264 and LP-31y);
  - the drift watch (R11, LP-zzu);
  - the extension's coverage gate (R12, LP-el1);
  - K2 to K5 (LP-s8k, LP-5vm, LP-16z and LP-6nc).
- **The window's other work:**
  - the export route (W.12, LP-2aj), which waits for the budgets anyway;
  - LP-d6m and LP-bss (W.15);
  - a changed DAG file mapped to its tasks (LP-o59).
- **Filed on 10 December:**
  - LP-y3w, thousands of unknowns slowing every request. Check it again once the corpora show how many unknowns the new readers make.
  - LP-zju and LP-z4f.
- **Phase 11's:** LP-sn4 and LP-0v2.

---

## Phase 10: declarative orchestrators, and the Upstream section

Epic LP-255. The phase has the shape every reader phase has. One thing is new: a Spark Declarative Pipeline writes `loads` edges, which until now only Phase 11 was to write. So the Upstream section moves forward from 11.6 to this phase (10.2). The shared pieces that both of the phase's readers need come before either reader (10.3).

| ID | Task | Done when |
|---|---|---|
| 10.0 | **The corpora.** Done in the window (W.10). | Labels committed before any reader code. |
| 10.1 | **The mapping note** (§7.1), with pinned versions of the Databricks CLI's bundle schema and the GitHub workflow syntax. It settles the questions below. | Approved by the owner before any reader code. |
| 10.2 | **Upstream, end to end (U1 to U5).** <br>• **Traversal:** `loads` is followed from a task only when that task is reached through what it reads, not through `orchestrates` or `task_depends_on` (U1; done, LP-5d3). <br>• **`produces:`** of a source, or of its table, is `loads`, and so is an Airflow SQL task's write into one; `produces:` of a model stays `orchestrates` (U2; decided 13 December, done in LP-d1q). The changelog says what changes for existing files. <br>• **Everywhere else:** `loads` through impact, the review, the Markdown, the review page, the Pipelines view (U5; done, LP-4mz) and CodeLens. A changed source lists what loads it; a changed loader lists the models below it. <br>• **The Upstream section** (design_next_phase §7.5, item 5) is cut on its own, like the other sections (U4; done, LP-b1i). <br>• **Protocol 3,** with `upstream` in review results and the new origins; protocol 1 is retired with it (K1, P1; done, LP-jsw and LP-kex). | A test reader that writes one `loads` edge shows it in every surface, in a golden file and in a real VS Code. U1's scratch case marks nothing past the task. |
| 10.3 | **The shared pieces (S1 to S3).** <br>• **dbt commands:** turning a dbt command into a project and a selection is lifted into `readers/common/`, used by the Airflow and Dagster readers with their outputs unchanged (done, LP-85x). <br>• **The shell parser** takes a starting directory, sees past `if`/`for`, knows the wrappers in S2, and names the kind of template it met (done, LP-nrk). <br>• **The selector** runs `group:`, `access:` and `version:`, and `state:modified+` becomes "the changed models" (done, LP-nrk). <br>• **Bundles:** a `${var.x}` resolver, `**` include matching in common, and `.databricks` skipped; with YAML 1.2 and escaped IDs (done, LP-96p). | Both Airflow corpora and the Dagster corpus score as before, link for link, and the fixtures' output is unchanged byte for byte. |
| 10.4 | **The bundle reader.** <br>• **Files:** `databricks.yml` (or `.yaml`), and the files its `include:` globs name, inside the workspace only, through `safe_yaml`. <br>• **Variables:** `${var.x}` is taken from the defaults and the default target where literal, and the review names that target. `${bundle.*}` and `${resources.*}` are followed within the bundle; `${workspace.*}` and lookups are unknowns. <br>• **Resources defined in Python** (`databricks-bundles`) are an unknown. <br>• **The setting:** `lineagePilot.databricks.paths`, bounded, defaulting to the whole workspace. | Fixture bundles validate in CI against the pinned bundle schema. The hostile fixtures pass. |
| 10.5 | **Jobs.** `resources.jobs.<job>.tasks[]`. <br>• **`dbt_task`:** its commands go through the shared pieces, with `project_directory` as the starting directory. `source: GIT` is `remote_manifest`, unless the job's Git source is the repository the bundle is in: its files are then read from the repository's root, `inferred` and with a note (LP-oous). <br>• **Order:** `depends_on` gives `task_depends_on`. <br>• **Other task types:** <br>&nbsp;&nbsp;– `sql_task` with a file is parsed by sqlglot in the Databricks dialect; one given by a query or dashboard ID is `service_object`; <br>&nbsp;&nbsp;– `notebook_task` is an unknown unless the notebook is SQL; <br>&nbsp;&nbsp;– `pipeline_task` links to its pipeline and `run_job_task` to its job; <br>&nbsp;&nbsp;– `for_each_task` is `loop_or_factory`. <br>• **Properties:** a job's schedule and trigger. | A fixture for each task type, and one for each unknown with the `lineage.yml` entry that answers it. |
| 10.6 | **Spark Declarative Pipelines in SQL.** <br>• **What is read:** the pipeline's `libraries` (`file`, `notebook`, `glob`), with its `catalog` and `schema` (or `target`). <br>• **Statements:** `CREATE [OR REFRESH] MATERIALIZED VIEW` and `STREAMING TABLE … AS SELECT`, `LIVE.` and unqualified names inside the pipeline, and `STREAM(…)`, through sqlglot. <br>• **Links:** a table that dbt reads as a source gets `loads`; a table that reads a dbt model's relation `consumes` it. `read_files` reads nothing of dbt. | Renaming a column of a dbt model that a pipeline reads lists the pipeline's table. Changing a pipeline that loads a dbt source lists the models below the source. |
| 10.7 | **Spark Declarative Pipelines in Python.** `@dp.table`, `@dp.materialized_view`, `@dlt.table` and `@dlt.view`, `create_streaming_table` with `append_flow`, and literal reads (`spark.read.table`, `spark.readStream.table`, `dlt.read`), through the shared evaluator. Parse failures are unknowns, not problems (G2). | The marker-file test covers the reader. |
| 10.8 | **GitHub Actions.** **Done, 15 December 2026 (LP-255.5).** <br>• **Files:** `.github/workflows/*.yml` and `*.yaml`. <br>• **Steps:** a step whose `run:` runs dbt goes through the shell parser, with `working-directory` and `defaults.run`. <br>• **Expressions:** `${{ }}` is an unknown, as Jinja is, except an `env:` value set as a literal in the same file, which is read as `heuristic`. <br>• **Schedule:** `on.schedule` gives the pipeline's cron (L2). <br>• **Calls:** a reusable workflow or a local composite action is followed one level, inside the workspace; any other action that runs dbt is `call_not_followed`. A `matrix` over dbt arguments is `loop_or_factory`. <br>• **The setting:** `lineagePilot.githubActions.paths`, bounded. | A fixture for each pattern and each unknown. |
| 10.9 | **The review, fixtures and release.** <br>• **The review:** Databricks rows grouped by bundle and job, naming the target; GitHub rows by workflow and job. <br>• **The fixture:** `fixtures/impact-shop` gets a bundle with a dbt job and a pipeline that loads a source, and a workflow on a schedule. <br>• **The budgets** with all eight readers, through W.3's harness. <br>&nbsp;&nbsp;**These three are done, 16 December 2026 (LP-255.7).** The review missed its 300 ms and was fixed to 240–259 ms (LP-4vk, [design.md](design.md) §11). <br>• **Freeze and score: done, 16 December 2026 (LP-255.8).** Both readers' hashes were recorded at `f9b428b`, before any scoring rule was written or a label read. Each was then scored once on its held-out corpus, with the default setting. Neither made a false positive. Every result is per repository, per unit and with its sample size, in `corpus/<tool>/README.md`:<br>&nbsp;&nbsp;– **Databricks:** 42 of 76 links right in 12 repositories, 43.4% missed, 1 of the 3 rightly unknown links unknown, and 14 of the 41 links to dbt found. One repository holds 39 links, and all 26 pipeline datasets; without it, 78.4% missed (7 of 37 right) and 5 of 31 found. 15 of the 33 misses are Python files and wheels, whose code is not read (D-n); 12 are jobs with `source: GIT`; 2 are links to the bundle's deployed files, `${workspace.file_path}`;<br>&nbsp;&nbsp;– **GitHub Actions:** 47 of 85 right in 10 repositories, 37.6% missed, 6 of the 7 rightly unknown links unknown, and 14 of the 38 links to dbt found. 33 of the right answers are steps that rightly link to nothing. One repository holds 28 links; without it, 35.1%. 12 of the 32 misses are `test_type:`, a selector method the reader does not have, and 12 are steps of `mwhitaker/dbt-action`.<br>&nbsp;&nbsp;Both samples are small. **15 of the 65 misses say nothing at all,** 13 of them Databricks': Python in a job where nothing else touches dbt, which is left out whole.<br>&nbsp;&nbsp;**The silent links were then fixed** (LP-4dz6, 16 December 2026), as the definition of done asks and as was done for Airflow and Dagster: a Databricks task that was not read and names dbt is an unknown, and any other task or job that was not read is counted, also where its job or workflow is left out. In-sample, none of the 15 is silent, with no false positive and no new unknown that no label expects: Databricks 40.8% missed, GitHub Actions as before. The frozen results above are the ones to quote.<br>&nbsp;&nbsp;**Corrections after the first run,** one for each scorer and none to a reader, with the first run kept as `results/first.json` and the reported one as `results/rescored.json`. Databricks: the manifest writer did not know a source's `catalog` (9 links from miss to correct; 55.3% before). GitHub Actions: a label's `project_path` under `projects` is the package's folder (2 links; 40.0% before). Both scorers also called an unread task "counted" where its job is left out; that changed 12 reasons and no outcome.<br>&nbsp;&nbsp;**Follow-ups filed:** Databricks LP-t8tc, LP-oous, LP-p38q; GitHub Actions LP-9329, LP-deda, LP-xc0w.<br>• **Release 0.6.0: done, 16 December 2026 (LP-255.9).** On the Marketplace and Open VSX, by the public repository's release run [49756837780](https://github.com/arrufus/lineagepilot/actions/runs/49756837780). Protocol 3 is frozen in `protocol/v3/` as it shipped. | The exit criteria below. |

**The mapping note's questions** (proposed as D-n onwards; drafted in W.11). **Answered on 13 December 2026, as proposed:** D-n to D-r in [design_next_phase](design_next_phase.md) §7.1, with D-s to D-u, which came up while the note was written.
- **IDs.** Proposed:
  - a job is `databricks:<bundle>/job/<job>`, and its tasks are `…/job/<job>.<task>`;
  - a pipeline is `databricks:<bundle>/pipeline/<pipeline>`, and each table it defines is a task under it;
  - a workflow is `github_actions:<workflow file>`, and each of its jobs is a task, `….<job>`. Steps have no stable ID, so a step is evidence, not a node.

  Names are escaped in IDs, and each node sets its `pipeline` property (S3).
- **Which bundle target.** The one marked `default: true`. If none is, a variable that only targets set is an unknown. The review names the target either way.
- **Which workflows count.** A workflow that runs dbt only on `pull_request` is CI, not something a change breaks in production. Proposed: list the scheduled, dispatched and push-triggered workflows, and count the pull-request-only ones in the summary, without rows.
- **`loads` and its confidence.** A pipeline's table matched to a dbt source by its full name is `inferred`, and by a unique partial name `heuristic`, as Looker's views are.
- **Versions.** Which bundle schema, and which SDP syntax (`pyspark.pipelines` and the older `dlt` module), are pinned. A version the reader does not know is an unknown.

**Exit** (§6.6):
- The acceptance scenario passes with a Databricks job, a pipeline and a GitHub workflow.
- A change to a pipeline that loads a source is reviewed through to the models below it.
- Each reader's held-out miss rate and false positives are reported, with the sample size.
- The design.md §11 budgets hold with every reader on.

**Exit, 16 December 2026: met,** and 0.6.0 is released.
- **The acceptance scenario** passes on `fixtures/impact-shop` with a Databricks job, a pipeline and a GitHub workflow: in the golden file, through the CLI and in a real VS Code.
- **A change to the pipeline's SQL** is reviewed through the source it loads, `raw_customers`, to the models below it.
- **The held-out results,** per repository and with the sample size ([corpus/README.md](../corpus/README.md)): Databricks 43.4% missed of 76 links, GitHub Actions 37.6% of 85, and no false positive in either. Each reader finds 14 of the links that lead to dbt: of 41 and of 38.
- **The budgets** hold at 5,000 models with every reader on ([design.md](design.md) §11). The server's memory had 4 MB of room; since 20 December it has 71 MB, for Phase 11's readers (LP-1uhu).
- **Released 16 December 2026,** on the Marketplace and Open VSX, by the public repository's release run [49756837780](https://github.com/arrufus/lineagepilot/actions/runs/49756837780). `verify_release.py v0.6.0` passed.
  - **The path:** the private `main` at `2ad6769` reached the public `main` as one commit, `619c866`, through the public pull request #18. It was merged as `4bb0495`, which is tagged `v0.6.0`. The owner approved the registries.
  - **The release run:** all 31 of its jobs passed or were not due, at the first attempt.
  - **LP-255.9** is closed. The epic, LP-255, stays open for what it still holds.

**Not scheduled, but cheap after 10.5:** Kestra flows, and dbt Cloud jobs defined in Terraform, by demand (§6.6).

---

## Phase 11: upstream readers

Epic LP-256. By now the Upstream section, `loads`, files beside the dbt project, protocol 3 and the shared pieces exist (10.2, 10.3, W.7). So this phase is mostly readers.

| ID | Task | Done when |
|---|---|---|
| 11.0 | **The corpora**, labelled during Phase 10: Airflow 3 assets, dlt and Meltano. Public OpenLineage files are rare, so that sample may be fixtures only; if so, the result says so. | Labels committed before any reader code. **Done, 21 December (LP-256.1):** labelled blind, from searches written down before any was run: Airflow 3 assets (12 repositories, 64 links), dlt (12, 753), Meltano (12, 56), and OpenLineage files (6, 165). The OpenLineage sample is fixtures only and short of the 10 planned, and its README says so. One dlt repository holds 567 of dlt's links ([corpus/README.md](../corpus/README.md)). |
| 11.1 | **The mapping note.** How each tool names a table, mapped to a dbt relation: <br>• Airflow's asset URIs; <br>• dlt's naming convention: snake case, and `parent__child` for nested tables; <br>• each Meltano loader's rule from stream to table; <br>• OpenLineage's dataset naming per platform: Snowflake, Databricks and BigQuery first (§4.5). <br>It also decides whether OpenLineage files are found in the workspace or through the export route (W.12's settings), and how to tell Databricks' `import dlt` from dlthub's (S4). | Approved before any reader code. **Done, 22 December (LP-256.2):** [the note](design_next_phase.md#mapping-note-upstream-readers-phase-11) is approved, with D-v to D-ai as recommended. |
| 11.2 | **The confidence `observed`** (D-11). <br>• **One order:** a single confidence order in `graph/model.py`, used everywhere (C1). <br>• **Everywhere else:** in protocol 3 and the labels, with a style of its own in the graph's edges, legend and screen-reader text (C2). <br>• **The rule:** no rule and no traversal treats `observed` as `declared`. | A test for each surface, and one that no rule passes on `observed` alone. |
| 11.3 | **Airflow 3 assets**, in the existing scanner. <br>• **What is read:** `outlets=[Asset(…)]` and `inlets` on tasks already scanned; the `@asset` decorator; a DAG scheduled on assets; and Airflow 2's `Dataset`. <br>• **Links:** an asset that names a dbt source's table gives `loads` from the task. | Both Airflow corpora score as before, and the new corpus is scored. <br>**Done, 22 December (LP-256.3):** as the [mapping note](design_next_phase.md#mapping-note-upstream-readers-phase-11) decides (D-w to D-z), in `readers/airflow/assets.py`, the scanner and the linker. The two Airflow corpora score exactly as before, link for link. On the [assets corpus](../corpus/airflow/assets/README.md) it got 42 of 64 units right, with no false link, and found 20 of the 40 links. Its scorer links the scan into each project's graph, from a `targets.json` recorded from the repositories' files. A first run showed an `AssetAlias` listed without a word, so an alias is now an unknown too (LP-4dz6). |
| 11.4 | **dlt.** <br>• **Through the shared evaluator:** `dlt.pipeline(pipeline_name=…, destination=…, dataset_name=…)`, and its resources' `name` or `table_name`. <br>• **Links:** tables are matched to dbt sources by schema and identifier, with `loads`. <br>• **Configurations:** `rest_api` and `sql_database` are read where literal. <br>• **dlt's own dbt runner** (`dlt.dbt.package`) `orchestrates`, as a DAG's dbt command does. <br>• **The evaluator** no longer needs a dbt `ProjectIndex` (S4). | The marker-file test covers the reader.<br>**Done, 22 December (LP-256.4):** the dlt reader (`readers/dlt/`) reads pipelines, resources, `rest_api_source`, `sql_database` and dlt's dbt runner through the shared evaluator, names tables with dlt 1.33.0's naming conventions and `.dlt/config.toml`, and links them as D-u, D-v and D-z to D-ad say; the marker-file test reads a pipeline that would write a file if it ran, and nothing is imported or run. |
| 11.5 | **Meltano.** In `meltano.yml`: <br>• the extractors and their `select` patterns; <br>• each loader's schema setting; <br>• `jobs` and `schedules` whose tasks run a dbt utility, which `orchestrate`. | A fixture for each loader's naming rule.<br>**Done, 22 December (LP-256.5):** the Meltano reader (`readers/meltano/`) reads `meltano.yml`, its `include_paths` and its lock files in the default environment, with the Hub's definitions at the pin where a lock file is missing; it links each job's blocks to the sources their streams fill by the five loaders' naming rules, and each dbt utility's command to what it runs, as D-aa, D-ab and D-ae to D-ag say. Each loader's rule has its fixture, every fixture project is valid against Meltano's schema, and the marker-file test leaves `.env` and `.meltano/` unopened. |
| 11.6 | **OpenLineage files.** <br>• **Events:** run events are `observed`; static job and dataset events are `declared`. <br>• **Nodes:** jobs become pipeline and task nodes, and datasets map to dbt relations by 11.1's naming. <br>• **Reading:** origin `openlineage`, through `safe_json`, with a size cap per file and JSON Lines read a line at a time. URLs in facets are data, never followed. | A fixture for each platform's naming, and the hostile fixtures.<br>**Done, 22 December (LP-256.6):** the OpenLineage reader (`readers/openlineage/`) reads the event files D-ah names, by the spec at 1.55.0 (2-0-2), through `safe_io` and `safe_json` with caps on a file, a line, all the files, events, jobs and datasets; each root job is a pipeline and each job with datasets a task, whose outputs `load` dbt sources and whose inputs `consume` dbt nodes, `observed` from run events and `declared` from job events, as the mapping note says. Datasets are matched by the platform table, without the host (D-w), and files by their `symlinks`; outputs into a model are D-u's unknowns. An Airflow job's datasets go on the Airflow reader's task (D-ai), as a guest of Airflow's part of the graph (`readers/common/guests.py`), so the graph is the same in any order of linking, in the core and through the server. Each of the twelve platform namings has its fixture, every fixture event is valid against the vendored schemas, whose `$ref`s are never fetched, and the hostile fixtures cover caps, nesting, bad UTF-8, links out of the workspace, URLs and names made to be Markdown. |
| 11.7 | **Fixtures and release.** `fixtures/impact-shop` gets a dlt pipeline and a Meltano project that load its sources, an Airflow 3 asset, and an OpenLineage file. Then freeze, score, and release 0.7.0. | The exit criteria below.<br>**Fixtures and exit test done, 22 December (LP-256.7):** the dlt pipeline (`load/`), the Meltano project (`meltano/`) and the OpenLineage files (`openlineage/`, `exports/`) moved from the readers' test fixtures into the shop, and `dags/ingest.py` gained a TaskFlow task whose Airflow 3 asset loads `raw_customers`; a changed loader's file now lists its loaders under Upstream (§6.7, §7.5), and the core, CLI and server tests follow a changed `load/shop.py` and `meltano.yml` through the sources to the staging models and the mart. Freezing the readers, scoring and the release follow.<br>**Freeze and score done, 22 December (LP-256.7).** The dlt, Meltano and OpenLineage readers' hashes were recorded at `bfa5058` (`f65d90e`), and each corpus's dbt targets from the repositories' own files (`feaf72f`), before any scoring rule was written or a label read. Before the runs, the scorer's manifest writer was found to keep only a source's first YAML entry, which dbt does not; it now writes each (`2ba480e`), and LP-ecfc checks the earlier corpora. Each reader was then scored once with the default setting. Every result is per repository and unit, with its sample size, in `corpus/<tool>/README.md`:<br>&nbsp;&nbsp;– **dlt:** 253 of 753 right in 12 repositories, 66.4% missed, no false positive, and 17 of the 512 links to dbt found. One repository holds 567 of the units; its 55 pipelines, from one factory writing a filesystem destination behind a lakehouse catalog, link to nothing. Without it, 37.6% missed. 67 misses are silent (LP-o1sl, LP-jd7k);<br>&nbsp;&nbsp;– **Meltano:** 10 of 56 right in 12 repositories, 82.1% missed, and 4 of the 50 links found, with 4 false positives, 7.1%, over G2's 2% (LP-8c3m). 24 misses are streams into `target-postgres` (LP-9413), and 15 dbt runs through the legacy transformer (LP-sc5f);<br>&nbsp;&nbsp;– **OpenLineage files:** 128 of 165 right in 6 repositories, 22.4% missed, no false positive, but 3 of the 40 links found. 78 of the 125 right answers that expect no link are jobs never read. 23 misses are event files D-ah does not find, silently (LP-bbm1); 10 are jobs of dbt's integration (D-ai), and 4 writes into models (D-u);<br>&nbsp;&nbsp;– **Airflow 3 assets:** scored in 11.3, 42 of 64 right, 34.4% missed, with no false link. Scored again after D-ai's guests changed the Airflow linker: the same, unit for unit.<br>&nbsp;&nbsp;In dlt and Meltano most misses are unknowns on pipelines that touch no dbt node, which are counted and never shown (LP-gowk). The release waits for the owner.<br>**Fixed before the release, 23 December (the owner's decision):** Meltano's four false links (LP-8c3m); a dlt destination made by a function call (LP-raph); Dagster's `@dlt_assets` over a pipeline made in the call, and a function that returns a generator (LP-jd7k); a resource from a decorator factory (LP-o1sl); and the OpenLineage event files D-ah did not find (LP-bbm1). Scored in-sample, beside the frozen results, which stay the ones quoted: Meltano makes no false link, still 82.1% missed; dlt 278 of 753 right, 63.1% missed, 42 of the 512 links to dbt found, and 6 misses silent; OpenLineage reads the 23 files, with the same outcomes.<br>**Release 0.7.0: done, 23 December 2026 (LP-256.7).** On the Marketplace and Open VSX, by the public repository's release run [51383195440](https://github.com/arrufus/lineagepilot/actions/runs/51383195440). It carries the version, the CHANGELOG's section, the store listing with screenshots and the manual moved to `docs/guide.md` (LP-ffd4), the guide's and the root README's results, and Phase 11 in the root README's status. Protocol 3 is unchanged, so nothing is frozen. |

**Exit** (§6.7):
- A changed dlt or Meltano file is reviewed through to the dbt models below it.
- Each reader's held-out miss rate is reported.

**Exit, 22 December 2026: both criteria met,** and 0.7.0 is released (23 December).
- **A changed dlt or Meltano file** is reviewed through to the dbt models below it: `load/shop.py` and `meltano.yml` in `fixtures/impact-shop`, in the core, CLI, server and acceptance tests (11.7).
- **Each reader's held-out miss rate is reported,** per repository and with the sample size ([corpus/README.md](../corpus/README.md)): Airflow 3 assets 34.4% of 64 links, dlt 66.4% of 753, Meltano 82.1% of 56, OpenLineage files 22.4% of 165. Meltano's false positives, 7.1%, are over G2's 2%.
- **Released 23 December 2026,** on the Marketplace and Open VSX, by the public repository's release run [51383195440](https://github.com/arrufus/lineagepilot/actions/runs/51383195440). `verify_release.py v0.7.0` passed.
  - **The path:** the private `main` at `bedff6c` reached the public `main` as one commit, `8cbc659`, through the public pull request #19, merged as `f5f01b8`. The release run on it, [51367856799](https://github.com/arrufus/lineagepilot/actions/runs/51367856799), failed 13 core tests on Windows, which the private CI has not run since 21 December, and published nothing. The causes, two of them bugs, were fixed in the private repository (LP-lsvo). The private `main` at `24695bb` then reached the public `main` as `91bfec5`, through #20, merged as `9837e14`. The tag `v0.7.0` was moved there before any release existed, as [release.md](release.md) allows. The owner approved the registries.
  - **The release run:** all 31 of its jobs passed or were not due, on Linux, macOS and Windows.
  - **LP-256.7** is closed, and with it the epic, LP-256: none of its tasks is open.

---

## Phase 12: 1.0

Epic LP-257, **approved by the owner on 29 December 2026.** It was not in the approved design. Q3 put the CI Action after phases 7 to 11, and by then the readers have the breadth the design set out to build. This phase makes that a 1.0: it says what is stable, and it closes what was carried.

| ID | Task | Done when |
|---|---|---|
| 12.1 | **The CI Action** (Q3), which runs `lineagepilot review` on a pull request and posts its Markdown. It runs readers in child processes with limits (W.5), because it reads the pull request's code. <br>It needs decisions first: <br>• how the CLI reaches CI: published to PyPI, or taken from the GitHub release's VSIX, with its checksums and attestation; <br>• where the base and head manifests come from; <br>• a comment or a check run; <br>• whether it is the paid tier. <br>**Decided 31 December ([design.md §15](design.md#15-decisions), D-15 to D-19):** PyPI; the user's workflow builds the manifests, and the Action never runs dbt; one comment edited on each push, and the job summary; free, under MIT; its own repository, for the Marketplace. Its parts are LP-257.1.1 to LP-257.1.3. <br>**Built 31 December (LP-257.1.1 to LP-257.1.3).** The release publishes `lineagepilot-core` and `lineagepilot` to PyPI, and gives `arrufus/lineagepilot-action` what `action/` runs, pinned to that `lineagepilot-core` by its SHA-256 ([docs/release.md](release.md)). In CI the Action reviews a pull request of the acceptance scenario, checked out one commit deep. Its comment is the command line's review, which the panel's equals, and the golden review. The first release after 0.7.0 publishes both, after the owner's one-time steps in docs/release.md. | The Action reviews a pull request on `fixtures/impact-shop`, and its comment equals the panel's Markdown. |
| 12.2 | **Protocol 1 retired**, if 10.2 did not do it (K1). **10.2 did, 13 December (LP-jsw, LP-kex).** Protocol 2's `lineage/airflow` is still in the schema, and so in the extension's `protocol.ts`, with its `airflow_dag` and `airflow_task`, until protocol 4. **Approved 1 January 2027: protocol 4 removes them, after 0.8.0 and before 1.0.0.** | An older client is told to update, and no `airflow_dag` or `airflow_task` remains in the extension. |
| 12.3 | **A security review of every reader.** The audit before 0.2.0 saw one reader; there are now up to twelve. Each parser gets a Hypothesis test that any input either parses or raises a bounded error, as LookML's has. **Done 30 December (LP-257.3.1 to LP-257.3.5):** every finding fixed, none filed. [design.md §10](design.md#10-security-model) says what the review changed. | Findings fixed or filed. |
| 12.4 | **What 1.0 promises.** <br>• **Stable:** the setting names; `lineage.yml`'s schema, with a version; the CLI's JSON, with a published schema and with tool, subkind and origin (K3); and the protocol. <br>• **A deprecation policy,** and a table of supported tool versions. <br>• **The answer to Q4.** | Written in the README and design.md §15. |
| 12.5 | **Carried items.** Whatever of W.12 and W.13 is not done. The Power BI fixtures confirmed (LP-253.17), or the README says plainly that they never were. K2 and K4. <br>**Decided 1 January 2027:** W.12's setting is one per tool. W.13 is LP-7t7 alone, as LP-264 and LP-31y are closed, and LP-7t7 is left for now. The Power BI fixtures stay unconfirmed, and the README and the guide say so (LP-253.17). | Each closed. |
| 12.6 | **Release 1.0.0.** | On both registries, with `verify_release.py` passing. |

**0.8.0, before 1.0.0** (the owner's decision, 1 January 2027, LP-k0fu): an interim release of 12.1 and 12.3, so that PyPI and the action's repository are first used by a release that promises nothing. **Prepared 1 January 2027.**

---

## Decisions and questions, and when each is needed

| Item | Needed before | Why |
|---|---|---|
| Merge PR #55 | Now | Until it is merged, the tracker says Phase 9 is still open. |
| Publish 0.5.1 | Mid-December | The teams counting toward G2 should run without B1 to B10. |
| LP-d6m, LP-bss | The window (W.15) | Together they are 230 of the 361 misses in the Power BI and Lightdash corpora. |
| Q1 (LP-z6l) | G2 | It can reorder phases 10 and 11. |
| G2 (LP-254) | Phase 10 | It decides whether to keep widening. **Decided 10 December: passed, so widening continues.** |
| The export route's setting: one object, `lineagePilot.exports`, or one setting per tool | W.12 | `restrictedConfigurations` takes no wildcards. **Decided 1 January 2027: one setting per tool, such as `lineagePilot.exports.looker`, each machine-scoped and listed in `restrictedConfigurations` by name.** |
| What `produces:` of a source means: `loads`, or still `orchestrates` (U2) | 10.2 | It changes what existing annotation files mean. **Decided 13 December: `loads`, and an Airflow SQL task's write into a source too (LP-7yh).** |
| Each budget missed with every reader on: fixed, or set again (LP-4ue) | Phase 10's readers | Each new reader adds to every miss. **Decided 11 December: each is fixed, and every budget stays as set.** |
| Phase 10's mapping note (D-n onwards) | 10.4 | IDs end up in golden files and saved views. **Decided 13 December: approved as recommended, D-n to D-u (LP-2jr).** |
| Phase 12 at all | After Phase 11 | It is not in the approved design. **Decided 29 December: approved (LP-257).** |
| The CI Action's distribution, inputs and tier | 12.1 | The CLI is published nowhere but inside the VSIX. **Decided 31 December: D-15 to D-19.** |
| Q4 / D-12 | 12.4 | 1.0 states the promises. |

---

## Tracking

**Filed on 3 December 2026:** the gaps above, 48 issues, each named beside its item.
- **Priorities:** B1 to B4, D1, G1 and U1 are at priority 1; most of the rest at 2; B10, G8, L2, S4, U5, R12 and K1 to K4 at 3.
- **Grouping:** C1 and C2 are one issue, and so are E1 to E5.
- **Under the epics:** the items for Phase 10 (U1, U2, U4, U5, L2, P1, S1 to S3) are children of LP-255, and those for Phase 11 (C, S4) of LP-256. The rest stand alone, so `bd ready` shows them while G2 runs.
- **LP-7t7** has a note with the review's reading of the Windows hang (R9).
- **B1 is in the private tracker only.** The copy to the public repository takes `.beads/issues.jsonl` and this plan with it, so the next copy must carry B1's fix: 0.5.1.

Proposed, once this plan is approved:
- **The window's tasks** W.2 to W.15 are filed as tasks that block nothing, each depending on the issues it closes. W.2 is an epic of its own for 0.5.1, holding B1 to B10, D1 and D2.
- **Phase 10's and 11's tasks** are filed under LP-255 and LP-256 when each phase starts, as before. 10.2 and 10.3 are new, and Phase 11's Upstream section (the old 11.6) moves to 10.2. 10.4 to 10.8 each depend on LP-540, the gate [before Phase 10's readers](#before-phase-10s-readers).
- **Phase 12** has an epic, LP-257, filed when the owner approved it on 29 December 2026, after LP-256. Its tasks 12.1 to 12.6 are LP-257.1 to LP-257.6.
