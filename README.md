# LineagePilot

A VS Code extension that shows, inside the editor, what a dbt change will break: downstream dbt models and exposures, the Airflow tasks, Dagster assets, Databricks jobs and GitHub Actions workflows that run them, the dlt pipelines, Meltano jobs, Airflow assets and OpenLineage jobs that load their sources, and what reads them: the dbt semantic layer's metrics, Looker views and dashboards, Lightdash charts, Power BI reports, and the dashboards you declare. It reads the dbt artifacts already in your workspace, and needs no server, no account and no warehouse connection.

**Install** it from the VS Code Marketplace or Open VSX: search the Extensions view for **LineagePilot**, or run `code --install-extension lineagepilot.lineagepilot`. Each release's VSIX is also on [GitHub releases](https://github.com/arrufus/lineagepilot/releases/latest). The [user guide](docs/guide.md) covers using it.

**What to expect.** What it cannot check, it lists under **Unknowns**, and a task whose code it does not read is counted. The Airflow linkage is the part to judge carefully: on repositories it had never seen, it linked 15 of 35 tasks and listed all but one of the rest as unknown ([corpus/airflow/README.md](corpus/airflow/README.md)). The Dagster linkage, new in 0.4.0, linked 16 of 110 and made no wrong link; most of the rest are listed as unknown ([corpus/dagster/README.md](corpus/dagster/README.md)). The BI readers, new in 0.5.0, got 452 of 493 Looker links right, 1,565 of 1,722 Lightdash links and 437 of 646 Power BI links, with 6 links in all where there was none ([corpus/looker](corpus/looker/README.md), [corpus/lightdash](corpus/lightdash/README.md), [corpus/powerbi](corpus/powerbi/README.md)). The Databricks and GitHub Actions readers, new in 0.6.0, made no link where there was none, and found 14 of 41 and 14 of 38 links to dbt, on small samples ([corpus/databricks](corpus/databricks/README.md), [corpus/github_actions](corpus/github_actions/README.md)). The readers of what loads your sources, new in 0.7.0, found 20 of 40 links to dbt for Airflow 3 assets, 17 of 512 for dlt, 4 of 50 for Meltano and 3 of 40 for OpenLineage files. Only Meltano made links where there was none, 4, since fixed ([corpus/README.md](corpus/README.md)).

**Problems and ideas** go in [GitHub issues](https://github.com/arrufus/lineagepilot/issues). **Security problems** do not: report them privately, as [SECURITY.md](SECURITY.md) describes.

## For contributors

- Design: [docs/design.md](docs/design.md)
- Plan: [docs/implementation_plan.md](docs/implementation_plan.md) (phases 0–6)
- After the MVP, beyond dbt and Airflow, approved on 16 November 2026: [docs/design_next_phase.md](docs/design_next_phase.md), and its plan for the Entry phase and phases 7–11, [docs/implementation_plan_next_phase.md](docs/implementation_plan_next_phase.md)
- Demo scripts: [docs/demo.md](docs/demo.md) (Phases 1–4) and [docs/demo_phase5.md](docs/demo_phase5.md) (Airflow linkage)
- Releases: [docs/release.md](docs/release.md). The closed beta and Gate G1, now closed: [docs/beta.md](docs/beta.md)
- Work items: `bd ready` (beads, prefix `LP`)

## Layout

```
spikes/           Phase 0 spikes (S1–S3): throwaway code that answers Gate G0
packages/core/    lineagepilot_core (Phase 1)
packages/lsp/     lineagepilot_lsp, the pygls language server (Phase 2)
packages/lineagepilot/  the lineagepilot package on PyPI, which installs lineagepilot-core (12.1)
extension/        the VS Code extension (Phase 2)
action/           the GitHub Action (12.1), which each release copies to arrufus/lineagepilot-action
protocol/         the lineage/* JSON Schema, its generator and contract examples
fixtures/         dbt project workspaces for the core, server and extension tests
corpus/           held-out corpora, a folder per tool with its labels and results, and one scorer
docs/             design, plan, rules reference, demo scripts, release process and beta guide
.github/          CI and release workflows, and the issue forms
```

LineagePilot is released under the [MIT licence](LICENSE).

## Where this came from

LineagePilot started inside the data-capsule repository (arrufus/data-capsule) and moved here on 1 November 2026. The git history moved with it, filtered to LineagePilot's own files. data-capsule keeps:
- the frozen legacy server and dashboard, which Phase 1 copies parsers from (design section 12);
- the legacy wind-down issues (DCS-4sz) and the Snowflake key rotation (DCS-hov).

Issues here use the prefix `LP`. A `DCS-…` ID in these documents is a data-capsule issue.

## Status

Phase 0 is complete: S1–S3 have been measured and S4 was waived. Gate G0 (LP-1ay.5) passed on 2 November 2026, on the evidence in [spikes/G0_REPORT.md](spikes/G0_REPORT.md). Phase 1, the `lineagepilot_core` library ([packages/core](packages/core/README.md)), was completed on 2 November 2026: every exit criterion is met, with the evidence in the package README.

Phase 2, the language server ([packages/lsp](packages/lsp/README.md)) and the extension shell ([extension](extension/README.md)), was completed on 2 November 2026. Its exit criteria are met:
- the `@vscode/test-cli` integration tests pass on Linux, macOS and Windows with Python 3.10 and 3.13, in four configurations: trusted, Restricted Mode, Python from `PATH`, and Python from the Python extension (CI run 41468735984);
- the Restricted Mode tests prove that dbt cannot run and that workspace settings cannot change the interpreter, the dbt executable or the artifact size limit;
- extension coverage is 84.8% of lines (gate 75%).

Open items from Phase 2: the server stays 15% over its 500 MB budget after a cold index of 5,000 models (LP-dtt); the server's own unit tests hang on Windows CI, though the server is tested on Windows through the extension workflow (LP-7t7).

Phase 3, the lineage graph webview (LP-b7z), was completed on 4 November 2026: the graph in model and column modes, with depth, direction, filters, search, auto-layout and lazy expansion, its details, impact and settings panels, VS Code theming and keyboard navigation. Its exit criteria are met:
- React Testing Library coverage of the view is 99.3% of lines (gate 75%);
- a 500-node graph stays interactive: in Chrome, selection, search and the arrow keys answer within 86 ms, zooming holds 57–59 fps on a 60 Hz display, and the page reports no CSP violations ([design §11](docs/design.md#11-performance-budgets), LP-08j);
- clicking a node previews its file at the node's range, and double-click or **Open** opens it: tested in the view, and in VS Code from the graph the webview was given.

The browser measurement found two faults, both fixed: the page reported a CSP violation for zod's probe for eval, and on a graph over 200 nodes an arrow key towards a node off screen did nothing. Selection and search grow with the graph, to 159 and 127 ms at 1,000 nodes. Open from Phase 3: an `npm audit` advisory for minimatch through vscode-languageclient, whose fix cannot be adopted before 10 November 2026 under the two-week rule (LP-dy1).

Phase 4, the Change Impact Review (LP-zod), was built on 5 November 2026: **Review Changes** in the editor and `lineagepilot review` on the command line, which print the same Markdown for the same inputs ([design §8](docs/design.md#8-change-impact-review-algorithm)). Its exit criteria are met, in CI on Linux, macOS and Windows with Python 3.10 and 3.13 (run 42002861421):
- the dbt half of the acceptance scenario passes in a real VS Code with the real `vscode.git`, on real dbt 1.12 artifacts from before and after renaming a mart column (`fixtures/impact-shop`): the downstream models, the exposure and the owners are listed, an unparseable model is under Unknowns, and Restricted Mode keeps lineage, refuses dbt and says it cannot review without Git. The Airflow half is Phase 5;
- golden-file tests pin the Markdown, and it does not change with the order of the input or the hash seed. An end-to-end test runs the panel's request and the CLI on one repository, and they agree, Markdown and JSON;
- at 5,000 models a review takes 2–45 ms, and the server's peak stays within its budget, at 375 MB on Linux ([design §11](docs/design.md#11-performance-budgets)).

CI found one bug that local runs could not: on Windows, git checks files out with CRLF, and the stale check called them changed against a manifest built with LF. Line endings are now normalised before comparing. Follow-ups, none blocking: a changed macro is an unknown because which models call it is not worked out (LP-a04); everything below a changed model is listed at model level because comparing names cannot rule out a change in how a column is computed (LP-85e); and a properties file touches every node it documents (LP-07a).

Phase 5, Airflow linkage (LP-56q), was built on 6 November 2026: DAG files read as syntax only and never imported or run, and tasks linked to dbt nodes in CodeLens, the **Airflow** view, the lineage graph, **Review Changes** and `lineagepilot review` ([design §6.2](docs/design.md#62-airflow-mvp-static-analysis)). What could not be read is listed as an unknown, at the line that caused it, and `.lineagepilot/airflow.yml` can answer it.

**The miss rate on repositories the scanner had never seen is 84.0%** (LP-56q.5, [corpus/airflow/README.md](corpus/airflow/README.md)). On 106 links in 17 repositories labelled blind, the frozen scanner got 17 right, reported 78 as unknown at the call site, said nothing on 9 and was wrong on 2, with no false positives. Spike S3's 0% was in-sample and says little about other repositories. The scanner rarely misleads, but on repositories like these it often cannot tell, so the review's Airflow section is mostly a list of tasks it could not read. Three general gaps make up 62 of the 89 misses (LP-0o1, LP-z2x, LP-c05). The silent links are now unknowns, and the correct count did not move. Nothing else was tuned: this corpus has been read, so a tuned scanner needs a fresh one (LP-aax).

The exit criteria:
- the full acceptance scenario passes in a real VS Code with the real `vscode.git`, on real dbt 1.12 artifacts: the review lists the downstream models, the exposure, the Airflow task and its owner, an unparseable model is under Unknowns, and Restricted Mode keeps lineage and refuses dbt. Its Airflow assertions passed in CI on Linux, macOS and Windows on an earlier commit (run 42236319899, where the only failures were three new tests with bugs of their own, since fixed); the whole scenario passes on the final code in the Linux container, on Python 3.10 and 3.13;
- the miss rate on the held-out corpus is measured and reported, above.

**Phase 5 was completed on 8 November 2026**, once CI ran again. GitHub Actions had stopped starting jobs on 6 November over a billing problem (LP-kf5). On the final code, every workflow passes, with Python 3.10 and 3.13:
- the core on Linux, macOS and Windows, with selector conformance against real dbt 1.9 and 1.12 (run 42496186004);
- the server on Linux and macOS. On Windows it is tested through the extension workflow (LP-7t7) (run 42496185977);
- the extension: its build and coverage gate, and the integration tests on the packaged VSIX on Linux, macOS and Windows, trusted and in Restricted Mode, the full acceptance scenario included (run 42501056229, at `95abc3a`).

Locally: extension coverage is 85.9% of lines (gate 75%), the views 99.5%, and the core 93.5% (gate 80%).

At 5,000 models with 2,000 tasks linked, a warm start has its scan linked in 2.1 s on macOS and 2.8 s on Linux, and the server's peak on Linux is 379 MB, within its 500 MB budget. On macOS it reads 511 MB warm and 608 MB cold, over budget (LP-dtt). A changed DAG file is listed, not followed (LP-o59).


Phase 6, beta and release (LP-7er), was built on 8 November 2026, after four decisions (design section 15):
- the closed beta gets the VSIX from GitHub releases of this private repository, not from a marketplace;
- the licence is MIT (D-5);
- there is no telemetry (D-7). Instead, opt-in usage counts stay on the user's machine, and the user copies them into a weekly check-in.

What was built:
- **6.1**: an extension README for beta users, with installing, getting started, usage counts and troubleshooting. A **Get Started with LineagePilot** walkthrough of seven steps. A sample project, built into the VSIX from `fixtures/impact-shop`: **Open Sample Project** copies it, and **Apply the Sample Change** makes its prepared column rename, so the review can be tried with neither dbt nor Airflow installed.
- **6.2**: the release workflow ([docs/release.md](docs/release.md)). A tag on `main` runs the three test workflows on the tagged commit and releases the VSIX they tested, with its SHA-256. It publishes to the Marketplace and Open VSX only when that is turned on and a reviewer approves. The VSIX carries `LICENSE` and `THIRD_PARTY_NOTICES.md`, and an npm or Python licence outside the allowed list fails the build.
- **6.3**: the beta guide and how Gate G1 is scored ([docs/beta.md](docs/beta.md)), issue forms for bugs, feedback and the weekly check-in, and the usage counts.

Tested locally, in the Linux container, with Python 3.10 and 3.13:
- the extension's unit, view and integration tests pass in every configuration, trusted and in Restricted Mode;
- extension coverage is 85.9% of lines (gate 75%);
- the build-script tests pass, including one that follows the sample's walkthrough through `lineagepilot review`.

The same CI runs cover Phase 6's code on Linux, macOS and Windows. The first macOS and Windows runs found two faults, both fixed in `95abc3a`. **Apply the Sample Change** failed on Windows, which refuses to truncate a file it is not allowed to create. A test asked VS Code's Git extension about the workspace before it was a repository. The release workflow made the first beta release, v0.1.1, on 9 November 2026 (run 42700988466). `extension/scripts/verify_release.py` checks a release in one command ([docs/release.md](docs/release.md#checking-a-release)). It found that v0.1.1 was marked as a pre-release, so the repository had no latest release for beta teams to be sent to; no release is a pre-release now (LP-fzx).

**Gate G1 passed on 13 November 2026**, by the product owner's judgment (LP-7er.4, [docs/beta.md](docs/beta.md)). The first public release, 0.2.0, follows: a Preview on the Marketplace and Open VSX, from a public repository ([docs/release.md](docs/release.md#before-the-first-public-release-after-gate-g1), LP-2xl). It removes what existed only for the beta: the usage counts and **Copy Usage Counts**, the walkthrough's beta step (it now has six) and the weekly check-in issue form. There is still no telemetry (D-7).

**The Entry phase (LP-250) was done on 16 November 2026**, before widening beyond dbt and Airflow ([docs/implementation_plan_next_phase.md](docs/implementation_plan_next_phase.md)):
- the three largest causes of Airflow misses are fixed: environment variables with no default, helpers imported from other files, and container paths (LP-0o1, LP-z2x, LP-c05);
- a second held-out corpus, labelled blind while they were built, scores 15 of 35, a miss rate of 57.1%, with no false positives. 0.2.0 scores the same 15, because the sample has few of the patterns fixed ([corpus/airflow/README.md](corpus/airflow/README.md#a-second-corpus-after-the-entry-fixes-lp-aax));
- the server's memory at 5,000 models on macOS is within its budget, 388 MB cold and 384 MB warm, down from 608 and 511 MB (LP-dtt);
- the server's memory watch was shown on Windows CI to stop a child past its limit (LP-qy0.10);
- decisions D-8 to D-14 were approved, and the CI Action comes after phases 7–11;
- the Marketplace is published to with Trusted Publishing, with no stored token.

**Phase 7, a multi-tool graph and the dbt semantic layer (LP-251), was built from 16 to 18 November 2026.** It was built on a line of its own, merged with the Entry phase on 18 November, and ends with release 0.3.0 ([extension/CHANGELOG.md](extension/CHANGELOG.md)):
- the graph has pipeline, task and consumer nodes, each with its tool. The readers share one package, one contract and one runner in the server, and the protocol's version 2 has pipelines, consumers and a status for each reader;
- the extension has a **Pipelines** view by tool, which replaces the Airflow view, and a **Consumers** view. The review, on the page and in Markdown, is organised by section and by tool;
- the dbt semantic layer is part of the graph: semantic models, metrics and saved queries, each with what it reads, down to the column;
- `.lineagepilot/lineage.yml` replaces `airflow.yml`, which is still read, and declares consumers;
- `corpus/score.py` scores any reader's corpus, one folder per tool;
- at 5,000 models with every reader on, every budget holds: a review of 100 changed models takes 231–261 ms (budget 300 ms) and the warm start 0.94 s (budget 1 s) ([design §11](docs/design.md#11-performance-budgets)).

**Phase 8, Dagster (LP-252), was built from 20 to 22 November 2026**, and ends with release 0.4.0 ([extension/CHANGELOG.md](extension/CHANGELOG.md)). It is the first reader added through Phase 7's contract:
- a mapping note, approved before any code, pins dagster 1.13.29 and dagster-dbt 0.29.29 ([design_next_phase.md §7.1](docs/design_next_phase.md#mapping-note-dagster-task-81));
- Dagster is read as syntax, never imported or run: dbt components, `@dbt_assets` and the legacy loaders, asset keys and groups, jobs and schedules, the assets downstream of dbt, and code locations. What cannot be read is an unknown at its line, and `.lineagepilot/lineage.yml` answers it with `tool: dagster`;
- `scripts/dagster_key_conformance.py` runs real dagster-dbt in CI and checks the reader's keys, groups, jobs, schedules and downstream assets against it;
- the review groups Dagster's rows by code location, and the acceptance scenario passes with a Dagster component and a Python definitions file, in the golden file, through the CLI and in a real VS Code.

**The held-out miss rate is 85.5%, with no false positives** ([corpus/dagster/README.md](corpus/dagster/README.md)). On 110 links in 12 repositories labelled blind, the frozen reader got 16 right with its default setting, gave no wrong link, and said nothing on 69. That silence broke the definition of done, so its four causes were fixed before the release; on the same corpus, now in-sample, 18 are right and 6 are silent (LP-3d5). One repository with its own decorator over dbt holds 53 of the links. The other causes are filed (LP-3d5, LP-ms8, LP-9kf, LP-8yt), and a fresh corpus would be needed to measure a reader tuned on this one. LineagePilot is no longer marked Preview from 0.4.0 (LP-7ah).

Prepared during Phase 8 for Phase 9 was less than the plan asked: Q2, how G2 is measured, and the BI corpora and Power BI fixtures are filed under LP-253, not done.

**Phase 9, consumers in BI (LP-253), was built from 26 to 30 November 2026**, and ends with release 0.5.0 ([extension/CHANGELOG.md](extension/CHANGELOG.md)). It adds three readers of consumers through Phase 7's contract, in the plan's order:
- a mapping note, approved before any code, pins Lightdash 3.240.3 and Microsoft's PBIR schemas, and decides D-f to D-m ([design_next_phase.md §7.1](docs/design_next_phase.md#mapping-note-looker-lightdash-and-power-bi-phase-9)). The three corpora were labelled blind before any reader code;
- **Looker**: a bounded LookML parser of our own, checked against `lkml` in CI; includes, `extends`, refinements and constants; views' tables, derived and native derived tables, fields, explores and LookML dashboards;
- **Lightdash**: tables, dimensions, metrics and joins from the dbt manifest's `meta`, and charts and dashboards as code;
- **Power BI**: Power BI Projects' semantic models, as TMDL or `model.bim`, with M followed step by step and never run, and their reports, as PBIR or `report.json`. **Its test fixtures were never confirmed:** they were written by hand from Microsoft's documentation and schemas, and no one has opened and saved them in Power BI Desktop, which runs only on Windows. It was decided on 1 January 2027 to leave them so (LP-253.17). The Power BI corpus, of projects in public repositories, is the better measure of the reader;
- a dbt exposure and the dashboard its URL names are one row in the review, and each tool's part of the review says what its files cannot show;
- the acceptance scenario passes with a LookML view and explore, a Lightdash chart and a Power BI Project on the mart, in the golden file, through the CLI and in a real VS Code, with a Liquid-templated view and a parameterised M query as unknowns;
- G2's issue form, "A review that changed a decision", ships with 0.5.0.

**The held-out results, with no more than 0.6% false positives** ([corpus/README.md](corpus/README.md)). Each reader was frozen, then scored once on its corpus. With no committed manifest in most repositories and none run, the scorer writes the manifest `dbt parse` would, with each project's target recorded by hand (the owner's decision). Looker: 8.3% missed, with 2 false positives. Lightdash: 8.9%, none; 91 of its misses are models with no Lightdash `meta`, which D-i leaves out. Power BI: 32.2%, 4; 139 of its misses are in the three repositories on PostgreSQL, Athena and Trino, which 9.6 does not read, and without them it is 13.9%. Each corpus has one dominant repository, so every result is also given per repository. The 17 follow-ups are filed, two of them the owner's decisions (LP-bss, LP-d6m). Gate G2's four weeks start at 0.5.0's release (LP-254).

**Gate G2 passed on 10 December 2026**, by the product owner's judgment (LP-254). Teams testing LineagePilot reported that its reviews drove comments on their pull requests and improved their impact analysis. The work continues with phases 10 and 11 ([docs/implementation_plan_final_phases.md](docs/implementation_plan_final_phases.md#gate-g2)).

**Phase 10, declarative orchestrators (LP-255), was built from 13 to 16 December 2026**, and ends with release 0.6.0 ([extension/CHANGELOG.md](extension/CHANGELOG.md)). It adds two readers of pipelines, and what comes before dbt:
- a mapping note, approved before any code, pins the Databricks CLI 1.28.0 and decides D-n to D-u ([design_next_phase.md §7.1](docs/design_next_phase.md#mapping-note-databricks-bundles-spark-declarative-pipelines-and-github-actions-phase-10)). Both corpora were labelled blind before any reader code;
- **upstream of dbt:** a task that fills a source `loads` it, the review has an **Upstream** section, and a change to such a task is reviewed through the source to the models below it;
- **Databricks:** Asset Bundles, read with the target the CLI picks; their jobs; and Spark Declarative Pipelines, in SQL and in Python;
- **GitHub Actions:** the workflows that run dbt, with local actions and reusable workflows followed one level. The review counts those that run on pull requests only, and does not list them;
- protocol 3, which the server speaks beside protocol 2. It is frozen in `protocol/v3/` as 0.6.0 ships it;
- the acceptance scenario passes with a Databricks job, a pipeline that loads a source, and a GitHub workflow, in the golden file, through the CLI and in a real VS Code;
- at 5,000 models with every reader on, every budget holds: a review of 100 changed models takes 240–259 ms (budget 300 ms). The server's peak memory is 487–496 MB of its 500 MB (LP-1uhu).

**The held-out results: no false positives, and many misses** ([corpus/README.md](corpus/README.md)). Databricks: 42 of 76 links right in 12 repositories (43.4% missed), and 14 of the 41 that lead to dbt found. One repository holds 39 of the links; without it, 7 of 37 are right. GitHub Actions: 47 of 85 right in 10 repositories (37.6% missed), and 14 of 38 found. Both samples are small. 15 of the 65 misses were silent, and were fixed before the release (LP-4dz6): each is now an unknown, or counted. The follow-ups are filed.

**Phase 11, upstream readers (LP-256), was built from 20 to 23 December 2026**, and ends with release 0.7.0 ([extension/CHANGELOG.md](extension/CHANGELOG.md)). It adds four readers of what loads dbt's sources:
- a mapping note, approved before any code, decides D-v to D-ai ([design_next_phase.md §7.1](docs/design_next_phase.md#mapping-note-upstream-readers-phase-11)). The readers follow dlt 1.33.0, Meltano 4.4.1 and the OpenLineage spec 1.55.0. The four corpora were labelled blind before any reader code;
- **Airflow 3 assets:** a task's outlets and inlets, `@asset`, and DAGs scheduled on assets, in the existing scanner;
- **dlt:** pipelines and their resources, `rest_api_source`, `sql_database` and dlt's own dbt runner, with tables named as dlt names them;
- **Meltano:** the jobs and schedules in `meltano.yml`, the streams each extractor selects, the table each of five loaders writes, and the dbt they run;
- **OpenLineage files:** the jobs and datasets of event files, `observed` from run events, a confidence below `declared` and above `inferred`;
- a changed dlt pipeline or Meltano project is reviewed through the sources it loads to the models below them, in the core, CLI, server and acceptance tests, and the review's **Upstream** lists the pipeline that changed.

**The held-out results** ([corpus/README.md](corpus/README.md)). Airflow 3 assets: 42 of 64 links right in 12 repositories (34.4% missed), with no false positive, and 20 of the 40 links to dbt found. dlt: 253 of 753 in 12 (66.4%), none, and 17 of 512 found; one repository holds 567 of the links, and without it 37.6% are missed. Meltano: 10 of 56 in 12 (82.1%), with 4 false positives (7.1%), over G2's 2%, and 4 of 50 found. OpenLineage files: 128 of 165 in 6 (22.4%), none, but 3 of 40 found. Before the release, Meltano's false links, the commonest causes of dlt's silent misses, and the 23 OpenLineage files never found were fixed (LP-8c3m, LP-jd7k, LP-o1sl, LP-bbm1). On the same corpora, now in-sample, Meltano makes no false link, dlt finds 42 of the 512 with 6 misses silent where 67 were, and every OpenLineage file is read, with the same outcomes. The follow-ups are filed.

**Phase 12, 1.0 (LP-257), began on 29 December 2026.** Release 0.8.0 brings two of its tasks, ahead of 1.0.0 ([extension/CHANGELOG.md](extension/CHANGELOG.md)):
- **12.1, the CLI and a GitHub Action in CI:** `pip install lineagepilot`, and the action in its own repository, [arrufus/lineagepilot-action](https://github.com/arrufus/lineagepilot-action), as decided in D-15 to D-19. Its source and tests are in `action/`;
- **12.3, a security review of every reader:** each parser has a Hypothesis test that any input either parses or raises a bounded error, and what the review found is fixed.

0.8.0 is the first release to publish to PyPI and to the action's repository. Before 1.0.0: what 1.0 promises (12.4), protocol 4 (12.2) and the Looker export route (12.5).
