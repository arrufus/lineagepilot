# LineagePilot after the MVP: beyond dbt and Airflow

**Status**: Approved, 16 November 2026. The product owner approved decisions D-8 to D-14 as proposed, recorded in [design.md §15](design.md#15-decisions), and answered Q3: the CI Action comes after phases 7–11. Written as a proposal on 11 November 2026; Gate G1 passed on 13 November.
**Date**: 11 November 2026
**Builds on**: [design.md](design.md), in particular section 2 (Positioning), and [implementation_plan.md](implementation_plan.md), whose phases 0–6 this continues as phases 7–11.
**Tracking**: LP-7p9

---

## 1. Summary

The MVP answers one question for dbt and Airflow: if I change this model or column, what breaks, and how sure are we? This proposal widens "what breaks" to the other tools that dbt teams use most, in the order the evidence supports. It keeps what makes the MVP different: a review of the working diff, with evidence and unknowns, that runs offline and needs no account.

Proposed order, after Gate G1 and after the Airflow scanner's known gaps are closed:

| Phase | Adds | Why this, and why in this order |
|---|---|---|
| 7 | A multi-tool graph, and the dbt semantic layer | Every later phase needs the graph. Semantic models and metrics are already in the manifest, so they prove the consumer path without a new parser. |
| 8 | Dagster | The second orchestrator for dbt: `dagster-dbt` has 74% of the downloads of `astronomer-cosmos`. |
| 9 | BI: Looker (LookML), Power BI (PBIP/TMDL), Lightdash | "Which dashboard breaks" is the question dbt exposures answer worst. Looker and Power BI lead BI by spend and by share, and both now keep definitions as text in git. |
| 10 | Declarative orchestrators: Databricks Asset Bundles with Spark Declarative Pipelines, and GitHub Actions | dbt-databricks is the most downloaded adapter after dbt-snowflake, once adapters pulled in as another's dependency are set aside. Bundles and workflows keep jobs in YAML, which can be read exactly. |
| 11 | Upstream: dlt, Meltano, Airflow 3 assets, and OpenLineage files | Connects a dbt source to what loads it. OpenLineage is the general route for tools that will never get a reader of their own. |

Two rules shape the order:

- **Declarative first.** A tool whose definitions are YAML, LookML or TMDL files in the repository can be read exactly. A tool defined in Python can only be read as far as the AST allows. The held-out corpus showed how far that goes for Airflow: 17 of 106 links ([corpus/airflow/README.md](../corpus/airflow/README.md)).
- **No connections.** A tool that lives only in a SaaS service (Fivetran, Tableau Cloud, dbt Cloud jobs, warehouse query history) is read from an export file that the user makes with their own tools. LineagePilot never connects to it. Whether to ever add live connectors stays an open decision (D-12).

Not proposed: a second transformation framework (SQLMesh, Dataform), data-quality tools, Prefect, Tableau and Metabase. Section 6.9 says why, and what evidence would change that.

**Estimate**: about 16–22 weeks for one engineer, with held-out corpus labelling running in parallel. A new gate, G2, after Phase 9 decides whether to keep widening or to deepen what exists instead.

---

## 2. Where the MVP leaves us

### What carries forward

- **One graph per dbt project** (`MetadataGraph`), with an evidence record on every edge and unknowns kept as records of their own (design §5).
- **The Change Impact Review.** It maps changed files to nodes, compares columns with a baseline, traverses downstream, crosses into Airflow, and renders Markdown. The panel and `lineagepilot review` give identical output (design §8).
- **A pattern for reading another tool: the Airflow scanner.** It reads files as data in a child process with budgets and links them to the graph through a manifest. It never stores its result in a snapshot, and it names every unknown at the line that caused it (design §6.2). It is about 7,000 lines in `lineagepilot_core.airflow`, the best estimate available of what a reader for a Python-defined tool costs.

### What it taught

- **In-sample results flatter.** Spike S3's 0% miss rate became 84.0% on 17 unseen repositories. Each new reader therefore gets a held-out corpus, labelled before tuning, and its miss rate is reported alongside its hits.
- **Honest unknowns hold up.** The scanner was wrong on 2 of 106 links and made no false positives. That is what lets a reviewer trust it, and it is worth more than coverage.
- **Python definitions are the hard case.** 62 of the 89 misses came from general limits of reading Python without running it: environment variables, helpers in other files, and container paths.

### Code the generalisation touches

- `NodeKind` has `AIRFLOW_DAG` and `AIRFLOW_TASK`, and `Origin` has `DAG_STATIC` (`graph/model.py`).
- The protocol has `lineage/airflow`, and review results have an `airflow` field (`protocol/lineage-protocol.schema.json`).
- The dbt parser indexes only models, seeds, snapshots, sources and exposures (`INDEXED_PREFIXES` in `parsers/dbt_parser.py`). Metrics, semantic models and saved queries are known to the selector engine but are not graph nodes.

---

## 3. Positioning, revisited

Design section 2 (1 November 2026) concluded that dbt-only lineage in the editor is table stakes. The product wins only on three things together: impact across tools, a review of the working diff with evidence and unknowns, and dbt Core artifacts read offline. It named one main risk: dbt Labs or Astronomer adding Airflow awareness.

### 3.1 What changed in 2026

| When | Change | What it means here |
|---|---|---|
| 22 January | State of Airflow 2026: dbt is the tool most often paired with Airflow, used by 44% of more than 5,800 respondents. 26% have moved to Airflow 3 [N4]. | The MVP's pairing is still the largest. |
| 25 March | Fivetran gave SQLMesh to the Linux Foundation [N3]. | SQLMesh stays an independent open framework, but it is small next to dbt (section 4.6). |
| May | Fivetran agreed to become steward of the Great Expectations open-source project, and FICO agreed to buy GX Cloud [N2]. | The vendor that owns ingestion adds data quality. |
| 1 June | Fivetran and dbt Labs completed their merger. George Fraser is CEO and Tristan Handy is President [N1]. | One vendor now owns ingestion and transformation, and can ship lineage from connector to model inside its own products. |
| 2026 | Astro Observe shows lineage from dbt models through Airflow tasks to downstream consumers. It collects that lineage at run time with OpenLineage, on the Team tier and above, according to Astronomer's own pages [N8]. | The named risk has partly happened, for dbt and Airflow, as a hosted product that only sees runs. |
| 2026 | The dbt VS Code extension offers column lineage only with Fusion's strict static analysis [N6], and no orchestration awareness was found. dbt v2 writes a v12 manifest that dbt v1 can read [N7]. | The official extension is still dbt-only. The MVP's v12 gate still holds. |
| 2026 | Dagster shows column lineage for dbt only in Dagster+, and only after the assets have run [N9]. | Runtime, hosted, and Dagster-only. |
| 2026 | Recce compares a dbt branch with production data, and shows a lineage diff and the impact radius from dbt artifacts [N10]. | The closest product to the review, but dbt-only and built on comparing data. |

### 3.2 The three differentiators, tested again

| Differentiator (design §2) | Where it stands, November 2026 | What the next phase must do |
|---|---|---|
| 1. Impact across tools | Contested for dbt and Airflow by Astro Observe, which is hosted and sees only runs. Each vendor covers its own pair: Astronomer covers Airflow, Dagster+ covers Dagster, and Fivetran with dbt Labs covers its own stack. None shows a competitor's tools. | Widen to the tools beside dbt that no single vendor covers together. Neutrality between vendors is the position. |
| 2. A review of the working diff, with evidence and unknowns | Still uncontested before merge, in the editor. Runtime lineage only knows what has already run, so it cannot see a branch. | A tool is not done until it appears in the review, with evidence and unknowns. |
| 3. dbt Core artifacts, offline, with no account | Still uncontested: every cross-tool view found is hosted. | Read files in the repository. A tool that lives only in a service is read from an export file the user makes, never by connecting to it. |

### 3.3 Implication

The cross-tool wedge has to grow from "dbt and Airflow" to "dbt, whatever runs it, and whatever reads it". Reading the repository before merge is what the hosted runtime products cannot do, so the review stays at the centre. Each new tool is added as rows in the same review, never as a separate feature.

The main risk changes shape. The merged Fivetran and dbt Labs could put lineage from ingestion to dashboard into the dbt extension. LineagePilot's answer is the tools outside that stack (Airflow, Dagster, Databricks, Looker, Power BI) and the pull request, where the review lives.

---

## 4. Which tools: the popularity evidence

### 4.1 How it was measured

- **Downloads** cover the last 30 days to 11 November 2026, from pypistats.org for Python packages and from the npm registry API [N16]. Most downloads come from CI and containers, not people. A package that others depend on is inflated by them. So the strongest signal is an **integration package**: a team installs `dagster-dbt` only in order to run dbt with Dagster.
- **GitHub stars** were read the same day. They measure attention more than use.
- **Surveys**: State of Airflow 2026 [N4]. The dbt Labs State of Analytics Engineering 2026 had 363 responses and gives no figures on tools in its text [N5]. Published BI market shares disagree by method [N14], so they are used here for order only.
- **All of these are proxies.** What the beta teams actually run is better evidence (section 13, question 1).

### 4.2 Orchestration

| Signal | Airflow | Dagster | Prefect | Kestra | Databricks Jobs |
|---|---|---|---|---|---|
| Integration with dbt (downloads) | `astronomer-cosmos` 2,011,713; `apache-airflow-providers-dbt-cloud` 593,038 | `dagster-dbt` 1,488,825 | `prefect-dbt` 267,900 | none on PyPI (a plugin of the Java server) | `databricks-bundles` 864,985; the adapter `dbt-databricks` 3,741,376 |
| Base package (downloads) | `apache-airflow` 7,196,244 | `dagster` 7,886,605 | `prefect` 6,895,663 | `kestra` 11,290,483 (see below) | n/a |
| GitHub stars | 47,447 | 16,387 | 24,150 | 30,203 | n/a |
| Where definitions live | Python | Python, or YAML components | Python flows; deployments in YAML | YAML | YAML bundles, or Python |

How to read the table:

- **Airflow stays first.** 44% of Airflow users pair it with dbt [N4].
- **Dagster is a clear second for dbt.** `dagster-dbt` has 74% of the downloads of `astronomer-cosmos`.
- **Prefect is a distant third.** `prefect-dbt` has under a fifth of the downloads of `dagster-dbt`.
- **Databricks is a large dbt platform.** Asset Bundles keep its jobs in YAML.
- **Kestra gets attention but shows no dbt pairing.** Its `kestra` Python package is a small helper that Kestra's script tasks install, so its downloads probably count task runs rather than teams.
- **Base-package downloads are not comparable across tools.** Airflow 3 splits into `apache-airflow-core` (2,625,418) and `apache-airflow-task-sdk` (2,290,509). Each of Dagster's many integration packages installs `dagster`.
- **Luigi (723,660 downloads, 18,785 stars) and Mage (10,139 downloads) are not considered.** Neither shows a dbt integration signal.

### 4.3 Consumers: BI and the semantic layer

| Tool | Signal | Definitions in the repository? |
|---|---|---|
| Looker | `looker-sdk` 8,603,624; `lkml`, a LookML parser, 789,834. In Ramp's spend data (2025), Looker and Tableau lead BI spend, ahead of Power BI [N14]. | Yes, by design: views, explores and LookML dashboards live in git. Dashboards saved in the Looker instance do not. |
| Power BI | Leads most measures of share; web-usage trackers put it at 31.8% of sites against Tableau's 27.8% [N14]. TMDL is generally available, and so is the Power BI Project format (PBIP) according to one source [N13]. | Yes, when saved as a Power BI Project: the semantic model as TMDL text and the report as JSON. A `.pbix` file is binary. |
| Tableau | `tableauserverclient` 4,113,122; second in most share measures [N14] | Rarely. `.twb` and `.tds` XML can be committed, but workbooks usually live in Tableau Server or Cloud. |
| Lightdash | `@lightdash/cli` 280,186 (npm); 6,228 stars | Yes. It reads dbt YAML, and its charts and dashboards download as YAML. |
| Metabase | 50,281 stars | Only through serialization, a paid feature. Otherwise in its own database. |
| Superset | `apache-superset` 373,970; 75,479 stars | Only as exported YAML. |
| Cube | `@cubejs-backend/server-core` 297,137 (npm); 21,211 stars | Yes, as YAML or JavaScript models. |
| dbt semantic layer | `metricflow` 6,533,885 | Already in the manifest: semantic models, metrics and saved queries. |

How to read the table:

- **Looker and Power BI are the two first-tier BI tools.** Looker leads by spend among the companies most likely to run dbt. Power BI leads by overall share. Both now keep their definitions as text in git.
- **The order between them is a judgement.** Ramp's customers lean towards US start-ups, which favours Looker, and web-usage counts favour Power BI. The order is decided here on readability: LookML is a stable, documented format, while Power BI's report format (PBIR) was still described as a preview in the sources found [N13].

### 4.4 Upstream: ingestion

| Tool | Signal | Where definitions live |
|---|---|---|
| Fivetran | A Leader in the 2026 Gartner Magic Quadrant for data integration [N15], and now merged with dbt Labs. It has no package to count. | In the service, or optionally Terraform |
| dlt | `dlt` 4,923,870; `dagster-dlt` 309,507; 6,077 stars | Python in the repository |
| Singer and Meltano | `singer-sdk` 1,974,666; `meltano` 191,338 | `meltano.yml` in the repository |
| Airbyte | `airbyte-cdk` 541,275; `airbyte` (PyAirbyte) 482,342; `apache-airflow-providers-airbyte` 390,113; 22,358 stars | In the service, or optionally Terraform |
| Airflow 3 assets | 26% of Airflow users run Airflow 3 [N4] | `outlets=[Asset(...)]` in DAG files the scanner already reads |

dlt is the fastest-growing ingestion tool that lives in the repository. Its download volume is comparable to that of the major dbt adapters. Fivetran is the most widely used, and the least readable offline.

### 4.5 Warehouses (context)

dbt adapter downloads:

| Adapter | Downloads |
|---|---|
| `dbt-snowflake` | 5,423,658 |
| `dbt-spark` (installed by `dbt-databricks`) | 4,395,402 |
| `dbt-postgres` (installed by `dbt-redshift`, and used on its own) | 4,158,687 |
| `dbt-databricks` | 3,741,376 |
| `dbt-bigquery` | 3,609,571 |
| `dbt-duckdb` | 1,920,474 |
| `dbt-redshift` | 1,816,448 |
| `dbt-clickhouse` | 1,218,703 |
| `dbt-trino` | 591,852 |
| `dbt-athena-community` | 528,634 |
| `dbt-fabric` | 510,809 |
| `dbt-sqlserver` | 184,986 |

These figures decide two things. The new readers must resolve SQL dialects and table names for Snowflake, Databricks and BigQuery first. And Databricks earns an orchestrator of its own (Phase 10). Snowflake and Databricks are "neck and neck" among Airflow users [N4].

### 4.6 Other transformation frameworks

- **dbt**: `dbt-core` 22,528,136.
- **SQLMesh**: `sqlmesh` 452,428, which is 2% of `dbt-core`, and 3,348 stars. It has been a Linux Foundation project since March 2026 [N3].
- **Dataform**: `@dataform/core` 3,438,680 npm downloads, much of it probably Google Cloud compiling projects for its managed service, and 1,000 stars.
- **Spark Declarative Pipelines**: in Apache Spark since 4.1 as `pyspark.pipelines`. It is the open core of Databricks Lakeflow Declarative Pipelines, formerly Delta Live Tables [N12].

Supporting a second framework would mean building a second product: a new artifact model, a new review baseline and new column lineage. SQLMesh also has its own plan, which already classifies changes as breaking or not. Neither SQLMesh nor Dataform is proposed (section 6.9).

Spark Declarative Pipelines are different. They produce and read tables beside dbt in the same Databricks workspace, so they enter in Phase 10 as pipelines, not as a framework.

### 4.7 Data quality and lineage standards

- **Data quality**: `great-expectations` 19,160,330 (inflated by the platforms that depend on it); `soda-core` 1,750,937; `elementary-data` 891,127, a dbt package whose tests are already in the manifest; `recce` 32,179.
- **OpenLineage**: `openlineage-python` 4,569,798; `apache-airflow-providers-openlineage` 1,024,801; `openlineage-dbt` 190,213. Since version 1.0, OpenLineage has had static lineage events that need no run (JobEvent and DatasetEvent) [N11], and Astro Observe collects its lineage with OpenLineage [N8].

---

## 5. How tools are chosen

### 5.1 Readability classes

| Class | What it is | Examples | Expected quality |
|---|---|---|---|
| **A. Declarative files in the repository** | YAML, LookML, TMDL, SQL | Dagster components (`defs.yaml`), Databricks Asset Bundles, GitHub Actions workflows, Kestra flows, LookML, PBIP/TMDL, Lightdash YAML, `meltano.yml`, dbt semantic models | Exact where values are literal. Templating (Liquid, Jinja, parameters) becomes an unknown. |
| **B. Python in the repository** | Read with the AST, never run | Dagster `@dbt_assets`, Prefect flows, dlt pipelines, Spark Declarative Pipelines in Python | Like Airflow: correct when it can read the code, but often unknown. Needs a held-out corpus before any claim. |
| **C. Only in a service** | Needs credentials and a network connection | Fivetran connectors, Tableau Cloud, dashboards saved in a Looker instance, dbt Cloud jobs, warehouse query history | Never read by connecting. Read from an export file the user makes (section 6.8), or from an annotation. |

### 5.2 Scoring

Each tool is scored on four things:
- popularity with dbt teams (section 4);
- readability (section 5.1);
- review value: does it tell a reviewer something they would otherwise miss?
- cost: how much of what exists it can reuse.

| Tool | Popularity with dbt teams | Class | Review value | Reuses | Decision |
|---|---|---|---|---|---|
| dbt semantic layer | High (already in the manifest) | A | Medium: metrics and saved queries break when a column is renamed | Manifest parser, selector engine | Phase 7 |
| Dagster | High: the second orchestrator | A and B | High: the asset, job and schedule, and the non-dbt assets downstream | Selector engine, safe AST evaluator | Phase 8 |
| Looker | High | A | High, at column level: which dimensions, explores and LookML dashboards | sqlglot for derived tables | Phase 9 |
| Power BI | High overall; medium among dbt teams | A when saved as PBIP, otherwise C | High: which columns and report pages | sqlglot for native queries | Phase 9 |
| Lightdash | Medium, but every Lightdash user is a dbt user | A | Medium to high | dbt YAML | Phase 9 |
| Databricks Asset Bundles and Spark Declarative Pipelines | High: the second adapter | A, and B for Python | High for Databricks teams | The dbt command parser from Phase 5 | Phase 10 |
| GitHub Actions running dbt | Not measured; common in small teams | A | Medium | The dbt command parser | Phase 10 |
| dlt | High, and rising | B | Medium: upstream | Safe AST evaluator | Phase 11 |
| Meltano and Singer | Medium | A | Medium: upstream | YAML reading | Phase 11 |
| Airflow 3 assets | Rising (26% on Airflow 3) | B, in files already read | Medium: upstream | The DAG scanner | Phase 11 |
| OpenLineage files | Medium; the open standard | A (JSON) | Medium: covers tools that have no reader | none | Phase 11 |
| Prefect | Low to medium | B | Medium | Phase 8's Python reading | Deferred, by demand |
| Kestra | Not measured for dbt | A | Medium | The dbt command parser | Deferred, by demand (cheap) |
| Tableau, Metabase, Sigma, Hex | High (Tableau) to medium | Mostly C | High | none | Export-file route (section 6.8), by demand |
| Fivetran, Airbyte | High | C; A through Terraform | Medium: upstream | none | Export file or Terraform, by demand |
| Soda, Great Expectations | Medium | A (Soda YAML) or B | Medium | none | Deferred |
| SQLMesh, Dataform | Low among dbt teams; Dataform is Google Cloud only | A | none in the review (they replace dbt rather than sit beside it) | none | Not proposed |
| Warehouse query history | High value | C | The highest: who actually reads a table | The parked Snowflake parser | Export-file route. A live connection is decision D-12. |

---

## 6. The proposal

### 6.1 Order and estimates

| Phase | Focus | Estimate (one engineer) | Ends with |
|---|---|---|---|
| Entry | Close the Airflow gaps, and label a fresh corpus | Already in beads | The Airflow miss rate measured again (section 6.2) |
| 7 | A multi-tool graph, and the dbt semantic layer | 3–4 weeks | Airflow behaves as before through the new contract; the semantic layer is in the review |
| 8 | Dagster | 3–4 weeks | The acceptance scenario passes with Dagster; a held-out miss rate is reported |
| 9 | BI: Looker, Power BI, Lightdash | 4–6 weeks | The acceptance scenario passes with consumers; a held-out miss rate is reported per tool; **Gate G2** |
| 10 | Databricks Asset Bundles with Spark Declarative Pipelines; GitHub Actions | 3–4 weeks | The acceptance scenario passes with Databricks jobs |
| 11 | Upstream: dlt, Meltano, Airflow 3 assets; OpenLineage files | 3–4 weeks | A changed ingestion file is reviewed through to the dbt models below it |

That is 16–22 weeks in total. After Phase 7, phases 8–11 do not depend on each other, so what the beta teams run can reorder them. Labelling each phase's corpus runs in parallel, and finishes before that phase's tuning starts.

### 6.2 Entry conditions

1. **Gate G1 says continue** (LP-7er.4). If it says to pivot to a CI-only product instead, this plan still applies: everything here is in `lineagepilot_core` and reaches `lineagepilot review`.
2. **The three general Airflow gaps are closed**: LP-0o1, LP-z2x and LP-c05, which caused 62 of the 89 misses. The fresh corpus (LP-aax) then measures the result. Airflow is still the largest pairing, and widening on top of an 84% miss rate would spread a known weakness.
3. **Server memory is within its budget** (LP-dtt). Every reader adds to it.

### 6.3 Phase 7: a multi-tool graph, and the dbt semantic layer

| ID | Task |
|---|---|
| 7.1 | Generalise the graph model (section 7.1). Move the Airflow scanner onto it, keeping its tests unchanged as the evidence that nothing broke. |
| 7.2 | Define the reader contract (section 7.2), with Airflow as its first reader. Move the shared pieces out of `lineagepilot_core.airflow` (`safe_io`, `values`, `shell`, `selector`, `workspace`) into a shared package. |
| 7.3 | Generalise the annotation file (section 7.3). |
| 7.4 | Add `lineage/pipelines` and `lineage/consumers`, the new review sections and the new tree views (sections 7.4 and 7.5). |
| 7.5 | Index the dbt semantic layer from the manifest: semantic models, metrics and saved queries (with their exports) become consumer nodes. They get `consumes` edges to the model, and to the columns their measures, dimensions and entities name. A renamed column then lists the metrics that use it. |
| 7.6 | Generalise the corpus scorer in `corpus/` so it scores any reader's links. |

**Exit**:
- The Phase 5 acceptance scenario passes. Its golden files change only by the renames agreed in D-9.
- Renaming a mart column lists the metric and the saved query that use it.
- The §11 budgets of the design still hold.

### 6.4 Phase 8: Dagster

**What it reads**:
- **Components**: `defs.yaml` files with `type: dagster_dbt.DbtProjectComponent`, their `project` and their selection attributes [N9], and the `dg` project layout with `[tool.dg]` in `pyproject.toml`.
- **Python definitions**, read with the safe AST evaluator:
  - `@dbt_assets(manifest=..., select=..., exclude=...)` and `DbtProject(project_dir=...)`;
  - `define_asset_job(selection=...)` with `AssetSelection`, and schedules (`ScheduleDefinition`, `@schedule`);
  - non-dbt assets that depend on dbt assets: `@asset(deps=[...])`, `AssetIn` and `AssetSpec(deps=...)`.
- **Asset keys.** dagster-dbt derives an asset key from each dbt node. A team can override it with `meta.dagster.asset_key` or with a custom translator. The reader derives the same key. A custom `DagsterDbtTranslator` subclass is a named unknown. A CI conformance test compares the reader's keys with dagster-dbt's own on a fixture project, as `selector_conformance.py` does with `dbt ls`.

**What the review shows**: Dagster rows, grouped by code location and job. Each row gives the assets that materialise the changed models, the jobs and schedules that run them, and the non-dbt assets downstream, such as a feature table or an export.

**New unknown categories**:
- a custom translator;
- asset keys computed at run time;
- `@multi_asset` with computed specs;
- definitions built by a factory;
- assets loaded from modules outside the workspace;
- Dagster Pipes, which runs an external process.

Several of these fold into the existing categories (wrapper, loop or factory, not literal).

**Exit**:
- The acceptance scenario on `fixtures/impact-shop` passes with a Dagster component and a Python definitions file.
- A held-out corpus of 10 or more public Dagster and dbt repositories is labelled blind, and its miss rate is reported.

### 6.5 Phase 9: consumers in BI

#### Looker (LookML)

- **Files**: `.view.lkml`, `.model.lkml` and `.explore.lkml`, read with LineagePilot's own bounded parser (task 9.1, decided 27 November 2026, §7.1). `.dashboard.lookml` files are YAML, not LookML, and are read with `safe_yaml`.
- **A view's table**: from `sql_table_name`, or from `derived_table: sql:`, which sqlglot parses in the connection's dialect.
- **Fields**: `${TABLE}.column` in a field's `sql:` gives a `consumes` edge from the field to the model's column. Explores join views, and LookML dashboards name explore fields.
- **Structure**: `include:`, `extends` and refinements (`+view`) are resolved.
- **Templating**: Liquid (`{% %}`) is an unknown. `@{constant}` is resolved where the constant is literal.
- **Matching a view to a dbt node**: by relation name (design §5.1), with the rules SQL operators use (design §6.2). A full name is `inferred`. A partial name is `heuristic`, and counts only if exactly one relation ends with it.
- **The boundary**: Looks and dashboards saved in the Looker instance cannot be seen offline. Every review that has Looker rows says so. A content export can cover them (section 6.8).

#### Power BI (Power BI Projects)

- **Semantic model** (`*.SemanticModel/definition/` TMDL files): tables, columns with their `sourceColumn`, and partitions written in Power Query M.
  - For the common connectors (`Snowflake.Databases`, `Databricks.Catalogs`, `GoogleBigQuery.Database`, `Sql.Database`), M navigation steps give the source table. M is never evaluated.
  - The text of `Value.NativeQuery` goes to sqlglot.
  - DAX references (`'Table'[Column]`) give edges within the model.
- **Report** (`*.Report/definition/` in PBIR, or the legacy `report.json`): which visuals, on which pages, use which fields.
- **Unknowns**: M built from parameters or functions, dataflows, models built on another model, and a `.pbix` file. A `.pbix` is binary, so the review says to save it as a Power BI Project to include it.

#### Lightdash

- Dimensions and metrics come from the dbt YAML that Lightdash reads (`meta` on models and columns), so its explores are the dbt models themselves.
- Charts and dashboards come from the YAML that `lightdash download` writes (charts as code).

#### Exposures

- When a BI reader finds a dashboard that a dbt exposure also names (matched by URL), the two become one row.
- An exposure whose dashboard has no file stays as it is.

**Exit**:
- The acceptance scenario passes with a LookML view and explore, a Power BI Project model and report, and a Lightdash chart, all on the mart. Renaming the mart column lists the dimension, the Power BI column and page, and the chart.
- A Liquid-templated view and a parameterised M query appear as unknowns.
- Each tool has a held-out corpus. Public LookML repositories are plentiful. Public Power BI Projects are fewer; if the sample is small, its size is reported with the result.
- Gate G2 (section 10).

### 6.6 Phase 10: declarative orchestrators

#### Databricks Asset Bundles

- **Files**: `databricks.yml` and the resource files it includes.
- **Jobs**: `resources.jobs.<job>.tasks[]`.
  - `dbt_task.commands` are dbt commands, read by the shell parser from Phase 5, with `project_directory` giving the project. Written as where the bundle's own files are deployed (`${workspace.file_path}/dbt`), it is the bundle's folder (LP-t8tc, §7.1's mapping note).
  - With a `warehouse_id`, Databricks makes the task's dbt profile from `dbt_task.catalog` and `dbt_task.schema`, so each model it runs builds in that catalog and schema, as dbt's own `generate_schema_name` and `generate_database_name` name it. A source that reads such a table is `loads` from the task, `heuristic`. Not where the project has its own of either macro (LP-uf2r).
  - A job with a `git_source` checks its repository out when it runs. When that repository is the one the workspace is a checkout of, its tasks' paths are read from the repository's root here, `inferred` and with a note that names the branch (LP-oous). Any other repository is `remote_manifest`.
  - `depends_on` between tasks gives `task_depends_on` edges.
  - **`EXECUTE IMMEDIATE`** in a SQL task's file or SQL notebook (LP-2yac, 22 December 2026). A SQL file task runs its statements one at a time, so SQL that works a name out first uses session variables: `SET VAR source_schema = CASE chosen WHEN 'dbt' THEN 'dbt_marts' … END`, then `EXECUTE IMMEDIATE` of a string built with `||`. Each variable is followed, across the file's statements and a notebook's cells, as far as it is set from literals, `NULL`, other variables, `||`, `concat` and `CASE`. A `CASE` whose subject is known takes its branch, and one whose subject is not known may take any branch. A variable named twice in one expression has one value there. Each text an `EXECUTE IMMEDIATE` may run, up to 16, is read as SQL. A table that every text names is the task's, `inferred`, as is one the file names itself. One that only some of the texts name is `guessed`, so its link is `heuristic`. A part known only when the job runs, such as a query's result, is a hole in the text. A table whose name has a hole is an unknown, and so is a text that is all hole or more than 16 texts, each at the statement's line. A hole where a name cannot go, as after `VERSION AS OF`, is read as `0`. Delta's `RESTORE TABLE … TO VERSION AS OF`, which sqlglot does not parse, writes the table it restores.
  - A `for_each_task` runs its task once for each of its `inputs`. When those are a literal JSON list (LP-1r8j, 22 December 2026), written out or given by a variable of the bundle, the task is read once for each input, with `{{input}}` and `{{input.<key>}}` filled in as Databricks fills them: a string as it is, anything else as JSON. What each run reads, writes and runs is the `for_each_task`'s, with a note that says how many inputs were read. Inputs a task value or a job parameter gives (`{{tasks.….values.…}}`, `{{job.parameters.…}}`), and inputs that are not a JSON list, are a `loop_or_factory` unknown. More than 100 inputs, the most Databricks runs at a time, is a `limit` unknown, as a list that long is seldom written by hand. A key that an input does not have is left unfilled, so what it gives is known only when the job runs.
  - `pipeline_task` points at a Spark Declarative Pipeline, and `run_job_task` at a job of the bundle. Each task of that job is `part_of` the `run_job_task`, as it runs as part of it: impact reaches the task from what they run, read and write, and goes on to what runs after it, while no data flows from what one of them reads to what another writes. The job's file is the file it runs. What it gives the job in place of the job's parameters is named in a note and not read, and its `part_of` edges are then `inferred` (LP-yn14). So is each dataset of the pipeline a `pipeline_task` refreshes `part_of` it, at its `pipeline_id`, so impact reaches the task from what the datasets read and load (LP-0zan).
  - `sql_task` is parsed with sqlglot, and so is a SQL `notebook_task`. A Python notebook, and a `spark_python_task`'s file, are read for the tables their Python reads and writes, as a pipeline's Python is (LP-p38q, §7.1's mapping note). A notebook in another language is an unknown. A Python notebook's `%sql` cells are read too, and `%run` is followed (LP-e9bc).
- **Variables**: `${var.x}` is resolved from the bundle's defaults and targets where literal. The default target is read, and the review names which target that was.

#### Spark Declarative Pipelines (Lakeflow)

- **SQL**: `CREATE MATERIALIZED VIEW` and `CREATE STREAMING TABLE … AS SELECT`, parsed with sqlglot in the Databricks dialect. The flows that fill a streaming table are read too (LP-8mq, 22 December 2026): `CREATE FLOW … AS INSERT [ONCE] INTO … BY NAME` with its query, `CREATE FLOW … AS AUTO CDC [ONCE] INTO …`, the older `AUTO CDC INTO` and `APPLY CHANGES INTO` that stand alone, and a streaming table's own `FLOW INSERT`, `FLOW REPLACE` and `FLOW AUTO CDC`. What a flow reads, the dataset it fills reads: `AUTO CDC`'s source after `FROM`, as far as `KEYS`, or its `FROM SNAPSHOT` and `WITH VERSION` queries, or the query of an `INSERT` or `REPLACE`. The clauses after `KEYS` name the source's columns and are not read. A flow that fills a table the pipeline does not define is an unknown, as a Python flow's is. A `MERGE`, an `UPDATE` and an `INSERT` that is no flow's stay unknowns, as no pipeline runs them.
- **Python**: `@dp.table` and `@dlt.table` functions, with literal table reads, through the AST.
- **Jupyter notebooks** (LP-m3d, 21 December 2026): a library may name an `.ipynb`, as Databricks' older default-python template does. Its code cells are read as a notebook's in Databricks' source format is: a Python notebook's as one module, a SQL notebook's cell by cell. The notebook's language is that of Databricks' own metadata, else Jupyter's, else Python. A cell whose first line is a Databricks magic, such as `%sql`, is in that language. The JSON is read with the line each `source` string is on, so a dataset is at its line in the `.ipynb`. A cell whose `source` is one string holding several lines puts each of them on that string's line (LP-7q3b, 22 December 2026). Until then each was put on the line after the one before it, so every line after them was read further down the file than it is. The notebook's Python and SQL are now read as a text of their own, and each of its lines is mapped to the file's: what a dataset reads, where it is defined, an unknown, and a line that an unknown's reason names. A SQL cell that is one line, such as `%sql CREATE MATERIALIZED VIEW …`, is read from after its magic. A notebook in another language, Scala or R, is an unknown, and so is a file that is not JSON in nbformat 4.
- **Managed ingestion** (Lakeflow Connect, LP-3hd): a pipeline's `ingestion_definition.objects`. Each `table` it copies is one of its datasets, a streaming table in its `destination_catalog` and `destination_schema`, named by `destination_table` or else its `source_table`, `inferred` as a dataset in SQL is. A whole `schema` or a `report` copies tables the bundle does not name: a `service_object` unknown.
- **Place in the graph**: these pipelines produce tables that dbt reads as sources (upstream), or read tables that dbt builds (downstream).

#### GitHub Actions

- **Files**: `.github/workflows/*.yml`.
- **dbt steps**: a step whose `run:` invokes dbt. The shell parser reads it. `${{ }}` expressions are treated like Jinja, as unknowns.
- **Actions**: a local composite action is followed one level. An action from another repository is `call_not_followed`, unless it is on a short, pinned list of actions whose own files show how they run their inputs (LP-deda, 21 December 2026). The list starts with `mwhitaker/dbt-action`, a Docker action whose entrypoint does `cd ${INPUT_DBT_PROJECT_FOLDER}` and runs `$1`, the `dbt_command`, unquoted. That is so in every release from v0.1.9 to v1.7.3, and at master.
  - The command is split into words, as that `$1` is: no quote, operator, `$` or `#` is read. One that holds any is `not_literal`, since the shell parser would read it differently from the action.
  - `dbt_project_folder` is relative to the repository. `/github/workspace`, where a Docker action's container has the repository, is its root, in the folder and in the command's words, as in `--project-dir /github/workspace/dbt`. Any other absolute path is in the container.
  - Without an input, the action's defaults apply: `dbt run --profiles-dir .`, in `.`. `${{ env.X }}` is filled in, and other expressions are treated as in a `run:` step.
  - The link is `inferred` at best, with a note that the action ran it: what the action does is not in the workflow, and its `@master` may change.
- **dbt-coves** (LP-9mhm, 22 December 2026): Datacoves's command line runs dbt for two of its commands, which the shell parser reads as the dbt command each runs, for every reader.
  - `dbt-coves dbt [options] -- <dbt command>` runs dbt with what its own options leave, in its project directory: `--project-dir`, else the config's `dbt.project_dir`, else `DBT_PROJECT_DIR`, else `DATACOVES__DBT_HOME`. With none it stops. It parses its words strictly, so an option it does not know before the `--` stops it; that, and any other command it cannot read, is an `other_operator` unknown, not silence.
  - `dbt-coves blue-green` runs `dbt build --fail-fast` where it runs. It defers with `--defer`, the config's `blue_green.defer` or `MANIFEST_FOUND=true`, adding `--defer --state logs -s state:modified+`, a state selector against a manifest from outside the repository. Otherwise it adds `--dbt-selector`, or else `blue_green.dbt_selector`, split at spaces. `--full-refresh` and `-t` come after.
  - The GitHub Actions reader reads `.dbt_coves/config.yml` (or `.yaml`) in `DATACOVES__DBT_HOME`, in the step's directory, or at `--config-path`, and `env:`'s `MANIFEST_FOUND`. When where the config is cannot be told and the workspace has one dbt project, it is read beside that project, as `heuristic`. A value that `{{ env_var() }}` fills in, or that `env:` cannot tell, leaves what it decides unknown. The other readers do not read the config, so what `blue-green` builds is unknown there, unless it defers.
  - Its other commands, `generate`, `setup`, `extract`, `load` and `data-sync`, build nothing. Any other program whose name starts `dbt-` is an `other_operator` unknown that names it.
- **Where the repository is checked out** (LP-3ohh, 22 December 2026) is the folder that holds `.github`, where `actions/checkout` puts it: `${{ github.workspace }}`, a script's `$GITHUB_WORKSPACE` (unless the script sets it), and in a job with a `container:`, `/__w/<name>/<name>`, where the runner mounts the workspace, with the name written out (the same twice) or as `${{ github.event.repository.name }}`. Each is filled in wherever `env:`'s values are: `working-directory`, `env:` values, and scripts. A folder on this machine whose path a shell word could not hold, with a space say, is not filled in. `actions/checkout`'s `path:` is not read, as before, nor a host runner's `/home/runner/work/<name>/<name>`.
- **A shell script of the repository that a step runs** (LP-669c, 22 December 2026) is read one level: `./x.sh` (or a path whose name says dbt, `./bin/run-dbt`), `bash [options] x.sh`, and `source x.sh` or `. x.sh`. Its dbt commands become the step's links, read from the step's directory with `env:`'s known values and the runner's `GITHUB_WORKSPACE`, with the note `run by <path>`. Reading `GITHUB_WORKSPACE` does not lower a link; any other variable from `env:` does, as in a step. What the script does not say is reported as the step's own unknowns, each prefixed `in the script <path>:`. A step that does not name dbt has its script read only when a dbt command is read in it, so a script that only mentions dbt in a comment or an `echo` leaves the job `opaque`. After a `cd`, `pushd` or `popd` in the step to a path it writes out, the script is read where that moves to, and its dbt commands run there (LP-8jmx, 22 December 2026): each command of the step carries its folder, and `popd` goes back to where its `pushd` was. A `cd` in a subshell or a branch is read as if it ran, as for the step's own dbt commands. Not read: after a move to a place known only when the step runs (a variable, a template, `~`, `-`, a glob, or a `popd` with nothing saved), as where the script is cannot be told; outside the workspace; a name with `$` or `{{`; a `#!` that names no POSIX shell, for a script run by its name; PowerShell; a script sourced in a step whose own commands run dbt, as it may set what they read; and a script that the script runs, which stays a `shell_script` unknown.
- **Schedule**: `on.schedule` cron entries become the pipeline's schedule.

#### Candidates, if beta teams ask

- **Kestra flows**: `io.kestra.plugin.dbt.cli.DbtCLI` tasks, in YAML.
- **dbt Cloud jobs defined in Terraform**: `dbtcloud_job` and its `execute_steps`. These would answer a common Airflow unknown, `DbtCloudRunJobOperator` (`apache-airflow-providers-dbt-cloud` has 593,038 downloads).

### 6.7 Phase 11: upstream

- **dlt**: `dlt.pipeline(pipeline_name=..., destination=..., dataset_name=...)` and the `name` or `table_name` of its resources give the tables it loads. These are matched to dbt sources by schema and identifier, and linked with `loads` edges.
- **Meltano**: in `meltano.yml`, the extractors and their selected streams, and each loader's schema setting.
- **Airflow 3 assets**: `outlets=[Asset(...)]` and `inlets` on tasks that are already scanned, and Airflow 2's `Dataset` too. An asset that names a dbt source's table links the task upstream of that source.
- **OpenLineage files**: OpenLineage events read from a file. They can be run events, or the static job and dataset events [N11].
  - Jobs become pipeline and task nodes.
  - Inputs and outputs become relations by OpenLineage's dataset naming, mapped to dbt relations per platform.
  - The evidence origin is `openlineage`.
  - This is the route for Spark jobs, Flink, and any other tool that has an OpenLineage integration but no reader here.
- **What the review gains**:
  - For a changed source definition, it shows what loads that source.
  - For a changed dlt or Meltano file in the same repository, it shows the dbt models below that file and everything after them. That is a change upstream of dbt, which the MVP lists only as "other changed files".

### 6.8 The export-file route, for tools that live in a service

For a tool in class C:
1. LineagePilot documents a command or query that the user runs with their own credentials. Examples: a Looker content export from its API, a Tableau Metadata API query, a Snowflake `ACCESS_HISTORY` query, the dbt Cloud jobs API, the Fivetran connectors API.
2. The user saves the result as a file.
3. A machine-scoped setting, `lineagePilot.exports.<tool>`, points at the file.

LineagePilot reads the file as untrusted data, with the same caps as any other input. It never holds a credential and never opens a connection. The review states the export's date, so a stale export is visible.

The route is built per tool, by demand, after Phase 9. The first candidate is the Looker content export, which closes the gap left by dashboards saved in the Looker instance (section 6.5).

### 6.9 Considered and not proposed

| Tool | Why not now | What would change that |
|---|---|---|
| SQLMesh | 2% of `dbt-core`'s downloads. Its own plan already classifies breaking changes. A second framework is a second product. | Demand from beta or public users, or SQLMesh projects that consume dbt models. |
| Dataform | Google Cloud only, and the review would need a second artifact model. | Demand from Google Cloud teams. |
| Prefect | `prefect-dbt` has under a fifth of `dagster-dbt`'s downloads, and its definitions are Python only. | Demand. Phase 8's Python reading makes it cheaper. |
| Tableau, Metabase, Sigma, Hex | Their definitions live in the service. | The export-file route (section 6.8). |
| Fivetran, Airbyte | They live in the service, though Terraform files are possible. | An export or Terraform reader, by demand. Also watch what the merged Fivetran and dbt Labs put into the dbt manifest: if connector metadata appears on sources, read it from there. |
| Soda, Great Expectations | Lower review value: a broken check is found when it runs. | Demand. |
| Live connectors (warehouses, Airflow's REST API, BI APIs) | They break differentiator 3 and the no-network promise (D-7). | Decision D-12. |
| Neovim, JetBrains, the CI Action | Not about tools. They stay in the backlog. | No change. |

---

## 7. Architecture changes

The widened graph:

```mermaid
flowchart LR
  subgraph Up["Upstream (Phase 11)"]
    DLT["dlt pipelines"]
    MEL["Meltano"]
    AFA["Airflow 3 assets"]
    OLF["OpenLineage files"]
  end
  subgraph Dbt["dbt (MVP)"]
    SRC["sources"] --> MOD["models"]
    MOD --> EXP["exposures"]
    MOD --> SEM["semantic models · metrics<br/>(Phase 7)"]
  end
  subgraph Run["What runs it"]
    AF["Airflow (MVP)"]
    DG["Dagster (Phase 8)"]
    DBX["Databricks bundles · SDP<br/>(Phase 10)"]
    GHA["GitHub Actions (Phase 10)"]
  end
  subgraph Read["What reads it (Phase 9)"]
    LK["Looker views · explores"]
    PBI["Power BI models · reports"]
    LD["Lightdash charts"]
  end
  Up -- "loads" --> SRC
  Run -- "orchestrates" --> MOD
  MOD -- "read by (consumes)" --> Read
```

### 7.1 Graph model

| Today | Proposed |
|---|---|
| Node kinds `airflow_dag` and `airflow_task` | **Pipeline and task kinds.** `pipeline` and `task` nodes, each with a `tool` (`airflow`, `dagster`, `databricks`, `github_actions`, `dlt`, `meltano`, `openlineage`) and a `subkind` (DAG, job, schedule, asset, workflow, and so on).<br>**A consumer kind.** `consumer` nodes, with a `tool` (`dbt_semantic`, `looker`, `powerbi`, `lightdash`) and a `subkind` (metric, semantic model, saved query, view, explore, dashboard, table, report page, chart).<br>**Consumer columns.** A consumer's columns, such as a LookML dimension or a Power BI column, are `column` nodes under it, so column-level traversal reaches them unchanged. |
| IDs `airflow:<dag>` and `airflow:<dag>.<task>` | **Pipelines and tasks**: `<tool>:<pipeline>` and `<tool>:<pipeline>.<task>`.<br>**Consumers**: `<tool>:` and a qualified name, such as `looker:<model>.<explore>`, `looker:view.<view>` or `powerbi:<semantic model>/<table>`.<br>**Airflow IDs stay exactly as they are**, so saved views and golden files keep working. |
| Edges `depends_on`, `derives`, `materialises`, `orchestrates`, `task_depends_on` | **Keep all of them**, and add:<br>• `loads`: a task to the relation or source it writes;<br>• `consumes`: a consumer, or a consumer's column, to the node or column it reads;<br>• `part_of`: a field to its view, a view to its explore, and an explore to its dashboard; or a table to its model and a model to its report page. |
| Origins `manifest`, `compiled_sql`, `catalog`, `dag_static`, `annotation` | **One origin per reader**: `dagster_defs`, `lookml`, `powerbi_project`, `lightdash`, `databricks_bundle`, `github_workflow`, `dlt_static`, `meltano`, `openlineage`, `export`. |
| Confidence `declared`, `inferred`, `heuristic` | **Keep all three.** Proposed in D-11: add `observed`, for a fact read from a record of a run, such as an OpenLineage run event or an export of query history. Such a fact is neither declared in a definition nor derived by parsing. |

Traversal downstream follows `consumes` and `part_of` into consumers. They are leaves as far as dbt is concerned, because nothing in dbt depends on them. A changed ingestion file maps to its pipeline, and traversal goes through `loads` into the dbt graph. It does so only along data flow: a task that runs a changed model, or runs after one, writes nothing that model made, so what it loads is not reached through it. Upstream, likewise, a source's loader is reached, but not the tasks it waits for or what they run (LP-5d3).

**The files a node's code reads in** (LP-k2yn and LP-7po5, 22 December 2026). A changed file maps to each node whose `file_path`, `patch_path` or `config_paths` it is. A task, a pipeline's dataset, an Airflow DAG or task, and a Dagster definition have in `config_paths` each workspace module that their code's file imports or reads in, and each that those do in turn. That includes a module imported but never read, since Python runs it all the same. So a change to a shared module of helpers, rules, names or commands is a change to the nodes whose code runs it. A module outside the workspace adds nothing. A module that is read in but cannot be parsed is still one of the files. A pipeline's flow, in SQL or Python, in a file other than its dataset's, makes its file one of that dataset's, with the modules that file reads in (LP-8mq). So a file that holds only flows, and defines no dataset, maps to each dataset its flows fill.

#### Mapping note: Dagster (task 8.1)

**Approved on 20 November 2026**, with D-a to D-e as recommended below, after the owner's review and before any reader code ([the plan](implementation_plan_next_phase.md), "How every reader phase runs", step 2). Everything else follows from the code as it is, or from dagster-dbt's own source at the pinned version.

**Versions.**
- **The pin:** dagster 1.13.29 and dagster-dbt 0.29.29, released on 5 November 2026. They were the newest releases that were two weeks old on 20 November 2026.
- **What the pin decides:** the reader reads text and imports neither package, so the pin decides which APIs and defaults it follows. It also decides which version the conformance check runs (task 8.5).
- **Python:** dagster-dbt 0.29 needs Python 3.11 to 3.13. The conformance check therefore runs in a CI job of its own, as `selector_conformance.py` does.
- **Forms the pin lacks:** a form those versions do not have is an unknown that says so, apart from the two loaders of D-c.

**What becomes what.**

| In Dagster | Node | ID | Edges |
|---|---|---|---|
| A **code location**: what a workspace loads, a `Definitions` object or a `dg` project's defs folder | `pipeline`, subkind `code_location` | `dagster:<location>` | None of its own |
| A **dbt asset definition**: an `@dbt_assets` function, or a `DbtProjectComponent` in a `defs.yaml` | `task` in its code location, subkind `dbt_assets` | `dagster:<location>.<definition>` | `orchestrates` each dbt node it materialises: models, seeds and snapshots |
| A **job** that materialises dbt assets: `define_asset_job` | `pipeline`, subkind `job`. It is one link as a whole, as a Cosmos `DbtDag` is | `dagster:<location>/job/<name>` | `orchestrates` each dbt node its selection materialises |
| A **schedule** of such a job, or of a dbt selection: `ScheduleDefinition`, `@schedule`, and `build_schedule_from_dbt_selection`, which also makes the job | `pipeline`, subkind `schedule`. It is one link as a whole | `dagster:<location>/schedule/<name>` | `orchestrates` the same dbt nodes as its job. The job and the cron are in its properties |
| A **non-dbt asset that depends on a dbt asset**: `@asset(deps=…)`, `AssetIn` and `AssetSpec(deps=…)` | `task` in its code location, subkind `asset` (D-b) | `dagster:<location>.<asset key>`, the key's parts joined by `/` | `consumes` each dbt node whose asset key it names |

`<definition>` is the definition's name in Dagster: `@dbt_assets(name=…)`, or else the function's name. For a component it is the component's folder under the defs folder, such as `analytics/dbt`.

**Why IDs nest under the code location, not the job.** One asset definition can be in several jobs. A job can also take part of a definition, through `build_dbt_asset_selection`. A definition is in exactly one code location, though, and the protocol's Pipelines view gives each task one pipeline. So:
- **Definitions and downstream assets** are tasks in their code location.
- **Jobs and schedules** are pipelines that are one link as a whole. Each lists the dbt nodes it runs, so the review names the job and the schedule directly. Today's traversal reaches them through `orchestrates` without change.

**A code location's name** is taken from the first of these that applies:
1. a `dg` project's `pyproject.toml`: `[tool.dg.project] code_location_name`, or else `[project] name`, as dagster-dg-core 1.13.29 does;
2. the `location_name` of the `workspace.yaml` entry that loads the module or file;
3. `[tool.dagster]` in `pyproject.toml`: `code_location_name`, or else `module_name`;
4. otherwise LineagePilot's own fallback (D-d): the module that holds the `Definitions(…)` call, as a dotted path from the workspace.

Some definitions are not loaded by any `Definitions` call or defs folder the reader finds. Such a definition is still read and linked, under a location named after its file, and the reader's summary says so.

**Asset keys.** Keys are not nodes, because each dbt node already is one. A dbt asset definition's task records, in its properties, the key of each dbt node it materialises. Keys match a downstream asset's `deps`, and a job's `AssetSelection.keys`, to dbt nodes.

The key comes from the manifest, by dagster-dbt 0.29.29's default rule (`default_asset_key_fn`):
- `meta.dagster.asset_key`, from the node's `config.meta` or `meta`, when it is set;
- otherwise, for a source, `[source_name, name]`;
- for a versioned model, `[alias]`;
- for any other node, `[config.schema, name]` when its config sets a schema, or else `[name]`.

What can override the key:
- **Read:** a component's `translation` whose `key` is a template that uses only literal text and `{{ node.<field> }}` placeholders. Since LP-8yt (22 December 2026), such a template, a `group_name`'s too, may choose its text with `{% if %}`, `{% elif %}` and `{% else %}` that are not nested. Each test compares one field of the node with `==` or `!=` to a string, as Jinja compares: a field that is not a string equals no string.
- **Not read:** a `dagster_dbt_translator=` argument that is anything but `DagsterDbtTranslator()` itself, and any other template. These are the new unknown `custom_translator`.

A custom translator loses only matching by key. The definition's `orchestrates` edges still stand, because its select says which nodes it runs. A downstream asset or a job that names that definition's keys gets an unknown at its own line.

A dbt node's asset group, which `AssetSelection.groups` uses, is dagster-dbt's default too: `meta.dagster.group`, or else the dbt group.

**Selections.**
- **A definition's own selection:** its `select`, `exclude` and `selector` go through the shared selector engine, which `selector_conformance.py` checks against `dbt ls`. The defaults are dagster-dbt's: `fqn:*`, with no exclude and no selector.
- **A decorator of the workspace's own over `build_dbt_specs`** (LP-9kf, 20 December 2026): a function that runs dbt, under a decorator whose call returns `multi_asset(specs=…)` of dagster-dbt's `build_dbt_specs(manifest=…, select=…, exclude=…, selector=…, translator=…, project=…)`, is a dbt asset definition with that selection, named by the multi_asset's `name`. The decorator's call is followed with its arguments, and `DBT_DEFAULT_SELECT`, `DBT_DEFAULT_EXCLUDE` and `DBT_DEFAULT_SELECTOR` are their values. Specs changed one by one with `merge_attributes` or `replace_attributes` stay the same specs only when what changes is `deps`, `tags`, `metadata`, `owners`, `kinds` or `description`; any other change, or a filter, leaves the decorator unread (`wrapper`, below).
- **The dbt project** comes from one of these:
  - `DbtProject(project_dir=…)`;
  - the manifest path passed as `manifest=`;
  - the component's `project`, resolved from the component's folder, with `{{ project_root }}` as the `dg` project's root.

  A path that matches no project is `no_project`. A remote project, the component's git form, is `remote_manifest`.
- **A job's `selection`** is read within the bounded subset of task 8.6:
  - `AssetSelection.keys`, `.groups` and `.assets`;
  - `build_dbt_asset_selection`;
  - `.upstream()` and `.downstream()`;
  - `|`, `&` and `-`.
- **Selection strings (D-e):** read selection strings in Dagster's selection syntax as well, limited to `key:` and `group:` with `+`, `and`, `or` and `not`. Anything else is `not_literal`.

**Origin and confidence.** Every edge and unknown has the origin `dagster_defs` (above). Confidence follows the DAG scan's rules:
- a literal selection resolved against the manifest is `inferred`;
- a path matched by its tail is `heuristic`;
- an annotation in `lineage.yml` with `tool: dagster` is `declared`.

**Unknowns** appear at the line that caused them, and each one can be answered in `lineage.yml`:

| Pattern | Category |
|---|---|
| A custom translator, or a key template the reader cannot fill | `custom_translator` (new): "Asset keys come from code that runs only when Dagster loads the definitions." |
| Asset keys or a selection computed at run time | `not_literal` |
| `@multi_asset` with computed specs, and definitions built by a factory or a loop over anything but a literal list (one over a literal list is run pass by pass, LP-nle4) | `loop_or_factory` |
| Definitions loaded from a module outside the workspace | `call_not_followed` |
| Dagster Pipes, and an op or asset that runs dbt from its own code | `python_dbt_call` |
| A job whose only dbt is an asset that runs dbt from its own code, and its schedule | `python_dbt_call` at the job's line, naming the asset (LP-3d5); a job that also selects dbt assets says it may run more |
| A component whose `type` is a class of the workspace's own | `wrapper` (LP-3d5): a dbt asset definition that cannot be read if its module names `DbtProjectComponent`; otherwise an unknown about its assets, when the project has dbt asset definitions |
| A selector that needs state from a run | `unsupported_selector` |
| A Python file that cannot be parsed, or a `defs.yaml` or `workspace.yaml` that is not YAML | `syntax_error`, about the whole file, at the line the parser names (LP-26n, 20 December 2026) |
| A file over 2 MB, or past the scan's 64 MB; an alias bomb or YAML nested too deep; the evaluator's step budget or depth | `limit`, about the whole file (LP-26n) |

Only `custom_translator` is new. An unknown about a whole file is named `dagster:` and its path, as Airflow's is, and listed in every review. `lineage.yml` answers it by its file, or its file and line. Until LP-26n, these were problems in the summary that no review showed. A file too large to tell whether it is Dagster's is `limit` only when the workspace has Dagster files, and otherwise is still a problem. More than 5,000 files, and the files past what discovery checks, are problems too, as Airflow's are. The shared categories' one-line explanations were written for Airflow, and they get wording that names no Airflow operator (task 8.8).

**Not read:** sensors, automation conditions and asset checks; and non-dbt assets upstream of dbt, which are Phase 11's.

**What changes outside the reader.**
- **New values:** `Origin.DAGSTER_DEFS` and `UnknownCategory.CUSTOM_TRANSLATOR`, in the core and the protocol. If the model's fingerprint changes, `SNAPSHOT_FORMAT` goes to 5; `tests/test_snapshot_format.py` says whether it does.
- **`consumes` from a task (D-b):**
  - the Consumers view keeps to consumer nodes; today it lists anything with a `consumes` edge;
  - the Pipelines view counts a task's `consumes` edges, so a downstream asset is listed under its code location.
- **Wiring the reader in:**
  - `lineagePilot.dagster.paths` (task 8.2). Narrowed to a package folder, the `pyproject.toml`, `workspace.yaml` and `dagster_cloud.yaml` in the folders above it are read too, and watched: the ten nearest and the workspace's own (LP-ms8, 20 December 2026). That happens only when the folders hold Dagster files, so a setting that finds nothing still says where it looked;
  - `DagsterReader` in `readers/registry.py`;
  - Dagster's words for CodeLens, in `readers/tools.py`.
- **The annotation file** already accepts `tool: dagster` for pipelines.

**Decisions, approved on 20 November 2026 as recommended.**
- **D-a: the IDs above.** Code locations, with definitions and downstream assets as tasks in them. Jobs and schedules as pipelines that are one link as a whole.
- **D-b: what a downstream non-dbt asset is.** Recommended, and approved: a task with `consumes` edges. The alternative was a consumer node. As consumers, these assets would appear in the Consumers section and view, away from the Dagster rows the design asks for (§6.4). Their IDs would also share the `dagster:` namespace that `lineage.yml` keeps for pipelines.
- **D-c: `load_assets_from_dbt_project` and `load_assets_from_dbt_manifest`.** dagster-dbt 0.29.29 no longer exports them. Recommended, and approved: read them as dbt asset definitions, a small cost, because their `project_dir` or `manifest`, `select`, `exclude` and `key_prefix` are literal arguments. The alternative was an unknown that names the version.
- **D-d: the fallback name for a code location**, when nothing names it: the module that holds the `Definitions(…)` call, as a dotted path from the workspace, as proposed above.
- **D-e: which of Dagster's selection strings are read:** `key:` and `group:`, with `+`, `and`, `or` and `not`, as proposed above.

Grouping the review's Dagster rows by code location and job is task 8.9's choice, not this note's.

#### Mapping note: Looker, Lightdash and Power BI (Phase 9)

**Approved on 26 November 2026**, with D-f to D-m as recommended below, after the owner's review and before any reader code ([the plan](implementation_plan_next_phase.md), "How every reader phase runs", step 2). Q2 was answered on 26 November 2026: Power BI stays in Phase 9, last (section 13). Everything else follows from the code as it is, or from each tool's own documentation and source at the pinned version.

**What the three readers share.**
- **Consumers, as the semantic layer's are.** Every BI object the readers find is a `consumer` node, with the tool `looker`, `lightdash` or `powerbi` and a subkind.
- **Fields are columns.** A view's or a table's fields are `column` nodes under it, as a semantic model's dimensions are (task 7.8). So a renamed dbt column reaches the fields that read it, and a change to another column of the same model does not.
- **What a field reads.** A field `consumes` each dbt column its SQL or expression reads. A field built on another field consumes that field. The consumer also `consumes` the dbt node, at node level, so traversal by model sees it. `graph.consumer_lineage` says how completely each consumer's reads are known.
- **What reads fields, reads them by name.** A LookML dashboard, a Lightdash chart and a Power BI report page each `consume` the fields they use. They are not `part_of` the explore or the model. Impact treats whatever reads a consumer that a column reached as reading all of it (`analysis/impact.py`). Through `part_of`, a dashboard would be reached by any change to any field of its explore.
- **What `part_of` joins:** a view to each explore that joins it, a Power BI table to its semantic model, and a Lightdash chart to each dashboard it is on. Each is what the bigger thing exposes as a whole. This departs from §7.1's example "an explore to its dashboard" (D-f).
- **Matching a table name to dbt** is `References.table`, as for SQL operators and declared consumers:
  - a full name is `inferred`;
  - a partial name is `heuristic`, and counts only when exactly one relation ends with it;
  - a name that matches no relation reads nothing from dbt. It is left out, and the summary counts it: a consumer that reads nothing of the project is not a node, and the reader's summary counts it as `unlinked`, a new field of protocol 2's `ReaderSummary` (task 9.3);
  - a partial name that several relations end with is an unknown (D-m). Today such a name is dropped silently. The unknown names those relations, and impact lists it when it reaches any of them (task 9.3).
- **SQL** goes through sqlglot, as compiled SQL does:
  - a Power BI native query is parsed in its connector's dialect (`Snowflake.Databases` is `snowflake`, `Databricks.Catalogs` is `databricks`, `GoogleBigQuery.Database` is `bigquery`, `Sql.Database` is `tsql`);
  - LookML and Lightdash SQL is parsed in the dialect of the manifest's `metadata.adapter_type`. For Looker, `lineagePilot.looker.sqlDialect` can override it, since the Looker connection's dialect is not in the files.
- **Origins** are `lookml`, `lightdash` and `powerbi_project` (§7.1). Confidence:
  - a field whose file names its column outright is `declared`: a Power BI `sourceColumn`, a Lightdash metric on its own column;
  - one read by parsing SQL, DAX or `${…}` references is `inferred`;
  - a link through a partial table name, or through a literal Power Query parameter (D-l), is `heuristic`.
- **IDs** put the kind first, so no name can make two IDs the same: an explore is `looker:explore.<model>.<explore>`, where §7.1's example was `looker:<model>.<explore>`. A name in an ID is written as the tool writes it, with `%`, `#` and `/` percent-encoded (`%25`, `%23`, `%2F`). A column ID splits at its first `#`, and a Power BI table can have one in its name. A node's name is the name the tool shows: a page's display name, not its folder.
- **Annotations.** An entry in `lineage.yml`'s `consumers` whose ID is a reader's node takes that node's place, and answers its unknowns, as a declared Dagster task does (task 8.8). `acknowledged` answers an unknown by file and line.
- **The boundary.** What lives only in the tool's service cannot be seen offline. Each tool's part of the review says so in one line, whenever it has rows:
  - Looker: Looks, and dashboards saved in the instance;
  - Lightdash: charts and dashboards not downloaded with `lightdash download`;
  - Power BI: reports in the service built on the model, and models published from `.pbix` files.
- **Not read**, for any of the three: access rules (Looker's `access_filter` and `access_grant`, Power BI's roles, Lightdash's `required_attributes`), aggregate tables, caching and refresh schedules, and translations.

**Discovery and settings** (the reader contract, §7.2). Each setting defaults to `.`, the whole workspace, is resource-scoped, and is bounded to 50 folders of up to 200 characters, as `lineagePilot.dagster.paths` is. The CLI's `review` and `impact` take `--looker-path` and `--no-looker`, and the same for `lightdash` and `powerbi`.

| Reader | Setting | Files |
|---|---|---|
| Looker | `lineagePilot.looker.paths`, and `lineagePilot.looker.sqlDialect` | `*.lkml` (views, models, explores, refinements, `manifest.lkml`) and `*.dashboard.lookml` |
| Lightdash | `lineagePilot.lightdash.paths` | `.yml` files in a `charts/` or `dashboards/` folder, the rule `lightdash upload` uses, but not `*.space.yml` or `*.language.map.yml`; and in a subfolder of one, by their `contentType` (LP-jx5). Its tables, dimensions and metrics come from the manifest's `meta`, not from files |
| Power BI | `lineagePilot.powerbi.paths` | `*.pbip`; `*.SemanticModel/`, as TMDL (`definition/`) or `model.bim` (D-j); `*.Report/`, as PBIR (`definition/`) or the legacy `report.json`. A `*.pbix` is found, to be reported, and is never read |

##### Looker

**Versions.**
- **LookML** has no version number, and Looker changes it every month. The reader follows Looker's LookML reference as published on 26 November 2026. Parameters it does not read are ignored; the ones it reads are below.
- **The parser** was task 9.1's decision: `lkml` or a bounded parser of LineagePilot's own. **Decided by the owner on 27 November 2026: LineagePilot's own** (`readers/looker/lookml.py`), with `lkml` as its reference in CI, not shipped.
  - **`lkml` 1.3.7** was released on 31 January 2025, the latest since. It is MIT-licensed, a wheel with no dependencies, about 2,200 lines, and its syntax tree keeps each key's line. It parses by recursive descent with backtracking.
  - **What 9.1 measured on it** (Python 3.10 and 3.13, macOS):
    - **A hang.** A lone `;` where a token starts, such as a stray `;` line or `sql: x ;;;`, makes its lexer loop forever. This is its issue #91, open since March 2024, and unfixed in 1.3.7. Nothing has been pushed upstream since January 2025.
    - **Silent cuts.** It stops at a `}` that closes nothing and drops whatever follows, without an error. A NUL character ends the text the same way: with one at the start, a file reads as empty.
    - **CRLF.** A file with CRLF or CR line endings does not parse: the CR becomes part of a literal.
    - **Depth and backtracking.** Backtracking cannot re-parse a block, since a failed block raises. So parsing is linear, as a scaling test and a random search confirmed. It raises `RecursionError` at 248 levels.
    - **Cost.** 2 MB of realistic views took 1.5 s and 149 MB on 3.13, and 2.5 s and 220 MB on 3.10. Its slowest 2 MB input took 8.7 s and 636 MB on 3.10, and pairs 240 blocks deep took 17 s on 3.13, from a debug message it builds for every pair.
    - **The bundler** would reject its wheel: its `WHEEL` file lists `py2-none-any` on a line of its own, which `PURE_TAG` does not accept.
  - **Shipping it** would have meant patching its lexer, normalising line endings, rejecting NUL, checking that it read to the end, capping depth before it runs, and widening the bundler's check. **The parser of LineagePilot's own**:
    - reads lkml's grammar with a regular-expression tokenizer and an explicit stack, never recursion;
    - has three caps: 2 MB of text (`MAX_TEXT`), 50 levels of blocks (`MAX_DEPTH`), and 200,000 characters in one value (`MAX_VALUE`). A cap reached is a `LookMLError` with `limit` set, and so the unknown category `limit`;
    - makes every other fault a `LookMLError` at the line that causes it: a lone `;`, a `}` that closes nothing, NUL, an unclosed string, block or list, and SQL with no `;;`. Which category a syntax error takes is 9.2's to settle, when parser errors become unknowns;
    - reads CRLF and CR as LF, skips a byte order mark, allows whitespace before an expression key's colon, and keeps a key that appears twice in a block twice, in order;
    - gives each value the line of its first character, so the line of a Liquid tag inside SQL can be worked out;
    - on the same inputs (`scripts/lookml_budget.py`): 0.23 s and 26 MB for the realistic views on 3.13, and 1.26 s and 85 MB for its slowest 2 MB input on 3.10.
  - **Conformance:** `scripts/lookml_conformance.py` runs both parsers in CI on the fixture files (`tests/fixtures/looker/lookml/`) and on 3,000 valid documents generated from a fixed seed. All 3,008 give the same tree, compared on kind, key, name, value and key line. The offline test holds the parser to lkml's recorded trees.

**What becomes what.**

| In Looker | Node | ID | Edges |
|---|---|---|---|
| A **view**, after `include:`, `extends:` and refinements (`view: +name`) are applied | `consumer`, subkind `view` | `looker:view.<view>` | `consumes` the dbt nodes its `sql_table_name` or `derived_table` reads |
| A view's **field**: a dimension, dimension group, measure, filter or parameter | `column` of its view | `looker:view.<view>#<field>` | `consumes` each dbt column its `sql:` reads, through `${TABLE}.<column>` or a bare column, and each field it names as `${field}` or `${view.field}` |
| An **explore**, in a model file or an `.explore.lkml` | `consumer`, subkind `explore` | `looker:explore.<model>.<explore>`, the model being its file's name | Its base view (`from:` or `view_name:`, else its own name) and each joined view are `part_of` it. The base view's fields are named by its `view_name:` where it has one, and by the explore's own name (LP-v8n) |
| A **LookML dashboard** | `consumer`, subkind `dashboard` | `looker:dashboard.<dashboard>` | `consumes` each field its elements use: their fields, dimensions, measures, pivots, sorts, and the fields their filters listen to |

- **A dimension group** is one column, named after the group. Its timeframes, such as `created_date`, are matched to it wherever they are named.
- **A view's table:**
  - `sql_table_name`, with `@{constants}` filled in;
  - else `derived_table: sql:`, through sqlglot. A field's `${TABLE}.<column>` then names an output column of that SQL, which sqlglot traces to the dbt columns it comes from. `${other_view.SQL_TABLE_NAME}` is that view's table, and a column from it is read through that view's own table: the explore field a native derived table's column names, a dbt column, or what another derived table's SQL traces it to (LP-vyq). A loop of views, or a table that is not known, leaves the field reading its own view's tables whole;
  - persistent derived tables are read as the SQL they persist.
- **A native derived table** (`derived_table: explore_source:`): each of its columns consumes the explore field it names (`column: x { field: view.field }`) (D-g).
- **As built (task 9.3).** `readers/looker/tables.py` reads each view's table in the child process, as names; the linker matches them with `References`. The owner decided four questions on 28 November 2026, each as recommended:
  - **Every view is a node**, in a model or not, with the models it is in. A project that holds only views, its models in another repository, still shows what reads dbt. A view with `extension: required` is never a node: the views that extend it carry its table.
  - **A view with neither `sql_table_name` nor `derived_table` reads the table named like it**, as Looker's reference says it does. That is always a partial name, so it is `heuristic`, and counts only when exactly one relation ends with it.
  - **An unknown about a view's table that cannot be known is in every review**, as Airflow's and Dagster's are, since such a view might read whatever changed. So is one about a whole file: a syntax error, a file over a cap, an include not followed. One about a partial name several relations end with (D-m) is listed when impact reaches any of them. The reader says so through `graph.unknown_scope`, which impact reads.
  - **Liquid that stands for whole leading parts of a `sql_table_name`**, as in `{{ _user_attributes['schema'] }}.orders`, stays an unknown, and the literal rest is matched as a partial name. So a view that chooses its schema per user is linked, and its unknown is listed with it. The same holds where Liquid is only some of a leading part, as in `{{ db }}.{{ dataset }}_ARTIFACTS."MODEL_DAGS_DIM"`, and in a derived table's SQL where all its Liquid is in its tables' leading parts, as in `FROM {{ db }}.metadata_vw`: each such table is a partial name, and its columns are traced (LP-idv, 20 December 2026). Liquid anywhere else in a derived table's SQL, or in a table's own name, leaves the view's table unknown.

  Also as built:
  - **One node per view name.** A view that two models refine differently reads what either does, each edge at the line that gives it.
  - **A view reads views:** through `${view.SQL_TABLE_NAME}`, in `sql_table_name` or a derived table's SQL, and, for a native derived table, the views of its explore whose fields its columns name, through the explore's `from:`, `view_name:` and joins. A column with no `field:` names the explore's own field of that name, as Looker's reference says. A view in no model is read against every model's explore of that name. These are `consumes` edges between the two views, `inferred`; which fields each column reads is task 9.4's.
  - **A view that reads nothing from dbt**, of its own or through other views, and has nothing that cannot be known, is not a node; the summary counts it (`unlinked`), and the review says how many.
  - **The CTEs** of a derived table's SQL are not tables it reads. A `${…}` that names a table and is not another view's `SQL_TABLE_NAME` is `not_literal`; one anywhere else is set aside.
  - **The dialect** is `lineagePilot.looker.sqlDialect`, a resource-scoped choice of the sqlglot dialects that are databases, else the manifest's `metadata.adapter_type`, read from the manifest's metadata without decoding the rest of the file, as dbt writes it first or, sorted, after the macros. A name that is no dialect is a problem in the summary, and the adapter's is used. The CLI takes `--looker-sql-dialect`. A reader may now take settings other than its paths: it names them in `settings`, and the server sends those the client gave (§7.2).
  - **SQL read in one scan** is capped at 16 MB (`MAX_SQL_TOTAL`): sqlglot reads about 0.7 MB a second, and the child process has 120 seconds. Past it, each view's SQL is `limit`.
- **As built (task 9.4).** In the child process, `readers/looker/fields.py` reads what each field's SQL names, `tables.py` traces each derived table's columns, and `dashboards.py` reads the dashboards; `link_content.py` links them. The owner decided one question on 29 November 2026, as recommended:
  - **A field whose SQL cannot be read reads its view's tables whole**, and only that field does: Liquid, a subquery, a column qualified by another table's alias, a derived-table column that cannot be traced. So a change to any column of those tables reaches that field and what uses it, and not the view's other fields, or the dashboards that use only those. Impact reaches a consumer's column that `consumes` a whole node when any column of that node changes (`analysis/impact.py`). The field's unknown is still listed.

  Also as built:
  - **Fields** are columns of their view, with their kind (`semantic_type`) and type. A field reads columns of its view's table through `${TABLE}.<column>`, a bare column, or one qualified by the view's own name, Looker's alias for its table; and the fields it names, `${field}` and `${view.field}`, where a join's alias names the view it joins. A measure's `filters` name fields too, in the list form or the older block form, `filters: { field: status value: "done" }` (LP-ngp, 20 December 2026). `sql`, `sql_start`, `sql_end`, `sql_latitude`, `sql_longitude` and `sql_distinct_key` are read, and a `case:` dimension's `when:` conditions, each one's `sql` (LP-qezc, 20 December 2026). A field with no SQL reads the column named like it, as Looker's reference says, except a parameter, a filter, `type: count` and a `case:` dimension. A field that is one reference is read without sqlglot.
  - **Confidence:** a field's read of a dbt column is as sure as the view's table: `inferred` for a full name, `heuristic` for a partial one.
  - **Derived tables:** each output column is traced as compiled SQL is, but without a catalog: through CTEs and subqueries, when the SQL says which table a column is from or reads one table. `SELECT *` from one table passes that table's columns on by name. An unqualified column over two tables, a `UNION`, or another view's `SQL_TABLE_NAME` is not traced.
    - Without a catalog, sqlglot's lineage stops at a CTE or subquery that selects `*` under one that selects `*` beside its own columns, as `SELECT *, ROW_NUMBER() OVER (…) AS rn` does. A column it leaves is traced on the query as written: to the select's column of that name, or else through its one `*` to its one source, by name. A CTE's name means the nearest `WITH` that defines it, and a CTE sees only those before it unless the `WITH` is `RECURSIVE`. A `*` with `EXCLUDE`, `REPLACE`, `RENAME` or `ILIKE`, a column list (`WITH v (x, y) AS`), two stars, a `*` over two sources, a scalar subquery, `LATERAL`, `PIVOT` and a table function leave the column untraced. A lineage leaf that passes on a `*` or a query is untraced too, where it was read as a constant (LP-f9r, 22 December 2026). At most 8 MB of SQL is traced in one scan (`MAX_TRACED_TOTAL`); past it, fields read their tables whole.
  - **Native derived tables (D-g):** a field's `${TABLE}.<column>` reads the explore field that the column names, and a `derived_column` reads the fields of the columns its SQL names.
  - **`graph.consumer_lineage`** holds each view's and each dashboard's status: `resolved`; `partial` when a dbt column or a field it names is not found, each an unknown at the field; `unknown` for a view whose table is not known, and a dashboard that reads what the reader cannot see.
  - **Explores** in a model are nodes when any of their views is: the base view and each joined view are `part_of` the explore, `declared`. A join or base view the reader did not find is `not_literal`. An explore's own `sql_table_name` is one more table of its base view.
  - **LookML dashboards** are nodes when they read a view of the graph: they consume each field their elements, merged queries and filters name, and each of those views at node level. `extends` is followed. One that reads what the reader cannot see, such as an explore no model has, is `unknown`, and its unknowns are in every review, as a view's are whose table cannot be known. A dashboard of other tables is counted as `unlinked`. Dashboard YAML is capped at 32 MB a scan.
  - **Declared consumers:** an entry of `lineage.yml`'s `consumers` with a Looker ID is the Looker reader's, not linked with the others (`declared.annotate`, since LP-zng in the server's or the CLI's own process; `declared.owned()`: since LP-pd4, every reader of consumers in the registry). It takes that node's place, adding what it says the node reads and answering the reader's unknowns about it, or is made if the reader found none.
  - **The boundary:** Looker's part of the review says "Looks and dashboards saved in the Looker instance are not in the files, so they are not listed." whenever it has rows, in the Markdown and on the review page (`readers/tools.py` and `extension/src/kinds.ts`).
- **Includes** are resolved from the LookML project's root: the folder that holds `manifest.lkml`, or else the workspace folder. Wildcards match only inside the workspace. A path that leaves the workspace is never followed (design §10).
  - As Looker's reference has them (task 9.2): `/PATH` starts at the project's root, and `PATH`, `./PATH` and `../PATH` at the including file's folder. `.lkml` and `.lookml` may be left off a name. `*` matches within one name, and `**` matches any number of folders, including none. Matching is case-sensitive.
  - Only files the reader found are matched (`lineagePilot.looker.paths`), and only in the project the path names. A path that climbs out of its project is not followed. A path with no wildcard that matches nothing is `not_literal`, as Looker warns about it; a wildcard that matches nothing is not.
- **Scopes** (task 9.2): a model has the files it includes, and the files they include, in order. A file's own includes come before it, and a file is taken once, where it is first included. Refinements are applied in that order, so one view can be refined differently in two models.
  - So each model is read on its own. A view is read as each model that includes it sees it, and the reader lists each distinct result once, with the models it is in.
  - A file no other file includes is read the same way, as a scope of its own, so a view that no model includes is still read, in no model. This happens, for example, in a Looker Block that ships no model. Such a view is a node (task 9.3, the owner's decision of 28 November 2026).
- **Extends and refinements**, as Looker's reference orders them, each step winning over the ones before it:
  1. what the object extends;
  2. what its refinements extend, appended to that list;
  3. the object itself;
  4. its refinements.

  What is extended is the object as resolved in the same scope, without its `extension`, `final` or `extends`. Merging is by name, parameter by parameter. The additive parameters, such as a field's `link` or an explore's `join`, keep both. `EXTENDED*` in a list and `${EXTENDED}` in `sql:` put the earlier value in their place. A chain of more than 50 extends is `limit`.
- **Imported projects:** an include from a `local_dependency` project in the workspace is followed. That project is the one whose `manifest.lkml` gives the same `project_name`. A `remote_dependency` is `remote_manifest`. A project the manifest does not import, or one it imports that is not in the workspace, is `not_literal`.
- **Constants:** `@{name}` is filled in from `manifest.lkml`'s `constant:`, where its value is literal, as Looker's reference describes:
  - a constant is available only to its own project's files, and may use the project's other constants;
  - a project that imports another sets one of its constants with `override_constant`, where the constant's `export` allows it;
  - `export: override_required` with no value set is `not_literal`;
  - a value grown past 200,000 characters through the constants it uses is `limit`.
- **Liquid**, `{% %}` and `{{ }}`, is an unknown at its line, under a new category, `liquid` (D-h). The exception is a templated filter (`{% condition %}…{% endcondition %}`, `{% date_start %}`, `{% date_end %}`). It only filters rows, so the reader sets it aside and reads the SQL around it.
  - **As built (task 9.2):** a condition is read as `1=1`, and so is `{% incrementcondition %}…{% endincrementcondition %}`, which filters an incremental derived table's rows the same way.
  - A date is read as `NULL`. Written against a name, as in `events_{% date_start f %}`, it chooses a table, and is Liquid like any other tag.
  - Liquid that comes from a constant is at the line that uses the constant.
  - A view with `extension: required` is not used on its own, so its values give no unknowns of its own; the views that extend it report them.
- **Not read:** `sql_trigger_value`, `datagroup`, `test:`, `aggregate_table`, `access_grant` and localization.

**Unknowns**, each at the line that causes it:

| Pattern | Category |
|---|---|
| Liquid that is not a templated filter | `liquid` (new): "Looker fills in this template when it runs a query." |
| A constant that is not literal, or is defined nowhere in the workspace | `not_literal` |
| An include from a remote project | `remote_manifest` |
| An include from a project that is not imported, or not in the workspace; one that leaves its project; a path with no wildcard that matches no file | `not_literal` (task 9.2) |
| An `extends:`, join, `from:` or `${view.field}` that names something the reader cannot find; an `extends` that comes back to itself; a refinement of an object its scope does not define; an object defined twice in one scope | `not_literal` |
| Derived-table SQL sqlglot cannot parse, or that is not a query; a `sql_table_name` that is not one table's name | `sql` |
| A partial table name that several relations end with | `not_literal` (D-m) |
| A table named by a `${…}` that is not another view's `SQL_TABLE_NAME`; a `${view.SQL_TABLE_NAME}` of a view the reader did not find; an `explore_source` whose explore no model of the view has, or a column whose view the explore does not join; a view with both `sql_table_name` and `derived_table`, which Looker rejects; a derived table with neither `sql` nor `explore_source` (`sql_create` and `create_process` are not read); an empty `sql_table_name` | `not_literal` (task 9.3) |
| A file the parser cannot read | `syntax_error` (new, the owner's decision of 27 November 2026): "The file cannot be parsed, so the tool cannot load it either." |
| A field's SQL that sqlglot cannot parse, or that has a subquery | `sql` (task 9.4) |
| A field's column qualified by another table's alias; a field, view or dbt column a field names that the reader cannot find; a derived table's column that cannot be traced; a dashboard element's explore that no model has, or a view its explore does not have; an element that names fields but no explore; a dashboard `extends` that cannot be followed | `not_literal` (task 9.4) |
| A dashboard file that is not YAML, or not a list of dashboards | `syntax_error` (task 9.4) |
| A file over a cap; a parser cap reached (nesting, a value's length); over 64 MB of LookML in all; a chain of more than 50 extends; over 16 MB of SQL in one scan; over 32 MB of dashboards | `limit` |

##### Lightdash

**Versions.** The pin is Lightdash 3.240.3, released on 12 November 2026, the newest release that was two weeks old on 26 November 2026. The reader follows Lightdash's dbt translation, and its charts-as-code files, at that tag. Their `version` is 1 there (`currentVersion` in `packages/common/src/types/contentAsCode/core.ts`). A file with another version is an unknown, under the new category `format_version`.

**Which dbt models are Lightdash tables.** Lightdash makes every dbt model a table, unless the project's settings in Lightdash limit them, and those settings are not in the files. So, by D-i, a model is a Lightdash table only when the files show Lightdash reading it:
- its `meta` or `config.meta` sets a Lightdash key, at model or column level: `metrics`, `dimension`, `additional_dimensions` or `joins`;
- or a downloaded chart uses it.

**What becomes what.**

| In Lightdash | Node | ID | Edges |
|---|---|---|---|
| A **table**: a dbt model, by D-i | `consumer`, subkind `table` | `lightdash:table.<model>` | `consumes` the model, and each model it joins (`meta.joins`), with the columns of its `sql_on` |
| A **metric** (`metrics`, on the model or a column) or a **custom dimension** (`additional_dimensions`, or a dimension whose `sql` is not its own column) | `column` of its table | `lightdash:table.<model>#<field>` | `consumes` each column its `sql` reads: `${column}`, `${TABLE}.column`, `${table.column}` of a joined table. A metric on a column with no `sql` reads that column (`declared`) |
| A **chart**, downloaded | `consumer`, subkind `chart` | `lightdash:chart.<slug>` | `consumes` each field it uses: its dimensions, metrics, filters and sorts, its custom metrics' base dimensions, and the fields its table calculations name. A plain dimension is the model's column itself. A metric or a custom dimension is the table's column |
| A **dashboard**, downloaded | `consumer`, subkind `dashboard` | `lightdash:dashboard.<slug>` | Each chart on it is `part_of` it. A chart that belongs to the dashboard (`dashboardSlug`) is also on it |

- **Field IDs** in a chart are `<table>_<field>`, as Lightdash forms them. The table is the explore's own or a join's alias. The reader splits an ID at the longest table name the explore has.
- **Evidence:** tables, metrics and dimensions are read from the manifest. The location is the YAML file the manifest names (`patch_path`), at the entry's line when the reader finds it there. A chart's location is its file, at the field's line.
- **SQL charts** (`sql:` in place of `metricQuery`) are an unknown (`sql`) in this phase. So are virtual views.
- **A chart or dashboard file that cannot be parsed** is `syntax_error`, as a LookML file is (task 9.2).
- **As built (task 9.5).** Checked against Lightdash's source at the tag 3.240.3, whose files match the reader's copy. `readers/lightdash/`: `discovery` and `content` read the files in the child process; `tables` reads the dbt graph's `meta` in the linker, since the graph already holds it; `link` links them.
  - **Files:** as `lightdash upload` finds them: a `.yml` file in a `charts/` or `dashboards/` folder, but not `*.space.yml` or `*.language.map.yml`. A `.yaml` file there is recognised but never uploaded, so it is not read. Upload also reads any other `.yml` file under the folder it is given, as a chart or a dashboard by its `contentType` (`readLooseCodeFiles`). The reader does not know that folder, so it reads such a file only below a `charts/` or `dashboards/` folder, as content kept by space is (LP-jx5, 20 December 2026). Virtual views' files, in `virtual-views/`, are listed for their slugs. A file whose `version` is not 1 is `format_version`, a new category, and is not read. Lightdash's own `upload` does not check the version; its `lint` does.
  - **Tables:** dbt models and seeds, not ephemeral, named as their node, or `<package>__<name>` when two packages share a name, the latest version winning. `meta` and `config.meta` are merged, the latter winning; for columns the dbt parser now merges them too.
  - **Dimensions:** every column the graph lists, by its key, the column's name, and its name, `meta.dimension.name` or that. A field ID uses the name and a `${…}` reference the key, as in Lightdash. A dimension's SQL is `meta.dimension.sql` or `${TABLE}.<column>`, and one with SQL of its own is custom. Date and timestamp dimensions, by `meta.dimension.type` or the catalog's type, have intervals named `<column>_<interval>`: Lightdash's defaults, or `time_intervals`, which `OFF` or `false` turns off. A column of no known type, with neither, may be a timestamp the warehouse types: a name that is no field of the table, but would be such a column's interval, is read as the column, `heuristic` (LP-kpl). A chart's field ID is split at a real field before a guess. Additional dimensions, under a column or on the model, are custom.
  - **Metrics:** a column's, whose SQL defaults to its dimension's, and the model's, which need `sql`. A metric of a column wins over a model's of the same name, and one named like a dimension is dropped, as Lightdash does. A metric's `filters` read the dimensions they name.
  - **References:** `${TABLE}.<column>`, a bare column and one qualified by the table's own name read the model's column. `${field}` names the table's own dimension or metric, and `${table.field}` a joined table's, by its alias or its name. SQL that cannot be read, such as a subquery or another table's alias, is an unknown, and the field reads its explore's models whole, as a Looker field does. `${lightdash.*}` and `${ld.*}` are parameters and user attributes, not fields. Lightdash puts each in the SQL as a quoted string, so each is read as one, and names no column either (LP-l76, 20 December 2026).
  - **Explores:** each table's own, with its joins, and each key of its `meta.explores`, with joins of its own.
  - **Charts** read their `metricQuery`'s dimensions, metrics, sorts and filters, at any depth of their groups, and their pivot's columns. Their custom metrics read their SQL and `baseDimensionName`, and their custom dimensions a bin's `dimensionId` or their SQL. Their table calculations' `${table.field}` names are read too, and the calculations' own names, which sorts and filters may use, are not fields. Merged results' queries are read on their own explores, and a merged query's explore is a model a chart uses, by D-i.
  - **Dashboards** have the charts of their `saved_chart` tiles and the charts that name them in `dashboardSlug`, each `part_of` them. They consume the fields their filters target, each in its `tableName`, a table's name or a join's alias.
  - **The joins a query adds** (LP-l40e, 22 December 2026). Lightdash 3.240.3 joins the tables a query's fields name, including through `${table.field}` in their SQL and in what that names, and a dimension filter's. It then joins the tables whose join `sql_on` names one of those, transitively, and every join marked `always: true` (`getJoinsSQL` and `getJoinedTables`). A chart, a merged query and a dashboard filter, in each of its charts' explores that has the filter's table, read the models of the joins added, `inferred`, with the explore's file as evidence. The `${...}` names are found by Lightdash's pattern, without parsing.
  - **What filters every query** (LP-aamy, 22 December 2026). `getJoinsSQL` also joins, in every query of an explore, the tables that the base table's `sql_where` names as `${table.field}`, and the table of each required or default filter on a `<table>.<field>`. Each is read from the model's `meta`: `sql_filter`, or else `sql_where`, and `required_filters` and `default_filters`, with `required` beside a filter's field ignored. An explore of `meta.explores` has its own, and the model's `sql_filter` or `sql_where` when it has none, but not the model's filters (`convertTable` and `convertExplores`). Lightdash adds these tables after following `sql_on`, so a join that their own `sql_on` names is not joined for them, and the reader does not add it either. Lightdash skips the required filters only when it builds a pre-aggregate's materialization, which a chart's query is not.
  - **Confidence:** a chart's or a dashboard's read of a field it names is `declared`, and so is a metric's read of its own column. A read through SQL is `inferred`.
  - **What is not a node:** a chart on a model this project does not have, and a dashboard with no chart and no filter of this project. The summary counts them (`unlinked`).
  - **Unknowns in every review:** a SQL chart, a chart on a virtual view, and a file not read, as Looker's whole files are.
  - **Declared consumers:** `lineage.yml` consumers with a Lightdash ID are the Lightdash reader's, as Looker's are. The linking is shared (`declared.link_owned`).
  - **The boundary:** Lightdash's part of the review says "Charts and dashboards not downloaded with lightdash download are not in the files, so they are not listed." whenever it has rows.
  - **Not read:** the CLI's Lightdash YAML models (`lightdash/models/`, `type: model`), which replace the dbt path when present; unnested tables of repeated columns, which need the warehouse; dbt MetricFlow metrics that Lightdash turns into its own; `chartConfig`, whose fields are those of the query; and table calculations' `formula`.

##### Power BI

**Versions.**
- **The report: PBIR.** Microsoft's schemas (github.com/microsoft/json-schemas, `fabric/item/report/definition`) were checked on 26 November 2026. The pin is `visualContainer` up to 2.13.0, `page` up to 2.1.0, `report` up to 3.3.0 and `semanticQuery` up to 1.4.0, and `definition.pbir` (`definitionProperties`) 1.0.0 and 2.0.0.
- **A newer version.** By D-k, a newer minor version of the same major is read, and the summary names it. A newer major version is `format_version`.
- **The legacy `report.json`** has no version, and is read as it is.
- **The semantic model** is read as TMDL, and as TMSL in `model.bim` (D-j). TMDL has no version of its own. The model's `compatibilityLevel` is recorded.
- **M is never evaluated.**
  - The reader reads a partition's `let … in` steps by name. It follows the navigation steps of the four connectors (`Snowflake.Databases`, `Databricks.Catalogs`, `GoogleBigQuery.Database` and `Sql.Database`).
  - It also follows the steps after them that only select, remove, rename or retype columns, with literal lists.
  - Any other step makes the columns it may change unknown.

**What becomes what.**

| In Power BI | Node | ID | Edges |
|---|---|---|---|
| A **semantic model** (`<name>.SemanticModel`) | `consumer`, subkind `semantic_model` | `powerbi:model.<model>` | Each of its tables is `part_of` it |
| A **table** | `consumer`, subkind `table` | `powerbi:table.<model>/<table>` | `consumes` the dbt nodes its partitions read: by navigation, or through the SQL of `Value.NativeQuery` or a connector's `Query` option |
| A **column** or a **measure** | `column` of its table | `powerbi:table.<model>/<table>#<name>` | A data column `consumes` the dbt column its `sourceColumn` names, through the renames above. A calculated column or a measure consumes what its DAX references: `'Table'[Column]`, `Table[Column]` and `[Measure]` |
| A **report page** | `consumer`, subkind `page` | `powerbi:page.<report>/<page>`, the page's `name`. Its display name is the node's name | `consumes` each field its visuals use (projections, filters and sorts), and the page's and the report's filters |

- **Which model a report reads:** `definition.pbir`'s `datasetReference.byPath` names the semantic model. `byConnection`, a model in the service, is an unknown, under the new category `service_object`.
- **Parameters:** by D-l, a Power Query parameter with a literal value is filled in, as `heuristic`, because a deployment can set another value. A table name built from a function, or joined from text at run time, is `not_literal`. The exit's "parameterised M query" is one of those.
- **Not a dbt source:** a partition on a file, a web page or SharePoint reads nothing from dbt. It is left out, and the summary counts it. A database connector other than the four is an unknown, and its reason names the connector.
- **The fixtures** are written by hand from Microsoft's documentation and schemas (LP-253.6, answered 26 November 2026). Their README says they are unconfirmed until someone opens and saves them in Power BI Desktop, before 0.5.0 (section 9).
- **As built (task 9.6).** `readers/powerbi/`. In the child process, `discovery` finds each model's files, `tmdl` and `model` read them, `m` and `m_sources` follow the partitions' M, and `dax` reads the names DAX gives; `scan` puts them together, and `link` links them.
  - **Files:** each `*.SemanticModel` folder, or `*.Dataset`, its name before Microsoft renamed datasets late in 2023. Its model is `definition/*.tmdl` and `definition/tables/*.tmdl`, or else `model.bim`. Not read: `TMDLScripts/`, `DAXQueries/`, `.pbi/` (with its unapplied Power Query changes), roles, perspectives and cultures. A TMDL file is capped at 4 MB and `model.bim` at 32 MB; a scan reads at most 64 MB of model files and 5,000 files.
  - **TMDL** is read line by line, as Microsoft's TMDL overview and Desktop's saved projects have it. Objects nest by indentation, a tab or four spaces; names are quoted where needed; a default expression is on its line, on the lines after it, or between ```` ``` ```` fences. The reader never recurses. Nesting past 50 levels, and a value over 1,000,000 characters, are `limit`. A file it cannot read is `syntax_error`, and only that file is left out. A table declared in two files is one table.
  - **model.bim** is read with the shared JSON loader. JSON keeps no lines, so an object's line is that of its name.
  - **M** is parsed into a small tree and followed step by step, never evaluated:
    - the four connectors' navigation, and two other forms of the same connectors, `Sql.Databases` and `DatabricksMultiCloud.Catalogs`;
    - `Value.NativeQuery`, and `Sql.Database`'s `Query`;
    - the column steps above, and steps that change only rows or values, such as `Table.SelectRows` and `Table.ReplaceValue`;
    - `Table.TransformColumnNames` with `Text.Lower`, `Text.Upper` or `Text.Proper`, which changes only the names' case, so each column keeps its source (LP-1mi, 20 December 2026);
    - `Table.AddColumn` gives the column it adds the sources of the columns its `each` names, as `[Amount]`, when the `each` is made of them, values, operators, `if`, `try` and the library's functions of values: those of `Text.`, `Number.`, `Date.`, `DateTime.`, `Duration.`, `List.` and the like, and not of the model's own M (LP-8xgs, 22 December 2026). An `each` that names the row whole (`_`), another step or a parameter, or calls a function of the model's or one that takes a table or a source (`Table.`, `Excel.`, `Value.`, `Record.`), gives no known source. So does another step that adds a column, such as `Table.AddIndexColumn`;
    - `Table.Group` keeps its keys, and `Table.NestedJoin` followed by `Table.ExpandTableColumn` gives the joined table's columns. A joined table written in the query, such as `#table`, gives columns that read no dbt column (LP-1mi). A join whose first table is no dbt table's, such as a folder of Excel files, reads what its second table reads (LP-9r9, 22 December 2026). The first table's columns read no dbt column, but its keys in an `Inner` or `RightOuter` join each read the second table's key: each value they keep is one of its keys;
    - shared queries, and other tables' queries, are followed.

    Its caps: an expression of 1,000,000 characters or 300,000 tokens, nesting 100 deep, 32 MB of M in a model, and 120 steps followed inside each other.
  - **Parameters (D-l):** a shared expression with `IsParameterQuery=true` and literal text is filled in, and what it names is `heuristic`. That includes SQL text joined with one.
  - **Native SQL** is parsed in the connector's dialect, within 16 MB a scan, and its columns are traced within 8 MB. The tracing is Looker's, moved to `readers/common/sql_columns.py` for both, through CTEs that select `*` beside other columns too (LP-f9r). A table the SQL names by schema takes the navigation's database; one with no schema is a partial name.
  - **DAX** is read for its names, after its strings and comments are taken out:
    - `'Table'[Name]` and `Table[Name]` are a column, or else a measure;
    - `[Name]` is a measure, or else a column of the expression's own table, of a table the expression names, or of the one table that has it;
    - a table named alone reads its rows, not its columns, so a measure of `COUNTROWS(Orders)` reads no column. Such a measure reads the table at node level, when it names none of the table's columns or measures, so a change to any column of the table reaches it, and the table of measures it is in reads the table (LP-ngf, 20 December 2026). The labels' convention is that a measure's count of a table's rows reads the table's nodes; a calculated column's reads no column, so it reads nothing at node level;
    - a calculated table's columns read what its DAX names, and the tables it names whole.
    - a field parameter, a calculated table whose fields column has the `ParameterMetadata` extended property, reads through that column only (LP-wl7, 21 December 2026). The column reads the fields its `NAMEOF()` calls name, and the tables those fields read, through the measures they name, so the table reads them too. Its other columns hold each row's literal name and order, and read nothing: a measure that shows the selected field's name, as a title does, reads no dbt column. A calculated table without the property is read as before.
  - **Confidence:** a table's read of a dbt node is `inferred`, or `heuristic` through a partial name or a parameter. A data column's read of a dbt column is as sure as its table's, as a Looker field's is (task 9.4), not `declared` as the list above has it. A read through DAX is `inferred`, and `part_of` is `declared`.
  - **What is a node:** a table that reads dbt, or may (an unknown about its source), or reads such a table through DAX, as a table of measures does. A table on a file, the web or data in the query is counted as `unlinked`, and so is a model with no table that is a node.
  - **Unknowns in every review:** a table whose source cannot be known, and a file or model that is not read. A source cannot be known through a connector other than the four, a dataflow, a model built on another model, or a function of the model's own M. A partial name several relations end with is listed when impact reaches any of them (D-m). An unknown about a column is listed when impact reaches that column.
  - **Partitions not read:**
    - an entity partition, as Direct Lake and DirectQuery to another model write them: `service_object` when its expression reads another model, else `not_literal`;
    - a legacy SQL `query` partition: `not_literal`;
    - a calculation group reads nothing from dbt.

    A table with incremental refresh, whose partitions are the service's, reads its policy's `sourceExpression`.
  - **Not read:** relationships, hierarchies, roles, perspectives, cultures and annotations, and DAX user-defined functions.
  - **The scan's JSON** leaves out IDs, a column's file when it is its table's, and empty values. So 64 MB of TMDL, the cap, is 60 MB of JSON, under the 128 MB the server reads.
  - **The boundary:** Power BI's part of the review says "Reports in the Power BI service, and models published from .pbix files, are not in the files, so they are not listed." whenever it has rows.
  - **Declared consumers** with a Power BI ID are the Power BI reader's (`declared.owned()`).
  - **The fixtures** are in `tests/fixtures/powerbi/`: `shop/` as TMDL, and `shop-bim/` as `model.bim`. Their README marks them unconfirmed until LP-253.17.
- **As built (task 9.7).** `readers/powerbi/report.py` reads the reports in the child process, and `link_report.py` links their pages.
  - **Files:** each `*.Report` folder's `definition.pbir`, and either its PBIR `definition/` or its legacy `report.json`. PBIR's files are `report.json`, `version.json`, `reportExtensions.json`, `pages/pages.json`, each page's `page.json` and each visual's `visual.json`. Bookmarks, mobile layouts and resources are not read. A PBIR file is capped at 4 MB and a legacy `report.json` at 32 MB. With the models, a scan reads at most 64 MB and 20,000 files, since PBIR writes a file for each visual.
  - **Which model:** `byPath`, from the report's folder to a model the scan read. `byConnection` is `service_object`. A model not found or not read, and a report with no `definition.pbir`, are `not_literal`. Each of these is about the report's file, so it is in every review.
  - **Fields:** every field expression in a page's visuals and filters, and in the report's filters, found by its shape in `semanticQuery`:
    - queries: projections, field parameters and sorts;
    - filters: a filter's field, and the conditions of its definition, Top N's subquery included;
    - formatting bound to a field, such as a title on a measure.

    A `Source` alias is the table of the `From` around it, and a subquery is a scope of its own. A hierarchy's level is its column, by the model's hierarchies, which the model now reads; an automatic date hierarchy is its date column. A field's name never comes from `queryRef`, `Name` or `nativeQueryRef`, which Power BI does not keep in step, and values are never kept. A document is walked with a stack, never recursively.
  - **Names:** compared without regard to case. A measure named with another table is still that measure. A field the model does not have is `not_literal` at the page, whose lineage is then `partial`. A measure defined in the report is read from a PBIR report's `reportExtensions.json` (LP-hd1, 21 December 2026): a measure of the table its `entity` names, which reads what its DAX names, of the model and of the report's other measures, as a model's measure does, at its line of that file. A page names it with `"Schema": "extension"` or without. One on a table the model does not have, one named as a field of the model, and one with no DAX are `not_literal` unknowns about the file. So is a measure named with the schema in a report that defines none of that name, such as a legacy `report.json`, whose report-level measures are not read. Two reports on one model that define a measure of one name make one measure, which reads what either's DAX does. `reportExtension` is pinned at 1.0.0, the only version.
  - **Versions (D-k):** checked on 27 November 2026, no schema has a version newer than its pin. Each schema's changelog, and a comparison of each version with the one before, show no version from 1.0.0 to the pin changing what is read: `Column`, `Measure`, `Aggregation`, `Hierarchy`, `HierarchyLevel`, `SourceRef`, `From` and the filters' definitions. So an older version is read, a newer minor version is read and the summary names it, and a newer major version is `format_version`. This is decided file by file, as one report can mix versions.
  - **The legacy `report.json`:** its sections are the pages. Each section's and each visual's `config` and `filters`, JSON in strings, are read as PBIR's are. A string that is not JSON is `syntax_error` at the page. A field's line is its section's.
  - **Pages in the graph:** a page that reads a table of the graph is a consumer, `powerbi:page.<report>/<page>`, named by its display name. It consumes each field it reads, `declared`, and that field's table at node level. It is not `part_of` the model (D-f). A page of other tables is counted as `unlinked`.
  - **`.pbix`:** found and never read. It is `binary_file`, in every review.
  - **Not read:** bookmarks, `mobile.json`, `pages.json`'s order, the theme, and the report-level measures of a legacy `report.json`.
  - **The fixtures:** `shop/Shop.Report` in PBIR, and `shop-bim/Shop.Report` as a legacy `report.json`. They are written by hand from the schemas and Microsoft's samples, and are unconfirmed until LP-253.17.

**Unknowns**, each at the line that causes it:

| Pattern | Category |
|---|---|
| M built from a function, or from text joined at run time; a parameter with no literal value | `not_literal` |
| A database connector other than the four | `not_literal` |
| A dataflow (`PowerPlatform.Dataflows`, `PowerBI.Dataflows`); a model built on another model, in the service; a report bound `byConnection` | `service_object` (new): "It reads something defined in the tool's service, not in the workspace's files." |
| SQL in a native query that sqlglot cannot parse | `sql` |
| A TMDL, TMSL or PBIR file that cannot be parsed | `syntax_error`, as a LookML file is (task 9.2) |
| A `.pbix` file | `binary_file` (new): "The file is binary. Save it as a Power BI Project (.pbip) to include it." |
| A PBIR schema of a newer major version | `format_version` (new): "The file's format is newer than the reader knows." |
| A file over a cap | `limit` |

**What changes outside the readers.**
- **New values:**
  - the origins `lookml`, `lightdash` and `powerbi_project`;
  - the unknown categories `liquid`, `syntax_error` (task 9.2), `service_object`, `binary_file` and `format_version`, in the core. Protocol 2 carries each unknown's label and reason, not its category, so it does not change for them. `liquid` and `syntax_error` were added in task 9.2, `format_version` in task 9.5, `service_object` in task 9.6, and `binary_file` in task 9.7.

  If the model's fingerprint changes, `SNAPSHOT_FORMAT` goes to 6; `tests/test_snapshot_format.py` says whether it does. It did, with the origin `lookml`: format 6, from task 9.2. And again with `ReaderSummary.unlinked`: format 7, from task 9.3; with the origin `lightdash`: format 8, from task 9.5; and with the origin `powerbi_project`: format 9, from task 9.6.
- **Wiring the readers in:**
  - `LookerReader`, `LightdashReader` and `PowerBIReader` in `readers/registry.py`;
  - each tool's words for its subkinds in `readers/tools.py` and `extension/src/kinds.ts`;
  - the four settings above.
- **The Consumers view, CodeLens and the review's Consumers section** are generic since Phase 7 (tasks 7.6 and 7.7). Task 9.9 adds the boundary lines and the golden files; Looker's boundary line came with task 9.4.
- **Exposures (task 9.8):** a dbt exposure whose `url` names a dashboard that a reader found becomes one row with it.
  - A LookML dashboard's URL holds its name, so it can be matched.
  - Lightdash's and Power BI's URLs hold IDs from the service, which their files may not carry. Task 9.8 checks, and an exposure that matches nothing stays as it is.
  - **As built (task 9.8).** `readers/exposures.py` matches each exposure's `url` to a node a reader found, and the review makes one row of the two (`analysis/review.py`). The URL must name what the files name:
    - **Looker:** `/dashboards/<model>::<dashboard>`, or `/dashboards-next/` or `/embed/dashboards/`, names a LookML dashboard. A dashboard saved in the instance has a number there, and no file.
    - **Lightdash:** `/projects/<project>/dashboards/<slug>` and `/projects/<project>/saved/<slug>`. Lightdash's URLs usually hold a UUID, which `lightdash download`'s files do not carry. At 3.240.3, though, Lightdash takes a slug in its place, in its dashboard and chart models (`getByIdOrSlug`) and its app (`useDashboardQuery({ uuidOrSlug })`), and the files do carry slugs. So a URL with a slug matches, and one with a UUID does not.
    - **Power BI:** `/reports/<report>/<page>`, or `pageName=` in an embedding URL. The report is the service's ID, which the files do not carry, but the page is a page's `name`, which they do. It matches only when exactly one page the reader found has that name, since old reports name pages `ReportSection` and `ReportSection1`. A URL to a whole report names no page, so it matches nothing. **Checked for 9.8 (LP-5hw): a report's `.platform` `logicalId` is never that ID.** Fabric's Git integration documents `logicalId` as an identifier it generates across workspaces, to tie an item to its files in Git, so that the files need not carry the item ID each workspace gives the item. The URL holds that workspace's item ID. A report synced to two workspaces has one `logicalId` and two URLs, so matching on it would be wrong ([Git source code format](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/source-code-format), [dependency binding across workspaces](https://learn.microsoft.com/en-us/fabric/cicd/cross-workspace-dependency-binding), read 21 December 2026).
  - **One row:** when the change reaches both, the reader's row is kept. It says which fields break, and names the exposure, protocol 2's `sameAs` on the review's row. It takes the exposure's owner if it has none, and the exposure's own row goes, so nothing is counted twice. An exposure whose dashboard the change does not reach keeps its row, which names the dashboard. In the Markdown, the name cell says it: "`revenue` (dashboard; the dbt exposure `revenue_dashboard`)".
  - **Not changed:** CodeLens and the Consumers view still count an exposure and its dashboard apart.

**Decisions, approved on 26 November 2026 as recommended.**
- **D-f: IDs and edges.** Approved:
  - The IDs above, with the kind first.
  - Dashboards, charts and report pages consume the fields they use; they are not `part_of` an explore or a model.
  - The alternative is §7.1's examples as written: they let a model's name collide with `view`, and make every dashboard depend on every field of its explore.
- **D-g: LookML native derived tables (`explore_source`).** Recommended, and approved: read them, since the fields they name are literal and they are common. The alternative is an unknown at each one.
- **D-h: Liquid.** Recommended, and approved: a new category, `liquid`, with templated filters set aside. The alternative is the existing `jinja` category, whose label in the review says "Jinja".
- **D-i: which dbt models are Lightdash tables.** Recommended, and approved: those whose `meta` sets a Lightdash key, or that a downloaded chart uses. The alternative is every model, once the workspace shows Lightdash at all. That doubles the consumer rows, and each extra row says only that a model is a model.
- **D-j: Power BI's `model.bim`.** Recommended, and approved: read it as well as TMDL. Older Power BI Projects save their model as `model.bim`, and it is JSON, read with the bounded JSON reader. The alternative is to read TMDL only, as task 9.6 says, with `model.bim` as an unknown.
- **D-k: PBIR versions newer than the pin.** Recommended, and approved: read a newer minor version, and make a newer major version an unknown.
  - Microsoft publishes a minor version of `visualContainer` most months: 2.5.0 to 2.13.0 came out from January to September 2026.
  - In its changelog, those versions change formatting options and the versions of the schemas they embed. One of those is `filterConfiguration`, and the reader reads filters, so task 9.7 checks what each minor version changed in the parts it reads.
  - The alternative is the definition of done read strictly: any newer version is an unknown. Most reports saved a month after the pin would then be unknown.
- **D-l: Power Query parameters.** Recommended, and approved: fill in a literal value, as `heuristic`. The alternative is an unknown wherever a parameter names the database, the schema or the table, as §6.5 says. A database in a parameter is a common way to switch a model between environments. A parameter for the server or the warehouse never matters, since it does not name the table.
- **D-m: a partial table name that several relations end with.** Recommended, and approved: an unknown, in the three BI readers. The alternative is to drop it, as the SQL operators of the DAG scan do, which is a silent miss. The DAG scan is not changed here.

#### Mapping note: Databricks bundles, Spark Declarative Pipelines and GitHub Actions (Phase 10)

**Approved on 13 December 2026**, with D-n to D-u as recommended below, before any reader code ([the plan](implementation_plan_final_phases.md), task 10.1). The owner answered D-n to D-r in review; D-s to D-u came up while the note was written, and were approved with it. Everything else follows from the code as it is, from tasks 10.4 to 10.8, or from each tool's own documentation and source at the pinned version.

**Versions** (D-r). The pins are the newest releases that were two weeks old on 13 December 2026, as Dagster's were.
- **Databricks bundles:**
  - **The pin:** the Databricks CLI 1.28.0, released on 24 November 2026, with `databricks-bundles` 1.28.0.
  - **Its schema:** `bundle/schema/jsonschema.json` at the tag `v1.28.0` (SHA-256 `9b00eb1b15bb7ddcb7c8ad8b129e469038d10f02a6c2f5a293e66ceaf884f1c8`). It is vendored into the tests, and the fixture bundles are validated against it in CI (task 10.4).
  - **What the pin decides:** the keys the reader reads, and how it picks a target (D-o). A key the pinned schema does not have is ignored. A task type it does not have is an unknown that names it.
- **Spark Declarative Pipelines in Python:**
  - **`pyspark.pipelines`** as Apache Spark 4.3.0 has it, released on 30 October 2026: `table`, `materialized_view`, `temporary_view`, `create_streaming_table`, `append_flow`, `create_auto_cdc_flow` and `create_sink`.
  - **The older `dlt` module** as its published stub, `databricks-dlt` 0.3.0, has it: `table`, `view`, `read`, `read_stream`, `create_streaming_table`, `append_flow`, `apply_changes` and `apply_changes_from_snapshot`. Its `expect` functions change no lineage, and are ignored.
  - **Anything else** called on either module is an unknown that names it.
  - **A `for` over a literal list** (a list, tuple, set or dict in the file, one imported from the workspace, or one the pipeline's configuration gives), or over a dict's `items()`, `keys()` or `values()`, of up to 100 items, is run once for each item, as Databricks runs the file (LP-7qk, 20 December 2026). A dataset made in it is one for each. Its function runs once the file has run, so a value it uses straight from the loop is the loop's last, as Databricks warns; one passed to a function that makes the dataset, or bound as a default, is each pass's own. A loop over anything else, one with a `break` or `continue` of its own, or one past half the file's budget of steps, is a `loop_or_factory` unknown, as before. The Airflow and Dagster readers do not run loops yet: they keep what they record by its line, so a second pass would replace the first.
- **Spark Declarative Pipelines in SQL:** the pipeline statements of Spark 4.3.0, and Databricks' SQL reference for pipelines as published on 13 December 2026. The statements read are task 10.6's, and since LP-8mq the flows of `CREATE FLOW`, `AUTO CDC`, `APPLY CHANGES` and a streaming table's own `FLOW`, as Databricks' SQL reference for pipelines gave them on 22 December 2026. Any other statement that creates or fills a dataset is an unknown.
- **GitHub Actions:**
  - **The syntax:** GitHub's "Workflow syntax for GitHub Actions" as published on 13 December 2026. It has no version number.
  - **Its schema:** SchemaStore's `github-workflow.json` at commit `a59b634656384ee836defa8aab5fe3f0ff3718d5`, of 19 November 2026 (SHA-256 `dc7058e3ec7d8bd25530d63120544f2b0b8331c0ca34db0ec0850fe8e8aa5560`). It is vendored into the tests, and the fixture workflows are validated against it in CI. A key it does not have is ignored.
  - **dbt-coves:** the source of its version 1.12.5, the release the fresh corpus's labels were read against: `core/main.py`, `config/config.py`, `utils/flags.py`, `tasks/dbt/main.py` and `tasks/blue_green/main.py` (LP-9mhm).

**What becomes what** (D-n).

| In the tool | Node | ID | Edges |
|---|---|---|---|
| A **bundle**: a `databricks.yml` or `databricks.yaml` with its includes | None of its own. Its name starts its resources' IDs | | |
| A **job**: `resources.jobs.<job>` | `pipeline`, subkind `job` | `databricks:<bundle>/job/<job>` | None of its own. Its schedule or trigger is in its properties |
| A **job task**: an entry of the job's `tasks` | `task` in its job, with the task's type as its subkind (`dbt_task`, `sql_task` and so on) | `databricks:<bundle>/job/<job>.<task_key>` | As task 10.5 says: `orchestrates` each dbt node a `dbt_task` runs; `task_depends_on` from `depends_on` |
| A **pipeline**: `resources.pipelines.<pipeline>` | `pipeline`, subkind `declarative_pipeline` | `databricks:<bundle>/pipeline/<pipeline>` | None of its own |
| A **dataset** the pipeline defines: a table, materialized view, streaming table or view | `task` in its pipeline, subkind `table`, `materialized_view`, `streaming_table` or `view` | `databricks:<bundle>/pipeline/<pipeline>.<dataset>` | `loads` the dbt source whose table it is (D-q). `consumes` each dbt node whose relation it reads |
| A **workflow**: a file in `.github/workflows/` | `pipeline`, subkind `workflow` | `github_actions:<file>` | None of its own. Its triggers and cron are in its properties (L2) |
| A **job** in the workflow | `task` in its workflow, subkind `job` | `github_actions:<file>.<job>` | `orchestrates` each dbt node its steps run; `task_depends_on` from `needs` |
| A **step** | None: it has no stable ID. It is the evidence of its job's edges, with its file and line | | |

- **What each part of an ID is:**
  - `<bundle>` is `bundle.name` (D-t).
  - `<job>` and `<pipeline>` are the resource's key under `resources`, not its `name:`. The key is literal and stable, and it is what `${resources.jobs.<key>.id}` names. The `name:` often holds `${bundle.target}`, and a target in `mode: development` prefixes it. The node's display name is `name:` when it is literal, and the key otherwise.
  - `<task_key>` is the task's `task_key`.
  - `<dataset>` is the dataset's name as the pipeline defines it: the name after `CREATE … MATERIALIZED VIEW`, `STREAMING TABLE` or `VIEW`, or a decorator's `name=`, or else the function's name. It is qualified only where the pipeline writes it qualified.
  - `<file>` is the workflow's file name, such as `dbt.yml`. GitHub reads workflows only from `.github/workflows/` itself, not from folders inside it, so the name is enough. Where the setting names several folders and two hold a file of one name, each such file is named by its path, as D-t does for bundles.
  - `<job>` in a workflow is its job ID. The pinned schema allows only `^[_a-zA-Z][a-zA-Z0-9_-]*$`, so a job ID has no dot.
- **Every node sets its `pipeline` property** (S3). The review, the Pipelines view and the annotation file take the pipeline from it, never by splitting the ID.
- **A schedule is the pipeline's `cron` property** (L2): one cron, or a list for a workflow's several `on.schedule` entries. Each of the pipeline's rows in the review shows it.
- **What is in the graph:** a job or workflow that runs dbt, or reads or writes a dbt node's relation, is in the graph with all its tasks or jobs, and the order between them, as an Airflow DAG is. So the review can show an ingestion task before the dbt task it feeds. A job, pipeline or workflow that touches nothing of dbt is not a node, and the reader's summary counts it as `unlinked`. A pipeline is in the graph when any of its datasets loads a dbt source or reads a dbt node.
  - **What was not read is never left out without a word** (LP-4dz6, 16 December 2026). A Databricks task whose code is not read and that names dbt, in its key, in what it is given or in the Python file or notebook it runs, is an unknown, and its job is in the graph. Any other task that was not read, and any GitHub job that runs a script or a container with nothing said of dbt, is counted (`opaqueTasks`), whether or not its job or workflow is in the graph.
  - **A selection that matches nothing dbt runs in the manifest is an unknown,** `selects_nothing` (LP-2stu, 16 December 2026), as Airflow's and Dagster's linkers already said: a model may be renamed, or disabled in this manifest and switched on by a variable the job sets. A command that has nothing to run for another reason, such as `dbt seed -s a_model` or `dbt snapshot` in a project with no snapshot, runs nothing, and no unknown says otherwise.
- **Origins** (§7.1): `databricks_bundle`, for a bundle and the files its pipelines name, and `github_workflow`.
- **Confidence:**
  - an edge from a dbt command is the command's, as the shared pieces give it (task 10.3);
  - an edge from a table name is D-q's;
  - a value filled in from a target's variable is the edge's confidence, unless the shared pieces mark it `heuristic`.

**The bundle's target** (D-o). The target is chosen as the Databricks CLI 1.28.0 does when no `-t` is given (`bundle/config/mutator/select_default_target.go`):
- a bundle with no targets is read with its top-level values only;
- a bundle with one target is read with that target;
- a bundle with several targets is read with the one marked `default: true`.
- **If none of several is marked, or more than one is**, the CLI refuses to choose. The reader then reads the top-level values, and a value that only the targets set is an unknown that names the targets.
- **The review names the target** it read, or says that none was chosen.
- **Why the default, and not the production target:** the dbt manifest LineagePilot reads is usually built with the dbt project's development target, and a bundle's default is usually its development target too. So their catalogs and schemas line up for D-q's matching. The alternative was the target in `mode: production`, which is closer to what runs in production, but whose table names would often match nothing in the manifest the editor has.

**The bundle's own files, where they are deployed** (LP-t8tc, 16 December 2026). `databricks bundle deploy` copies the bundle's files to `workspace.file_path`, so `${workspace.file_path}/dbt` is read as the bundle's `dbt` folder, exactly as `../dbt` is. It holds for `project_directory`, a notebook, a SQL or Python file, a pipeline's libraries, and the folders a dbt command's flags name. As the Databricks CLI 1.28.0 does:
- **`${workspace.file_path}`** names those files whatever it is set to. `${workspace.root_path}/files` is its default, so it names them unless the bundle sets another `file_path`, or `sync_mode: immutable`.
- **The folder copied** is the bundle's, or the one above it that holds every one of `sync.paths`. A path that `sync.paths` does not cover is an unknown. What `sync.exclude` and `.gitignore` leave out is not looked at.
- **A notebook** has no extension there: `${workspace.file_path}/src/report` is `src/report.sql` here.
- **With no target chosen,** what the targets alone say of `file_path`, `sync_mode` or `sync.paths` makes it an unknown that names them.
- **In a dbt command's flags** (LP-ve9j), `--project-dir ${workspace.file_path}/dbt` is the same folder, and so is `--profiles-dir`. The link shows the command as it is written. A path whose rest holds a shell variable or a `{{…}}` value is still an unknown: that part is known only when the job runs.
- **`--profiles-dir` and `--target` decide nothing about which nodes run,** which are the manifest's. So one that is known only when the job runs is a note and makes the link `heuristic`, as in a GitHub Actions workflow. It is not an unknown.

**A job's Git source that is the bundle's own repository** (LP-oous, 21 December 2026). A job with a `git_source` checks out its `git_url` at a branch, tag or commit when it runs, and a task's paths are in that checkout, relative to its root. A task is in the checkout when its `source` is `GIT`, or when it gives no `source` in a job with a `git_source`. When the repository is the one the workspace is a checkout of, the files are here:
- **The repository** is the nearest folder at or above the bundle's, up to the workspace, with a `.git` folder. Its remotes are the `url` and `pushurl` of each `[remote]` section of `.git/config`, read as text, at most 64 KB. A `.git` file, as a worktree or a submodule has, names a folder elsewhere and is not followed. Nor is a repository above the workspace: nothing outside it is read.
- **A remote is the job's repository** when the two name one host and one path, whatever the scheme (`https`, `ssh`, `git`, or scp's `git@host:owner/repo`), the user in them, a trailing `.git` or `/`, and case. A URL that holds an unfilled reference, such as `${var.git_url}`, matches nothing.
- **The paths** are read from the repository's root: `project_directory` (none is the root), a SQL file, and a notebook, which may be named without its extension, as Git notebooks are. One that starts with `/` or goes outside the workspace is an unknown.
- **What runs may differ.** The job checks out its branch when it runs, and the workspace may have another commit checked out. So each link is `inferred` at best, and the task has a note: "read from this workspace, a checkout of https://github.com/acme/shop: the job checks out the branch dev when it runs, which may not be what is checked out here". The issue left open whether this is a note or an unknown. A note was chosen, as the issue proposed: a branch that differs is the exception, and an unknown would cost each such job its links.
- **Neither URL's password is shown.** The config's URLs are only compared. The job's `git_url` is shown without its user and password.
- A job from another repository, and a workspace that is no checkout, are `remote_manifest`, as before.

**The Python a job runs** (LP-p38q, 21 December 2026). A `spark_python_task`'s `python_file` and a `notebook_task`'s Python notebook, when they are in the bundle or in its own repository's checkout, are read for the tables they read and write. They are parsed as a pipeline's Python is, with the shared evaluator, and never imported or run.
- **The file runs as `__main__`,** as Databricks runs it, so `if __name__ == "__main__":` is followed, and so are the functions it calls, eight calls deep rather than four: a task's file is often a chain of small functions. A function that nothing calls is not run, and a module of the workspace that the file imports is read as the evaluator reads one.
- **Reads:** `spark.table`, `spark.read.table`, `spark.readStream.table`, `DeltaTable.forName(…).toDF()`, and what the SQL given to `spark.sql` reads.
- **Writes:** `saveAsTable`, `insertInto`, `toTable`, `writeTo`, the `merge`, `update` and `delete` of `DeltaTable.forName(…)`, and what the SQL given to `spark.sql` writes. A function given to `foreachBatch` is called with the batch, as Spark calls it.
- **The edges are a SQL task's,** matched by D-q's rules, each at the line of the file that names the table and described as "in Databricks Python": `consumes` each dbt node whose relation the task reads; for a table it writes, `loads` the dbt source that reads it, and `orchestrates` a node that dbt builds into it (U2).
- **Widgets:** `dbutils.widgets.get` and `getArgument` give the value the job passes. The job's `parameters` come first, as Databricks puts them before the task's `base_parameters`. A value the bundle fills in is `inferred`. A `{{job.…}}` value is filled in when the job runs, so the widget is an unknown that says so. With no value passed, the widget's default, from `dbutils.widgets.text` and the like, is `heuristic`, with a note: a run may pass another.
- **What is not read is an unknown,** at the line that holds it, as in a pipeline: a table whose name is not known, a call to `dbutils.notebook.run`, and a loop that reads or writes a table a number of times known only when it runs. A notebook's cells in another language, such as `%sh`, are one unknown at the task.
- **`%sql` and `%run` cells** (LP-e9bc, 22 December 2026). A cell whose first line, after any `# DBTITLE`, is `# MAGIC %sql` is read as a SQL notebook's cell is, with sqlglot: its tables are the task's, at the `%sql` line, described as "in Databricks SQL". A `${name}` in it is filled in from the widgets the notebook has. With one that is not known, or a `$name`, its tables are `heuristic`. `%run <path> [$name=value …]` runs another notebook in the notebook's own context, so the Python notebook it names is put in its place and the whole is read once. The notebook uses what it defines, and the widgets the `%run` gives are set on top of the task's. The path may leave out its extension. It is relative to the notebook, and it is followed through further `%run`s, 4 deep and 8 MB of notebooks in all. Each table and unknown keeps its line in its own file, and an edge from one is at that file. A SQL notebook that a `%run` names has its cells read the same way. Not followed, each an unknown at the `%run`'s line: a path in the Databricks workspace (`/Workspace/…`), one not in the workspace, one with `$` or `{{`, a Jupyter, Scala or R notebook, one deeper than 4, past 8 MB, or one that runs a notebook that ran it. A change to a notebook that a `%run` names does not reach the task by its file, as with a module that the task imports.
- **Code that names no table, and in which nothing is unknown, is still counted** as code that is not read (`opaqueTasks`). It may reach a table in a way that is not followed, such as through a library.
- **How the file runs dbt is not read.** A file that names dbt, through `subprocess`, `dbtRunner` or a word in a string, is still an unknown of its own (LP-4dz6), worded to say the Python was read.
- **A Jupyter notebook** (`.ipynb`) in a job (LP-ux23, 22 December 2026) is read with LP-m3d's reader of Jupyter notebooks, as its language says. One in Python is read as a Python notebook. Its Python is one module, each line mapped to the line its source string is on in the file. A cell's source that is one string holding several lines puts them all on that string's line. Its SQL cells, a one-line `%sql …` included, are read as `%sql` cells, each at its line. A `%run` cell is followed as in a notebook in Databricks' source format. One in SQL is read cell by cell, as a SQL notebook. Any other cell, a line magic in a Python cell (`%run` included) or a `!` shell command, is one unknown at the first of them. A notebook in another language, or a file that is not a Jupyter notebook, is an unknown, as is a notebook in Scala or R. A `%run` follows into a Jupyter notebook too, from either kind. A line that the evaluator names in an unknown's reason, such as `inside a for-loop (line 12)`, is given as its file's line, with the file's name when it is another notebook's. Each table a task's Python names is described as Python or SQL by the cell that names it.
- **The files it reads in map to the task** (LP-k2yn, 22 December 2026). A task's node has its own file, the one it runs, and its job's. Since LP-k2yn it also has each file of the workspace that its code reads in, in `config_paths`: a module its Python imports, a notebook it `%run`s, and what that notebook imports in turn. So a change to a shared helper or notebook is a change to each task that reads it in, and the review goes on from there to what those tasks load. Before, such a file was read and its hash kept, but it mapped to no node. A `%run` that is not followed, and a module that is not in the workspace, add no file: each is an unknown of the task already. Since LP-7po5, a pipeline's dataset has, in the same way, each workspace module that the Python file defining or filling it imports or reads in, and each that those do in turn, whether or not the module defines a dataset itself. The granularity is the file, not the function: a dataset whose own function calls nothing of the module still has it, since the module may set what the file's other code reads.
- **The cost:** a file that many tasks run is read once for each set of widgets it is given. What it costs is bounded by the evaluator's limits and the reader's budget; past them the file is a `limit` unknown at the task.

**Which workflows count** (D-p). A workflow whose triggers are all pull-request events runs dbt as a check on a change, not in production. The pull-request events are `pull_request`, `pull_request_target`, `pull_request_review`, `pull_request_review_comment` and `merge_group`.
- **Such a workflow is in the graph**, so the Pipelines view lists it, marked as running on pull requests only.
- **The review and impact count it without rows**: GitHub Actions' part of the review says how many such workflows also run what changed.
- **Every other workflow gets rows**, whatever its other triggers: a `schedule`, `workflow_dispatch`, `push`, `workflow_run`, `release` and so on.
- **A workflow triggered only by `workflow_call`** is a reusable workflow, with no rows of its own. Its dbt steps are the evidence of the job that calls it, which task 10.8 follows one level. It counts as its caller does.
- **Settled when task 10.8 was built** (LP-255.5, 15 December 2026), for review with it:
  - A workflow whose triggers are pull-request events and `workflow_call` counts as a pull-request-only one: its callers have their own rows. One whose triggers cannot be read gets rows, so that nothing is hidden on a guess.
  - The count is of workflows, in two numbers: those that run a node in question, and those that may, because of an unknown. Such a workflow's unknowns are not listed in the review either, unless the job itself is what changed.
  - Impact stops at such a workflow's job: what comes after it in the workflow is part of the same check.
  - A reusable workflow that runs dbt and that nothing in the workspace calls is named in the reader's problems, and counted as `unlinked`.

**Matching a dataset to dbt** (D-q). A dataset's full name is the pipeline's `catalog` and `schema`, or its older `target`, with the dataset's name, unless the name is qualified. It is matched with `References.table`, as the BI readers' tables are:
- a full name that is a dbt source's table is `loads`, `inferred`;
- a partial name that exactly one relation ends with is `loads`, `heuristic`;
- a partial name that several relations end with is an unknown, as D-m says;
- a name that matches nothing in dbt is no edge.
- **The same matching gives `consumes`** for what a dataset reads.

**Decisions, approved on 13 December 2026 as recommended.**
- **D-n: the IDs above.** Jobs and pipelines under their bundle, with tasks and datasets as tasks in them. Workflows by file, with jobs as tasks. Steps are evidence, not nodes.
- **D-o: which bundle target.** The one the Databricks CLI picks with no `-t`, as above. When it would refuse to choose, values only targets set are unknowns. The review names the target. The alternative was the production target.
- **D-p: which workflows count.** Workflows with any trigger other than a pull-request event get rows. Pull-request-only workflows are counted, without rows. The alternative was rows for every workflow.
- **D-q: `loads` and its confidence.** A full name is `inferred`, a unique partial name `heuristic`, as for the BI readers. The alternative was to drop partial matches, with more misses and fewer false alarms.
- **D-r: versions.** The pins above. A task type, pipeline function or statement that the pin lacks is an unknown.
- **D-s: escaping names.** A name in an ID is written as the tool writes it, with `%`, `#` and `/` percent-encoded (`%25`, `%23`, `%2F`), as the BI readers' names are (D-f). A dot is kept, as it is in Airflow's and Dagster's IDs: S3's `pipeline` property says which pipeline a task is in, so nothing splits an ID at its dots. The alternative was to encode dots too, which makes every workflow's ID `github_actions:dbt%2Eyml…`.
- **D-t: two bundles with one name.** `bundle.name` is required, and is usually unique. When two bundles in the workspace share it, or it is not literal, each such bundle's IDs use its folder, relative to the workspace, in its place, and the review says so. The alternative was an unknown for the second bundle, which would hide all its jobs.
- **D-u: a dataset written into a dbt model's relation.** Recommended: no edge, and an unknown on the dataset that names the model. Two tools that write one table is something the review should show, and neither `loads` nor `consumes` says it. The alternative was `loads` into the model, which would put the pipeline upstream of a model dbt rebuilds.

The reader's settings are `lineagePilot.databricks.paths` and `lineagePilot.githubActions.paths`, bounded as `lineagePilot.dagster.paths` is (tasks 10.4 and 10.8). The second names the folders that hold a `.github/workflows`, and its default is the workspace folder alone, not the folders in it: GitHub runs only the workflows at a repository's root. Grouping the review's rows is task 10.9's choice, not this note's.

#### Mapping note: upstream readers (Phase 11)

**Approved on 22 December 2026**, with D-v to D-ai as recommended below, before any reader code ([the plan](implementation_plan_final_phases.md), task 11.1). D-v was proposed on 20 December, because S4 asked for it (LP-0v2), and the rest of the note on 22 December. The owner approved them together. The rest follows from the code as it is, and from each tool's source and documentation at the pinned version. That source was read, but never installed or run. Nothing here was taken from the Phase 11 corpora (task 11.0), so they can still score the readers blind.

**Versions** (as D-r). The pins are the newest releases that were two weeks old on 22 December 2026, so released by 8 December. dlt's pin, chosen on 20 December, is the same on either day.
- **Airflow:**
  - **The pin:** `apache-airflow` 3.4.0, released on 6 November 2026, with its Task SDK, `apache-airflow-task-sdk` 1.4.0. 3.4.1, released on 11 December, is too new.
  - **What is read:**
    - the Task SDK's `airflow.sdk.definitions.asset`: `Asset`, its subclasses `Dataset` and `Model`, `AssetAlias`, `Asset.ref`, and the decorators `@asset` and `@asset.multi`;
    - Airflow 2's `airflow.datasets.Dataset`, by the same rules. Its one argument is the URI. An Airflow 3 asset given only a name has that name as its URI too.
  - **The URI schemes that name a table** are those of the providers that define them, each at its pin:
    - `postgres` 7.1.2, `mysql` 6.8.1, `trino` 7.0.1, `snowflake` 6.22.0 and `databricks` 7.26.0;
    - `google` 23.1.0, for `bigquery`;
    - `amazon` 9.42.0, for `redshift`.
  - **OpenLineage:** each provider also converts its URIs to OpenLineage's naming, for the `openlineage` provider 2.21.2. The conversion agrees with OpenLineage's own naming (below), except that Databricks' writes the namespace `databricks://<host>` where OpenLineage's page has `unitycatalog://<host>`. Both are read.
- **dlt:**
  - **The pin:** `dlt` 1.33.0, released on 2 December 2026, as D-v proposed.
  - **What is read:**
    - `dlt.pipeline`, with a pipeline's `run` and `extract`;
    - `@dlt.source`, `@dlt.resource`, `@dlt.transformer`, `apply_hints` and `with_resources`;
    - `dlt.dbt.package`;
    - the verified sources in `dlt.sources.rest_api` and `dlt.sources.sql_database`;
    - the naming conventions in `dlt/common/normalizers/naming/`.
  - **Anything else:** a name on the module that makes or renames a table, such as `dlt.mark.with_table_name`, is an unknown. The rest, such as `dlt.secrets`, changes no table, and is ignored.
- **Meltano:**
  - **The pin:** `meltano` 4.4.1, released on 7 October 2026.
  - **Its project schema:** `src/meltano/schemas/meltano.schema.json` at that version (SHA-256 `29754d9dc8a6cebcfd59261fece0b0dff9e0c6d6b9475086def436d363ac3ae1`). It is vendored into the tests, and the fixture projects are validated against it, as Phase 10's bundles are.
  - **Plugin defaults:** the Meltano Hub's definitions at commit `0ca47f5ccba36fb16d32dba2cc0eabd6bbbd7057`, of 17 December 2026. The Hub has no releases, so this is simply the commit that was read. A project's own lock files come first (below).
  - **The loaders** (D-ag):
    - singer-sdk 0.54.9, released on 19 October 2026, for its SQL sink;
    - MeltanoLabs' `target-snowflake` v0.21.0;
    - z3z1ma's `target-bigquery` 0.8.0;
    - transferwise's `pipelinewise-target-snowflake` v2.3.0;
    - MeltanoLabs' `target-duckdb` v0.12.0.
- **OpenLineage:**
  - **The pin:** release 1.55.0, of 29 October 2026.
  - **Its spec:** `OpenLineage.json`, version 2-0-2, which defines `RunEvent`, `JobEvent` and `DatasetEvent` (SHA-256 `69f68bee00b9beac88a87059c0102410e7bb05f3f43c46d02a0409831eceb0d2`). It is vendored into the tests, and the fixture files are validated against it.
  - **The facets read:** `parent` 1-2-0, with its `root`; `symlinks` 1-0-1; and `jobType` 2-0-4.
  - **The naming:** the spec's page `website/docs/spec/naming.md` at that tag, which `spec/Naming.md` now points to, and the Python client's `openlineage.client.naming.dataset` in `openlineage-python` 1.55.0. The two agree wherever both name a platform.
  - **Other versions:**
    - an event whose `schemaURL` names a spec of major version 1 or 2 is read, and keys it adds are ignored;
    - any other major version is an unknown that names it;
    - a facet of a newer minor version is read for the keys named here.

**What becomes what.**

| In the tool | Node | ID | Edges |
|---|---|---|---|
| **Airflow:** an asset in a task's `outlets` or `inlets` | None of its own. It is the evidence of its task's edges, and the task's `outlets` and `inlets` properties list it | | An outlet that names a dbt node's relation is `written`: it `loads` a source, or `orchestrates` a model (D-z). An inlet `consumes` the node |
| **Airflow:** an `@asset` function | A DAG with one task, as Airflow makes it | `airflow:<dag_id>`, where `<dag_id>` is `dag_id=`, or else the asset's name. The asset's name is `name=`, or else the function's name. The task is `airflow:<dag_id>.<function>` | The asset is its task's outlet. Each parameter without a default, other than `self`, `context` and `outlet_events`, is an inlet: `Asset.ref(name=<parameter>)` |
| **Airflow:** an `@asset.multi` function | The same, with its `outlets` | `<dag_id>` is `dag_id=`, or else the function's name | As `@asset`'s |
| **Airflow:** a DAG scheduled on assets: `schedule=` an asset, a list of them, or `&` and `\|` of them | The DAG, as before. Its `schedule` property names the assets | | `task_depends_on` from each task whose outlets hold one of them to the DAG (D-y) |
| **dlt:** a pipeline, made by `dlt.pipeline(…)` | `pipeline`, subkind `pipeline` | `dlt:<pipeline_name>` | None of its own |
| **dlt:** a resource that the pipeline runs | `task` in its pipeline, subkind `resource` | `dlt:<pipeline_name>.<resource>` | `loads` each dbt source whose table it fills, with its child tables (D-ac) |
| **dlt:** its own tables: `_dlt_loads`, `_dlt_version` and `_dlt_pipeline_state` | `task` in its pipeline, subkind `dlt_tables`, made only when a dbt source reads one of them | `dlt:<pipeline_name>._dlt` | `loads` that source (D-ac) |
| **dlt:** its dbt runner: `dlt.dbt.package(pipeline, location)`, with `run_all`, `run` or `test` | `task` in its pipeline, subkind `dbt_package` | `dlt:<pipeline_name>.dbt:<folder>` | `orchestrates` each node that its commands run, by the shared pieces (task 10.3) |
| **Meltano:** a project: `meltano.yml`, with its `include_paths` | None of its own. Its folder starts its IDs | | |
| **Meltano:** a job: an entry of `jobs` | `pipeline`, subkind `job` | `meltano:<project>/job/<job>` | None of its own. The `interval` of each schedule that runs it is its `cron` (L2) |
| **Meltano:** a block in the job's tasks: an extractor and its loader, with any mappers between them, or a plugin's command | `task` in its job, subkind `extract_load` or `command` | `meltano:<project>/job/<job>.<extractor>-to-<loader>`, as Meltano names the block's state, or `meltano:<project>/job/<job>.<plugin>:<command>` | `loads` each dbt source that a stream fills. A dbt utility's command `orchestrates` each node it runs. `task_depends_on` from each block to the next, in the order the job runs them |
| **Meltano:** a schedule with an extractor and a loader, in Meltano's older form | `pipeline`, subkind `schedule`, with the pair as its one task | `meltano:<project>/schedule/<schedule>`, and the task `meltano:<project>/schedule/<schedule>.<extractor>-to-<loader>` | As a block's |
| **OpenLineage:** a job with inputs or outputs | `task` in its root's pipeline, subkind `job` | `<pipeline>.<rest>` (below) | `loads` and `consumes`, by its inputs and outputs (D-ai) |
| **OpenLineage:** a root job. That is the `root` of a job's `parent` facet, or else the job its `parent` names, or else the job itself | `pipeline`. Its subkind is its `jobType.jobType`, lowercased, or else `job` | `openlineage:<namespace>/<name>` | None of its own |
| **OpenLineage:** a dataset, or a run | None. A dataset is its edges' evidence, and a run's events give the evidence its dates | | |

- **What each part of an ID is:**
  - **Airflow's IDs** are unchanged. An asset is not a node: two DAGs that share one are linked by D-y, not through a node of their own.
  - **`<pipeline_name>`** is the `pipeline_name` argument, or else dlt's default: `dlt_` and the stem of the file that calls `dlt.pipeline`.
    - A name that is not known is an unknown on the file, and the pipeline's IDs use the file's path, relative to the workspace, in its place.
    - Two calls with one name, in one file or in several, make one pipeline, as dlt keeps one state for them.
  - **`<resource>`** is the resource's name: its `name=`, or else its function's name. Data that is not a resource, such as a list given to `run`, is named by the `table_name` it is given.
  - **`<folder>`** is the name of the dbt project's folder that `location` names. For a Git URL, it is the repository's name.
  - **`<project>`** is the folder that holds `meltano.yml`, relative to the workspace, or `.` for the workspace folder itself. A Meltano project has no name of its own: `project_id` is a UUID, and only some projects set it.
  - **`<job>`, `<schedule>`, `<extractor>`, `<loader>` and `<plugin>`** are the names that `meltano.yml` gives. A plugin's name is unique in its project.
  - **OpenLineage's `<namespace>` and `<name>`** are the job's own. A job's `<rest>` is its name less its root's name and a dot, when it starts with them, or else its whole name. A job in a namespace other than its root's has `<namespace>/<name>` as its `<rest>`. Two examples:
    - Airflow's job `orders_etl.count_orders`, whose root is `orders_etl` in the namespace `default`, is `openlineage:default/orders_etl.count_orders`.
    - A job with no parent is its own root, so the pipeline `openlineage:default/load_orders` holds the task `openlineage:default/load_orders.load_orders`.
  - **Names are escaped as D-s says:** `%`, `#` and `/` are percent-encoded, so a `/` in an ID is always a separator.
- **Every node sets its `pipeline` property** (S3).
- **What is in the graph:**
  - As in Phase 10, a pipeline is in the graph, with all its tasks and the order between them, when one of its tasks runs dbt, or reads or writes a dbt node's relation. Any other pipeline is counted as `unlinked`.
  - D-y adds Airflow DAGs linked through assets. A DAG is in the graph when it is scheduled on an asset that a DAG in the graph produces. It is also in the graph when it produces an asset that a DAG in the graph is scheduled on.
  - What was not read is never left out without a word (LP-4dz6). Each reader counts what it did not read. In a pipeline that is in the graph, it names in an unknown what it could not read.
- **Origins** (§7.1). All are in protocol 3 already:
  - `dag_static` for Airflow's assets, which the existing scanner reads;
  - `dlt_static`;
  - `meltano`;
  - `openlineage` for a file in the workspace, and `export` for one that comes through the export route (D-ah).
- **Confidence:**
  - a table matched by its full name is `inferred`, and one matched by a unique partial name is `heuristic` (D-q), except where D-aa says otherwise;
  - an order that the code states, such as D-y's or a Meltano job's, is `declared`;
  - an OpenLineage run event's edges are `observed`, and a static job event's are `declared` (D-11). A partial name makes either `heuristic`;
  - a value from a tool's built-in defaults, or from a file that the tool may not read, is `heuristic`, with a note that says where it came from. That covers dlt's default dataset, a `.dlt/config.toml` (D-ad), and the Hub's definition of a Meltano plugin that has no lock file. A value that `meltano.yml` or a lock file gives is the project's own, and is not `heuristic` for that reason.

**Airflow: an asset to a dbt relation** (D-w to D-z). Task 11.3 reads assets in the existing scanner, with the shared evaluator. So an asset made by a function, or in a literal loop, is read as a task is.
- **A URI in its provider's form** names a table. Airflow normalises it first: it lowercases the scheme, and drops a password, a trailing `/` and the fragment. It also sorts the query. Then the parts of its path are the relation's:

| Scheme | URI | Relation |
|---|---|---|
| `postgres`, `postgresql` | `postgres://<host>[:<port>]/<database>/<schema>/<table>` | `<database>.<schema>.<table>`. An empty schema is `default`, as Airflow writes it |
| `mysql`, `mariadb` | `mysql://<host>[:<port>]/<database>/<table>` | `<database>.<table>`. MySQL's database is dbt-mysql's schema |
| `trino` | `trino://<host>[:<port>]/<catalog>/<schema>/<table>` | `<catalog>.<schema>.<table>` |
| `snowflake` | `snowflake://<account>/<database>/<schema>/<table>` | `<database>.<schema>.<table>` |
| `databricks` | `databricks://<host>/<catalog>/<schema>/<table>` | `<catalog>.<schema>.<table>`, lowercased, as the provider does |
| `bigquery` | `bigquery://<project>/<dataset>/<table>` | `<project>.<dataset>.<table>` |
| `redshift` | `redshift://<host>[:<port>]/<database>/<schema>/<table>` | `<database>.<schema>.<table>` |

- **How a URI is matched:**
  - the host, the account and the port are not compared (D-w);
  - the rest is matched as D-q says, with the dbt adapter's case;
  - an outlet is `written` (D-z), and an inlet `consumes` the node it names.
- **Anything else** follows D-x.
- **An `Asset.ref`** names an asset by its name or its URI. This covers `@asset`'s inlets and a schedule's `Asset.ref`. The reader looks for the asset with that name or URI in the scanned DAG folders, and its URI then decides, as above. A name that no asset has is read as an asset with only a name (D-x).

**dlt: two modules, one import.** `import dlt` is one of two libraries:
- **Databricks' pipelines,** whose module Phase 10 reads as its stub, `databricks-dlt` 0.3.0, has it (D-r). On Databricks, the runtime routes `import dlt` to this module with an import hook, even where dlthub's is installed ([Databricks' knowledge base](https://kb.databricks.com/libraries/dltimportexception-error-when-importing-the-dlt-module)). Databricks now recommends `from pyspark import pipelines as dp`, which is Databricks' alone.
- **dlthub's data load tool,** `dlt` on PyPI. The pin is 1.33.0, released on 2 December 2026, the newest that was two weeks old on 20 December, as D-r's were. Its module's `__all__` holds `pipeline`, `run`, `attach`, `source`, `resource`, `transformer`, `defer`, `destination`, `sources`, `destinations`, `dbt`, `dataset`, `config`, `secrets`, `state`, `current`, `mark`, `hub`, `progress`, and the types `Schema`, `Pipeline`, `Relation` and `Dataset`.
- **What tells them apart.** An import scan cannot, since the import is the same. The names a file uses on the module can, because the two pins share none.

**D-v: which `dlt` a file imports.** Recommended, and approved:
- **A pipeline's source is Databricks'.** A file that a Databricks bundle's pipeline names as a source is read as Databricks' code, as the runtime would load it. The dlt reader does not read it. Phase 10's reader is unchanged: it finds its files through the bundle, never by their imports.
- **Otherwise the names decide.** Any other file that imports `dlt` is dlthub's code if it uses one of dlthub's names on the module and none of Databricks'. dlthub's names include `dlt.pipeline(...)`, `@dlt.resource` and `from dlt.sources.rest_api import rest_api_source`. Databricks' include `@dlt.table`, `dlt.read` and `@dlt.expect`.
- **Dagster's integration of dlt** is dlthub's: a file that imports `dagster_dlt`, or the older `dagster_embedded_elt.dlt`, is read. Its `@dlt_assets(dlt_source=…, dlt_pipeline=…)` is a run of the source by the pipeline, as `DagsterDltResource.run` makes it (dagster-dlt 0.29.35). The held-out corpus showed such runs missed, with nothing said (LP-jd7k).
- **A file that uses both** is an unknown in the dlt reader, which names one name of each. No file can be both, because on Databricks one of the two imports fails.
- **A file that uses neither** is nobody's, so nothing is read and nothing is said. This is the case when a file imports `dlt` and uses no name on it.
- **A file with Databricks' names and no bundle** is a pipeline made outside a bundle. Neither reader reads it, as Phase 10 already does.
- **The alternative** is to decide by the project: a `.dlt` folder, or `dlt` in the project's dependencies. That fails in a repository that has both. dlthub has a Databricks destination, so a repository can load with dlthub into Databricks and build on it with Databricks' pipelines.

**dlt: what a resource loads** (D-aa to D-ad). Once D-v says that a file is dlthub's, task 11.4 reads its code with the shared evaluator. It never imports the code.
- **The table** is, in order:
  - the resource's `table_name=`, or a later `apply_hints(table_name=…)`;
  - `table_name=` on `run`;
  - or else the resource's name.
  - A `table_name` that is a function gives tables that are known only when it runs, and so does `dlt.mark.with_table_name`. Either is an unknown on the task.
- **The resource's name** is its `name=`, or else its function's name, as dlt names it (`name or get_callable_name(f)`). A `name=` that is not known, or a function dlt calls for it when the resource runs, leaves the name an unknown: it is not taken to be the function's (LP-o1sl).
  - A decorator is dlt's when it is written as dlt's, when it is a name bound to `dlt.resource(…)`, or when it calls a function of the file that returns `dlt.resource(…)`, as `@_resource_for(table_name)` does. That call is worked out without records.
- **The dataset** is, in order:
  - `dataset_name=` on `run`, or else on `dlt.pipeline`;
  - or else the one in `.dlt/config.toml` (D-ad);
  - or else dlt's default: the pipeline's name followed by `_dataset`.
  - A `dataset_name_layout` in the configuration is applied.
  - With `dev_mode=True`, each run adds a suffix of its own to the dataset, so the pipeline is an unknown.
- **The naming convention normalises both.** It is snake case, unless the configuration or the destination names another: `direct`, `duck_case`, `sql_ci_v1`, `sql_cs_v1` or `s3_tables`.
  - Each convention is applied as its module at the pin does. That includes shortening a name that is longer than the destination allows.
  - A convention of the project's own is an unknown.
  - Snake case:
    - trims a name;
    - turns `+` and `*` into `x`, `-` into `_`, `@` into `a` and `|` into `l`;
    - turns any other character that is not a letter or a digit into `_`;
    - breaks camel case into snake case, and lowercases it;
    - puts `_` before a leading digit, and turns trailing `_` into `x`;
    - collapses runs of `_`.
- **A schema other than the pipeline's default** writes into `<dataset>_<schema>`, but only when `use_single_dataset` is false. It is true by default, so every schema writes into the dataset.
- **The destination** decides what case the warehouse keeps.
  - The match uses the dbt adapter's case (D-q), so only a case-sensitive naming convention changes a match.
  - `destination="filesystem"` and the vector stores load no table that dbt reads, so such a pipeline is `unlinked`.
- **The database is never known.** dlt takes it from the destination's credentials, which are never read. So the name is `<dataset>.<table>`, matched as D-aa says.
- **`rest_api_source` and `sql_database`** are read where their configuration is literal:
  - a REST API resource is named by its `name`, which is a string or a dict's key, and gets its `table_name` when one is given;
  - `sql_database(schema=…, table_names=[…])` and `sql_table(table=…, schema=…)` make one resource for each table, named after it;
  - `sql_database` with no `table_names` loads every table the database has (D-ab);
  - what they read is in the source database, which is never known, so the read gives no edge.
- **What is never read:** `.dlt/secrets.toml`, environment variables and `.env`.
- **dlt's dbt runner.** `dlt.dbt.package(pipeline, location, …)` runs the dbt project at `location`, with the pipeline's destination and dataset.
  - `run_all` runs `deps`, then the source tests if a selector is given, then `seed`, then `run`. `run` and `test` run what their `cmd_params` say.
  - A location in the workspace that is the dbt project LineagePilot reads gives `orchestrates` edges, by the shared pieces.
  - A Git URL, or another project, is `remote_manifest`, as in Phase 10.
  - The dbt task needs no order of its own. Its `orchestrates` edges, and the resources' `loads` edges, already put the dbt models after the tables they read.

**Meltano: a stream to a table** (D-aa, D-ab and D-ae to D-ag). Task 11.5 reads three things: `meltano.yml`, the files its `include_paths` name, and the lock files in `plugins/`. It reads the YAML with the usual bounds, and the lock files through `safe_json`. Nothing else in the project is read: never `.env`, and never `.meltano/`.
- **The environment** is D-ae's. Its `config` and extras are laid over the plugin's, as Meltano does.
- **The streams** come from the extractor's `select` extra:
  - each pattern is `<stream>.<property>`; a `!` before it excludes; and `*`, `?` and `[…]` are wildcards;
  - a pattern whose stream part has no wildcard names that stream;
  - a wildcard in the stream part, as in the default `*.*`, gives streams known only from the tap's catalog. When the `catalog` extra names a file in the workspace, that catalog is read. When the tap is one whose config names every stream it sends, such as Widen's `tap-rest-api-msdk` with its `streams` setting, the rules pick among those (LP-8c3m). Otherwise D-ab applies;
  - the `metadata` extra's `selected` and the `select_filter` extra are applied as Meltano applies them.
- **A stream's name** is its `tap_stream_id`. A database tap's is `<schema>-<table>`, and the loaders split it at the `-`.
- **The extractor's namespace** is the `namespace` in its lock file.
  - With no lock file, it is the Hub's, at the pin, or else the plugin's name with `-` as `_`. Either is `heuristic`, since `meltano add` would take the Hub of its own day.
  - A plugin with `inherit_from` has its own name with `-` as `_`, as Meltano gives it.
- **Variables in a setting:**
  - `$MELTANO_EXTRACT__LOAD_SCHEMA` is the extractor's `load_schema` extra, which defaults to `$MELTANO_EXTRACTOR_NAMESPACE`, the namespace;
  - `$MELTANO_PROJECT_ROOT` is the project's folder, and `$MELTANO_ENVIRONMENT` is the environment;
  - any other variable comes from the shell or from `.env`, so a setting that holds one is an unknown.
- **The loader's rule gives the schema and the table** (D-ag):
  - **singer-sdk's SQL sink.** The table is the stream name's last `-` part, or the whole name if it has none, conformed:
    - characters other than letters, digits, `_`, `-`, `.` and spaces are removed;
    - the name is lowercased and trimmed;
    - `.`, `-` and spaces become `_`;
    - a leading digit `n` becomes the `n`th letter, counting `a` as 0.
    - The schema is `default_target_schema` when it is set. Otherwise it is the stream name's second-to-last part, conformed, when the name has two or three parts.
  - **MeltanoLabs' `target-snowflake`:**
    - the table is the SDK's, upper-cased. With `use_raw_stream_names`, it is the whole stream name, conformed and upper-cased;
    - the schema is the SDK's, or else the `schema` setting, upper-cased;
    - the database is the `database` setting, upper-cased.
  - **z3z1ma's `target-bigquery`:**
    - the table is the whole stream name, lowercased, with each character other than `a` to `z`, a digit or `_` as `_`;
    - the dataset is the `dataset` setting.
  - **PipelineWise's targets:** transferwise's `pipelinewise-target-snowflake` and MeltanoLabs' `target-duckdb`. They split the stream name at `-`:
    - two parts are a schema and a table;
    - three or more are a catalog, a schema, and the rest joined by `_` as the table;
    - one part is a table.
    - The table has `.` and `-` as `_`, and is lowercased.
    - The schema is `schema_mapping`'s `target_schema` for the stream's schema, or else `default_target_schema`.
- **Mappers.** A mapper in the block, or `stream_maps` in an SDK plugin's config, can change the streams, when it is literal:
  - `__alias__` renames a stream;
  - `__source__` adds one;
  - any other mapper is an unknown on the block.
- **A dbt utility,** such as `dbt-snowflake` or `dbt-postgres`, runs the project in its `project_dir` setting, which defaults to `$MELTANO_PROJECT_ROOT/transform`.
  - Each command runs what its `args` say. The commands are in `meltano.yml`, or else the lock file, or else the Hub's definition at the pin.
  - The project is matched as dlt's dbt runner's is.
- **The schedules:**
  - a schedule with a `job` sets the job's `cron` (L2);
  - an older schedule, with an `extractor` and a `loader`, is a pipeline of its own;
  - a `transform` other than `skip` runs Meltano's legacy dbt transformer, which is an unknown.
- **An extractor that no job or schedule runs** follows D-af.

**OpenLineage: a dataset to a dbt relation** (D-w, D-ah and D-ai). Task 11.6 reads each file through `safe_json`, with a size cap per file. A file holds one event or a list of events in JSON, or one event to a line in JSON Lines. A URL in a facet is data, and is never followed.
- **The events:**
  - a `RunEvent`'s inputs and outputs are `observed`, whatever its `eventType`, since a `START` often names what a `COMPLETE` does not repeat;
  - a `JobEvent`'s are `declared`;
  - a `DatasetEvent` declares a dataset with no job, so it has no edges. Its `symlinks` facet is applied to the same dataset in the file's job events.
- **Each job's edges** are the union of its events'.
  - Each edge's evidence names the file, and the newest `eventTime` that showed the edge.
  - The review states each file's newest event's date, as it does an export's (§6.8).
- **A dataset's namespace and name give the relation:**

| Platform | Namespace | Name | Relation |
|---|---|---|---|
| Snowflake | `snowflake://<organization>-<account>`, or an older account locator | `<database>.<schema>.<table>` | The same |
| BigQuery | `bigquery` | `<project>.<dataset>.<table>` | The same |
| Databricks | `unitycatalog://<host>[:<port>]`, or `databricks://<host>`, as Airflow's Databricks provider writes it | `<catalog>.<schema>.<table>` | The same |
| Postgres | `postgres://<host>:<port>` | `<database>.<schema>.<table>` | The same |
| Redshift | `redshift://<cluster>.<region>:<port>` | `<database>.<schema>.<table>` | The same |
| Trino | `trino://<host>:<port>` | `<catalog>.<schema>.<table>` | The same |
| Athena | `awsathena://athena.<region>.amazonaws.com` | `<catalog>.<database>.<table>` | The same. dbt-athena's database is the catalog, and its schema is the Athena database |
| SQL Server and Fabric | `mssql://<host>:<port>`, `fabric-warehouse://<endpoint>` | `<database>.<schema>.<table>` | The same |
| Hive | `hive://<host>:<port>` | `<database>.<table>` | `<schema>.<table>`, as dbt-spark names it |

- **How a dataset is matched:**
  - by D-q's rules, without comparing the host (D-w);
  - a name matched in full keeps its event's confidence, and one matched in part is `heuristic`.
- **A file's path names no table.** That covers `s3`, `gs`, `abfss`, `wasbs`, `dbfs`, `hdfs` and `file`. Its `symlinks` facet may name one:
  - an identifier of type `TABLE` is matched by its own namespace's rule. This is how the Spark integration names the table behind a path;
  - the dataset's own name is tried first;
  - several `TABLE` identifiers that match different relations are an unknown (D-m).
- **Any other namespace** names no table that dbt reads, so its datasets are counted, not matched.
- **An output into a dbt model's relation** is D-u's unknown, as it is for any tool that writes a model's table and does not run dbt (D-z).
- **What run events can miss.** Run events usually come from production, while the manifest is usually built for a development target. So a model's relation often has a different database or schema in each. Such a name matches nothing, and is counted as `unmatched`, not linked. A source's name is the same in both, so its `loads` edges still match.
- **What is not read:** the `columnLineage` facet, since Phase 11 adds no column edges, and every facet not named here.

**Decisions, approved on 22 December 2026 as recommended.** D-v is above.
- **D-w: the host is not compared.**
  - Recommended: only the database, schema and table are compared. An Airflow URI's host, account and port are not, and nor is an OpenLineage namespace's.
  - Why: the manifest records no host. The dbt profile does, but it is never read, as it may hold secrets.
  - The alternative is to compare the host with the profile's, which would mean reading `profiles.yml`.
- **D-x: an Airflow asset that is not in a provider's form.** Recommended:
  - a name of two or three parts joined by dots, with no scheme (`raw.orders`), is matched as a table name, `heuristic`;
  - a URI with a table scheme, but not in its provider's form, such as `snowflake://acct/db.schema.table`, is matched by its path in the same way, `heuristic`. Its note says that Airflow refuses it where the provider is installed;
  - these name no table: a single word, an `x-` scheme, a file or an object store (`file`, `s3`, `gs` and the like), and an `AssetAlias`, whose assets are known only when it runs. The task lists them, with no edge.
  - The alternative is to match a single word too, as `heuristic`. An asset named `orders` is often the table, but as often a file or a report, so this would add false links.
- **D-y: DAGs scheduled on assets.** Recommended:
  - `task_depends_on`, `declared`, from each task whose outlets hold one of the assets to the DAG scheduled on it. This is the edge that Databricks' `run_job_task` has to its job.
  - Two assets are one when their normalised URIs are the same. An `Asset.ref` matches by the name or URI it gives.
  - Either DAG puts the other in the graph. So the review can show the ingestion DAG before the dbt DAG it triggers, and the reverse-ETL DAG after it.
  - A schedule on an asset that no task in the workspace produces is only named, in the DAG's `schedule` property.
  - The alternative is the property alone, with no edges, which leaves the order out of impact.
- **D-z: a write into a dbt model's relation.** Recommended:
  - an Airflow outlet is `written`, so it `orchestrates` a model, as Airflow's SQL operators do (U2). An outlet is most often on the task that runs dbt;
  - a dlt resource, a Meltano stream or an OpenLineage job that writes a model's relation is D-u's unknown, since none of them runs dbt.
  - The alternative is D-u's unknown everywhere.
- **D-aa: a name without its database.** Recommended:
  - in the dlt and Meltano readers, a schema and table that exactly one relation ends with is `loads`, `inferred`, when the tool's code, `meltano.yml` or a lock file gives them. dlt and most loaders take the database from credentials that are never read, so a missing database there is not a guess;
  - a table alone, with no schema, stays `heuristic`, and several matches stay an unknown (D-m);
  - D-q is unchanged for the other readers.
  - The alternative is D-q as it is, which makes every dlt and Meltano link `heuristic`.
- **D-ab: tables known only when it runs.** This covers a Meltano extractor selected by a wildcard, with no catalog in the workspace, and `sql_database` with no `table_names`. Recommended:
  - each loads every dbt source in its target schema that nothing else loads by name, `heuristic`. A note says that the tables come from the tap's catalog or from the database;
  - for Meltano, "by name" takes in every stream another extractor names, even one that no job runs, whose loader is not known. The held-out corpus showed a `*.*` block credited with another extractor's streams, four false links (LP-8c3m);
  - with no known schema, it is an unknown.
  - The alternative is an unknown in every case. But one schema per extractor (`tap_github` for `tap-github`) is the convention, so the heuristic is usually right, and the unknown would hide the default case, `*.*`.
- **D-ac: dlt's child tables and its own tables.** Recommended:
  - a dbt source on `<table>__<child>`, in the resource's dataset, reads a child table that dlt makes from nested data. That is `loads`, `heuristic`, as the data's shape is not read. The exception is when `max_table_nesting`, on the resource or its source, is below the number of `__` in the name;
  - a source on `_dlt_loads`, `_dlt_version` or `_dlt_pipeline_state` is loaded by the pipeline's `._dlt` task, which is made only then. So the review's Upstream section does not say that nothing loads it.
  - The alternative is to link neither: child tables unlinked, and dlt's own tables either unlinked or loaded by every resource.
- **D-ad: dlt's configuration.** Recommended:
  - read `.dlt/config.toml` in the script's folder, or else in the nearest folder above it, up to the workspace. That is where `dlt init` puts it;
  - read it only for the arguments of `dlt.pipeline` that the code leaves out, and for the naming convention. Task 11.4 takes the keys dlt 1.33.0 resolves for them, and their sections, from dlt's source;
  - a value from the file is `heuristic`, since dlt reads the `.dlt` folder of whatever folder it is run from, and an environment variable comes before the file;
  - never read `secrets.toml`, environment variables or `.env`.
  - The alternative is the code alone, which makes a dataset set only in the configuration an unknown.
- **D-ae: Meltano's environment.** Recommended:
  - the one Meltano's CLI uses when none is given: `default_environment`, which `meltano init` sets to `dev`. With none, the top-level values are read alone;
  - the review names the environment;
  - values that only another environment sets are not read.
  - The alternative is an environment named `prod` or `production`, when there is one. That is closer to what runs, but further from the manifest, which is usually built for development, as D-o says for bundles.
- **D-af: an extractor that no job or schedule runs.** Many projects run `meltano run <extractor> <loader>` from a script, a CI workflow or Airflow, and this reader does not read those. Recommended:
  - in a project with one loader, each such extractor is paired with that loader, `heuristic`. The pair is a task of the pipeline `meltano:<project>/plugins`, subkind `project`, with the ID `meltano:<project>/plugins.<extractor>-to-<loader>`. Its note says that nothing in the project says it runs;
  - in a project with several loaders, each such extractor is an unknown on that pipeline, which names the loaders.
  - The alternative is to read only jobs and schedules, and count the rest as `unlinked`. That fails the exit criterion (§6.7) for every project without a job.
- **D-ag: which loaders.** Recommended:
  - the five rules above, each checked against its source at the pin, for the variants they name;
  - another loader built on singer-sdk's SQL sink, which does not override the sink's naming, gets the SDK's rule once task 11.5 has checked its source at a pinned version and added it to the list. The Hub's default variants of `target-postgres`, `target-redshift`, `target-athena` and `target-mssql` are checked first;
  - until then, a block whose loader is not on the list is an unknown that names the variant.
  - The alternative is the SDK's rule for every loader, `heuristic`. That would give wrong names for loaders such as BigQuery's, whose rule differs.
- **D-ah: where OpenLineage files are found.** Recommended: both routes, in turn.
  - **Now, in task 11.6:** the setting `lineagePilot.openlineage.paths`, resource-scoped and bounded as the other readers' settings are, by default `["."]`.
    - In those folders, a JSON or JSON Lines file is read when its name, or the name of a folder it is in, has `openlineage` in it, in any case: `run.openlineage.jsonl`, `openlineage_events.json`, or `events.jsonl` in `openlineage_events/`. Until LP-bbm1 the name had to end with `.openlineage.json` or `.openlineage.jsonl`, or the folder be named `openlineage`, and the held-out corpus's other names were missed.
    - Its first event must have an OpenLineage `schemaURL`.
    - The origin is `openlineage`.
    - This is the route for static job and dataset events, which are written to sit beside the code. It is also the route for run events that a team chooses to commit.
  - **Later, with W.12's route:** the setting `lineagePilot.exports.openlineage`, machine-scoped, for a file of run events outside the workspace, such as the output of the OpenLineage client's file transport. Its origin is `export`, and the review states its date (§6.8).
  - The alternative is the export route alone. Task 11.6 would then wait for W.12, which has not started, and static events, which belong in the repository, would need a machine setting.
- **D-ai: OpenLineage events from tools that LineagePilot already reads.** Recommended:
  - an Airflow job adds its datasets to the Airflow reader's task as `observed` edges, with no node of its own. That is a job whose `jobType.integration` is `AIRFLOW`, and whose name is `<dag_id>.<task_id>` of a task the reader has. So a run can confirm a link that the code gives only as `heuristic`;
  - a job whose integration is `DBT` is counted, not read, since the manifest already says what dbt builds;
  - any other job is a node.
  - The alternative is a node for every job, which would show each Airflow task twice.

**The settings:**
- **The new readers:** `lineagePilot.dlt.paths`, `lineagePilot.meltano.paths` and `lineagePilot.openlineage.paths`. Each is resource-scoped and bounded as `lineagePilot.dagster.paths` is, and each is `["."]` by default.
- **What each looks for in those folders:**
  - the dlt reader finds its files by D-v;
  - the Meltano reader finds each `meltano.yml`;
  - the OpenLineage reader finds the files D-ah names.
- **Airflow's assets** are read in `lineagePilot.airflow.dagFolders`, as its DAGs are.

### 7.2 The reader contract

Every reader is a module under `lineagepilot_core.readers.<tool>`, and declares the following:

| Part | Contract |
|---|---|
| Discovery | A relative glob setting, `lineagePilot.<tool>.paths`, resource-scoped and bounded like `dagFolders`. Its defaults find the tool's marker files (`defs.yaml`, `databricks.yml`, `*.lkml`, `*.SemanticModel/`, `.github/workflows/`). When nothing is found, the reader says where it looked. A reader that takes other settings names them in `settings`, and is given those the client sent (task 9.3: `lineagePilot.looker.sqlDialect`). |
| Reading | In a child process with a time limit and a memory limit, through `safe_io`. It reads only regular files inside the workspace, with size caps, bounded YAML and evaluation budgets. It works in Restricted Mode, because reading is all it does. Work whose cost has no useful bound, such as parsing SQL, is done here, and the linker is given what it found: Lightdash's linker parsed its fields' SQL in the server until LP-1l6. |
| Linking | Against the loaded manifest's graph. Links are by dbt ID, by selector (through the shared engine), by relation name (a full name is `inferred`, a unique partial name is `heuristic`), or by a key specific to the tool, such as a Dagster asset key. An unknown that may hide a read of something other than its subject says where impact lists it (`graph.unknown_scope`, task 9.3). The language server links a scan from the file the child process wrote, decoding each list a batch at a time as the linker takes its records, so a linker takes each list a record at a time and keeps no more of a record than it needs (LP-ey9). |
| Output | Nodes, edges with evidence, and named unknowns at the call site, each with a category, one line of explanation and how to answer it in the annotation file. Also a record of what was read. |
| Lifecycle | Composed on top of the graph, never stored in a snapshot. It runs again when its files change or a new manifest arrives, and it is released after linking, to free memory. |
| Evidence of quality | Fixtures for each pattern; a conformance test against the tool itself where one is possible; and a held-out corpus before any claim about quality. |

`UnknownCategory` becomes shared, with additions specific to each tool.

### 7.3 Annotation file

`.lineagepilot/airflow.yml` becomes `.lineagepilot/lineage.yml`, and `airflow.yml` keeps working.
- `pipelines` takes a `tool`, which defaults to `airflow` for compatibility.
- A new `consumers` section declares what reads a model when no file says so, such as a Tableau workbook or a notebook. It works like a dbt exposure, but for any tool, and can name columns.
- A task's `produces:` of a dbt source, or of a table that is a source's relation, is a `loads` edge: the task writes what the source reads. Its `produces:` of a model stays `orchestrates`, since the task runs the model. An Airflow SQL task's write into a source is `loads` too. Decided 13 December (LP-7yh); done in LP-d1q. A table that dbt builds, as a seed can, and a source reads is the source's, for a write; a name both share, such as a bare `raw_orders`, is an unknown, as any ambiguous name is.

```yaml
path_map:
  /usr/local/airflow/dbt: .
pipelines:
  - pipeline_id: finance_gl
    tool: airflow                    # the default, for compatibility
    owner: finance-eng
    tasks:
      - task_id: load_gl
        consumes: [model.finance.stg_accounts]
        produces:
          - urn: analytics.facts.gl
            operation: insert
consumers:
  - id: tableau:finance/gl_overview
    tool: tableau
    owner: finance-analytics
    consumes:
      - model.finance.fct_gl
      - model.finance.fct_gl#amount   # a column, optional
acknowledged:
  - file: dags/factory.py
```

### 7.4 Protocol and the editor

- **Requests.**
  - `lineage/pipelines` replaces `lineage/airflow`. Its parameters are `nodes` and an optional `tools`.
  - `lineage/consumers` takes `nodes`, and returns the consumers with how they read each node and which columns they use.
  - `lineage/airflow` stays for one protocol version, through the negotiation in design §9.
- **Status.** `lineage/status` reports, for each reader, what it found, read and linked, its unknowns, and any failure.
- **Tree views.** The **Airflow** view becomes **Pipelines**, grouped by tool. A new **Consumers** view lists what reads the active file's nodes.
  - **A file a reader read** shows what was read in it: a DAG file its own DAGs and tasks in **Pipelines**, and a LookML view or a TMDL table what reads it in **Consumers**. A file with dbt nodes is asked about those alone, as before. Such a file beside the project, at the repository's root, is served by the projects of its workspace folder, the nearest first, whose graph has it (U3).
- **CodeLens.** For example: `↓ 14 models · 3 tasks (Airflow 2, Dagster 1) · 4 consumers (Looker 3, Power BI 1) · 1 exposure`.
- **Graph webview.** The new kinds appear with their tool's name as a plain label. There are no vendor logos, which would raise trademark questions. The filters cover kind and tool.

### 7.5 The review

The Markdown gets these sections, in this order:
1. What changed.
2. dbt: models, exposures and the semantic layer.
3. Pipelines that run them, grouped by tool and then by pipeline.
4. Consumers, grouped by tool. Each consumer lists the fields that break, at column level where lineage was traced.
5. Upstream, when a source or an ingestion file changed. A changed source lists its loaders (LP-b1i); a changed ingestion file waits on files beside the dbt project (U3).
6. Owners, across tools.
7. Unknowns, grouped by tool, one line each, with the annotation that answers each one.

Determinism, escaping and the cut at 65,536 characters (design §8) apply to every section. The cut keeps a count for each section, so a long Power BI list cannot push the Airflow rows out of the review.

---

## 8. What does not change

- No network connections, no telemetry, stdio only. The export-file route keeps this promise.
- Workspace files are untrusted input. Python is read as syntax and never imported or run. The marker-file test (design §10) extends to every reader of Python.
- Restricted Mode reads everything, and nothing new runs anything.
- Output is deterministic, golden files pin it, and the CLI and the panel agree.
- Every unknown is shown, and no `unknown` turns into a pass.

### 8.1 New inputs, new controls

| Input | Control |
|---|---|
| Python (Dagster, dlt, Spark Declarative Pipelines) | The DAG scanner's safe evaluator and budgets, now shared, with 64 MB read in a scan (LP-3h5). Never imported. |
| YAML (components, bundles, workflows, Meltano, Lightdash) | `safe_yaml`, with budgets on aliases and depth. Values are capped before they go into a message. |
| LookML | A bounded parser, with caps on file size, nesting depth and string length. |
| TMDL and Power Query M | A line-oriented TMDL reader with caps. M is never evaluated: only navigation steps and literal native queries are recognised. |
| JSON (PBIR, OpenLineage, exports) | The existing bounded JSON reading, with a size cap per file. URLs in OpenLineage facets are data, never followed. |
| Paths in these files (`project_dir`, `include`, `project_directory`) | Followed only inside the workspace, and checked as strings before any filesystem call (design §10). |
| Text from these files that reaches the review | The review's Markdown rules (design §8): code spans, escaping, broken-up mentions, control characters removed. |
| New settings | `paths` settings are resource-scoped and bounded. Export paths are machine-scoped and listed in `restrictedConfigurations`. |
| New bundled dependencies | Pure Python, pinned by hash and checked by the bundler. `npm audit` and `pip-audit` run as they do now. |

### 8.2 Budgets

The design's budgets must hold with every reader turned on:
- warm start within 1 s;
- CodeLens within 100 ms at p95;
- impact within 300 ms;
- the server within 500 MB.

A review of 100 changed models, with every reader on, must also stay within the 300 ms set for impact. Each reader's own scan budget is set in the first week of its phase, from measurement on a heavy fixture, with the DAG scan as the reference (5.1–6.6 s cold, design §11). `server_budgets.py` grows a section for each reader, as it did for Phase 5. Task 7.10 measured them with Airflow and the semantic layer on, at 5,000 models: every budget holds, and a review of 100 changed models takes 250–258 ms (design §11).

---

## 9. Testing and evidence

- **Fixtures for each pattern**, made with the real tool where possible:
  - dagster-dbt computes the expected asset keys;
  - the Power BI Projects are written by hand from Microsoft's documentation and published schemas, and are marked unconfirmed until someone opens and saves them in Power BI Desktop, which runs only on Windows, before 0.5.0 (decided 26 November 2026, LP-253.6);
  - `lkml` checks the LookML;
  - Databricks' published bundle schema checks the bundles.
- **Conformance tests against the tool**, in CI, as `selector_conformance.py` does for dbt selectors.
- **A held-out corpus for each reader**, under `corpus/<tool>/`, labelled blind before tuning. The miss rate and false positives are reported. The target is at least 10 repositories; where public examples are fewer (likely for Power BI Projects), the result says so.
- **An extended acceptance scenario** on `fixtures/impact-shop`. Rename the mart column, then confirm that:
  - the review lists the downstream models, the exposure, the metric, the Airflow task, the Dagster job and its downstream asset, the Looker dimension and explore, the Power BI column and report page, the Lightdash chart, and the owners;
  - one unreadable item per tool appears under Unknowns;
  - Restricted Mode shows all of it and runs nothing.
- **Coverage gates are unchanged**: at least 80% for the core, and at least 75% for the extension and the webview.

---

## 10. Gate G2 (after Phase 9)

Continue widening, into phases 10 and 11, only if all three of these hold:

1. **Measured quality.** Dagster, Looker and Power BI each have a held-out miss rate measured and reported, and false positives make up at most 2% of links. The Airflow scanner had none; one wrong link in 50 is the ceiling.
2. **Use.** At least 3 teams whose stack includes Dagster, Looker or Power BI paste reviews into real pull requests, over four weeks.
3. **Value.** At least one team reports that a row from a tool other than dbt or Airflow changed a decision.

Otherwise, stop widening and deepen what exists: miss rates, and column-level consumers. Or reorder the remaining phases using what the teams said they run.

---

## 11. Decisions proposed

These continue the numbering of design section 15. D-6 (how far to support Fusion) is unchanged. All seven were approved as proposed on 16 November 2026.

| # | Decision | Recommendation |
|---|---|---|
| D-8 | How tools are chosen | By popularity with dbt teams, weighted towards tools whose definitions are declarative files in the repository (section 5). |
| D-9 | The graph model | Generic `pipeline`, `task` and `consumer` kinds, each with a `tool` field. New edges `loads`, `consumes` and `part_of`. Airflow IDs unchanged. |
| D-10 | Tools that live in a service | Read an export file the user makes; never connect. |
| D-11 | Evidence from runs | Add the confidence `observed`, for facts from records of runs (OpenLineage run events, exports of query history). |
| D-12 | Live connectors | Open. Recommendation: none in phases 7–11. Revisit if the export route proves too awkward in use. |
| D-13 | A second transformation framework | None in phases 7–11 (section 6.9). |
| D-14 | The annotation file | `.lineagepilot/lineage.yml`, with `airflow.yml` still read. |

---

## 12. Risks

| Risk | Likelihood / impact | Mitigation |
|---|---|---|
| Breadth spreads a weak scanner thin | High / High | The entry conditions (section 6.2), a held-out corpus for each reader, and Gate G2. |
| Fivetran and dbt Labs ship cross-tool lineage in the dbt extension | Medium / High | Lead with the tools outside that stack (Dagster, Databricks, Looker, Power BI) and with the review in the pull request. Stay neutral and offline. |
| Astronomer or Dagster bring runtime lineage into the editor | Medium / Medium | Runtime lineage sees only runs; the review sees the branch. Read their OpenLineage output (Phase 11) rather than compete with it. |
| Tool formats change (PBIR in preview, Dagster components, dbt v2's extra fields) | High / Medium | Pin supported versions for each reader, as the Cosmos mapping is pinned. A format the reader does not know is an unknown, not a guess. Conformance tests against the tool run in CI. |
| Each reader adds attack surface | Medium / High | Section 8.1, the security checklist in the definition of done, and hostile fixtures for each reader. |
| Each reader adds memory | Medium / Medium | Child processes, releasing results after linking, and budgets measured in each phase. LP-dtt comes first. |
| Popularity proxies mislead | Medium / Medium | Ask the beta teams what they run, and reorder phases 8–11 by the answer. |
| Maintaining many readers outgrows one engineer | High / Medium | Declarative tools first, and a shared reader contract. Drop a reader whose corpus result is poor rather than carry it. |
| Trademarks | Low / Medium | Tool names in plain text only, with no logos. The trademark search before the public release covers the new names in the interface. |

---

## 13. Open questions for the product owner

1. Should the beta's weekly check-in form ask now which orchestration, BI and ingestion tools each team uses? The phase order would then rest on the beta's answer, not only on download counts.
2. Power BI's users are mostly Microsoft-stack enterprises, and Power BI Projects are opt-in for them. Is that an audience the product wants? The alternative is Phase 9 with Looker and Lightdash only. **Answered 26 November 2026: Power BI stays in Phase 9, last.**
3. Does the CI GitHub Action from the backlog, the possible paid tier, come before, alongside or after phases 7–11? Every phase reaches `lineagepilot review`, so every phase also reaches the Action. **Answered 16 November 2026: after.**
4. D-12: is the no-network promise permanent, or a default that a user can turn off?

---

## Sources

Downloads and stars were measured on 11 November 2026. The other sources were read the same day.

- **[N1]** Fivetran and dbt Labs complete their merger (TechTarget): <https://www.techtarget.com/data-technologies/news/366643590/Fivetran-DBT-Labs-complete-merger-to-form-data-layer-for-AI>
- **[N2]** Fivetran to become steward of Great Expectations: <https://www.fivetran.com/press/fivetran-to-become-steward-of-the-great-expectations-open-source-community-and-gx-core-project>, and Great Expectations' own update: <https://greatexpectations.io/blog/an-update-from-great-expectations/>
- **[N3]** Fivetran contributes SQLMesh to the Linux Foundation: <https://www.fivetran.com/press/fivetran-contributes-sqlmesh-to-the-linux-foundation-to-advance-open-data-infrastructure>
- **[N4]** State of Airflow 2026: <https://www.astronomer.io/blog/state-of-airflow-2026>
- **[N5]** dbt Labs, 2026 State of Analytics Engineering: <https://www.getdbt.com/resources/state-of-analytics-engineering-2026>
- **[N6]** dbt VS Code extension features: <https://docs.getdbt.com/docs/dbt-extension-features>
- **[N7]** Upgrading to dbt v2 (manifest compatibility): <https://docs.getdbt.com/docs/dbt-versions/core-upgrade/upgrading-to-v2>
- **[N8]** Astro features, Observe: <https://astronomer.io/product/features/#observe>, and lineage-first orchestration with Astro Observe: <https://llms.astronomer.io/lineage-first-orchestration-airflow-astro-observe>
- **[N9]** Dagster dbt component: <https://docs.dagster.io/integrations/libraries/dbt/dbt-component>, and column-level lineage: <https://docs.dagster.io/guides/build/assets/metadata-and-tags/column-level-lineage>
- **[N10]** Recce: <https://pypi.org/project/recce/>
- **[N11]** OpenLineage static lineage: <https://openlineage.io/blog/static-lineage/>
- **[N12]** Apache Spark 4.1.0 release: <https://spark.apache.org/releases/spark-release-4.1.0.html>, and the Lakeflow Declarative Pipelines Python reference: <https://docs.databricks.com/aws/en/dlt/python-ref>
- **[N13]** TMDL general availability: <https://powerbi.microsoft.com/en-gb/blog/announcing-general-availability-of-tabular-model-definition-language-tmdl/>, and a guide to the PBIP format: <https://www.red-gate.com/simple-talk/featured/power-bi-project-pbip-format-guide/>
- **[N14]** Ramp, BI software spend, Q2 2025: <https://ramp.com/data/data-science-business-intelligence-software-q2-2025>, and web-usage share of BI tools: <https://www.wmtips.com/technologies/bi/>
- **[N15]** Fivetran, a Leader in the 2026 Gartner Magic Quadrant for Data Integration Tools: <https://www.fivetran.com/blog/fivetran-recognized-as-a-leader-in-the-2026-gartner-r-magic-quadrant-tm-for-data-integration-tools>
- **[N16]** Download and star counts: the pypistats.org API (<https://pypistats.org/api/>), the npm downloads API (<https://api.npmjs.org/downloads/>), and the GitHub REST API.
