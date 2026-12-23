# The LineagePilot sample project

A small dbt project written for LineagePilot, a VS Code extension that shows what a dbt change reaches: downstream models, exposures, the metrics of the dbt semantic layer, the Airflow tasks, Dagster assets, Databricks jobs and GitHub Actions workflows that run them, and the Looker, Lightdash and Power BI fields that read them. It also shows what loads the sources: an Airflow asset, a dlt pipeline, a Meltano project and the jobs OpenLineage events record. Everything here works with neither dbt, Airflow, Dagster, the Databricks CLI, dlt, Meltano nor any BI tool installed: the dbt artifacts in `target/` were built with dbt 1.12, and the DAG files, Dagster definitions, Databricks bundle, workflows, dlt pipeline, Meltano project, OpenLineage events, LookML, Lightdash charts and Power BI Project are only ever read, never run.

## What is in it

| Path | What it is |
|---|---|
| `models/staging/` | A source of raw orders and customers, and the staging models over it |
| `models/marts/orders.sql` | The mart, owned by `finance-data`, which the prepared change edits |
| `models/marts/` | Models built on the mart, an exposure (`revenue_dashboard`), and `broken_report`, whose SQL cannot be parsed on purpose |
| `models/marts/semantic.yml` | The semantic layer on the mart: a semantic model, four metrics, and a saved query that exports a table |
| `models/utilities/` | The time spine dbt needs before it parses metrics |
| `dags/daily_marts.py` | A Cosmos `DbtTaskGroup` over `orders+`, then a task that runs after it |
| `dags/operations.py` | `dbt run` in a `BashOperator`, and a SQL task that reads the mart |
| `dags/backfill.py` | Tasks built in a loop, so what they run cannot be known without running the file |
| `dags/ingest.py` | A SQL task that loads the raw orders, and an Airflow 3 task whose outlet is an asset on the raw customers' table |
| `dagster/analytics/` | A Dagster project whose `DbtProjectComponent`, in `defs/marts/defs.yaml`, makes the marts into assets |
| `dagster/operations/definitions.py` | `@dbt_assets` over `order_counts`, a job and its hourly schedule, two assets that read dbt models, and one that runs dbt from Python, so what it builds cannot be known |
| `databricks.yml`, `resources/` and `src/` | A Databricks bundle with two targets. Its job `nightly` loads a source with SQL, runs dbt, reads a mart into a report, and runs a Python notebook that reads a mart. Its declarative pipeline `landing`, in SQL and Python, loads the other source and reads two marts |
| `load/shop.py` | A dlt pipeline whose resources load both raw tables, and then run the project with dlt's dbt runner |
| `meltano/` | A Meltano project whose job `daily` loads both raw tables with `tap-csv` and `target-duckdb`, then runs `dbt-duckdb:build`, with the lock files of its loader and its dbt utility |
| `openlineage/` and `exports/` | OpenLineage events: a run of the ingest DAG's task `load_orders`, a Spark job's run that loads the raw customers, and a job that reads the mart |
| `.github/workflows/` | Workflows: dbt on a schedule, in steps, in a reusable workflow and in a composite action; dbt on pull requests only, which the review counts and does not list; and one started by hand with the models typed in, so what it runs cannot be known. GitHub would run them only if you pushed the sample there |
| `looker/` | A LookML view on the mart, with the renamed column as a dimension and a measure on it, an explore, and a view whose table is chosen with Liquid, so what it reads cannot be known |
| `lightdash/charts/` | A Lightdash chart on the mart, as `lightdash download` writes it, with a metric on the renamed column |
| `powerbi/` | A Power BI Project: a semantic model whose `Orders` table reads the mart, with a measure on the renamed column, a table whose name is built when its query runs, so what it reads cannot be known, and a report with a page on that measure and a page on other columns |
| `target/` | `manifest.json` and `catalog.json` from dbt 1.12 |
| `changes/rename-order-total/` | The prepared change: `order_total` renamed to `total_usd` in the mart, and the manifest `dbt compile` writes after it |

## Try it

1. **Trust the folder** when VS Code asks. It holds only this sample, and the review needs Git, which VS Code turns off in Restricted Mode.
2. Open `models/marts/orders.sql`. The CodeLens above it counts what is downstream. Hover over `ref('stg_orders')`, and over a column. Click the CodeLens, or run **LineagePilot: Show Lineage Graph**.
3. Open the **Pipelines** view in the LineagePilot activity bar: the Airflow tasks, the Dagster assets, jobs and schedules, the Databricks tasks and datasets, the GitHub workflows' jobs, the dbt runs of the dlt pipeline and the Meltano job, and the OpenLineage job, that run or read the mart, how sure each link is and why, and what could not be read. The **Consumers** view shows what reads the mart outside its models: the semantic model, the Looker view, the Lightdash chart and the Power BI table, and which of its columns each reads.
4. Commit the sample: in **Source Control**, choose **Initialize Repository**, then commit everything. `.gitignore` leaves out `target/`, `changes/` and what dbt writes.
5. Run **LineagePilot: Apply the Sample Change**. It copies the files in `changes/rename-order-total/` over the project's: the edited model and its properties, then the manifest, as an edit followed by `dbt compile` would leave them.
6. Run **LineagePilot: Review Changes**. The rename reaches four models, the dashboard, the metrics whose measures and filters read the renamed column and the saved query built on them, four Airflow tasks, and the Dagster definitions, job and schedule that run the models, grouped by code location, with the two Dagster assets that read them. It also reaches three tasks of the Databricks job and three datasets of the pipeline, under the bundle's target that was read, and the three jobs of the workflow on a schedule, the dbt run of the dlt pipeline and of the Meltano job, and the OpenLineage job whose events show it reading the mart. Under **Consumers**, it lists the Looker view's dimension and measure on the renamed column and the explore they are in, the Lightdash chart, and the Power BI table's column and measure and the report page that shows the measure, field by field. The report's other page reads the mart but not the renamed column, so it is listed only at model level. Each comes with its owner, how sure the link is and what says so. `order_count` counts orders and reads no renamed column, so it is listed only at model level. `broken_report`, the loop in `dags/backfill.py`, the Dagster asset that runs dbt from Python, the workflow started by hand, the Liquid in the Looker view and the Power BI table whose name is built at run time are under **Unknowns**, rather than left out. **Copy as Markdown** gives the text you would paste into a pull request.
7. Add a comment to `src/landing/customers.sql` and save it. The pipeline it belongs to loads the source `raw_customers`, so the review follows the change through that source to `stg_customers` and the models below it, and lists the pipeline's streaming table under **Upstream**, with what it loads.
8. Add a comment to `load/shop.py`, the dlt pipeline, or to `meltano/meltano.yml`, and save it. Each loads both sources, so the review follows the change through them to the staging models, the mart and everything after it, with the dlt resources or the Meltano block under **Upstream**.

To start again, delete this folder and run **LineagePilot: Open Sample Project** again.

## With dbt installed

The project builds with `dbt-duckdb`. It needs a `profiles.yml` of your own, beside `dbt_project.yml` or in `~/.dbt/`, for example:

```yaml
impact_shop:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: impact_shop.duckdb
```

Then `dbt seed && dbt run --exclude broken_report && dbt docs generate` rebuilds `target/`. Instead of step 5, edit `orders.sql` yourself and run `dbt compile` (or **Refresh dbt Artifacts**).
