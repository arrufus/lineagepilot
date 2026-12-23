# Or try the sample project

The sample is a small dbt project written for LineagePilot:

- a source, staging models, a mart and the models built on it;
- an exposure, and owners;
- one model whose SQL cannot be parsed, to show what the review does with what it cannot check;
- four Airflow DAG files: a Cosmos task group, a `dbt run` in a `BashOperator` with a SQL task after it, tasks built in a loop, and the DAG that loads the sources, with a SQL task and an Airflow 3 asset;
- two Dagster code locations: a `DbtProjectComponent`, and `@dbt_assets` with a job, a schedule and the assets that read dbt;
- a Databricks bundle, with a job that runs dbt and a declarative pipeline that loads a source;
- GitHub Actions workflows: dbt on a schedule, and on pull requests;
- a dlt pipeline and a Meltano project that load the sources and then run dbt, and OpenLineage event files of jobs that load the sources and read the mart;
- what reads the mart from BI tools: a LookML view and explore, a Lightdash chart, and a Power BI Project's model and report;
- real dbt 1.12 artifacts in `target/`, and a prepared change: renaming a column of the mart.

You need neither dbt, Airflow, Dagster, the Databricks CLI, dlt, Meltano nor any BI tool to try it. **Open Sample Project** asks where to put a copy, then opens it. When VS Code asks whether you trust the folder, trust it: it holds only the sample, and the review needs Git, which Restricted Mode turns off.

Open `models/marts/orders.sql` to see the CodeLens, then carry on with the next steps.
