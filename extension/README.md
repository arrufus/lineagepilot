# LineagePilot

Column-level lineage and change impact for dbt, inside VS Code. See every model, metric, pipeline task and dashboard a change reaches, before you merge it.

LineagePilot reads the dbt artifacts and pipeline files already in your workspace, and runs on your machine: no server, no account, no warehouse connection.

![A renamed column in orders.sql, and the Change Impact Review of what it reaches](https://raw.githubusercontent.com/arrufus/lineagepilot/main/docs/media/review.png)

## Features

- **Change Impact Review**: what your branch changes, and everything that reaches, column by column: models, exposures, metrics, the pipeline tasks that run or load them, and the dashboards that read them, with their owners. **Copy as Markdown** makes it ready to paste into your pull request.
- **Lineage graph**: the upstream and downstream of a model or a column, to the depth you choose. Filter by tool, expand at the edges, and open any node in its file.
- **CodeLens and hovers**: a count of everything downstream on each model, and the direct upstream and downstream of each `ref()`, `source()` and column.
- **Pipelines view**: the Airflow DAGs, Dagster assets, Databricks jobs, GitHub workflows, dlt pipelines, Meltano jobs and OpenLineage jobs that run, read or load the open model.
- **Consumers view**: the metrics, Looker views, Lightdash charts and Power BI reports that read the open model, and which of its columns they read.
- **Unknowns, not guesses**: what LineagePilot cannot check is listed under **Unknowns**, never shown as safe.
- **Rules**: conformance and PII checks in the Problems panel, each linked to its documentation.
- **Export**: the lineage graph as JSON, Mermaid, DOT, GraphML or Cypher, and a PII inventory as Markdown or CSV.
- **In CI too**: the same review on each pull request, as one comment, with the [LineagePilot review action](https://github.com/arrufus/lineagepilot-action), or in a terminal with `pip install lineagepilot`.

![The column lineage of orders.order_total, three levels downstream](https://raw.githubusercontent.com/arrufus/lineagepilot/main/docs/media/graph.png)

![The hover on a column: its description, what it is derived from and what it feeds](https://raw.githubusercontent.com/arrufus/lineagepilot/main/docs/media/hover.png)

## Works with

| | |
|---|---|
| **dbt** | dbt 1.8 to 1.12 and Fusion (manifest v12), with exposures and the semantic layer's metrics and saved queries |
| **Orchestration** | Airflow (DAGs and Airflow 3 assets), Dagster, Databricks Asset Bundles, GitHub Actions |
| **Loading** | dlt, Meltano, OpenLineage event files |
| **BI** | Looker, Lightdash, Power BI Projects |

Pipeline and BI files are only ever parsed, never imported or run.

## Getting started

1. Open a dbt project that has `target/manifest.json`. `dbt parse` or `dbt compile` writes it. For column lineage, run `dbt docs generate` as well.
2. Open a model. Its CodeLens, hovers and the **Lineage** view appear.
3. Change the model, run `dbt compile`, then run **LineagePilot: Review Changes** from the Command Palette (`Cmd+Shift+P` on macOS, `Ctrl+Shift+P` on Windows and Linux).

No dbt project to hand? **LineagePilot: Open Sample Project** opens a small shop that uses every supported tool, and **LineagePilot: Apply the Sample Change** gives you a change to review. The **Get Started with LineagePilot** walkthrough takes you through both.

## Requirements

- VS Code 1.93 or later, or an editor built on it, such as Cursor, Windsurf or VSCodium.
- Python 3.10 or later. LineagePilot finds one for itself. If there is none, it can have [uv](https://docs.astral.sh/uv/) download one, but only if you agree.

## How far to trust it

Each reader was scored on public repositories it had never seen. For the pipeline readers, the count is of links to dbt.

| Reader | Right | Wrong |
|---|---|---|
| Looker | 452 of 493 | 2 |
| Lightdash | 1,565 of 1,722 | 0 |
| Power BI | 437 of 646 | 4 |
| Airflow DAGs | 15 of 35 | 1 |
| Airflow 3 assets | 20 of 40 | 0 |
| Dagster | 16 of 110 | 0 |
| Databricks | 14 of 41 | 0 |
| GitHub Actions | 14 of 38 | 0 |
| dlt | 17 of 512 | 0 |
| Meltano | 4 of 50 | 4, since fixed |
| OpenLineage | 3 of 40 | 0 |

Where LineagePilot cannot tell, it says so under **Unknowns** rather than guess. [The full results](https://github.com/arrufus/lineagepilot/blob/main/corpus/README.md) say what each reader misses, and why.

## Privacy and Workspace Trust

- Everything runs on your machine, with no telemetry, no account and no warehouse connection. The only download is a Python, through uv, and only if you agree to it.
- In **Restricted Mode**, LineagePilot only reads your artifacts. It never runs dbt or a Python from the workspace, and the review is off, because it needs Git.

## Documentation

The [user guide](https://github.com/arrufus/lineagepilot/blob/main/docs/guide.md) covers each tool, the review, the settings, the annotation file for what LineagePilot cannot read, custom rules and troubleshooting.

## Support & feedback

- **Report a problem or ask for a feature**: [GitHub issues](https://github.com/arrufus/lineagepilot/issues). **LineagePilot: Show Output** has the log to attach.
- **Report a security issue**: see [SECURITY.md](https://github.com/arrufus/lineagepilot/blob/main/SECURITY.md).

## License

MIT
