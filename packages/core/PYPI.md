# lineagepilot-core

The engine and the command line of [LineagePilot](https://github.com/arrufus/lineagepilot). LineagePilot shows what a dbt change will break: the downstream models and exposures, the orchestrator tasks that run them, the pipelines that load their sources, and the dashboards and charts that read them.

The LineagePilot extension for VS Code bundles this package. Install it on its own to review changes from a terminal or in CI:

```bash
pip install lineagepilot
```

The `lineagepilot` package installs this one, at the same version. It needs Python 3.10 or later.

## Review a branch

In a dbt project, run `dbt compile` so that `target/manifest.json` describes the branch. Then run:

```bash
lineagepilot review --base main
```

It prints the review as Markdown, ready for a pull request. The text is the same as what **Copy as Markdown** gives in the editor for the same inputs.

- **What changed:** the models, sources and other files that differ from the merge-base with `main`.
- **What they affect:** what is downstream, with each link's evidence and the owners to tell.
- **What it could not check:** listed under **Unknowns**, never left out.

To compare columns with what is deployed, rather than with `catalog.json`, give it that manifest:

```bash
lineagepilot review --base main --baseline-manifest prod/manifest.json
```

## Other commands

| Command | What it does |
|---|---|
| `lineagepilot impact <model>` | What is downstream of a model, a column (`orders#order_total`) or a file |
| `lineagepilot index` | Indexes the project and reports its status |
| `lineagepilot airflow` | What the Airflow DAG files run |

Add `--json` to any of them for machine-readable output, and `--help` for their options.

## What it reads, and what it never does

It reads the dbt artifacts and the files in the repository. Those include Airflow and Dagster code, Databricks Asset Bundles, GitHub Actions workflows, dlt and Meltano projects, OpenLineage events, and Looker, Lightdash and Power BI definitions.

It never imports or runs the repository's code, never runs dbt, and makes no network connections. It runs only read-only `git` commands. Each tool's files are read in a child process with time and memory limits, because a repository can hold files written to make a parser fail.

## Links

- [The changelog](https://github.com/arrufus/lineagepilot/blob/main/extension/CHANGELOG.md)
- [Reporting a vulnerability](https://github.com/arrufus/lineagepilot/blob/main/SECURITY.md)
- Licence: MIT
