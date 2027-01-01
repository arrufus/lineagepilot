# LineagePilot review

The impact of a dbt change, posted on the pull request: the models, columns, exposures, semantic models, orchestrator tasks and BI consumers downstream of what the branch changes, with their owners. LineagePilot works it out from dbt's artifacts and the repository's own files: Airflow DAGs, Dagster code locations, Databricks bundles, GitHub Actions workflows, LookML, Lightdash, Power BI, dlt, Meltano and OpenLineage. It is the same review as the LineagePilot extension for VS Code shows, from [lineagepilot-core](https://pypi.org/project/lineagepilot-core/).

The action leaves the review as one comment on the pull request and edits it on each later push. It also writes the review to the job summary.

The action never runs dbt. Your workflow builds the manifest, as it already does for its own checks, and the action reads it. The review never imports or runs the repository's code, and makes no network connections; the action itself talks only to GitHub, to fetch the base branch and leave the comment, and to PyPI, to install lineagepilot-core.

## Use

```yaml
name: LineagePilot
on: pull_request

permissions:
  contents: read
  pull-requests: write # to leave the comment

jobs:
  review:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with:
          python-version: "3.13"
      - run: pip install dbt-core dbt-postgres # your adapter
      - run: dbt deps && dbt compile
        env:
          DBT_PROFILES_DIR: ci # a profile for CI, with its secrets in the job's env
      - uses: arrufus/lineagepilot-action@v0
```

`dbt compile` writes the compiled SQL that column lineage needs, so it usually needs a connection to the warehouse. `dbt parse` needs none. With only a parsed manifest, the review still lists everything downstream, but at model level.

The checkout can be shallow, as `actions/checkout` leaves it by default: the action fetches the base branch, and as much history as it needs to find where the branch started.

## Compare columns with main's manifest

The review compares what a changed model selects with a baseline. Without one, it uses `target/catalog.json` if `dbt docs generate` wrote one, and otherwise cannot tell which columns changed. The simplest baseline is main's own manifest, saved by a workflow on main:

```yaml
name: LineagePilot baseline
on:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  manifest:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with:
          python-version: "3.13"
      - run: pip install dbt-core dbt-postgres
      - run: dbt deps && dbt compile
      - run: mkdir -p lineagepilot-baseline && cp target/manifest.json lineagepilot-baseline/
      - uses: actions/cache/save@v6
        with:
          path: lineagepilot-baseline
          key: lineagepilot-baseline-${{ github.sha }}
```

The pull request's workflow then restores the manifest saved for its base branch, or the latest one, before the review:

```yaml
      - uses: actions/cache/restore@v6
        with:
          path: lineagepilot-baseline
          key: lineagepilot-baseline-${{ github.event.pull_request.base.sha }}
          restore-keys: lineagepilot-baseline-
      - uses: arrufus/lineagepilot-action@v0
        with:
          baseline-manifest: lineagepilot-baseline/manifest.json
```

A pull request can read main's caches, but not write them. When no baseline has been saved yet, the review lists the missing file under Unknowns and carries on without it, so `fail-on: unknowns` fails until main's workflow has run once.

## Inputs

| Input | Default | What it is |
|---|---|---|
| `project-dir` | `.` | The dbt project's folder. |
| `manifest` | `target/manifest.json` in `project-dir` | The manifest your workflow built. |
| `baseline-manifest` | none | The base branch's manifest, to compare columns with. |
| `base` | the pull request's base branch | The branch to compare with. On another event, the repository's default branch. |
| `comment` | `true` | `false` writes the job summary alone. |
| `fail-on` | `never` | `impact` fails the job when the change affects anything downstream; `unknowns` when the review lists something it could not work out. Both can be given, separated by a comma. The comment is left either way. |
| `github-token` | `github.token` | The token that leaves the comment. |
| `comment-author` | `github-actions[bot]` | The login that token comments as, so the action finds its own comment again. Change it with another app's token. |
| `api-url` | `github.api_url` | GitHub's REST API, for GitHub Enterprise Server. |
| `python` | one from `actions/setup-python` | A Python, 3.10 or later, for the action's own environment, on a runner where `setup-python` cannot install one. The job's own Python and `PATH` are never changed. |

The outputs are `markdown-file` (the review, as a Markdown file), `comment-url`, `impacted` (how many things downstream it affects) and `unknowns`.

## Forks and permissions

The comment needs `pull-requests: write`. GitHub gives a pull request from a fork a token that can only read, so on such a pull request the review is in the job summary alone, and the summary says why.

Do not run the review on `pull_request_target` with a checkout of the pull request's branch. That event gives the fork's files a token that can write, and the workflow's secrets. The action refuses to run on `pull_request_target` for a fork's pull request.

## Versions

Each release of LineagePilot releases this action at the same version, which installs that version of lineagepilot-core, checked by its SHA-256, with its two dependencies, each checked by theirs. Nothing is built from source. `@v0` follows the latest 0.x release; `@v0.8.0` stays on one.

## Licence and source

MIT. The action is developed with LineagePilot, in [arrufus/lineagepilot](https://github.com/arrufus/lineagepilot) under `action/`, where its tests run on every change. Issues go there too.
