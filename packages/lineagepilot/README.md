# lineagepilot

Installs [lineagepilot-core](https://pypi.org/project/lineagepilot-core/) at the same version, with its command line, `lineagepilot`. This package holds no code of its own.

```bash
pip install lineagepilot
lineagepilot review --base main
```

[LineagePilot](https://github.com/arrufus/lineagepilot) shows what a dbt change will break: the downstream models and exposures, the orchestrator tasks that run them, the pipelines that load their sources, and the dashboards and charts that read them. `lineagepilot review` prints that as Markdown, ready for a pull request. [lineagepilot-core's page](https://pypi.org/project/lineagepilot-core/) says how to use it.

Licence: MIT.
