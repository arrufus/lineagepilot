# See what reads your models

The **Consumers view** in the activity bar lists what reads the open model from outside dbt, grouped by tool, and which of its columns each one reads.

- **The dbt semantic layer:** semantic models, metrics and saved queries, from `manifest.json`.
- **Looker:** views, explores and LookML dashboards, from your `.lkml` files. Set `lineagePilot.looker.sqlDialect` if Looker reads another database than dbt builds.
- **Lightdash:** tables, metrics and joins from your models' `meta`, and the charts and dashboards `lightdash download` writes.
- **Power BI:** tables, measures and report pages, from Power BI Projects (`.pbip`). A `.pbix` file is binary: save it as a Power BI Project to include it.

LookML, Lightdash charts and Power BI Projects are read as text. LineagePilot never runs them and never connects to the tools. By default it looks in the whole workspace; `lineagePilot.looker.paths`, `lineagePilot.lightdash.paths` and `lineagePilot.powerbi.paths` narrow it.

A table is matched to your dbt relations by its name. A field reads a dbt column only when the manifest's docs or the catalog have it, so run `dbt docs generate` for column-level links. What cannot be read, such as Liquid in LookML or a Power Query table chosen when the query runs, is listed as an unknown at the line that caused it.

Only what is in your files is shown: Looks and dashboards saved in Looker, charts not downloaded from Lightdash, and reports in the Power BI service are not. Declare those in `.lineagepilot/lineage.yml`; the [user guide](https://github.com/arrufus/lineagepilot/blob/main/docs/guide.md#the-annotation-file) shows the format.
