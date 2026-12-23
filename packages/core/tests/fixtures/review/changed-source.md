## Change impact review: `impact_shop`

Compared with the merge-base of `HEAD` and `origin/main` (`0123456789ab`). Manifest written `2026-11-17T19:15:14.054099Z` by dbt `1.12.6`.

**2 changed nodes · 0 changed columns · nothing downstream · 4 upstream · 2 unknowns**

### Changed

- `raw_customers` (source, properties changed): `models/staging/__sources.yml`
- `raw_orders` (source, properties changed): `models/staging/__sources.yml`

### Downstream impact

Nothing is known to be downstream of the changed nodes.

### Pipelines

#### Airflow

No task in the 4 DAG files read runs a changed or downstream node.

#### Dagster

No task in the 5 pipeline files read runs a changed or downstream node.

#### Databricks

No task in the 9 bundle files read runs a changed or downstream node.

Bundle `impact_shop` is read with its target `dev`, which the Databricks CLI picks when none is named.

#### GitHub Actions

No job in the 5 workflow files read runs a changed or downstream node.

### Consumers

#### Lightdash

No consumer in the 1 file read uses a changed or downstream node.

#### Looker

No consumer in the 3 files read uses a changed or downstream node.

#### Power BI

No consumer in the 13 files read uses a changed or downstream node.

### Upstream

#### Airflow (2 tasks in 1 DAG)

| DAG | Task | What it has to do with this | Confidence | Evidence | Owner |
|---|---|---|---|---|---|
| `ingest` | `load_customers` | loads `raw_customers` | inferred | DAG file `dags/ingest.py` | `ingest-eng` |
| `ingest` | `load_orders` | loads `raw_orders` | heuristic | DAG file `dags/ingest.py` | `ingest-eng` |

#### Databricks (1 task and 1 dataset in 1 job and 1 pipeline)

| Job or pipeline | Task or dataset | What it has to do with this | Confidence | Evidence | Owner |
|---|---|---|---|---|---|
| `impact_shop/job/nightly` | `load_orders` | loads `raw_orders`; cron `0 30 2 * * ?` | inferred | Databricks bundle `resources/nightly.job.yml` | No owner |
| `impact_shop/pipeline/landing` | streaming table `raw_customers` | loads `raw_customers` | inferred | Databricks bundle `src/landing/customers.sql` | No owner |

### Unknowns (2)

- `source.impact_shop.shop.raw_customers`, `properties`: models/staging/\_\_sources.yml changed, which documents this node. Properties are not followed downstream: if this changes the data, such as the table a source reads, analyze the node's impact.
- `source.impact_shop.shop.raw_orders`, `properties`: models/staging/\_\_sources.yml changed, which documents this node. Properties are not followed downstream: if this changes the data, such as the table a source reads, analyze the node's impact.
