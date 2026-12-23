"""Which table an OpenLineage dataset names, by its namespace and name (task 11.6, the mapping
note's platform table, D-w).

The rules are OpenLineage's naming at release 1.55.0: the spec's page ``naming.md`` and the Python
client's ``openlineage.client.naming.dataset``, which agree wherever both name a platform. Each
platform's namespace starts with its scheme, and its name is the relation's parts joined by dots:

| Platform | Namespace | Name | Relation |
|---|---|---|---|
| Snowflake | ``snowflake://<organization>-<account>``, or an account locator | ``<database>.<schema>.<table>`` | the same |
| BigQuery | ``bigquery`` | ``<project>.<dataset>.<table>`` | the same |
| Databricks | ``unitycatalog://<host>[:<port>]``, or ``databricks://<host>`` as Airflow's provider writes it | ``<catalog>.<schema>.<table>`` | the same |
| Postgres | ``postgres://<host>:<port>`` | ``<database>.<schema>.<table>`` | the same |
| Redshift | ``redshift://<cluster>.<region>:<port>`` | ``<database>.<schema>.<table>`` | the same |
| Trino | ``trino://<host>:<port>`` | ``<catalog>.<schema>.<table>`` | the same |
| Athena | ``awsathena://athena.<region>.amazonaws.com`` | ``<catalog>.<database>.<table>`` | the same: dbt-athena's database is the catalog, its schema the Athena database |
| SQL Server and Fabric | ``mssql://<host>:<port>``, ``fabric-warehouse://<endpoint>`` | ``<database>.<schema>.<table>`` | the same |
| Hive | ``hive://<host>:<port>`` | ``<database>.<table>`` | ``<schema>.<table>``, as dbt-spark names it |

The host, the account and the port are never compared (D-w): only the relation's parts are, by the
dbt adapter's case (D-q). A name with fewer parts than its platform's is a partial name, matched as
one. A file's path names no table: ``s3``, ``gs``, ``abfss``, ``wasbs``, ``dbfs``, ``hdfs`` and
``file``, whose ``symlinks`` facet may name one. Any other namespace, DuckDB's among them, which
neither the page nor the client names, names no table that dbt reads.
"""  # noqa: E501

from __future__ import annotations

from dataclasses import dataclass

# A table's platform, by its namespace's scheme: (the platform, the parts of its names)
TABLE_SCHEMES: dict[str, tuple[str, int]] = {
    "snowflake": ("Snowflake", 3),
    "unitycatalog": ("Databricks", 3),
    "databricks": ("Databricks", 3),
    "postgres": ("Postgres", 3),
    "redshift": ("Redshift", 3),
    "trino": ("Trino", 3),
    "awsathena": ("Athena", 3),
    "mssql": ("SQL Server", 3),
    "fabric-warehouse": ("Fabric", 3),
    "hive": ("Hive", 2),
}
# BigQuery's namespace is the word alone
BIGQUERY = "bigquery"
# A file's path, whatever its host or bucket
FILE_SCHEMES = frozenset({"s3", "gs", "abfss", "wasbs", "dbfs", "hdfs", "file"})

TABLE, FILE, OTHER = "table", "file", "other"


@dataclass(frozen=True)
class Named:
    """What a dataset names: a table's parts, with whether they are fewer than its platform's (a
    partial name); a file; or something else. ``platform`` is what it is, for notes."""

    kind: str
    platform: str
    parts: tuple[str, ...] = ()
    partial: bool = False


def scheme(namespace: str) -> str:
    """A namespace's scheme, lowercased: ``snowflake`` for ``snowflake://org-acct``, ``bigquery``
    for ``bigquery``, ``file`` for ``file``."""
    head, sep, _ = namespace.partition("://")
    return head.strip().lower() if sep else namespace.strip().lower()


def named(namespace: str, name: str) -> Named:
    """What a dataset of ``namespace`` called ``name`` names (the module's table)."""
    found = scheme(namespace)
    if found == BIGQUERY and "://" not in namespace:
        platform, size = "BigQuery", 3
    elif found in TABLE_SCHEMES and "://" in namespace:
        platform, size = TABLE_SCHEMES[found]
    elif found in FILE_SCHEMES:
        return Named(FILE, found)
    else:
        return Named(OTHER, found)
    parts = tuple(name.split("."))
    if not name or any(not part.strip() for part in parts) or len(parts) > size:
        # Not a name in the platform's form: it names no table
        return Named(OTHER, platform)
    return Named(TABLE, platform, parts, partial=len(parts) < size)
