"""dlt's destinations, as far as a table's name goes (task 11.4).

What dlt 1.33.0 takes from a destination's capabilities to name a table
(``dlt/common/schema/normalizers.py``, ``import_normalizers``): the longest name it takes, the
smaller of ``max_identifier_length`` and ``max_column_identifier_length``, and its own naming
convention, if it has one. Each value is its factory's ``_raw_capabilities`` at the pin, in
``dlt/destinations/impl/<destination>/factory.py``.

A destination that loads no table dbt reads is ``tables=False``: ``filesystem`` writes files, the
vector stores ``lancedb``, ``lance``, ``qdrant`` and ``weaviate`` write collections, ``dummy``
writes nothing, and a custom destination made with ``@dlt.destination`` hands each batch to the
project's own function (``destinations/impl/destination/factory.py``). A pipeline that loads only
into one of them is ``unlinked`` (the mapping note).
"""

from __future__ import annotations

from dataclasses import dataclass

from lineagepilot_core.readers.dlt.naming import DEFAULT

# dlt's module of destinations, which a reference may name in full
MODULE = "dlt.destinations"
# ``dlt.destination``'s own name, for a destination made with ``@dlt.destination``
CUSTOM = "destination"


@dataclass(frozen=True)
class Destination:
    """What a destination is, for its tables' names. ``name`` is its type."""

    name: str
    max_length: int | None
    naming: str = DEFAULT
    tables: bool = True
    known: bool = True
    # The function under ``@dlt.destination``, for a custom destination
    function: str | None = None

    def no_tables(self) -> str:
        """Why a run into it loads no table dbt reads, naming what it is."""
        if self.name == CUSTOM:
            made = f" on {self.function}()" if self.function else ""
            return (
                f"the custom destination made with @dlt.destination{made} hands each batch to "
                "the project's own code, and loads no table dbt reads"
            )
        return f"the destination {self.name} loads no table dbt reads"


_DUCKDB = 65536  # ``duckdb/factory.py``, which motherduck and ducklake take theirs from
DESTINATIONS = {
    d.name: d
    for d in (
        Destination("athena", 255),
        Destination("bigquery", 300),  # 1024 for a table, 300 for a column
        Destination("clickhouse", 255),
        Destination("databricks", 255),
        Destination("dremio", 255),
        Destination("duckdb", _DUCKDB),
        Destination("motherduck", _DUCKDB),
        Destination("ducklake", _DUCKDB),
        Destination("fabric", 128),  # synapse's
        Destination("mssql", 128),
        Destination("postgres", 63),
        Destination("redshift", 127),
        Destination("snowflake", 255),
        Destination("sqlalchemy", 63),  # until the dialect says otherwise, when it runs
        Destination("synapse", 128),
        Destination("filesystem", 65536, tables=False),  # the generic capabilities'
        Destination("dummy", 127, tables=False),
        Destination("lancedb", 200, tables=False),
        Destination("lance", 200, tables=False),
        Destination("qdrant", 200, tables=False),
        Destination("weaviate", 200, "dlt.destinations.impl.weaviate.naming", tables=False),
        Destination(CUSTOM, 65536, "direct", tables=False),
    )
}


def destination(reference: str) -> Destination:
    """The destination a reference names: a type, such as ``duckdb``, or its factory's full name,
    ``dlt.destinations.duckdb``. Any other is a destination named in the configuration, whose type
    is not known here: its tables are taken as loaded, named in snake case, at any length."""
    name = reference.strip()
    if name.startswith(f"{MODULE}."):
        name = name[len(MODULE) + 1 :]
    found = DESTINATIONS.get(name)
    return found if found is not None else Destination(name, None, known=False)
