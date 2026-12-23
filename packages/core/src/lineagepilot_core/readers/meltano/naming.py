"""The table a Meltano loader writes a stream to: the five rules of D-ag (task 11.5).

Each rule is its loader's code at its pin, read and never run (design_next_phase section 7.1,
"Versions"), for the variant it names:

- **singer-sdk's SQL sink**, 0.54.9 (``singer_sdk/sql/sink.py``): the table is the stream name's
  last ``-`` part, or the whole name, conformed (``conform``); the schema is
  ``default_target_schema`` as it is, or else the name's second-to-last part, conformed, when the
  name has two or three parts.
- **MeltanoLabs' ``target-snowflake``**, v0.21.0 (``target_snowflake/sinks.py``): the SDK's table,
  upper-cased, or with ``use_raw_stream_names`` the whole name conformed and upper-cased; the SDK's
  schema or else the ``schema`` setting, upper-cased; and the ``database`` setting, upper-cased.
- **z3z1ma's ``target-bigquery``**, 0.8.0 (``target_bigquery/core.py``): the whole name,
  lowercased, with each character but ``a`` to ``z``, a digit or ``_`` as ``_``, in the ``dataset``
  setting. The project is not compared, as a database is not (D-aa).
- **PipelineWise's targets**: transferwise's ``pipelinewise-target-snowflake`` v2.3.0 and
  MeltanoLabs' ``target-duckdb`` v0.12.0 (``db_sync.py`` and ``stream_utils.py``). The name is
  split at ``-``: two parts are a schema and a table, three or more a catalog, a schema and the
  rest joined by ``_``, one a table. The table has ``.`` and ``-`` as ``_``, lowercased; the schema
  is ``schema_mapping``'s ``target_schema`` for the name's schema, or else
  ``default_target_schema``, trimmed. Neither the catalog nor DuckDB's database is compared.

A stream a loader would fail on, as one with no schema for a PipelineWise target, is a
``NamingError``, which the reader turns into an unknown.
"""

from __future__ import annotations

import re
import string
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

SDK = "singer-sdk"
SNOWFLAKE = "snowflake"
BIGQUERY = "bigquery"
PIPELINEWISE = "pipelinewise"

# (the plugin's name, its variant): its rule. Another loader is D-ag's unknown, which names it
RULES = {
    ("target-snowflake", "meltanolabs"): SNOWFLAKE,
    ("target-bigquery", "z3z1ma"): BIGQUERY,
    ("target-snowflake", "transferwise"): PIPELINEWISE,
    ("target-duckdb", "meltanolabs"): PIPELINEWISE,
}
# What each rule is, for a note: the loader whose code it is
RULE_NAMES = {
    SDK: "singer-sdk's SQL sink",
    SNOWFLAKE: "MeltanoLabs' target-snowflake",
    BIGQUERY: "z3z1ma's target-bigquery",
    PIPELINEWISE: "PipelineWise's",
}
# The settings each rule reads
SETTINGS = {
    SDK: ("default_target_schema",),
    SNOWFLAKE: ("default_target_schema", "schema", "database", "use_raw_stream_names"),
    BIGQUERY: ("dataset",),
    PIPELINEWISE: ("default_target_schema", "schema_mapping"),
}
# The loaders built on singer-sdk, which apply stream maps of their own config
SDK_LOADERS = frozenset({SNOWFLAKE, BIGQUERY})

_NOT_KEPT = re.compile(r"[^a-zA-Z0-9_\-\.\s]")
_NOT_BIGQUERY = re.compile(r"[^a-z0-9_]")


class NamingError(ValueError):
    """A stream its loader cannot name a table for, and fails on."""


@dataclass(frozen=True)
class Table:
    """Where a loader writes a stream: its table, in a schema and a database when they are
    known."""

    table: str
    schema: str | None = None
    database: str | None = None

    @property
    def parts(self) -> list[str | None]:
        """As ``References.match`` takes them, the database first, when there is one."""
        return (
            [self.database, self.schema, self.table]
            if self.database
            else [
                self.schema,
                self.table,
            ]
        )


def conform(name: str) -> str:
    """singer-sdk's ``SQLSink.conform_name``: characters other than letters, digits, ``_``, ``-``,
    ``.`` and spaces removed; lowercased and trimmed; ``.``, ``-`` and spaces as ``_``; and a
    leading digit ``n`` as the ``n``th letter, counting ``a`` as 0."""
    name = _NOT_KEPT.sub("", name).lower().lstrip().rstrip()
    name = name.replace(".", "_").replace("-", "_").replace(" ", "_")
    if not name:
        raise NamingError("the stream's name has no letter or digit, so it names no table")
    if name[0] in string.digits:
        return string.ascii_lowercase[int(name[0])] + name[1:]
    return name


def _text(settings: Mapping[str, Any], key: str) -> str | None:
    value = settings.get(key)
    return value if isinstance(value, str) and value else None


def sdk_table(stream: str, settings: Mapping[str, Any]) -> Table:
    parts = stream.split("-")
    table = conform(stream if len(parts) == 1 else parts[-1])
    schema = _text(settings, "default_target_schema")
    if schema is None and len(parts) in (2, 3):
        schema = conform(parts[-2])
    return Table(table, schema)


def snowflake_table(stream: str, settings: Mapping[str, Any]) -> Table:
    sdk = sdk_table(stream, settings)
    raw = settings.get("use_raw_stream_names") is True
    table = conform(stream).upper() if raw else sdk.table.upper()
    schema = sdk.schema or _text(settings, "schema")
    database = _text(settings, "database")
    return Table(table, schema.upper() if schema else None, database.upper() if database else None)


def bigquery_table(stream: str, settings: Mapping[str, Any]) -> Table:
    return Table(_NOT_BIGQUERY.sub("_", stream.lower()), _text(settings, "dataset"))


def split_stream(stream: str) -> tuple[str | None, str | None, str]:
    """PipelineWise's ``stream_name_to_dict``: the catalog, the schema and the table."""
    parts = stream.split("-")
    if len(parts) == 2:
        return None, parts[0], parts[1]
    if len(parts) > 2:
        return parts[0], parts[1], "_".join(parts[2:])
    return None, None, stream


def pipelinewise_table(stream: str, settings: Mapping[str, Any]) -> Table:
    _, stream_schema, table = split_stream(stream)
    schema = None
    mapping = settings.get("schema_mapping")
    if isinstance(mapping, Mapping) and mapping and stream_schema in mapping:
        entry = mapping[stream_schema]
        target = entry.get("target_schema") if isinstance(entry, Mapping) else None
        schema = target if isinstance(target, str) and target else None
    else:
        default = settings.get("default_target_schema")
        schema = default.strip() if isinstance(default, str) and default.strip() else None
    if schema is None:
        raise NamingError(
            "neither default_target_schema nor schema_mapping gives a schema for the stream, "
            "so the loader stops on it"
        )
    return Table(table.replace(".", "_").replace("-", "_").lower(), schema)


_RULES = {
    SDK: sdk_table,
    SNOWFLAKE: snowflake_table,
    BIGQUERY: bigquery_table,
    PIPELINEWISE: pipelinewise_table,
}


def table_for(rule: str, stream: str, settings: Mapping[str, Any]) -> Table:
    """The table that the loader of ``rule`` writes ``stream`` to, with its ``settings``."""
    return _RULES[rule](stream, settings)


def schema_for_every_stream(rule: str, settings: Mapping[str, Any]) -> str | None:
    """The schema every stream goes to, whatever its name, for D-ab: None when the name decides
    it, or when nothing gives one."""
    if rule == BIGQUERY:
        return _text(settings, "dataset")
    if rule == PIPELINEWISE:
        mapping = settings.get("schema_mapping")
        if isinstance(mapping, Mapping) and mapping:
            return None
        default = settings.get("default_target_schema")
        return default.strip() if isinstance(default, str) and default.strip() else None
    schema = _text(settings, "default_target_schema")
    if rule == SNOWFLAKE:
        # A name of two or three parts gives the SDK's schema before the setting does, but an
        # SDK tap's names, which a wildcard selects, have one
        schema = schema or _text(settings, "schema")
        return schema.upper() if schema else None
    return schema


def database_for_every_stream(rule: str, settings: Mapping[str, Any]) -> str | None:
    """The database every stream goes to, which only MeltanoLabs' target-snowflake compares."""
    if rule != SNOWFLAKE:
        return None
    database = _text(settings, "database")
    return database.upper() if database else None


def table_name(rule: str, stream: str) -> str:
    """The table alone, whatever the settings say of its schema."""
    return table_for(rule, stream, {"default_target_schema": "_", "dataset": "_"}).table
