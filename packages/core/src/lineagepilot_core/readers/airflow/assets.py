"""Airflow's assets: which values are assets, the table an asset names, and which are one (11.3).

The DAG scanner reads assets from a task's ``outlets`` and ``inlets``, a DAG's ``schedule``, and
the ``@asset`` decorators, and the linker maps each to a dbt relation. The rules are the Phase 11
mapping note's (design §7.1, D-w to D-z), read from Airflow's Task SDK 1.4.0 and the providers at
their pins, never run:

- an asset is ``Asset``, ``Dataset`` or ``Model`` from ``airflow.``, or Airflow 2's
  ``airflow.datasets.Dataset``, whose one argument is its URI. An Airflow 3 asset's first argument
  is its name, and one given only a name has that name as its URI too, as Airflow gives it;
- ``Asset.ref`` names an asset by its name or URI, and an alias (``AssetAlias``) names assets
  known only when it runs;
- a URI in its provider's form names a table: the parts of its path, with the host, the account
  and the port not compared (D-w);
- a name of two or three parts joined by dots, and a URI of a table's scheme that is not in its
  provider's form, are read as a table's name, ``heuristic`` (D-x). A single word, an ``x-``
  scheme and a file or object store name no table;
- two assets are one when their URIs are, as Airflow normalises them (D-y);
- a URI that cannot be split, such as one with an unclosed ``[`` or a port that is not a number,
  is one Airflow refuses when it makes the asset: it is a reason, and names no table (12.3).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import SplitResult, parse_qsl, unquote, urlencode, urlsplit, urlunsplit

from lineagepilot_core.readers.common.values import (
    CallV,
    Const,
    ListV,
    Unknown,
    Val,
    as_str,
    collect_meta,
    weakest,
)

# An asset's classes, as Airflow 3's Task SDK and Airflow 2 name them
ASSETS = frozenset({"Asset", "Dataset", "Model"})
ALIASES = frozenset({"AssetAlias", "DatasetAlias"})
CONDITIONS = frozenset({"AssetAll", "AssetAny", "DatasetAll", "DatasetAny"})
# A schedule on a timetable or on assets, and its keyword argument for the assets
OR_TIME = {"AssetOrTimeSchedule": "assets", "DatasetOrTimeSchedule": "datasets"}
# What ``&`` and ``|`` of two assets make, as Airflow makes them
ALL, ANY = "airflow.sdk.AssetAll", "airflow.sdk.AssetAny"
# The parameters of an ``@asset`` function that name no inlet (decorators.py, 1.4.0)
NOT_INLETS = frozenset({"self", "context", "outlet_events"})
# Calls that give no asset: Airflow 2's lineage entities and OpenLineage's datasets, which an
# operator's inlets and outlets may also hold
NOT_ASSETS = ("airflow.", "openlineage.")
# Each scheme that names a table: what Airflow normalises it to, the parts its path holds, and its
# default port. BigQuery's project is its host, so its path holds the dataset and the table
_SCHEMES: dict[str, tuple[str, int, int | None]] = {
    "postgres": ("postgres", 3, 5432),
    "postgresql": ("postgres", 3, 5432),
    "mysql": ("mysql", 2, 3306),
    "mariadb": ("mysql", 2, 3306),
    "trino": ("trino", 3, 8080),
    "snowflake": ("snowflake", 3, None),
    "databricks": ("databricks", 3, None),
    "bigquery": ("bigquery", 2, None),
    "redshift": ("redshift", 3, 5439),
}
_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
# How a table was found in an asset: in its provider's form, as a dotted name, or in a URI that
# is not in its provider's form
PROVIDER, NAME, FORM = "provider", "name", "form"
# The most characters of a URI a reason shows
_SHOWN = 200


@dataclass(frozen=True)
class Named:
    """An asset, an alias or a reference to an asset, as the file gives it."""

    kind: str  # "asset", "alias" or "ref"
    name: str | None
    uri: str | None
    conf: str = "declared"
    notes: tuple[str, ...] = ()
    line: int = 0


@dataclass(frozen=True)
class Table:
    """The table an asset names, and how it was found (PROVIDER, NAME or FORM)."""

    parts: tuple[str, ...]
    how: str
    scheme: str | None = None


def airflow_class(fname: str) -> str | None:
    """The class a call names when it is one of Airflow's, such as ``Asset`` for
    ``airflow.sdk.Asset``; None for any other call."""
    return fname.rsplit(".", 1)[-1] if fname.startswith("airflow.") else None


def is_asset(value: Val | None) -> bool:
    """An asset, a reference, an alias or a condition of them."""
    if not isinstance(value, CallV):
        return False
    cls = airflow_class(value.func)
    return cls in ASSETS | ALIASES | CONDITIONS or (cls == "ref" and _referred(value) in ASSETS)


def _referred(call: CallV) -> str | None:
    """The class ``Asset.ref`` is called on."""
    head = call.func.rsplit(".", 1)[0]
    return airflow_class(head)


def assets_in(value: Val | None, schedule: bool = False) -> tuple[list[Named], list[str]]:
    """The assets a value holds, and why any of it cannot be read. A value that holds no asset,
    such as a cron string, a timetable or an Airflow 2 lineage entity, holds none. In a
    ``schedule``, a value that is not known says nothing of assets, and is not a reason."""
    found: list[Named] = []
    why: list[str] = []
    _collect(value, found, why, schedule, 0)
    return found, why


def _collect(
    value: Val | None, found: list[Named], why: list[str], schedule: bool, depth: int
) -> None:
    if value is None or depth > 8:
        return
    if isinstance(value, ListV):
        for item in value.items:
            _collect(item, found, why, False, depth + 1)
        return
    if isinstance(value, Unknown):
        if not schedule:
            why.append(value.reason)
        return
    if not isinstance(value, CallV):
        return  # a string, a number, None: no asset
    cls = airflow_class(value.func)
    if cls in ASSETS:
        _asset(value, found, why)
    elif cls == "ref" and _referred(value) in ASSETS:
        _reference(value, found, why)
    elif cls in ALIASES:
        name = value.arg("name", 0)
        text = as_str(name)
        if text is None:
            why.append("an alias whose name is not literal")
        else:
            found.append(Named("alias", text, None, *_meta(name), line=value.line))
    elif cls in CONDITIONS:
        for item in value.args:
            _collect(item, found, why, False, depth + 1)
    elif cls in OR_TIME:
        _collect(value.arg(OR_TIME[cls]), found, why, False, depth + 1)
    elif cls is None and not schedule and not value.func.startswith(NOT_ASSETS):
        # A helper's result, make_asset(): it may be an asset, so it is not silently nothing
        why.append(f"what {value.func or 'a call'}() gives, which is not known statically")


def _meta(*values: Val | None) -> tuple[str, tuple[str, ...]]:
    return collect_meta(*values)


def _asset(call: CallV, found: list[Named], why: list[str]) -> None:
    """``Asset(name, uri)``, or Airflow 2's ``Dataset(uri)``. Given only one, Airflow gives both."""
    if call.func.startswith("airflow.datasets."):
        uri_v, name_v = call.arg("uri", 0), call.kwargs.get("name")
    else:
        name_v = call.arg("name", 0)
        uri_v = call.kwargs.get("uri")
        if uri_v is None and len(call.args) > 1 and isinstance(call.args[1], Const):
            uri_v = call.args[1]
    given = [v for v in (name_v, uri_v) if v is not None]
    if not given:
        why.append("an asset with neither a name nor a URI")
        return
    texts = [as_str(v) for v in given]
    if any(t is None for t in texts):
        bad = next(v for v, t in zip(given, texts, strict=True) if t is None)
        detail = f": {bad.reason}" if isinstance(bad, Unknown) else ""
        why.append(f"an asset whose name or URI is not literal{detail}")
        return
    name = as_str(name_v) if name_v is not None else None
    uri = as_str(uri_v) if uri_v is not None else None
    broken = unreadable(uri or name)
    if broken:
        why.append(broken)
        return
    conf, notes = _meta(*given)
    found.append(Named("asset", name or uri, uri or name, conf, notes, call.line))


def _reference(call: CallV, found: list[Named], why: list[str]) -> None:
    """``Asset.ref(name=…)`` or ``Asset.ref(uri=…)``."""
    name_v, uri_v = call.kwargs.get("name"), call.kwargs.get("uri")
    value = name_v if name_v is not None else uri_v
    text = as_str(value)
    if text is None:
        why.append("Asset.ref() of a value that is not literal")
        return
    broken = unreadable(text) if name_v is None else None
    if broken:
        why.append(broken)
        return
    conf, notes = _meta(value)
    name, uri = (text, None) if name_v is not None else (None, text)
    found.append(Named("ref", name, uri, conf, notes, call.line))


def condition(op: str, left: Val, right: Val) -> Val | None:
    """``a & b`` or ``a | b`` of assets, as Airflow makes them; None for any other operands."""
    if not (is_asset(left) and is_asset(right)):
        return None
    conf = weakest(left.conf, right.conf)
    return CallV(ALL if op == "&" else ANY, [left, right], {}, conf=conf)


# What an asset names


def _split(uri: str) -> SplitResult | None:
    """``uri`` split as Airflow splits it, or None when it cannot be: an unclosed ``[``, or a
    port that is not a number from 0 to 65535, which Python raises ValueError for."""
    try:
        split = urlsplit(uri)
        split.port  # noqa: B018 - read here, so that a port that is not a number raises here
    except ValueError:
        return None
    return split


def unreadable(uri: str | None) -> str | None:
    """Why Airflow cannot read ``uri`` as an asset's URI, or None when it can."""
    if uri is None or _split(uri) is not None:
        return None
    shown = uri if len(uri) <= _SHOWN else uri[: _SHOWN - 1] + "…"
    return f"an asset whose URI {shown!r} Airflow cannot read, so it names no table"


def table_of(uri: str | None) -> Table | None:
    """The table an asset's URI names, or None: its path's parts in its provider's form (D-w), or
    a name of two or three dotted parts, read as a table's name (D-x). A URI that cannot be split
    names none."""
    if not uri:
        return None
    text = uri.strip()
    split = _split(text)
    if split is None:
        return None
    if not split.scheme and not split.netloc:
        parts = _dotted(text)
        return Table(parts, NAME) if parts else None
    scheme = split.scheme.lower()
    known = _SCHEMES.get(scheme)
    if known is None:
        return None  # an x- scheme, a file or object store, or one no provider gives a table
    normal, count, _ = known
    segments = [unquote(s) for s in split.path.rstrip("/").split("/")[1:]]
    host = split.hostname or ""
    if normal == "postgres" and len(segments) == 3 and not segments[1]:
        segments[1] = "default"  # as Airflow writes an empty schema
    if host and len(segments) == count and all(segments):
        parts = ([unquote(host)] if normal == "bigquery" else []) + segments
        if normal == "databricks":
            parts = [p.lower() for p in parts]
        return Table(tuple(parts), PROVIDER, normal)
    tail = next((s for s in reversed(segments) if s), None)
    parts = _dotted(tail) if tail else None
    return Table(parts, FORM, normal) if parts else None


def _dotted(text: str) -> tuple[str, ...] | None:
    parts = text.split(".")
    if 2 <= len(parts) <= 3 and all(_PART.fullmatch(p) for p in parts):
        return tuple(parts)
    return None


def identity(uri: str) -> str:
    """An asset's URI as Airflow normalises it, so that two that are one compare equal (D-y):
    its scheme lowercased, a password dropped with the user before it, the query sorted, the
    fragment and any trailing ``/`` dropped, and a provider's default port added. A URI that
    cannot be split is compared as it is written."""
    split = _split(uri)
    if split is None:
        return uri
    if not split.scheme and not split.netloc:
        return uri
    scheme = split.scheme.lower()
    if scheme.startswith("x-"):
        return uri
    netloc = split.netloc.rpartition("@")[2] if split.password else split.netloc
    known = _SCHEMES.get(scheme)
    if known is not None:
        scheme = known[0]
        if known[2] is not None and split.port is None and netloc:
            netloc = f"{netloc.rstrip(':')}:{known[2]}"
    query = urlencode(sorted(parse_qsl(split.query))) if split.query else ""
    path = split.path.rstrip("/") or "/"
    if scheme == "postgres":
        pieces = path.split("/")
        if len(pieces) == 4 and not pieces[2]:
            pieces[2] = "default"
            path = "/".join(pieces)
    return urlunsplit((scheme, netloc, path, query, ""))
