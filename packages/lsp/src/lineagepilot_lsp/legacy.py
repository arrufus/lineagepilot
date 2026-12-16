"""Protocol 2, for a client that negotiated it (LP-jsw, design section 9).

The server builds every answer in protocol 3. For a protocol 2 client, ``answer`` makes it what
protocol 2 said as 0.5.1 shipped it, frozen in ``protocol/v2/``, so a client built against that
never meets a key or a value its validators would refuse:

- **What protocol 3 dropped is added.** These are protocol 2's ``airflow`` fields, which protocol 1
  had: the review's summary of the Airflow reader, and each Airflow row's detail. The status adds
  its own where it is made (``server.status``), and ``lineage/airflow`` is protocol 2's only.
- **What protocol 3 renamed is named as before:** the review's ``outsideWorkspace`` is protocol 2's
  ``outsideProject``. The files beside the project it no longer counts are reviewed, in protocol 2
  too, wherever its definitions can say them.
- **What protocol 3 added is taken out**, by fitting the answer to protocol 2's definitions
  (``fit``), which the generator carries as ``protocol.FROZEN_DEFS``:
  - a key protocol 2 does not have goes;
  - a value of a closed list it does not have, such as a new origin, goes from a list of them;
  - an item that needs such a value goes from its list.

  So whatever protocol 3 adds before it is frozen is taken out without a change here.

A count is not made again for an item taken out. None is until a reader writes one of protocol
3's values. Protocol 2 goes when protocol 4 comes.
"""

from __future__ import annotations

from typing import Any

from lineagepilot_core.graph.model import AIRFLOW, MetadataGraph
from lineagepilot_core.readers.airflow.view import summary_json

from lineagepilot_lsp import protocol

VERSION = 2


class Unrepresentable(LookupError):
    """An answer protocol 2 has no shape for."""

    def __init__(self, method: str) -> None:
        super().__init__(method)
        self.method = method


class _Unfit(ValueError):
    """A value the definitions have no place for."""


def fit(defs: dict[str, Any], type_name: str, value: Any) -> Any:
    """``value``, of the definition ``type_name``, as ``defs`` can say it: keys they do not have
    left out, and list items they cannot represent dropped. ``_Unfit`` if nothing is left that
    they can say."""
    return _fit(defs, defs[type_name], value)


def _fit(defs: dict[str, Any], node: dict[str, Any], value: Any) -> Any:
    if "$ref" in node:
        return _fit(defs, defs[node["$ref"].rsplit("/", 1)[1]], value)
    if "anyOf" in node:
        for branch in node["anyOf"]:
            try:
                return _fit(defs, branch, value)
            except _Unfit:
                continue
        raise _Unfit
    if "enum" in node:
        if value not in node["enum"]:
            raise _Unfit
        return value
    kind = node.get("type")
    if kind == "null":
        if value is not None:
            raise _Unfit
        return value
    if kind == "object":
        if not isinstance(value, dict):
            raise _Unfit
        props = node.get("properties")
        if props is None:  # a map: each entry by itself
            extra = node["additionalProperties"]
            entries = {}
            for key, entry in value.items():
                try:
                    entries[key] = _fit(defs, extra, entry)
                except _Unfit:
                    continue
            return entries
        required = node.get("required", ())
        kept = {}
        for key, entry in value.items():
            if key not in props:
                continue
            try:
                kept[key] = _fit(defs, props[key], entry)
            except _Unfit:
                if key in required:
                    raise
        if any(key not in kept for key in required):
            raise _Unfit
        return kept
    if kind == "array":
        if not isinstance(value, list):
            raise _Unfit
        items = []
        for item in value:
            try:
                items.append(_fit(defs, node["items"], item))
            except _Unfit:
                continue
        if len(items) < node.get("minItems", 0):
            raise _Unfit
        return items
    return value


def _airflow_detail(row: dict[str, Any]) -> dict[str, Any] | None:
    """Protocol 2's detail for an Airflow task or DAG, which protocol 1 had: its pipeline detail,
    with the DAG as ``dag``."""
    pipeline = row.get("pipeline")
    if row.get("tool") != AIRFLOW or pipeline is None:
        return None
    detail = {key: value for key, value in pipeline.items() if key not in ("tool", "pipeline")}
    return {"dag": pipeline["pipeline"], **detail}


def _review(result: dict[str, Any], graph: MetadataGraph | None) -> dict[str, Any]:
    airflow = summary_json(graph.airflow if graph is not None else None)
    impacted = [{**row, "airflow": _airflow_detail(row)} for row in result["impacted"]]
    # Protocol 3 counts what is outside the workspace, since a file beside the project is reviewed
    outside = result["outsideWorkspace"]
    return {**result, "airflow": airflow, "impacted": impacted, "outsideProject": outside}


def answer(
    method: str, result: dict[str, Any], graph: MetadataGraph | None = None
) -> dict[str, Any]:
    """``result``, a protocol 3 answer to ``method``, as protocol 2 gives it. ``graph`` is the
    loaded graph, for the review's Airflow summary. ``Unrepresentable`` if protocol 2 has no
    shape for it at all."""
    if method == "lineage/reviewChanges":
        result = _review(result, graph)
    type_name = protocol.REQUESTS[method][1]
    try:
        return fit(protocol.FROZEN_DEFS[VERSION], type_name, result)
    except _Unfit:
        raise Unrepresentable(method) from None


def status(value: dict[str, Any]) -> dict[str, Any]:
    """A status, built for protocol 2 with its ``airflow``, as protocol 2 gives it."""
    try:
        return fit(protocol.FROZEN_DEFS[VERSION], "Status", value)
    except _Unfit:
        raise Unrepresentable("lineage/status") from None
