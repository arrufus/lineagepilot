"""A small, read-only view of a dbt ``manifest.json``.

Only the fields the selector engine, the Cosmos task-id mapping and Dagster's asset keys need
are kept.
The file is read as JSON text with a size cap; nothing in it is executed.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lineagepilot_core.parsers import _json
from lineagepilot_core.readers.common.safe_io import (
    is_regular_file,
    read_capped,
    regular_file_inside,
)

# As for the index: only stops a crafted file from exhausting memory
DEFAULT_MANIFEST_CAP = 1 << 30
# ``adapter_type`` reads a manifest in pieces of this size, and decodes the metadata from a window
# of at most this size where it starts: dbt writes it first, or, sorted, after the macros
_PIECE = 8 << 20
_METADATA_WINDOW = 1 << 20
_METADATA = re.compile(rb'"metadata"\s*:\s*\{')


class ManifestError(Exception):
    pass


@dataclass
class Node:
    unique_id: str
    resource_type: str
    name: str
    package_name: str
    fqn: list[str]
    original_file_path: str
    patch_path: str | None
    tags: list[str]
    config: dict[str, Any]
    depends_on: list[str]
    version: Any = None
    source_name: str | None = None
    external: bool = False
    # What Dagster's asset keys are made from (task 8.5)
    alias: str | None = None
    schema: str | None = None
    database: str | None = None
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def materialized(self) -> str | None:
        return self.config.get("materialized")


@dataclass
class Manifest:
    nodes: dict[str, Node]
    selectors: dict[str, Any]
    project_name: str | None
    metadata: dict[str, Any]
    path: str | None = None
    approximate: bool = False
    notes: list[str] = field(default_factory=list)
    children: dict[str, set[str]] = field(default_factory=dict)
    parents: dict[str, set[str]] = field(default_factory=dict)
    _engine: Any = None
    _tested: set[str] | None = None

    def __post_init__(self) -> None:
        self.rebuild_graph()

    def rebuild_graph(self) -> None:
        self.children = {uid: set() for uid in self.nodes}
        self.parents = {uid: set() for uid in self.nodes}
        for uid, node in self.nodes.items():
            for parent in node.depends_on:
                if parent in self.nodes:
                    self.parents[uid].add(parent)
                    self.children[parent].add(uid)

    def selector_engine(self, factory: Any) -> Any:
        """One selector engine per manifest, which keeps what it has worked out."""
        if self._engine is None:
            self._engine = factory(self)
        return self._engine

    @property
    def tested(self) -> set[str]:
        """The nodes that at least one test depends on."""
        if self._tested is None:
            self._tested = {
                parent
                for node in self.nodes.values()
                if node.resource_type == "test"
                for parent in node.depends_on
            }
        return self._tested

    def of_type(self, *types: str) -> list[Node]:
        return [n for n in self.nodes.values() if n.resource_type in types]

    @property
    def dbt_version(self) -> str | None:
        version = self.metadata.get("dbt_version")
        return version if isinstance(version, str) else None

    def artifact_version(self) -> dict[str, Any]:
        return {
            "generated_at": self.metadata.get("generated_at"),
            "dbt_version": self.metadata.get("dbt_version"),
            "dbt_schema_version": self.metadata.get("dbt_schema_version"),
            "approximate": self.approximate,
        }


def _node_from_json(uid: str, raw: dict[str, Any]) -> Node:
    config = raw.get("config") if isinstance(raw.get("config"), dict) else {}
    tags = raw.get("tags")
    if tags is None:
        tags = config.get("tags") or []
    if isinstance(tags, str):
        tags = [tags]
    depends_on = raw.get("depends_on") if isinstance(raw.get("depends_on"), dict) else {}
    ofp = raw.get("original_file_path")
    ofp = ofp if isinstance(ofp, str) else ""
    resource_type = raw.get("resource_type") or uid.split(".", 1)[0]
    # dbt-loom and other plugins inject nodes from other projects with no file of their own.
    external = resource_type in ("model", "seed", "snapshot") and not ofp
    return Node(
        unique_id=uid,
        resource_type=resource_type,
        name=raw.get("name") or uid.split(".")[-1],
        package_name=raw.get("package_name") or (uid.split(".") + [""])[1],
        fqn=_strings(raw.get("fqn")),
        original_file_path=ofp,
        patch_path=raw.get("patch_path") if isinstance(raw.get("patch_path"), str) else None,
        tags=_strings(tags),
        config=config,
        depends_on=_strings(depends_on.get("nodes")),
        version=raw.get("version"),
        source_name=raw.get("source_name"),
        external=external,
        alias=_text(raw.get("alias")),
        schema=_text(raw.get("schema")),
        database=_text(raw.get("database")),
        meta=raw.get("meta") if isinstance(raw.get("meta"), dict) else {},
    )


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _strings(value: Any) -> list[str]:
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else []


def manifest_from_dict(data: dict[str, Any], path: str | None = None) -> Manifest:
    if not isinstance(data, dict) or "nodes" not in data:
        raise ManifestError("not a dbt manifest (no 'nodes' key)")
    nodes: dict[str, Node] = {}
    for section in (
        "nodes",
        "sources",
        "exposures",
        "metrics",
        "semantic_models",
        "saved_queries",
        "unit_tests",
    ):
        for uid, raw in (data.get(section) or {}).items():
            if isinstance(raw, dict):
                nodes[uid] = _node_from_json(uid, raw)
    metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
    project_name = metadata.get("project_name")
    if not project_name:
        # dbt < 1.3 manifests do not record the project name; use the most common root package
        counts: dict[str, int] = {}
        for n in nodes.values():
            if n.resource_type == "model" and not n.external:
                counts[n.package_name] = counts.get(n.package_name, 0) + 1
        project_name = max(counts, key=counts.get) if counts else None  # type: ignore[arg-type]
    selectors = data.get("selectors") if isinstance(data.get("selectors"), dict) else {}
    return Manifest(
        nodes=nodes, selectors=selectors, project_name=project_name, metadata=metadata, path=path
    )


def load_manifest(
    path: str, size_cap: int = DEFAULT_MANIFEST_CAP, root: str | None = None
) -> Manifest:
    """The manifest at ``path``, which must be a regular file inside ``root`` if one is given."""
    if root is not None:
        real = regular_file_inside(path, root)
        if real is None:
            raise ManifestError("the manifest is not a regular file in the workspace")
        path = real
    if not is_regular_file(path):
        raise ManifestError("the manifest is not a regular file")
    if Path(path).stat().st_size > size_cap:
        raise ManifestError(f"the manifest is over the {size_cap}-byte limit")
    try:
        data = _json.load_file(path)
    except (OSError, ValueError) as exc:
        raise ManifestError(f"cannot read the manifest: {type(exc).__name__}") from exc
    return manifest_from_dict(data, path=path)


def adapter_type(path: str | Path | None, size_cap: int = DEFAULT_MANIFEST_CAP) -> str | None:
    """The manifest's ``metadata.adapter_type``, without decoding the whole file: a reader that
    needs only this finds the metadata, which is small, and decodes just that. None if it is not
    there."""
    if path is None or not is_regular_file(str(path)):
        return None
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(str(path), flags)
        with os.fdopen(fd, "rb") as f:
            return _adapter_type(f, size_cap)
    except (OSError, ValueError):
        return None


def _adapter_type(f: Any, size_cap: int) -> str | None:
    """The first ``"metadata": {…}`` that is a manifest's, with its schema version: a node's
    ``meta`` may hold a key of that name too."""
    done = 0
    carry = b""
    while done < size_cap:
        piece = f.read(_PIECE)
        if not piece:
            return None
        text = carry + piece
        base = done - len(carry)
        done += len(piece)
        for found in _METADATA.finditer(text):
            f.seek(base + found.end() - 1)
            window = f.read(_METADATA_WINDOW).decode("utf-8", errors="replace")
            f.seek(done)
            try:
                metadata, _ = json.JSONDecoder().raw_decode(window)
            except ValueError:  # cut off, or not JSON
                continue
            if isinstance(metadata, dict) and "dbt_schema_version" in metadata:
                value = metadata.get("adapter_type")
                return value if isinstance(value, str) and value else None
        # A match cut in two by the piece's end is found in the next
        carry = text[-64:]
    return None


def load_dbt_ls_file(
    path: str, root: str, size_cap: int = DEFAULT_MANIFEST_CAP
) -> list[dict[str, Any]]:
    """Read a ``dbt ls --output json`` file inside ``root`` (one JSON object per line; log lines
    are skipped)."""
    data = read_capped(path, size_cap, root)
    if data is None:
        raise ManifestError("the dbt ls file is not a regular file under the size limit")
    out: list[dict[str, Any]] = []
    for line in data.decode("utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if isinstance(obj, dict) and "unique_id" in obj:
            out.append(obj)
    return out
