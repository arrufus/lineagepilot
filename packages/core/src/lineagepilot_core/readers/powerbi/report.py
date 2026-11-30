"""A Power BI report's pages and the fields each reads (task 9.7), in the child process.

A report is saved in a ``<report>.Report`` folder, in one of two formats, each read as JSON with
the shared loader within its file's cap:

- **PBIR** (``definition/``), as Microsoft's schemas have it (github.com/microsoft/json-schemas,
  ``fabric/item/report``): each page's ``page.json``, each of its visuals' ``visual.json``, and
  the report's ``report.json``;
- **the legacy ``report.json``**: its ``sections`` are the pages, each with its
  ``visualContainers``; their ``config`` and ``filters`` are JSON written as strings.

**Which model it reads:** ``definition.pbir``'s ``datasetReference.byPath.path``, a path from the
report's folder to the model's. ``byConnection``, a model in the Power BI service, is
``service_object``. A model the reader did not find, or did not read, is ``not_literal``.

**The fields a page reads** are every field expression in its visuals and in its filters, its own
and the report's, wherever it is: a visual's query (its projections, field parameters and sort), its
filters, and its formatting, as a title or a colour bound to a measure. Each is found by its shape
in Microsoft's ``semanticQuery`` schema:

- ``Column`` and ``Measure``: ``{"Expression": {"SourceRef": ...}, "Property": name}``, the
  ``SourceRef`` naming the table (``Entity``) or an alias of a ``From`` around it (``Source``);
- ``HierarchyLevel`` and ``Hierarchy``: a level of a table's hierarchy, which is one of its columns;
- ``PropertyVariationSource``: a date column's automatic date hierarchy, which reads that column;
- ``GroupRef``: a group of a table, and the columns it groups.

A field's name is never taken from ``queryRef``, ``Name`` or ``nativeQueryRef``, which Power BI
does not keep in step with the field. Values (``Literal``) are never kept: they can be the model's
data. A measure defined in the report (``"Schema": "extension"``), which only a report on a model in
the service can have, is ``not_literal``.

**Versions** (D-k): each PBIR file says its schema's version in ``$schema``. The pins are
``visualContainer`` 2.13.0, ``page`` 2.1.0, ``report`` 3.3.0 and ``definitionProperties`` 2.0.0. An
older version is read: none since 1.0.0 changed the parts read. A newer minor version is read, and
the summary names it. A newer major version is ``format_version``, and the file is not read. The
legacy format has no version of its own, and is read as it is.
"""

from __future__ import annotations

import json
import posixpath
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.parsers import _json
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.powerbi.discovery import Report
from lineagepilot_core.readers.powerbi.model import MEASURE, Model

# The newest version of each schema the reader was built for: (major, minor)
PINS = {
    "visualContainer": (2, 13),
    "page": (2, 1),
    "report": (3, 3),
    "definitionProperties": (2, 0),
}
_SCHEMA = re.compile(r"/item/report/(?:definition/)?([A-Za-z]+)/(\d+)\.(\d+)\.(\d+)/schema\.json$")
_NAMED = re.compile(r'"(?:Property|Level|Hierarchy)"\s*:\s*("(?:[^"\\]|\\.)*")')
# A measure defined in the report, not in the model
EXTENSION = "extension"

Unknown = Callable[[UnknownCategory, str, str, int], None]
Read = Callable[[str], bytes | None]


@dataclass(frozen=True, slots=True)
class FieldRef:
    """A field a report names: a table's column or measure, a level of one of its hierarchies,
    or a whole hierarchy."""

    table: str
    name: str
    kind: str = "field"  # field, level, or hierarchy
    hierarchy: str | None = None


@dataclass
class _Found:
    """What one document names: its fields, and what it names that is not one."""

    fields: list[FieldRef] = field(default_factory=list)
    problems: list[tuple[str, str]] = field(default_factory=list)  # (reference, reason)


def fields_of(document: Any) -> _Found:
    """Every field expression in a JSON document, by shape, at any depth. It walks the document
    with a stack, never recursing, and each ``From`` names aliases for what is inside it."""
    found = _Found()
    stack: list[tuple[Any, dict[str, tuple[str, str | None] | None]]] = [(document, {})]
    while stack:
        value, aliases = stack.pop()
        if isinstance(value, list):
            stack.extend((item, aliases) for item in reversed(value))
            continue
        if not isinstance(value, dict):
            continue
        sources = value.get("From")
        if isinstance(sources, list):
            aliases = {**aliases, **_aliases(sources)}
        skip: set[str] = {"Literal"}
        for key in ("Column", "Measure", "GroupRef"):
            node = value.get(key)
            if isinstance(node, dict) and isinstance(node.get("Property"), str):
                skip.add(key)
                _field(node, aliases, found)
                if key == "GroupRef":
                    stack.append((node.get("GroupedColumns"), aliases))
        level = value.get("HierarchyLevel")
        if isinstance(level, dict) and isinstance(level.get("Level"), str):
            skip.add("HierarchyLevel")
            _hierarchy(level.get("Expression"), level["Level"], aliases, found)
        hierarchy = value.get("Hierarchy")
        if isinstance(hierarchy, dict) and isinstance(hierarchy.get("Hierarchy"), str):
            skip.add("Hierarchy")
            _hierarchy(value, None, aliases, found)
        variation = value.get("PropertyVariationSource")
        if isinstance(variation, dict) and "PropertyVariationSource" not in skip:
            skip.add("PropertyVariationSource")
            _variation(variation, aliases, found)
        # In reverse, so that what the stack gives next is in the document's order
        for key, child in reversed(list(value.items())):
            if key not in skip and isinstance(child, (dict, list)):
                stack.append((child, aliases))
    return found


def _aliases(sources: list[Any]) -> dict[str, tuple[str, str | None] | None]:
    """A ``From``'s aliases: each to its table and schema, or to None for a subquery."""
    out: dict[str, tuple[str, str | None] | None] = {}
    for source in sources:
        if isinstance(source, dict) and isinstance(source.get("Name"), str):
            entity = source.get("Entity")
            schema = source.get("Schema")
            out[source["Name"]] = (
                (entity, schema if isinstance(schema, str) else None)
                if isinstance(entity, str)
                else None
            )
    return out


def _table(
    expression: Any, aliases: dict[str, tuple[str, str | None] | None], found: _Found
) -> tuple[str, str | None] | None:
    """The table a ``SourceRef`` names, and its schema; None for what is not a table of the
    model, such as a subquery or a visual's own table."""
    if not isinstance(expression, dict):
        return None
    reference = expression.get("SourceRef")
    if not isinstance(reference, dict):
        return None
    if isinstance(reference.get("Entity"), str):
        schema = reference.get("Schema")
        return reference["Entity"], schema if isinstance(schema, str) else None
    source = reference.get("Source")
    if not isinstance(source, str):
        return None
    if source not in aliases:
        found.problems.append((source, f"the alias {source!r} is not one a From names"))
        return None
    return aliases[source]


def _field(
    node: dict[str, Any], aliases: dict[str, tuple[str, str | None] | None], found: _Found
) -> None:
    expression = node.get("Expression")
    if isinstance(expression, dict) and isinstance(expression.get("PropertyVariationSource"), dict):
        _variation(expression["PropertyVariationSource"], aliases, found)
        return
    table = _table(expression, aliases, found)
    if table is None:
        return
    if table[1] == EXTENSION:
        found.problems.append(
            (
                f"{table[0]}[{node['Property']}]",
                "it is a measure defined in the report, which the reader does not read",
            )
        )
        return
    found.fields.append(FieldRef(table[0], node["Property"]))


def _hierarchy(
    node: Any,
    level: str | None,
    aliases: dict[str, tuple[str, str | None] | None],
    found: _Found,
) -> None:
    """A level of a hierarchy, or, with no level, the whole hierarchy."""
    if not isinstance(node, dict):
        return
    hierarchy = node.get("Hierarchy")
    if not isinstance(hierarchy, dict) or not isinstance(hierarchy.get("Hierarchy"), str):
        return
    expression = hierarchy.get("Expression")
    if isinstance(expression, dict) and isinstance(expression.get("PropertyVariationSource"), dict):
        # A date column's automatic date hierarchy: every level is that column
        _variation(expression["PropertyVariationSource"], aliases, found)
        return
    table = _table(expression, aliases, found)
    if table is None:
        return
    name = hierarchy["Hierarchy"]
    if level is None:
        found.fields.append(FieldRef(table[0], name, "hierarchy", name))
    else:
        found.fields.append(FieldRef(table[0], level, "level", name))


def _variation(
    node: dict[str, Any], aliases: dict[str, tuple[str, str | None] | None], found: _Found
) -> None:
    table = _table(node.get("Expression"), aliases, found)
    if table is not None and isinstance(node.get("Property"), str):
        found.fields.append(FieldRef(table[0], node["Property"]))


# Reports


@dataclass
class Page:
    name: str
    display: str | None
    file: str
    line: int
    reads: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    unknowns: list[dict[str, Any]] = field(default_factory=list)

    def to_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {"name": self.name, "file": self.file, "line": self.line}
        if self.display:
            out["display"] = self.display
        if self.reads:
            out["reads"] = list(self.reads.values())
        if self.unknowns:
            out["unknowns"] = self.unknowns
        return out


class Reports:
    """Reads each report found, against the models the scan read, by their folders."""

    def __init__(self, models: dict[str, Model], read: Read, unknown: Unknown) -> None:
        self.models = models
        self.read = read
        self.unknown = unknown
        self.newer: dict[tuple[str, str], int] = {}
        self.indexes: dict[str, _Index] = {}

    def problems(self) -> list[str]:
        """The files of a newer minor version than the pin, read as the pinned one (D-k)."""
        return [
            f"{count} report file{'s' if count > 1 else ''} in {kind} {version}, newer than the "
            f"{kind} {'.'.join(map(str, PINS[kind]))}.0 the reader was built for, read as that"
            for (kind, version), count in sorted(self.newer.items())
        ]

    def report(self, found: Report) -> dict[str, Any] | None:
        model = self._model(found)
        if model is None:
            return None
        index = self.indexes.get(model.folder)
        if index is None:
            index = self.indexes[model.folder] = _Index(model)
        if found.pbir:
            pages = self._pbir(found, index)
            file, form = found.pointer or found.pbir[0], "pbir"
        elif found.legacy is not None:
            pages = self._legacy(found.legacy, index)
            file, form = found.pointer or found.legacy, "legacy"
        else:
            return None
        return {
            "name": found.name,
            "folder": found.folder,
            "file": file,
            "line": 1,
            "model": model.name,
            "format": form,
            "pages": [p.to_json() for p in pages],
        }

    def _model(self, found: Report) -> Model | None:
        """The model ``definition.pbir`` names, as the scan read it."""
        pointer = found.pointer
        if pointer is None:
            report = f"{found.folder}/definition/report.json"
            file = report if report in found.pbir else found.legacy or next(iter(found.pbir), None)
            if file is not None:
                self.unknown(
                    UnknownCategory.NOT_LITERAL,
                    "the report has no definition.pbir, so which model it reads is not known",
                    file,
                    1,
                )
            return None
        document = self._document(pointer, "definitionProperties")
        if not isinstance(document, dict):
            if document is not _NOT_READ:
                self.unknown(
                    UnknownCategory.SYNTAX_ERROR,
                    "definition.pbir is not a JSON object",
                    pointer,
                    1,
                )
            return None
        reference = document.get("datasetReference")
        reference = reference if isinstance(reference, dict) else {}
        by_path = reference.get("byPath")
        if isinstance(reference.get("byConnection"), dict) and not isinstance(by_path, dict):
            self.unknown(
                UnknownCategory.SERVICE_OBJECT,
                "the report reads a semantic model in the Power BI service (byConnection)",
                pointer,
                _line_of(self.read(pointer), "byConnection"),
            )
            return None
        path = by_path.get("path") if isinstance(by_path, dict) else None
        if not isinstance(path, str) or not path:
            self.unknown(
                UnknownCategory.NOT_LITERAL,
                "definition.pbir names no semantic model by its path",
                pointer,
                1,
            )
            return None
        folder = posixpath.normpath(posixpath.join(found.folder, path.replace("\\", "/")))
        model = self.models.get(folder)
        if model is None:
            self.unknown(
                UnknownCategory.NOT_LITERAL,
                f"definition.pbir names the semantic model {path!r}, which the reader did not "
                "find or could not read",
                pointer,
                _line_of(self.read(pointer), "path"),
            )
        return model

    def _document(self, file: str, kind: str) -> Any:
        """A JSON file, if it can be read and its version is one the reader reads."""
        data = self.read(file)
        if data is None:
            return _NOT_READ
        try:
            document = _json.loads(data)
        except (ValueError, RecursionError) as error:
            self.unknown(
                UnknownCategory.SYNTAX_ERROR,
                f"the file is not JSON: {_short(error)}",
                file,
                _error_line(error),
            )
            return _NOT_READ
        if isinstance(document, dict) and not self._version(document, kind, file):
            return _NOT_READ
        return document

    def _version(self, document: dict[str, Any], kind: str, file: str) -> bool:
        schema = document.get("$schema")
        found = _SCHEMA.search(schema) if isinstance(schema, str) else None
        if found is None or found.group(1) != kind or kind not in PINS:
            return True  # no version, or another schema: read as it is
        major, minor = int(found.group(2)), int(found.group(3))
        pin = PINS[kind]
        version = f"{major}.{minor}.{found.group(4)}"
        if major > pin[0]:
            self.unknown(
                UnknownCategory.FORMAT_VERSION,
                f"the file is in {kind} {version}, a major version newer than the "
                f"{pin[0]}.{pin[1]}.0 the reader was built for, so it was not read",
                file,
                1,
            )
            return False
        if major == pin[0] and minor > pin[1]:
            self.newer[(kind, version)] = self.newer.get((kind, version), 0) + 1
        return True

    # PBIR

    def _pbir(self, found: Report, index: _Index) -> list[Page]:
        prefix = f"{found.folder}/definition/"
        shared = Page("", None, "", 1)
        report_file = f"{prefix}report.json"
        if report_file in found.pbir:
            document = self._document(report_file, "report")
            if document is not _NOT_READ:
                self._reads(shared, document, report_file, None, index)
        pages: dict[str, Page] = {}
        for file in found.pbir:
            parts = file[len(prefix) :].split("/")
            if parts[0] != "pages" or len(parts) < 3:
                continue
            folder = parts[1]
            page = pages.get(folder)
            if page is None:
                page = pages[folder] = Page(folder, None, file, 1)
            if parts[2] == "page.json":
                document = self._document(file, "page")
                page.file = file
                if document is _NOT_READ:
                    continue
                if isinstance(document, dict):
                    if isinstance(document.get("name"), str) and document["name"]:
                        page.name = document["name"]
                    if isinstance(document.get("displayName"), str):
                        page.display = document["displayName"]
                self._reads(page, document, file, None, index)
            else:
                document = self._document(file, "visualContainer")
                if document is not _NOT_READ:
                    self._reads(page, document, file, None, index)
        out = []
        for folder in sorted(pages):
            page = pages[folder]
            for key, read in shared.reads.items():
                page.reads.setdefault(key, read)
            page.unknowns += [u for u in shared.unknowns if u not in page.unknowns]
            out.append(page)
        return out

    # The legacy format

    def _legacy(self, file: str, index: _Index) -> list[Page]:
        document = self._document(file, "")
        if not isinstance(document, dict):
            if document is not _NOT_READ:
                self.unknown(
                    UnknownCategory.SYNTAX_ERROR, "report.json is not a JSON object", file, 1
                )
            return []
        data = self.read(file) or b""
        text = data.decode("utf-8", "replace")
        shared = Page("", None, file, 1)
        self._strings(shared, document, ("filters",), file, 1, index)
        pages = []
        for section in document.get("sections") or []:
            if not isinstance(section, dict) or not isinstance(section.get("name"), str):
                continue
            name = section["name"]
            line = _line_of_name(text, name)
            display = section.get("displayName")
            page = Page(name, display if isinstance(display, str) else None, file, line)
            self._strings(page, section, ("filters",), file, line, index)
            for container in section.get("visualContainers") or []:
                if isinstance(container, dict):
                    self._strings(page, container, ("config", "filters"), file, line, index)
            for key, read in shared.reads.items():
                page.reads.setdefault(key, read)
            page.unknowns += [u for u in shared.unknowns if u not in page.unknowns]
            pages.append(page)
        return pages

    def _strings(
        self,
        page: Page,
        record: dict[str, Any],
        keys: tuple[str, ...],
        file: str,
        line: int,
        index: _Index,
    ) -> None:
        """The JSON a legacy record holds as strings, read for its fields, at the page's line."""
        for key in keys:
            value = record.get(key)
            if not isinstance(value, str) or not value.strip():
                continue
            try:
                document = _json.loads(value)
            except (ValueError, RecursionError) as error:
                page.unknowns.append(
                    _unknown(
                        UnknownCategory.SYNTAX_ERROR,
                        f"a visual's {key} is not JSON: {_short(error)}",
                        file,
                        line,
                        key,
                    )
                )
                continue
            self._reads(page, document, file, line, index)

    # Fields

    def _reads(self, page: Page, document: Any, file: str, line: int | None, index: _Index) -> None:
        """What a document names, as the model's fields, each at its line: ``line``, or the line
        of its name in ``file``."""
        found = fields_of(document)
        lines = None if line is not None else _Names(self.read(file) or b"")
        for ref in found.fields:
            at = line if line is not None else lines.find(ref.name) if lines else 1
            resolved, reason = index.resolve(ref)
            if reason is not None:
                record = _unknown(
                    UnknownCategory.NOT_LITERAL, reason, file, at, f"{ref.table}[{ref.name}]"
                )
                if record not in page.unknowns:
                    page.unknowns.append(record)
                continue
            for table, name in resolved:
                page.reads.setdefault(
                    (table, name), {"table": table, "field": name, "file": file, "line": at}
                )
        for reference, reason in found.problems:
            record = _unknown(UnknownCategory.NOT_LITERAL, reason, file, line or 1, reference)
            if record not in page.unknowns:
                page.unknowns.append(record)


class _Index:
    """A model's tables, fields and hierarchies, by name in lower case, as Power BI compares
    names."""

    def __init__(self, model: Model) -> None:
        self.tables = {t.name.lower(): t for t in model.tables}
        self.fields = {
            t.name.lower(): {f.name.lower(): f.name for f in t.fields} for t in model.tables
        }
        self.measures: dict[str, tuple[str, str]] = {}
        for table in model.tables:
            for item in table.fields:
                if item.kind == MEASURE:
                    self.measures.setdefault(item.name.lower(), (table.name, item.name))

    def resolve(self, ref: FieldRef) -> tuple[list[tuple[str, str]], str | None]:
        """The model's fields a reference is, each ``(table, field)``; or why it is none."""
        table = self.tables.get(ref.table.lower())
        if table is None:
            return [], f"the model has no table {ref.table!r}"
        fields = self.fields[table.name.lower()]
        if ref.kind == "field":
            name = fields.get(ref.name.lower())
            if name is not None:
                return [(table.name, name)], None
            if ref.name.lower() in self.measures:  # a measure, named with another table
                return [self.measures[ref.name.lower()]], None
            return [], f"the table {table.name!r} has no column or measure {ref.name!r}"
        levels = table.hierarchies.get((ref.hierarchy or "").lower())
        if levels is None:
            return [], f"the table {table.name!r} has no hierarchy {ref.hierarchy!r}"
        columns = list(levels.values()) if ref.kind == "hierarchy" else []
        if ref.kind == "level":
            column = levels.get(ref.name.lower())
            if column is None:
                return [], f"the hierarchy {ref.hierarchy!r} has no level {ref.name!r}"
            columns = [column]
        out = [(table.name, fields[c.lower()]) for c in columns if c.lower() in fields]
        if len(out) < len(columns):
            return out, f"a level of the hierarchy {ref.hierarchy!r} names no column of the table"
        return out, None


class _NotRead:
    pass


_NOT_READ = _NotRead()


class _Names:
    """The first line of each name a PBIR file gives a field, a level or a hierarchy."""

    def __init__(self, data: bytes) -> None:
        text = data.decode("utf-8", "replace")
        self.lines: dict[str, int] = {}
        line, last = 1, 0
        for match in _NAMED.finditer(text):
            line += text.count("\n", last, match.start())
            last = match.start()
            try:
                value = json.loads(match.group(1))
            except ValueError:  # pragma: no cover - the document parsed
                continue
            self.lines.setdefault(value, line)

    def find(self, name: str) -> int:
        return self.lines.get(name, 1)


def _unknown(
    category: UnknownCategory, reason: str, file: str, line: int, reference: str
) -> dict[str, Any]:
    return {
        "category": category.value,
        "reason": reason,
        "file": file,
        "line": line,
        "reference": reference,
    }


def _line_of(data: bytes | None, key: str) -> int:
    text = (data or b"").decode("utf-8", "replace")
    at = text.find(f'"{key}"')
    return text.count("\n", 0, at) + 1 if at >= 0 else 1


def _line_of_name(text: str, name: str) -> int:
    found = re.search(r'"name"\s*:\s*' + re.escape(json.dumps(name)), text)
    return text.count("\n", 0, found.start()) + 1 if found else 1


def _short(error: Exception) -> str:
    text = str(error).splitlines()[0] if str(error) else type(error).__name__
    return text if len(text) <= 200 else text[:199] + "…"


def _error_line(error: Exception) -> int:
    line = getattr(error, "lineno", None)
    return line if isinstance(line, int) and line > 0 else 1
