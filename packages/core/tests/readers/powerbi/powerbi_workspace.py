"""Power BI Projects written into a temporary workspace, for the reader's tests (task 9.6)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

SNOWFLAKE = 'Snowflake.Databases("x.snowflakecomputing.com", "WH")'


def navigation(table: str, database: str = "SHOP_DB", schema: str = "MARTS") -> str:
    """M that reads a Snowflake table by navigation."""
    return (
        f"let\n    Source = {SNOWFLAKE},\n"
        f'    Db = Source{{[Name="{database}",Kind="Database"]}}[Data],\n'
        f'    Schema = Db{{[Name="{schema}",Kind="Schema"]}}[Data],\n'
        f'    T = Schema{{[Name="{table}",Kind="Table"]}}[Data]\nin\n    T'
    )


def native(sql: str, database: str = "SHOP_DB") -> str:
    """M that reads a Snowflake database through native SQL."""
    quoted = sql.replace('"', '""')
    return (
        f'let\n    Source = Value.NativeQuery({SNOWFLAKE}{{[Name="{database}"]}}[Data], '
        f'"{quoted}", null, [EnableFolding=true])\nin\n    Source'
    )


def partition(name: str, m: str, kind: str = "m") -> str:
    body = "\n".join("\t\t\t\t" + line for line in m.splitlines())
    return f"\tpartition {name} = {kind}\n\t\tmode: import\n\t\tsource =\n{body}\n"


def column(name: str, source: str | None = None, data_type: str = "string") -> str:
    lines = [f"\tcolumn {_quoted(name)}", f"\t\tdataType: {data_type}"]
    lines.append(f"\t\tsourceColumn: {source or name}")
    return "\n".join(lines) + "\n"


def calculated(name: str, dax: str) -> str:
    return f"\tcolumn {_quoted(name)} = {dax}\n\t\tdataType: string\n"


def measure(name: str, dax: str) -> str:
    return f"\tmeasure {_quoted(name)} = {dax}\n"


def table(name: str, *parts: str) -> str:
    return f"table {_quoted(name)}\n" + "".join(parts)


def write_model(
    space: Path,
    tables: dict[str, str],
    name: str = "Shop",
    expressions: str | None = None,
    folder: str = "pbi",
) -> Path:
    """A semantic model saved as TMDL in ``space/folder/<name>.SemanticModel``."""
    model = space / folder / f"{name}.SemanticModel"
    definition = model / "definition"
    (definition / "tables").mkdir(parents=True)
    (model / "definition.pbism").write_text('{"version": "4.0"}', encoding="utf-8")
    (definition / "model.tmdl").write_text("model Model\n\tculture: en-US\n", encoding="utf-8")
    (definition / "database.tmdl").write_text(
        "database\n\tcompatibilityLevel: 1567\n", encoding="utf-8"
    )
    if expressions is not None:
        (definition / "expressions.tmdl").write_text(expressions, encoding="utf-8")
    for file, text in tables.items():
        (definition / "tables" / f"{file}.tmdl").write_text(text, encoding="utf-8")
    return model


def _quoted(name: str) -> str:
    if any(c in name for c in " .=:'\t"):
        return "'" + name.replace("'", "''") + "'"
    return name


SCHEMAS = "https://developer.microsoft.com/json-schemas/fabric/item/report"
# A report.json as Desktop writes one with no report-level filters: its theme is required (LP-40d)
REPORT = {
    "$schema": f"{SCHEMAS}/definition/report/3.3.0/schema.json",
    "themeCollection": {
        "baseTheme": {
            "name": "CY24SU10",
            "reportVersionAtImport": {"visual": "2.13.0", "report": "3.3.0", "page": "2.1.0"},
            "type": "SharedResources",
        }
    },
}


def field(table: str, name: str, kind: str = "Column") -> dict[str, Any]:
    """A field expression as PBIR writes it: ``Column`` or ``Measure`` on a table."""
    return {kind: {"Expression": {"SourceRef": {"Entity": table}}, "Property": name}}


def visual(*fields: dict[str, Any], version: str = "2.13.0", **more: Any) -> dict[str, Any]:
    """A visual.json whose query projects ``fields``."""
    projections = [{"field": f, "queryRef": f"q{i}"} for i, f in enumerate(fields)]
    return {
        "$schema": f"{SCHEMAS}/definition/visualContainer/{version}/schema.json",
        "name": "v",
        "position": {"x": 0, "y": 0, "height": 1, "width": 1},
        "visual": {
            "visualType": "tableEx",
            "query": {"queryState": {"Values": {"projections": projections}}},
        },
        **more,
    }


def write_report(
    space: Path,
    pages: dict[str, dict[str, Any]],
    name: str = "Shop",
    model: str | None = "../Shop.SemanticModel",
    report: dict[str, Any] | None = None,
    folder: str = "pbi",
    pointer: dict[str, Any] | None = None,
) -> Path:
    """A PBIR report in ``space/folder/<name>.Report``: each page by its folder, with its
    ``page.json`` under ``"page"`` and its visuals' ``visual.json`` under ``"visuals"``."""
    root = space / folder / f"{name}.Report"
    definition = root / "definition"
    definition.mkdir(parents=True)
    if pointer is None:
        pointer = {
            "$schema": f"{SCHEMAS}/definitionProperties/2.0.0/schema.json",
            "version": "4.0",
            "datasetReference": {"byPath": {"path": model}} if model else {},
        }
    (root / "definition.pbir").write_text(json.dumps(pointer, indent=2), encoding="utf-8")
    (definition / "report.json").write_text(
        json.dumps(report or REPORT),
        encoding="utf-8",
    )
    for page_folder, page in pages.items():
        base = definition / "pages" / page_folder
        base.mkdir(parents=True)
        if "page" in page:
            (base / "page.json").write_text(json.dumps(page["page"], indent=2), encoding="utf-8")
        for index, content in enumerate(page.get("visuals", [])):
            (base / "visuals" / f"v{index}").mkdir(parents=True)
            text = content if isinstance(content, str) else json.dumps(content, indent=2)
            (base / "visuals" / f"v{index}" / "visual.json").write_text(text, encoding="utf-8")
    return root
