"""Time one read and one link of a workspace's Power BI semantic models (task 9.6).

The models are written to a temporary folder as TMDL, as Power BI Desktop saves them, then read
with ``scan_powerbi`` in a fresh interpreter, as the reader's child process does, and linked into a
graph of the relations they name, as the server does. Each table reads a Snowflake table by
navigation and renames its columns, or, one in ten, reads it through a native query; each has
measures over its columns. It reports the seconds and peak memory of each, and the size of the JSON
the child process would send. A second run reads the same tables from one model.bim per model.

    uv run python scripts/powerbi_budget.py
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

CHILD = r"""
import json, resource, sys, time
from lineagepilot_core.graph.model import Column, Confidence, EdgeKind, Evidence, MetadataGraph, Node, NodeKind, Origin
from lineagepilot_core.readers.powerbi.link import link_powerbi
from lineagepilot_core.readers.powerbi.scan import scan_powerbi
TABLES, COLUMNS = int(sys.argv[2]), int(sys.argv[3])
def peak():
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return r if sys.platform == "darwin" else r * 1024
base = peak()
start = time.perf_counter()
scan = scan_powerbi(sys.argv[1], sys.argv[1])
read_s = time.perf_counter() - start
size = len(json.dumps(scan))
read_mb = (peak() - base) / 2**20
graph = MetadataGraph("snowflake")
declared = Evidence(Origin.MANIFEST, Confidence.DECLARED)
for t in range(TABLES):
    node_id = f"model.shop.t{t}"
    graph.add_node(Node(node_id, NodeKind.MODEL, f"t{t}", package="shop", file_path=f"models/t{t}.sql"))
    graph.add_node(Node(f"relation:SHOP_DB.MARTS.T{t}", NodeKind.RELATION, f"T{t}"))
    graph.add_edge(EdgeKind.MATERIALISES, node_id, f"relation:SHOP_DB.MARTS.T{t}", declared)
    for c in range(COLUMNS):
        graph.add_column(Column(f"{node_id}#C{c}", node_id, f"C{c}"))
start = time.perf_counter()
summary = link_powerbi(graph, scan)
link_s = time.perf_counter() - start
print(json.dumps({
    "read_s": read_s, "read_mb": read_mb, "json_mb": size / 2**20, "link_s": link_s,
    "link_mb": (peak() - base) / 2**20, "models": len(scan["models"]), "consumers": summary.consumers,
    "links": summary.links, "unknowns": summary.unknowns, "edges": graph.stats()["edges"],
}))
"""

MODELS, TABLES, COLUMNS, MEASURES = 20, 100, 30, 20


def m_query(t: int, columns: int = COLUMNS) -> str:
    if t % 10 == 9:
        listed = ", ".join(f'c{c} as ""Col {c}""' for c in range(columns))
        return (
            'let\n    Source = Value.NativeQuery(Snowflake.Databases("x.snowflakecomputing.com", '
            f'"WH"){{[Name="SHOP_DB"]}}[Data], "select {listed} from marts.t{t} where c0 > 0", '
            "null, [EnableFolding=true])\nin\n    Source"
        )
    renames = ", ".join(f'{{"C{c}", "Col {c}"}}' for c in range(columns))
    types = ", ".join(f'{{"Col {c}", type text}}' for c in range(columns))
    return (
        'let\n    Source = Snowflake.Databases("x.snowflakecomputing.com", "WH"),\n'
        '    Db = Source{[Name="SHOP_DB",Kind="Database"]}[Data],\n'
        '    Schema = Db{[Name="MARTS",Kind="Schema"]}[Data],\n'
        f'    T = Schema{{[Name="T{t}",Kind="Table"]}}[Data],\n'
        f'    #"Renamed Columns" = Table.RenameColumns(T, {{{renames}}}),\n'
        f'    #"Changed Type" = Table.TransformColumnTypes(#"Renamed Columns", {{{types}}})\n'
        'in\n    #"Changed Type"'
    )


def table_tmdl(model: int, t: int, columns: int = COLUMNS, measures: int = MEASURES) -> str:
    out = [f"table 'Table {t}'", f"\tlineageTag: {model}-{t}", ""]
    for k in range(measures):
        out += [
            f"\tmeasure 'Measure {t}.{k}' = SUM('Table {t}'[Col {k % columns}]) / [Measure {t}.{(k + 1) % measures}]",
            "\t\tformatString: 0",
            "",
        ]
    for c in range(columns):
        out += [
            f"\tcolumn 'Col {c}'",
            "\t\tdataType: string",
            f"\t\tsourceColumn: Col {c}",
            "\t\tsummarizeBy: none",
            "",
            "\t\tannotation SummarizationSetBy = Automatic",
            "",
        ]
    out += [f"\tpartition 'Table {t}' = m", "\t\tmode: import", "\t\tsource ="]
    out += ["\t\t\t\t" + line for line in m_query(t, columns).splitlines()]
    out += ["", "\tannotation PBI_ResultType = Table", ""]
    return "\r\n".join(out)


def bim(model: int) -> str:
    tables = []
    for t in range(TABLES):
        tables.append(
            {
                "name": f"Table {t}",
                "columns": [
                    {"name": f"Col {c}", "dataType": "string", "sourceColumn": f"Col {c}"}
                    for c in range(COLUMNS)
                ],
                "measures": [
                    {
                        "name": f"Measure {t}.{k}",
                        "expression": f"SUM('Table {t}'[Col {k % COLUMNS}]) / [Measure {t}.{(k + 1) % MEASURES}]",
                    }
                    for k in range(MEASURES)
                ],
                "partitions": [
                    {
                        "name": f"Table {t}",
                        "source": {"type": "m", "expression": m_query(t).splitlines()},
                    }
                ],
            }
        )
    return json.dumps({"compatibilityLevel": 1567, "model": {"tables": tables}}, indent=2)


def run(root: Path, columns: int = COLUMNS) -> dict[str, float]:
    done = subprocess.run(
        [sys.executable, "-c", CHILD, str(root), str(TABLES), str(columns)],
        capture_output=True,
        text=True,
        timeout=600,
    )
    if done.returncode:
        raise SystemExit(f"failed: {done.stderr[-2000:]}")
    return json.loads(done.stdout)


def report(label: str, got: dict[str, float]) -> None:
    sys.stdout.write(
        f"{label}:\n"
        f"  read {got['read_s']:.2f} s, {got['read_mb']:.0f} MB, {got['json_mb']:.1f} MB of JSON\n"
        f"  link {got['link_s']:.2f} s, {got['link_mb']:.0f} MB in all\n"
        f"  {got['models']} models, {got['consumers']:,} consumers, {got['links']:,} links, "
        f"{got['edges']:,} edges, {got['unknowns']} unknowns\n"
    )


def write_tmdl(root: Path, models: int, columns: int = COLUMNS, measures: int = MEASURES) -> int:
    size = 0
    for model in range(models):
        definition = root / f"Model{model}.SemanticModel" / "definition"
        (definition / "tables").mkdir(parents=True)
        (definition / "model.tmdl").write_text("model Model\r\n\tculture: en-US\r\n")
        for t in range(TABLES):
            text = table_tmdl(model, t, columns, measures)
            size += len(text)
            (definition / "tables" / f"Table {t}.tmdl").write_text(text, newline="")
    return size


def write_reports(root: Path, models: int, pages: int, visuals: int) -> int:
    """A PBIR report on each model, each visual showing a column and a measure of a table, with a
    filter on another column."""
    schemas = "https://developer.microsoft.com/json-schemas/fabric/item/report"
    size = 0

    def write(path: Path, document: dict) -> None:
        nonlocal size
        path.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(document, indent=2)
        size += len(text)
        path.write_text(text)

    def field(kind: str, table: int, name: str) -> dict:
        return {kind: {"Expression": {"SourceRef": {"Entity": f"Table {table}"}}, "Property": name}}

    for model in range(models):
        folder = root / f"Model{model}.Report"
        write(
            folder / "definition.pbir",
            {"datasetReference": {"byPath": {"path": f"../Model{model}.SemanticModel"}}},
        )
        write(
            folder / "definition" / "report.json",
            {"$schema": f"{schemas}/definition/report/3.3.0/schema.json"},
        )
        for p in range(pages):
            base = folder / "definition" / "pages" / f"page{p:04d}"
            write(base / "page.json", {"name": f"page{p:04d}", "displayName": f"Page {p}"})
            for v in range(visuals):
                t = (p * visuals + v) % TABLES
                projections = [
                    {"field": field("Column", t, f"Col {v % COLUMNS}"), "queryRef": "a"},
                    {"field": field("Measure", t, f"Measure {t}.{v % MEASURES}"), "queryRef": "b"},
                ]
                write(
                    base / "visuals" / f"visual{v:04d}" / "visual.json",
                    {
                        "$schema": f"{schemas}/definition/visualContainer/2.13.0/schema.json",
                        "name": f"visual{v:04d}",
                        "visual": {
                            "visualType": "clusteredBarChart",
                            "query": {"queryState": {"Category": {"projections": projections}}},
                        },
                        "filterConfig": {
                            "filters": [
                                {
                                    "name": "f",
                                    "field": field("Column", t, f"Col {(v + 1) % COLUMNS}"),
                                }
                            ]
                        },
                    },
                )
    return size


def main() -> None:
    sys.stdout.write(f"Python {sys.version.split()[0]}, {sys.platform}\n")
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder) / "tmdl"
        size = write_tmdl(root, MODELS)
        report(
            f"{MODELS} TMDL models of {TABLES} tables, {COLUMNS} columns and {MEASURES} measures "
            f"each, {size / 2**20:.0f} MB",
            run(root),
        )
        root = Path(folder) / "bim"
        size = 0
        for model in range(MODELS):
            folder_path = root / f"Model{model}.SemanticModel"
            folder_path.mkdir(parents=True)
            text = bim(model)
            size += len(text)
            (folder_path / "model.bim").write_text(text)
        report(f"The same as {MODELS} model.bim files, {size / 2**20:.0f} MB", run(root))
        # Reports (task 9.7): one on each model, of 20 pages of 25 visuals, in PBIR: 10,000 visual
        # files, half the 20,000 files discovery reads
        size = write_reports(root, MODELS, 20, 25)
        report(
            f"The {MODELS} TMDL models with a PBIR report each of 20 pages of 25 visuals, "
            f"{size / 2**20:.0f} MB of reports",
            run(root),
        )
        # At the cap: the scan reads 64 MB of model files at most, and the server reads at most
        # 128 MB of a scan's JSON. Wider tables, so that discovery's 5,000 files hold it all
        root = Path(folder) / "cap"
        wide, many = 90, 60
        probe = write_tmdl(Path(folder) / "probe", 1, wide, many)
        models = 64 * 2**20 // probe + 2
        size = write_tmdl(root, models, wide, many)
        report(
            f"{models} TMDL models of {TABLES} tables, {wide} columns and {many} measures each, "
            f"{size / 2**20:.0f} MB, over the cap",
            run(root, wide),
        )


if __name__ == "__main__":
    main()
