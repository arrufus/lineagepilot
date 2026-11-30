"""Time one read and one link of a workspace's Lightdash content on a heavy project (task 9.5).

The charts and dashboards are written to a temporary folder, then read with ``scan_lightdash`` in
a fresh interpreter, as the reader's child process does, and linked into a graph of models with
Lightdash meta, as the server does. It reports the seconds and peak memory of each, and the size
of the JSON the child process would send.

    uv run python scripts/lightdash_budget.py
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

CHILD = r"""
import json, resource, sys, time
from lineagepilot_core.graph.model import Column, MetadataGraph, Node, NodeKind
from lineagepilot_core.readers.lightdash.link import link_lightdash
from lineagepilot_core.readers.lightdash.scan import scan_lightdash
MODELS, COLUMNS = int(sys.argv[2]), int(sys.argv[3])
def peak():
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return r if sys.platform == "darwin" else r * 1024
base = peak()
start = time.perf_counter()
scan = scan_lightdash(sys.argv[1], sys.argv[1])
read_s = time.perf_counter() - start
size = len(json.dumps(scan))
read_mb = (peak() - base) / 2**20
graph = MetadataGraph()
for m in range(MODELS):
    node_id = f"model.shop.m{m}"
    meta = {
        "joins": [{"join": f"m{(m + 1) % MODELS}", "sql_on": f"${{m{m}.c0}} = ${{m{(m + 1) % MODELS}.c0}}"}],
        "metrics": {f"ratio{k}": {"type": "number", "sql": f"${{total{k}}} / NULLIF(${{total{k + 1}}}, 0)"} for k in range(5)},
    }
    graph.add_node(Node(node_id, NodeKind.MODEL, f"m{m}", package="shop", file_path=f"models/m{m}.sql", patch_path=f"models/m{m}.yml", meta=meta))
    for c in range(COLUMNS):
        column_meta = {"metrics": {f"total{c}": {"type": "sum"}}} if c < 10 else {}
        if c % 7 == 3:
            column_meta["dimension"] = {"sql": f"CASE WHEN ${{TABLE}}.c{c} > 0 THEN ${{c{c - 1}}} END"}
        graph.add_column(Column(f"{node_id}#c{c}", node_id, f"c{c}", data_type="timestamp" if c == 1 else "numeric", meta=column_meta))
start = time.perf_counter()
summary = link_lightdash(graph, scan)
link_s = time.perf_counter() - start
print(json.dumps({
    "read_s": read_s, "read_mb": read_mb, "json_mb": size / 2**20, "link_s": link_s,
    "link_mb": (peak() - base) / 2**20, "charts": len(scan["charts"]),
    "dashboards": len(scan["dashboards"]), "consumers": summary.consumers, "links": summary.links,
    "unknowns": summary.unknowns, "edges": graph.stats()["edges"],
}))
"""

MODELS, COLUMNS, CHARTS, DASHBOARDS = 200, 30, 5_000, 500


def chart(i: int) -> str:
    model = i % MODELS
    joined = (model + 1) % MODELS
    dimensions = ", ".join(
        [f"m{model}_c1_month", f"m{model}_c2", f"m{model}_c3", f"m{joined}_c4", f"m{model}_c5"]
    )
    metrics = ", ".join(f"m{model}_total{k}" for k in range(5)) + f", m{model}_ratio0"
    filters = "".join(
        f"        - target: {{fieldId: m{model}_c{6 + k}}}\n          operator: notNull\n"
        for k in range(4)
    )
    return (
        f"version: 1\nname: Chart {i}\nslug: chart-{i}\nspaceSlug: shop\ntableName: m{model}\n"
        f"dashboardSlug: dashboard-{i % DASHBOARDS}\nmetricQuery:\n  exploreName: m{model}\n"
        f"  dimensions: [{dimensions}]\n  metrics: [{metrics}]\n"
        f"  filters:\n    dimensions:\n      and:\n{filters}"
        f"  sorts:\n    - {{fieldId: m{model}_c2, descending: true}}\n"
        "  tableCalculations:\n"
        f"    - {{name: share, displayName: Share, sql: '${{m{model}.total0}} / 2'}}\n"
        "  additionalMetrics:\n"
        f"    - {{name: extra, table: m{model}, type: sum, sql: '${{TABLE}}.c9 - ${{TABLE}}.c8'}}\n"
        "chartConfig: {type: cartesian, config: {}}\n"
    )


def dashboard(d: int) -> str:
    tiles = "".join(
        f"  - type: saved_chart\n    properties: {{chartSlug: chart-{d + k * DASHBOARDS}}}\n"
        for k in range(CHARTS // DASHBOARDS)
    )
    return (
        f"version: 1\nname: Dashboard {d}\nslug: dashboard-{d}\nspaceSlug: shop\ntabs: []\n"
        f"tiles:\n{tiles}filters:\n  dimensions:\n"
        f"    - target: {{fieldId: m{d % MODELS}_c2, tableName: m{d % MODELS}}}\n"
    )


def main() -> None:
    sys.stdout.write(f"Python {sys.version.split()[0]}, {sys.platform}\n")
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder) / "project"
        (root / "lightdash" / "charts").mkdir(parents=True)
        (root / "lightdash" / "dashboards").mkdir()
        for i in range(CHARTS):
            (root / "lightdash" / "charts" / f"chart-{i}.yml").write_text(chart(i))
        for d in range(DASHBOARDS):
            (root / "lightdash" / "dashboards" / f"dashboard-{d}.yml").write_text(dashboard(d))
        done = subprocess.run(
            [sys.executable, "-c", CHILD, str(root), str(MODELS), str(COLUMNS)],
            capture_output=True,
            text=True,
            timeout=600,
        )
    if done.returncode:
        sys.stdout.write(f"failed: {done.stderr[-500:]}\n")
        return
    got = json.loads(done.stdout)
    sys.stdout.write(
        f"{CHARTS:,} charts and {DASHBOARDS:,} dashboards over {MODELS} models of {COLUMNS} "
        f"columns:\n"
        f"  read {got['read_s']:.2f} s, {got['read_mb']:.0f} MB, {got['json_mb']:.1f} MB of JSON\n"
        f"  link {got['link_s']:.2f} s, {got['link_mb']:.0f} MB in all\n"
        f"  {got['consumers']:,} consumers, {got['links']:,} links, {got['edges']:,} edges, "
        f"{got['unknowns']} unknowns\n"
    )


if __name__ == "__main__":
    main()
