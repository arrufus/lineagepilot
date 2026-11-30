"""Time one read of a workspace's LookML on heavy projects (tasks 9.2 to 9.4).

Each project is written to a temporary folder, then read with ``scan_looker`` in a fresh
interpreter, which reports the seconds, how much its peak memory grew, and the size of the JSON
the reader's child process would send. The reader runs with a 120 s limit (``SCAN_TIMEOUT_S``) and
at least 4 GB of memory, as every reader does.

    uv run python scripts/looker_scan_budget.py
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path

CHILD = r"""
import json, resource, sys, time
from lineagepilot_core.readers.looker.scan import scan_looker
def peak():
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return r if sys.platform == "darwin" else r * 1024
base = peak()
start = time.perf_counter()
found = scan_looker(sys.argv[1], sys.argv[1])
seconds = time.perf_counter() - start
size = len(json.dumps(found))
print(json.dumps({
    "s": seconds, "mb": (peak() - base) / 2**20, "json_mb": size / 2**20,
    "views": len(found["views"]), "explores": len(found["explores"]),
    "unknowns": len(found["unknowns"]), "problems": found["problems"],
    "reads": sum(len(v.get("table", {}).get("reads", ())) for v in found["views"]),
}))
"""


def view(name: str, fields: int) -> str:
    body = "".join(
        f'  dimension: d{i} {{\n    type: string\n    label: "Dimension {i}"\n'
        f"    sql: ${{TABLE}}.d{i} ;;\n  }}\n"
        for i in range(fields)
    )
    return (
        f"view: {name} {{\n  sql_table_name: @{{schema}}.{name} ;;\n{body}"
        "  measure: count { type: count }\n}\n"
    )


def large(root: Path) -> None:
    """2,000 views of 25 fields, 20 models that include them all, each with a refinement file
    of 100 of them and 50 explores of 3 joins."""
    (root / "views").mkdir(parents=True)
    (root / "manifest.lkml").write_text('constant: schema { value: "analytics" }\n')
    for i in range(2_000):
        (root / "views" / f"v{i}.view.lkml").write_text(view(f"v{i}", 25))
    for m in range(20):
        refined = "".join(
            f"view: +v{(m * 100 + j) % 2_000} {{ dimension: extra {{ sql: ${{TABLE}}.x ;; }} }}\n"
            for j in range(100)
        )
        (root / f"r{m}.lkml").write_text(refined)
        explores = "".join(
            f"explore: e{j} {{ from: v{j} join: v{j + 1} {{}} join: v{j + 2} {{}} "
            f"join: v{j + 3} {{}} }}\n"
            for j in range(50)
        )
        (root / f"m{m}.model.lkml").write_text(
            f'include: "/views/*.view"\ninclude: "/r{m}.lkml"\n{explores}'
        )


def everything_includes_everything(root: Path) -> None:
    """1,000 view files, each including every file."""
    root.mkdir(parents=True)
    for i in range(1_000):
        (root / f"v{i}.view.lkml").write_text('include: "/**/*"\n' + view(f"v{i}", 5))


def at_the_cap(root: Path) -> None:
    """64 MB of LookML, the reader's cap in all: 32 files of 2 MB of views, one model."""
    (root / "views").mkdir(parents=True)
    per_file = "".join(view(f"v{{n}}_{i}", 20) for i in range(330))
    for n in range(32):
        (root / "views" / f"f{n}.view.lkml").write_text(per_file.replace("{n}", str(n)))
    (root / "shop.model.lkml").write_text('include: "/views/*.view"\n')


# About 2 KB of SQL, as a derived table writes it: a CTE, joins, a window and a templated filter
DERIVED = """
      WITH base AS (
        SELECT o.id, o.customer_id, o.amount, c.name, DATE_TRUNC('month', o.created_at) AS month
        FROM analytics.orders_{n} o
        LEFT JOIN analytics.customers c ON c.id = o.customer_id
        WHERE o.status IN ('paid', 'shipped') AND {{% condition f %}} c.name {{% endcondition %}}
      ),
      ranked AS (
        SELECT customer_id, month, SUM(amount) AS total, COUNT(*) AS orders,
          ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY month) AS seq,
          LAG(SUM(amount)) OVER (PARTITION BY customer_id ORDER BY month) AS previous
        FROM base
        GROUP BY 1, 2
        HAVING SUM(amount) > 100
      )
      SELECT r.*, s.segment, s.region, p.plan_name
      FROM ranked r
      JOIN ${{segments_{m}.SQL_TABLE_NAME}} s ON s.customer_id = r.customer_id
      LEFT JOIN analytics.plans p ON p.customer_id = r.customer_id AND p.month = r.month
      WHERE r.seq <= 24 AND COALESCE(r.previous, 0) >= 0
      UNION ALL
      SELECT customer_id, month, 0, 0, 0, NULL, 'none', 'none', 'none'
      FROM analytics.inactive_{n}
"""


def derived_sql(root: Path) -> None:
    """About 16 MB of derived-table SQL, the reader's cap, in files under 2 MB: 14,850 views of
    1 KB of SQL each, each reading another view's table."""
    (root / "views").mkdir(parents=True)
    for f in range(9):
        text = "".join(
            f"view: d{f}_{i} {{\n  derived_table: {{\n    sql:{DERIVED.format(n=i, m=f)};;\n"
            f"  }}\n  dimension: id {{ sql: ${{TABLE}}.id ;; }}\n}}\n"
            for i in range(1_650)
        )
        text += f"view: segments_{f} {{\n  sql_table_name: analytics.segments ;;\n}}\n"
        (root / "views" / f"d{f}.view.lkml").write_text(text)
    (root / "shop.model.lkml").write_text('include: "/views/*.view"\n')


def traced_sql(root: Path) -> None:
    """About 8 MB of derived-table SQL whose columns are traced, the reader's cap for tracing:
    the same SQL as above without its UNION, which is not traced, and a field on each column."""
    (root / "views").mkdir(parents=True)
    sql = DERIVED.split("UNION ALL")[0]
    fields = "".join(
        f"  dimension: {c} {{ sql: ${{TABLE}}.{c} ;; }}\n"
        for c in ("customer_id", "month", "total", "orders", "segment", "region", "plan_name")
    )
    for f in range(5):
        text = "".join(
            f"view: d{f}_{i} {{\n  derived_table: {{\n    sql:{sql.format(n=i, m=f)};;\n"
            f"  }}\n{fields}}}\n"
            for i in range(1_150)
        )
        text += f"view: segments_{f} {{\n  sql_table_name: analytics.segments ;;\n}}\n"
        (root / "views" / f"d{f}.view.lkml").write_text(text)
    (root / "shop.model.lkml").write_text('include: "/views/*.view"\n')


def dashboards(root: Path) -> None:
    """1,000 LookML dashboards of 20 elements of 5 fields, over 200 views of 25 fields."""
    (root / "views").mkdir(parents=True)
    (root / "manifest.lkml").write_text('constant: schema { value: "analytics" }\n')
    for i in range(200):
        (root / "views" / f"v{i}.view.lkml").write_text(view(f"v{i}", 25))
    explores = "".join(f"explore: v{i} {{}}\n" for i in range(200))
    (root / "shop.model.lkml").write_text(
        f'include: "/views/*.view"\ninclude: "/*.dashboard"\n{explores}'
    )
    for d in range(1_000):
        elements = "".join(
            f"  - name: e{e}\n    model: shop\n    explore: v{(d + e) % 200}\n"
            f"    fields: [{', '.join(f'v{(d + e) % 200}.d{k}' for k in range(5))}]\n"
            for e in range(20)
        )
        (root / f"d{d}.dashboard.lookml").write_text(f"- dashboard: d{d}\n  elements:\n{elements}")


CASES: dict[str, Callable[[Path], None]] = {
    "2,000 views in 20 models": large,
    "1,000 files include all": everything_includes_everything,
    "64 MB of views, one model": at_the_cap,
    "16 MB of derived SQL": derived_sql,
    "8 MB of traced SQL": traced_sql,
    "1,000 dashboards": dashboards,
}


def main() -> None:
    sys.stdout.write(f"Python {sys.version.split()[0]}, {sys.platform}\n")
    sys.stdout.write(
        f"{'case':28}{'s':>8}{'MB':>8}{'JSON MB':>9}{'views':>8}{'tables':>8}{'unknowns':>10}"
        "  problems\n"
    )
    for name, make in CASES.items():
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / "project"
            make(root)
            done = subprocess.run(
                [sys.executable, "-c", CHILD, str(root)],
                capture_output=True,
                text=True,
                timeout=600,
            )
        if done.returncode:
            sys.stdout.write(f"{name:28}failed: {done.stderr[-300:]}\n")
            continue
        got = json.loads(done.stdout)
        sys.stdout.write(
            f"{name:28}{got['s']:>8.2f}{got['mb']:>8.0f}{got['json_mb']:>9.1f}"
            f"{got['views']:>8}{got['reads']:>8}{got['unknowns']:>10}  {got['problems'] or ''}\n"
        )


if __name__ == "__main__":
    main()
