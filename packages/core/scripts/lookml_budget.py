"""Time the LookML parser, and lkml 1.3.7 beside it, on the worst 2 MB inputs (task 9.1).

Each case runs in a fresh interpreter, which reports the seconds to parse and how much its peak
memory grew. 2 MB is the reader's cap on one file. Run it with lkml installed to compare:

    uv run --no-config --no-project --python 3.13 --with "lkml==1.3.7" --with-editable . \
        python scripts/lookml_budget.py

lkml's cases that hang (a lone ";") are not run; tests/readers/looker/test_lookml.py has them.
"""

from __future__ import annotations

import json
import subprocess
import sys
from importlib.util import find_spec

MB = 1024 * 1024
SIZE = 2 * MB - 1024

CHILD = r"""
import json, resource, sys, time
text = sys.stdin.read()
if sys.argv[1] == "ours":
    from lineagepilot_core.readers.looker.lookml import LookMLError, parse
else:
    from lkml import parse
    LookMLError = Exception
def peak():
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return r if sys.platform == "darwin" else r * 1024
base = peak()
start = time.perf_counter()
try:
    parse(text)
    outcome = "read"
except (LookMLError, Exception) as e:
    outcome = type(e).__name__
print(json.dumps({"s": time.perf_counter() - start, "mb": (peak() - base) / 2**20, "outcome": outcome}))
"""


def fill(unit: str, size: int = SIZE) -> str:
    return unit * (size // len(unit))


def realistic(size: int = SIZE) -> str:
    fields = "".join(
        f'  dimension: d{i} {{\n    type: string\n    label: "Dimension {i}"\n'
        f"    sql: ${{TABLE}}.d{i} ;;\n  }}\n"
        for i in range(20)
    )
    parts, n = [], 0
    while sum(map(len, parts)) < size - 4096:
        parts.append(
            f"view: orders_{n} {{\n  sql_table_name: analytics.orders ;;\n{fields}"
            "  measure: count { type: count drill_fields: [d0, d1, d2] }\n}\n"
        )
        n += 1
    return "".join(parts)


def nested(depth: int, inner: str) -> str:
    return "a: {\n" * depth + inner + "}\n" * depth


CASES = {
    "realistic views": realistic,
    "pairs at the top level": lambda: fill("a: b\n"),
    "empty blocks side by side": lambda: fill("a: {}\n"),
    "one list of 2 MB": lambda: "a: [" + fill("b, ", SIZE - 16) + "c]",
    "one list of pairs": lambda: "a: [" + fill("b: c, ", SIZE - 16) + "d: e]",
    "colons after one key": lambda: "a" + fill(":", SIZE - 8) + " b",
    "pairs 50 blocks deep": lambda: nested(50, fill("b: c\n", SIZE - 1024)),
    "comments": lambda: fill("# comment\n"),
    "spaces and newlines": lambda: fill(" \n"),
    "one SQL value of 2 MB": lambda: "sql: " + fill("x ", SIZE - 16) + ";;",
    "one quoted string of 2 MB": lambda: 'label: "' + fill("x", SIZE - 16) + '"',
}


def run(parser: str, text: str) -> dict:
    done = subprocess.run(
        [sys.executable, "-I", "-c", CHILD, parser],
        input=text,
        capture_output=True,
        text=True,
        timeout=300,
    )
    if done.returncode or not done.stdout.strip():
        return {"s": float("nan"), "mb": float("nan"), "outcome": f"failed: {done.stderr[-200:]}"}
    return json.loads(done.stdout)


def main() -> None:
    parsers = ["ours"] + (["lkml"] if find_spec("lkml") else [])
    sys.stdout.write(
        f"Python {sys.version.split()[0]}, {sys.platform}; seconds and peak memory growth, MB\n"
    )
    head = f"{'case':28}" + "".join(f"{p + ' s':>10}{p + ' MB':>10}" for p in parsers)
    sys.stdout.write(head + "  outcome\n")
    for name, make in CASES.items():
        text = make()
        row, outcomes = f"{name:28}", []
        for parser in parsers:
            got = run(parser, text)
            row += f"{got['s']:>10.2f}{got['mb']:>10.0f}"
            outcomes.append(f"{parser}: {got['outcome']}")
        sys.stdout.write(row + "  " + ", ".join(outcomes) + "\n")


if __name__ == "__main__":
    main()
