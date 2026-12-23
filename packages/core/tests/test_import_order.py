"""Every module of lineagepilot_core can be the first one imported (LP-xv6).

A reader's child process, a script and the server each import a different module first. A cycle
between two packages, such as the graph importing a reader's categories that import the annotation
file that imports the graph, fails only when one of them is first, which a test suite that imports
the graph first never sees. So each module is imported first, in a fresh interpreter, with the
package forgotten between them.
"""

from __future__ import annotations

import subprocess
import sys

SCRIPT = """
import importlib, pkgutil, sys
import lineagepilot_core
found = pkgutil.walk_packages(lineagepilot_core.__path__, "lineagepilot_core.")
names = sorted(m.name for m in found)
for name in names:
    for loaded in [m for m in sys.modules if m.split(".")[0] == "lineagepilot_core"]:
        del sys.modules[loaded]
    try:
        importlib.import_module(name)
    except Exception as e:
        print(f"{name}: {type(e).__name__}: {e}")
print(len(names), "modules")
"""


def test_each_module_can_be_imported_first():
    done = subprocess.run(
        [sys.executable, "-c", SCRIPT], capture_output=True, text=True, timeout=120
    )
    assert done.returncode == 0, done.stderr
    *failed, count = done.stdout.strip().splitlines()
    assert failed == []
    assert int(count.split()[0]) > 100
