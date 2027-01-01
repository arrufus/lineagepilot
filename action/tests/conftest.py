"""The action's script, this folder's helpers, and core's test helpers, importable as modules.

Run from the repository's root, with core's environment, which has lineagepilot-core:

    uv run --project packages/core --locked pytest -p no:cacheprovider action/tests
"""

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
for folder in (HERE.parent, HERE, HERE.parents[1] / "packages" / "core" / "tests"):
    sys.path.insert(0, str(folder))
