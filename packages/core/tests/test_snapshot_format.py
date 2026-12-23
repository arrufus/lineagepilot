"""A change to what a snapshot holds must change SNAPSHOT_FORMAT, so a rollback stays safe.

The language server caches the graph as a snapshot, keyed by the core's version and
``SNAPSHOT_FORMAT``, and drops one whose key does not match. The core's version does not change
between releases, so the format is the only guard. If the graph model changed and the format did
not, a server of an earlier release, after a rollback, would load a snapshot written by a later
one, which it cannot read correctly (docs/release.md, "Rolling back to an earlier release").

When this fails: bump SNAPSHOT_FORMAT in snapshot.py, and record the new model's fingerprint
under the new number below.
"""

from __future__ import annotations

import dataclasses
import enum
import hashlib
import inspect

from lineagepilot_core.graph import model
from lineagepilot_core.snapshot import SNAPSHOT_FORMAT

# SNAPSHOT_FORMAT -> the fingerprint of the graph model it holds
MODEL_OF_FORMAT = {
    2: "97e717244a3dcfe9a82a679ad3b7420900be58e9a142ad3d1f2ab4cfacb797b0",
    # The same model, written as JSON lines in batches (LP-dtt)
    3: "97e717244a3dcfe9a82a679ad3b7420900be58e9a142ad3d1f2ab4cfacb797b0",
    # Phase 7: pipeline, task and consumer kinds with a tool and a subkind, the edges loads,
    # consumes and part_of, and the dbt semantic layer in the graph (tasks 7.1 and 7.8)
    4: "434b7ff483c9e1ad7eb1e002af4458fa81027e4c1a2ef56e3c5135c854a2d633",
    # Phase 8: the origin dagster_defs, and ReaderSummary for readers after Airflow (task 8.2)
    5: "74ec3c0d702d6b86d41d63a9d6eb72792fc843a6d449bd7f6bed7f278533934f",
    # Phase 9: the origin lookml (task 9.2)
    6: "c21e24b3b0a2e75fea32fa9c82fd62f83aa877426467a81f6bd918200beb1486",
    # A reader's summary counts the consumers it does not link (task 9.3)
    7: "7e0db2ed712d8a109618d63cc2beff2aa0686f74795aa01187cfc70e5626f489",
    # The origin lightdash (task 9.5)
    8: "067ee66b9cf4c71416142bdc9c5057de6028b1b570de74f2b5885da653f64995",
    # The origin powerbi_project (task 9.6)
    9: "2247a82964032bc5aaab483036de2e5edeac24d52c07ac7f749b29d173691d58",
    # Phase 10: the origin databricks_bundle (task 10.5)
    10: "df787844f73ee3e87714fe8edd7b905c130e88d487ffafe6a46c5c3e034012b7",
    # The origin github_workflow (task 10.8)
    11: "98046e27d6de9319edc6f3ef3001ef37ca9baa2a74d08df55ad20982ffdb677b",
    # A reader's summary names the Databricks bundles it read, each with its target (task 10.9)
    12: "6e401b68851af5a07063b7bb4b432a4398de853f5874d778ef4788677559d2c9",
    # A node's config_paths: the files whose settings it takes, a Databricks bundle's (LP-255.10)
    13: "bddbefd5cd670277be40fad0a9baff281bc97c48939a996329fe134470418f50",
    # The confidence observed, from a record of a run (D-11, LP-sn4)
    14: "880486dcb4ab09850fa1b78a371c5c8861f3b372fcb661fd510d18985826cf22",
    # The manifest's macros, and those each model, seed and snapshot calls (LP-a04)
    15: "06d0c48e8f1277bc577f5e13f700efc468aa1553f9c92f8a27cb4e00c348df44",
    # A node's settings and compiled SQL fingerprints, to compare how its columns are computed
    # (LP-85e)
    16: "be99b8bf616acde6bc5cd62c8803efb10d811393a76d6ed033ece79c5ffec054",
    # What the annotation file declares that no reader links, which no snapshot holds (LP-zng)
    17: "673a44ac5e3a1b3d6488ba399e44c8e68bdf6f52a3161e15d1550cb0b7d9ab50",
    # The origin dlt_static (task 11.4)
    18: "80b64d952a409107023be8383706470e62c19d5f6336aa8d9045da8d3ce5a110",
    # The origin meltano (task 11.5)
    19: "2b74ffc748caa55758db69629a70032838bedb9ab688117568bc98b5a0100acc",
    # The origin openlineage (task 11.6)
    20: "cd6ec12e66c29232de8cdd3b5bd3af1cda6a152dde5a4a0389e6bf3061663ceb",
}


def model_shape() -> str:
    """Every enum's values and every record's fields in the graph model, as text."""
    parts = []
    for name, obj in sorted(vars(model).items()):
        if not (inspect.isclass(obj) and obj.__module__ == model.__name__):
            continue
        if issubclass(obj, enum.Enum):
            parts.append(f"{name}: " + ",".join(m.value for m in obj))
        elif dataclasses.is_dataclass(obj):
            parts.append(f"{name}(" + ",".join(f.name for f in dataclasses.fields(obj)) + ")")
    return "\n".join(parts)


def test_the_snapshot_format_names_the_model_it_holds():
    fingerprint = hashlib.sha256(model_shape().encode()).hexdigest()
    assert MODEL_OF_FORMAT.get(SNAPSHOT_FORMAT) == fingerprint, (
        "The graph model changed, so snapshots written now differ from older ones. Bump "
        f"SNAPSHOT_FORMAT (now {SNAPSHOT_FORMAT}) and add {{<new format>: {fingerprint!r}}} to "
        "MODEL_OF_FORMAT, so a server of an earlier release ignores the new snapshots after a "
        "rollback instead of loading them."
    )


def test_the_shape_covers_the_records_and_kinds_a_snapshot_holds():
    shape = model_shape()
    for record in ("Node(", "Column(", "Edge(", "Unresolved(", "Evidence(", "Location("):
        assert record in shape
    assert "NodeKind: model," in shape and "EdgeKind: depends_on," in shape
