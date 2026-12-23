"""The workspace modules a pipeline's Python reads in map to its datasets (LP-7po5), as a task's do
to the task (LP-k2yn).

A module that a source imports was read, to tell whether importing it defines a dataset, but one
that defines none, such as a module of rules or names, mapped to no node. So a change to it was a
change to nothing, though the datasets whose code calls it may make other tables. Each dataset now
has, as files of its own, the modules its source file reads in, and those they read in turn.
"""

from __future__ import annotations

import json

from databricks_support import INGEST, PIPELINES, RAW_ORDERS, dataset, ingest, linked, read

from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import MetadataGraph
from lineagepilot_core.project import read_project
from lineagepilot_core.snapshot import from_dict, to_dict

LIBRARY = "file: {path: ../src/ingest.py}"
# Loads the table the dbt source raw_orders reads, from where its rules say
INGESTS = """\
import dlt
from rules import landing

@dlt.table(name="raw_orders")
def raw_orders():
    return spark.read.table(landing())
"""
RULES = "from names import LANDING\n\ndef landing():\n    return LANDING\n"
NAMES = "LANDING = 'landing.orders'\n"
OTHER = "import dlt\n\n@dlt.table\ndef other():\n    return spark.read.table('s.t')\n"
RAW = f"{INGEST}.raw_orders"


def mapped(graph: MetadataGraph, path: str) -> set[str]:
    return {n.id for n in graph.nodes_for_file(path)}


def files(extra: dict[str, str] | None = None, *libraries: str) -> dict[str, str]:
    return {
        PIPELINES: ingest(LIBRARY, *libraries),
        "src/ingest.py": INGESTS,
        "src/rules.py": RULES,
        "src/names.py": NAMES,
        **(extra or {}),
    }


class TestTheModulesItReadsIn:
    def test_a_module_its_file_imports_and_what_that_one_imports(self, repo):
        graph, scan = linked(repo, files())
        assert dataset(scan, "raw_orders")["files"] == ["src/rules.py", "src/names.py"]
        for path in ("../src/rules.py", "../src/names.py"):
            assert mapped(graph, path) == {RAW}
        # Its own file maps to it as before, and so does its pipeline's
        assert RAW in mapped(graph, "../src/ingest.py") & mapped(graph, f"../{PIPELINES}")

    def test_not_a_dataset_whose_file_does_not_import_it(self, repo):
        scan = read(repo, files({"src/other.py": OTHER}, "file: {path: ../src/other.py}"))
        assert "files" not in dataset(scan, "other")
        assert dataset(scan, "raw_orders")["files"] == ["src/rules.py", "src/names.py"]

    def test_a_module_that_defines_datasets_is_one_of_the_importers_files(self, repo):
        """A source that imports another, which defines datasets, runs its code: the other is a
        file of the importer's datasets too, and its own datasets have its own imports."""
        importer = "import dlt\nimport other\n\n" + OTHER.split("\n\n", 1)[1].replace(
            "other", "mine"
        )
        given = {"src/ingest.py": importer, "src/other.py": "from rules import landing\n" + OTHER}
        scan = read(repo, files(given))
        assert dataset(scan, "mine")["files"] == ["src/other.py", "src/rules.py", "src/names.py"]
        assert dataset(scan, "other")["files"] == ["src/rules.py", "src/names.py"]

    def test_a_flow_in_another_file_gives_the_dataset_it_fills_that_files_modules(self, repo):
        made = "import dlt\n\ndlt.create_streaming_table('raw_orders')\n"
        flows = (
            "import dlt\nfrom rules import landing\n\n"
            "@dlt.append_flow(target='raw_orders')\n"
            "def more():\n    return spark.readStream.table(landing())\n"
        )
        given = {"src/ingest.py": made, "src/flows.py": flows}
        scan = read(repo, files(given, "file: {path: ../src/flows.py}"))
        # The flow's own file is one of them too (LP-8mq)
        found = dataset(scan, "raw_orders")["files"]
        assert found == ["src/flows.py", "src/rules.py", "src/names.py"]

    def test_none_that_is_not_in_the_workspace(self, repo):
        plain = OTHER.replace("import dlt\n", "import dlt\nimport requests\n")
        scan = read(repo, files({"src/ingest.py": plain}))
        assert "files" not in dataset(scan, "other")

    def test_a_snapshot_keeps_them(self, repo):
        graph, _ = linked(repo, files())
        again = from_dict(json.loads(json.dumps(to_dict(graph))))
        assert mapped(again, "../src/rules.py") == {RAW}


class TestInTheReview:
    def test_a_change_to_a_module_of_rules_is_a_change_to_the_dataset(self, repo):
        graph, _ = linked(repo, files())
        changed = [ChangedFile("../src/names.py", FileStatus.MODIFIED)]
        review = review_changes(graph, changed, read_project(repo / "dbt"))
        assert [n["id"] for n in review["changedNodes"]] == [RAW]
        assert review["otherFiles"] == []
        impacted = {n["id"] for n in review["impacted"]}
        assert {RAW_ORDERS, "model.impact_shop.stg_orders"} <= impacted


class TestAFileOfFlows:
    """A SQL file that holds only flows defines no dataset, so it mapped to no node (LP-8mq). It is
    now a file of each dataset its flows fill, as their reads are that dataset's."""

    TABLES = "CREATE OR REFRESH STREAMING TABLE raw_orders;\n"
    FLOWS = (
        "CREATE FLOW more AS AUTO CDC INTO raw_orders\n"
        "FROM STREAM(landing.orders) KEYS (id) SEQUENCE BY updated_at;\n"
    )

    def given(self) -> dict[str, str]:
        libraries = ("file: {path: ../src/tables.sql}", "file: {path: ../src/flows.sql}")
        return {
            PIPELINES: ingest(*libraries),
            "src/tables.sql": self.TABLES,
            "src/flows.sql": self.FLOWS,
        }

    def test_it_maps_to_the_dataset(self, repo):
        graph, scan = linked(repo, self.given())
        found = dataset(scan, "raw_orders")
        assert found["files"] == ["src/flows.sql"]
        assert found["reads"] == [
            {"table": ["impact_shop", "landing", "orders"], "file": "src/flows.sql", "line": 2}
        ]
        assert mapped(graph, "../src/flows.sql") == {RAW}

    def test_a_change_to_it_is_a_change_to_the_dataset(self, repo):
        graph, _ = linked(repo, self.given())
        changed = [ChangedFile("../src/flows.sql", FileStatus.MODIFIED)]
        review = review_changes(graph, changed, read_project(repo / "dbt"))
        assert [n["id"] for n in review["changedNodes"]] == [RAW]
        assert review["otherFiles"] == []
        assert {RAW_ORDERS, "model.impact_shop.stg_orders"} <= {n["id"] for n in review["impacted"]}
