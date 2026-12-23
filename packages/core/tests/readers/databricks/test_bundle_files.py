"""A bundle's own file, and each file it includes that defines no job or pipeline, map to every job,
pipeline, task and dataset of the bundle (LP-255.10).

A bundle's ``databricks.yml`` often holds only its name, its includes, its variables and its
targets, with its jobs and pipelines in ``resources/*.yml``. A change there can change every one of
them: the default target, a variable's value, a schema. So a change to it is a change to each, as a
change to the file that defines one is. Until now it mapped to nothing, and the review said "No
changed file maps to a node" and "nothing downstream".
"""

from __future__ import annotations

import json

import pytest
from databricks_support import INGEST, JOB, JOBS, PIPELINES, READER, SQL, ingest, linked, nightly
from support import copy_impact_shop

from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import DATABRICKS, MetadataGraph
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.snapshot import from_dict, to_dict

BUILD = (
    "- task_key: build\n  dbt_task:\n    project_directory: ../dbt\n"
    "    commands: [dbt run --select orders]\n"
)
# A dataset that is the table the dbt source raw_orders reads, so the pipeline is in the graph
LOADS = "CREATE OR REFRESH STREAMING TABLE raw_orders AS\nSELECT * FROM STREAM read_files('/v');\n"
# Included by the bundle's resources/*.yml, and defining no job or pipeline
VARIABLES = "resources/variables.yml"
# A second bundle, in a folder of its own, whose own file defines its job
TILL = {
    "till/databricks.yml": """\
        bundle: {name: till}
        targets: {dev: {default: true}}
        resources:
          jobs:
            customers:
              tasks:
                - task_key: build
                  dbt_task:
                    project_directory: ../dbt
                    commands: [dbt run --select stg_customers]
    """
}


def shop(repo, **more) -> MetadataGraph:
    graph, _ = linked(repo, {JOBS: nightly(BUILD), PIPELINES: ingest(), SQL: LOADS, **more})
    return graph


def ours(graph: MetadataGraph, bundle: str = "shop") -> set[str]:
    return {n.id for n in graph.nodes.values() if n.id.startswith(f"{DATABRICKS}:{bundle}/")}


def mapped(graph: MetadataGraph, path: str) -> set[str]:
    return {n.id for n in graph.nodes_for_file(path)}


class TestWhatMapsToTheBundlesNodes:
    def test_its_own_file_maps_to_every_job_pipeline_task_and_dataset(self, repo):
        graph = shop(repo)
        assert {JOB, f"{JOB}.build", INGEST, f"{INGEST}.raw_orders"} == ours(graph)
        assert mapped(graph, "../databricks.yml") == ours(graph)

    def test_so_does_a_file_it_includes_that_defines_no_job_or_pipeline(self, repo):
        graph = shop(repo, **{VARIABLES: "variables:\n  schema:\n    default: main_raw\n"})
        assert mapped(graph, f"../{VARIABLES}") == ours(graph)

    def test_a_file_that_defines_a_job_or_a_pipeline_maps_to_that_one_alone(self, repo):
        graph = shop(repo)
        assert mapped(graph, f"../{JOBS}") == {JOB, f"{JOB}.build"}
        assert mapped(graph, f"../{PIPELINES}") == {INGEST, f"{INGEST}.raw_orders"}

    def test_another_bundles_files_map_to_its_own_nodes_alone(self, repo):
        graph, _ = linked(repo, {JOBS: nightly(BUILD), **TILL})
        till = ours(graph, "till")
        assert till == {"databricks:till/job/customers", "databricks:till/job/customers.build"}
        assert mapped(graph, "../till/databricks.yml") == till
        assert mapped(graph, "../databricks.yml") == ours(graph) == {JOB, f"{JOB}.build"}

    def test_once_unlinked_they_map_to_nothing(self, repo):
        graph = shop(repo)
        READER.unlink(graph)
        assert mapped(graph, "../databricks.yml") == set()

    def test_a_snapshot_keeps_them(self, repo):
        graph = shop(repo)
        again = from_dict(json.loads(json.dumps(to_dict(graph))))
        assert mapped(again, "../databricks.yml") == ours(graph)
        # A node that takes no settings from a file writes nothing more than before
        [record] = [n for n in to_dict(graph)["nodes"] if n["id"] == "model.impact_shop.orders"]
        assert "config_paths" not in record


class TestInTheReview:
    @pytest.mark.parametrize("path", ["../databricks.yml", f"../{VARIABLES}"])
    def test_a_change_to_one_is_a_change_to_each_node_of_the_bundle(self, repo, path):
        graph = shop(repo, **{VARIABLES: "variables:\n  schema:\n    default: main_raw\n"})
        files = [ChangedFile(path, FileStatus.MODIFIED)]
        review = review_changes(graph, files, read_project(repo / "dbt"))
        assert {n["id"] for n in review["changedNodes"]} == ours(graph)
        assert review["otherFiles"] == []
        assert "No changed file maps to a node" not in review["markdown"]
        # What the pipeline loads, and what reads that, are downstream of the change
        impacted = {n["id"] for n in review["impacted"]}
        assert {"source.impact_shop.shop.raw_orders", "model.impact_shop.stg_orders"} <= impacted

    def test_on_impact_shop(self, tmp_path):
        """The issue's reproduction: impact-shop's databricks.yml holds only the bundle's name, its
        includes, a variable and its targets."""
        root = copy_impact_shop(tmp_path / "impact_shop", databricks=True)
        graph = index_project(root).graph
        READER.link(graph, READER.read(root, root, ["."], None))
        files = [ChangedFile("databricks.yml", FileStatus.MODIFIED)]
        review = review_changes(graph, files, read_project(root))
        bundle = ours(graph, "impact_shop")
        assert len(bundle) == 11
        assert {n["id"] for n in review["changedNodes"]} == bundle
        assert review["otherFiles"] == []


# A second job, in a file of its own, that runs dbt with a variable another file sets
WEEKLY = "resources/weekly.yml"
WEEKLY_JOB = "databricks:shop/job/weekly"
WEEKLY_FILE = """\
resources:
  jobs:
    weekly:
      tasks:
        - task_key: build
          dbt_task:
            project_directory: ../dbt
            schema: ${var.schema}
            commands: [dbt run --select stg_customers]
"""


def _with_schema(text: str) -> str:
    """A resources file that also defines a schema, which any job of the bundle can name."""
    return text.replace(
        "resources:\n", "resources:\n  schemas:\n    raw: {catalog_name: main, name: raw}\n", 1
    )


class TestAJobsFileThatSetsMore:
    """A file that defines a job or pipeline, and also sets what the bundle's others can use, is
    the bundle's settings as well (LP-07ti)."""

    @pytest.mark.parametrize(
        "text",
        [
            nightly(BUILD) + "variables:\n  schema:\n    default: main_raw\n",
            nightly(BUILD) + "targets:\n  prod:\n    mode: production\n",
            _with_schema(nightly(BUILD)),
        ],
        ids=["variables", "targets", "a schema"],
    )
    def test_it_maps_to_every_node_of_the_bundle(self, repo, text):
        graph = shop(repo, **{JOBS: text})
        assert mapped(graph, f"../{JOBS}") == ours(graph)
        assert mapped(graph, f"../{PIPELINES}") == {INGEST, f"{INGEST}.raw_orders"}

    def test_the_scan_says_which_files_set_more(self, repo):
        variables = "variables:\n  schema:\n    default: main_raw\n"
        _, scan = linked(repo, {JOBS: nightly(BUILD) + variables, PIPELINES: ingest()})
        [bundle] = scan["bundles"]
        assert bundle["settings"] == [JOBS]
        assert set(bundle["files"]) == {"databricks.yml", JOBS, PIPELINES}

    def test_a_scan_from_before_it_maps_the_file_to_its_job_alone(self, repo):
        text = nightly(BUILD) + "variables:\n  schema:\n    default: main_raw\n"
        _, scan = linked(repo, {JOBS: text, PIPELINES: ingest(), SQL: LOADS})
        for bundle in scan["bundles"]:
            del bundle["settings"]
        graph = index_project(repo / "dbt").graph
        READER.link(graph, scan)
        assert mapped(graph, f"../{JOBS}") == {JOB, f"{JOB}.build"}

    def test_the_issues_reproduction(self, repo):
        """resources/nightly.yml defines the job nightly and a variable the job weekly, in a file
        of its own, uses. A change to the variable is a change to weekly too."""
        text = nightly(BUILD) + "variables:\n  schema:\n    default: main_raw\n"
        graph = shop(repo, **{JOBS: text, WEEKLY: WEEKLY_FILE})
        assert {WEEKLY_JOB, f"{WEEKLY_JOB}.build"} <= ours(graph)
        files = [ChangedFile(f"../{JOBS}", FileStatus.MODIFIED)]
        review = review_changes(graph, files, read_project(repo / "dbt"))
        changed = {n["id"] for n in review["changedNodes"]}
        assert {JOB, WEEKLY_JOB, f"{WEEKLY_JOB}.build"} <= changed
        assert mapped(graph, f"../{WEEKLY}") == {WEEKLY_JOB, f"{WEEKLY_JOB}.build"}
