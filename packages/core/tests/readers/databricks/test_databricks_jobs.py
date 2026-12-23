"""A bundle's jobs (task 10.5): what each task type gives, as the reader reads it and as it is
linked; tasks merged by ``task_key`` and the order between them; and a job's schedule and trigger.

Each unknown with the lineage.yml entry that answers it is in test_databricks_unknowns.py."""

from __future__ import annotations

import json

import pytest
from databricks_support import (
    JOB,
    JOBS,
    RAW_ORDERS,
    READER,
    S,
    jobs,
    line_of,
    linked,
    nightly,
    out,
    read,
    reasons,
    task,
    unknowns,
    write,
)

from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import DATABRICKS, Confidence, EdgeKind, NodeKind, Origin
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.databricks import jobs as jobs_module
from lineagepilot_core.readers.databricks import resources
from lineagepilot_core.readers.databricks.link import (
    BUILDS,
    HOW,
    READS,
    RUNS_IN,
    RUNS_JOB,
    WRITES,
)

DOWNSTREAM_OF_ORDERS = {
    f"{S}.{name}"
    for name in ("orders", "order_counts", "customer_revenue", "revenue_tiers", "broken_report")
}
BUILD = """
- task_key: build
  dbt_task:
    project_directory: ../dbt
    commands:
      - dbt deps
      - dbt build --select orders+ --target ${bundle.target}
"""


def runs(graph, node_id: str) -> set[str]:
    return {d for (kind, d) in out(graph, node_id) if kind is EdgeKind.ORCHESTRATES}


class TestDbtTask:
    def test_each_command_runs_its_nodes(self, repo):
        text = nightly(BUILD)
        graph, scan = linked(repo, {JOBS: text})
        record = task(scan, "build")
        assert (record["type"], record["dbt"], record["unknowns"]) == ("dbt_task", True, [])
        deps, build = record["runs"]
        assert (deps["dbt_command"], deps["resolved_nodes"]) == ("deps", [])
        assert build["command"] == "dbt build --select orders+ --target dev"
        assert (build["status"], build["project_path"]) == ("resolved", "dbt")
        assert (build["file"], build["line"]) == (JOBS, line_of(text, "dbt build"))
        assert "project taken from the working directory dbt" in build["notes"]
        assert runs(graph, f"{JOB}.build") == DOWNSTREAM_OF_ORDERS
        edge = graph.edge(EdgeKind.ORCHESTRATES, f"{JOB}.build", f"{S}.orders")
        [evidence] = edge.evidence
        assert (edge.transformation, evidence.origin) == (HOW, Origin.DATABRICKS_BUNDLE)
        # Paths in the graph are the project's, as every reader's are
        assert evidence.location.path == f"../{JOBS}"
        assert evidence.location.start_line == line_of(text, "dbt build") - 1
        assert unknowns(graph) == []

    def test_the_task_and_its_job_are_nodes(self, repo):
        graph, _ = linked(repo, {JOBS: nightly(BUILD, "name: Nightly build\n")})
        job, build = graph.nodes[JOB], graph.nodes[f"{JOB}.build"]
        assert (job.kind, job.tool, job.subkind, job.name) == (
            NodeKind.PIPELINE,
            DATABRICKS,
            "job",
            "Nightly build",
        )
        assert (build.kind, build.subkind, build.name) == (NodeKind.TASK, "dbt_task", "build")
        assert build.properties["pipeline"] == job.properties["pipeline"] == "shop/job/nightly"
        assert job.file_path == build.file_path == f"../{JOBS}"
        assert job.properties["notes"] == ["read with the bundle's target dev"]
        assert job.properties["target"] == "dev"

    def test_a_job_with_no_name_is_named_by_its_key(self, repo):
        graph, _ = linked(repo, {JOBS: nightly(BUILD)})
        assert graph.nodes[JOB].name == "nightly"

    def test_and_so_is_one_whose_name_is_not_known(self, repo):
        graph, scan = linked(repo, {JOBS: nightly(BUILD, "name: ${var.nope} nightly\n")})
        assert scan["jobs"][0]["name"] is None and graph.nodes[JOB].name == "nightly"

    def test_a_bundle_the_cli_refuses_has_no_jobs(self, repo):
        write(
            repo,
            {
                "broken/databricks.yml": "bundle: {name: broken}\n",
                "broken/bundle.yml": "bundle: {name: broken}\n",
            },
        )
        scan = read(repo, {JOBS: nightly(BUILD)})
        assert [(j["bundle"], j["key"]) for j in scan["jobs"]] == [("shop", "nightly")]

    def test_a_project_directory_in_the_root_file_is_relative_to_it(self, repo):
        text = (
            "bundle:\n  name: shop\n"
            "resources:\n  jobs:\n    nightly:\n      tasks:\n"
            "        - task_key: build\n          dbt_task:\n"
            "            project_directory: dbt\n"
            "            commands: [dbt run --select orders]\n"
        )
        graph, _ = linked(repo, {"databricks.yml": text})
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders"}

    def test_the_variables_it_is_filled_in_with_are_noted(self, repo):
        write(
            repo,
            {
                "databricks.yml": "bundle: {name: shop}\ninclude: [resources/*.yml]\n"
                "variables:\n  dbt_folder: {default: ../dbt}\n"
            },
        )
        text = nightly(
            """
            - task_key: build
              dbt_task:
                project_directory: ${var.dbt_folder}
                commands: [dbt run --select orders]
            """
        )
        graph, scan = linked(repo, {JOBS: text})
        assert task(scan, "build")["notes"] == ["filled in with the variable dbt_folder"]
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders"}
        assert (
            "filled in with the variable dbt_folder"
            in (graph.nodes[f"{JOB}.build"].properties["notes"])
        )

    def test_a_project_in_the_workspace_is_matched_by_its_folders_name(self, repo):
        """A deployed bundle's files are under the user's workspace folder: the project is the one
        whose folder ends as that path does, a guess (``ProjectIndex``)."""
        text = nightly(
            """
            - task_key: build
              dbt_task:
                project_directory: /Workspace/Users/someone/.bundle/shop/dev/files/dbt
                commands: [dbt run --select orders]
            """
        )
        graph, _ = linked(repo, {JOBS: text})
        edge = graph.edge(EdgeKind.ORCHESTRATES, f"{JOB}.build", f"{S}.orders")
        assert edge.confidence is Confidence.HEURISTIC

    def test_a_task_that_names_no_project_runs_the_only_one(self, repo):
        """With another dbt project in the workspace, it is an unknown (see the unknowns' tests)."""
        text = nightly("- task_key: build\n  dbt_task: {commands: [dbt run --select orders]}\n")
        graph, scan = linked(repo, {JOBS: text})
        [run] = task(scan, "build")["runs"]
        assert any("assumed the only dbt project in the workspace" in n for n in run["notes"])
        edge = graph.edge(EdgeKind.ORCHESTRATES, f"{JOB}.build", f"{S}.orders")
        assert edge.confidence is Confidence.HEURISTIC

    def test_a_task_that_runs_another_dbt_project_is_that_projects(self, repo):
        write(repo, {"other/dbt_project.yml": "name: other\nprofile: other\n"})
        text = nightly(
            """
            - task_key: build
              dbt_task:
                project_directory: ../other
                commands: [dbt run --select orders]
            """
        )
        graph, scan = linked(repo, {JOBS: text})
        record = task(scan, "build")
        assert (record["dbt"], record["other_project"], record["runs"]) == (False, 1, [])
        assert JOB not in graph.nodes and graph.readers[DATABRICKS].unlinked == 1

    @pytest.mark.parametrize(
        ("commands", "reason"),
        [
            ("[]", "it has no dbt commands"),
            ("[{a: 1}]", "the command is not text"),
            ("['echo hi']", "the command does not run dbt: echo hi"),
        ],
    )
    def test_commands_that_run_no_dbt(self, repo, commands, reason):
        text = nightly(
            f"- task_key: build\n  dbt_task:\n    project_directory: ../dbt\n"
            f"    commands: {commands}\n"
        )
        scan = read(repo, {JOBS: text})
        record = task(scan, "build")
        assert [(c, r) for c, r, _ in reasons(record)] == [("not_literal", reason)]
        assert record["runs"] == []

    @pytest.mark.parametrize(
        "commands",
        [
            "[dbt run --select orders, dbt retry]",
            "['dbt run --select orders || dbt retry']",
        ],
    )
    def test_a_retry_of_its_own_commands(self, repo, commands):
        """What it runs again, the task is linked to already."""
        text = nightly(
            f"- task_key: build\n  dbt_task:\n    project_directory: ../dbt\n"
            f"    commands: {commands}\n"
        )
        graph, scan = linked(repo, {JOBS: text})
        assert [r["dbt_command"] for r in task(scan, "build")["runs"]] == ["run", "retry"]
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders"} and unknowns(graph) == []

    @pytest.mark.parametrize(
        "command", ["dbtf run --select orders", "python -m dbt.cli.main run --select orders"]
    )
    def test_another_name_for_dbt(self, repo, command):
        """dbt Fusion's ``dbtf``, and dbt run as a Python module (LP-s0tz)."""
        text = nightly(
            f"- task_key: build\n  dbt_task:\n    project_directory: ../dbt\n"
            f"    commands: ['{command}']\n"
        )
        graph, _ = linked(repo, {JOBS: text})
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders"} and unknowns(graph) == []

    def test_a_build_of_seeds_runs_no_model(self, repo):
        """--resource-type cuts what dbt build runs (LP-tsrw)."""
        text = nightly(
            "- task_key: build\n  dbt_task:\n    project_directory: ../dbt\n"
            "    commands: ['dbt build --resource-type seed --select orders']\n"
        )
        graph, scan = linked(repo, {JOBS: text})
        assert [r["resolved_nodes"] for r in task(scan, "build")["runs"]] == [[]]
        assert unknowns(graph) == []

    def test_a_dbt_command_known_only_when_the_job_runs(self, repo):
        text = nightly(
            "- task_key: build\n  dbt_task:\n    project_directory: ../dbt\n"
            "    commands: ['dbt {{job.parameters.command}} --select orders']\n"
        )
        scan = read(repo, {JOBS: text})
        [run] = task(scan, "build")["runs"]
        assert (run["status"], run["category"], run["resolved_nodes"]) == ("unknown", "jinja", None)

    def test_a_dynamic_value_reference_is_filled_in_when_the_job_runs(self, repo):
        text = nightly(
            """
            - task_key: build
              dbt_task:
                project_directory: ../dbt
                commands: ["dbt run --select {{job.parameters.models}}"]
            """
        )
        graph, _ = linked(repo, {JOBS: text})
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (f"{JOB}.build", "Jinja")
        assert found.reason.startswith(
            f"../{JOBS}:{line_of(text, 'dbt run')}: Databricks dynamic value reference in "
            "--select: {{job.parameters.models}}."
        )


WAREHOUSE = """
- task_key: build
  dbt_task:
    project_directory: ../dbt
    warehouse_id: abc123
    catalog: {catalog}
    schema: {schema}
    commands: [dbt run --select orders]
"""
BRONZE = "source.impact_shop.bronze.orders"


def manifest(repo, change) -> None:
    """The copy's manifest, changed in place by ``change``."""
    path = repo / "dbt" / "target" / "manifest.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    change(data)
    path.write_text(json.dumps(data), encoding="utf-8")


def a_source(database: str, schema: str, table: str = "orders"):
    """A source of the project that reads ``database.schema.table``, as bronze.orders."""

    def change(data):
        raw = data["sources"]["source.impact_shop.shop.raw_orders"]
        data["sources"][BRONZE] = {
            **raw,
            "unique_id": BRONZE,
            "source_name": "bronze",
            "name": table,
            "identifier": table,
            "database": database,
            "schema": schema,
            "relation_name": f'"{database}"."{schema}"."{table}"',
            "fqn": ["impact_shop", "bronze", table],
        }

    return change


class TestTheTasksProfile:
    """With a warehouse_id, Databricks makes the task's profile from its catalog and schema, so
    what it builds is there: a source that reads that table is loaded by the task (LP-uf2r)."""

    def test_a_source_that_reads_what_it_builds_is_loaded(self, repo):
        manifest(repo, a_source("main", "bronze"))
        graph, scan = linked(
            repo, {JOBS: nightly(WAREHOUSE.format(catalog="main", schema="bronze"))}
        )
        build = f"{JOB}.build"
        edges = out(graph, build)
        assert (EdgeKind.ORCHESTRATES, f"{S}.orders") in edges
        loads = edges[(EdgeKind.LOADS, BRONZE)]
        assert loads.confidence is Confidence.HEURISTIC and loads.transformation == BUILDS
        assert any(
            "the catalog main and the schema bronze, it builds main.bronze.orders" in note
            for note in graph.nodes[build].properties["notes"]
        )
        [link] = task(scan, "build")["runs"]
        assert link["builds"] == [{"node": f"{S}.orders", "table": ["main", "bronze", "orders"]}]

    def test_one_with_no_database_of_its_own_reads_the_catalog(self, repo):
        """Its database is the target's in the manifest, and the profile's catalog in the run."""
        manifest(repo, a_source("impact_shop", "bronze"))
        graph, _ = linked(repo, {JOBS: nightly(WAREHOUSE.format(catalog="main", schema="bronze"))})
        assert (EdgeKind.LOADS, BRONZE) in out(graph, f"{JOB}.build")

    def test_a_custom_schema_is_put_after_the_tasks(self, repo):
        def custom(data):
            data["nodes"][f"{S}.orders"]["config"]["schema"] = "marts"

        manifest(repo, a_source("main", "bronze_marts"))
        manifest(repo, custom)
        graph, scan = linked(
            repo, {JOBS: nightly(WAREHOUSE.format(catalog="main", schema="bronze"))}
        )
        [link] = task(scan, "build")["runs"]
        assert link["builds"][0]["table"] == ["main", "bronze_marts", "orders"]
        assert (EdgeKind.LOADS, BRONZE) in out(graph, f"{JOB}.build")

    def test_a_source_elsewhere_is_not(self, repo):
        manifest(repo, a_source("main", "silver"))
        graph, _ = linked(repo, {JOBS: nightly(WAREHOUSE.format(catalog="main", schema="bronze"))})
        assert not [k for k in out(graph, f"{JOB}.build") if k[0] is EdgeKind.LOADS]

    def test_the_catalog_and_schema_may_be_variables(self, repo):
        manifest(repo, a_source("impact_shop", "bronze"))
        text = nightly(WAREHOUSE.format(catalog="${var.catalog}", schema="bronze"))
        graph, scan = linked(repo, {JOBS: text})
        [link] = task(scan, "build")["runs"]
        assert link["builds"][0]["table"] == ["impact_shop", "bronze", "orders"]
        assert (EdgeKind.LOADS, BRONZE) in out(graph, f"{JOB}.build")

    @pytest.mark.parametrize(
        "task_text",
        [
            # No warehouse: the profile is the project's own
            BUILD,
            WAREHOUSE.replace("    catalog: {catalog}\n", "").format(schema="bronze"),
            WAREHOUSE.replace("    schema: {schema}\n", "").format(catalog="main"),
            WAREHOUSE.format(catalog="${var.nowhere}", schema="bronze"),
            WAREHOUSE.format(catalog="main", schema="'  '"),
        ],
    )
    def test_without_both_known_nothing_is_built_elsewhere(self, repo, task_text):
        manifest(repo, a_source("main", "bronze"))
        graph, scan = linked(repo, {JOBS: nightly(task_text)})
        assert all("builds" not in link for link in task(scan, "build")["runs"])
        assert not [k for k in out(graph, f"{JOB}.build") if k[0] is EdgeKind.LOADS]

    def test_not_where_the_project_names_its_own_schemas(self, repo):
        def macro(data):
            data.setdefault("macros", {})["macro.impact_shop.generate_schema_name"] = {
                "unique_id": "macro.impact_shop.generate_schema_name",
                "name": "generate_schema_name",
                "package_name": "impact_shop",
                "original_file_path": "macros/generate_schema_name.sql",
                "depends_on": {"macros": []},
            }

        manifest(repo, a_source("main", "bronze"))
        manifest(repo, macro)
        graph, _ = linked(repo, {JOBS: nightly(WAREHOUSE.format(catalog="main", schema="bronze"))})
        build = f"{JOB}.build"
        assert not [k for k in out(graph, build) if k[0] is EdgeKind.LOADS]
        assert any("names its own schemas" in n for n in graph.nodes[build].properties["notes"])


class TestSqlTask:
    LOAD = "INSERT INTO impact_shop.main_raw.raw_orders SELECT * FROM landing.orders"
    REPORT = (
        "-- What finance reads\n"
        "CREATE OR REPLACE TABLE reporting.revenue AS\n"
        "SELECT * FROM impact_shop.main.orders JOIN customer_revenue USING (customer_id)\n"
    )

    def sql_tasks(self, repo, **files):
        tasks = "".join(
            f"- task_key: {key}\n  sql_task:\n    warehouse_id: w\n"
            f"    file: {{path: ../src/{key}.sql}}\n"
            for key in files
        )
        return linked(repo, {JOBS: nightly(tasks)} | {f"src/{k}.sql": v for k, v in files.items()})

    def test_a_sql_files_tables(self, repo):
        graph, scan = self.sql_tasks(repo, load=self.LOAD, report=self.REPORT)
        assert task(scan, "report")["sql"] == {
            "file": "src/report.sql",
            "line": 1,
            "reads": [["impact_shop", "main", "orders"], [None, None, "customer_revenue"]],
            "writes": [[None, "reporting", "revenue"]],
        }
        # What it writes into a source's table is loaded; what it reads is consumed: by its full
        # name inferred, by the end of one relation's a guess (D-q)
        found = {k: e.confidence for k, e in out(graph, f"{JOB}.load").items()}
        assert found == {(EdgeKind.LOADS, RAW_ORDERS): Confidence.INFERRED}
        found = {k: e.confidence for k, e in out(graph, f"{JOB}.report").items()}
        assert found == {
            (EdgeKind.CONSUMES, f"{S}.orders"): Confidence.INFERRED,
            (EdgeKind.CONSUMES, f"{S}.customer_revenue"): Confidence.HEURISTIC,
        }
        reads = graph.edge(EdgeKind.CONSUMES, f"{JOB}.report", f"{S}.orders")
        loads = graph.edge(EdgeKind.LOADS, f"{JOB}.load", RAW_ORDERS)
        assert (reads.transformation, loads.transformation) == (READS, WRITES)
        # Evidence at the SQL file, with its hash
        [evidence] = reads.evidence
        assert (evidence.location.path, evidence.location.start_line) == ("../src/report.sql", 0)
        assert evidence.artifact.sha256 == scan["hashes"]["src/report.sql"]
        assert sorted(scan["hashes"]) == ["databricks.yml", JOBS, "src/load.sql", "src/report.sql"]
        assert graph.readers[DATABRICKS].links == 3

    def test_copy_into_a_sources_table_loads_it(self, repo):
        """As a Databricks job loads raw data: the table is written, not read."""
        graph, _ = self.sql_tasks(
            repo,
            land="USE CATALOG impact_shop;\n"
            "COPY INTO main_raw.raw_orders FROM 's3://landing/orders/' FILEFORMAT = CSV",
        )
        assert set(out(graph, f"{JOB}.land")) == {(EdgeKind.LOADS, RAW_ORDERS)}

    def test_truncating_a_sources_table_loads_it_and_a_grant_reads_nothing(self, repo):
        """A task that empties a source's table and grants on it is upstream of the source, not
        downstream of it (LP-zhmh)."""
        graph, scan = self.sql_tasks(
            repo,
            reset="TRUNCATE TABLE impact_shop.main_raw.raw_orders;\n"
            "GRANT SELECT ON TABLE impact_shop.main.orders TO `analysts`",
        )
        assert task(scan, "reset")["sql"]["reads"] == []
        assert set(out(graph, f"{JOB}.reset")) == {(EdgeKind.LOADS, RAW_ORDERS)}

    def test_writing_a_models_table_runs_it(self, repo):
        graph, _ = self.sql_tasks(repo, fix="UPDATE impact_shop.main.orders SET status = 'x'")
        edge = graph.edge(EdgeKind.ORCHESTRATES, f"{JOB}.fix", f"{S}.orders")
        assert edge is not None and edge.transformation == WRITES

    def test_a_job_whose_sql_touches_no_dbt_table_is_not_in_the_graph(self, repo):
        graph, _ = self.sql_tasks(repo, other="INSERT INTO a.b SELECT * FROM c.d")
        assert JOB not in graph.nodes and graph.readers[DATABRICKS].unlinked == 1

    def test_a_query_parameter_elsewhere_is_read_past(self, repo):
        graph, scan = self.sql_tasks(
            repo, report="SELECT * FROM impact_shop.main.orders WHERE day = {{ day }}\n"
        )
        assert task(scan, "report")["unknowns"] == []
        assert (EdgeKind.CONSUMES, f"{S}.orders") in out(graph, f"{JOB}.report")

    def test_a_table_named_by_a_query_parameter_is_not_guessed(self, repo):
        graph, scan = self.sql_tasks(repo, report="SELECT * FROM {{ catalog }}.main.orders\n")
        record = task(scan, "report")
        assert reasons(record)[0][:2] == (
            "sql",
            "src/report.sql: a table name is a template: {{ ... }}.main.orders",
        )
        assert record["sql"] is None

    @pytest.mark.parametrize(
        ("saved", "what"),
        [
            ("query: {query_id: q1}", "the query q1"),
            ("dashboard: {dashboard_id: d1}", "the dashboard d1"),
            ("alert: {alert_id: a1}", "the alert a1"),
            ("query: {}", "the query (not named)"),
        ],
    )
    def test_something_saved_in_the_workspace_is_a_service_object(self, repo, saved, what):
        text = nightly(f"- task_key: report\n  sql_task:\n    warehouse_id: w\n    {saved}\n")
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [
            (
                "service_object",
                f"it runs {what}, saved in the Databricks workspace",
                line_of(text, saved),
            )
        ]

    def test_one_with_no_sql(self, repo):
        text = nightly("- task_key: report\n  sql_task: {warehouse_id: w}\n")
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [
            ("not_literal", "it names no SQL to run", line_of(text, "sql_task"))
        ]

    def test_a_sql_file_in_the_workspace(self, repo):
        text = nightly(
            "- task_key: report\n  sql_task:\n    warehouse_id: w\n"
            "    file: {path: /Workspace/Shared/report.sql}\n"
        )
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [
            (
                "service_object",
                "the SQL file /Workspace/Shared/report.sql is in the Databricks workspace, not in "
                "the bundle's files",
                line_of(text, "file:"),
            )
        ]

    def test_a_sql_file_from_git(self, repo):
        text = nightly(
            "- task_key: report\n  sql_task:\n    warehouse_id: w\n"
            "    file: {path: report.sql, source: GIT}\n"
        )
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [
            (
                "remote_manifest",
                "the SQL file is checked out from the job's Git source when the job runs",
                line_of(text, "file:"),
            )
        ]

    @pytest.mark.parametrize(
        ("path", "category", "reason"),
        [
            ("../src/gone.sql", "not_literal", "src/gone.sql is not in the workspace"),
            ("../src", "not_literal", "src is not a regular file"),
            (
                "../../outside.sql",
                "not_literal",
                "../outside.sql is outside the workspace, and is not read",
            ),
        ],
    )
    def test_a_sql_file_that_cannot_be_read(self, repo, path, category, reason):
        write(repo, {"src/load.sql": "SELECT 1", "../outside.sql": "SELECT 1"})
        text = nightly(f"- task_key: report\n  sql_task:\n    file: {{path: {path}}}\n")
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [(category, reason, line_of(text, "file:"))]

    def test_a_sql_file_too_large_to_read(self, repo, monkeypatch):
        monkeypatch.setattr(resources, "FILE_SIZE_CAP", 4)
        graph, scan = self.sql_tasks(repo, load=self.LOAD)
        [(category, reason, _)] = reasons(task(scan, "load"))
        assert (category, reason) == ("limit", "src/load.sql is over 0 MB, and was not read")

    def test_task_files_past_the_budget_are_not_read(self, repo, monkeypatch):
        monkeypatch.setattr(jobs_module, "MAX_TOTAL", 10)
        graph, scan = self.sql_tasks(repo, a=self.LOAD, b=self.LOAD, c=self.LOAD)
        assert task(scan, "a")["sql"] is not None and task(scan, "b")["sql"] is None
        assert reasons(task(scan, "b"))[0][:2] == (
            "limit",
            "src/b.sql was not read: the task files read before it are over 0 MB",
        )
        assert scan["problems"] == ["2 task files were not read: over 0 MB was read first"]
        assert graph.readers[DATABRICKS].problems == tuple(scan["problems"])

    def test_one_task_file_past_the_budget(self, repo, monkeypatch):
        monkeypatch.setattr(jobs_module, "MAX_TOTAL", 10)
        _, scan = self.sql_tasks(repo, a=self.LOAD, b=self.LOAD)
        assert scan["problems"] == ["1 task file was not read: over 0 MB was read first"]

    def test_a_sql_file_that_is_not_text(self, repo):
        graph, scan = self.sql_tasks(repo, load=b"\xff\xfe SELECT")
        assert reasons(task(scan, "load"))[0][:2] == ("sql", "src/load.sql is not UTF-8 text")

    def test_sql_that_cannot_be_parsed(self, repo):
        graph, scan = self.sql_tasks(repo, load="SELECT FROM WHERE (((")
        [(category, reason, _)] = reasons(task(scan, "load"))
        assert category == "sql" and reason.startswith("src/load.sql: ")
        assert task(scan, "load")["sql"] is None

    def test_a_path_that_is_not_text(self, repo):
        text = nightly("- task_key: report\n  sql_task:\n    file: {path: [a]}\n")
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [
            ("not_literal", "the SQL file's path is not text", line_of(text, "file:"))
        ]


NOTEBOOK = """\
-- Databricks notebook source
-- MAGIC %md
-- MAGIC # The morning's revenue

-- COMMAND ----------

CREATE OR REPLACE TABLE reporting.revenue AS SELECT * FROM impact_shop.main.customer_revenue

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.table("impact_shop.main.orders").display()
"""


class TestNotebookTask:
    def notebook(self, repo, path: str, files=None):
        text = nightly(f"- task_key: report\n  notebook_task:\n    notebook_path: {path}\n")
        return text, linked(repo, {JOBS: text, **(files or {})})

    def test_a_sql_notebooks_tables_and_its_cells_in_another_language(self, repo):
        text, (graph, scan) = self.notebook(repo, "../src/report.sql", {"src/report.sql": NOTEBOOK})
        record = task(scan, "report")
        assert record["sql"]["reads"] == [["impact_shop", "main", "customer_revenue"]]
        assert reasons(record) == [
            (
                "shell_script",
                "the notebook src/report.sql has cells in another language (%python), not read",
                line_of(text, "notebook_path"),
            )
        ]
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.customer_revenue")}

    def test_a_sql_notebook_of_sql_alone(self, repo):
        notebook = NOTEBOOK.split("\n-- COMMAND ----------\n\n-- MAGIC %python")[0]
        _, (graph, scan) = self.notebook(repo, "../src/report.sql", {"src/report.sql": notebook})
        assert task(scan, "report")["unknowns"] == []
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.customer_revenue")}

    def test_a_notebook_from_git(self, repo):
        text = nightly(
            "- task_key: report\n  notebook_task:\n    notebook_path: report\n    source: GIT\n"
        )
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [
            (
                "remote_manifest",
                "the notebook is checked out from the job's Git source when the job runs",
                line_of(text, "source: GIT"),
            )
        ]

    def test_a_notebook_in_another_language(self, repo):
        files = {"src/report.scala": "val x = 1"}
        text, (graph, scan) = self.notebook(repo, "../src/report.scala", files)
        assert reasons(task(scan, "report")) == [
            (
                "shell_script",
                "the notebook src/report.scala is not in SQL or Python, and only those are read",
                line_of(text, "notebook_path"),
            )
        ]
        # Nothing else in the job touches dbt
        assert JOB not in graph.nodes

    def test_a_notebook_in_the_workspace(self, repo):
        text, (_, scan) = self.notebook(repo, "/Users/someone/report")
        assert reasons(task(scan, "report"))[0][:2] == (
            "service_object",
            "the notebook /Users/someone/report is in the Databricks workspace, not in the "
            "bundle's files",
        )

    def test_one_with_no_notebook(self, repo):
        text = nightly("- task_key: report\n  notebook_task: {base_parameters: {}}\n")
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "report")) == [
            ("not_literal", "it names no notebook", line_of(text, "notebook_task"))
        ]

    def test_a_sql_notebook_that_is_not_there(self, repo):
        _, (_, scan) = self.notebook(repo, "../src/gone.sql")
        assert reasons(task(scan, "report"))[0][:2] == (
            "not_literal",
            "src/gone.sql is not in the workspace",
        )

    def test_a_notebook_path_left_unfilled(self, repo):
        _, (_, scan) = self.notebook(repo, "${var.where}/report.sql")
        [(category, reason, _)] = reasons(task(scan, "report"))
        assert category == "not_literal"
        assert reason.startswith("notebook_path ${var.where}/report.sql: ${var.where} ")


class TestPaths:
    @pytest.mark.parametrize(
        ("path", "remote"),
        [
            ("/Workspace/shop/a.sql", True),
            ("dbfs:/shop/a.sql", True),
            ("s3://shop/a.sql", True),
            ("../src/a.sql", False),
            ("a b.sql", False),
            # No URL, and so a file's name, as it is for the CLI
            ("http://[a.sql", False),
        ],
    )
    def test_which_are_in_the_workspace(self, path, remote):
        assert resources.is_remote(path) is remote


class TestWhatATaskRuns:
    def test_the_bundles_pipeline(self, repo):
        text = (
            jobs(
                """
            nightly:
              tasks:
                - task_key: refresh
                  pipeline_task: {pipeline_id: "${resources.pipelines.landing.id}"}
            """
            )
            + "  pipelines:\n    landing:\n      name: landing\n"
        )
        scan = read(repo, {JOBS: text})
        record = task(scan, "refresh")
        assert (record["pipeline"], record["unknowns"]) == ("landing", [])

    def test_a_pipeline_task_in_a_job_in_the_graph_is_noted(self, repo):
        """One that has nothing to do with dbt is not in the graph, so there is nothing to link to.
        One that has is in test_databricks_pipelines.py."""
        text = (
            jobs(
                """
            nightly:
              tasks:
                - task_key: refresh
                  pipeline_task: {pipeline_id: "${resources.pipelines.landing.id}"}
                - task_key: build
                  dbt_task:
                    project_directory: ../dbt
                    commands: [dbt run --select orders]
            """
            )
            + "  pipelines:\n    landing:\n      name: landing\n"
        )
        graph, _ = linked(repo, {JOBS: text})
        refresh = graph.nodes[f"{JOB}.refresh"]
        assert refresh.properties["notes"] == ["runs the pipeline databricks:shop/pipeline/landing"]
        assert out(graph, refresh.id) == {}

    @pytest.mark.parametrize(
        ("spec", "category", "reason"),
        [
            (
                'pipeline_task: {pipeline_id: "${resources.pipelines.gone.id}"}',
                "not_literal",
                "it runs the pipeline gone, which the bundle does not define",
            ),
            (
                "pipeline_task: {pipeline_id: 0a1b2c}",
                "service_object",
                "it runs the pipeline 0a1b2c, defined in the Databricks workspace rather than in "
                "the bundle",
            ),
            (
                "pipeline_task: {full_refresh: true}",
                "not_literal",
                "it names no pipeline",
            ),
            (
                'run_job_task: {job_id: "${resources.jobs.gone.id}"}',
                "not_literal",
                "it runs the job gone, which the bundle does not define",
            ),
            (
                "run_job_task: {job_id: 1234}",
                "service_object",
                "it runs the job 1234, defined in the Databricks workspace rather than in the "
                "bundle",
            ),
            (
                'run_job_task: {job_id: "${resources.pipelines.landing.id}"}',
                "service_object",
                "it runs the job ${resources.pipelines.landing.id}, defined in the Databricks "
                "workspace rather than in the bundle",
            ),
        ],
    )
    def test_what_it_runs_is_not_the_bundles(self, repo, spec, category, reason):
        text = nightly(f"- task_key: t\n  {spec}\n")
        scan = read(repo, {JOBS: text})
        [(found, why, _)] = reasons(task(scan, "t"))
        assert (found, why) == (category, reason)

    def test_a_job_that_runs_a_job_in_the_graph_is_in_it(self, repo):
        """Followed as far as it goes: a job that runs one that runs dbt, and one that runs that."""
        text = jobs(
            """
            nightly:
              tasks:
                - task_key: build
                  dbt_task:
                    project_directory: ../dbt
                    commands: [dbt run --select orders]
            monthly:
              tasks:
                - task_key: weekly
                  run_job_task: {job_id: "${resources.jobs.weekly.id}"}
            weekly:
              tasks:
                - task_key: nightly
                  run_job_task: {job_id: "${resources.jobs.nightly.id}"}
            lonely:
              tasks:
                - task_key: script
                  spark_python_task: {python_file: ../src/script.py}
            """
        )
        graph, _ = linked(repo, {JOBS: text})
        weekly, monthly = "databricks:shop/job/weekly", "databricks:shop/job/monthly"
        edge = graph.edge(EdgeKind.TASK_DEPENDS_ON, f"{weekly}.nightly", JOB)
        assert edge.transformation == RUNS_JOB
        assert graph.edge(EdgeKind.TASK_DEPENDS_ON, f"{monthly}.weekly", weekly) is not None
        assert graph.nodes[f"{weekly}.nightly"].properties["notes"] == [f"runs the job {JOB}"]
        summary = graph.readers[DATABRICKS]
        assert (summary.pipelines, summary.unlinked, summary.opaque_tasks) == (3, 1, 1)
        assert "databricks:shop/job/lonely" not in graph.nodes

    def test_the_dbt_commands_it_gives_the_job(self, repo):
        text = nightly(
            '- task_key: t\n  run_job_task:\n    job_id: "${resources.jobs.nightly.id}"\n'
            "    dbt_commands: [dbt run --select orders]\n"
        )
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "t")) == [
            (
                "other_operator",
                "it gives the job it runs dbt commands of its own (dbt_commands), which are not "
                "read",
                line_of(text, "dbt_commands"),
            )
        ]

    @pytest.mark.parametrize(
        ("inner", "dbt"), [("dbt_task: {commands: [dbt run]}", True), ("notebook_task: {}", False)]
    )
    def test_a_for_each_task(self, repo, inner, dbt):
        text = nightly(
            "- task_key: each\n  for_each_task:\n    inputs: '{{job.parameters.ids}}'\n"
            f"    task:\n      task_key: inner\n      {inner}\n"
        )
        scan = read(repo, {JOBS: text})
        record = task(scan, "each")
        what = inner.split(":")[0]
        assert record["dbt"] is dbt
        assert reasons(record) == [
            (
                "loop_or_factory",
                f"it runs its {what} once for each of its inputs, known only when the job runs",
                line_of(text, "for_each_task"),
            )
        ]

    def test_a_for_each_task_with_no_task(self, repo):
        scan = read(repo, {JOBS: nightly("- task_key: each\n  for_each_task: {inputs: '[]'}\n")})
        assert reasons(task(scan, "each"))[0][1].startswith("it runs its task once for each")

    @pytest.mark.parametrize(
        ("spec", "job"),
        [
            ("dbt_cloud_task: {dbt_cloud_job_id: 42}", "42"),
            ("dbt_platform_task: {dbt_platform_job_id: '7'}", "7"),
            ("dbt_cloud_task: {connection_resource_name: c}", "(not named)"),
        ],
    )
    def test_dbt_in_dbts_service(self, repo, spec, job):
        text = nightly(f"- task_key: t\n  {spec}\n")
        graph, scan = linked(repo, {JOBS: text})
        record = task(scan, "t")
        assert record["dbt"] is True
        assert reasons(record) == [
            (
                "service_object",
                f"it runs the dbt job {job} in dbt's own service",
                line_of(text, spec.split(":")[0]),
            )
        ]
        # It runs dbt, so its job is in the graph, with the unknown that says what it cannot tell
        [found] = unknowns(graph)
        assert found.subject == f"{JOB}.t" and found.reference == "service object"

    def test_code_that_is_not_read_is_counted(self, repo):
        text = nightly(
            BUILD
            + "- task_key: train\n  spark_python_task: {python_file: ../src/train.py}\n"
            + "- task_key: wheel\n  python_wheel_task: {package_name: p, entry_point: e}\n"
            + "- task_key: branch\n  condition_task: {op: EQUAL_TO, left: a, right: b}\n"
        )
        graph, scan = linked(repo, {JOBS: text})
        assert [task(scan, k)["opaque"] for k in ("train", "wheel", "branch")] == [
            True,
            True,
            False,
        ]
        summary = graph.readers[DATABRICKS]
        assert (summary.tasks, summary.opaque_tasks, summary.unknowns) == (4, 2, 0)
        assert graph.nodes[f"{JOB}.train"].subkind == "spark_python_task"

    # Each: (the task, the files it runs, what names dbt, the unknown's category, the text on its
    # line). Nothing else in the job touches dbt, and the job was left out without a word (LP-4dz6)
    NAMES_DBT = {
        "key": (
            "- task_key: t_dbt\n  python_wheel_task: {package_name: p, entry_point: e}\n",
            {},
            "the task t_dbt",
            "python_dbt_call",
            "python_wheel_task",
        ),
        "entry point": (
            "- task_key: t\n  python_wheel_task:\n    package_name: p\n    entry_point: run-dbt\n",
            {},
            "what it is given (run-dbt)",
            "python_dbt_call",
            "entry_point",
        ),
        "file's name": (
            "- task_key: t\n  spark_python_task:\n    python_file: ../src/dbt_runner.py\n"
            "    parameters: [--mode=build]\n",
            {},
            "what it is given (dbt_runner.py)",
            "python_dbt_call",
            "python_file",
        ),
        "parameter": (
            "- task_key: t\n  spark_jar_task:\n    main_class_name: com.acme.Run\n"
            "    parameters:\n      - --tool\n      - dbt\n",
            {},
            "what it is given (dbt)",
            "other_operator",
            "- dbt",
        ),
        "named parameter": (
            "- task_key: t\n  python_wheel_task:\n    package_name: p\n    named_parameters:\n"
            "      dbt_select: orders\n",
            {},
            "what it is given (dbt_select)",
            "python_dbt_call",
            "dbt_select",
        ),
        "the file": (
            "- task_key: t\n  spark_python_task:\n    python_file: ../src/run.py\n",
            {"src/run.py": "import subprocess\nsubprocess.run(['dbt', 'build'])\n"},
            "the file src/run.py",
            "python_dbt_call",
            "python_file",
        ),
    }

    @pytest.mark.parametrize("case", NAMES_DBT.values(), ids=NAMES_DBT)
    def test_code_that_is_not_read_and_names_dbt_is_an_unknown(self, repo, case):
        tasks, files, named, category, line = case
        write(repo, files)
        text = nightly(tasks)
        graph, scan = linked(repo, {JOBS: text})
        [record] = [t for job in scan["jobs"] for t in job["tasks"]]
        runs = record["type"]
        # A Python file that is read runs dbt in a way that is not
        how = (
            "how its Python runs dbt is not read"
            if record["python"] is not None
            else f"the code a {runs} runs is not analysed"
        )
        assert reasons(record) == [(category, f"{named} names dbt, and {how}", line_of(text, line))]
        assert record["opaque"] is False
        [found] = unknowns(graph)
        assert found.subject == f"{JOB}.{record['key']}"
        summary = graph.readers[DATABRICKS]
        assert (summary.pipelines, summary.unlinked, summary.opaque_tasks) == (1, 0, 0)

    @pytest.mark.parametrize(
        ("path", "text", "reference"),
        [
            # A cell that is not read says so, and once
            ("src/scores.py",
             "# Databricks notebook source\n# MAGIC %sh dbt build\n", "shell script"),
            ("src/scores.py", "from dbt.cli.main import dbtRunner\n", "dbt from Python"),
            # Read as Python (LP-ux23): its shell command is the cell that is not read
            ("src/scores.ipynb",
             '{"nbformat": 4, "cells": [{"cell_type": "code", "source": ["!dbt run"]}]}',
             "shell script"),
            ("src/scores.sql",
             "-- Databricks notebook source\n-- MAGIC %sh dbt build\n", "shell script"),
        ],
    )  # fmt: skip
    def test_a_notebook_that_names_dbt_is_in_the_graph(self, repo, path, text, reference):
        write(repo, {path: text})
        tasks = f"- task_key: t\n  notebook_task: {{notebook_path: ../{path}}}\n"
        graph, _ = linked(repo, {JOBS: nightly(tasks)})
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (f"{JOB}.t", reference)
        assert graph.readers[DATABRICKS].opaque_tasks == 0

    def test_a_loop_over_a_python_file_that_names_dbt(self, repo):
        write(repo, {"src/run.py": "run('dbt build')\n"})
        tasks = (
            "- task_key: t\n  for_each_task:\n    inputs: '{{job.parameters.ids}}'\n    task:\n"
            "      task_key: one\n      spark_python_task: {python_file: ../src/run.py}\n"
        )
        graph, _ = linked(repo, {JOBS: nightly(tasks)})
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (f"{JOB}.t", "loop or factory")

    def test_what_is_not_read_in_a_job_that_is_left_out_is_counted(self, repo):
        """None of these names dbt: not in a folder's name, a comment, a Markdown cell, or a word
        that holds it. The Python file and the notebook are read, and name no table, so they are
        counted too."""
        write(
            repo,
            {
                "dbt/load.py": "# runs before dbt\nprint('xdbtx')\n",
                "src/scores.py": (
                    "# Databricks notebook source\n# MAGIC %md\n# MAGIC Runs after dbt\n"
                    "# COMMAND ----------\nprint(1)\n"
                ),
                "src/binary.py": b"\xff\xfe dbt",
            },
        )
        text = nightly(
            "- task_key: file\n  spark_python_task: {python_file: ../dbt/load.py}\n"
            "- task_key: notebook\n  notebook_task: {notebook_path: ../src/scores.py}\n"
            "- task_key: binary\n  spark_python_task: {python_file: ../src/binary.py}\n"
            "- task_key: gone\n  spark_python_task: {python_file: ../src/gone.py}\n"
            "- task_key: remote\n  spark_python_task: {python_file: /Shared/dbt/load.py}\n"
            "- task_key: git\n  spark_python_task: {python_file: dbt/load.py, source: GIT}\n"
            "- task_key: wheel\n  python_wheel_task: {package_name: p, entry_point: e}\n"
            "- task_key: branch\n  condition_task: {op: EQUAL_TO, left: a, right: b}\n"
        )
        graph, _ = linked(repo, {JOBS: text})
        summary = graph.readers[DATABRICKS]
        assert (summary.pipelines, summary.unlinked, summary.unknowns) == (0, 1, 0)
        assert summary.opaque_tasks == 7

    def test_what_runs_after_a_dbt_task_does_not_name_dbt_by_that(self, repo):
        text = nightly(
            "- task_key: dbt_build\n  dbt_task: {project_directory: ../dbt, commands: [dbt run]}\n"
            "- task_key: notify\n  depends_on: [{task_key: dbt_build}]\n"
            "  python_wheel_task: {package_name: p, entry_point: e}\n"
        )
        graph, _ = linked(repo, {JOBS: text})
        assert out(graph, f"{JOB}.dbt_build") and unknowns(graph) == []
        assert graph.readers[DATABRICKS].opaque_tasks == 1

    def test_a_file_that_many_tasks_run_is_read_once(self, repo, monkeypatch):
        monkeypatch.setattr(jobs_module, "MAX_TOTAL", 10)
        write(repo, {"src/run.py": "print('nothing to see')\n"})
        tasks = "".join(
            f"- task_key: {key}\n  spark_python_task: {{python_file: ../src/run.py}}\n"
            for key in "abc"
        )
        graph, scan = linked(repo, {JOBS: nightly(tasks)})
        assert scan["problems"] == []  # a second read would be past the budget
        # And read for each: it names no table, so each task is counted
        assert graph.readers[DATABRICKS].opaque_tasks == 3
        assert all(t["python"] is not None for job in scan["jobs"] for t in job["tasks"])

    def test_a_task_the_annotation_file_declares_is_not_counted(self, repo):
        annotations = (
            "pipelines:\n  - pipeline_id: shop/job/nightly\n    tool: databricks\n    tasks:\n"
            "      - {task_id: t, transforms: [model.impact_shop.orders]}\n"
        )
        wheel = "- task_key: {}\n  python_wheel_task: {{package_name: p, entry_point: e}}\n"
        text = nightly(wheel.format("t") + wheel.format("u"))
        graph, _ = linked(repo, {JOBS: text}, annotations=annotations)
        assert graph.edge(EdgeKind.ORCHESTRATES, f"{JOB}.t", "model.impact_shop.orders")
        assert graph.readers[DATABRICKS].opaque_tasks == 1

    def test_a_task_type_the_cli_does_not_know(self, repo):
        text = nightly("- task_key: t\n  quantum_task: {qubits: 3}\n")
        scan = read(repo, {JOBS: text})
        record = task(scan, "t")
        assert record["type"] is None
        assert reasons(record) == [
            (
                "format_version",
                "quantum_task is not a task type the Databricks CLI 1.28.0 knows",
                line_of(text, "quantum_task"),
            )
        ]

    def test_a_task_with_no_type(self, repo):
        text = nightly("- task_key: t\n  timeout_seconds: 10\n")
        scan = read(repo, {JOBS: text})
        assert reasons(task(scan, "t")) == [
            ("not_literal", "it names no task type", line_of(text, "task_key: t"))
        ]


class TestTasksAndTheirOrder:
    def test_the_order_between_tasks(self, repo):
        text = nightly(
            BUILD
            + "  depends_on: [{task_key: load}]\n"
            + "- task_key: load\n  sql_task: {file: {path: ../src/load.sql}}\n"
            + "- task_key: report\n  depends_on:\n    - task_key: build\n    - {outcome: 'true'}\n"
            + "  sql_task: {file: {path: ../src/load.sql}}\n"
        )
        graph, scan = linked(repo, {JOBS: text, "src/load.sql": TestSqlTask.LOAD})
        assert task(scan, "build")["depends_on"] == [
            {"key": "load", "file": JOBS, "line": line_of(text, "depends_on: [")}
        ]
        after = {
            (e.upstream, e.downstream): e.transformation
            for n in graph.nodes
            if n.startswith(f"{JOB}.")
            for e in graph.out_edges(n, (EdgeKind.TASK_DEPENDS_ON,))
        }
        assert after == {
            (f"{JOB}.load", f"{JOB}.build"): "depends_on",
            (f"{JOB}.build", f"{JOB}.report"): "depends_on",
        }

    def test_a_task_that_runs_after_one_the_job_does_not_have(self, repo):
        text = nightly(BUILD + "  depends_on: [{task_key: ghost}]\n")
        graph, _ = linked(repo, {JOBS: text})
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (f"{JOB}.build", "task order")
        assert found.reason.startswith(
            f"../{JOBS}:{line_of(text, 'ghost')}: it runs after ghost, which is not a task of the "
            "job."
        )

    def test_tasks_with_one_key_are_one_task(self, repo):
        """As the CLI merges them: in the order written, the later winning, a sequence added to."""
        write(
            repo,
            {
                "databricks.yml": "bundle: {name: shop}\ninclude: [resources/*.yml]\n"
                "targets:\n  dev:\n    default: true\n    resources:\n      jobs:\n"
                "        nightly:\n          tasks:\n            - task_key: build\n"
                "              dbt_task:\n                commands: [dbt run --select stg_orders]\n"
            },
        )
        text = nightly(
            BUILD
            + "- task_key: build\n  timeout_seconds: 60\n"
            + "- task_key: another\n  condition_task: {op: EQUAL_TO}\n"
        )
        graph, scan = linked(repo, {JOBS: text})
        [job] = scan["jobs"]
        assert [t["key"] for t in job["tasks"]] == ["another", "build"]
        build = task(scan, "build")
        assert (build["file"], build["line"]) == (JOBS, line_of(text, "task_key: build"))
        assert [r["dbt_command"] for r in build["runs"]] == ["deps", "build", "run"]
        assert runs(graph, f"{JOB}.build") == DOWNSTREAM_OF_ORDERS | {f"{S}.stg_orders"}

    def test_tasks_the_cli_cannot_merge(self, repo):
        text = nightly(
            BUILD
            + "- task_key: build\n  dbt_task: [not, a, mapping]\n"
            + "- task_key: [a, list]\n  condition_task: {}\n"
        )
        graph, scan = linked(repo, {JOBS: text})
        [job] = scan["jobs"]
        assert [(u["category"], u["reason"], u["line"]) for u in job["unknowns"]] == [
            (
                "syntax_error",
                "the Databricks CLI refuses to load the bundle: cannot merge a mapping with a list",
                line_of(text, "[not, a, mapping]"),
            ),
            (
                "syntax_error",
                "the Databricks CLI refuses to load the bundle: a task_key that is not text",
                line_of(text, "[a, list]"),
            ),
        ]
        # The first definition is kept, and the job's unknowns are its own
        assert [r["dbt_command"] for r in task(scan, "build")["runs"]] == ["deps", "build"]
        assert {u.subject for u in unknowns(graph)} == {JOB}

    def test_tasks_too_deep_to_merge(self, repo, monkeypatch):
        def too_deep(left, right):
            raise RecursionError

        monkeypatch.setattr(jobs_module, "merge", too_deep)
        text = nightly(BUILD + "- task_key: build\n  timeout_seconds: 60\n")
        scan = read(repo, {JOBS: text})
        [job] = scan["jobs"]
        assert [(u["category"], u["reason"]) for u in job["unknowns"]] == [
            ("limit", "the task build is nested too deeply to merge")
        ]

    def test_a_task_with_no_key(self, repo):
        text = nightly(BUILD + "- dbt_task: {project_directory: ../dbt, commands: [dbt run]}\n")
        graph, scan = linked(repo, {JOBS: text})
        assert task(scan, "")["type"] == "dbt_task"
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (JOB, "value not known")
        assert "a task has no task_key" in found.reason

    def test_what_is_not_a_task_or_a_job_is_passed_over(self, repo):
        text = jobs(
            """
            nightly:
              tasks: [just text, {task_key: build, dbt_task: {project_directory: ../dbt, commands: [dbt run --select orders]}}]
            other: not a job
            """  # noqa: E501
        )
        scan = read(repo, {JOBS: text})
        assert [j["key"] for j in scan["jobs"]] == ["nightly"]
        assert [t["key"] for t in scan["jobs"][0]["tasks"]] == ["build"]


class TestWhenAJobRuns:
    def schedule(self, repo, job: str, files=None):
        graph, scan = linked(repo, {JOBS: nightly(BUILD, job), **(files or {})})
        return graph.nodes[JOB], scan["jobs"][0]

    def test_its_schedule(self, repo):
        node, record = self.schedule(
            repo,
            "schedule:\n  quartz_cron_expression: '0 30 2 * * ?'\n  timezone_id: Europe/London\n",
        )
        assert (record["cron"], record["timezone"], record["paused"]) == (
            "0 30 2 * * ?",
            "Europe/London",
            False,
        )
        assert (node.properties["cron"], node.properties["timezone"]) == (
            "0 30 2 * * ?",
            "Europe/London",
        )

    def test_a_paused_schedule_is_noted(self, repo):
        node, record = self.schedule(
            repo, "schedule: {quartz_cron_expression: '0 0 * * * ?', pause_status: PAUSED}\n"
        )
        assert record["paused"] is True and "its schedule is paused" in node.properties["notes"]

    @pytest.mark.parametrize(
        ("trigger", "said"),
        [
            ("trigger: {periodic: {interval: 4, unit: HOURS}}", "every 4 hours"),
            ("trigger: {periodic: {}}", "every ?"),
            (
                "trigger: {file_arrival: {url: 's3://landing/'}}",
                "when a file arrives in s3://landing/",
            ),
            ("trigger: {file_arrival: {}}", "when a file arrives"),
            ("trigger: {table_update: {table_names: [a.b.c, a.b.d]}}", "when a.b.c, a.b.d change"),
            ("trigger: {table_update: {}}", "when tables change"),
            ("trigger: {job_completion: {}}", "job completion"),
            ("trigger: {pause_status: PAUSED}", None),
            ("trigger: not a mapping", None),
            ("continuous: {pause_status: UNPAUSED}", "continuously"),
        ],
    )
    def test_what_triggers_it(self, repo, trigger, said):
        node, record = self.schedule(repo, trigger + "\n")
        assert record["trigger"] == said and node.properties.get("trigger") == said

    def test_with_no_schedule(self, repo):
        node, record = self.schedule(repo, "")
        assert (record["cron"], record["timezone"], record["paused"], record["trigger"]) == (
            None,
            None,
            None,
            None,
        )
        assert "cron" not in node.properties


class TestTheTarget:
    def test_read_with_no_target(self, repo):
        write(
            repo,
            {
                "databricks.yml": "bundle: {name: shop}\ninclude: [resources/*.yml]\n"
                "targets: {dev: {}, prod: {}}\n"
            },
        )
        graph, _ = linked(repo, {JOBS: nightly(BUILD.replace(" --target ${bundle.target}", ""))})
        [note] = graph.nodes[JOB].properties["notes"]
        assert note.startswith("read with no target: ")
        assert "target" not in graph.nodes[JOB].properties

    def test_a_bundle_named_by_its_folder(self, repo):
        write(repo, {"databricks.yml": "include: [resources/*.yml]\n"})
        graph, _ = linked(repo, {JOBS: nightly(BUILD.replace(" --target ${bundle.target}", ""))})
        [job] = [n for n in graph.nodes.values() if n.subkind == "job"]
        # The folder relative to the workspace, which is the workspace itself here (D-t)
        assert job.id == "databricks:./job/nightly"
        assert "the bundle is named by its folder, ., as it has no name" in job.properties["notes"]

    def test_a_variable_only_the_targets_give(self, repo):
        """With no target the CLI would pick, the unknown names the targets that would fill it
        (D-o)."""
        write(
            repo,
            {
                "databricks.yml": "bundle: {name: shop}\ninclude: [resources/*.yml]\n"
                "variables:\n  folder: {description: where dbt is}\n"
                "targets:\n  dev:\n    variables: {folder: ../dbt}\n"
                "  prod:\n    variables: {folder: ../dbt}\n"
            },
        )
        text = nightly(
            "- task_key: build\n  dbt_task:\n    project_directory: ${var.folder}\n"
            "    commands: [dbt run]\n"
        )
        scan = read(repo, {JOBS: text})
        [(category, reason, _)] = reasons(task(scan, "build"))
        assert reason.startswith(
            "project_directory ${var.folder}: ${var.folder} is given only by the targets dev, "
            "prod, and the Databricks CLI picks none of them: "
        )

    def test_a_job_only_the_targets_define(self, repo):
        write(
            repo,
            {
                "databricks.yml": "bundle: {name: shop}\n"
                "targets:\n  dev:\n    resources:\n      jobs:\n        nightly:\n"
                "          tasks: [{task_key: t, condition_task: {}}]\n"
                "  prod: {}\n"
            },
        )
        graph, scan = linked(repo)
        assert scan["jobs"] == []
        [found] = unknowns(graph)
        assert found.subject == "databricks:../databricks.yml"
        assert "the job nightly is defined only by the targets dev" in found.reason
        assert found.evidence.origin is Origin.DATABRICKS_BUNDLE


class TestReviewingTheFileATaskRuns:
    """LP-t6w: a change to the SQL file or notebook a task runs is a change to the task, as one to
    the YAML that defines it is."""

    LOAD = "INSERT INTO impact_shop.main_raw.raw_orders SELECT * FROM landing.orders"

    @staticmethod
    def review(repo, graph, path, status=FileStatus.MODIFIED):
        return review_changes(graph, [ChangedFile(path, status)], read_project(repo / "dbt"))

    @staticmethod
    def changed(result) -> set[str]:
        return {n["id"] for n in result["changedNodes"]}

    @pytest.mark.parametrize(
        ("spec", "file", "text"),
        [
            ("sql_task: {file: {path: ../src/load.sql}}", "src/load.sql", LOAD),
            (
                "notebook_task: {notebook_path: ../src/load.sql}",
                "src/load.sql",
                f"{resources.NOTEBOOK_HEADER}\n{LOAD}",
            ),
        ],
    )
    def test_what_is_below_the_source_it_loads_is_impacted(self, repo, spec, file, text):
        tasks = f"- task_key: load\n  {spec}\n" + BUILD.replace(
            "  dbt_task:", "  depends_on: [{task_key: load}]\n  dbt_task:"
        )
        graph, _ = linked(repo, {JOBS: nightly(tasks), file: text})
        result = self.review(repo, graph, f"../{file}")
        assert self.changed(result) == {f"{JOB}.load"} and result["otherFiles"] == []
        assert result["changedNodes"][0]["files"][0]["path"] == f"../{file}"
        impacted = {n["id"] for n in result["impacted"]}
        assert {RAW_ORDERS, f"{S}.stg_orders", f"{S}.orders", f"{JOB}.build"} <= impacted
        # The YAML is still a change to it, and to its job, and where it is opened
        assert self.changed(self.review(repo, graph, f"../{JOBS}")) >= {JOB, f"{JOB}.load"}
        assert graph.nodes[f"{JOB}.load"].file_path == f"../{JOBS}"

    def test_a_file_several_tasks_run_is_a_change_to_each(self, repo):
        tasks = "".join(
            f"- task_key: {key}\n  sql_task: {{file: {{path: ../src/load.sql}}}}\n" for key in "ab"
        )
        graph, scan = linked(repo, {JOBS: nightly(tasks), "src/load.sql": self.LOAD})
        found = self.review(repo, graph, "../src/load.sql")
        assert self.changed(found) == {f"{JOB}.a", f"{JOB}.b"}
        # Unlinked, it is no node's
        READER.link(graph, {**scan, "jobs": []})
        assert graph.nodes_for_file("../src/load.sql") == []

    @pytest.mark.parametrize(
        ("spec", "file", "text"),
        [
            ("sql_task: {file: {path: ../src/t.sql}}", "src/t.sql", "SELEC * FORM ("),
            ("sql_task: {file: {path: ../src/t.sql}}", "src/t.sql", None),
            ("notebook_task: {notebook_path: ../src/t.scala}", "src/t.scala", "println(1)"),
        ],
    )
    def test_one_that_is_not_read_is_still_the_tasks(self, repo, spec, file, text):
        """Not parsed, deleted, or in another language: the task runs it, whatever is in it."""
        tasks = BUILD + f"- task_key: t\n  {spec}\n"
        graph, _ = linked(repo, {JOBS: nightly(tasks), **({file: text} if text else {})})
        status = FileStatus.MODIFIED if text else FileStatus.DELETED
        result = self.review(repo, graph, f"../{file}", status)
        assert self.changed(result) == {f"{JOB}.t"}
        assert [u.subject for u in unknowns(graph)] == [f"{JOB}.t"]

    @pytest.mark.parametrize(
        "spec",
        [
            "sql_task: {file: {path: /Workspace/t.sql}}",
            "sql_task: {file: {path: t.sql, source: GIT}}",
            "sql_task: {query: {query_id: q}}",
            "notebook_task: {notebook_path: /Workspace/t}",
            "condition_task: {}",
        ],
    )
    def test_one_with_no_file_in_the_bundle_has_only_its_yaml(self, repo, spec):
        graph, _ = linked(repo, {JOBS: nightly(BUILD + f"- task_key: t\n  {spec}\n")})
        assert graph.nodes[f"{JOB}.t"].patch_path is None


class TestATaskThatRunsAJob:
    """LP-yn14: each task of the job a ``run_job_task`` runs is part of it, so impact and the review
    reach it, with no data flowing between those tasks; and the job's file is the file it runs."""

    WEEKLY = "resources/weekly.yml"
    LOAD = "INSERT INTO impact_shop.main_raw.raw_orders SELECT * FROM landing.orders"
    REPORT = "CREATE OR REPLACE TABLE reporting.revenue AS SELECT * FROM impact_shop.main.orders"
    TASKS = (
        "- task_key: load\n  sql_task: {file: {path: ../src/load.sql}}\n"
        "- task_key: report\n  sql_task: {file: {path: ../src/report.sql}}\n" + BUILD
    )
    WEEKLY_ID, MONTHLY_ID = "databricks:shop/job/weekly", "databricks:shop/job/monthly"
    INNER = tuple(f"{JOB}.{key}" for key in ("load", "report", "build"))

    def linked(self, repo, given: str = ""):
        weekly = jobs(
            f"""
            weekly:
              tasks:
                - task_key: nightly
                  run_job_task: {{job_id: "${{resources.jobs.nightly.id}}"{given}}}
                - task_key: after
                  depends_on: [{{task_key: nightly}}]
                  spark_python_task: {{python_file: ../src/script.py}}
            monthly:
              tasks:
                - task_key: weekly
                  run_job_task: {{job_id: "${{resources.jobs.weekly.id}}"}}
            """
        )
        files = {JOBS: nightly(self.TASKS), self.WEEKLY: weekly}
        return linked(repo, {**files, "src/load.sql": self.LOAD, "src/report.sql": self.REPORT})

    def test_the_tasks_of_the_job_it_runs_are_part_of_it(self, repo):
        graph, scan = self.linked(repo)
        weekly, monthly = f"{self.WEEKLY_ID}.nightly", f"{self.MONTHLY_ID}.weekly"
        for parts, whole in ((self.INNER, weekly), ((weekly, f"{self.WEEKLY_ID}.after"), monthly)):
            for part in parts:
                edge = graph.edge(EdgeKind.PART_OF, part, whole)
                [evidence] = edge.evidence
                assert (edge.transformation, evidence.confidence) == (RUNS_IN, Confidence.DECLARED)
                assert evidence.location.path == f"../{self.WEEKLY}"
        # It does nothing itself: it runs the job, and what runs after it
        assert set(out(graph, weekly)) == {
            (EdgeKind.TASK_DEPENDS_ON, JOB),
            (EdgeKind.TASK_DEPENDS_ON, f"{self.WEEKLY_ID}.after"),
            (EdgeKind.PART_OF, monthly),
        }
        # So a change to what the job builds or reads reaches the tasks that run it, and what runs
        # after them
        reached = set(impact(graph, [f"{S}.orders"]).nodes)
        assert {weekly, f"{self.WEEKLY_ID}.after", monthly} <= reached
        # And no data flows from what one task reads to what another writes
        assert RAW_ORDERS not in reached and f"{S}.stg_orders" not in reached
        reached = set(impact(graph, [RAW_ORDERS]).nodes)
        assert {f"{S}.stg_orders", weekly, monthly} <= reached
        # Linked twice, it is the same
        before, summary = graph.stats(), graph.readers[DATABRICKS]
        assert READER.link(graph, scan) == summary and graph.stats() == before

    def test_the_jobs_file_is_the_file_it_runs(self, repo):
        """One level, as a GitHub Actions job's reusable workflow: the task that runs a job that
        runs this one has its own job's file."""
        graph, scan = self.linked(repo)
        assert task(scan, "nightly", job="weekly")["code"] == JOBS
        assert task(scan, "weekly", job="monthly")["code"] == self.WEEKLY
        result = review_changes(
            graph, [ChangedFile(f"../{JOBS}", FileStatus.MODIFIED)], read_project(repo / "dbt")
        )
        changed = {n["id"] for n in result["changedNodes"]}
        assert f"{self.WEEKLY_ID}.nightly" in changed
        assert f"{self.MONTHLY_ID}.weekly" not in changed
        assert graph.nodes[f"{self.WEEKLY_ID}.nightly"].file_path == f"../{self.WEEKLY}"

    @pytest.mark.parametrize(
        ("given", "named"),
        [
            (", job_parameters: {env: prod}", ["job_parameters"]),
            (", notebook_params: {a: b}, python_params: [x]", ["notebook_params", "python_params"]),
            (", job_parameters: {}", []),
            (", pipeline_params: {full_refresh: true}", []),
        ],
    )
    def test_what_it_gives_the_job_is_named_and_not_read(self, repo, given, named):
        graph, scan = self.linked(repo, given)
        record = task(scan, "nightly", job="weekly")
        assert record.get("parameters", []) == named
        node = graph.nodes[f"{self.WEEKLY_ID}.nightly"]
        notes = [f"runs the job {JOB}"]
        if named:
            notes.insert(
                0,
                f"it gives the job it runs parameters of its own ({', '.join(named)}), and what "
                "the job does is read with the job's own",
            )
        assert node.properties["notes"] == notes
        # What the job does with its own is so in it at most inferred
        expected = Confidence.INFERRED if named else Confidence.DECLARED
        for part in self.INNER:
            [evidence] = graph.edge(EdgeKind.PART_OF, part, node.id).evidence
            assert evidence.confidence is expected
        # A task that runs the job that gives it them is not told
        assert len(graph.nodes[f"{self.MONTHLY_ID}.weekly"].properties["notes"]) == 1

    def test_a_job_that_runs_itself_ends(self, repo):
        again = '- task_key: again\n  run_job_task: {job_id: "${resources.jobs.nightly.id}"}\n'
        loop = jobs(
            """
            ping:
              tasks:
                - task_key: pong
                  run_job_task: {job_id: "${resources.jobs.pong.id}"}
            pang:
              tasks:
                - task_key: ping
                  run_job_task: {job_id: "${resources.jobs.ping.id}"}
            pong:
              tasks:
                - task_key: ping
                  run_job_task: {job_id: "${resources.jobs.ping.id}"}
                - task_key: build
                  dbt_task:
                    project_directory: ../dbt
                    commands: [dbt run --select orders]
            """
        )
        graph, _ = linked(repo, {JOBS: nightly(BUILD + again), self.WEEKLY: loop})
        assert graph.edge(EdgeKind.PART_OF, f"{JOB}.build", f"{JOB}.again") is not None
        assert graph.edge(EdgeKind.PART_OF, f"{JOB}.again", f"{JOB}.again") is None
        ping, pong, pang = (f"databricks:shop/job/{key}" for key in ("ping", "pong", "pang"))
        assert graph.edge(EdgeKind.PART_OF, f"{pong}.ping", f"{ping}.pong") is not None
        assert graph.edge(EdgeKind.PART_OF, f"{ping}.pong", f"{pong}.ping") is not None
        assert graph.edge(EdgeKind.PART_OF, f"{ping}.pong", f"{pang}.ping") is not None
        reached = set(impact(graph, [f"{S}.orders"]).nodes)
        assert {f"{JOB}.again", f"{ping}.pong", f"{pong}.ping", f"{pang}.ping"} <= reached
