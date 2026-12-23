"""Tasks 4.1-4.5 end to end: lineage/reviewChanges over stdio, on real dbt artifacts from
before and after a column rename, against lineagepilot review on the same repository."""

from __future__ import annotations

import asyncio
import io
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from conftest import REPO, age_sources, review_when_read, settled, validate_v2
from lineagepilot_core.analysis.baseline import ManifestBaseline
from lineagepilot_core.cli import main as cli_main
from lineagepilot_core.gitdiff import git_changes
from lineagepilot_core.project import read_project
from lsprotocol import types
from pygls.exceptions import JsonRpcException

from lineagepilot_lsp import protocol, worker
from lineagepilot_lsp.server import LineagePilotServer, Options

S = "model.impact_shop"
SHOP = REPO / "fixtures" / "impact-shop"
RENAME = SHOP / "changes" / "rename-order-total"
SPARK = "openlineage:spark/customer_load"
NO_BASELINE = {"ref": None, "commit": None, "manifestPath": None}


@pytest.fixture
def shop(tmp_path) -> Path:
    """impact-shop, deployed and committed on main, then renamed and recompiled."""
    root = tmp_path / "impact_shop"
    ignore = shutil.ignore_patterns("changes", "make_fixture.py", "PROVENANCE.json")
    shutil.copytree(SHOP, root, ignore=ignore)
    (root / ".gitignore").write_text("target/\n")
    for args in (
        ("init", "-q", "-b", "main"),
        ("add", "-A"),
        ("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "base"),
    ):
        subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)
    for path in RENAME.rglob("*"):
        if path.is_file():
            shutil.copy(path, root / path.relative_to(RENAME))
    age_sources(root)
    return root


def as_params(root: Path, base: str = "main", manifest: str | None = None) -> dict:
    """The params the extension sends: what git says changed, as URIs."""
    changes = git_changes(read_project(root), base)
    return {
        "changedFiles": [
            {
                "uri": (root / f.path).as_uri(),
                "status": f.status.value,
                "previousUri": (root / f.previous_path).as_uri() if f.previous_path else None,
            }
            for f in changes.files
        ],
        "baseline": {
            "ref": changes.base.ref,
            "commit": changes.base.commit,
            "manifestPath": manifest,
        },
    }


async def ready(start, root, versions: list[int] | None = None):
    client, _ = await start(root=root, options={"protocolVersions": versions} if versions else None)
    status = await client.wait_for_update(settled)
    assert status["state"] == "ready", status
    return client


async def reviewed(client, params) -> dict:
    """The review once no reader is still being read, held to the schema (LP-xg5, as LP-am9 was
    for the CodeLens)."""
    result = await review_when_read(client, params)
    protocol.validate("ReviewResult", result)
    return result


async def test_the_acceptance_scenario_end_to_end(start, shop):
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop))
    node = result["changedNodes"][0]
    assert node["id"] == f"{S}.orders"
    assert node["columns"]["removed"] == ["order_total"]
    hits = {n["id"]: n for n in result["impacted"]}
    assert hits[f"{S}.customer_revenue"]["reach"] == "column"
    assert hits["exposure.impact_shop.revenue_dashboard"]["owner"] == "Revenue Analytics"
    assert "could not be parsed" in hits[f"{S}.broken_report"]["reason"]
    assert any(u["subject"] == f"{S}.broken_report" for u in result["unknowns"])
    assert result["columnLineage"] == "done"
    assert (
        result["locations"][f"{S}.orders"]["uri"]
        == (shop / "models" / "marts" / "orders.sql").as_uri()
    )


async def test_a_changed_source_lists_what_loads_it_and_where_to_open_it(start, shop):
    """LP-d1q, 10.2's exit: the ingest DAG's task fills raw_orders's table, so a change to the
    source lists it under Upstream (LP-b1i), from a reader's own ``loads`` edge. So do a Databricks
    job's SQL task, and a declarative pipeline's streaming table for raw_customers (task 10.9), and
    the shop's Airflow 3 asset, dlt pipeline, Meltano job and Spark job (task 11.7)."""
    sources = shop / "models" / "staging" / "__sources.yml"
    sources.write_text(sources.read_text().replace("as the shop writes them", "as it lands"))
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop))
    assert "source.impact_shop.shop.raw_orders" in {n["id"] for n in result["changedNodes"]}
    rows = {n["id"]: n for n in result["upstream"]}
    assert {node: n["pipeline"]["loads"] for node, n in rows.items()} == {
        "airflow:ingest.load_customers": ["raw_customers"],
        "airflow:ingest.load_orders": ["raw_orders"],
        "databricks:impact_shop/job/nightly.load_orders": ["raw_orders"],
        "databricks:impact_shop/pipeline/landing.raw_customers": ["raw_customers"],
        "dlt:shop.raw_customers": ["raw_customers"],
        "dlt:shop.raw_orders": ["raw_orders"],
        "meltano:meltano/job/daily.tap-csv-to-target-duckdb": ["raw_customers", "raw_orders"],
        f"{SPARK}.execute_insert_into_hadoop_fs_relation_command": ["raw_customers"],
    }
    row = rows["airflow:ingest.load_orders"]
    assert (row["tool"], row["owner"]) == ("airflow", "ingest-eng")
    # An OpenLineage run of the task shows its SQL's table (D-ai)
    assert row["pipeline"]["loads"] == ["raw_orders"] and row["confidence"] == "observed"
    assert row["origins"] == ["dag_static", "openlineage"]
    location = result["locations"]["airflow:ingest.load_orders"]
    assert location["uri"] == (shop / "dags" / "ingest.py").as_uri()
    assert location["range"]["start"]["line"] == 8
    assert "### Upstream" in result["markdown"]


async def test_a_changed_pipeline_is_reviewed_through_to_the_models_below_its_source(start, shop):
    """Phase 10's exit: the SQL that fills raw_customers changes, so the review lists the source it
    loads and the models below it, and names the target the bundle was read with (D-o)."""
    sql = shop / "src" / "landing" / "customers.sql"
    sql.write_text(sql.read_text() + "-- one more line\n")
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop))
    stream = "databricks:impact_shop/pipeline/landing.raw_customers"
    changed = {n["id"]: n for n in result["changedNodes"]}
    assert changed[stream]["pipeline"]["loads"] == ["raw_customers"]
    hits = {n["id"] for n in result["impacted"]}
    assert {"source.impact_shop.shop.raw_customers", f"{S}.stg_customers"} <= hits
    assert result["locations"][stream]["uri"] == sql.as_uri()
    [databricks] = [s for s in result["pipelines"] if s["tool"] == "databricks"]
    assert databricks["bundles"] == [{"name": "impact_shop", "target": "dev", "reason": None}]
    # A server read what the command line reads
    out = io.StringIO()
    args = ["review", "--project-dir", str(shop), "--base", "main", "--no-cache"]
    assert cli_main(args, out) == 0 and result["markdown"] == out.getvalue()


@pytest.mark.parametrize(
    "path, loaders",
    [
        (
            "load/shop.py",
            {"dlt:shop.raw_customers": ["raw_customers"], "dlt:shop.raw_orders": ["raw_orders"]},
        ),
        (
            "meltano/meltano.yml",
            {"meltano:meltano/job/daily.tap-csv-to-target-duckdb": ["raw_customers", "raw_orders"]},
        ),
    ],
)
async def test_a_changed_dlt_or_meltano_file_is_reviewed_through_to_the_models_below(
    start, shop, path, loaders
):
    """Phase 11's exit (design_next_phase section 6.7): a dlt pipeline or a Meltano project of the
    repository changes, so the review lists the sources it loads, the models below them and what
    is after those, with its loaders under Upstream (LP-256.7)."""
    file = shop / path
    file.write_text(file.read_text() + "# one more line\n")
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop))
    changed = {n["id"] for n in result["changedNodes"]}
    assert set(loaders) <= changed
    hits = {n["id"] for n in result["impacted"]}
    # The rename does not reach the staging models: only the loaders do
    assert {"source.impact_shop.shop.raw_orders", f"{S}.stg_orders", f"{S}.stg_customers"} <= hits
    assert {n["id"]: n["pipeline"]["loads"] for n in result["upstream"]} == loaders
    for node in loaders:
        assert result["locations"][node]["uri"] == file.as_uri()
    assert "\n### Upstream\n" in result["markdown"]
    out = io.StringIO()
    args = ["review", "--project-dir", str(shop), "--base", "main", "--no-cache"]
    assert cli_main(args, out) == 0 and result["markdown"] == out.getvalue()


async def test_the_panel_and_the_cli_produce_identical_output(start, shop):
    # Exit evidence for task 4.5: the same repository through the server and the command line,
    # which writes the newest protocol's shape
    client = await ready(start, shop, [3])
    panel = await reviewed(client, as_params(shop))
    out = io.StringIO()
    assert (
        cli_main(["review", "--project-dir", str(shop), "--base", "main", "--no-cache"], out) == 0
    )
    assert panel["markdown"] == out.getvalue()
    out = io.StringIO()
    args = ["review", "--project-dir", str(shop), "--base", "main", "--no-cache", "--json"]
    assert cli_main(args, out) == 0
    headless = json.loads(out.getvalue())
    assert {k: v for k, v in panel.items() if k != "locations"} == headless


async def test_a_protocol_2_client_gets_protocol_2s_review(start, shop):
    """LP-jsw: the same review, as a client built before protocol 3 can read it: with protocol 2's
    ``airflow`` fields, and without what protocol 3 added."""
    client = await ready(start, shop, [2])
    panel = await review_when_read(client, as_params(shop))
    validate_v2("ReviewResult", panel)
    out = io.StringIO()
    args = ["review", "--project-dir", str(shop), "--base", "main", "--no-cache", "--json"]
    assert cli_main(args, out) == 0
    headless = json.loads(out.getvalue())
    assert panel["markdown"] == headless["markdown"]
    assert [n["id"] for n in panel["impacted"]] == [n["id"] for n in headless["impacted"]]
    assert panel["airflow"]["analysed"] and "upstream" not in panel
    assert all("export" not in s for s in panel["pipelines"] + panel["consumers"])
    assert all("bundles" not in s for s in panel["pipelines"])
    assert "with its target `dev`" in panel["markdown"]
    group = next(n for n in panel["impacted"] if n["id"] == "airflow:daily_marts.marts")
    assert group["kind"] == "task" and group["tool"] == "airflow"
    assert group["airflow"]["dag"] == "daily_marts"
    assert group["airflow"]["tasks"] == group["pipeline"]["tasks"]
    assert "loads" not in group["pipeline"] and "loads" not in group["airflow"]
    dbt = next(n for n in panel["impacted"] if n["kind"] == "model")
    assert dbt["airflow"] is None
    # Protocol 3 renamed it, as a file beside the project is reviewed (U3)
    assert panel["outsideProject"] == 0 and "outsideWorkspace" not in panel
    assert all("tool" not in n and "pipeline" not in n for n in panel["changedNodes"])


@pytest.fixture
def mono(tmp_path) -> tuple[Path, Path]:
    """A repository with impact-shop in analytics/ and its DAG files, LookML and Power BI Project
    at the root, committed on main, then one DAG file changed: the workspace and the project
    (U3)."""
    top = tmp_path / "mono"
    project = top / "analytics"
    ignore = shutil.ignore_patterns("changes", "variants", "make_fixture.py", "PROVENANCE.json")
    shutil.copytree(SHOP, project, ignore=ignore)
    for folder in ("dags", "looker", "powerbi"):
        shutil.move(project / folder, top / folder)
    dag = top / "dags" / "daily_marts.py"
    text = dag.read_text().replace("parent.parent\n", 'parent.parent / "analytics"\n')
    dag.write_text(text)
    (top / ".gitignore").write_text("target/\n")
    for args in (
        ("init", "-q", "-b", "main"),
        ("add", "-A"),
        ("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "base"),
    ):
        subprocess.run(["git", *args], cwd=top, check=True, capture_output=True)
    dag.write_text(text + "# a change\n")
    (top / "README.md").write_text("new\n")
    age_sources(project)
    return top, project


def mono_params(top: Path, project: Path) -> dict:
    """What the extension sends for the whole repository: every changed file, as a URI."""
    changes = git_changes(read_project(project), "main", workspace=top)
    uri = lambda path: (project / path).resolve().as_uri()  # noqa: E731
    return {
        "changedFiles": [
            {"uri": uri(f.path), "status": f.status.value, "previousUri": None}
            for f in changes.files
        ],
        "baseline": {"ref": changes.base.ref, "commit": changes.base.commit, "manifestPath": None},
    }


async def test_a_dag_file_beside_the_project_lists_its_tasks_as_the_command_does(start, mono):
    """W.7's exit: a changed DAG file at the repository's root lists its DAG and tasks, with what
    each runs, through the server and the command alike, and each opens where it is (U3, LP-o59)."""
    top, project = mono
    client, _ = await start(root=top, options={"projectRoot": str(project)})
    status = await client.wait_for_update(settled)
    assert status["state"] == "ready", status
    panel = await reviewed(client, mono_params(top, project))
    nodes = {n["id"]: n for n in panel["changedNodes"]}
    assert set(nodes) == {
        "airflow:daily_marts",
        "airflow:daily_marts.marts",
        "airflow:daily_marts.notify_finance",
    }
    marts = nodes["airflow:daily_marts.marts"]
    assert marts["files"][0]["path"] == "../dags/daily_marts.py"
    assert "orders" in marts["pipeline"]["runs"]
    assert panel["otherFiles"] == [{"path": "../README.md", "status": "untracked"}]
    assert panel["outsideWorkspace"] == 0
    dag = (top / "dags" / "daily_marts.py").resolve().as_uri()
    assert panel["locations"]["airflow:daily_marts.marts"]["uri"] == dag
    out = io.StringIO()
    args = ["review", "--project-dir", str(project), "--base", "main", "--no-cache", "--json"]
    assert cli_main(args, out) == 0
    headless = json.loads(out.getvalue())
    assert {k: v for k, v in panel.items() if k != "locations"} == headless


async def test_a_file_beside_the_project_gives_its_nodes_to_the_editor(start, mono):
    """W.7's exit for the editor: a DAG file, a LookML view and a TMDL table at the repository's
    root each give what a reader read in them, which opens where it is (U3)."""
    top, project = mono
    client, _ = await start(root=top, options={"projectRoot": str(project)})
    status = await client.wait_for_update(settled)
    assert status["state"] == "ready", status

    async def nodes(path: str) -> dict[str, dict]:
        uri = (top / path).as_uri()
        result = await client.request("lineage/nodesForFile", {"uri": uri})
        protocol.validate("NodesForFileResult", result)
        return {n["id"]: n for n in result["nodes"]}

    dag = await nodes("dags/daily_marts.py")
    assert set(dag) == {
        "airflow:daily_marts",
        "airflow:daily_marts.marts",
        "airflow:daily_marts.notify_finance",
    }
    where = (top / "dags" / "daily_marts.py").resolve().as_uri()
    assert {n["location"]["uri"] for n in dag.values()} == {where}
    assert list(await nodes("looker/orders.view.lkml")) == ["looker:view.orders"]
    table = "powerbi/Shop.SemanticModel/definition/tables/Orders.tmdl"
    assert list(await nodes(table)) == ["powerbi:table.Shop/Orders"]
    # What the Consumers view asks of a table's file: the pages that read it, not the table
    read = await client.request("lineage/consumers", {"nodes": ["powerbi:table.Shop/Orders"]})
    assert read["consumers"] and all(c["subkind"] == "page" for c in read["consumers"])
    assert await nodes("README.md") == {}
    assert await nodes("../elsewhere.py") == {}


async def test_a_file_beside_a_project_with_no_workspace_around_it_is_outside(start, mono):
    """A workspace folder that is the project reads nothing beside it, so it only counts it."""
    top, project = mono
    client = await ready(start, project)
    result = await reviewed(client, mono_params(top, project))
    assert result["changedNodes"] == [] and result["outsideWorkspace"] == 2
    dag = (top / "dags" / "daily_marts.py").as_uri()
    assert (await client.request("lineage/nodesForFile", {"uri": dag}))["nodes"] == []


async def test_the_result_is_the_same_on_every_run_and_in_any_order(start, shop):
    client = await ready(start, shop)
    params = as_params(shop)
    first = await reviewed(client, params)
    params["changedFiles"].reverse()
    assert await reviewed(client, params) == first


async def test_a_baseline_manifest_is_read_in_a_child_process_and_kept(
    start, shop, tmp_path, monkeypatch
):
    state = tmp_path / "state" / "manifest.json"
    state.parent.mkdir()
    shutil.copy(SHOP / "target" / "manifest.json", state)
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop, manifest=str(state)))
    columns = result["changedNodes"][0]["columns"]
    assert columns["baseline"] == "baseline_manifest"
    assert columns["removed"] == ["order_total"] and columns["added"] == ["total_usd"]
    assert result["artifacts"]["baselineManifest"]["name"] == "manifest.json"
    # Unreadable from now on: the same request is answered from what was read, until it changes
    again = await reviewed(client, as_params(shop, manifest=str(state)))
    assert again == result
    state.write_text("{ not json")
    broken = await reviewed(client, as_params(shop, manifest=str(state)))
    assert broken["changedNodes"][0]["columns"]["baseline"] == "catalog"
    assert any(u["reference"] == "baseline manifest" for u in broken["unknowns"])


async def test_a_baseline_path_is_relative_to_the_project(start, shop):
    (shop / "state").mkdir()
    shutil.copy(SHOP / "target" / "manifest.json", shop / "state" / "prod.json")
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop, manifest="state/prod.json"))
    assert result["changedNodes"][0]["columns"]["baseline"] == "baseline_manifest"


async def test_a_missing_baseline_falls_back_and_is_reported(start, shop):
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop, manifest="no/such/manifest.json"))
    assert result["changedNodes"][0]["columns"]["baseline"] == "catalog"
    said = [u for u in result["unknowns"] if u["reference"] == "baseline manifest"]
    assert "no file at" in said[0]["reason"]


async def test_files_outside_the_workspace_are_counted(start, shop):
    client = await ready(start, shop)
    result = await reviewed(
        client,
        {
            "changedFiles": [
                {"uri": "file:///somewhere/else.sql", "status": "modified", "previousUri": None},
                {"uri": "untitled:Untitled-1", "status": "modified", "previousUri": None},
            ],
            "baseline": NO_BASELINE,
        },
    )
    assert result["outsideWorkspace"] == 2 and result["changedNodes"] == []


async def test_a_stale_model_says_to_recompile(start, shop):
    # The manifest from before the rename, with the file from after it
    shutil.copy(SHOP / "target" / "manifest.json", shop / "target" / "manifest.json")
    client = await ready(start, shop)
    result = await reviewed(client, as_params(shop))
    columns = result["changedNodes"][0]["columns"]
    assert columns["state"] == "unknown" and columns["stale"] is True
    assert result["summary"]["staleNodes"] == 1


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"changedFiles": []},
        {
            "changedFiles": [{"uri": "", "status": "modified", "previousUri": None}],
            "baseline": NO_BASELINE,
        },
        {"changedFiles": [], "baseline": {"ref": None, "commit": None}},
    ],
)
async def test_malformed_params_are_refused(start, shop, params):
    client = await ready(start, shop)
    with pytest.raises(JsonRpcException) as caught:
        await client.request("lineage/reviewChanges", params)
    assert caught.value.code == -32602


async def test_no_graph_means_not_ready(start, shop):
    (shop / "target" / "manifest.json").unlink()
    client = await ready_unknown(start, shop)
    with pytest.raises(JsonRpcException) as caught:
        await client.request("lineage/reviewChanges", {"changedFiles": [], "baseline": NO_BASELINE})
    assert caught.value.code == protocol.ErrorCode.NOT_READY


async def ready_unknown(start, root):
    client, _ = await start(root=root)
    status = await client.ready()
    assert status["state"] == "unknown"
    return client


class TestReadBaseline:
    """What goes wrong in the child process, without a language client."""

    def server(self, root: Path) -> LineagePilotServer:
        server = LineagePilotServer()
        server.project = read_project(root)
        server.options = Options()
        return server

    @pytest.mark.parametrize(
        ("failure", "expected"),
        [
            (asyncio.TimeoutError(), "took longer than"),
            (OSError("no such interpreter"), "could not be read"),
        ],
    )
    async def test_a_reader_that_fails_is_reported(self, tmp_path, monkeypatch, failure, expected):
        async def raises(*_args, **_kwargs):
            raise failure

        monkeypatch.setattr("lineagepilot_lsp.server.run_worker", raises)
        found = await self.server(tmp_path).read_baseline("m.json", [], [])
        assert expected in found.error and found.name == "m.json"

    async def test_a_reader_that_reports_failure_says_why(self, tmp_path, monkeypatch):
        async def fails(_cmd, on_event):
            await on_event({"event": "failed", "message": "ValueError: boom"})
            return worker_exit(1)

        monkeypatch.setattr("lineagepilot_lsp.server.run_worker", fails)
        found = await self.server(tmp_path).read_baseline("m.json", [], [])
        assert found.error == "ValueError: boom"

    async def test_a_reader_that_stops_silently_says_so(self, tmp_path, monkeypatch):
        async def silent(_cmd, _on_event):
            return worker_exit(3)

        monkeypatch.setattr("lineagepilot_lsp.server.run_worker", silent)
        found = await self.server(tmp_path).read_baseline("m.json", [], [])
        assert "stopped (3)" in found.error

    async def test_failures_are_not_kept(self, tmp_path, monkeypatch):
        calls = []

        async def silent(_cmd, _on_event):
            calls.append(1)
            return worker_exit(1)

        monkeypatch.setattr("lineagepilot_lsp.server.run_worker", silent)
        server = self.server(tmp_path)
        await server.read_baseline("m.json", [], [])
        await server.read_baseline("m.json", [], [])
        assert len(calls) == 2


def worker_exit(code: int):
    from lineagepilot_core.children import ChildExit

    return ChildExit(code)


class TestWorker:
    def test_it_reports_the_baseline_as_one_line_of_json(self):
        out = io.StringIO()
        code = worker.main(
            {
                "task": "baseline",
                "manifest": str(SHOP / "target" / "manifest.json"),
                "nodes": [f"{S}.orders"],
                "files": ["models/marts/orders.sql"],
            },
            out,
        )
        assert code == 0
        event = json.loads(out.getvalue())
        assert event["event"] == "baseline"
        baseline = ManifestBaseline.from_json(event["baseline"])
        assert baseline.nodes[f"{S}.orders"].columns[2] == "order_total"
        assert baseline.files == {"models/marts/orders.sql": [f"{S}.orders"]}

    def test_an_unexpected_error_is_reported(self, capsys):
        out = io.StringIO()
        assert worker.main({"task": "baseline"}, out) == 1
        assert json.loads(out.getvalue())["event"] == "failed"
        capsys.readouterr()


async def test_the_annotation_file_answers_a_semantic_layer_unknown(start, shop):
    """LP-xv6: at its line of the properties file, answered when the graph loads and again each
    time the annotation file changes, which the cached graph knows nothing of."""
    manifest_path = shop / "target" / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    semantic = manifest["semantic_models"]["semantic_model.impact_shop.orders"]
    size = next(d for d in semantic["dimensions"] if d["name"] == "order_size")
    size["expr"] = "{{ var('size_column') }}"
    manifest_path.write_text(json.dumps(manifest))
    properties = "models/marts/semantic.yml"
    lines = (shop / properties).read_text().splitlines()
    line = next(i for i, text in enumerate(lines, 1) if text.strip() == "- name: order_size")
    subject = "semantic_model.impact_shop.orders#order_size"
    params = as_params(shop)
    client = await ready(start, shop)

    async def unknowns() -> list[str]:
        review = await review_when_read(client, params)
        return [u["reason"] for u in review["unknowns"] if u["subject"] == subject]

    async def until(expected: int) -> list[str]:
        for _ in range(100):
            found = await unknowns()
            if len(found) == expected:
                return found
            await asyncio.sleep(0.2)
        raise AssertionError(f"still {found}")

    (reason,) = await unknowns()
    assert reason.startswith(f"{properties}:{line}: the expression is templated.")
    annotation = shop / ".lineagepilot" / "lineage.yml"
    annotation.parent.mkdir(exist_ok=True)
    annotation.write_text(f"acknowledged:\n  - file: {properties}\n    line: {line}\n")
    client.file_changed(annotation, types.FileChangeType.Created)
    await until(0)
    # Taken out of the file, it is listed again
    annotation.write_text("acknowledged: []\n")
    client.file_changed(annotation)
    assert await until(1) == [reason]
