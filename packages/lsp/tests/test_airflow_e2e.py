"""Tasks 5.1-5.4 end to end: DAG files read in a child process, over stdio, on impact-shop."""

from __future__ import annotations

import asyncio
import io
import re
import shutil
import subprocess
from pathlib import Path
from urllib.parse import urlparse

import pytest
from conftest import REPO, age_sources, review_when_read, settled
from lineagepilot_core.cli import main as cli_main
from lineagepilot_core.gitdiff import git_changes
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.registry import reader
from lsprotocol import types

from lineagepilot_lsp import protocol
from lineagepilot_lsp.readers import ReaderRunner, ReaderStage

AIRFLOW = reader("airflow")

SHOP = REPO / "fixtures" / "impact-shop"
RENAME = SHOP / "changes" / "rename-order-total"
ORDERS = "model.impact_shop.orders"
COUNTS = "model.impact_shop.order_counts"
GROUP = "airflow:daily_marts.marts"
BASH = "airflow:operations.refresh_counts"
LOADER = "airflow:ingest.load_orders"
RAW = "source.impact_shop.shop.raw_orders"


@pytest.fixture
def shop(tmp_path) -> Path:
    root = tmp_path / "impact_shop"
    ignore = shutil.ignore_patterns("changes", "make_fixture.py", "PROVENANCE.json")
    shutil.copytree(SHOP, root, ignore=ignore)
    (root / ".gitignore").write_text("target/\n")
    age_sources(root)
    return root


def airflow(update: dict) -> dict:
    """The Airflow reader's entry in a status, or in what lineage/pipelines answers."""
    return next(r for r in update["readers"] if r["tool"] == "airflow")


def scanned(update: dict) -> bool:
    return airflow(update)["stage"] in ("done", "failed") and not update["indexing"]


async def tasks_for(client, nodes) -> dict:
    """The Airflow tasks that run or read ``nodes``, or every one, with what was asked."""
    result = await client.request("lineage/pipelines", {"nodes": nodes, "tools": ["airflow"]})
    protocol.PipelinesResult.from_json(result)
    return result


async def ready(start, root, options=None):
    client, _ = await start(root=root, options=options)
    status = await client.wait_for_update(lambda u: settled(u) and u["state"] == "ready")
    return client, status


async def test_the_status_says_what_was_read(start, shop):
    _, status = await ready(start, shop)
    protocol.Status.from_json(status)
    summary = airflow(status)["summary"]
    assert summary["analysed"] and summary["files"] == 4 and summary["pipelines"] == 4
    assert summary["tasks"] >= 4 and summary["unknowns"] == 1


async def test_the_tasks_that_run_a_model_and_where_to_open_them(start, shop):
    client, _ = await ready(start, shop)
    result = await tasks_for(client, [COUNTS])
    assert airflow(result)["stage"] == "done"
    by_id = {t["id"]: t for d in result["pipelines"] for t in d["tasks"]}
    assert set(by_id) == {GROUP, BASH}
    assert by_id[GROUP]["derivedTasks"] == ["marts.order_counts_run"]
    location = by_id[BASH]["location"]
    assert Path(urlparse(location["uri"]).path).name == "operations.py"
    assert location["range"]["start"]["line"] == 9
    assert [u["subject"] for u in result["unknowns"]] == ["airflow:backfill"]


async def test_every_dag_and_task(start, shop):
    client, _ = await ready(start, shop)
    result = await tasks_for(client, None)
    assert {d["name"] for d in result["pipelines"]} == {
        "backfill",
        "daily_marts",
        "ingest",
        "operations",
    }


async def test_a_task_that_fills_a_source_s_table_is_upstream_of_the_source(start, shop):
    """LP-d1q: the ingest DAG's SQL task writes into the table raw_orders reads, so it loads the
    source (LP-7yh). It is in the Pipelines view of the source, upstream of it in the graph and
    in hover, and not downstream of it."""
    client, _ = await ready(start, shop)
    result = await tasks_for(client, [RAW])
    [task] = [t for d in result["pipelines"] for t in d["tasks"]]
    assert (task["id"], task["how"], task["nodes"]) == (LOADER, ["writes"], [RAW])
    assert Path(urlparse(task["location"]["uri"]).path).name == "ingest.py"
    assert task["location"]["range"]["start"]["line"] == 8
    graph = await client.request(
        "lineage/graph", {"root": RAW, "direction": "upstream", "depth": 1, "granularity": "model"}
    )
    [edge] = [e for e in graph["edges"] if LOADER in (e["upstream"], e["downstream"])]
    assert (edge["kind"], edge["upstream"], edge["downstream"]) == ("loads", LOADER, RAW)
    impact = await client.request("lineage/impact", {"targets": [RAW]})
    assert LOADER not in {n["id"] for n in impact["nodes"]}
    sql = shop / "models" / "staging" / "stg_orders.sql"
    line = next(n for n, text in enumerate(sql.read_text().splitlines()) if "raw_orders" in text)
    found = await client.text_document_hover_async(
        types.HoverParams(
            text_document=types.TextDocumentIdentifier(uri=sql.as_uri()),
            position=types.Position(
                line=line, character=sql.read_text().splitlines()[line].index("source") + 2
            ),
        )
    )
    upstream = found.contents.value.split("**Downstream**")[0]
    # Its SQL is a heuristic match, and the shop's OpenLineage run of it shows it (D-ai)
    assert "- **load\\_orders** (task) · writes · observed, dag static, openlineage\n" in upstream


async def test_codelens_counts_the_tasks(start, shop):
    # The status lists every reader, so the wait is for the Dagster reader too. Waiting for the
    # DAG scan alone, a Dagster scan that came later was not yet in the lens: three times on
    # ubuntu-latest with Python 3.13, on 22 November 2026
    client, status = await ready(start, shop)
    (dagster,) = [r for r in status["readers"] if r["tool"] == "dagster"]
    # A reader that failed is finished too, but has nothing to count: say why
    assert dagster["stage"] == "done", dagster
    lenses = await client.text_document_code_lens_async(
        types.CodeLensParams(
            text_document=types.TextDocumentIdentifier(
                uri=(shop / "models" / "marts" / "orders.sql").as_uri()
            )
        )
    )
    # The shop's Dagster code locations run the model too (task 8.9), and so do its Databricks job
    # and GitHub workflow (task 10.9), and its dlt pipeline and Meltano job, and an OpenLineage job
    # reads it (task 11.7): tasks are counted by tool
    counted = (
        r"\d+ tasks \(Databricks \d+, Airflow \d+, Dagster \d+, GitHub Actions \d+, dlt \d+, "
        r"Meltano \d+, OpenLineage \d+\)"
    )
    assert re.search(counted, lenses[0].command.title)
    # A scan that arrives after the first lens asks the editor to refresh them
    assert client.lens_refreshes >= 1


async def test_the_graph_and_impact_reach_tasks(start, shop):
    client, _ = await ready(start, shop)
    graph = await client.request(
        "lineage/graph",
        {"root": ORDERS, "direction": "downstream", "depth": 2, "granularity": "model"},
    )
    kinds = {n["id"]: (n["kind"], n["tool"]) for n in graph["nodes"]}
    assert kinds[GROUP] == ("task", "airflow")
    edge = next(e for e in graph["edges"] if e["upstream"] == ORDERS and e["downstream"] == GROUP)
    assert edge["kind"] == "orchestrates" and edge["origins"] == ["dag_static"]
    impact = await client.request("lineage/impact", {"targets": [ORDERS]})
    assert sum(n["kind"] == "task" and n["tool"] == "airflow" for n in impact["nodes"]) >= 3
    assert any(u["subject"] == "airflow:backfill" for u in impact["unknowns"])


async def test_a_changed_dag_file_is_read_again(start, shop):
    client, status = await ready(start, shop)
    generation = airflow(status)["generation"]
    dag = shop / "dags" / "operations.py"
    dag.write_text(dag.read_text().replace("order_counts", "customer_revenue"))
    client.file_changed(dag)
    await client.wait_for_update(
        lambda u: airflow(u)["generation"] > generation and airflow(u)["stage"] == "done"
    )
    result = await tasks_for(client, ["model.impact_shop.customer_revenue"])
    assert BASH in {t["id"] for d in result["pipelines"] for t in d["tasks"]}
    result = await tasks_for(client, [COUNTS])
    assert BASH not in {t["id"] for d in result["pipelines"] for t in d["tasks"]}


@pytest.mark.parametrize("name", ["lineage.yml", "airflow.yml"])
async def test_the_annotation_file_is_read_again(start, shop, name):
    client, status = await ready(start, shop)
    generation = airflow(status)["generation"]
    annotation = shop / ".lineagepilot" / name
    annotation.parent.mkdir()
    annotation.write_text(
        "pipelines:\n"
        "  - pipeline_id: loader\n"
        "    owner: ingest\n"
        "    tasks:\n"
        "      - task_id: load\n"
        f"        consumes: [{ORDERS}]\n"
    )
    client.file_changed(annotation, types.FileChangeType.Created)
    await client.wait_for_update(
        lambda u: airflow(u)["generation"] > generation and airflow(u)["stage"] == "done"
    )
    result = await tasks_for(client, [ORDERS])
    tasks = (t for d in result["pipelines"] for t in d["tasks"])
    task = next(t for t in tasks if t["id"] == "airflow:loader.load")
    assert task["confidence"] == "declared" and task["owner"] == "ingest"
    assert task["origins"] == ["annotation"]


async def test_with_both_files_the_status_says_which_was_ignored(start, shop):
    folder = shop / ".lineagepilot"
    folder.mkdir()
    consumer = f"{{id: tableau:gl, consumes: [{ORDERS}]}}"
    (folder / "lineage.yml").write_text(f"consumers:\n  - {consumer}\n")
    (folder / "airflow.yml").write_text("path_map:\n  /app: .\n")
    _, status = await ready(start, shop)
    assert airflow(status)["summary"]["problems"] == [
        ".lineagepilot/airflow.yml was ignored: .lineagepilot/lineage.yml is read instead"
    ]


def generations(update: dict) -> dict[str, int]:
    return {r["tool"]: r["generation"] for r in update["readers"]}


async def folders_watched(client, wanted: set[str]) -> set[str]:
    """The folders the client watches for the readers, once ``wanted`` are among them: the
    watcher is registered again as each reader links its scan."""
    deadline = asyncio.get_running_loop().time() + 30
    while True:
        found = [r for r in client.registrations if r.id == "lineagepilot-watch-folders"]
        if found:
            [registration] = found
            [watcher] = registration.register_options["watchers"]
            assert watcher["kind"] == types.WatchKind.Create | types.WatchKind.Delete
            # What is created or deleted at the root, and in each folder read
            pattern = watcher["globPattern"]["pattern"].strip("{}").split(",")
            assert pattern[0] == "*"
            folders = {p.removesuffix("/*") for p in pattern[1:]}
            if wanted <= folders:
                return folders
        assert asyncio.get_running_loop().time() < deadline, found
        await asyncio.sleep(0.05)


async def test_the_folders_each_reader_read_in_are_watched(start, shop):
    """LP-3wq: the editor reports a deleted or renamed folder as one event, for the folder alone,
    and only to a watcher whose glob matches it."""
    client, _ = await ready(start, shop)
    folders = await folders_watched(
        client,
        {
            "dags",
            "dagster/operations",
            "dagster/analytics/src/shop_analytics/defs/marts",
            "looker",
            "lightdash/charts",
            "powerbi/Shop.Report",
            "powerbi/Shop.SemanticModel/definition/tables",
        },
    )
    assert "models" not in folders and "target" not in folders  # no reader read files there


async def test_a_deleted_folder_is_read_again_by_the_readers_that_read_in_it(start, shop):
    client, _ = await ready(start, shop)
    await folders_watched(client, {"dags", "powerbi"})
    before = generations(client.updates[-1])
    shutil.rmtree(shop / "dags")
    client.file_changed(shop / "dags", types.FileChangeType.Deleted)
    status = await client.wait_for_update(
        lambda u: (
            settled(u)
            and generations(u)["airflow"] > before["airflow"]
            and airflow(u)["summary"]["files"] == 0
        )
    )
    after = generations(status)
    assert {t: n for t, n in after.items() if t != "airflow"} == {
        t: n for t, n in before.items() if t != "airflow"
    }


async def test_a_new_folder_reported_without_its_files_is_read(start, shop):
    """LP-3wq: on Linux the editor may report a new folder and miss the files written into it at
    once, as a checkout writes them."""
    client, status = await ready(start, shop)
    await folders_watched(client, {"dags"})
    before = generations(client.updates[-1])
    folder = shop / "dags" / "team"
    folder.mkdir()
    shutil.copy(shop / "dags" / "operations.py", folder / "team_operations.py")
    client.file_changed(folder, types.FileChangeType.Created)
    status = await client.wait_for_update(
        lambda u: (
            settled(u)
            and generations(u)["airflow"] > before["airflow"]
            and airflow(u)["summary"]["files"] == 5
        )
    )
    assert {t: n for t, n in generations(status).items() if t != "airflow"} == {
        t: n for t, n in before.items() if t != "airflow"
    }


async def test_a_dag_file_is_read_again_by_the_readers_that_own_it(start, shop):
    """LP-3wq: Dagster's default, the whole workspace, owns every DAG file too. Before, a file
    with two owners was read again by every reader."""
    client, status = await ready(start, shop)
    before = generations(status)
    dag = shop / "dags" / "operations.py"
    dag.write_text(dag.read_text() + "\n")
    client.file_changed(dag)
    status = await client.wait_for_update(
        lambda u: settled(u) and generations(u)["airflow"] > before["airflow"]
    )
    after = generations(status)
    assert after["dagster"] > before["dagster"]
    assert {t: after[t] for t in ("looker", "lightdash", "powerbi")} == {
        t: before[t] for t in ("looker", "lightdash", "powerbi")
    }


async def test_a_new_manifest_is_scanned_with_its_own_selectors(start, shop):
    client, status = await ready(start, shop)
    generation = airflow(status)["generation"]
    shutil.copy(RENAME / "target" / "manifest.json", shop / "target" / "manifest.json")
    client.file_changed(shop / "target" / "manifest.json")
    await client.wait_for_update(
        lambda u: airflow(u)["generation"] > generation and scanned(u) and u["generation"] > 1
    )
    result = await tasks_for(client, [ORDERS])
    assert airflow(result)["stage"] == "done" and result["pipelines"]


async def test_refresh_reads_them_again_and_the_model_level_stage_does_not_scan_twice(start, shop):
    client, status = await ready(start, shop)
    first = airflow(status)["generation"]
    assert first == 1
    await client.request("lineage/refresh", {})
    status = await client.wait_for_update(lambda u: u["generation"] == 2 and scanned(u))
    assert airflow(status)["generation"] == 2


async def test_with_no_dag_files_the_review_can_say_so(start, shop):
    shutil.rmtree(shop / "dags")
    _, status = await ready(start, shop)
    summary = airflow(status)["summary"]
    assert not summary["analysed"] and "no DAG files were found in **/dags" in summary["reason"]


async def test_dag_folders_from_the_settings(start, shop):
    (shop / "orchestration").mkdir()
    (shop / "dags" / "operations.py").rename(shop / "orchestration" / "operations.py")
    _, status = await ready(start, shop, {"dagFolders": ["orchestration", "../elsewhere", "/abs"]})
    assert airflow(status)["summary"]["files"] == 1
    assert airflow(status)["summary"]["paths"] == ["orchestration"]


async def test_a_dag_file_outside_the_project_can_be_opened(start, tmp_path):
    repo = tmp_path / "repo"
    shutil.copytree(
        SHOP,
        repo / "dbt",
        ignore=shutil.ignore_patterns("changes", "make_fixture.py", "PROVENANCE.json", "dags"),
    )
    (repo / "airflow" / "dags").mkdir(parents=True)
    (repo / "airflow" / "dags" / "d.py").write_text(
        "from airflow import DAG\nfrom airflow.operators.bash import BashOperator\n"
        'with DAG("d") as d:\n'
        '    BashOperator(task_id="t", bash_command="dbt run --select orders --project-dir dbt")\n'
    )
    client, _ = await _start_in(start, repo, repo / "dbt")
    result = await tasks_for(client, [ORDERS])
    location = result["pipelines"][0]["tasks"][0]["location"]
    assert location["uri"] == (repo / "airflow" / "dags" / "d.py").as_uri()
    assert ".." not in location["uri"]


async def _start_in(start, workspace, project):
    """A server whose workspace folder is not the project's own."""
    client, _ = await start(root=workspace, options={"projectRoot": str(project)})
    status = await client.wait_for_update(lambda u: scanned(u) and u["state"] == "ready")
    return client, status


async def test_restricted_mode_reads_dags_and_runs_nothing(start, shop):
    marker = shop / "marker"
    (shop / "dags" / "hostile.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).write_text('ran')\n"
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        'with DAG("hostile") as d:\n'
        '    BashOperator(task_id="t", bash_command="dbt run --select orders")\n'
    )
    client, status = await ready(start, shop, {"trusted": False})
    assert status["trusted"] is False and airflow(status)["summary"]["analysed"]
    result = await tasks_for(client, [ORDERS])
    assert "airflow:hostile.t" in {t["id"] for d in result["pipelines"] for t in d["tasks"]}
    assert not marker.exists()


async def test_the_panel_and_the_command_agree_with_the_tasks_in(start, shop, tmp_path):
    for args in (
        ("init", "-q", "-b", "main"),
        ("add", "-A"),
        ("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "base"),
    ):
        subprocess.run(["git", *args], cwd=shop, check=True, capture_output=True)
    for path in RENAME.rglob("*"):
        if path.is_file():
            shutil.copy(path, shop / path.relative_to(RENAME))
    age_sources(shop)
    client, _ = await ready(start, shop)
    changes = git_changes(read_project(shop), "main")
    review = await review_when_read(
        client,
        {
            "changedFiles": [
                {
                    "uri": (shop / f.path).as_uri(),
                    "status": f.status.value,
                    "previousUri": None,
                }
                for f in changes.files
            ],
            "baseline": {
                "ref": changes.base.ref,
                "commit": changes.base.commit,
                "manifestPath": None,
            },
        },
    )
    protocol.ReviewResult.from_json(review)
    out = io.StringIO()
    code = cli_main(
        [
            "review",
            "--project-dir",
            str(shop),
            "--base",
            "main",
            "--no-cache",
            "--workspace",
            str(shop),
        ],
        out,
    )
    assert code == 0 and review["markdown"] == out.getvalue()
    assert airflow({"readers": review["pipelines"]})["analysed"]
    assert "`data-platform`" in review["markdown"]
    tasks = [n for n in review["impacted"] if n["kind"] == "task" and n["tool"] == "airflow"]
    assert GROUP in {n["id"] for n in tasks}
    group = next(n for n in tasks if n["id"] == GROUP)
    assert group["owner"] == "data-platform"
    # order_counts too, which only the model-level fallback reaches (LP-60p)
    assert group["pipeline"]["tasks"][:3] == [
        "marts.customer_revenue_run",
        "marts.order_counts_run",
        "marts.orders.run",
    ]
    assert review["locations"][GROUP]["uri"].endswith("dags/daily_marts.py")


class TestTheScanner:
    def project(self, tmp_path):
        return read_project(tmp_path)

    async def test_an_interpreter_that_cannot_start_is_a_failure_with_words(self, tmp_path):
        changes = []
        scanner = ReaderRunner(
            AIRFLOW,
            self.project(tmp_path),
            tmp_path,
            ["dags"],
            tmp_path / "out",
            lambda: changes.append(1),
            python=str(tmp_path / "no-such-python"),
        )
        scanner.start("k")
        await scanner.wait()
        assert scanner.stage is ReaderStage.FAILED and "could not start" in scanner.message
        assert changes == [1] and not scanner.current_for("k")

    async def test_a_reader_that_dies_is_a_failure_with_words(self, tmp_path):
        scanner = ReaderRunner(
            AIRFLOW, self.project(tmp_path), tmp_path, ["dags"], tmp_path / "out", lambda: None
        )
        scanner.request_body = lambda output: {"task": "read"}  # no tool: the reader fails
        scanner.start("k")
        await scanner.wait()
        assert scanner.stage is ReaderStage.FAILED and "KeyError" in scanner.message

    async def test_a_later_scan_overtakes_an_earlier_one(self, tmp_path):
        calls = []
        scanner = ReaderRunner(
            AIRFLOW,
            self.project(tmp_path),
            tmp_path,
            ["dags"],
            tmp_path / "out",
            lambda: calls.append(1),
        )
        scanner.start("a")
        scanner.start("b")
        await scanner.wait()
        await asyncio.sleep(0)
        assert calls == [1] and scanner.current_for("b") and not scanner.current_for("a")
        # The latest scan's file is held until it is linked; the earlier one's is gone
        assert list((tmp_path / "out").glob("*.json")) == [scanner.scan]
        scanner.invalidate()
        assert not scanner.current_for("b")
        assert scanner.scan is None and not list((tmp_path / "out").glob("*.json"))

    async def test_stop_kills_it(self, tmp_path):
        scanner = ReaderRunner(
            AIRFLOW, self.project(tmp_path), tmp_path, ["dags"], tmp_path / "out", lambda: None
        )
        scanner.start("a")
        await scanner.stop()
        assert scanner.scanning_for("a")  # stopped, not finished
