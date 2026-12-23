"""``lineagepilot review`` and what it asks git, on real repositories (tasks 4.1 and 4.5)."""

from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from support import IMPACT_SHOP, apply_rename, copy_impact_shop

from lineagepilot_core import children, limits
from lineagepilot_core.analysis.review import (
    BaseRef,
    ChangedFile,
    FileStatus,
    review_changes,
)
from lineagepilot_core.cli import EXIT_OK, EXIT_UNKNOWN, EXIT_USAGE, build_parser, flag, main
from lineagepilot_core.gitdiff import GitError, git_changes
from lineagepilot_core.indexer import DEFAULT_MAX_ARTIFACT_BYTES, index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.readers import child
from lineagepilot_core.readers.airflow.link import link_airflow
from lineagepilot_core.readers.airflow.scan import scan_airflow
from lineagepilot_core.readers.registry import READERS

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="needs git")

GOLDEN = Path(__file__).parent / "fixtures" / "review" / "rename-order-total.md"


def git(cwd, *args):
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.com",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.com",
    }
    done = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def commit_all(cwd, message="x"):
    git(cwd, "add", "-A")
    git(cwd, "commit", "-q", "-m", message)
    return git(cwd, "rev-parse", "HEAD")


def committed(root: Path) -> Path:
    git(root, "init", "-q", "-b", "main")
    commit_all(root, "base")
    return root


@pytest.fixture
def repo(tmp_path):
    """The project, committed on main, in a repository of its own."""
    return committed(copy_impact_shop(tmp_path / "impact_shop"))


@pytest.fixture
def shop(tmp_path):
    """The same, with its Dagster code locations (8.9) and its BI files (9.9), as the acceptance
    scenario has them."""
    return committed(
        copy_impact_shop(
            tmp_path / "impact_shop", dagster=True, bi=True, databricks=True, github=True
        )
    )


def run(*args, out=None):
    out = out or io.StringIO()
    code = main(["review", *args], out)
    return code, out.getvalue()


class TestGitChanges:
    def test_changed_and_untracked_files_relative_to_the_project(self, repo):
        (repo / "models" / "marts" / "orders.sql").write_text("select 1 as a\n")
        (repo / "models" / "marts" / "new_model.sql").write_text("select 1 as a\n")
        (repo / "models" / "staging" / "stg_customers.sql").unlink()
        found = git_changes(read_project(repo), "main")
        assert sorted(found.files, key=lambda f: f.path) == [
            ChangedFile("models/marts/new_model.sql", FileStatus.UNTRACKED),
            ChangedFile("models/marts/orders.sql", FileStatus.MODIFIED),
            ChangedFile("models/staging/stg_customers.sql", FileStatus.DELETED),
        ]
        assert found.base == BaseRef("main", git(repo, "rev-parse", "HEAD"))

    def test_ignored_files_are_left_out(self, repo):
        (repo / "target" / "something.json").write_text("{}")
        assert git_changes(read_project(repo), "main").files == []

    def test_a_staged_new_file_and_a_committed_file_both_count(self, repo):
        git(repo, "checkout", "-q", "-b", "feature")
        (repo / "models" / "marts" / "committed.sql").write_text("select 1 as a\n")
        commit_all(repo)
        (repo / "models" / "marts" / "staged.sql").write_text("select 1 as a\n")
        git(repo, "add", "models/marts/staged.sql")
        found = git_changes(read_project(repo), "main")
        assert {f.path: f.status for f in found.files} == {
            "models/marts/committed.sql": FileStatus.ADDED,
            "models/marts/staged.sql": FileStatus.ADDED,
        }

    def test_a_rename_keeps_where_the_file_was(self, repo):
        git(repo, "mv", "models/marts/orders.sql", "models/marts/orders_mart.sql")
        found = git_changes(read_project(repo), "main")
        assert found.files == [
            ChangedFile(
                "models/marts/orders_mart.sql", FileStatus.RENAMED, "models/marts/orders.sql"
            )
        ]

    def test_the_merge_base_not_the_tip_of_the_other_branch(self, repo):
        base = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "-q", "-b", "feature")
        (repo / "models" / "marts" / "mine.sql").write_text("select 1 as a\n")
        commit_all(repo)
        git(repo, "checkout", "-q", "main")
        (repo / "theirs.txt").write_text("from main\n")
        commit_all(repo)
        git(repo, "checkout", "-q", "feature")
        found = git_changes(read_project(repo), "main")
        assert found.base.commit == base
        assert [f.path for f in found.files] == ["models/marts/mine.sql"]

    def test_the_default_base_is_the_first_candidate_that_exists(self, repo):
        assert git_changes(read_project(repo)).base.ref == "main"
        git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
        assert git_changes(read_project(repo)).base.ref == "origin/main"
        git(repo, "update-ref", "refs/remotes/origin/HEAD", "HEAD")
        assert git_changes(read_project(repo)).base.ref == "origin/HEAD"

    def test_no_candidate_says_what_to_do(self, repo):
        git(repo, "branch", "-m", "main", "trunk")
        with pytest.raises(GitError, match="name a ref with --base"):
            git_changes(read_project(repo))

    def test_an_unknown_ref_says_so(self, repo):
        with pytest.raises(GitError, match="no merge-base"):
            git_changes(read_project(repo), "no-such-ref")

    def test_a_ref_cannot_be_taken_for_an_option(self, repo):
        trap = repo / "written-by-git"
        with pytest.raises(GitError):
            git_changes(read_project(repo), f"--output={trap}")
        assert not trap.exists()

    def test_a_repository_with_no_commits(self, tmp_path):
        root = copy_impact_shop(tmp_path / "fresh")
        git(root, "init", "-q")
        with pytest.raises(GitError, match="no commits"):
            git_changes(read_project(root))

    def test_a_folder_that_is_not_a_repository(self, tmp_path, monkeypatch):
        root = copy_impact_shop(tmp_path / "plain")
        monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
        with pytest.raises(GitError, match="rev-parse failed"):
            git_changes(read_project(root))

    def test_files_outside_a_project_in_a_subfolder_are_counted(self, tmp_path):
        top = tmp_path / "mono"
        top.mkdir()
        copy_impact_shop(top / "analytics")
        (top / "README.md").write_text("one\n")
        git(top, "init", "-q", "-b", "main")
        commit_all(top)
        (top / "README.md").write_text("two\n")
        (top / "analytics" / "models" / "marts" / "orders.sql").write_text("select 1 as a\n")
        found = git_changes(read_project(top / "analytics"), "main")
        assert [f.path for f in found.files] == ["models/marts/orders.sql"]
        assert found.outside_workspace == 1

    def test_files_beside_a_project_in_the_workspace_are_kept(self, tmp_path):
        """A DAG file at the repository's root reaches the review, as the graph writes it (U3)."""
        top = tmp_path / "mono"
        (top / "dags").mkdir(parents=True)
        copy_impact_shop(top / "analytics")
        (top / "dags" / "a.py").write_text("one\n")
        git(top, "init", "-q", "-b", "main")
        commit_all(top)
        (top / "README.md").write_text("new\n")
        git(top, "mv", "dags/a.py", "dags/b.py")
        (top / "analytics" / "models" / "marts" / "orders.sql").write_text("select 1 as a\n")
        found = git_changes(read_project(top / "analytics"), "main", workspace=top)
        assert sorted(found.files, key=lambda f: f.path) == [
            ChangedFile("../README.md", FileStatus.UNTRACKED),
            ChangedFile("../dags/b.py", FileStatus.RENAMED, "../dags/a.py"),
            ChangedFile("models/marts/orders.sql", FileStatus.MODIFIED),
        ]
        assert found.outside_workspace == 0

    def test_files_outside_the_workspace_are_counted(self, tmp_path):
        top = tmp_path / "mono"
        copy_impact_shop(top / "data" / "analytics")
        (top / "README.md").write_text("one\n")
        (top / "data" / "notes.md").write_text("one\n")
        git(top, "init", "-q", "-b", "main")
        commit_all(top)
        (top / "README.md").write_text("two\n")
        (top / "data" / "notes.md").write_text("two\n")
        found = git_changes(
            read_project(top / "data" / "analytics"), "main", workspace=top / "data"
        )
        assert [f.path for f in found.files] == ["../notes.md"]
        assert found.outside_workspace == 1

    def test_a_git_inside_the_project_is_refused(self, repo, monkeypatch):
        planted = repo / "bin"
        planted.mkdir()
        fake = planted / ("git.cmd" if sys.platform == "win32" else "git")
        marker = repo / "planted-git-ran"
        fake.write_text(f'#!/bin/sh\ntouch "{marker}"\n')
        fake.chmod(0o755)
        monkeypatch.setenv("PATH", f"{planted}{os.pathsep}{os.environ['PATH']}")
        with pytest.raises(GitError, match="inside the project"):
            git_changes(read_project(repo), "main")
        assert not marker.exists()

    def test_a_git_inside_the_workspace_is_refused(self, tmp_path, monkeypatch):
        top = tmp_path / "mono"
        copy_impact_shop(top / "analytics")
        git(top, "init", "-q", "-b", "main")
        commit_all(top)
        planted = top / "tools"
        planted.mkdir()
        fake = planted / ("git.cmd" if sys.platform == "win32" else "git")
        marker = top / "planted-git-ran"
        fake.write_text(f'#!/bin/sh\ntouch "{marker}"\n')
        fake.chmod(0o755)
        monkeypatch.setenv("PATH", f"{planted}{os.pathsep}{os.environ['PATH']}")
        with pytest.raises(GitError, match="inside the workspace"):
            git_changes(read_project(top / "analytics"), "main", workspace=top)
        assert not marker.exists()

    def test_no_git_at_all(self, repo, monkeypatch):
        monkeypatch.setattr("lineagepilot_core.gitdiff.shutil.which", lambda _: None)
        with pytest.raises(GitError, match="not on PATH"):
            git_changes(read_project(repo))


class TestReviewCommand:
    def test_the_acceptance_scenario_prints_the_panel_s_markdown(self, repo):
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_OK
        assert "Removed: `order_total`" in text and "`revenue_dashboard`" in text
        # What the panel gets for the same inputs, through the same function
        changes = git_changes(read_project(repo), "main")
        graph = index_project(repo).graph
        link_airflow(graph, scan_airflow(repo, repo))
        direct = review_changes(graph, changes.files, read_project(repo), base=changes.base)
        assert text == direct["markdown"]
        assert "`daily_marts`" in text and "`data-platform`" in text

    def test_the_same_repository_gives_the_same_bytes_every_time(self, repo):
        apply_rename(repo)
        first = run("--project-dir", str(repo), "--base", "main", "--no-cache")[1]
        cached_once = run("--project-dir", str(repo), "--base", "main")[1]
        cached_twice = run("--project-dir", str(repo), "--base", "main")[1]
        assert first == cached_once == cached_twice

    def test_it_matches_the_golden_file_apart_from_the_commit_and_the_changes_it_adds(self, shop):
        apply_rename(shop)
        (shop / "macros" / "cents_to_dollars.sql").write_text("{# changed #}\n")
        (shop / "models" / "marts" / "brand_new.sql").write_text("select 1 as a\n")
        code, text = run("--project-dir", str(shop), "--base", "main", "--no-cache")
        assert code == EXIT_OK
        golden = GOLDEN.read_text(encoding="utf-8")
        commit = git(shop, "rev-parse", "HEAD")[:12]
        # The golden file adds a README and two files outside the project to the same changes
        expected = golden.replace("`origin/main` (`0123456789ab`)", f"`main` (`{commit}`)")
        expected = expected[: expected.index("<details>")]
        assert text.rstrip("\n") == expected.rstrip("\n")

    def test_a_dag_file_beside_the_project_lists_its_tasks(self, tmp_path):
        """A project in a folder of the repository, its DAG files at the root (U3, LP-o59)."""
        top = tmp_path / "mono"
        project = copy_impact_shop(top / "analytics")
        shutil.move(project / "dags", top / "dags")
        dag = top / "dags" / "daily_marts.py"
        text = dag.read_text(encoding="utf-8").replace(
            "parent.parent\n", 'parent.parent / "analytics"\n'
        )
        dag.write_text(text, encoding="utf-8")
        committed(top)
        dag.write_text(text + "# a change\n", encoding="utf-8")
        (top / "README.md").write_text("new\n")
        code, text = run("--project-dir", str(project), "--base", "main", "--no-cache")
        assert code == EXIT_OK
        assert "- `marts` (Airflow task group, modified): `../dags/daily_marts.py`" in text
        assert "  - DAG `daily_marts`; dbt, through Cosmos: `customer_revenue`" in text
        assert "- `notify_finance` (Airflow task, modified)" in text
        assert "- `../README.md` (new)" in text
        assert "No other task in the 4 DAG files read runs a changed or downstream node." in text
        # A workspace that leaves out the DAG files reads none, and counts them
        out = io.StringIO()
        args = ["review", "--project-dir", str(project), "--base", "main", "--json"]
        main([*args, "--workspace", str(project), "--no-cache"], out)
        review = json.loads(out.getvalue())
        assert review["outsideWorkspace"] == 2 and review["changedNodes"] == []

    @pytest.mark.parametrize(
        "path, changed, upstream",
        [
            (
                "load/shop.py",
                "- `raw_orders` (dlt resource, modified): `load/shop.py`",
                "| `shop` | `raw_orders` | loads `raw_orders` | inferred | dlt pipeline code "
                "`load/shop.py` | No owner |",
            ),
            (
                "meltano/meltano.yml",
                "- `tap-csv-to-target-duckdb` (Meltano extract-load block, modified): "
                "`meltano/meltano.yml`",
                "| `meltano/job/daily` | `tap-csv-to-target-duckdb` | loads `raw_customers`, "
                "`raw_orders`; cron `@daily` | inferred | Meltano project `meltano/meltano.yml`",
            ),
        ],
    )
    def test_a_changed_dlt_or_meltano_file_is_reviewed_through_to_the_models_below(
        self, tmp_path, path, changed, upstream
    ):
        """Phase 11's exit (design_next_phase section 6.7): the sources it loads, the staging
        models and the mart below them, and its loaders under Upstream (LP-256.7)."""
        root = committed(copy_impact_shop(tmp_path / "impact_shop", dlt=True, meltano=True))
        file = root / path
        file.write_text(file.read_text(encoding="utf-8") + "# a change\n", encoding="utf-8")
        code, text = run("--project-dir", str(root), "--base", "main", "--no-cache")
        assert code == EXIT_OK
        assert changed in text
        assert "#### Sources (2)" in text
        assert "| `stg_orders` | Model level: " in text and "| `orders` | Model level: " in text
        assert "\n### Upstream\n" in text and upstream in text
        out = io.StringIO()
        args = ["review", "--project-dir", str(root), "--base", "main", "--json", "--no-cache"]
        assert main(args, out) == EXIT_OK
        review = json.loads(out.getvalue())
        assert review["markdown"] == text and review["otherFiles"] == []
        assert {"model.impact_shop.stg_customers", "model.impact_shop.customer_revenue"} <= {
            n["id"] for n in review["impacted"]
        }

    def test_json_is_the_whole_review(self, repo):
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main", "--json")
        data = json.loads(text)
        assert code == EXIT_OK and data["project"] == "impact_shop"
        assert data["changedNodes"][0]["columns"]["removed"] == ["order_total"]
        assert data["markdown"].startswith("## Change impact review")

    def test_a_baseline_manifest_can_be_named(self, repo, tmp_path):
        apply_rename(repo)
        state = tmp_path / "state.json"
        shutil.copy(IMPACT_SHOP / "target" / "manifest.json", state)
        args = ("--project-dir", str(repo), "--base", "main", "--json")
        code, text = run(*args, "--baseline-manifest", str(state))
        data = json.loads(text)
        assert code == EXIT_OK
        assert data["changedNodes"][0]["columns"]["baseline"] == "baseline_manifest"
        assert data["artifacts"]["baselineManifest"]["name"] == "state.json"
        assert str(tmp_path) not in data["markdown"]

    def test_with_column_lineage_off_it_says_so(self, repo):
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main", "--no-column-lineage")
        assert code == EXIT_OK and "Column lineage is turned off" in text

    def test_a_custom_target_path_is_followed(self, repo):
        shutil.move(repo / "target", repo / "build")
        project_file = repo / "dbt_project.yml"
        project_file.write_text(project_file.read_text().replace('"target"', '"build"'))
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_OK and "Other changed files" not in text

    def test_git_trouble_exits_1_with_the_reason_on_stderr(self, repo, capsys):
        code, text = run("--project-dir", str(repo), "--base", "no-such-ref")
        assert code == EXIT_UNKNOWN and text == ""
        assert "no merge-base" in capsys.readouterr().err

    def test_no_manifest_exits_1(self, repo):
        shutil.rmtree(repo / "target")
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_UNKNOWN and "No manifest" in text

    def test_a_bad_option_exits_2(self, capsys):
        assert main(["review", "--no-such-option"]) == EXIT_USAGE
        capsys.readouterr()


class TestAirflowInTheCommands:
    def test_no_airflow_says_so(self, repo):
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main", "--no-airflow")
        assert code == EXIT_OK and "#### Airflow\n\nNot analysed: --no-airflow was given." in text
        assert "`daily_marts`" not in text

    def test_no_airflow_still_says_what_the_annotation_file_could_not_use(self, repo):
        """LP-gi7: its consumers are read all the same, and so are its problems."""
        apply_rename(repo)
        (repo / ".lineagepilot").mkdir(exist_ok=True)
        (repo / ".lineagepilot" / "lineage.yml").write_text("consumers: 7\n")
        code, text = run("--project-dir", str(repo), "--base", "main", "--no-airflow")
        assert code == EXIT_OK
        airflow = text[text.index("#### Airflow") :]
        airflow = airflow[: airflow.index("\n###", 1)]
        assert "Not analysed: --no-airflow was given." in airflow
        assert "Problems:" in airflow and "- consumers is not a list; ignored" in airflow

    def test_acknowledged_answers_a_semantic_layer_unknown(self, repo):
        """LP-xv6: at its line of the properties file, and answered by the annotation file."""
        apply_rename(repo)
        manifest_path = repo / "target" / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        semantic = manifest["semantic_models"]["semantic_model.impact_shop.orders"]
        size = next(d for d in semantic["dimensions"] if d["name"] == "order_size")
        size["expr"] = "{{ var('size_column') }}"
        manifest_path.write_text(json.dumps(manifest))
        properties = "models/marts/semantic.yml"
        lines = (repo / properties).read_text().splitlines()
        line = next(i for i, text in enumerate(lines, 1) if text.strip() == "- name: order_size")

        def unknowns() -> list[str]:
            code, text = run("--project-dir", str(repo), "--base", "main", "--json", "--no-cache")
            assert code == EXIT_OK
            subject = "semantic_model.impact_shop.orders#order_size"
            return [u["reason"] for u in json.loads(text)["unknowns"] if u["subject"] == subject]

        (reason,) = unknowns()
        assert reason.startswith(f"{properties}:{line}: the expression is templated.")
        (repo / ".lineagepilot").mkdir(exist_ok=True)
        (repo / ".lineagepilot" / "lineage.yml").write_text(
            f"acknowledged:\n  - file: {properties}\n    line: {line}\n"
        )
        assert unknowns() == []

    def test_dag_folders_and_the_workspace_can_be_named(self, repo):
        apply_rename(repo)
        args = ("--project-dir", str(repo), "--base", "main", "--workspace", str(repo))
        code, text = run(*args, "--dag-folder", "dags/operations.py")
        assert code == EXIT_OK and "`refresh_counts`" in text and "`daily_marts`" not in text
        code, text = run(*args, "--dag-folder", "nowhere")
        assert code == EXIT_OK and "no DAG files were found in nowhere" in text

    def test_dagster_is_read_too_and_says_nothing_when_there_is_none(self, repo):
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_OK and "Dagster" not in text
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        [dagster] = [s for s in json.loads(out.getvalue())["pipelines"] if s["tool"] == "dagster"]
        assert dagster["analysed"] and dagster["files"] == 0 and dagster["paths"] == ["."]

    def test_no_dagster_and_dagster_paths_say_so(self, repo):
        apply_rename(repo)
        args = ("--project-dir", str(repo), "--base", "main")
        code, text = run(*args, "--no-dagster")
        assert code == EXIT_OK and "#### Dagster\n\nNot analysed: --no-dagster was given." in text
        code, text = run(*args, "--dagster-path", "nowhere")
        assert code == EXIT_OK and "no Dagster files were found in nowhere" in text

    def test_looker_is_read_too_and_says_nothing_when_there_is_none(self, repo):
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_OK and "Looker" not in text
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        [looker] = [s for s in json.loads(out.getvalue())["consumers"] if s["tool"] == "looker"]
        assert looker["analysed"] and looker["files"] == 0 and looker["paths"] == ["."]

    def test_no_looker_and_looker_paths_say_so(self, repo):
        apply_rename(repo)
        args = ("--project-dir", str(repo), "--base", "main")
        code, text = run(*args, "--no-looker")
        assert code == EXIT_OK and "#### Looker\n\nNot analysed: --no-looker was given." in text
        code, text = run(*args, "--looker-path", "nowhere")
        assert code == EXIT_OK and "no LookML files were found in nowhere" in text

    def test_lookml_in_the_workspace_is_read(self, repo):
        """A view with no table of its own reads the one named like it (task 9.3)."""
        (repo / "looker").mkdir()
        (repo / "looker" / "orders.view.lkml").write_text("view: orders {}\n", encoding="utf-8")
        commit_all(repo, "its files, so only the rename is reviewed")
        apply_rename(repo)
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        review = json.loads(out.getvalue())
        [looker] = [s for s in review["consumers"] if s["tool"] == "looker"]
        assert code == EXIT_OK and looker["files"] == 1 and looker["unknowns"] == 0
        assert looker["consumers"] == 1 and looker["links"] == 1
        [view] = [n for n in review["impacted"] if n["id"] == "looker:view.orders"]
        assert view["kind"] == "consumer" and view["confidence"] == "heuristic"
        assert "#### Looker (1)" in review["markdown"]

    def test_looker_fields_explores_and_dashboards_are_reviewed(self, repo):
        """Task 9.4: renaming the mart's order_total lists the field that reads it, its explore and
        the dashboard tile on it, and says what the files cannot show."""
        looker = repo / "looker"
        looker.mkdir()
        (looker / "shop.model.lkml").write_text(
            'include: "*.view"\ninclude: "*.dashboard"\nexplore: orders {}\n', encoding="utf-8"
        )
        (looker / "orders.view.lkml").write_text(
            "view: orders {\n  sql_table_name: main.orders ;;\n  dimension: order_id {}\n"
            "  measure: revenue { type: sum sql: ${TABLE}.order_total ;; }\n}\n",
            encoding="utf-8",
        )
        (looker / "sales.dashboard.lookml").write_text(
            "- dashboard: sales\n  elements:\n  - name: revenue\n    model: shop\n"
            "    explore: orders\n    fields: [orders.revenue]\n  - name: ids\n    model: shop\n"
            "    explore: orders\n    fields: [orders.order_id]\n",
            encoding="utf-8",
        )
        commit_all(repo, "its files, so only the rename is reviewed")
        apply_rename(repo)
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        review = json.loads(out.getvalue())
        impacted = {n["id"]: n for n in review["impacted"] if n["id"].startswith("looker:")}
        assert code == EXIT_OK
        assert set(impacted) == {
            "looker:view.orders",
            "looker:explore.shop.orders",
            "looker:dashboard.sales",
        }
        markdown = review["markdown"]
        assert "#### Looker (3)" in markdown
        # Column by column: the field that reads order_total, and the tile that shows that field
        assert "| `orders` (view) | Field `revenue` | heuristic |" in markdown
        assert "| `sales` (dashboard) | Field `revenue` | heuristic |" in markdown
        assert "| `orders` (explore) | Model level: uses the whole node |" in markdown
        assert "Looks and dashboards saved in the Looker instance are not in the files" in markdown

    def test_lightdash_charts_and_dashboards_are_reviewed(self, repo):
        """Task 9.5: a downloaded chart on the mart makes it a Lightdash table (D-i). Renaming
        order_total lists the chart that shows it and its dashboard, and says what the files
        cannot show."""
        charts, boards = repo / "lightdash" / "charts", repo / "lightdash" / "dashboards"
        charts.mkdir(parents=True)
        boards.mkdir()
        (charts / "revenue.yml").write_text(
            "version: 1\nname: Revenue\nslug: revenue\nspaceSlug: shop\ntableName: orders\n"
            "metricQuery:\n  exploreName: orders\n  dimensions: [orders_order_id]\n"
            "  metrics: [orders_revenue]\n  additionalMetrics:\n"
            "    - {name: revenue, table: orders, type: sum, sql: '${TABLE}.order_total'}\n"
            "chartConfig: {type: table, config: {}}\n",
            encoding="utf-8",
        )
        (charts / "ids.yml").write_text(
            "version: 1\nname: Ids\nslug: ids\nspaceSlug: shop\ntableName: orders\n"
            "metricQuery:\n  exploreName: orders\n  dimensions: [orders_customer_id]\n"
            "chartConfig: {type: table, config: {}}\n",
            encoding="utf-8",
        )
        (boards / "sales.yml").write_text(
            "version: 1\nname: Sales\nslug: sales\nspaceSlug: shop\ntabs: []\ntiles:\n"
            "  - {type: saved_chart, properties: {chartSlug: revenue}}\n",
            encoding="utf-8",
        )
        commit_all(repo, "its files, so only the rename is reviewed")
        apply_rename(repo)
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        review = json.loads(out.getvalue())
        impacted = {n["id"] for n in review["impacted"] if n["id"].startswith("lightdash:")}
        assert code == EXIT_OK
        # The model changed, so whatever reads it whole is listed: the table, and both charts
        assert {"lightdash:chart.revenue", "lightdash:dashboard.sales"} <= impacted
        [lightdash] = [s for s in review["consumers"] if s["tool"] == "lightdash"]
        assert lightdash["files"] == 3 and lightdash["consumers"] == 4
        markdown = review["markdown"]
        assert "#### Lightdash (" in markdown
        assert "Charts and dashboards not downloaded with lightdash download" in markdown

    def test_no_lightdash_and_lightdash_paths_say_so(self, repo):
        apply_rename(repo)
        args = ("--project-dir", str(repo), "--base", "main")
        code, text = run(*args, "--no-lightdash")
        assert (
            code == EXIT_OK and "#### Lightdash\n\nNot analysed: --no-lightdash was given." in text
        )
        code, text = run(*args, "--lightdash-path", "nowhere")
        assert code == EXIT_OK and "no Lightdash charts or dashboards were found in nowhere" in text

    def test_power_bi_columns_and_measures_are_reviewed(self, repo):
        """Task 9.6: a Power BI Project's table on the mart. Renaming order_total lists the column
        that reads it, the measure on that column, the table and its semantic model, and says what
        the files cannot show."""
        tables = repo / "pbi" / "Shop.SemanticModel" / "definition" / "tables"
        tables.mkdir(parents=True)
        (tables.parent / "model.tmdl").write_text("model Model\n\tculture: en-US\n", "utf-8")
        (tables / "Orders.tmdl").write_text(
            "table Orders\n"
            "\tmeasure Revenue = SUM(Orders[Order Total])\n"
            "\tcolumn 'Order ID'\n\t\tdataType: int64\n\t\tsourceColumn: order_id\n"
            "\tcolumn 'Order Total'\n\t\tdataType: decimal\n\t\tsourceColumn: Order Total\n"
            "\tpartition Orders = m\n\t\tmode: import\n\t\tsource =\n"
            "\t\t\t\tlet\n"
            '\t\t\t\t    Source = Sql.Database("srv", "impact_shop"),\n'
            '\t\t\t\t    T = Source{[Schema="main",Item="orders"]}[Data],\n'
            '\t\t\t\t    R = Table.RenameColumns(T, {"order_total", "Order Total"})\n'
            "\t\t\t\tin\n\t\t\t\t    R\n",
            "utf-8",
        )
        commit_all(repo, "its files, so only the rename is reviewed")
        apply_rename(repo)
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        review = json.loads(out.getvalue())
        impacted = {n["id"]: n for n in review["impacted"] if n["id"].startswith("powerbi:")}
        assert code == EXIT_OK
        assert set(impacted) == {"powerbi:model.Shop", "powerbi:table.Shop/Orders"}
        [powerbi] = [s for s in review["consumers"] if s["tool"] == "powerbi"]
        assert powerbi["files"] == 2 and powerbi["consumers"] == 2 and powerbi["unknowns"] == 0
        markdown = review["markdown"]
        assert "#### Power BI (2)" in markdown
        assert "| `Orders` (table) | Fields `Order Total`, `Revenue` | inferred |" in markdown
        assert "Reports in the Power BI service, and models published from .pbix files" in markdown

    def test_power_bi_report_pages_are_reviewed(self, repo):
        """Task 9.7: renaming order_total lists the report page whose visual shows the column on
        it, by that field. A page on another column of the table is listed only at model level,
        as the review lists what reads a changed model."""
        tables = repo / "pbi" / "Shop.SemanticModel" / "definition" / "tables"
        tables.mkdir(parents=True)
        (tables / "Orders.tmdl").write_text(
            "table Orders\n"
            "\tcolumn 'Order ID'\n\t\tsourceColumn: order_id\n"
            "\tcolumn 'Order Total'\n\t\tsourceColumn: order_total\n"
            "\tpartition Orders = m\n\t\tsource =\n"
            '\t\t\t\tSql.Database("srv", "impact_shop"){[Schema="main",Item="orders"]}[Data]\n',
            "utf-8",
        )
        report = repo / "pbi" / "Shop.Report"
        (report / "definition.pbir").parent.mkdir(parents=True)
        (report / "definition.pbir").write_text(
            '{"datasetReference": {"byPath": {"path": "../Shop.SemanticModel"}}}', "utf-8"
        )
        for page, column in (("sales", "Order Total"), ("ids", "Order ID")):
            visual = report / "definition" / "pages" / page / "visuals" / "v"
            visual.mkdir(parents=True)
            (visual.parent.parent / "page.json").write_text(
                json.dumps({"name": page, "displayName": page.title()}), "utf-8"
            )
            field = {
                "Column": {"Expression": {"SourceRef": {"Entity": "Orders"}}, "Property": column}
            }
            (visual / "visual.json").write_text(
                json.dumps(
                    {
                        "name": "v",
                        "visual": {
                            "visualType": "card",
                            "query": {
                                "queryState": {
                                    "Values": {"projections": [{"field": field, "queryRef": "x"}]}
                                }
                            },
                        },
                    }
                ),
                "utf-8",
            )
        commit_all(repo, "its files, so only the rename is reviewed")
        apply_rename(repo)
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        review = json.loads(out.getvalue())
        impacted = {n["id"] for n in review["impacted"] if n["id"].startswith("powerbi:")}
        assert code == EXIT_OK
        assert {"powerbi:page.Shop/sales", "powerbi:page.Shop/ids"} <= impacted
        markdown = review["markdown"]
        assert "| `Sales` (page) | Field `Order Total` | inferred |" in markdown
        assert (
            "| `Ids` (page) | Model level: depends on a changed model, but on none of the columns "
            "known to have changed |" in markdown
        )

    def test_an_exposure_and_the_dashboard_its_url_names_are_one_row(self, repo):
        """Task 9.8: the exposure revenue_dashboard names the LookML dashboard revenue by its URL.
        Renaming order_total reaches both, and the review lists them as one row: the dashboard's,
        with the fields it reads, the exposure, and the exposure's owner."""
        looker = repo / "looker"
        looker.mkdir()
        (looker / "shop.model.lkml").write_text(
            'include: "*.view"\ninclude: "*.dashboard"\nexplore: revenue {}\n', encoding="utf-8"
        )
        (looker / "revenue.view.lkml").write_text(
            "view: revenue {\n  sql_table_name: main.customer_revenue ;;\n"
            "  measure: value { type: sum sql: ${TABLE}.lifetime_value ;; }\n}\n",
            encoding="utf-8",
        )
        (looker / "revenue.dashboard.lookml").write_text(
            "- dashboard: revenue\n  elements:\n  - name: value\n    model: shop\n"
            "    explore: revenue\n    fields: [revenue.value]\n",
            encoding="utf-8",
        )
        commit_all(repo, "its files, so only the rename is reviewed")
        apply_rename(repo)
        manifest_path = repo / "target" / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        exposure = manifest["exposures"]["exposure.impact_shop.revenue_dashboard"]
        exposure["url"] = "https://shop.looker.com/dashboards/shop::revenue"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        out = io.StringIO()
        code = main(["review", "--project-dir", str(repo), "--base", "main", "--json"], out)
        review = json.loads(out.getvalue())
        rows = {n["id"]: n for n in review["impacted"]}
        assert code == EXIT_OK
        assert "exposure.impact_shop.revenue_dashboard" not in rows
        dashboard = rows["looker:dashboard.revenue"]
        assert [s["id"] for s in dashboard["sameAs"]] == ["exposure.impact_shop.revenue_dashboard"]
        assert dashboard["owner"] == "Revenue Analytics"
        markdown = review["markdown"]
        assert "#### Exposures" not in markdown
        assert (
            "| `revenue` (dashboard; the dbt exposure `revenue_dashboard`) | Field `value` |"
            in markdown
        )

    def test_no_powerbi_and_powerbi_paths_say_so(self, repo):
        apply_rename(repo)
        args = ("--project-dir", str(repo), "--base", "main")
        code, text = run(*args, "--no-powerbi")
        assert code == EXIT_OK and "#### Power BI\n\nNot analysed: --no-powerbi was given." in text
        code, text = run(*args, "--powerbi-path", "nowhere")
        assert (
            code == EXIT_OK
            and "no Power BI semantic models or reports were found in nowhere" in text
        )

    def test_the_looker_sql_dialect_can_be_named(self, repo):
        (repo / "looker").mkdir()
        (repo / "looker" / "v.view.lkml").write_text(
            "view: revenue {\n  sql_table_name: `impact_shop.main.customer_revenue` ;;\n}\n"
            "view: other {\n  sql_table_name: elsewhere.thing ;;\n}\n",
            encoding="utf-8",
        )
        commit_all(repo, "its files, so only the rename is reviewed")
        apply_rename(repo)
        args = ["review", "--project-dir", str(repo), "--base", "main", "--json"]
        out = io.StringIO()
        code = main([*args, "--looker-sql-dialect", "bigquery"], out)
        review = json.loads(out.getvalue())
        [view] = [n for n in review["impacted"] if n["id"] == "looker:view.revenue"]
        assert code == EXIT_OK and view["confidence"] == "inferred"
        [looker] = [s for s in review["consumers"] if s["tool"] == "looker"]
        assert looker["unlinked"] == 1
        assert (
            "1 consumer reads only tables outside this dbt project, so it is not listed."
            in review["markdown"]
        )

    def test_a_snapshot_never_holds_a_dag_scan(self, repo):
        apply_rename(repo)
        run("--project-dir", str(repo), "--base", "main")
        snapshots = list((repo / "target" / ".lineagepilot").glob("*.json"))
        assert snapshots and all(b"daily_marts" not in s.read_bytes() for s in snapshots)

    def test_impact_lists_tasks(self, repo):
        out = io.StringIO()
        code = main(["impact", "orders", "--project-dir", str(repo), "--json"], out)
        data = json.loads(out.getvalue())
        assert code == EXIT_OK and data["counts"]["task"] >= 3

    def test_the_airflow_command_as_text_and_json(self, repo):
        out = io.StringIO()
        assert main(["airflow", "--project-dir", str(repo), "--workspace", str(repo)], out) == 0
        text = out.getvalue()
        assert "4 DAG files in dags: 4 DAGs" in text and "daily_marts  marts" in text
        assert "dags/backfill.py:12  loop or factory" in text
        out = io.StringIO()
        assert main(["airflow", "--workspace", str(repo), "--json"], out) == 0
        data = json.loads(out.getvalue())
        assert data["project"] is None and data["stats"]["links_resolved"] == 2

    def test_the_airflow_command_reports_problems(self, repo):
        (repo / ".lineagepilot").mkdir()
        (repo / ".lineagepilot" / "airflow.yml").write_text("path_map: [a]\n")
        scan_args = ["airflow", "--project-dir", str(repo), "--workspace", str(repo), "--json"]
        out = io.StringIO()
        assert main(scan_args, out) == 0
        assert (
            "path_map is not a mapping" in json.loads(out.getvalue())["annotations"]["problems"][0]
        )


class TestReadersInTheCLI:
    """LP-id8: the CLI runs every reader in the registry, each in a child process with the
    language server's limits, as the CI Action must for a pull request's untrusted files."""

    @pytest.fixture
    def started(self, monkeypatch):
        """The tool of every child the CLI starts, by its request."""
        tools: list[str] = []
        real = children.run

        def run(cmd, timeout, on_stderr=None):
            assert cmd[3] == child.BOOTSTRAP and timeout == child.SCAN_TIMEOUT_S
            assert children.memory_limit_of(cmd) == limits.memory_limit(DEFAULT_MAX_ARTIFACT_BYTES)
            tools.append(json.loads(cmd[5])["tool"])
            return real(cmd, timeout, on_stderr)

        monkeypatch.setattr(children, "run", run)
        return tools

    def test_every_reader_is_read_in_a_child_with_the_servers_limits(self, repo, started):
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_OK and "`daily_marts`" in text
        assert sorted(started) == sorted(READERS)
        started.clear()
        code, text = run("--project-dir", str(repo), "--base", "main", "--no-dagster")
        assert code == EXIT_OK and sorted(started) == sorted(set(READERS) - {"dagster"})

    def test_impact_reads_them_the_same_way(self, repo, started):
        code = main(["impact", "orders", "--project-dir", str(repo)], io.StringIO())
        assert code == EXIT_OK and sorted(started) == sorted(READERS)

    def test_every_readers_options_come_from_the_registry(self):
        """Its paths, its other settings, and one to leave it out; Airflow's paths are still
        --dag-folder too."""
        for command in ("review", "impact"):
            for tool, reader in READERS.items():
                settings = (
                    [word for setting in reader.settings for word in (f"--{flag(setting)}", "x")]
                    if getattr(reader, "settings", ())
                    else []
                )
                argv = [command, *(["t"] if command == "impact" else [])]
                argv += [f"--{flag(tool)}-path", "a", f"--no-{flag(tool)}", *settings]
                args = build_parser().parse_args(argv)
                assert getattr(args, f"{tool}_paths") == ["a"] and getattr(args, f"no_{tool}")
                for setting in getattr(reader, "settings", ()):
                    assert getattr(args, setting) == "x"
        args = build_parser().parse_args(["review", "--dag-folder", "a", "--airflow-path", "b"])
        assert args.airflow_paths == ["a", "b"]
        assert flag("github_actions") == "github-actions"
        assert flag("lookerSqlDialect") == "looker-sql-dialect"

    def test_a_reader_that_cannot_be_read_says_why_and_the_others_are_read(self, repo, monkeypatch):
        real = children.run

        def timing_out(cmd, timeout, on_stderr=None):
            if json.loads(cmd[5])["tool"] == "looker":
                raise TimeoutError
            return real(cmd, timeout, on_stderr)

        monkeypatch.setattr(children, "run", timing_out)
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_OK and "`daily_marts`" in text
        assert (
            "#### Looker\n\nNot analysed: the LookML files could not be read: reading them took "
            "longer than 120 s." in text
        )

    def test_a_reader_whose_link_fails_costs_only_itself(self, repo, monkeypatch):
        """As in the server (LP-os6): the graph is every other reader's too."""

        def broken(graph, scan):
            raise RuntimeError("a bug")

        monkeypatch.setattr(READERS["dagster"], "link", broken)
        apply_rename(repo)
        code, text = run("--project-dir", str(repo), "--base", "main")
        assert code == EXIT_OK and "`daily_marts`" in text
        assert (
            "#### Dagster\n\nNot analysed: the Dagster definitions could not be linked: "
            "RuntimeError." in text
        )
