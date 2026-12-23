"""A job whose ``git_source`` is the repository the bundle is in (LP-oous): its tasks' paths are
read from the repository's root here, ``inferred`` at best and with a note that names what the job
checks out. A job from any other repository is still ``remote_manifest``."""

from __future__ import annotations

import json
import os

import pytest
from databricks_support import (
    BUNDLE,
    JOB,
    JOBS,
    S,
    line_of,
    linked,
    nightly,
    out,
    read,
    reasons,
    task,
)

from lineagepilot_core.graph.model import Confidence, EdgeKind
from lineagepilot_core.readers.databricks import git_source
from lineagepilot_core.readers.databricks.git_source import (
    find_checkout,
    remote_urls,
    repository,
    shown,
)

CONFIG = """\
[core]
\trepositoryformatversion = 0
[remote "origin"]
\turl = git@github.com:Acme/Shop.git
\tfetch = +refs/heads/*:refs/remotes/origin/*
[branch "main"]
\tremote = origin
"""
# The job's Git source, the repository the bundle is in, by another of its URLs
HERE = (
    "git_source: {git_url: 'https://github.com/acme/shop', git_provider: gitHub, git_branch: dev}\n"
)
ELSEWHERE = "git_source: {git_url: 'https://github.com/acme/other', git_branch: dev}\n"
NOTE = (
    "read from this workspace, a checkout of https://github.com/acme/shop: the job checks out the "
    "branch dev when it runs, which may not be what is checked out here"
)
# Relative to the repository's root, as a Git source's paths are, not to the file
RUN = (
    "- task_key: build\n  dbt_task: {project_directory: dbt, commands: [dbt run --select orders]}\n"
)
REPORT = "CREATE OR REPLACE TABLE reporting.revenue AS SELECT * FROM impact_shop.main.orders\n"


@pytest.fixture
def checkout(repo):
    """The workspace, a checkout of the repository the job's Git source names."""
    (repo / ".git").mkdir()
    (repo / ".git" / "config").write_text(CONFIG, encoding="utf-8")
    return repo


def runs(graph, node_id: str) -> dict[str, Confidence]:
    return {
        d: e.confidence for (k, d), e in out(graph, node_id).items() if k is EdgeKind.ORCHESTRATES
    }


class TestADbtTask:
    def test_it_runs_the_project_here_inferred_and_noted(self, checkout):
        graph, scan = linked(checkout, {JOBS: nightly(RUN, HERE)})
        record = task(scan, "build")
        assert (record["unknowns"], record["notes"]) == ([], [NOTE])
        [link] = record["runs"]
        assert (link["status"], link["project_path"], link["confidence"]) == (
            "resolved",
            "dbt",
            "inferred",
        )
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders": Confidence.INFERRED}
        assert NOTE in graph.nodes[f"{JOB}.build"].properties["notes"]

    def test_with_no_project_directory_it_starts_at_the_repositorys_root(self, checkout):
        tasks = "- task_key: build\n  dbt_task: {commands: [dbt run --project-dir dbt -s orders]}\n"
        graph, scan = linked(checkout, {JOBS: nightly(tasks, HERE)})
        assert task(scan, "build")["unknowns"] == []
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders": Confidence.INFERRED}

    def test_a_task_that_says_git_itself_is_read_too(self, checkout):
        tasks = (
            "- task_key: build\n  dbt_task:\n    source: GIT\n    project_directory: dbt\n"
            "    commands: [dbt run --select orders]\n"
        )
        graph, _ = linked(checkout, {JOBS: nightly(tasks, HERE)})
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders": Confidence.INFERRED}

    def test_one_from_the_workspace_is_relative_to_its_file_as_before(self, checkout):
        tasks = (
            "- task_key: build\n  dbt_task:\n    source: WORKSPACE\n    project_directory: ../dbt\n"
            "    commands: [dbt run --select orders]\n"
        )
        graph, scan = linked(checkout, {JOBS: nightly(tasks, HERE)})
        assert task(scan, "build")["notes"] == []
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders": Confidence.INFERRED}

    def test_its_variables_are_filled_in(self, checkout):
        text = nightly(
            "- task_key: build\n  dbt_task:\n    project_directory: ${var.folder}\n"
            "    commands: [dbt run --select orders]\n",
            HERE,
        )
        bundle = BUNDLE.replace("variables:\n", "variables:\n  folder:\n    default: dbt\n")
        graph, scan = linked(checkout, {JOBS: text, "databricks.yml": bundle})
        assert "filled in with the variable folder" in task(scan, "build")["notes"]
        assert runs(graph, f"{JOB}.build") == {f"{S}.orders": Confidence.INFERRED}

    @pytest.mark.parametrize(
        ("folder", "reason"),
        [
            (
                "../elsewhere",
                "project_directory ../elsewhere: it is outside the workspace, and is not read",
            ),
            (
                "/Workspace/shop/dbt",
                "project_directory /Workspace/shop/dbt: a path in a job's Git source is "
                "relative to the repository's root",
            ),
        ],
    )
    def test_a_path_it_cannot_read_is_an_unknown(self, checkout, folder, reason):
        text = nightly(
            f"- task_key: build\n  dbt_task:\n    project_directory: {folder}\n"
            "    commands: [dbt run]\n",
            HERE,
        )
        scan = read(checkout, {JOBS: text})
        assert reasons(task(scan, "build")) == [
            ("not_literal", reason, line_of(text, "project_directory"))
        ]

    def test_a_folder_not_known_here_is_an_unknown(self, checkout):
        text = nightly(
            "- task_key: build\n  dbt_task:\n    project_directory: ${var.nope}\n"
            "    commands: [dbt run]\n",
            HERE,
        )
        [(_, reason, line)] = reasons(task(read(checkout, {JOBS: text}), "build"))
        assert reason.startswith("project_directory ${var.nope}: ${var.nope}")
        assert line == line_of(text, "project_directory")


class TestOtherTasks:
    def test_a_sql_file(self, checkout):
        tasks = (
            "- task_key: report\n  sql_task:\n    warehouse_id: w\n"
            "    file: {path: src/report.sql, source: GIT}\n"
        )
        graph, scan = linked(checkout, {JOBS: nightly(RUN + tasks, HERE), "src/report.sql": REPORT})
        record = task(scan, "report")
        assert (record["unknowns"], record["notes"], record["code"]) == (
            [],
            [NOTE],
            "src/report.sql",
        )
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.orders")}

    def test_a_sql_file_that_is_not_there(self, checkout):
        text = nightly(
            "- task_key: report\n  sql_task:\n    warehouse_id: w\n"
            "    file: {path: src/gone.sql, source: GIT}\n",
            HERE,
        )
        assert reasons(task(read(checkout, {JOBS: text}), "report")) == [
            ("not_literal", "src/gone.sql is not in the workspace", line_of(text, "file:"))
        ]

    def test_a_notebook_named_without_its_extension(self, checkout):
        notebook = "-- Databricks notebook source\n" + REPORT
        tasks = "- task_key: report\n  notebook_task: {notebook_path: src/report}\n"
        files = {JOBS: nightly(RUN + tasks, HERE), "src/report.sql": notebook}
        graph, scan = linked(checkout, files)
        record = task(scan, "report")
        assert (record["unknowns"], record["code"]) == ([], "src/report.sql")
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.orders")}
        assert NOTE in graph.nodes[f"{JOB}.report"].properties["notes"]

    def test_a_python_notebook_is_read_from_the_checkout(self, checkout):
        text = nightly(
            RUN + "- task_key: report\n  notebook_task: {notebook_path: src/report}\n", HERE
        )
        notebook = "# Databricks notebook source\nx = spark.table('impact_shop.main.orders')\n"
        scan = read(checkout, {JOBS: text, "src/report.py": notebook})
        record = task(scan, "report")
        assert reasons(record) == [] and record["code"] == "src/report.py"
        assert [r["table"] for r in record["python"]["reads"]] == [
            ["impact_shop", "main", "orders"]
        ]

    def test_a_notebook_named_with_its_extension(self, checkout):
        notebook = "-- Databricks notebook source\n" + REPORT
        tasks = "- task_key: report\n  notebook_task: {notebook_path: src/report.sql}\n"
        graph, scan = linked(
            checkout, {JOBS: nightly(RUN + tasks, HERE), "src/report.sql": notebook}
        )
        assert task(scan, "report")["code"] == "src/report.sql"
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.orders")}

    @pytest.mark.parametrize(
        ("spec", "what"),
        [
            (
                "sql_task: {warehouse_id: w, file: {path: ../x.sql, source: GIT}}",
                "the SQL file's path",
            ),
            ("notebook_task: {notebook_path: ../x}", "notebook_path"),
        ],
    )
    def test_one_outside_the_workspace(self, checkout, spec, what):
        text = nightly(f"- task_key: report\n  {spec}\n", HERE)
        [(category, reason, _)] = reasons(task(read(checkout, {JOBS: text}), "report"))
        assert category == "not_literal"
        assert reason.endswith(": it is outside the workspace, and is not read")
        assert reason.startswith(what)

    def test_a_loops_notebook_that_names_dbt_is_searched_here(self, checkout):
        tasks = (
            "- task_key: each\n  for_each_task:\n    inputs: '{{job.parameters.ids}}'\n"
            "    task: {task_key: one, notebook_task: {notebook_path: src/run}}\n"
        )
        files = {
            JOBS: nightly(tasks, HERE),
            "src/run.py": "# Databricks notebook source\nimport os\nos.system('dbt run')\n",
        }
        record = task(read(checkout, files), "each")
        assert record["dbt"] is True
        assert record["notes"] == [NOTE]

    def test_a_notebook_that_is_not_there(self, checkout):
        text = nightly("- task_key: report\n  notebook_task: {notebook_path: src/gone}\n", HERE)
        assert reasons(task(read(checkout, {JOBS: text}), "report")) == [
            (
                "not_literal",
                "the notebook src/gone is not in the workspace",
                line_of(text, "src/gone"),
            )
        ]

    def test_a_notebook_that_is_named_nowhere(self, checkout):
        text = nightly("- task_key: report\n  notebook_task: {source: GIT}\n", HERE)
        assert reasons(task(read(checkout, {JOBS: text}), "report")) == [
            ("not_literal", "it names no notebook", line_of(text, "notebook_task"))
        ]

    def test_a_python_file_that_names_dbt_is_searched_here(self, checkout):
        tasks = "- task_key: load\n  spark_python_task: {python_file: src/load.py}\n"
        files = {
            JOBS: nightly(tasks, HERE),
            "src/load.py": "import subprocess\nsubprocess.run(['dbt', 'run'])\n",
        }
        scan = read(checkout, files)
        record = task(scan, "load")
        assert record["notes"] == [NOTE]
        assert [r[1] for r in reasons(record)] == [
            "the file src/load.py names dbt, and how its Python runs dbt is not read"
        ]


class TestWhatTheJobChecksOut:
    @pytest.mark.parametrize(
        ("ref", "said"),
        [
            ("git_tag: v1.2", "the tag v1.2"),
            ("git_commit: 0a1b2c3", "the commit 0a1b2c3"),
            ("git_branch: '${var.branch}'", "a branch not known here"),
            ("git_provider: gitHub", "a branch, tag or commit not known here"),
        ],
    )
    def test_the_note_names_it(self, checkout, ref, said):
        job = f"git_source: {{git_url: 'https://github.com/acme/shop', {ref}}}\n"
        scan = read(checkout, {JOBS: nightly(RUN, job)})
        [note] = task(scan, "build")["notes"]
        assert f"the job checks out {said} when it runs" in note

    def test_each_job_of_the_bundle_is_compared(self, checkout):
        text = (
            nightly(RUN, HERE)
            + "    weekly:\n      "
            + ELSEWHERE
            + (
                "      tasks:\n        - task_key: build\n"
                "          dbt_task: {project_directory: dbt, commands: [dbt run]}\n"
            )
        )
        scan = read(checkout, {JOBS: text})
        assert task(scan, "build")["notes"] == [NOTE]
        assert [r[0] for r in reasons(task(scan, "build", "weekly"))] == ["remote_manifest"]

    def test_a_password_in_either_url_is_never_shown(self, checkout):
        (checkout / ".git" / "config").write_text(
            '[remote "origin"]\n\turl = https://ci:s3cret-config@github.com/acme/shop.git\n',
            encoding="utf-8",
        )
        url = "https://me:s3cret-job@github.com/acme/shop.git"
        job = f"git_source: {{git_url: '{url}', git_branch: dev}}\n"
        graph, scan = linked(checkout, {JOBS: nightly(RUN, job)})
        [note] = task(scan, "build")["notes"]
        assert "a checkout of https://github.com/acme/shop.git:" in note
        dumped = json.dumps(scan) + json.dumps(graph.nodes[f"{JOB}.build"].properties)
        assert "s3cret" not in dumped


class TestWhenItIsNotThisRepository:
    def test_another_repository_is_read_as_before(self, checkout):
        text = nightly(RUN, ELSEWHERE)
        scan = read(checkout, {JOBS: text})
        record = task(scan, "build")
        assert reasons(record) == [
            (
                "remote_manifest",
                "the dbt project is checked out from the job's Git source when the job runs",
                line_of(text, "dbt_task"),
            )
        ]
        assert record["notes"] == []

    def test_a_url_not_known_here(self, checkout):
        job = "git_source: {git_url: '${var.git_url}', git_branch: dev}\n"
        scan = read(checkout, {JOBS: nightly(RUN, job)})
        assert [r[0] for r in reasons(task(scan, "build"))] == ["remote_manifest"]

    def test_a_workspace_that_is_no_checkout(self, repo):
        scan = read(repo, {JOBS: nightly(RUN, HERE)})
        assert [r[0] for r in reasons(task(scan, "build"))] == ["remote_manifest"]

    def test_a_checkout_whose_git_folder_is_elsewhere(self, repo):
        (repo / ".git").write_text("gitdir: ../main/.git/worktrees/repo\n", encoding="utf-8")
        scan = read(repo, {JOBS: nightly(RUN, HERE)})
        assert [r[0] for r in reasons(task(scan, "build"))] == ["remote_manifest"]


class TestFindingTheCheckout:
    def test_at_the_bundles_folder_or_above_it(self, tmp_path):
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "config").write_text(CONFIG, encoding="utf-8")
        (tmp_path / "a" / "b").mkdir(parents=True)
        found = find_checkout(str(tmp_path), "a/b")
        assert found is not None and found.root == "."
        assert found.remotes == frozenset({("github.com", "acme/shop")})

    def test_the_nearest_one(self, tmp_path):
        for folder in (tmp_path, tmp_path / "sub"):
            (folder / ".git").mkdir(parents=True)
            (folder / ".git" / "config").write_text(CONFIG, encoding="utf-8")
        found = find_checkout(str(tmp_path), "sub")
        assert found is not None and found.root == "sub"

    def test_not_above_the_workspace(self, tmp_path):
        (tmp_path / ".git").mkdir()
        (tmp_path / ".git" / "config").write_text(CONFIG, encoding="utf-8")
        (tmp_path / "space").mkdir()
        assert find_checkout(str(tmp_path / "space"), ".") is None

    def test_not_one_whose_config_cannot_be_read(self, tmp_path, monkeypatch):
        (tmp_path / ".git").mkdir()
        assert find_checkout(str(tmp_path), ".") is None
        monkeypatch.setattr(git_source, "CONFIG_CAP", 10)
        (tmp_path / ".git" / "config").write_text(CONFIG, encoding="utf-8")
        assert find_checkout(str(tmp_path), ".") is None

    @pytest.mark.skipif(os.name == "nt", reason="symlinks need privileges on Windows")
    def test_not_one_whose_config_is_outside_the_workspace(self, tmp_path):
        (tmp_path / "config").write_text(CONFIG, encoding="utf-8")
        (tmp_path / "space" / ".git").mkdir(parents=True)
        (tmp_path / "space" / ".git" / "config").symlink_to(tmp_path / "config")
        assert find_checkout(str(tmp_path / "space"), ".") is None


class TestTheConfig:
    def test_its_remotes_urls(self):
        text = (
            "# a comment\n"
            '[remote "origin"]\n'
            "\turl = https://github.com/acme/shop.git ; and another\n"
            '\tpushUrl = "git@github.com:acme/shop.git"\n'
            "[remote.old]\n"
            "\turl = ssh://git@example.com:2222/acme/old\n"
            '[submodule "lib"]\n'
            "\turl = https://github.com/acme/lib\n"
            '[url "git@github.com:"]\n'
            "\tinsteadOf = https://github.com/\n"
            '[remote "bare"]\n'
            "\turl\n"
        )
        assert remote_urls(text) == [
            "https://github.com/acme/shop.git",
            "git@github.com:acme/shop.git",
            "ssh://git@example.com:2222/acme/old",
        ]

    def test_a_quoted_value_with_an_escape(self):
        assert remote_urls('[remote "o"]\n\turl = "https://example.com/a\\"b" # note\n') == [
            'https://example.com/a"b'
        ]

    def test_a_key_on_the_sections_line(self):
        assert remote_urls('[remote "o"] url = https://example.com/a/b\n') == [
            "https://example.com/a/b"
        ]

    @pytest.mark.parametrize(
        ("url", "found"),
        [
            ("https://github.com/Acme/Shop.git", ("github.com", "acme/shop")),
            ("https://user:token@GitHub.com:443/acme/shop/", ("github.com", "acme/shop")),
            ("ssh://git@github.com/acme/shop.git", ("github.com", "acme/shop")),
            ("git://github.com/acme/shop", ("github.com", "acme/shop")),
            ("git@github.com:acme/shop.git", ("github.com", "acme/shop")),
            ("github.com:acme/shop", ("github.com", "acme/shop")),
            ("https://dev.azure.com/org/proj/_git/repo", ("dev.azure.com", "org/proj/_git/repo")),
            ("/srv/git/shop.git", None),
            ("../shop", None),
            ("file:///srv/git/shop.git", None),
            ("C:/repos/shop", None),
            ("https://github.com/", None),
            ("https://[nope/acme/shop", None),
        ],
    )
    def test_the_repository_a_url_names(self, url, found):
        assert repository(url) == found

    @pytest.mark.parametrize(
        ("url", "seen"),
        [
            ("https://me:pw@github.com/acme/shop.git", "https://github.com/acme/shop.git"),
            ("https://github.com/acme/shop", "https://github.com/acme/shop"),
            ("git@github.com:acme/shop.git", "github.com:acme/shop.git"),
            ("/srv/git/shop.git", "/srv/git/shop.git"),
            ("https://[nope/x", "(a URL that cannot be read)"),
        ],
    )
    def test_a_url_as_it_is_shown(self, url, seen):
        assert shown(url) == seen
