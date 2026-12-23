"""A path where the bundle's own files are copied to when it is deployed (LP-t8tc):
``${workspace.file_path}/dbt`` is the bundle's ``dbt`` folder. Each case is what the Databricks CLI
1.28.0 does with it."""

from __future__ import annotations

import json
import time

import pytest
from databricks_support import (
    BUNDLE,
    JOB,
    JOBS,
    PIPELINES,
    S,
    ingest,
    line_of,
    linked,
    nightly,
    out,
    pipeline,
    read,
    reasons,
    task,
    unknowns,
    write,
)

from lineagepilot_core.graph.model import Confidence, EdgeKind
from lineagepilot_core.readers.common.safe_io import Budget
from lineagepilot_core.readers.databricks.bundle import Bundle
from lineagepilot_core.readers.databricks.deployed import MAX_SYNC_PATHS
from lineagepilot_core.readers.databricks.resources import ResourceReader
from lineagepilot_core.readers.databricks.values import Value

ROOT = "${workspace.root_path}"
FILES = "${workspace.file_path}"
NOT_KNOWN = "the workspace's, known when the bundle is deployed"
NOT_COPIED = "the bundle's sync.paths does not copy it to the workspace"


def build(directory: str) -> str:
    """The job of one ``dbt_task`` whose project is in ``directory``."""
    return nightly(
        f"- task_key: build\n  dbt_task:\n    project_directory: '{directory}'\n"
        "    commands: [dbt run --select orders]\n"
    )


def why(directory: str, reason: str, reference: str = "") -> list[tuple[str, str, int]]:
    """The one unknown of ``build(directory)``."""
    said = f"{reference} {reason}" if reference else reason
    line = line_of(build(directory), "project_directory")
    return [("not_literal", f"project_directory {directory}: {said}", line)]


def links_to_orders(repo, directory: str) -> bool:
    """Whether ``build(directory)`` is known to run the project's model. A folder that is not there
    may still be matched to the project by its name, as a guess, which does not count here."""
    graph, scan = linked(repo, {JOBS: build(directory)})
    if task(scan, "build")["unknowns"]:
        assert unknowns(graph)
        return False
    edges = out(graph, f"{JOB}.build")
    assert set(edges) == {(EdgeKind.ORCHESTRATES, f"{S}.orders")}
    return all(edge.confidence is Confidence.INFERRED for edge in edges.values())


class TestTheBundlesOwnFolder:
    @pytest.mark.parametrize(
        "directory",
        [
            f"{FILES}/dbt",
            f"{FILES}/dbt/",
            f"{FILES}//dbt/.",
            f"{ROOT}/files/dbt",
            f"{ROOT}/files/dbt/",
            f"{ROOT}/state/../files/dbt",
            # The CLI drops /Workspace before either
            f"/Workspace{FILES}/dbt",
            f"/Workspace/{ROOT}/files/dbt",
        ],
    )
    def test_is_where_it_is_copied_to(self, repo, directory):
        graph, scan = linked(repo, {JOBS: build(directory)})
        record = task(scan, "build")
        [run] = record["runs"]
        assert (run["project_path"], run["status"]) == ("dbt", "resolved")
        assert record["unknowns"] == [] and unknowns(graph) == []
        edge = graph.edge(EdgeKind.ORCHESTRATES, f"{JOB}.build", f"{S}.orders")
        # As sure as the same path written ../dbt
        written = linked(repo, {JOBS: build("../dbt")})[0]
        same = written.edge(EdgeKind.ORCHESTRATES, f"{JOB}.build", f"{S}.orders")
        assert edge.confidence is same.confidence is Confidence.INFERRED

    def test_the_folder_itself(self, repo):
        """The whole bundle, as the two repositories of the held-out corpus have it."""
        (repo / "dbt" / "resources").mkdir()
        write(repo / "dbt", {"databricks.yml": BUNDLE, JOBS: build(f"{FILES}/")})
        (repo / "databricks.yml").unlink()
        scan = read(repo)
        assert [r["project_path"] for r in task(scan, "build")["runs"]] == ["dbt"]
        scan = read(repo, {f"dbt/{JOBS}": build(f"{ROOT}/files/")})
        assert [r["project_path"] for r in task(scan, "build")["runs"]] == ["dbt"]

    def test_a_variable_that_names_it(self, repo):
        write(repo, {"databricks.yml": f"{BUNDLE}".replace("impact_shop", f"{FILES}/dbt")})
        assert links_to_orders(repo, "${var.catalog}")
        scan = read(repo)
        assert task(scan, "build")["notes"] == ["filled in with the variable catalog"]

    def test_a_path_with_a_variable_in_it(self, repo):
        write(repo, {"databricks.yml": BUNDLE.replace("impact_shop", "dbt")})
        assert links_to_orders(repo, FILES + "/${var.catalog}")

    @pytest.mark.parametrize("folder", ["dbt", "gone", "gone/dbt", "../dbt"])
    def test_it_is_read_as_the_relative_path_is(self, repo, folder):
        """Also when no project is there, which another may be taken for, as a guess."""
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{paths: [..]}}\n"})
        here = f"{FILES}/{repo.name}/{folder}"
        records = [task(read(repo, {JOBS: build(d)}), "build") for d in (here, f"../{folder}")]
        assert records[0] == records[1]


class TestWhatStaysUnknown:
    @pytest.mark.parametrize(
        ("directory", "reference"),
        [
            # Above the bundle's files, or beside them
            (f"{FILES}/..", FILES),
            (f"{FILES}/../state/dbt", FILES),
            (f"{FILES}dbt", FILES),
            (ROOT, ROOT),
            (f"{ROOT}/dbt", ROOT),
            (f"{ROOT}/filesystem/dbt", ROOT),
            (f"{ROOT}/files/../dbt", ROOT),
            ("${workspace.artifact_path}/dbt", "${workspace.artifact_path}"),
            ("/Shared/${workspace.file_path}/dbt", FILES),
        ],
    )
    def test_any_other_folder_of_the_workspace(self, repo, directory, reference):
        record = task(read(repo, {JOBS: build(directory)}), "build")
        assert reasons(record) == why(directory, NOT_KNOWN, reference)
        assert record["runs"] == []

    def test_a_reference_in_the_rest_of_it(self, repo):
        """The unknown names what is not known, not the folder, which is."""
        directory = FILES + "/${var.nope}"
        record = task(read(repo, {JOBS: build(directory)}), "build")
        assert reasons(record) == why(directory, "no variable 'nope' is defined", "${var.nope}")

    def test_one_that_is_escaped(self, repo):
        """``$${...}`` is no reference: Databricks gets the text as it is."""
        [run] = task(read(repo, {JOBS: build(f"${FILES}/dbt")}), "build")["runs"]
        assert f"the working directory resources/{FILES}/dbt" in run["notes"][0]
        assert run["confidence"] == "heuristic"


class TestWhereTheFilesGo:
    """``workspace.file_path``, ``workspace.root_path`` and ``workspace.sync_mode``."""

    @pytest.mark.parametrize("by", ["bundle", "target"])
    @pytest.mark.parametrize(
        ("setting", "files", "root"),
        [
            # The files go where file_path says, so it still names them; root_path/files does not
            ("file_path: /Shared/shop", True, False),
            (f"file_path: {ROOT}/src", True, False),
            (f"file_path: {ROOT}/files/", True, True),
            (f"file_path: /Workspace/{ROOT}/files", True, True),
            ("file_path: ''", True, True),
            ("file_path: [a]", True, False),
            # Wherever root_path is, the files are in its folder files
            ("root_path: /Shared/shop", True, True),
            ("root_path: /Workspace/Users/${workspace.current_user.userName}/b", True, True),
            ("sync_mode: immutable", True, False),
            ("sync_mode: overwrite", True, True),
            # Only where the bundle is deployed from the workspace, which this is not
            ("sync_mode: in-place", True, True),
        ],
    )
    def test_set_elsewhere(self, repo, setting, files, root, by):
        at = "workspace:\n  " if by == "bundle" else "    workspace:\n      "
        write(repo, {"databricks.yml": f"{BUNDLE}{at}{setting}\n"})
        assert links_to_orders(repo, f"{FILES}/dbt") is files
        assert links_to_orders(repo, f"{ROOT}/files/dbt") is root

    def test_the_old_name_of_an_immutable_one(self, repo):
        old = f"{BUNDLE}experimental:\n  immutable_folder: true\n"
        write(repo, {"databricks.yml": old})
        assert links_to_orders(repo, f"{FILES}/dbt")
        assert not links_to_orders(repo, f"{ROOT}/files/dbt")
        # The new name wins
        write(repo, {"databricks.yml": f"{old}workspace:\n  sync_mode: overwrite\n"})
        assert links_to_orders(repo, f"{ROOT}/files/dbt")

    def test_a_folder_named_in_the_same_words(self, repo):
        write(repo, {"databricks.yml": f"{BUNDLE}workspace:\n  file_path: /Shared/shop/\n"})
        assert links_to_orders(repo, "/Shared/shop/dbt")
        write(repo, {"databricks.yml": f"{BUNDLE}workspace:\n  file_path: {ROOT}/src\n"})
        assert links_to_orders(repo, f"{ROOT}/src/dbt")


class TestWhatIsCopied:
    """``sync.paths``: the folder copied is the one that holds them all."""

    @pytest.mark.parametrize(
        ("sync", "found"),
        [
            ("exclude: [target/**]", True),
            ("paths: [.]", True),
            ("paths: [dbt, src]", True),
            ("paths: [./dbt/models]", True),
            ("paths: [/dbt]", True),
            # Written as one path, which the CLI does not take
            ("paths: dbt", True),
            ("paths: [src]", False),
            ("paths: [dbt2]", False),
            ("paths: []", False),
            ("paths: null", False),
            # include: may copy it, and a reference is not filled in: what is copied is not known
            ("paths: [src], include: [dbt/**]", True),
            ("paths: ['${var.catalog}']", True),
            (f"paths: [{', '.join(['src'] * (MAX_SYNC_PATHS + 1))}]", True),
        ],
    )
    def test_a_path_that_is_not_copied_is_an_unknown(self, repo, sync, found):
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{{sync}}}\n"})
        assert links_to_orders(repo, f"{FILES}/dbt") is found
        if not found:
            record = task(read(repo), "build")
            assert reasons(record) == why(f"{FILES}/dbt", NOT_COPIED)
        # Written relative to the file, it is the bundle's, as before
        assert links_to_orders(repo, "../dbt")

    @pytest.mark.parametrize(
        ("paths", "directory"),
        [
            ("[../dbt]", "dbt"),
            ("[., ../dbt]", "dbt"),
            ("[..]", "dbt"),
            ("[../../repo]", "repo/dbt"),
            # The bundle's own folder, deploy, which has no dbt
            ("[.]", "deploy/dbt"),
        ],
    )
    def test_a_path_above_the_bundle(self, repo, paths, directory):
        """The folder copied is then above the bundle's, and a path is from there."""
        (repo / "databricks.yml").unlink()
        deployed = directory.removeprefix("deploy/")
        write(repo, {"deploy/databricks.yml": f"{BUNDLE}sync: {{paths: {paths}}}\n"})
        write(repo, {f"deploy/{JOBS}": build(f"{FILES}/{deployed}")})
        [run] = task(read(repo), "build")["runs"]
        here = directory.removeprefix("repo/")
        assert run["notes"][0].startswith(f"project taken from the working directory {here}")
        assert run["confidence"] == ("inferred" if here == "dbt" else "heuristic")

    def test_a_path_above_the_workspace(self, repo):
        """The bundle's folder is then named by its own name in the path."""
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{paths: [..]}}\n"})
        assert links_to_orders(repo, f"{FILES}/{repo.name}/dbt")
        assert not links_to_orders(repo, f"{FILES}/dbt")

    def test_a_path_is_relative_to_the_file_that_wrote_it(self, repo):
        sync = "sync: {paths: [%s]}\n"
        write(repo, {"databricks.yml": BUNDLE, "resources/sync.yml": sync % "../dbt"})
        assert links_to_orders(repo, f"{FILES}/dbt")
        write(repo, {"resources/sync.yml": sync % "dbt"})
        assert not links_to_orders(repo, f"{FILES}/dbt")

    def test_a_target_adds_to_the_bundles_paths(self, repo):
        bundle = f"{BUNDLE}    sync: {{paths: [dbt]}}\nsync: {{paths: [src]}}\n"
        write(repo, {"databricks.yml": bundle})
        assert links_to_orders(repo, f"{FILES}/dbt")


class TestWithNoTarget:
    """The CLI picks none of several targets when none is the default (D-o)."""

    TARGETS = "bundle: {name: shop}\ninclude: [resources/*.yml]\ntargets:\n"

    def test_what_the_targets_do_not_set_is_known(self, repo):
        write(repo, {"databricks.yml": f"{self.TARGETS}  a: {{workspace: {{host: x}}}}\n  b: {{}}"})
        assert links_to_orders(repo, f"{FILES}/dbt") and links_to_orders(repo, f"{ROOT}/files/dbt")

    @pytest.mark.parametrize(
        ("target", "setting", "files"),
        [
            ("{workspace: {file_path: /Shared/b}}", "workspace.file_path", True),
            ("{workspace: {sync_mode: immutable}}", "workspace.sync_mode", True),
            ("{sync: {paths: [..]}}", "sync.paths", False),
        ],
    )
    def test_what_they_set_is_an_unknown_that_names_them(self, repo, target, setting, files):
        write(repo, {"databricks.yml": f"{self.TARGETS}  a: {{}}\n  b: {target}\n  c: {target}\n"})
        reason = (
            f"the bundle's {setting} is set by the targets b, c, and the Databricks CLI picks "
            "none of them: none of its targets (a, b, c) is marked default: true"
        )
        assert links_to_orders(repo, f"{FILES}/dbt") is files
        if not files:
            assert reasons(task(read(repo), "build")) == why(f"{FILES}/dbt", reason)
        record = task(read(repo, {JOBS: build(f"{ROOT}/files/dbt")}), "build")
        assert reasons(record) == why(f"{ROOT}/files/dbt", reason)


SQL_TEXT = "SELECT * FROM impact_shop.main.orders"


class TestOtherPaths:
    def test_a_sql_file(self, repo):
        text = nightly(
            f"- task_key: report\n  sql_task: {{file: {{path: '{FILES}/src/report.sql'}}}}\n"
        )
        graph, scan = linked(repo, {JOBS: text, "src/report.sql": SQL_TEXT})
        assert task(scan, "report")["code"] == "src/report.sql"
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.orders")}
        assert "src/report.sql" in scan["hashes"]

    @pytest.mark.parametrize("name", ["report", "report.sql"])
    def test_a_sql_notebook(self, repo, name):
        """It has no extension in the workspace."""
        text = nightly(
            f"- task_key: report\n  notebook_task: {{notebook_path: '{FILES}/src/{name}'}}\n"
        )
        files = {JOBS: text, "src/report.sql": f"-- Databricks notebook source\n{SQL_TEXT}"}
        graph, scan = linked(repo, files)
        assert task(scan, "report")["code"] == "src/report.sql"
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.orders")}

    def test_a_notebook_that_is_copied_by_name(self, repo):
        """``sync.paths`` may name the file, with its extension."""
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{paths: [src/report.sql]}}\n"})
        text = nightly(f"- task_key: r\n  notebook_task: {{notebook_path: '{FILES}/src/report'}}\n")
        files = {JOBS: text, "src/report.sql": SQL_TEXT, "src/reports.sql": SQL_TEXT}
        assert task(read(repo, files), "r")["code"] == "src/report.sql"

    def test_a_notebook_that_is_not_there(self, repo):
        text = nightly(f"- task_key: r\n  notebook_task: {{notebook_path: '{FILES}/src/gone'}}\n")
        [(category, reason, _)] = reasons(task(read(repo, {JOBS: text}), "r"))
        assert (category, reason) == (
            "not_literal",
            "the notebook src/gone is not in the workspace",
        )

    def test_a_python_notebook_that_names_dbt(self, repo):
        text = nightly(f"- task_key: r\n  notebook_task: {{notebook_path: '{FILES}/src/run'}}\n")
        source = "# Databricks notebook source\nimport subprocess\nsubprocess.run(['dbt', 'run'])\n"
        record = task(read(repo, {JOBS: text, "src/run.py": source}), "r")
        assert (record["dbt"], record["code"]) == (True, "src/run.py")

    def test_a_python_file_that_names_dbt(self, repo):
        """Only its code does: what the task is given says nothing of it."""
        text = nightly(
            f"- task_key: r\n  spark_python_task:\n    python_file: {FILES}/src/run.py\n"
        )
        files = {JOBS: text, "src/run.py": "from subprocess import run\nrun(['dbt', 'build'])\n"}
        record = task(read(repo, files), "r")
        [(category, reason, line)] = reasons(record)
        assert (category, line) == ("python_dbt_call", line_of(text, "python_file"))
        assert reason.startswith("the file src/run.py names dbt")

    @pytest.mark.parametrize(
        ("library", "found"),
        [
            (f"file: {{path: '{FILES}/src/a.sql'}}", ["a"]),
            (f"notebook: {{path: '{ROOT}/files/src/a'}}", ["a"]),
            (f"glob: {{include: '{FILES}/src/**'}}", ["a", "b"]),
            (f"glob: {{include: '{FILES}/src/b'}}", ["b"]),
        ],
    )
    def test_a_pipelines_source(self, repo, library, found):
        write(repo, {f"src/{n}.sql": f"CREATE MATERIALIZED VIEW {n} AS SELECT 1;" for n in "ab"})
        record = pipeline(read(repo, {PIPELINES: ingest(library)}))
        assert [d["key"] for d in record["datasets"]] == found and record["unknowns"] == []

    def test_a_pattern_the_cli_does_not_expand(self, repo):
        """It expands a file's only when that is a path relative to the bundle's files."""
        text = ingest(f"file: {{path: '{FILES}/src/*.sql'}}")
        files = {PIPELINES: text, "src/a.sql": "CREATE MATERIALIZED VIEW a AS SELECT 1;"}
        record = pipeline(read(repo, files))
        assert record["datasets"] == []
        assert reasons(record) == [
            (
                "not_literal",
                f"the pipeline's file {FILES}/src/*.sql: the Databricks CLI expands a pattern only "
                "in a path relative to the bundle's files",
                line_of(text, "file:"),
            )
        ]

    def test_a_folder_copied_only_in_part(self, repo):
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{paths: [src/one]}}\n"})
        files = {
            PIPELINES: ingest(f"glob: {{include: '{FILES}/src/**'}}"),
            "src/one/a.sql": "CREATE MATERIALIZED VIEW a AS SELECT 1;",
        }
        assert [d["key"] for d in pipeline(read(repo, files))["datasets"]] == ["a"]


def command(text: str, directory: str = "src") -> str:
    """The job of one ``dbt_task`` in ``directory``, which holds no project, that runs ``text``."""
    return nightly(
        f"- task_key: build\n  dbt_task:\n    project_directory: ../{directory}\n"
        f"    commands: [{json.dumps(text)}]\n"
    )


def run_of(repo, text: str, directory: str = "src") -> dict:
    """What the one command of ``command(text)`` runs."""
    [run] = task(read(repo, {JOBS: command(text, directory)}), "build")["runs"]
    assert run["command"] == text  # as it is written, its references in it
    return run


class TestACommandsFlags:
    """``--project-dir`` and ``--profiles-dir``, in a ``dbt_task``'s command (LP-ve9j)."""

    @pytest.mark.parametrize(
        "flag",
        [
            f"--project-dir {FILES}/dbt",
            f"--project-dir={FILES}/dbt",
            f"--project-dir '{FILES}/dbt/'",
            f"--project-dir {ROOT}/files/dbt",
            f"--project-dir /Workspace/{FILES}/dbt",
            f"--project-dir {FILES}/dbt --profiles-dir {FILES}/dbt",
            f"--project-dir {FILES}/dbt --profiles-dir={FILES}",
        ],
    )
    def test_the_projects_folder(self, repo, flag):
        text = f"dbt run --select orders {flag}"
        graph, scan = linked(repo, {JOBS: command(text)})
        [run] = task(scan, "build")["runs"]
        assert (run["project_path"], run["status"], run["notes"]) == ("dbt", "resolved", [])
        assert run["command"] == text and unknowns(graph) == []
        # As sure as the same folder written relative to the task's own
        edge = graph.edge(EdgeKind.ORCHESTRATES, f"{JOB}.build", f"{S}.orders")
        assert edge.confidence is Confidence.INFERRED
        assert run_of(repo, "dbt run -s orders --project-dir ../dbt", "dbt")["notes"] == []

    @pytest.mark.parametrize("directory", [None, "", "/Shared/shop"])
    def test_wherever_the_task_starts(self, repo, directory):
        at = "" if directory is None else f"    project_directory: '{directory}'\n"
        text = nightly(
            f"- task_key: build\n  dbt_task:\n{at}"
            f"    commands: ['dbt run --select orders --project-dir {FILES}/dbt']\n"
        )
        [run] = task(read(repo, {JOBS: text}), "build")["runs"]
        assert (run["status"], run["project_path"], run["confidence"]) == (
            "resolved",
            "dbt",
            "inferred",
        )

    def test_another_project_of_the_workspace_is_its_own_servers(self, repo):
        write(repo, {"other/dbt_project.yml": "name: other\n"})
        text = f"dbt run --project-dir {FILES}/other"
        record = task(read(repo, {JOBS: command(text, "dbt")}), "build")
        assert (record["runs"], record["unknowns"], record["dbt"]) == ([], [], False)

    @pytest.mark.parametrize("folder", ["gone", "gone/dbt"])
    def test_a_folder_that_is_no_project(self, repo, folder):
        """It is read as the same path written relative is."""
        here, there = (
            run_of(repo, f"dbt run -s orders --project-dir {start}/{folder}", "dbt")
            for start in (FILES, "..")
        )
        assert here["status"] == ("unknown" if folder == "gone" else "resolved")
        for key in ("status", "confidence", "categories", "resolved_nodes"):
            assert here[key] == there[key]

    def test_variables_in_it(self, repo):
        write(repo, {"databricks.yml": BUNDLE.replace("impact_shop", f"{FILES}/dbt")})
        text = "dbt run --select orders --project-dir ${var.catalog}"
        record = task(read(repo, {JOBS: command(text)}), "build")
        assert (record["runs"][0]["project_path"], record["runs"][0]["status"]) == (
            "dbt",
            "resolved",
        )
        assert record["notes"] == ["filled in with the variable catalog"]

    @pytest.mark.parametrize(
        ("folder", "reason"),
        [
            # The bundle's folder, and a part of the path that is not known: named, with why
            (
                FILES + "/${var.nope}",
                "--project-dir {}: ${{var.nope}} no variable 'nope' is defined",
            ),
            # Known only when the job runs
            (f"{FILES}/$FOLDER/dbt", "Databricks bundle reference in --project-dir: {}"),
            (FILES + "/${FOLDER}/dbt", "Databricks bundle reference in --project-dir: {}"),
            (FILES + "/{{job.id}}/dbt", "Databricks bundle reference in --project-dir: {}"),
            ("{{job.id}}/dbt", "Databricks dynamic value reference in --project-dir: {}"),
            # No folder of the bundle's
            (f"{FILES}/../dbt", "Databricks bundle reference in --project-dir: {}"),
            (f"{ROOT}/dbt", "Databricks bundle reference in --project-dir: {}"),
            (f"/Shared/{FILES}/dbt", "Databricks bundle reference in --project-dir: {}"),
        ],
    )
    def test_what_stays_unknown(self, repo, folder, reason):
        # The task's own folder is the project, which the flag is in place of
        run = run_of(repo, f"dbt run --select orders --project-dir {folder}", "dbt")
        assert (run["status"], run["reason"]) == ("unknown", reason.format(folder))
        assert run["resolved_nodes"] is None

    def test_one_that_is_escaped(self, repo):
        text = command(f"dbt run --select orders --project-dir ${FILES}/dbt", "dbt")
        [run] = task(read(repo, {JOBS: text}), "build")["runs"]
        assert run["reason"] == f"Databricks bundle reference in --project-dir: {FILES}/dbt"

    def test_a_folder_that_is_not_copied(self, repo):
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{paths: [src]}}\n"})
        run = run_of(repo, f"dbt run --select orders --project-dir {FILES}/dbt", "dbt")
        assert (run["reason"], run["category"]) == (
            f"--project-dir {FILES}/dbt: {NOT_COPIED}",
            "not_literal",
        )

    def test_where_the_files_go_is_followed(self, repo):
        write(repo, {"databricks.yml": f"{BUNDLE}workspace:\n  file_path: /Shared/shop\n"})
        text = "dbt run --select orders --project-dir {}/dbt"
        assert run_of(repo, text.format(FILES))["status"] == "resolved"
        assert run_of(repo, text.format(f"{ROOT}/files"))["status"] == "unknown"

    @pytest.mark.parametrize(
        ("flags", "name"),
        [
            (f"--profiles-dir {ROOT}/profiles", "--profiles-dir"),
            (f"--profiles-dir={FILES}/../profiles", "--profiles-dir"),
            ("--profiles-dir " + FILES + "/${var.nope}", "--profiles-dir"),
            ("--profiles-dir {{job.parameters.profiles}}", "--profiles-dir"),
            ("--target ${var.nope}", "--target"),
            ("-t {{job.parameters.target}}", "--target"),
        ],
    )
    def test_one_that_decides_nothing_about_the_nodes(self, repo, flags, name):
        """The nodes are known, and a note says what is not."""
        run = run_of(repo, f"dbt run --select orders {flags}", "dbt")
        assert (run["status"], run["resolved_nodes"]) == ("resolved", [f"{S}.orders"])
        assert run["notes"][0] == f"{name} is known only when the job runs"
        assert (run["confidence"], run["unknown_reasons"]) == ("heuristic", [])

    def test_it_hides_no_other_unknown(self, repo):
        text = f"dbt run --select ${{var.nope}} --profiles-dir {ROOT} --target ${{var.nope}}"
        run = run_of(repo, text, "dbt")
        assert run["unknown_reasons"] == ["Databricks bundle reference in --select: ${var.nope}"]

    def test_each_command_has_its_own(self, repo):
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{paths: [dbt]}}\n"})
        text = (
            f"dbt run -s orders --project-dir {FILES}/dbt && "
            f"dbt run -s orders --project-dir {FILES}/other && dbt run -s orders"
        )
        runs = task(read(repo, {JOBS: command(text, "dbt")}), "build")["runs"]
        assert [run["status"] for run in runs] == ["resolved", "unknown", "resolved"]
        assert runs[1]["reason"] == f"--project-dir {FILES}/other: {NOT_COPIED}"

    def test_a_retry_after_the_same_project_ran(self, repo):
        """Its nodes are the earlier command's, whichever way each names the project."""
        text = f"dbt run -s orders && dbt retry --project-dir {FILES}/dbt"
        runs = task(read(repo, {JOBS: command(text, "dbt")}), "build")["runs"]
        assert [run["status"] for run in runs] == ["resolved", "resolved"]

    def test_many_of_them_take_time_in_proportion(self, repo):
        text = ";".join(f"dbt run --project-dir {FILES}/${{var.x{i}}}" for i in range(1500))
        started = time.perf_counter()
        runs = task(read(repo, {JOBS: command(text)}), "build")["runs"]
        assert len(runs) == 1500 and {run["status"] for run in runs} == {"unknown"}
        assert time.perf_counter() - started < 10


class TestContainment:
    """A workspace chooses every path, so none may lead the reader out of it."""

    def test_a_file_above_the_workspace_is_not_read(self, repo):
        (repo.parent / "secret.sql").write_text(SQL_TEXT, encoding="utf-8")
        write(repo, {"databricks.yml": f"{BUNDLE}sync: {{paths: [..]}}\n"})
        text = nightly(
            f"- task_key: a\n  sql_task: {{file: {{path: '{FILES}/secret.sql'}}}}\n"
            f"- task_key: b\n  notebook_task: {{notebook_path: '{FILES}/secret'}}\n"
        )
        scan = read(repo, {JOBS: text})
        [(_, reason, _)] = reasons(task(scan, "a"))
        assert reason == "../secret.sql is outside the workspace, and is not read"
        [(_, reason, _)] = reasons(task(scan, "b"))
        assert reason == "the notebook ../secret is not in the workspace"
        assert not any("secret" in name for name in scan["hashes"])

    @pytest.mark.parametrize("part", ["D:/secret", "D:", "\\0", "..\\\\..\\\\x", "a" * 5000])
    def test_a_path_no_machine_has(self, repo, part):
        """Each is said to be unknown, or not there: the read goes on."""
        write(repo, {"databricks.yml": f'{BUNDLE}sync: {{paths: [., "{part}", "../{part}"]}}\n'})
        text = nightly(
            f'- task_key: a\n  sql_task: {{file: {{path: "{FILES}/{part}"}}}}\n'
            f'- task_key: b\n  notebook_task: {{notebook_path: "{FILES}/{part}"}}\n'
            f'- task_key: c\n  dbt_task:\n    project_directory: "{FILES}/{part}"\n'
            "    commands: [dbt run]\n"
        )
        scan = read(repo, {JOBS: text})
        assert task(scan, "a")["unknowns"] and task(scan, "b")["unknowns"]
        assert task(scan, "c")["runs"] or task(scan, "c")["unknowns"]

    def test_a_bundle_that_was_not_read_names_nothing(self, tmp_path):
        bundle = Bundle(folder=".", file="databricks.yml")
        reader = ResourceReader(str(tmp_path), bundle, Budget(1), {})
        value = Value(f"{FILES}/dbt", "databricks.yml", 1)
        assert reader._path({"unknowns": [], "notes": []}, value, "it") == "dbt"
