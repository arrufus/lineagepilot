"""A script of the workspace that a step which names dbt runs (LP-669c): it is read, one level,
from where the step starts and with what ``env:`` sets, and its dbt commands are the step's."""

from __future__ import annotations

import pytest
from github_support import build, job, read, reasons, runs

CONTAINER = "container: acme/dbt:1.8\n"
HOME = "/__w/${{ github.event.repository.name }}/${{ github.event.repository.name }}"
BUILD = "#!/bin/bash\nset -e\ndbt build -s orders\n"


def scan(repo, steps: str, files: dict[str, str], at: str = ""):
    return read(repo, {".github/workflows/dbt.yml": build(steps, at), **files})


def plain(repo) -> str:
    """How sure the same command is, written in the step."""
    found = scan(repo, "- run: dbt build -s orders\n", {})
    [link] = job(found)["runs"]
    return link["confidence"]


def unread(found) -> list[str]:
    return [reason for category, reason, _ in reasons(job(found)) if category == "shell_script"]


class TestAScriptIsRead:
    @pytest.mark.parametrize(
        "command",
        [
            "./scripts/build.sh",
            "bash scripts/build.sh",
            "sh -e ./scripts/build.sh",
            "scripts/build.sh",
        ],
    )
    def test_its_dbt_commands_are_the_steps(self, repo, command):
        found = scan(repo, f"- run: {command}\n", {"dbt/scripts/build.sh": BUILD})
        assert runs(found) == [["orders"]]
        [link] = job(found)["runs"]
        assert "run by dbt/scripts/build.sh" in link["notes"]
        assert link["confidence"] == plain(repo)
        assert unread(found) == []

    def test_from_where_the_step_starts(self, repo):
        script = "#!/bin/sh\ncd ../dbt\ndbt build -s orders\n"
        found = scan(
            repo,
            "- run: ./ci/run_dbt.sh\n",
            {"ci/run_dbt.sh": script},
            "defaults: {run: {working-directory: .}}\n",
        )
        assert runs(found) == [["orders"]]

    def test_a_script_with_no_line_naming_its_shell(self, repo):
        found = scan(repo, "- run: ./run_dbt.sh\n", {"dbt/run_dbt.sh": "dbt build -s orders\n"})
        assert runs(found) == [["orders"]]

    def test_with_what_env_sets(self, repo):
        script = "#!/bin/bash\ncd $DBT_HOME\ndbt build -s orders\n"
        at = "env: {DBT_HOME: dbt}\ndefaults: {run: {working-directory: .}}\n"
        found = scan(repo, "- run: ./ci/dbt.sh\n", {"ci/dbt.sh": script}, at)
        assert runs(found) == [["orders"]]
        [link] = job(found)["runs"]
        assert "read with what env: sets in the file" in link["notes"]
        assert link["confidence"] == "heuristic"

    def test_and_where_the_runner_checks_the_repository_out(self, repo):
        script = "#!/bin/bash\ncd $GITHUB_WORKSPACE/dbt\ndbt build -s orders\n"
        at = "defaults: {run: {working-directory: .}}\n"
        found = scan(repo, "- run: ./ci/dbt.sh\n", {"ci/dbt.sh": script}, at)
        assert runs(found) == [["orders"]]
        [link] = job(found)["runs"]
        assert link["confidence"] == plain(repo)

    def test_in_a_container_job(self, repo):
        script = "#! /bin/bash\nset -e\ncd $DATACOVES__DBT_HOME\ndbt build -s orders\n"
        at = (
            f"{CONTAINER}defaults: {{run: {{working-directory: '{HOME}/dbt'}}}}\n"
            f"env: {{DATACOVES__DBT_HOME: '{HOME}/dbt'}}\n"
        )
        found = scan(
            repo,
            "- run: ../automate/dbt/get_artifacts.sh\n",
            {"automate/dbt/get_artifacts.sh": script},
            at,
        )
        assert runs(found) == [["orders"]]

    def test_a_command_that_builds_nothing_is_read_as_in_the_step(self, repo):
        script = "#!/bin/bash\nmkdir -p logs\ndbt run-operation get_last_artifacts\n"
        found = scan(repo, "- run: ./ci/get_artifacts.sh\n", {"dbt/ci/get_artifacts.sh": script})
        written = scan(repo, "- run: dbt run-operation get_last_artifacts\n", {})
        assert runs(found) == runs(written) == [[]]
        assert reasons(job(found)) == reasons(job(written)) == []

    def test_besides_the_steps_own(self, repo):
        steps = "- run: dbt deps && ./scripts/build_dbt.sh && dbt test -s orders\n"
        found = scan(repo, steps, {"dbt/scripts/build_dbt.sh": BUILD})
        assert sorted(map(tuple, runs(found))) == [(), ("orders",), ("orders",)]
        assert unread(found) == []

    def test_what_it_does_not_say_is_said(self, repo):
        script = "#!/bin/bash\n./other.sh\npython run_dbt.py\n"
        found = scan(repo, "- run: ./scripts/dbt.sh\n", {"dbt/scripts/dbt.sh": script})
        said = [reason for _, reason, _ in reasons(job(found))]
        assert any(
            r.startswith("in the script dbt/scripts/dbt.sh: the step runs a script") for r in said
        )
        assert any(
            r.startswith("in the script dbt/scripts/dbt.sh: the step runs Python") for r in said
        )

    def test_a_script_it_runs_in_turn_is_not_read(self, repo):
        files = {
            "dbt/scripts/dbt.sh": "#!/bin/bash\n./scripts/build.sh\n",
            "dbt/scripts/build.sh": BUILD,
        }
        found = scan(repo, "- run: ./scripts/dbt.sh\n", files)
        assert runs(found) == []
        assert len(unread(found)) == 1

    def test_named_by_what_env_sets(self, repo):
        at = "env: {SCRIPTS: scripts}\n"
        found = scan(repo, "- run: $SCRIPTS/build.sh\n", {"dbt/scripts/build.sh": BUILD}, at)
        assert runs(found) == [["orders"]]
        [link] = job(found)["runs"]
        assert "read with what env: sets in the file" in link["notes"]
        assert link["confidence"] == "heuristic"

    def test_a_sourced_script_where_the_step_runs_nothing_else(self, repo):
        found = scan(repo, "- run: source scripts/build.sh\n", {"dbt/scripts/build.sh": BUILD})
        assert runs(found) == [["orders"]]


class TestAStepThatDoesNotNameDbt:
    def test_has_a_script_with_a_dbt_command_read(self, repo):
        found = scan(repo, "- run: ./scripts/build.sh\n", {"dbt/scripts/build.sh": BUILD})
        assert runs(found) == [["orders"]]

    @pytest.mark.parametrize(
        "script",
        [
            '#!/bin/bash\n# Builds the dbt project\necho "dbt: building"\nmake build\n',
            "#!/bin/bash\ncase $1 in\n  e2e) bash ./run_dbt_e2e.sh ;;\n  *) pip install . ;;\n"
            "esac\n",
        ],
    )
    def test_is_only_counted_when_its_script_only_names_dbt(self, repo, script):
        found = scan(repo, "- run: ./scripts/run.sh venv\n", {"dbt/scripts/run.sh": script})
        assert runs(found) == []
        assert reasons(job(found)) == []
        assert job(found)["opaque"] is True


TOP = "defaults: {run: {working-directory: .}}\n"


class TestAScriptAfterTheStepMoves:
    """A script the step runs after a ``cd`` to a path it writes out (LP-8jmx): read where the
    step has moved to, and its dbt commands run there."""

    @pytest.mark.parametrize(
        "steps",
        [
            "- run: cd dbt && ./scripts/build_dbt.sh\n",
            "- run: cd dbt/scripts && ./build_dbt.sh && cd ../..\n",
            "- run: |\n    cd dbt\n    bash scripts/build_dbt.sh\n",
            "- run: pushd dbt/scripts; ./build_dbt.sh; popd\n",
            "- run: pushd ci; popd; ./dbt/scripts/build_dbt.sh\n",
        ],
    )
    def test_from_where_the_step_has_moved(self, repo, steps):
        script = "#!/bin/bash\nset -e\n[ -f dbt_project.yml ] || cd ..\ndbt build -s orders\n"
        found = scan(repo, steps, {"dbt/scripts/build_dbt.sh": script}, TOP)
        assert runs(found) == [["orders"]]
        [link] = job(found)["runs"]
        assert "run by dbt/scripts/build_dbt.sh" in link["notes"]
        assert unread(found) == []

    def test_its_dbt_commands_run_where_the_step_has_moved(self, repo):
        found = scan(repo, "- run: cd dbt && ../ci/build.sh\n", {"ci/build.sh": BUILD}, TOP)
        [link] = job(found)["runs"]
        assert runs(found) == [["orders"]]
        assert "run by ci/build.sh" in link["notes"]
        assert link["confidence"] == plain(repo)

    def test_a_step_that_moves_only_after_it(self, repo):
        found = scan(
            repo, "- run: ./scripts/build_dbt.sh && cd ..\n", {"dbt/scripts/build_dbt.sh": BUILD}
        )
        assert runs(found) == [["orders"]]


class TestAScriptIsNotRead:
    def _unread(self, repo, steps: str, files: dict[str, str], at: str = "") -> None:
        found = scan(repo, steps, files, at)
        assert not any("run by" in n for link in job(found)["runs"] for n in link["notes"])
        assert len(unread(found)) == 1

    @pytest.mark.parametrize(
        "move",
        ["cd $DBT_DIR", "cd ${{ inputs.dir }}", "cd ~/dbt", "cd -", "popd", "cd $DBT_DIR/scripts"],
    )
    def test_after_the_step_moves_to_a_place_not_known(self, repo, move):
        self._unread(
            repo, f"- run: {move} && ./build_dbt.sh\n", {"dbt/scripts/build_dbt.sh": BUILD}
        )

    def test_after_the_step_moves_out_of_the_workspace(self, repo):
        self._unread(repo, "- run: cd /opt/ci && ./build_dbt.sh\n", {"dbt/build_dbt.sh": BUILD})

    def test_where_the_step_has_moved_from_is_not_known(self, repo):
        self._unread(
            repo,
            "- run: cd scripts && ./build_dbt.sh\n",
            {"dbt/scripts/build_dbt.sh": BUILD},
            "defaults:\n  run:\n    working-directory: ${{ vars.DBT_DIR }}\n",
        )

    def test_outside_the_workspace(self, repo):
        self._unread(repo, "- run: /opt/ci/build_dbt.sh\n", {})

    def test_that_is_not_there(self, repo):
        self._unread(repo, "- run: ./scripts/build_dbt.sh\n", {})

    def test_named_by_a_variable_env_does_not_set(self, repo):
        self._unread(repo, "- run: $SCRIPTS_HOME/run_dbt.sh\n", {"dbt/scripts/run_dbt.sh": BUILD})

    def test_whose_first_line_names_another_program(self, repo):
        script = "#!/usr/bin/env python3\nimport subprocess\nsubprocess.run(['dbt', 'build'])\n"
        self._unread(repo, "- run: ./scripts/build_dbt.sh\n", {"dbt/scripts/build_dbt.sh": script})

    def test_sourced_beside_a_dbt_command(self, repo):
        found = scan(
            repo,
            "- run: source scripts/env_dbt.sh && dbt build -s orders\n",
            {"dbt/scripts/env_dbt.sh": "export DBT_TARGET=prod\n"},
        )
        assert runs(found) == [["orders"]]
        assert len(unread(found)) == 1

    def test_in_powershell(self, repo):
        self._unread(
            repo,
            "- run: ./scripts/build_dbt.ps1\n",
            {"dbt/scripts/build_dbt.ps1": "dbt build -s orders\n"},
        )


def test_a_shell_line_naming_its_shell_is_known():
    from lineagepilot_core.readers.github_actions.steps import _POSIX_SHEBANG

    for line in (
        "#!/bin/bash",
        "#! /bin/bash",
        "#!/usr/bin/env bash",
        "#!/usr/bin/env -S sh -e",
        "#!/bin/sh -eu",
    ):
        assert _POSIX_SHEBANG.match(line), line
    for line in ("#!/usr/bin/env python3", "#!/usr/bin/pwsh", "#!/bin/bashful"):
        assert not _POSIX_SHEBANG.match(line), line
