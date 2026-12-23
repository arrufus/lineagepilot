"""Where the repository is checked out (LP-3ohh): ``${{ github.workspace }}``, a script's
``$GITHUB_WORKSPACE``, and in a container job ``/__w/<repository>/<repository>``, the folder the
runner mounts the workspace at, are the folder that holds ``.github``."""

from __future__ import annotations

import pytest
import yaml
from github_support import ACTION, build, composite, job, read, runs, workflow

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.yaml_values import from_yaml
from lineagepilot_core.readers.github_actions.environment import Environment

HOME = "/__w/${{ github.event.repository.name }}/${{ github.event.repository.name }}"
CONTAINER = "container: acme/dbt:1.8\n"


def placed(container: bool = True, **values: str) -> Environment:
    found = Environment()
    if values:
        node = safe_yaml.compose(yaml.safe_dump(values).encode(), 1000, core=True)
        found = found.within(from_yaml(node, "x.yml"))
    return found.placed("/ws", container)


class TestTheEnvironment:
    @pytest.mark.parametrize(
        "text, container, found",
        [
            (f"{HOME}/dbt", True, "/ws/dbt"),
            (
                "/__w/${{github.event.repository.name}}/${{ github.event.repository.name }}",
                True,
                "/ws",
            ),
            ("/__w/shop/shop/dbt", True, "/ws/dbt"),
            ("cd /__w/shop/shop/dbt; ls", True, "cd /ws/dbt; ls"),
            ("${{ github.workspace }}/dbt", False, "/ws/dbt"),
            ("${{ github.workspace }}/dbt", True, "/ws/dbt"),
            # Not the workspace: two names, a folder below another, or a host runner's job
            ("/__w/shop/other/dbt", True, "/__w/shop/other/dbt"),
            ("/__w/shop/shopping/dbt", True, "/__w/shop/shopping/dbt"),
            ("/x/__w/shop/shop/dbt", True, "/x/__w/shop/shop/dbt"),
            (f"{HOME}/dbt", False, f"{HOME}/dbt"),
            ("/__w/${{ github.repository }}/${{ github.repository }}", True, None),
        ],
    )
    def test_where_the_repository_is(self, text, container, found):
        assert placed(container).expressions(text) == (text if found is None else found)

    def test_env_values_under_it_are_known(self):
        values = placed(DBT_PROFILES_DIR=f"{HOME}/profiles", OTHER="${{ secrets.X }}")
        assert values.get("DBT_PROFILES_DIR") == "/ws/profiles"
        assert values.literals() == {"DBT_PROFILES_DIR": "/ws/profiles"}

    def test_only_what_env_sets_is_filled_in_when_asked(self):
        values = placed(DIR="dbt")
        assert values.expressions("${{ github.workspace }}/${{ env.DIR }}") == "/ws/dbt"
        assert values.expressions("${{ github.workspace }}/${{ env.DIR }}", place=False) == (
            "${{ github.workspace }}/dbt"
        )

    def test_a_script_reads_github_workspace_unless_it_sets_it(self):
        assert placed().script("cd $GITHUB_WORKSPACE/dbt") == "cd /ws/dbt"
        assert placed().script("cd ${GITHUB_WORKSPACE}/dbt") == "cd /ws/dbt"
        script = "GITHUB_WORKSPACE=/tmp; cd $GITHUB_WORKSPACE/dbt"
        assert placed().script(script) == script
        assert placed(GITHUB_WORKSPACE="/srv").script("cd $GITHUB_WORKSPACE") == "cd /srv"

    def test_a_workspace_a_word_cannot_hold_is_not_filled_in(self):
        assert Environment().placed("/my ws", True).expressions(f"{HOME}/dbt") == f"{HOME}/dbt"

    def test_nothing_is_filled_in_before_it_is_placed(self):
        assert Environment().expressions("${{ github.workspace }}/dbt") == (
            "${{ github.workspace }}/dbt"
        )
        assert Environment().script("cd $GITHUB_WORKSPACE/dbt") == "cd $GITHUB_WORKSPACE/dbt"


def links(repo, steps: str, at: str = "", files: dict[str, str] | None = None):
    scan = read(repo, {".github/workflows/dbt.yml": build(steps, at), **(files or {})})
    return job(scan)["runs"], runs(scan)


def plain(repo) -> str:
    """How sure the same command is in the project's own folder, as written."""
    [link], _ = links(repo, "- run: dbt build -s orders\n")
    return link["confidence"]


class TestAContainerJob:
    def test_its_working_directory_under_the_workspace_is_known(self, repo):
        at = f"{CONTAINER}defaults: {{run: {{working-directory: '{HOME}/dbt'}}}}\n"
        [link], found = links(repo, "- run: dbt build -s orders\n", at)
        assert found == [["orders"]]
        assert link["confidence"] == plain(repo)
        assert not any("expression in working-directory" in n for n in link["notes"])

    def test_without_a_container_it_is_not(self, repo):
        at = f"defaults: {{run: {{working-directory: '{HOME}/dbt'}}}}\n"
        [link], _ = links(repo, "- run: dbt build -s orders\n", at)
        assert any("expression in working-directory" in n for n in link["notes"])

    def test_an_env_value_under_it_is_the_project(self, repo):
        at = (
            f"{CONTAINER}env: {{DBT_PROJECT_DIR: '{HOME}/dbt'}}\n"
            "defaults: {run: {working-directory: .}}\n"
        )
        [link], found = links(repo, "- run: dbt build -s orders\n", at)
        assert found == [["orders"]]
        assert "project dir from env DBT_PROJECT_DIR" in link["notes"]

    def test_a_command_that_names_it_is_read(self, repo):
        at = f"{CONTAINER}defaults: {{run: {{working-directory: .}}}}\n"
        [link], found = links(repo, f"- run: dbt build -s orders --project-dir {HOME}/dbt\n", at)
        assert found == [["orders"]]
        assert link["status"] == "resolved"

    def test_a_local_action_the_job_runs_is_in_the_container_too(self, repo):
        action = composite(
            f"- run: dbt build -s orders\n  working-directory: {HOME}/dbt\n  shell: bash\n"
        )
        steps = "- uses: ./.github/actions/dbt\n"
        at = f"{CONTAINER}defaults: {{run: {{working-directory: .}}}}\n"
        [link], found = links(repo, steps, at, {ACTION: action})
        assert found == [["orders"]]
        assert not any("expression in working-directory" in n for n in link["notes"])


class TestAnyJob:
    def test_github_workspace_is_where_the_repository_is(self, repo):
        at = "defaults: {run: {working-directory: '${{ github.workspace }}/dbt'}}\n"
        [link], found = links(repo, "- run: dbt build -s orders\n", at)
        assert (found, link["confidence"]) == ([["orders"]], plain(repo))

    def test_so_is_a_scripts_github_workspace(self, repo):
        at = "defaults: {run: {working-directory: .}}\n"
        [link], found = links(repo, "- run: cd $GITHUB_WORKSPACE/dbt && dbt build -s orders\n", at)
        assert found == [["orders"]]
        assert link["confidence"] == plain(repo)
        assert "read with what env: sets in the file" not in link["notes"]


def test_a_called_workflows_container_job_is_placed(repo):
    called = workflow(
        f"build:\n  runs-on: ubuntu-latest\n  {CONTAINER}"
        f"  defaults: {{run: {{working-directory: '{HOME}/dbt'}}}}\n"
        "  steps:\n    - run: dbt build -s orders\n",
        on="on: workflow_call\n",
    )
    caller = workflow("build:\n  uses: ./.github/workflows/build.yml\n")
    scan = read(repo, {".github/workflows/dbt.yml": caller, ".github/workflows/build.yml": called})
    assert runs(scan) == [["orders"]]
