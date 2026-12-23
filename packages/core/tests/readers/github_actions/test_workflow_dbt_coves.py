"""A step that runs dbt-coves (LP-9mhm): ``dbt-coves blue-green`` and ``dbt-coves dbt -- <dbt
command>`` are read as the dbt command each runs, with dbt-coves's config read from the workspace
and what ``env:`` sets; a program the reader does not know, whose name starts ``dbt-``, is an
unknown that names it."""

from __future__ import annotations

import pytest
from github_support import build, job, read, reasons, runs, workflow

from lineagepilot_core.readers.common.categories import UnknownCategory

CONFIG = "dbt/.dbt_coves/config.yml"


def steps_run(repo, steps: str, files: dict[str, str] | None = None, at: str = "", **more):
    """What each dbt command of the one job runs, and the job's unknowns."""
    scan = read(repo, {".github/workflows/dbt.yml": build(steps, at, **more), **(files or {})})
    return runs(scan), job(scan)


def links(repo, steps: str, files: dict[str, str] | None = None, at: str = ""):
    scan = read(repo, {".github/workflows/dbt.yml": build(steps, at), **(files or {})})
    return job(scan)["runs"]


class TestBlueGreen:
    def test_with_no_config_it_builds_the_whole_project(self, repo):
        found, record = steps_run(repo, "- run: dbt-coves blue-green\n- run: dbt build\n")
        assert found[0] == found[1] and found[0]
        assert reasons(record) == []
        first = record["runs"][0]
        assert "dbt-coves blue-green runs dbt build --fail-fast" in first["notes"]

    def test_its_configs_selector_is_what_it_builds(self, repo):
        config = 'blue_green:\n  dbt_selector: "-s stg_orders+ --exclude orders"\n'
        found, record = steps_run(
            repo,
            "- run: dbt-coves blue-green\n- run: dbt build -s stg_orders+ --exclude orders\n",
            {CONFIG: config},
        )
        assert found[0] == found[1] and found[0]
        assert f"dbt-coves's settings are read from {CONFIG}" in record["runs"][0]["notes"]

    def test_a_config_named_yaml_is_read_too(self, repo):
        found, _ = steps_run(
            repo,
            "- run: dbt-coves blue-green\n- run: dbt build -s stg_orders\n",
            {"dbt/.dbt_coves/config.yaml": "blue_green:\n  dbt_selector: -s stg_orders\n"},
        )
        assert found[0] == found[1]

    @pytest.mark.parametrize(
        "config, env",
        [
            ("blue_green:\n  defer: true\n", ""),
            ("blue_green:\n  defer: 'yes'\n", ""),
            ("", 'env: {MANIFEST_FOUND: "true"}\n'),
        ],
    )
    def test_when_it_defers_what_it_builds_is_known_for_a_change_only(self, repo, config, env):
        files = {CONFIG: config} if config else {}
        [link] = links(repo, "- run: dbt-coves blue-green\n", files, env)
        assert (link["status"], link["category"]) == ("unknown", "unsupported_selector")
        assert link["select"] == ["state:modified+"]

    @pytest.mark.parametrize(
        "config, at, steps, why",
        [
            (
                "blue_green:\n  dbt_selector: \"{{ env_var('SELECT') }}\"\n",
                "",
                "- run: dbt-coves blue-green\n",
                "which dbt-coves fills in when it runs",
            ),
            (
                "",
                "env: {MANIFEST_FOUND: '${{ steps.manifest.outputs.found }}'}\n",
                "- run: dbt-coves blue-green\n",
                "MANIFEST_FOUND is ${{ steps.manifest.outputs.found }}",
            ),
            (
                "",
                "",
                '- run: echo "MANIFEST_FOUND=true" >> $GITHUB_ENV\n- run: dbt-coves blue-green\n',
                "MANIFEST_FOUND is set by an earlier step",
            ),
            ("blue_green: [a]\n", "", "- run: dbt-coves blue-green\n", "holds no settings"),
            ("- a\n", "", "- run: dbt-coves blue-green\n", f"{CONFIG} holds no settings"),
            ("blue_green: {dbt_selector: 5}\n", "", "- run: dbt-coves blue-green\n", "is 5"),
            ("", "", "- run: dbt-coves blue-green --config-path $CONFIG\n", "--config-path is"),
            ("", "", "- run: cd $HOME/x && dbt-coves blue-green --config-path c.yml\n", "names a"),
            ("blue_green: {defer: maybe}\n", "", "- run: dbt-coves blue-green\n", "defer is maybe"),
            ("blue_green: {\n", "", "- run: dbt-coves blue-green\n", "is not YAML"),
        ],
    )
    def test_what_it_builds_is_unknown_when_its_settings_are(self, repo, config, at, steps, why):
        link = links(repo, steps, {CONFIG: config} if config else {}, at)[-1]
        assert link["status"] == "unknown"
        assert any(why in reason for reason in link["unknown_reasons"]), link["unknown_reasons"]

    def test_the_config_is_read_in_datacoves_dbt_home(self, repo):
        at = "env: {DATACOVES__DBT_HOME: settings}\n"
        found, record = steps_run(
            repo,
            "- run: dbt-coves blue-green\n- run: dbt build -s orders\n",
            {"dbt/settings/.dbt_coves/config.yml": "blue_green: {dbt_selector: -s orders}\n"},
            at,
        )
        assert found[0] == found[1] == ["orders"]
        assert record["runs"][0]["confidence"] == "heuristic"
        assert "read with what env: sets in the file" in record["runs"][0]["notes"]

    def test_or_in_the_file_its_config_path_names(self, repo):
        found, _ = steps_run(
            repo,
            "- run: dbt-coves blue-green --config-path ../coves.yml\n- run: dbt build -s orders\n",
            {"coves.yml": "blue_green: {dbt_selector: -s orders}\n"},
        )
        assert found[0] == found[1]

    def test_when_where_it_is_is_not_known_it_is_read_beside_the_only_project(self, repo):
        at = "env: {DATACOVES__DBT_HOME: '${{ inputs.home }}/dbt'}\n"
        [link, plain] = links(
            repo,
            "- run: dbt-coves blue-green\n- run: dbt build -s orders\n",
            {CONFIG: "blue_green: {dbt_selector: -s orders}\n"},
            at,
        )
        assert link["resolved_nodes"] == plain["resolved_nodes"]
        assert link["confidence"] == "heuristic"
        assert any("it is read beside the only dbt project, dbt" in n for n in link["notes"])

    def test_where_it_runs_not_known_is_a_guess_too(self, repo):
        [link] = links(repo, "- run: cd $HOME && dbt-coves blue-green\n")
        assert (link["status"], link["confidence"]) == ("resolved", "heuristic")
        assert any("it is read beside the only dbt project, dbt" in n for n in link["notes"])

    def test_a_setting_left_empty_is_its_default(self, repo):
        found, record = steps_run(
            repo,
            "- run: dbt-coves blue-green\n- run: dbt build\n",
            {CONFIG: "blue_green: {dbt_selector: null, defer: null}\n"},
        )
        assert found[0] == found[1] and reasons(record) == []

    def test_a_config_outside_the_repository_is_not_known(self, repo):
        [link] = links(repo, "- run: dbt-coves blue-green --config-path /etc/coves.yml\n")
        assert link["status"] == "unknown"
        assert any("outside the repository" in r for r in link["unknown_reasons"])


class TestDbtCovesDbt:
    def test_it_runs_dbt_in_its_project_directory(self, repo):
        at = "env: {DATACOVES__DBT_HOME: dbt}\ndefaults: {run: {working-directory: .}}\n"
        found, record = steps_run(repo, "- run: dbt-coves dbt -- build -s orders\n", at=at)
        assert found == [["orders"]]
        assert reasons(record) == []

    def test_its_configs_project_directory_comes_first(self, repo):
        files = {".dbt_coves/config.yml": "dbt: {project_dir: dbt}\n"}
        at = "env: {DATACOVES__DBT_HOME: elsewhere}\ndefaults: {run: {working-directory: .}}\n"
        found, _ = steps_run(repo, "- run: dbt-coves dbt -- build -s orders\n", files, at)
        assert found == [["orders"]]

    def test_a_project_directory_env_cannot_tell_is_not_known(self, repo):
        at = (
            "env: {DBT_PROJECT_DIR: '${{ inputs.project }}'}\n"
            "defaults: {run: {working-directory: .}}\n"
        )
        [link] = links(repo, "- run: dbt-coves dbt -- build -s orders\n", at=at)
        assert any("DBT_PROJECT_DIR is ${{ inputs.project }}" in n for n in link["notes"])

    def test_with_no_project_directory_it_stops(self, repo):
        at = "defaults: {run: {working-directory: .}}\n"
        [link] = links(repo, "- run: dbt-coves dbt -- build -s orders\n", at=at)
        assert (link["status"], link["category"]) == ("unknown", "other_operator")
        assert "stops without running dbt" in link["reason"]


def test_its_other_commands_build_nothing(repo):
    steps = "- run: dbt-coves generate docs --merge-deferred --state logs\n"
    found, record = steps_run(repo, steps)
    assert (found, reasons(record)) == ([], [])


def test_a_dbt_program_the_reader_does_not_know_is_an_unknown_that_names_it(repo):
    found, record = steps_run(repo, "- run: dbt-osmosis yaml refactor\n")
    [(category, reason, _)] = reasons(record)
    assert found == []
    assert category == UnknownCategory.OTHER_OPERATOR.value
    assert "the step runs dbt-osmosis, a program the reader does not know" in reason


def test_a_workflow_that_installs_it_runs_nothing(repo):
    steps = "build:\n  runs-on: x\n  steps:\n    - run: pip install dbt-coves\n"
    scan = read(repo, workflow(steps))
    assert reasons(job(scan)) == []
