"""dbt-coves's commands, read as the dbt command each runs (LP-9mhm): ``dbt-coves dbt -- <dbt
command>`` and ``dbt-coves blue-green``, as dbt-coves 1.12.5's source runs them."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.dbt_coves import Settings
from lineagepilot_core.readers.common.shell import find_dbt_in_shell

HERE = "/w/repo"


def read(text: str, settings: Settings | None = None, env=None, calls=None):
    """The one dbt command ``text`` runs from ``HERE``, with a reader that gives ``settings``."""

    def reader(task, config_path, cwd):
        if calls is not None:
            calls.append((task, config_path, cwd))
        return settings

    found, error = find_dbt_in_shell(
        text, HERE, env=env, coves=reader if settings is not None else None
    )
    assert error is None
    (invocation,) = found
    return invocation


def nothing(text: str, settings: Settings | None = None) -> bool:
    found, error = find_dbt_in_shell(text, HERE, coves=lambda *_: settings or Settings())
    return error is None and found == []


class TestDbtCovesDbt:
    def test_it_runs_dbt_in_the_project_directory_it_is_given(self):
        inv = read("dbt-coves dbt --project-dir transform -- build -s tag:daily")
        assert (inv.command, inv.select, inv.cwd) == ("build", ["tag:daily"], f"{HERE}/transform")
        assert inv.notes[0] == "dbt-coves dbt runs dbt build -s tag:daily"
        assert inv.unknown_fields == {}

    def test_its_own_options_are_not_given_to_dbt(self):
        inv = read("dbt-coves dbt -t prod --vars '{a: 1}' --project-dir /p -- run --select x")
        assert (inv.command, inv.select, inv.target, inv.cwd) == ("run", ["x"], None, "/p")

    def test_without_one_it_runs_in_the_project_directory_its_settings_give(self):
        assert read("dbt-coves dbt -- run -s x", Settings(project_dir="/p")).cwd == "/p"
        inv = read("dbt-coves dbt -- run -s x", Settings(project_dir="transform"))
        assert inv.cwd == f"{HERE}/transform"

    def test_where_it_runs_is_not_known_without_its_settings(self):
        inv = read("dbt-coves dbt -- run -s x")
        assert (inv.command, inv.select, inv.cwd) == ("run", ["x"], None)
        assert any("dbt-coves's project directory" in note for note in inv.notes)

    def test_a_project_directory_that_names_a_variable_is_not_known(self):
        inv = read("dbt-coves dbt --project-dir $PROJECT -- run")
        assert inv.cwd is None
        assert "working directory comes from $PROJECT, not known" in inv.notes

    @pytest.mark.parametrize(
        "text, why",
        [
            # It parses its words strictly: dbt's options go after a --
            ("dbt-coves dbt run -s x", "is given -s, which it does not take"),
            ("dbt-coves dbt --project-dir transform", "is given no dbt command"),
            ("dbt-coves dbt --defer -- run", "is given --defer, which it does not take"),
            ("dbt-coves --project-dir transform dbt -- run", "is given --project-dir"),
        ],
    )
    def test_words_it_does_not_take_stop_it(self, text, why):
        inv = read(text, Settings(project_dir="/p"))
        assert inv.categories == {"dbt_command": UnknownCategory.OTHER_OPERATOR}
        assert why in inv.unknown_fields["dbt_command"]

    def test_with_no_project_directory_it_stops(self):
        inv = read("dbt-coves dbt -- run", Settings(project_dir=""))
        assert "stops without running dbt" in inv.unknown_fields["dbt_command"]


class TestBlueGreen:
    def test_it_builds_the_whole_project_by_default(self):
        inv = read("dbt-coves blue-green", Settings())
        assert (inv.command, inv.select, inv.exclude, inv.unknown_fields) == ("build", [], [], {})
        assert inv.notes[0] == "dbt-coves blue-green runs dbt build --fail-fast"

    def test_its_selector_is_split_at_spaces(self):
        inv = read("dbt-coves blue-green --dbt-selector '-s a b --exclude c' -t prod", Settings())
        assert (inv.select, inv.exclude, inv.target) == (["a", "b"], ["c"], "prod")

    def test_the_flag_wins_over_the_config(self):
        settings = Settings(selector="-s from_config")
        assert read("dbt-coves blue-green", settings).select == ["from_config"]
        assert read("dbt-coves blue-green --dbt-selector '-s a'", settings).select == ["a"]

    @pytest.mark.parametrize(
        "text, settings",
        [
            ("dbt-coves blue-green --defer", Settings()),
            ("dbt-coves blue-green --dbt-selector '-s a'", Settings(defer=True)),
            ("dbt-coves blue-green", Settings(manifest_found=True)),
            ("MANIFEST_FOUND=true dbt-coves blue-green", Settings()),
            ("dbt-coves blue-green --defer", Settings(selector=None, defer=None, why=None)),
        ],
    )
    def test_when_it_defers_it_builds_what_differs_from_its_state(self, text, settings):
        inv = read(text, settings)
        assert (inv.command, inv.select) == ("build", ["state:modified+"])
        assert (
            "dbt-coves blue-green runs dbt build --fail-fast --defer --state logs" in (inv.notes[0])
        )

    def test_its_own_assignment_of_manifest_found_wins_over_the_environments(self):
        inv = read("MANIFEST_FOUND=false dbt-coves blue-green", Settings(manifest_found=True))
        assert (inv.select, inv.unknown_fields) == ([], {})

    @pytest.mark.parametrize(
        "text, settings, category, why",
        [
            (
                "dbt-coves blue-green",
                None,
                UnknownCategory.OTHER_OPERATOR,
                "reads its settings from .dbt_coves/config.yml, which is not read here",
            ),
            (
                "dbt-coves blue-green --dbt-selector '-s a'",
                Settings(defer=None, why=(UnknownCategory.JINJA, "defer is {{ x }}")),
                UnknownCategory.JINJA,
                "defer is {{ x }}",
            ),
            (
                "MANIFEST_FOUND=$FOUND dbt-coves blue-green",
                Settings(),
                UnknownCategory.NOT_LITERAL,
                "MANIFEST_FOUND is $FOUND, not known",
            ),
            (
                "export MANIFEST_FOUND=$(./found.sh)\ndbt-coves blue-green",
                Settings(),
                UnknownCategory.NOT_LITERAL,
                "the script sets MANIFEST_FOUND",
            ),
            (
                "dbt-coves blue-green",
                Settings(manifest_found=None, why=(UnknownCategory.NOT_LITERAL, "set earlier")),
                UnknownCategory.NOT_LITERAL,
                "set earlier",
            ),
        ],
    )
    def test_what_it_builds_is_not_known_when_what_decides_it_is_not(
        self, text, settings, category, why
    ):
        inv = read(text, settings)
        assert inv.command == "build"
        assert inv.categories == {"select": category}
        assert inv.unknown_fields["select"].startswith("what dbt-coves blue-green builds: ")
        assert why in inv.unknown_fields["select"]

    def test_the_environment_the_parser_is_given_can_make_it_defer(self):
        inv = read("dbt-coves blue-green", env={"MANIFEST_FOUND": "true"})
        assert (inv.select, inv.unknown_fields) == (["state:modified+"], {})

    def test_a_word_it_does_not_take_stops_it(self):
        inv = read("dbt-coves blue-green prod", Settings())
        assert "is given prod, which it does not take" in inv.unknown_fields["dbt_command"]


class TestTheReader:
    def test_it_is_asked_for_the_command_its_config_and_where_it_runs(self):
        calls: list = []
        read("cd transform && dbt-coves blue-green --config-path x.yml", Settings(), calls=calls)
        read("dbt-coves dbt -- run", Settings(project_dir="/p"), calls=calls)
        assert calls == [("blue-green", "x.yml", f"{HERE}/transform"), ("dbt", None, HERE)]

    def test_a_guess_is_said(self):
        assert read("dbt-coves blue-green", Settings(sure=False)).guessed
        assert not read("dbt-coves blue-green", Settings()).guessed

    def test_it_is_read_in_a_script_a_shell_runs(self):
        inv = read("bash -c 'dbt-coves blue-green'", Settings(selector="-s a"))
        assert (inv.command, inv.select) == ("build", ["a"])


@pytest.mark.parametrize(
    "text",
    [
        "dbt-coves generate docs --merge-deferred --state logs",
        "dbt-coves generate sources --database RAW",
        "dbt-coves setup",
        "dbt-coves extract airbyte",
        "dbt-coves load fivetran",
        "dbt-coves data-sync snowflake",
        "dbt-coves --version",
        "dbt-coves",
        "dbt-coves blue-green --help",
    ],
)
def test_its_other_commands_build_nothing(text):
    assert nothing(text)


def test_a_command_it_does_not_know_is_an_unknown_that_names_it():
    inv = read("dbt-coves frobnicate --all", Settings())
    assert inv.categories == {"dbt_command": UnknownCategory.OTHER_OPERATOR}
    assert "dbt-coves frobnicate --all" in inv.unknown_fields["dbt_command"]
