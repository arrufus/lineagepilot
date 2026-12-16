"""What the shell parser reads for Phase 10's readers (task 10.3, S2, LP-nrk): the directory the
commands start in, the shell's reserved words, the programs that run dbt for a command, and the
templates of the reader's tool, each named as that tool names it."""

from __future__ import annotations

import time

import pytest

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.shell import (
    BUNDLE_REFERENCE,
    GITHUB_EXPRESSION,
    commands_in_shell,
    executed,
    find_dbt_in_argv,
    find_dbt_in_shell,
    mentions_dbt,
    parse_dbt_argv,
    runs_a_variable,
)

GITHUB = (GITHUB_EXPRESSION,)
BUNDLE = (BUNDLE_REFERENCE,)


def one(text: str, cwd: str | None = None, templates=None):
    found, err = (
        find_dbt_in_shell(text, cwd, templates) if templates else find_dbt_in_shell(text, cwd)
    )
    assert err is None
    (inv,) = found
    return inv


def commands(text: str, cwd: str | None = None) -> list[tuple[str | None, str | None]]:
    found, err = find_dbt_in_shell(text, cwd)
    assert err is None
    return [(inv.command, inv.cwd) for inv in found]


class TestStartingDirectory:
    """A GitHub Actions step's working-directory, or a dbt_task's project_directory."""

    def test_dbt_runs_where_the_commands_start(self):
        assert one("dbt run", "dbt").cwd == "dbt"
        assert one("dbt run").cwd is None

    def test_cd_moves_from_it(self):
        assert commands("cd models/.. && dbt run\ncd /opt/x && dbt test", "proj") == [
            ("run", "proj"),
            ("test", "/opt/x"),
        ]
        assert one("cd .. && dbt build", "repo/dbt").cwd == "repo"

    def test_a_cd_that_cannot_be_told_leaves_it_unknown_until_an_absolute_one(self):
        found, _ = find_dbt_in_shell("cd $DIR && cd sub && dbt run; cd /abs && dbt test", "proj")
        assert [(i.command, i.cwd) for i in found] == [("run", None), ("test", "/abs")]
        assert found[0].notes == ["working directory comes from $DIR, not known"]
        assert found[1].notes == []

    def test_a_shell_it_starts_starts_there_too(self):
        inv = one("cd sub && bash -c 'dbt run --select a'", "proj")
        assert (inv.cwd, inv.select) == ("proj/sub", ["a"])
        inv = one("cd {{ params.dir }} && bash -c 'dbt run'", "proj")
        assert inv.cwd is None and inv.notes == [
            "working directory comes from {{ params.dir }}, not known"
        ]

    def test_an_argv_and_a_parsed_command_take_it_too(self):
        (inv,) = find_dbt_in_argv(["dbt", "run"], "proj")
        assert inv.cwd == "proj"
        assert parse_dbt_argv(["run"], "proj").cwd == "proj"


class TestReservedWords:
    def test_if_then_else(self):
        assert commands(
            "if dbt test; then dbt run; elif true; then dbt seed; else dbt snapshot; fi", "p"
        ) == [("test", "p"), ("run", "p"), ("seed", "p"), ("snapshot", "p")]

    def test_a_condition_of_its_own(self):
        assert commands('if [ -f "x/manifest.json" ]; then dbt build; fi') == [("build", None)]

    def test_negation_braces_and_while(self):
        assert commands("! dbt test") == [("test", None)]
        assert commands("{ dbt run; } > log") == [("run", None)]
        assert commands("while ! dbt debug; do sleep 5; done") == [("debug", None)]
        assert commands("until dbt debug; do sleep 5; done") == [("debug", None)]

    def test_a_loop_runs_its_body_and_its_variable_is_not_known(self):
        inv = one("for m in a b; do dbt run --select $m; done")
        assert inv.command == "run" and inv.select == []
        assert inv.unknown_fields == {"select": "shell variable in --select: $m"}

    def test_case_and_functions(self):
        assert commands('case "$T" in prod) dbt run;; *) dbt build;; esac') == [
            ("run", None),
            ("build", None),
        ]
        assert commands("function go { dbt run; }\nrun_all() { dbt build; }") == [
            ("run", None),
            ("build", None),
        ]

    def test_assignments_after_a_reserved_word(self):
        inv = one("if true; then DBT_TARGET=ci dbt run -s a; fi")
        assert (inv.command, inv.select) == ("run", ["a"])

    def test_a_variable_run_after_a_reserved_word_or_a_wrapper(self):
        assert runs_a_variable("if true; then $CMD; fi")
        assert runs_a_variable("uv run $CMD")
        assert not runs_a_variable("if true; then dbt run; fi")


class TestWrappers:
    @pytest.mark.parametrize(
        "text",
        [
            "uv run dbt build -s a",
            "uv run --frozen --with dbt-duckdb dbt build -s a",
            "uv run --with=dbt-duckdb -- dbt build -s a",
            "uvx --from dbt-core --with dbt-duckdb dbt build -s a",
            "uvx dbt@1.9.0 build -s a",
            "uv tool run --from dbt-core dbt build -s a",
            "poetry run dbt build -s a",
            "pipenv run dbt build -s a",
            "pipx run --spec dbt-core dbt build -s a",
            "pdm run dbt build -s a",
            "pdm run --env DBT_TARGET=ci dbt build -s a",
            "hatch run dbt build -s a",
            "hatch run dev:dbt build -s a",
            "hatch run +py=3.12 dev:dbt build -s a",
            "hatch -e dev run dbt build -s a",
            "env -u HOME dbt build -s a",
            "sudo -u dbt dbt build -s a",
            "time -p dbt build -s a",
            "dbt-ol build -s a",
            "dbt-ol --consume-structured-logs build -s a --openlineage-dbt-job-name nightly",
            "uv run dbt-ol build -s a",
        ],
    )
    def test_dbt_after_the_program_that_runs_it(self, text):
        inv = one(text)
        assert (inv.command, inv.select, inv.unknown_fields) == ("build", ["a"], {})

    def test_what_runs_no_dbt(self):
        assert find_dbt_in_shell("uv pip install dbt-core") == ([], None)
        assert find_dbt_in_shell("pdm run lint") == ([], None)
        assert find_dbt_in_shell("hatch run dev:test") == ([], None)
        assert one("dbt-ol send-events").command == "send-events"  # re-sends, and runs no dbt

    def test_an_option_that_moves_the_command_moves_its_working_directory(self):
        assert one("uv run --directory dbt dbt run", "repo").cwd == "repo/dbt"
        assert one("uv --directory dbt run dbt run", "repo").cwd == "repo/dbt"
        assert one("uvx --directory /srv/dbt dbt run", "repo").cwd == "/srv/dbt"
        assert one("poetry -C dbt run dbt run", "repo").cwd == "repo/dbt"
        assert one("env --chdir=dbt dbt run", "repo").cwd == "repo/dbt"
        assert one("sudo -D /srv dbt run", "repo").cwd == "/srv"
        # --project finds the Python project, and does not move the command
        assert one("uv run --project tools dbt run", "repo").cwd == "repo"

    def test_for_that_command_alone(self):
        assert commands("uv run --directory dbt dbt run; dbt test", "repo") == [
            ("run", "repo/dbt"),
            ("test", "repo"),
        ]

    def test_a_directory_that_cannot_be_told(self):
        inv = one("pdm run --working-dir dbt dbt run", "repo")
        assert inv.cwd is None
        assert inv.notes == ["working directory comes from pdm run --working-dir dbt, not known"]
        inv = one("uv run --directory $DIR dbt run", "repo")
        assert (inv.cwd, inv.notes) == (None, ["working directory comes from $DIR, not known"])
        inv = one("cd $X && uv run --directory dbt dbt run", "repo")
        assert inv.cwd is None

    def test_dbt_ol_mentions_dbt(self):
        assert mentions_dbt("dbt-ol run") and not mentions_dbt("dbt-old run")
        assert find_dbt_in_shell("dbt-ol run 'unterminated") == (
            [],
            "shell command mentions dbt but could not be tokenised",
        )


class TestTemplates:
    """Each reader says what its tool fills in. The category comes from the syntax met, not
    from a word in the reason."""

    def test_a_github_actions_expression_is_named_as_github_names_it(self):
        inv = one("dbt run --select ${{ inputs.models }} --target ${{ vars.TARGET }}", "p", GITHUB)
        assert inv.unknown_fields == {
            "select": "GitHub Actions expression in --select: ${{ inputs.models }}",
            "target": "GitHub Actions expression in --target: ${{ vars.TARGET }}",
        }
        assert inv.unknowns() == [
            (UnknownCategory.JINJA, inv.unknown_fields["select"]),
            (UnknownCategory.JINJA, inv.unknown_fields["target"]),
        ]

    def test_as_a_sub_command_and_a_working_directory(self):
        inv = one("dbt ${{ inputs.command }}", None, GITHUB)
        assert inv.command == "unknown"
        assert inv.unknown_fields == {
            "dbt_command": "GitHub Actions expression as dbt sub-command: ${{ inputs.command }}"
        }
        inv = one("cd ${{ inputs.dir }} && dbt run", "p", GITHUB)
        assert inv.cwd is None
        assert inv.notes == ["working directory comes from ${{ inputs.dir }}, not known"]

    def test_braces_without_the_dollar_are_the_shells_own_text_in_a_workflow(self):
        inv = one("dbt run --select '{{x}}'", None, GITHUB)
        assert inv.select == ["{{x}}"] and inv.unknown_fields == {}

    def test_airflow_still_reads_jinja_as_before(self):
        inv = one("dbt run --select {{ params.sel }}")
        assert inv.unknown_fields["select"] == "Jinja template in --select: {{ params.sel }}"
        assert inv.categories["select"] is UnknownCategory.JINJA
        # `${{ x }}` is a Jinja template after a `$` in a DAG file, as it always was
        inv = one("dbt run --target ${{ x }}")
        assert inv.unknown_fields["target"] == "Jinja template in --target: ${{ x }}"

    def test_a_shell_variable_is_not_a_template_whatever_its_name(self):
        inv = one("dbt run --select $Jinja_models")
        assert inv.unknowns() == [
            (UnknownCategory.NOT_LITERAL, "shell variable in --select: $Jinja_models")
        ]
        inv = one("dbt run $FLAGS")
        assert inv.categories == {"arguments": UnknownCategory.NOT_LITERAL}

    def test_a_bundles_reference_left_unfilled_is_named_as_one(self):
        """LP-96p: what the Databricks CLI fills in is a bundle's reference, not a shell variable;
        any other ${X} is the shell's own."""
        inv = one("dbt build --select ${var.models} --target ${bundle.target}", "p", BUNDLE)
        assert inv.unknowns() == [
            (UnknownCategory.NOT_LITERAL, "Databricks bundle reference in --select: ${var.models}"),
            (
                UnknownCategory.NOT_LITERAL,
                "Databricks bundle reference in --target: ${bundle.target}",
            ),
        ]
        inv = one("dbt ${var.command} --select ${HOME}", "p", BUNDLE)
        assert inv.unknown_fields == {
            "dbt_command": "Databricks bundle reference as dbt sub-command: ${var.command}",
            "select": "shell variable in --select: ${HOME}",
        }
        # A filled-in command has none left, and a DAG file's ${var.x} is the shell's, as before
        assert one("dbt run --select orders", "p", BUNDLE).unknown_fields == {}
        inv = one("dbt run --select ${var.models}")
        assert inv.unknown_fields == {"select": "shell variable in --select: ${var.models}"}


class TestExecuted:
    """A script in a file, as a workflow's step has (task 10.8): what the shell does not run."""

    @pytest.mark.parametrize(
        ("script", "left"),
        [
            ("dbt run # all of it", "dbt run "),
            ("# don't\ndbt run", "\ndbt run"),
            ("dbt run -s a#b", "dbt run -s a#b"),
            ("echo '# not one' && dbt run", "echo '# not one' && dbt run"),
            ('echo "a # b"', 'echo "a # b"'),
            (r"echo \# x", r"echo \# x"),
            (r'echo "\" # x"', r'echo "\" # x"'),
            ("(# x\ndbt run)", "(\ndbt run)"),
            (
                "dbt run -s ${{ github.event.x == '#' }} # y",
                "dbt run -s ${{ github.event.x == '#' }} ",
            ),
            ("dbt run ${{ never closed # x", "dbt run ${{ never closed # x"),
            ("cat > p.yml <<EOF\ndbt: it's\nEOF\ndbt run", "cat > p.yml  \ndbt run"),
            ("cat <<'EOF' > x\ndbt run\nEOF", "cat   > x\n"),
            ('cat <<-"END"\n\tdbt run\n\tEND\nls', "cat  \nls"),
            ("cat <<A <<B\n1\nA\n2\nB\nls", "cat    \nls"),
            ("cat <<EOF\r\nx\r\nEOF\r\nls", "cat  \r\nls"),
            # A shell runs what it is given
            ("bash <<EOF\ndbt run\nEOF", "bash  \ndbt run\nEOF"),
            ("ssh host <<EOF\ndbt run\nEOF", "ssh host  \ndbt run\nEOF"),
            # One with no last line is none, and nor is a here-string
            ("echo $((1 << n))\ndbt run", "echo $((1  ))\ndbt run"),
            ("cat <<< 'x'\ndbt run", "cat <<< 'x'\ndbt run"),
            ("cat << \ndbt run", "cat << \ndbt run"),
            ("", ""),
        ],
    )
    def test_what_is_left(self, script, left):
        assert executed(script) == left

    @pytest.mark.parametrize(
        "script",
        [
            "cat <<EOF\nx\nEOF\n" * 12_000,
            "cat <<A\n" * 20_000,
            "bash <<EOF\nx\nEOF\n" * 12_000,
            "'#\"" * 60_000,
            "${{ x # " * 30_000,
            "# it's\n" * 30_000,
        ],
        ids=["documents", "never ended", "run", "quotes", "expressions", "comments"],
    )
    def test_it_takes_time_in_proportion_to_the_script(self, script):
        start = time.perf_counter()
        executed(script)
        assert time.perf_counter() - start < 5


class TestCommands:
    def test_each_simple_command_past_what_runs_it(self):
        script = "cd dbt && A=1 ./run.sh x | tee log\nif true; then poetry run make dbt; fi"
        assert commands_in_shell(script) == [
            ["cd", "dbt"],
            ["./run.sh", "x"],
            ["tee", "log"],
            ["true"],
            ["make", "dbt"],
        ]

    def test_what_a_loop_goes_over_is_none(self):
        assert commands_in_shell("for m in a b; do ./run.sh $m; done") == [["./run.sh", "$m"]]

    def test_a_template_is_one_word_as_it_was_written(self):
        found = commands_in_shell("make ${{ matrix.target || 'x y' }} z", GITHUB)
        assert found == [["make", "${{ matrix.target || 'x y' }}", "z"]]

    def test_a_script_that_cannot_be_tokenised_has_none(self):
        assert commands_in_shell("make 'x") == []
