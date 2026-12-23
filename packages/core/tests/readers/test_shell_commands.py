"""What the shell parser reads for Phase 10's readers (task 10.3, S2, LP-nrk): the directory the
commands start in, the shell's reserved words, the programs that run dbt for a command, and the
templates of the reader's tool, each named as that tool names it."""

from __future__ import annotations

import time

import pytest

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.shell import (
    BUNDLE_REFERENCE,
    DBT_NAME,
    GITHUB_EXPRESSION,
    commands_in_shell,
    commands_with_directories,
    executed,
    find_dbt_in_argv,
    find_dbt_in_shell,
    from_environment,
    mentions_dbt,
    parse_dbt_argv,
    quotes_dbt,
    runs_a_dbt_module,
    runs_a_variable,
    shell_command_at,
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


class TestOtherNamesForDbt:
    """dbt Fusion's ``dbtf``, and dbt run as a Python module (LP-s0tz)."""

    @pytest.mark.parametrize(
        "text",
        [
            "dbtf build -s a",
            "/home/runner/.local/bin/dbtf build -s a",
            "uv run dbtf build -s a",
            "python -m dbt build -s a",
            "python -m dbt.cli.main build -s a",
            "python3 -m dbt.cli.main build -s a",
            "/opt/venv/bin/python3.12 -m dbt.cli.main build -s a",
            "uv run python -m dbt.cli.main build -s a",
            "cd dbt && python -m dbt.cli.main build -s a",
        ],
    )
    def test_it_is_read_as_dbt(self, text):
        inv = one(text)
        assert (inv.command, inv.select, inv.unknown_fields) == ("build", ["a"], {})

    def test_in_a_command_given_as_words(self):
        [inv] = find_dbt_in_argv(["python", "-m", "dbt.cli.main", "run", "-s", "a"])
        assert (inv.command, inv.select) == ("run", ["a"])
        [inv] = find_dbt_in_argv(["dbtf", "run", "-s", "a"])
        assert (inv.command, inv.select) == ("run", ["a"])

    @pytest.mark.parametrize(
        "text",
        [
            "python -m dbt_runner build -s a",
            "python -m dbt.cli build -s a",
            "python -m dbtf build -s a",
            "python build.py -m dbt",
            "pythonic -m dbt build",
            "dbtfx build -s a",
            "echo dbtf build -s a",
        ],
    )
    def test_what_is_not(self, text):
        assert find_dbt_in_shell(text) == ([], None)

    def test_the_module_check(self):
        assert runs_a_dbt_module(["python", "-m", "dbt"])
        assert runs_a_dbt_module(["C:\\Python312\\Python.exe", "-m", "dbt.cli.main", "run"])
        assert not runs_a_dbt_module(["python", "dbt"])
        assert not runs_a_dbt_module(["python", "-c", "dbt"])

    def test_it_mentions_dbt(self):
        assert mentions_dbt("dbtf build") and mentions_dbt("uv run dbtf.exe build")
        assert not mentions_dbt("dbtfx build")
        assert find_dbt_in_shell("dbtf run 'unterminated") == (
            [],
            "shell command mentions dbt but could not be tokenised",
        )
        assert DBT_NAME.search("run_dbtf") and DBT_NAME.search("dbtf")
        assert not DBT_NAME.search("dbtfx")

    @pytest.mark.parametrize(
        ("code", "names"),
        [
            ('subprocess.run(["dbt", "run"])', True),
            ("subprocess.run(['dbtf', 'build'])", True),
            ('subprocess.run(["/opt/venv/bin/dbt", "run"])', True),
            ('subprocess.run(["dbt-ol", "run"])', True),
            ('subprocess.run(["dbt.exe", "run"])', True),
            ('open("dbt_project.yml")', False),
            ('subprocess.run(["dbtx", "run"])', False),
            ('subprocess.run(["make", "dbt-build"])', False),
        ],
    )
    def test_a_string_in_code_that_is_dbt(self, code, names):
        assert quotes_dbt(code) is names


class TestResourceTypeFlags:
    """``--resource-type`` and ``--exclude-resource-type``, with one value or more, and the
    variables dbt reads them from (LP-tsrw)."""

    @pytest.mark.parametrize(
        ("text", "given", "left_out"),
        [
            ("dbt build --resource-type test -s a", ["test"], []),
            ("dbt build --resource-types test unit_test -s a", ["test", "unit_test"], []),
            (
                "dbt build --resource-type test --resource-type unit_test -s a",
                ["test", "unit_test"],
                [],
            ),
            ("dbt build --resource-type=TEST -s a", ["test"], []),
            ("dbt build --resource-type 'test unit_test' -s a", ["test", "unit_test"], []),
            ("dbt build -s a --exclude-resource-type model", [], ["model"]),
            ("dbt build -s a --exclude-resource-types model seed", [], ["model", "seed"]),
            ("dbt test -s a --resource-type unit_test", ["unit_test"], []),
            ("DBT_RESOURCE_TYPES=test dbt build -s a", ["test"], []),
            (
                "export DBT_EXCLUDE_RESOURCE_TYPES='unit_test seed' && dbt build -s a",
                [],
                ["unit_test", "seed"],
            ),
            ("DBT_RESOURCE_TYPES=model dbt build --resource-type test -s a", ["test"], []),
            ("DBT_RESOURCE_TYPES= dbt build -s a", [], []),
        ],
    )
    def test_what_it_runs(self, text, given, left_out):
        inv = one(text)
        assert (inv.resource_types, inv.exclude_resource_types) == (given, left_out)
        assert (inv.select, inv.unknown_fields) == (["a"], {})

    def test_its_values_end_at_the_next_flag(self):
        inv = one("dbt build --resource-type test unit_test --select a b --exclude c")
        assert (inv.resource_types, inv.select, inv.exclude) == (
            ["test", "unit_test"],
            ["a", "b"],
            ["c"],
        )

    @pytest.mark.parametrize(
        ("text", "category"),
        [
            ("dbt build --resource-type $TYPES -s a", UnknownCategory.NOT_LITERAL),
            ('dbt build --resource-type "${TYPES}" -s a', UnknownCategory.NOT_LITERAL),
            ("dbt build --exclude-resource-type {{ params.t }} -s a", UnknownCategory.JINJA),
            ("dbt build --resource-type tests -s a", UnknownCategory.UNSUPPORTED_SELECTOR),
            ("dbt build --exclude-resource-type all -s a", UnknownCategory.UNSUPPORTED_SELECTOR),
            ("DBT_RESOURCE_TYPES=$T dbt build -s a", UnknownCategory.NOT_LITERAL),
        ],
    )
    def test_one_it_cannot_tell(self, text, category):
        inv = one(text)
        [key] = inv.unknown_fields
        assert key in ("resource_types", "exclude_resource_types")
        assert inv.categories[key] is category

    @pytest.mark.parametrize(
        "text",
        [
            "dbt run --resource-type test -s a",
            "dbt run --resource-type $T -s a",
            "DBT_RESOURCE_TYPES=$T dbt run -s a",
            "dbt seed --exclude-resource-type seed -s a",
        ],
    )
    def test_a_command_that_takes_none_is_read_as_its_own(self, text):
        inv = one(text)
        assert (inv.resource_types, inv.exclude_resource_types, inv.unknown_fields) == ([], [], {})
        assert inv.select == ["a"]

    def test_the_environment_the_reader_gives(self):
        inv = parse_dbt_argv(["build", "-s", "a"])
        from_environment(
            inv, {"DBT_EXCLUDE_RESOURCE_TYPES": "unit_test", "DBT_INDIRECT_SELECTION": "cautious"}
        )
        assert (inv.exclude_resource_types, inv.indirect_selection) == (["unit_test"], "cautious")
        unread = parse_dbt_argv(["build", "-s", "a"])
        from_environment(unread, {"DBT_RESOURCE_TYPES": None})
        assert unread.unknown_fields == {"resource_types": "DBT_RESOURCE_TYPES is not literal"}
        flagged = parse_dbt_argv(["build", "--resource-type", "model", "-s", "a"])
        from_environment(flagged, {"DBT_RESOURCE_TYPES": "test"})
        assert flagged.resource_types == ["model"]


class TestIndirectSelection:
    """``--indirect-selection``, or the variable dbt reads it from (LP-ishc)."""

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("dbt test -s a", None),
            ("dbt test --indirect-selection cautious -s a", "cautious"),
            ("dbt --indirect-selection=Empty build -s a", "empty"),
            ("dbt test --indirect-selection empty --indirect-selection cautious", "cautious"),
            ("DBT_INDIRECT_SELECTION=cautious dbt test -s a", "cautious"),
            ("env DBT_INDIRECT_SELECTION=BUILDABLE uv run dbt test", "buildable"),
            ("DBT_INDIRECT_SELECTION=cautious dbt test --indirect-selection eager", "eager"),
            ("DBT_INDIRECT_SELECTION=empty DBT_ENGINE_INDIRECT_SELECTION=cautious dbt test",)
            + ("cautious",),
            ("DBT_INDIRECT_SELECTION= dbt test", None),  # as if it were not set
            ("export DBT_INDIRECT_SELECTION=cautious\ncd x && dbt test", "cautious"),
            ("export DBT_INDIRECT_SELECTION=empty; DBT_INDIRECT_SELECTION=eager dbt test", "eager"),
            ("DBT_INDIRECT_SELECTION=cautious bash -c 'dbt test'", "cautious"),
            ("DBT_INDIRECT_SELECTION=cautious true; dbt test", None),  # for that command alone
            (
                "DBT_INDIRECT_SELECTION=cautious docker run img dbt test",
                None,
            ),  # not the container's
            ("DBT_TARGET=cautious dbt test", None),
            ("DBT_INDIRECT_SELECTION=cautious dbt run", None),  # it runs no test
        ],
    )
    def test_where_it_is_given(self, text, expected):
        found, err = find_dbt_in_shell(text)
        assert err is None
        assert [i.indirect_selection for i in found] == [expected]
        assert found[0].unknown_fields == {}

    @pytest.mark.parametrize(
        ("text", "reason"),
        [
            ("dbt test --indirect-selection $X", "shell variable in --indirect-selection: $X"),
            ("DBT_INDIRECT_SELECTION=$X dbt test", "shell variable in DBT_INDIRECT_SELECTION: $X"),
            (
                "dbt test --indirect-selection {{ params.x }}",
                "Jinja template in --indirect-selection: {{ params.x }}",
            ),
        ],
    )
    def test_one_that_is_not_known(self, text, reason):
        assert one(text).unknown_fields == {"indirect_selection": reason}
        # and which decides nothing for a command that runs no test
        assert one(text.replace("dbt test", "dbt run")).unknown_fields == {}

    def test_many_assignments_take_time_in_proportion(self):
        text = "\n".join(f"export A{i}=1\nB{i}=2 dbt test" for i in range(4000))
        started = time.perf_counter()
        found, _ = find_dbt_in_shell("export DBT_INDIRECT_SELECTION=empty\n" + text)
        assert {i.indirect_selection for i in found} == {"empty"} and len(found) == 4000
        assert time.perf_counter() - started < 10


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

    def test_of_a_flag_given_twice_dbt_takes_the_last(self):
        """As click does, whether either is known or not."""
        inv = one("dbt run --project-dir {{ a }} --project-dir b --target $X -t {{ t }} -t prod")
        assert (inv.project_dir, inv.target) == ("b", "prod")
        assert (inv.unknown_fields, inv.categories, inv.templated) == ({}, {}, {})
        inv = one("dbt run --selector a --selector={{ b }} --project-dir a --project-dir $B")
        assert (inv.selector, inv.project_dir) == (None, None)
        assert inv.unknown_fields == {
            "selector": "Jinja template in --selector: {{ b }}",
            "project_dir": "shell variable in --project-dir: $B",
        }
        assert inv.templated == {"selector": "{{ b }}"}

    def test_what_decides_nothing_about_the_nodes_is_set_aside(self):
        """A reader says when it is known; what the parser could not tell of the rest stays."""
        inv = one("dbt run -s {{ m }} --target {{ t }} --profiles-dir={{ p }}/x --selector {{ s }}")
        assert inv.templated == {
            "target": "{{ t }}",
            "profiles_dir": "{{ p }}/x",
            "selector": "{{ s }}",
        }
        assert inv.set_aside("the DAG runs") is True
        assert inv.notes == [
            "--target is known only when the DAG runs",
            "--profiles-dir is known only when the DAG runs",
        ]
        assert set(inv.unknown_fields) == set(inv.categories) == {"select", "selector"}
        assert inv.set_aside("the DAG runs") is False and len(inv.notes) == 2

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


def directories(text: str, templates=GITHUB) -> list[tuple[str, str | None]]:
    return [(words[0], here) for words, here in commands_with_directories(text, templates)]


class TestWhereEachCommandRuns:
    """Where each command of a script runs, from where it starts (LP-8jmx)."""

    def test_a_cd_moves_the_commands_after_it(self):
        assert directories("cd dbt && ./run.sh; cd ../ci/./x\nmake") == [
            ("cd", "."),
            ("./run.sh", "dbt"),
            ("cd", "dbt"),
            ("make", "ci/x"),
        ]

    def test_a_cd_to_a_path_from_the_root(self):
        assert directories("cd /opt/dbt; ./run.sh") == [("cd", "."), ("./run.sh", "/opt/dbt")]

    def test_an_option_of_cd_is_not_where_it_goes(self):
        assert directories("cd -P dbt; ./run.sh")[1] == ("./run.sh", "dbt")

    def test_popd_goes_back_to_where_pushd_was(self):
        found = directories("pushd dbt; pushd x; popd; ./a.sh; popd; ./b.sh")
        assert found[3:] == [("./a.sh", "dbt"), ("popd", "dbt"), ("./b.sh", ".")]

    @pytest.mark.parametrize(
        "move",
        [
            "cd $DBT_HOME",
            "cd ${{ inputs.dir }}",
            "cd",
            "cd ~/dbt",
            "cd -",
            "cd dbt-*",
            "cd `dirname $0`",
            "cd a b",
            "popd",
            "pushd dbt && popd +1",
            "pushd +1",
        ],
    )
    def test_after_a_move_to_a_place_not_known(self, move):
        assert directories(f"{move}; cd dbt; ./run.sh")[-1] == ("./run.sh", None)


class TestAShellsOptions:
    """A shell's command string comes after its options, which may be grouped, set one by one or
    name an option of their own: ``-cx``, ``-e -x -c``, ``-euo pipefail -c`` (LP-x29). Only -c,
    -lc and -ec were read, so ``cmds=["/bin/bash", "-cx"]`` hid its dbt command."""

    @pytest.mark.parametrize(
        "words, at",
        [
            (["bash", "-c", "x"], 2),
            (["bash", "-cx", "x"], 2),
            (["bash", "-xc", "x"], 2),
            (["bash", "-lc", "x"], 2),
            (["sh", "-e", "-x", "-c", "x"], 4),
            (["bash", "-euo", "pipefail", "-c", "x"], 4),
            (["bash", "-o", "pipefail", "-c", "x"], 4),
            (["bash", "--login", "-c", "x"], 3),
            (["bash", "+x", "-c", "x"], 3),
        ],
    )
    def test_the_command_string_is_after_the_options(self, words, at):
        assert shell_command_at(words) == at

    @pytest.mark.parametrize(
        "words",
        [
            ["bash", "script.sh"],
            ["bash", "-x", "script.sh"],
            ["bash", "-c"],
            ["bash", "-oc", "pipefail", "x"],
            ["bash", "--rcfile", "f", "-c", "x"],
            ["bash", "--", "-c", "x"],
            ["bash", "+c", "x"],
        ],
    )
    def test_there_is_none_without_a_c_the_shell_reads_as_one(self, words):
        assert shell_command_at(words) is None

    @pytest.mark.parametrize(
        "argv",
        [
            ["/bin/bash", "-cx"],
            ["bash", "-xc"],
            ["sh", "-e", "-c"],
            ["bash", "-euo", "pipefail", "-c"],
        ],
    )
    def test_a_pods_cmds_and_arguments(self, argv):
        (inv,) = find_dbt_in_argv([*argv, "dbt run --select orders --project-dir dbt_demo"])
        assert (inv.command, inv.select, inv.project_dir) == ("run", ["orders"], "dbt_demo")

    def test_a_shell_in_a_shell(self):
        assert one("bash -ex -c 'dbt build --select orders'").select == ["orders"]


def read(text: str, env: dict[str, str] | None = None, cwd: str | None = None):
    """The one dbt command of ``text``, as the shell would run it."""
    found, err = find_dbt_in_shell(text, cwd, env=env)
    assert err is None
    (inv,) = found
    return inv


SELECTION = "shell variable in --select"


class TestVariablesTheScriptSets:
    """A variable the same script assigns is read with its values (LP-vbch)."""

    def test_flags_that_select_nothing_leave_the_selection_as_it_is(self):
        """F1's script: a flag that may be set or empty, and flags made of others."""
        inv = read(
            'FULL_REFRESH_FLAG=""\n'
            'if [ "${V}" = "true" ]; then\n  FULL_REFRESH_FLAG="--full-refresh"\nfi\n'
            'COMMON="--profiles-dir ${P} --project-dir dbt/shop --target ${T}"\n'
            "dbt build \\\n  --select path:models/staging \\\n  ${COMMON} \\\n"
            "  ${FULL_REFRESH_FLAG}"
        )
        assert (inv.select, inv.project_dir, inv.unknown_fields) == (
            ["path:models/staging"],
            "dbt/shop",
            {},
        )
        assert inv.notes == [
            "read as the script sets them: $COMMON and $FULL_REFRESH_FLAG",
            "each of the 2 ways the script may set $FULL_REFRESH_FLAG reads the same",
        ]
        assert inv.raw.endswith("${COMMON} ${FULL_REFRESH_FLAG}")  # as it is written

    @pytest.mark.parametrize(
        ("text", "select"),
        [
            ('SEL="orders customers"\ndbt run --select $SEL', ["orders", "customers"]),
            ("M=orders; dbt run -s stg_$M ${M}+", ["stg_orders", "orders+"]),
            ("X=; dbt run -s ${X:-orders}", ["orders"]),
            ('A=orders; B="--select $A"; dbt run $B', ["orders"]),
            ('ARGS="-s a"\nif c; then ARGS="$ARGS --full-refresh"; fi\ndbt run $ARGS', ["a"]),
            ("export SEL=orders\ndbt run -s $SEL", ["orders"]),
            ('F="-s a"; f() { dbt run $F; }; f', ["a"]),
            ('S="-s a"; dbt run $S; S="-s b"', ["a"]),
        ],
    )
    def test_a_value_set_for_sure_before_the_command(self, text, select):
        inv = read(text)
        assert (inv.select, inv.unknown_fields) == (select, {})
        assert inv.notes[0].startswith("read as the script sets")

    def test_each_command_reads_what_was_set_last(self):
        found, _ = find_dbt_in_shell('S="-s a"; dbt run $S; S="-s b"; dbt run $S')
        assert [inv.select for inv in found] == [["a"], ["b"]]

    @pytest.mark.parametrize(
        ("text", "variable"),
        [
            # values that select different nodes
            ("S=a\n[ -n x ] && S=b\ndbt run -s $S", "$S"),
            # it may be unset, or set where the script cannot see
            ("if c; then S=a; fi\ndbt run -s $S", "$S"),
            ("dbt run -s $S; S=a", "$S"),
            ("true && S=a; dbt run -s $S", "$S"),
            ("true &&\nS=a\ndbt run -s $S", "$S"),
            ("(S=a); dbt run -s $S", "$S"),
            ("f() { dbt run -s $S; }; S=a; f", "$S"),
            # set some other way
            ("S=$(cat models.txt); dbt run -s $S", "$S"),
            ("S=`cat models.txt`; dbt run -s $S", "$S"),
            ("N=$((1+2)); dbt run -s m_$N", "m_$N"),
            ("S=(a b); dbt run -s $S", "$S"),
            ("S=a; read S; dbt run -s $S", "$S"),
            ("S=a; S+=b; dbt run -s $S", "$S"),
            ("S=a; unset S; dbt run -s $S", "$S"),
            ("S=a; for S in b c; do true; done; dbt run -s $S", "$S"),
            ("S=a; declare -a S; dbt run -s $S", "$S"),
            ("S=a; source env.sh; dbt run -s $S", "$S"),
            ('S=a; eval "$X"; dbt run -s $S', "$S"),
            ("cat > .env <<EOF\nS=a\nEOF\ndbt run -s $S", "$S"),
            # in a loop, a later assignment comes before the command's next run
            ("S=a; for m in x y; do dbt run -s $S; S=b; done", "$S"),
            # an assignment in a function may run before the command
            ("set_it() { S=b; }; S=a; set_it; dbt run -s $S", "$S"),
            # a blank inside a word
            ('S="a b"; dbt run -s x_$S', "x_$S"),
        ],
    )
    def test_what_cannot_be_told_is_unknown_as_before(self, text, variable):
        inv = read(text)
        assert inv.select == []
        assert inv.unknown_fields == {"select": f"{SELECTION}: {variable}"}

    def test_a_flag_that_takes_a_variables_value_is_read(self):
        inv = read("P=dbt/shop; T=ci; dbt run --project-dir $P --target ${T}")
        assert (inv.project_dir, inv.target) == ("dbt/shop", "ci")

    def test_a_template_in_a_value_is_named_as_a_template(self):
        inv = read("S='{{ params.models }}'\ndbt run --select $S")
        assert inv.unknowns() == [
            (UnknownCategory.JINJA, "Jinja template in --select: {{ params.models }}")
        ]

    def test_a_cd_reads_it_too(self):
        inv = read("D=dbt/shop; cd $D && dbt run", cwd="repo")
        assert inv.cwd == "repo/dbt/shop"
        assert inv.notes == ["the working directory is read as the script sets it: $D"]
        assert read("cd $D && dbt run", cwd="repo").cwd is None

    def test_too_many_ways_are_not_tried(self):
        """Five flags that may each be set or empty make 32 ways: only what holds one value is
        read."""
        sets = "".join(f'F{i}=""\nif c; then F{i}="--full-refresh"; fi\n' for i in range(5))
        flags = " ".join(f"$F{i}" for i in range(5))
        inv = read(f"{sets}P=shop\ndbt run --project-dir $P -s a {flags}")
        assert inv.project_dir == "shop"
        assert inv.unknown_fields == {"select": f"{SELECTION}: $F4"}

    def test_a_long_chain_of_values_takes_time_in_proportion(self):
        text = 'A="-s a"\n' + "".join('A="$A --full-refresh"\n' for _ in range(4000))
        started = time.perf_counter()
        inv = read(text + "dbt run $A")
        assert inv.select == [] and "arguments" in inv.unknown_fields
        assert time.perf_counter() - started < 10


class TestTheEnvironmentTheReaderGives:
    """What the reader's tool sets a variable to fills it in, unless the script sets it."""

    def test_it_fills_in_a_flag(self):
        inv = read("dbt run --project-dir $DBT_PROJECT_DIR -s a", env={"DBT_PROJECT_DIR": "/app"})
        assert (inv.project_dir, inv.unknown_fields) == ("/app", {})
        assert inv.environment_read == ["DBT_PROJECT_DIR"]
        assert inv.notes == ["read as the environment sets it: $DBT_PROJECT_DIR"]

    def test_through_a_value_the_script_makes_of_it(self):
        inv = read('C="--project-dir ${DIR}"\ndbt run $C -s a', env={"DIR": "/app"})
        assert (inv.project_dir, inv.environment_read) == ("/app", ["DIR"])

    def test_the_script_sets_it_over_the_environment(self):
        inv = read("DIR=/b\ndbt run --project-dir $DIR", env={"DIR": "/a"})
        assert (inv.project_dir, inv.environment_read) == ("/b", [])

    @pytest.mark.parametrize(
        "text",
        ["dbt run -s '$M'", "dbt run -s \\$M", "dbt run -s 'a $M'", "M=b; dbt run -s '$M'"],
    )
    def test_a_dollar_the_shell_takes_as_itself_is_not_filled_in(self, text):
        """Between single quotes, or after a backslash, ``$M`` is the text itself (LP-ur9p)."""
        inv = read(text, env={"M": "orders"})
        assert (inv.environment_read, inv.notes) == ([], [])
        assert inv.unknown_fields["select"].startswith(SELECTION)

    def test_between_double_quotes_it_is(self):
        inv = read('dbt run -s "$M" "it\'s"', env={"M": "orders"})
        assert (inv.select, inv.environment_read) == (["orders", "it's"], ["M"])

    def test_a_template_in_it_is_not_read(self):
        inv = read("dbt run --project-dir $DIR", env={"DIR": "{{ var.value.dir }}"})
        assert inv.unknown_fields == {"project_dir": "shell variable in --project-dir: $DIR"}

    def test_a_readers_placeholder_is_never_filled_in(self):
        """``${DIR}`` that stands for what a DAG file read when it was parsed is not the shell's
        variable, whatever the script or the environment sets it to."""
        found, _ = find_dbt_in_shell(
            "DIR=/b; dbt run --project-dir ${DIR}", env={"DIR": "/a"}, unread=["DIR"]
        )
        assert found[0].unknown_fields == {"project_dir": "shell variable in --project-dir: ${DIR}"}
        (inv,) = find_dbt_in_argv(
            ["bash", "-c", "dbt run --project-dir ${DIR}"], env={"DIR": "/a"}, unread=["DIR"]
        )
        assert inv.project_dir is None

    def test_a_shell_it_starts_and_a_pods_argv_read_it(self):
        env = {"DIR": "/app"}
        assert read("bash -c 'dbt run --project-dir $DIR'", env=env).project_dir == "/app"
        (inv,) = find_dbt_in_argv(["bash", "-lc", "dbt run --project-dir $DIR"], env=env)
        assert inv.project_dir == "/app"
        # an argv's own words are not expanded
        (inv,) = find_dbt_in_argv(["dbt", "run", "--project-dir", "$DIR"], env=env)
        assert inv.project_dir is None


class TestWhatTheShellRuns:
    """The parser reads what the shell runs, for every reader: not a comment, nor the text of a
    file a here-document writes (LP-eh19). Before, only GitHub Actions passed a script through
    ``executed`` first."""

    def test_an_apostrophe_in_a_comment_opens_no_quote(self):
        found, err = find_dbt_in_shell("# don't run in dev\ndbt run --select a\n# it's done")
        assert err is None and [(i.command, i.select) for i in found] == [("run", ["a"])]

    def test_a_here_document_that_writes_a_file_runs_nothing(self):
        assert find_dbt_in_shell("cat <<EOF > f\ndbt test\nEOF") == ([], None)

    def test_one_given_to_a_shell_runs(self):
        assert one("bash <<EOF\ndbt build -s b\nEOF").select == ["b"]

    @pytest.mark.parametrize(
        ("text", "select"),
        [
            ("dbt run -s a  # the nightly models", ["a"]),
            ("echo '# not a comment' && dbt run -s b", ["b"]),
            ('dbt run -s c --vars "{x: #1}"', ["c"]),
        ],
    )
    def test_a_comment_ends_the_line_and_a_quoted_hash_is_text(self, text, select):
        assert one(text).select == select

    def test_a_shell_it_starts_reads_its_script_the_same_way(self):
        """The inner script's comment is the inner shell's: before, its apostrophe left the
        script impossible to tokenise."""
        assert one('bash -c "dbt run -s d  # don\'t"').select == ["d"]
