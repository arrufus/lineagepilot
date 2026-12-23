"""What a job's steps run (task 10.8): a workflow for each pattern the reader supports."""

from __future__ import annotations

import pytest
from github_patterns import SUPPORTED
from github_support import (
    ACTION,
    JOB,
    PIPELINE,
    WORKFLOW,
    S,
    build,
    composite,
    job,
    line_of,
    linked,
    out,
    read,
    reasons,
    runs,
    unknowns,
    workflow,
)

from lineagepilot_core.graph.model import Confidence, EdgeKind, Origin


class TestEachPattern:
    @pytest.mark.parametrize("name", list(SUPPORTED))
    def test_the_job_runs_its_models(self, repo, name):
        pattern = SUPPORTED[name]
        graph, scan = linked(repo, dict(pattern.files))
        found = [sorted(m for m in names) for names in runs(scan)]
        assert (found, reasons(job(scan))) == (pattern.runs, [])
        edges = out(graph, JOB)
        wanted = {m for names in pattern.runs for m in names}
        assert {n for kind, n in edges if kind is EdgeKind.ORCHESTRATES} == {
            f"{S}.{m}" for m in wanted
        }
        first = next(link for link in job(scan)["runs"] if link["resolved_nodes"])
        if pattern.note:
            assert pattern.note in first["notes"]
        edge = edges[(EdgeKind.ORCHESTRATES, f"{S}.{pattern.runs[-1][0]}")]
        evidence = edge.evidence[0]
        assert evidence.origin is Origin.GITHUB_WORKFLOW
        assert evidence.confidence is Confidence(pattern.confidence)
        assert evidence.location.path == f"../{pattern.file}"
        if pattern.needle:
            line = line_of(pattern.files[pattern.file], pattern.needle)
            assert evidence.location.start_line == line - 1


def read_steps(repo, steps: str, at: str = "", **more):
    return job(read(repo, build(steps, at, **more)))


# Steps that say dbt, or that run something, and run no dbt command
NOTHING = {
    "installing dbt": "- run: pip install dbt-duckdb==1.10\n",
    "installing dbt with python -m pip": "- run: python -m pip install dbt-core\n",
    "saying it": "- run: echo 'dbt run failed'\n",
    "a commit": "- run: git commit -m 'dbt run' && git push\n",
    "its image": "- run: docker build -t acme/dbt . && docker push acme/dbt\n",
    "setting it up": "- uses: acme/setup-dbt@v1\n",
    "dbt-labs's own actions": "- uses: dbt-labs/actions/parse-semver@v1.1.1\n",
    "a comment": "- run: |\n    # dbt run\n    true\n",
    "a profile it writes": "- run: |\n    cat > profiles.yml <<EOF\n    dbt run\n    EOF\n",
    "a step that never runs": "- run: dbt run\n  if: false\n",
    "a step turned off by an expression": "- run: dbt run\n  if: ${{ false }}\n",
    "steps together that never run": "- if: false\n  parallel: [{run: dbt run}]\n",
    "an action given dbt as text": "- uses: acme/slack@v1\n  with: {message: dbt run failed}\n",
    "an action given a command that is not dbt's": "- uses: acme/run@v1\n  with: {run: ls dbt}\n",
    "no steps": "[]\n",
    "steps that are not mappings": "- dbt run\n- 7\n- null\n- [run, dbt run]\n",
    "a run that is not text": "- run: {dbt: run}\n- uses: [acme/dbt]\n",
    # Named only in a secret, an nx project or a message in JavaScript (LP-xc0w)
    "a secret's name": "- run: python scripts/clean.py --project ${{ secrets.DBT_PROJECT }}\n",
    "an nx project's name": "- run: npx nx run dbt-shop:build --verbose\n",
    "a message of a github-script": (
        "- uses: actions/github-script@v7\n  with:\n    script: |\n"
        "      const said = all ? `Running dbt on ${n} warehouses` : 'Running dbt build';\n"
        "      core.info(`${said} for the pull request's head`);\n"  # not shell: cannot be split
    ),
}


class TestNothing:
    @pytest.mark.parametrize("name", list(NOTHING))
    def test_a_step_that_runs_no_dbt_adds_nothing(self, repo, name):
        record = read_steps(repo, NOTHING[name])
        assert (record["runs"], record["unknowns"], record["dbt"]) == ([], [], False)

    def test_a_job_that_never_runs_is_not_read(self, repo):
        record = read_steps(repo, "- run: dbt run\n", "if: false\n")
        assert (record["runs"], record["dbt"]) == ([], False)
        assert record["notes"] == ["its if: is false, so it never runs"]

    def test_a_workflow_that_only_installs_dbt_is_not_in_the_graph(self, repo):
        graph, _ = linked(repo, build(NOTHING["installing dbt"]))
        assert not [n for n in graph.nodes.values() if n.tool == "github_actions"]
        assert graph.readers["github_actions"].unlinked == 1

    def test_another_project_of_the_workspace_is_its_own_servers(self, repo):
        files = {
            WORKFLOW: build("- run: dbt run\n  working-directory: other\n"),
            "other/dbt_project.yml": "name: other\n",
        }
        record = job(read(repo, files))
        assert (record["runs"], record["dbt"]) == ([], False)

    def test_a_command_that_runs_no_node_is_never_an_unknown(self, repo):
        # Not its project, nor its arguments, can say more about the nodes: there are none
        steps = "- run: dbt debug --target ${{ inputs.target }} --project-dir ${{ inputs.dir }}\n"
        record = read_steps(repo, steps)
        assert reasons(record) == [] and [r["resolved_nodes"] for r in record["runs"]] == [[]]
        assert record["dbt"]


# A script's line that may run dbt, where no dbt command could be read, and the unknown it is
MAY_RUN_DBT = {
    "cd dbt && ./run.sh": "shell_script",
    "bash scripts/run_dbt.sh orders": "shell_script",
    "source ./dbt.sh": "shell_script",
    "./bin/run-dbt orders": "shell_script",
    "bash -c 'cd dbt && ./run.sh'": "shell_script",
    "pip install dbt-duckdb && python build.py": "python_dbt_call",
    "python -m dbt_runner": "python_dbt_call",
    "python -m dbt.cli run": "python_dbt_call",
    "ssh host 'cd /srv/dbt && dbt run'": "other_operator",
    "docker compose up dbt": "other_operator",
    "docker run acme/dbt-shop build": "other_operator",
    "just dbt build": "other_operator",
    "npx nx run shop:dbt-build": "other_operator",  # the target, not the project
    "timeout_wrapper dbt run": "other_operator",
    "conda run -n shop dbt build": None,  # read as a dbt command, or as one it does not know
    "su shop -c 'dbt run'": "other_operator",
    "${{ matrix.runner }} dbt run": "loop_or_factory",
    "${{ inputs.runner }} dbt run": "jinja",
}
# One that names dbt and runs none
RUNS_NO_DBT = [
    "echo dbt run",
    "git commit -m 'dbt run'",
    "docker push acme/dbt",
    "docker login -u dbt",
    "pip install dbt-duckdb",
    "conda install dbt",
    "ls dbt",
    "bash -c 'echo dbt'",
    "su shop -c 'ls dbt'",
    "cp -r dbt /tmp/dbt",
]


class TestOtherNamesForDbt:
    """dbt Fusion's ``dbtf``, and dbt run as a Python module (LP-s0tz)."""

    @pytest.mark.parametrize(
        "command",
        [
            "dbtf run --select orders",
            "python -m dbt.cli.main run --select orders",
            ".venv/bin/python3.12 -m dbt run --select orders",
        ],
    )
    def test_the_step_runs_dbt(self, repo, command):
        record = read_steps(repo, f"- run: {command}\n")
        assert ([link["resolved_nodes"] for link in record["runs"]], reasons(record)) == (
            [[f"{S}.orders"]],
            [],
        )


class TestResourceTypes:
    """``--resource-type``, and the variables dbt reads it from, cut what dbt build runs
    (LP-tsrw)."""

    def test_a_build_of_seeds_runs_no_model(self, repo):
        record = read_steps(repo, "- run: dbt build --resource-type seed --select orders\n")
        assert ([link["resolved_nodes"] for link in record["runs"]], reasons(record)) == ([[]], [])

    def test_the_environment_cuts_them_too(self, repo):
        steps = "- run: dbt build --select orders\n  env: {DBT_RESOURCE_TYPES: seed}\n"
        [link] = read_steps(repo, steps)["runs"]
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])
        assert "resource types from env DBT_RESOURCE_TYPES" in link["notes"]
        assert link["confidence"] == "heuristic"
        # Without its models, orders is linked by the tests that still run
        steps = "- run: dbt build --select orders\n  env: {DBT_EXCLUDE_RESOURCE_TYPES: model}\n"
        [link] = read_steps(repo, steps)["runs"]
        assert link["resolved_nodes"] == [f"{S}.orders"]

    def test_types_known_only_when_the_workflow_runs_are_unknown(self, repo):
        steps = "- run: dbt build --resource-type ${{ inputs.types }} --select orders\n"
        [link] = read_steps(repo, steps)["runs"]
        assert link["status"] == "unknown"


class TestWhatMayRunDbt:
    @pytest.mark.parametrize("line", list(MAY_RUN_DBT))
    def test_it_is_an_unknown_never_nothing(self, repo, line):
        steps = "- run: |\n    " + line + "\n"
        found = reasons(read_steps(repo, steps, "defaults: {run: {shell: bash}}\n"))
        if MAY_RUN_DBT[line] is not None:
            assert [c for c, _, _ in found] == [MAY_RUN_DBT[line]], found
        record = read_steps(repo, steps)
        assert record["dbt"]

    @pytest.mark.parametrize("line", RUNS_NO_DBT)
    def test_one_that_only_names_dbt_is_nothing(self, repo, line):
        record = read_steps(repo, "- run: |\n    " + line + "\n")
        assert (reasons(record), record["dbt"]) == ([], False)

    def test_beside_a_command_that_was_read_only_what_names_dbt_may(self, repo):
        steps = """
        - run: |
            ./scripts/install.sh
            dbt run -s orders
            python scripts/publish.py
            python scripts/after_dbt.py
        """
        found = reasons(read_steps(repo, steps))
        assert [reason for _, reason, _ in found] == [
            "the step runs Python, whose code is not analysed: python scripts/after_dbt.py"
        ]


class TestAFileTheStepRuns:
    """A file's name alone says nothing of what it runs: what is in the workspace says (LP-xc0w)."""

    STEP = "- run: python3 tests/test_dbt_vars.py\n"

    @pytest.mark.parametrize(
        ("code", "category"),
        [
            ("import yaml\nyaml.safe_load(open('dbt_project.yml'))\n", None),
            ("import subprocess\nsubprocess.run(['dbt', 'build'])\n", "python_dbt_call"),
            ("from dbt.cli.main import dbtRunner\n", "python_dbt_call"),
            (None, "python_dbt_call"),  # not in the workspace
        ],
    )
    def test_python_runs_dbt_if_its_code_may(self, repo, code, category):
        files = {WORKFLOW: build(self.STEP)}
        if code is not None:
            files["dbt/tests/test_dbt_vars.py"] = code  # the steps here start in dbt/
        scan = read(repo, files)
        assert [c for c, _, _ in reasons(job(scan))] == ([category] if category else [])
        # A change to the file is a change to what the workflow is read as
        assert ("dbt/tests/test_dbt_vars.py" in scan["hashes"]) is (code is not None)

    def test_or_if_it_is_given_dbt(self, repo):
        files = {
            WORKFLOW: build("- run: python3 tests/run.py dbt build\n"),
            "dbt/tests/run.py": "import sys, subprocess\nsubprocess.run(sys.argv[1:])\n",
        }
        assert [c for c, _, _ in reasons(job(read(repo, files)))] == ["python_dbt_call"]

    COMPOSE = (
        "services:\n"
        "  api: {image: acme/api}\n"
        "  transform: {image: acme/shop, command: [dbt, build]}\n"
        "  loader: {image: acme/load, environment: [DBT_PROJECT_DIR=/app/shop, MODE=1]}\n"
    )

    @pytest.mark.parametrize(
        ("run", "file", "services"),
        [
            (
                "docker compose up -d",
                "compose.yaml",
                [
                    "transform (its command names dbt)",
                    "loader (its environment sets DBT_PROJECT_DIR)",
                ],
            ),
            (
                "docker-compose up --build loader",
                "docker-compose.yml",
                ["loader (its environment sets DBT_PROJECT_DIR)"],
            ),
            (
                "docker compose -f ci/stack.yml up -d transform",
                "ci/stack.yml",
                ["transform (its command names dbt)"],
            ),
            ("docker compose up -d api", "compose.yaml", []),
            ("docker compose logs transform", "compose.yaml", []),
        ],
    )
    def test_docker_compose_may_start_services_that_run_dbt(self, repo, run, file, services):
        """What a step that does not name dbt starts, as its compose file says (LP-xc0w)."""
        files = {WORKFLOW: build(f"- run: {run}\n"), f"dbt/{file}": self.COMPOSE}
        found = reasons(job(read(repo, files)))
        if not services:
            assert found == []
            return
        [(category, reason, _)] = found
        assert category == "other_operator"
        assert reason == (
            f"the step starts services of dbt/{file} that may run dbt: {', '.join(services)}; "
            "what they run is not read"
        )

    def test_a_github_script_that_calls_dbt_may_run_it(self, repo):
        script = "await exec.exec('dbt', ['build'])"
        step = f'- uses: actions/github-script@v7\n  with: {{script: "{script}"}}\n'
        assert [c for c, _, _ in reasons(read_steps(repo, step))] == ["call_not_followed"]


class TestOpaque:
    def test_a_job_that_runs_a_script_with_nothing_said_of_dbt_is_counted(self, repo):
        text = workflow(
            """
            build:
              runs-on: x
              defaults: {run: {working-directory: dbt}}
              steps: [{run: dbt run -s orders}]
            publish:
              needs: build
              runs-on: x
              steps: [{run: python scripts/publish.py}]
            """
        )
        graph, scan = linked(repo, text)
        assert job(scan, "publish")["opaque"] and not job(scan)["opaque"]
        assert graph.readers["github_actions"].opaque_tasks == 1
        assert unknowns(graph) == []
        assert (EdgeKind.TASK_DEPENDS_ON, "github_actions:dbt.yml.publish") in out(graph, JOB)

    def test_it_is_counted_in_a_workflow_that_is_left_out_too(self, repo):
        """Nothing was said of such a workflow's scripts (LP-4dz6)."""
        text = workflow(
            """
            load: {runs-on: x, steps: [{run: python scripts/load.py}]}
            publish: {runs-on: x, steps: [{run: ./scripts/publish.sh}]}
            checkout: {runs-on: x, steps: [{uses: actions/checkout@v4}]}
            """
        )
        graph, _ = linked(repo, text)
        summary = graph.readers["github_actions"]
        assert (summary.pipelines, summary.unlinked, summary.opaque_tasks) == (0, 1, 2)
        assert unknowns(graph) == []

    @pytest.mark.parametrize(
        ("run", "counted"),
        [
            ("docker compose up -d", 1),
            ("docker-compose -f ci.yml run --rm loader", 1),
            ("podman run example/load", 1),
            ("docker exec db psql", 1),
            ("bash load.sh", 1),
            ("docker build . && npm run lint", 0),
            ("docker login", 0),
            ("docker " * 2_000, 0),
        ],
    )
    def test_a_container_is_not_read_either(self, repo, run, counted):
        graph, _ = linked(repo, workflow(f"load: {{runs-on: x, steps: [{{run: '{run}'}}]}}\n"))
        assert graph.readers["github_actions"].opaque_tasks == counted

    @pytest.mark.parametrize("more", ["", "dbt: {runs-on: x, steps: [{run: cd dbt && dbt run}]}\n"])
    def test_one_the_annotation_file_declares_is_not_counted(self, repo, more):
        """In a workflow that is in the graph, and in one that is left out."""
        text = workflow(
            "load: {runs-on: x, steps: [{run: python scripts/load.py}]}\n"
            "publish: {runs-on: x, steps: [{run: python scripts/publish.py}]}\n" + more
        )
        annotations = """
        pipelines:
          - pipeline_id: dbt.yml
            tool: github_actions
            tasks:
              - {task_id: publish, transforms: [model.impact_shop.orders]}
        """
        graph, _ = linked(repo, text, annotations)
        assert (EdgeKind.ORCHESTRATES, f"{S}.orders") in out(graph, f"{PIPELINE}.publish")
        assert graph.readers["github_actions"].opaque_tasks == 1


class TestWhatEnvSets:
    def test_only_the_command_it_changes_is_heuristic(self, repo):
        steps = """
        - run: |
            dbt run -s staging
            dbt run -s $MODELS
          env: {MODELS: orders}
        """
        first, second = read_steps(repo, steps)["runs"]
        assert (first["confidence"], second["confidence"]) == ("inferred", "heuristic")
        assert "read with what env: sets in the file" not in first["notes"]

    def test_the_innermost_wins(self, repo):
        steps = "- run: dbt run -s $MODELS\n  env: {MODELS: staging}\n"
        scan = read(repo, build(steps, "env: {MODELS: orders}\n", top="env: {MODELS: none}\n"))
        assert [sorted(r) for r in runs(scan)] == [["stg_customers", "stg_orders"]]

    @pytest.mark.parametrize(
        "run",
        [
            "dbt run -s '$MODELS'",  # single quotes: the text itself
            "MODELS=$(ls) && dbt run -s $MODELS",  # the script sets it
        ],
    )
    def test_what_the_shell_would_not_take_from_it_is_not_filled_in(self, repo, run):
        steps = f"- run: |\n    {run}\n  env: {{MODELS: orders}}\n"
        assert "orders" not in [m for names in runs(read(repo, build(steps))) for m in names]

    def test_a_step_before_it_can_set_it_again(self, repo):
        steps = """
        - run: dbt run -s $MODELS
        - run: echo "MODELS=staging" >> $GITHUB_ENV
        - run: dbt run -s $MODELS
        - run: dbt run -s $MODELS
          env: {MODELS: orders}
        """
        found = runs(read(repo, build(steps, "env: {MODELS: orders}\n")))
        assert found[0] == found[2] == ["orders"] and found[1][0] == "not_literal"

    @pytest.mark.parametrize(
        ("run", "value"),
        [
            ("dbt run -s ${MODELS:-staging}", "orders"),
            ("dbt run -s ${MODELS-staging}", "orders"),
            ("dbt run -s ${MODELS:-orders}", "''"),  # empty, so the default
        ],
    )
    def test_a_default_in_the_script_is_read_with_what_env_sets(self, repo, run, value):
        """The shell parser fills in what ``env:`` sets in the forms the file's own filling in
        leaves, as ``${X:-default}`` (LP-ur9p)."""
        [link] = read_steps(repo, f"- run: {run}\n  env: {{MODELS: {value}}}\n")["runs"]
        assert [uid.rsplit(".", 1)[1] for uid in link["resolved_nodes"]] == ["orders"]
        assert link["confidence"] == "heuristic"
        assert "read as the environment sets it: $MODELS" in link["notes"]

    @pytest.mark.parametrize(
        "steps",
        [
            # A secret, or another expression, is known only when the workflow runs
            "- run: dbt run -s ${MODELS:-orders}\n  env: {MODELS: '${{ secrets.M }}'}\n",
            # A step before it may set it again
            "- run: echo MODELS=a >> $GITHUB_ENV\n- run: dbt run -s ${MODELS:-orders}\n",
        ],
    )
    def test_what_is_not_known_there_is_not_filled_in(self, repo, steps):
        scan = read(repo, build(steps, "env: {MODELS: staging}\n"))
        [[category, reason]] = runs(scan)
        assert (category, reason) == (
            "not_literal",
            "shell variable in --select: ${MODELS:-orders}",
        )

    def test_a_value_with_the_shells_syntax_is_not_filled_in(self, repo):
        # The shell would not run a command that came from a variable's value
        steps = "- run: dbt run -s $MODELS\n  env: {MODELS: 'orders; dbt run'}\n"
        [[category, _]] = runs(read(repo, build(steps)))
        assert category == "not_literal"


class TestConditions:
    def test_a_jobs_condition_is_a_note_on_the_job(self, repo):
        graph, _ = linked(
            repo, build("- run: dbt run -s orders\n", "if: github.ref_name == 'main'\n")
        )
        assert graph.nodes[JOB].properties["notes"][0] == "only if github.ref_name == 'main'"

    def test_a_steps_condition_is_a_note_on_the_job_too(self, repo):
        graph, _ = linked(repo, build("- run: dbt run -s orders\n  if: success()\n"))
        assert "only if success()" in graph.nodes[JOB].properties["notes"]


class TestLocalActions:
    def test_the_action_sees_the_callers_env(self, repo):
        files = {
            WORKFLOW: build("- uses: ./.github/actions/dbt\n  env: {MODELS: orders}\n"),
            ACTION: composite("- run: dbt run --project-dir dbt -s $MODELS\n  shell: bash\n"),
        }
        assert runs(read(repo, files)) == [["orders"]]

    def test_the_action_does_not_start_in_the_callers_defaults(self, repo):
        # defaults.run are the workflow's: a composite action's steps start at the repository
        files = {
            WORKFLOW: build("- uses: ./.github/actions/dbt\n"),
            ACTION: composite("- run: dbt run\n  shell: bash\n"),
            "other/dbt_project.yml": "name: other\n",
        }
        [[category, _]] = runs(read(repo, files))
        assert category == "no_project"

    def test_a_job_has_the_action_that_runs_dbt_as_its_file_too(self, repo):
        files = {
            WORKFLOW: build("- uses: ./.github/actions/x\n- uses: ./.github/actions/dbt\n"),
            ".github/actions/x/action.yaml": composite("- run: 'true # ./x'\n  shell: bash\n"),
            ACTION: composite("- run: cd dbt && dbt run -s orders\n  shell: bash\n"),
        }
        graph, scan = linked(repo, files)
        assert job(scan)["code"] == ACTION
        node = graph.nodes[JOB]
        assert (node.file_path, node.patch_path) == (f"../{WORKFLOW}", f"../{ACTION}")
        assert READER_FILES <= set(scan["hashes"])

    def test_a_command_given_to_an_action_that_does_not_show_it_is_unknown(self, repo):
        files = {
            WORKFLOW: build("- uses: ./.github/actions/x\n  with: {command: dbt run}\n"),
            ".github/actions/x/action.yml": composite(
                "- run: ./run ${{ inputs.command }}\n  shell: bash\n"
            ),
        }
        [(category, reason, _)] = reasons(job(read(repo, files)))
        assert category == "call_not_followed" and "is given a dbt command" in reason

    def test_an_input_that_is_a_dbt_command_by_default_is_unknown_too(self, repo):
        files = {
            WORKFLOW: build("- uses: ./.github/actions/x\n"),
            ".github/actions/x/action.yml": composite(
                "- run: ./run ${{ inputs.command }}\n  shell: bash\n",
                "inputs: {command: {default: dbt build}, dir: {required: false}}\n",
            ),
        }
        [(category, _, _)] = reasons(job(read(repo, files)))
        assert category == "call_not_followed"

    def test_an_action_that_runs_no_dbt_adds_nothing(self, repo):
        files = {
            WORKFLOW: build("- uses: ./.github/actions/x\n"),
            ".github/actions/x/action.yml": composite("- run: ls ./\n  shell: bash\n"),
        }
        record = job(read(repo, files))
        assert (record["dbt"], record["code"]) == (False, None)

    @pytest.mark.parametrize("uses", ["./../../escape", "./../../../etc/dbt"])
    def test_one_outside_the_workspace_is_never_read(self, repo, uses):
        [(category, reason, _)] = reasons(
            job(read(repo, build(f"- uses: {uses}\n  with: {{command: dbt run}}\n")))
        )
        assert category == "call_not_followed" and "is not in the workspace" in reason


READER_FILES = {WORKFLOW, ACTION, ".github/actions/x/action.yaml"}
