"""The workflows the GitHub Actions reader's tests read: one for each pattern it supports and one
for each unknown (task 10.8). Kept apart from the tests, so that each is also validated against
the pinned schema of a workflow file (``test_workflow_schema.py``)."""

from __future__ import annotations

from dataclasses import dataclass

from github_support import ACTION, CALLED, WORKFLOW, build, composite, workflow

ORDERS = ["orders"]
STAGING = ["stg_customers", "stg_orders"]
ON_CALL = "on: {workflow_call: {inputs: {models: {type: string}}}}\n"


@dataclass(frozen=True)
class Runs:
    """A workflow whose job ``build`` runs these models, each command's in order."""

    files: dict[str, str]
    runs: list[list[str]]
    confidence: str = "inferred"
    note: str | None = None
    file: str = WORKFLOW  # where the first command is
    needle: str | None = None  # the text on its step's first line


def one(steps: str, *runs: list[str], job: str = "", **more) -> Runs:
    top = {k: more.pop(k) for k in ("on", "top") if k in more}
    return Runs({WORKFLOW: build(steps, job, **top)}, list(runs) or [ORDERS], **more)


SUPPORTED: dict[str, Runs] = {
    "a run: in the job's working directory": one("- run: dbt run -s orders\n"),
    "a step's working-directory": one(
        "- run: dbt run -s orders\n  working-directory: ./dbt/\n",
        job="defaults: {run: {working-directory: other}}\n",
    ),
    "the workflow's defaults.run": Runs(
        {
            WORKFLOW: workflow(
                "build:\n  runs-on: x\n  steps:\n    - run: dbt run -s orders\n",
                top="defaults: {run: {working-directory: dbt}}\n",
            )
        },
        [ORDERS],
    ),
    "cd in the script": one(
        "- run: |\n    cd dbt\n    dbt run -s orders\n", job="defaults: {run: {shell: bash}}\n"
    ),
    "--project-dir from the repository's root": one(
        "- run: dbt run -s orders --project-dir dbt\n",
        job="defaults: {run: {shell: bash}}\n",
    ),
    "several commands in one script": one(
        """
        - name: Build
          run: |
            # Don't build the marts twice
            dbt deps
            dbt run --select staging &&
              dbt run --select orders
        """,
        [],
        STAGING,
        ORDERS,
        needle="- name: Build",
    ),
    "a retry of the job's own commands": one(
        "- run: dbt run -s staging\n- run: dbt retry\n  if: failure()\n- run: dbt run -s orders\n",
        STAGING,
        [],
        ORDERS,
    ),
    "a dbt run through uv, poetry or python": one(
        """
        - run: uv run dbt run -s orders
        - run: poetry run dbt run -s orders
        - run: python -m dbt run -s orders
        """,
        ORDERS,
        ORDERS,
        ORDERS,
    ),
    "env: in the step": one(
        '- run: dbt run -s "$MODELS"\n  env: {MODELS: orders}\n',
        confidence="heuristic",
        note="read with what env: sets in the file",
    ),
    "env: in the job, as an expression": one(
        "- run: dbt run -s ${{ env.MODELS }}\n",
        job="env: {MODELS: orders}\n",
        confidence="heuristic",
        note="read with what env: sets in the file",
    ),
    "env: in the workflow, inside another": one(
        "- run: dbt run $ARGS\n  env: {ARGS: '--select ${{ env.MODELS }}'}\n",
        top="env: {MODELS: orders}\n",
        confidence="heuristic",
    ),
    "working-directory from env:": one(
        "- run: dbt run -s orders\n  working-directory: ${{ env.DIR }}\n",
        top="env: {DIR: dbt}\n",
        confidence="heuristic",
    ),
    "DBT_PROJECT_DIR in env:": one(
        "- run: dbt run -s orders\n",
        job="defaults: {run: {shell: bash}}\nenv: {DBT_PROJECT_DIR: dbt}\n",
        confidence="heuristic",
        note="project dir from env DBT_PROJECT_DIR",
    ),
    "which tests run, in env:": one(
        "- run: dbt build -s orders\n- run: dbt test -s orders\n"
        "- run: dbt test -s orders --indirect-selection eager\n",
        ORDERS,
        [],
        ORDERS,
        job="defaults: {run: {working-directory: dbt}}\nenv: {DBT_INDIRECT_SELECTION: empty}\n",
        confidence="heuristic",
        note="indirect selection from env",
    ),
    "which tests run, for a command that runs none": one(
        "- run: dbt run -s orders --indirect-selection ${{ matrix.tests }}\n",
        job="strategy: {matrix: {tests: [eager, cautious]}}\n"
        "defaults: {run: {working-directory: dbt}}\n"
        "env: {DBT_INDIRECT_SELECTION: '${{ vars.TESTS }}'}\n",
    ),
    "a target known only at run time": one(
        "- run: dbt run -s orders --target ${{ inputs.target }}\n",
        on="on: {workflow_dispatch: {inputs: {target: {type: string}}}}\n",
        confidence="heuristic",
        note="--target is known only when the workflow runs",
    ),
    "a step under a condition": one(
        "- run: dbt run -s orders\n  if: github.ref == 'refs/heads/main'\n",
        note="only if github.ref == 'refs/heads/main'",
    ),
    "steps that run together": one(
        "- parallel:\n    - run: dbt run -s orders\n    - run: dbt run -s staging\n",
        ORDERS,
        STAGING,
    ),
    "a PowerShell step": one(
        "- run: dbt run -s orders\n  shell: pwsh\n",
        confidence="heuristic",
        note="a pwsh script, read as a POSIX shell's",
    ),
    "a local composite action": Runs(
        {
            WORKFLOW: build("- uses: ./.github/actions/dbt\n"),
            ACTION: composite("- run: cd dbt && dbt run -s orders\n  shell: bash\n"),
        },
        [ORDERS],
        file=ACTION,
        needle="- run:",
    ),
    "a reusable workflow of the repository": Runs(
        {
            WORKFLOW: workflow("build:\n  uses: ./.github/workflows/build.yml\n"),
            CALLED: build("- run: dbt run -s orders\n", on=ON_CALL),
        },
        [ORDERS],
        file=CALLED,
        needle="- run:",
    ),
}


@dataclass(frozen=True)
class Unknown:
    """A workflow whose job ``build`` has this one unknown."""

    files: dict[str, str]
    label: str
    needle: str  # the text on the line that causes it
    reason: str  # words in it
    lineage: str  # the lineage.yml that answers it, with that line as {line}
    file: str = WORKFLOW


LINE = "acknowledged:\n  - {{file: .github/workflows/dbt.yml, line: {line}}}\n"
TASK = "acknowledged:\n  - {{dag_id: dbt.yml, task_id: build}}\n"
FILE = "acknowledged:\n  - {{file: .github/workflows/dbt.yml}}\n"
DECLARED = (
    "pipelines:\n  - pipeline_id: dbt.yml\n    tool: github_actions\n    tasks:\n"
    "      - {{task_id: build, transforms: [model.impact_shop.orders]}}\n"
)
MATRIX = "strategy: {matrix: {models: [staging, orders]}}\n"


def unknown(
    steps: str, label: str, needle: str, reason: str, lineage=LINE, job="", **top
) -> Unknown:
    return Unknown({WORKFLOW: build(steps, job, **top)}, label, needle, reason, lineage)


UNKNOWN: dict[str, Unknown] = {
    "an expression in a selection": unknown(
        "- run: dbt run -s ${{ github.event.inputs.models }}\n",
        "Jinja",
        "- run:",
        "GitHub Actions expression in --select",
    ),
    "a selection that matches nothing": unknown(
        "- run: dbt run -s order_count+ --project-dir dbt\n",
        "selects nothing",
        "- run:",
        "order_count+ matches nothing dbt runs in this manifest: was a model renamed",
    ),
    "a retry of another run": unknown(
        "- run: dbt retry --state previous\n",
        "unsupported selector",
        "- run:",
        "dbt retry runs again what failed, or was skipped, in an earlier run of dbt",
    ),
    "an expression as the arguments": unknown(
        "- run: dbt build ${{ vars.DBT_ARGS }}\n",
        "Jinja",
        "- run:",
        "${{ vars.DBT_ARGS }}",
    ),
    "a matrix over a selection": unknown(
        "- run: dbt run -s ${{ matrix.models }}\n",
        "loop or factory",
        "- run:",
        "${{ matrix.models }}",
        TASK,
        MATRIX,
    ),
    "a matrix through env:": unknown(
        "- run: dbt run -s $MODELS\n",
        "loop or factory",
        "- run:",
        "${{ matrix.models }}",
        LINE,
        MATRIX + "env: {MODELS: '${{ matrix.models }}'}\n",
    ),
    "a matrix over the project's folder": unknown(
        "- run: dbt run\n  working-directory: ${{ matrix.project }}\n",
        "loop or factory",
        "- run:",
        "GitHub Actions expression in working-directory: ${{ matrix.project }}",
        LINE,
        "strategy: {matrix: {project: [dbt, other]}}\n",
    ),
    "a folder the event gives": unknown(
        "- run: dbt run\n  working-directory: ${{ inputs.folder }}\n",
        "Jinja",
        "- run:",
        "GitHub Actions expression in working-directory: ${{ inputs.folder }}",
        on="on: {workflow_dispatch: {inputs: {folder: {type: string}}}}\n",
    ),
    "DBT_PROJECT_DIR from a variable": unknown(
        "- run: dbt run\n  env: {DBT_PROJECT_DIR: '${{ vars.PROJECT }}'}\n",
        "Jinja",
        "- run:",
        "GitHub Actions expression in DBT_PROJECT_DIR: ${{ vars.PROJECT }}",
    ),
    "which tests run, from a variable": unknown(
        "- run: dbt test -s orders\n  env: {DBT_INDIRECT_SELECTION: '${{ vars.TESTS }}'}\n",
        "Jinja",
        "- run:",
        "GitHub Actions expression in DBT_INDIRECT_SELECTION: ${{ vars.TESTS }}",
    ),
    "which tests run, from a matrix": unknown(
        "- run: dbt test -s orders --indirect-selection ${{ matrix.tests }}\n",
        "loop or factory",
        "- run:",
        "GitHub Actions expression in --indirect-selection: ${{ matrix.tests }}",
        LINE,
        "strategy: {matrix: {tests: [eager, cautious]}}\n",
    ),
    "a variable an earlier step sets": unknown(
        """
        - run: echo "MODELS=$(cat models.txt)" >> "$GITHUB_ENV"
        - run: dbt run -s $MODELS
        """,
        "value not known",
        "- run: dbt",
        "$MODELS",
        LINE,
        "env: {MODELS: orders}\n",
    ),
    "a shell variable no env: sets": unknown(
        '- run: dbt run -s "$MODELS"\n',
        "value not known",
        "- run:",
        "$MODELS",
    ),
    "an action in another repository": unknown(
        "- uses: acme/dbt-action@v1\n  with: {dbt_command: dbt run}\n",
        "call not followed",
        "- uses:",
        "the action acme/dbt-action@v1 runs dbt, and only a local action is followed",
        DECLARED,
    ),
    "an image that runs dbt": unknown(
        "- uses: docker://ghcr.io/dbt-labs/dbt-duckdb:1.12\n  with: {args: build}\n",
        "call not followed",
        "- uses:",
        "the action docker://ghcr.io/dbt-labs/dbt-duckdb:1.12 runs dbt",
    ),
    "a local action that is not composite": Unknown(
        {
            WORKFLOW: build("- uses: ./.github/actions/dbt\n"),
            ACTION: "name: dbt\ndescription: Runs dbt\nruns: {using: docker, image: Dockerfile}\n",
        },
        "call not followed",
        "- uses:",
        "the action ./.github/actions/dbt names dbt, and is not a composite action",
        LINE,
    ),
    "a local action that is not there": unknown(
        "- uses: ./.github/actions/run-dbt\n",
        "call not followed",
        "- uses:",
        "the action ./.github/actions/run-dbt is not in the workspace",
        FILE,
    ),
    "a second level of actions": Unknown(
        {
            WORKFLOW: build("- uses: ./.github/actions/outer\n"),
            ".github/actions/outer/action.yml": composite("- uses: ./.github/actions/dbt\n"),
            ACTION: composite("- run: dbt run\n  shell: bash\n"),
        },
        "call not followed",
        "- uses:",
        "calls are followed one level",
        TASK,
        ".github/actions/outer/action.yml",
    ),
    "a reusable workflow of another repository": Unknown(
        {WORKFLOW: workflow("build:\n  uses: acme/ci/.github/workflows/dbt.yml@v2\n")},
        "call not followed",
        "build:",
        "it runs the workflow acme/ci/.github/workflows/dbt.yml@v2, which is in another repository",
        DECLARED,
    ),
    "a reusable workflow that is not there": Unknown(
        {WORKFLOW: workflow("build:\n  uses: ./.github/workflows/run_dbt.yml\n")},
        "call not followed",
        "build:",
        "it runs the workflow ./.github/workflows/run_dbt.yml, which is not in the workspace",
        LINE,
    ),
    "a second level of workflows": Unknown(
        {
            WORKFLOW: workflow("build:\n  uses: ./.github/workflows/build.yml\n"),
            CALLED: workflow("inner:\n  uses: ./.github/workflows/inner.yml\n", on=ON_CALL),
            ".github/workflows/inner.yml": build("- run: dbt run\n", on=ON_CALL),
        },
        "call not followed",
        "inner:",
        "the workflow ./.github/workflows/inner.yml is run by the one the job calls",
        TASK,
        CALLED,
    ),
    "a script": unknown(
        "- run: ./scripts/run_dbt.sh orders\n",
        "shell script",
        "- run:",
        "the step runs a script; its contents are not analysed: ./scripts/run_dbt.sh orders",
        DECLARED,
    ),
    "Python that runs dbt": unknown(
        "- run: python scripts/run_dbt.py\n",
        "dbt from Python",
        "- run:",
        "the step runs Python, whose code is not analysed: python scripts/run_dbt.py",
    ),
    "a Python step": unknown(
        "- shell: python\n  run: |\n    from dbt.cli.main import dbtRunner\n"
        "    dbtRunner().invoke(['run'])\n",
        "dbt from Python",
        "- shell:",
        "the step is Python code that names dbt",
    ),
    "a task runner": unknown(
        "- run: make dbt-build\n",
        "other operator",
        "- run:",
        "the step names dbt, and no dbt command could be read in it",
    ),
    "an image of its own": unknown(
        "- run: docker run --rm acme/dbt-shop\n",
        "other operator",
        "- run:",
        "it may be in the image",
    ),
    "a shell the reader does not know": unknown(
        "- run: dbt run\n  shell: nu {0}\n",
        "other operator",
        "- run:",
        "its shell, nu, is not one the reader knows",
    ),
    "a command the step works out": unknown(
        "- run: $DBT run --project-dir dbt\n",
        "value not known",
        "- run:",
        "the command is known only when the workflow runs: $DBT run --project-dir dbt",
    ),
    "a job the workflow does not have": unknown(
        "- run: dbt run\n",
        "task order",
        "needs:",
        "it needs ghost, which is not a job of the workflow",
        LINE,
        "needs: ghost\n",
    ),
    "YAML that cannot be parsed": Unknown(
        {WORKFLOW: "on: push\njobs:\n  build: {steps: [{run: dbt run}\n"},
        "syntax error",
        "steps",
        "the YAML cannot be parsed",
        FILE,
    ),
}
