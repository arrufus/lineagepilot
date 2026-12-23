"""The static evaluator: constant resolution and the Unknown cases, on small DAG sources written here."""

from __future__ import annotations

import shutil
import textwrap

import pytest
from airflow_support import SHOP, scan

HEADER = "from airflow import DAG\nfrom airflow.operators.bash import BashOperator\nimport os\nfrom pathlib import Path\n"


@pytest.fixture(scope="module")
def ws(tmp_path_factory):
    root = tmp_path_factory.mktemp("ws")
    shutil.copytree(SHOP, root / "dbt" / "shop")
    (root / "dags").mkdir()
    return root


def run(ws, body, name="t.py"):
    path = ws / "dags" / name
    path.write_text(HEADER + textwrap.dedent(body))
    return scan([str(path)], workspace=str(ws))


def cmd_link(res, task_id="t"):
    return next(l for l in res["links"] if l["task_id"] == task_id)


@pytest.mark.parametrize(
    "expr, models",
    [
        ('f"dbt run --select {SEL} --project-dir {P}"', ["stg_orders"]),
        ('"dbt run --select %s --project-dir %s" % (SEL, P)', ["stg_orders"]),
        ('"dbt run --select {} --project-dir {}".format(SEL, P)', ["stg_orders"]),
        ('"dbt run --select {s} --project-dir {p}".format(s=SEL, p=P)', ["stg_orders"]),
        ('" ".join(["dbt", "run", "--select", SEL, "--project-dir", P])', ["stg_orders"]),
        (
            '"dbt run --select X --project-dir {P}".replace("X", SEL).replace("{P}", P)',
            ["stg_orders"],
        ),
        ('"  dbt run --select stg_orders --project-dir " + P.strip()', ["stg_orders"]),
        ('"dbt run --select " + SELS[0] + " --project-dir " + str(PP)', ["stg_orders"]),
        (
            '"dbt run --select " + CONF["sel"] + " --project-dir " + os.path.join(ROOT, "shop")',
            ["stg_orders"],
        ),
        (
            '"dbt run --select " + CONF.get("sel") + " --project-dir " + str(Path(ROOT).joinpath("shop"))',
            ["stg_orders"],
        ),
        ('"dbt run --select " + (SEL if True else "x") + " --project-dir " + P', ["stg_orders"]),
        ('"dbt run --select " + ALIASED + " --project-dir " + P', ["stg_payments"]),
        (
            '"dbt run --select " + (os.getenv("NOPE") or "stg_orders") + " --project-dir " + P',
            ["stg_orders"],
        ),
        (
            '"dbt run --select " + Variable.get("v", default_var="stg_orders") + " --project-dir " + P',
            ["stg_orders"],
        ),
        ('"dbt run --select " + MERGED["b"] + " --project-dir " + P', ["stg_orders"]),
        ('"dbt run --select " + A + " --project-dir " + P', ["stg_orders"]),
        ('"dbt run --select " + TRY + " --project-dir " + P', ["stg_orders"]),
        ('"dbt run --select " + AUG + " --project-dir " + P', ["stg_orders"]),
        ('"dbt run --select " + (w := "stg_orders") + " --project-dir " + P', ["stg_orders"]),
        ('"dbt run --select " + str(PP.parent.name) + " --project-dir " + P', []),
        # What a for-loop over a literal list leaves, as Python runs it pass by pass (LP-nle4)
        ('"dbt run --select " + LOOPED + " --project-dir " + P', ["stg_orders"]),
        ('"dbt run --select " + " ".join(CMDS) + " --project-dir " + P', ["stg_orders"]),
        # A comprehension over a literal list is worked out (LP-90cq)
        ('"dbt run --select " + " ".join([x for x in SELS if x != "x"])', ["stg_orders"]),
        (
            '"dbt run --select " + " ".join(f"{x}" for x in SELS if x.startswith("stg_"))',
            ["stg_orders"],
        ),
    ],
)
def test_resolvable_expressions(ws, expr, models):
    body = f"""
        from airflow.models import Variable
        ROOT = os.path.join(os.path.dirname(os.path.realpath(__file__)), "..", "dbt")
        P = os.path.normpath(os.path.join(ROOT, "shop"))
        PP = Path(__file__).resolve().parents[1] / "dbt" / "shop"
        SEL = "stg_orders"
        SELS = [SEL, "x"]
        CONF = {{"sel": SEL}}
        MERGED = {{**CONF, "b": SEL}}
        ALIASED = SEL.replace("orders", "payments")
        A, B = SEL, "x"
        try:
            TRY = SEL
        except ImportError:
            TRY = SEL
        AUG = "stg_"
        AUG += "orders"
        for LOOPED in ["x", SEL]:
            pass
        CMDS = []
        for name in ["orders"]:
            CMDS.append("stg_" + name)
        with DAG("d") as dag:
            BashOperator(task_id="t", bash_command={expr})
    """
    link = cmd_link(run(ws, body))
    assert link["status"] == "resolved", link["unknown_reasons"]
    assert sorted(m.split(".")[-1] for m in link["resolved_models"]) == models


@pytest.mark.parametrize(
    "expr, why",
    [
        ('f"dbt run --select {SEL:>10}"', "format spec"),
        ('"dbt run --select " + Variable.get("v")', "Airflow Variable"),
        ('"dbt run --select " + (SEL if os.getenv("C") else "other")', "conditional"),
        ('"dbt run --select " + BRANCHY', "branches"),
        ('"dbt run --select " + LOOPED', "loop"),
        ('"dbt run --select " + some_call()', "some_call"),
        ('"dbt run --select " + CONF["missing"]', "not in dict"),
        ('"dbt run --select " + SELS[9]', "out of range"),
        ('"dbt run %s" % Variable.get("v")', "non-literal"),
        ('"dbt run {}".format(Variable.get("v"))', "non-literal"),
        ('"dbt run " + str(Path.cwd())', "runtime environment"),
        ('"dbt run " + os.path.abspath("rel")', "working directory"),
        ('"dbt run " + str(Path())', "working directory"),
        ('"dbt run " + str(lambda: 1)', "lambda"),
        ('"dbt run " + " ".join([x for x in some_call()])', "comprehension"),
        ('"dbt run " + str(UNPACKED)', "tuple unpacking"),
    ],
)
def test_unresolvable_expressions(ws, expr, why):
    body = f"""
        from airflow.models import Variable
        SEL = "stg_orders"
        SELS = [SEL]
        CONF = {{"sel": SEL}}
        if os.getenv("FLAG"):
            BRANCHY = "a"
        else:
            BRANCHY = "b"
        for i in some_call():
            LOOPED = i
        UNPACKED, OTHER = some_call()
        with DAG("d") as dag:
            BashOperator(task_id="t", bash_command={expr})
    """
    res = run(ws, body)
    assert not res["links"], res["links"]
    reasons = " ".join(u["reason"] for u in res["unresolved"])
    assert why in reasons, reasons


@pytest.mark.parametrize(
    "expr, why",
    [
        ('"dbt run --select " + os.environ["X"]', "shell variable in --select: ${X}"),
        ('"dbt run --select " + os.getenv("X")', "shell variable in --select: ${X}"),
        ('"dbt run %s" % os.getenv("X")', "among the arguments: ${X}"),
        ('"dbt run {}".format(os.getenv("X"))', "among the arguments: ${X}"),
        ("f\"dbt run {os.environ['X']}\"", "among the arguments: ${X}"),
        ('"dbt " + os.environ["X"]', "dbt sub-command: ${X}"),
    ],
)
def test_commands_built_on_environment_variables_stay_unknown(ws, expr, why):
    """An environment variable with no default is read as ${NAME}, as the shell would see it, so
    the dbt command can be found; a selection it could change is still unknown (LP-0o1)."""
    body = f"""
        with DAG("d") as dag:
            BashOperator(task_id="t", bash_command={expr})
    """
    res = run(ws, body)
    assert [l["status"] for l in res["links"]] == ["unknown"], res["links"]
    reasons = " ".join(u["reason"] for u in res["unresolved"])
    assert why in reasons and "no default" in reasons, reasons


@pytest.mark.parametrize(
    "expr",
    ['os.environ["CMD"]', 'os.environ["CMD"] + " --select a"', "f\"echo {os.environ['X']}\""],
)
def test_a_command_that_is_an_environment_variable_is_not_read(ws, expr):
    """What runs is the variable itself, or nothing dbt can be seen: as unknown as before."""
    body = f"""
        with DAG("d") as dag:
            BashOperator(task_id="dbt_t", bash_command={expr})
    """
    res = run(ws, body)
    assert not res["links"], res["links"]
    assert any("not statically resolvable" in u["reason"] for u in res["unresolved"])


def test_task_groups_contexts_and_misc_statements(ws):
    body = """
        from airflow.utils.task_group import TaskGroup
        from airflow.decorators import task_group
        P = str(Path(__file__).parent.parent / "dbt" / "shop")

        @task_group(group_id="tg")
        def grouped(sel):
            BashOperator(task_id="inner", bash_command=f"dbt run --select {sel} --project-dir {P}")

        class Ignored:
            def method(self):
                BashOperator(task_id="m", bash_command=f"dbt run --project-dir {self.p}")

        with DAG(dag_id="ctx") as dag:
            with TaskGroup("a") as a, TaskGroup(group_id="b", prefix_group_id=False):
                BashOperator(task_id="t", bash_command="dbt run --select stg_orders --project-dir " + P)
            grouped("stg_customers")
            n = 0
            while n < 2:
                BashOperator(task_id="w", bash_command="dbt run")
                n += 1
            assert P
            del n
        DAG(dag_id=os.getenv("NO_ID"))
    """
    res = run(ws, body)
    t = next(l for l in res["links"] if l["task_id"] == "a.t")
    assert t["status"] == "resolved"
    inner = next(l for l in res["links"] if l["task_id"] == "tg.inner")
    assert inner["resolved_models"] == ["model.shop.stg_customers"]
    reasons = " ".join(u["reason"] for u in res["unresolved"])
    assert "while-loop" in reasons and "never called" in reasons and "dag_id" in reasons


def test_match_statement_branches(ws):
    body = """
        P = str(Path(__file__).parent.parent / "dbt" / "shop")
        match os.getenv("ENV"):
            case "prod":
                SEL = "stg_orders"
            case _:
                SEL = "stg_orders"
        with DAG("m") as dag:
            BashOperator(task_id="t", bash_command=f"dbt run --select {SEL} --project-dir {P}")
    """
    assert cmd_link(run(ws, body))["resolved_models"] == ["model.shop.stg_orders"]


def test_recursion_and_generators_are_not_followed(ws):
    body = """
        def rec(n):
            return rec(n)

        def gen():
            yield "x"

        def many(*args, **kwargs):
            return BashOperator(task_id=kwargs["tid"], bash_command="dbt run --select " + args[0])

        with DAG("r") as dag:
            rec(1)
            gen()
            many("stg_orders", tid="t")
            many(*SOMETHING)
    """
    res = run(ws, body)
    link = cmd_link(res)
    assert link["select"] == ["stg_orders"]


@pytest.mark.parametrize(
    "expr",
    [
        '" ".join(["dbt run --select", os.getenv("SEL", "stg_orders")])',
        '"dbt run --select " + " ".join(os.getenv("SELS", "stg_orders").split(","))',
        '"dbt run --select {}".format(os.getenv("SEL", "stg_orders"))',
        "f\"dbt run --select {os.getenv('SEL', 'stg_orders')}\"",
        '"dbt run --select " + os.getenv("SEL", "stg_orders")',
    ],
)
def test_a_command_built_on_a_default_says_so(ws, expr):
    """``.join()`` and ``.format()`` dropped the note that an environment variable's default was
    assumed, and ``.join()`` made the command ``inferred`` (LP-90cq)."""
    link = cmd_link(
        run(ws, f"with DAG('d') as dag:\n    BashOperator(task_id='t', bash_command={expr})\n")
    )
    assert link["status"] == "resolved" and link["confidence"] == "heuristic"
    assert any("assumed unset" in n for n in link["notes"]), link["notes"]


DAY = 'date.today().strftime("%Y-%m-%d")'


def date_link(ws, command: str) -> dict:
    body = (
        "from datetime import date\nwith DAG('d') as dag:\n"
        f"    BashOperator(task_id='t', bash_command={command})\n"
    )
    return cmd_link(run(ws, body))


def test_a_date_the_dag_file_works_out_is_read_as_a_placeholder(ws):
    """My-Spotify-Wrapped's ``dbt_run`` puts the dates the DAG file is parsed on in ``--vars``,
    which decide nothing about the nodes (LP-ppdq). Before, the whole command was unknown."""
    link = date_link(ws, f'"dbt run --select stg_orders --vars \'{{day: " + {DAY} + "}}\'"')
    assert link["status"] == "resolved", link["unknown_reasons"]
    assert sorted(link["resolved_models"]) == ["model.shop.stg_orders"]
    assert (
        "the command is built on the date or time when the DAG file is parsed; "
        "read as ${LP_PARSE_TIME}"
    ) in link["notes"]


def test_a_selector_that_uses_it_is_unknown(ws):
    link = date_link(ws, f'"dbt run --select tag:" + {DAY}')
    assert link["status"] == "unknown"
    assert any(
        "${LP_PARSE_TIME}" in r and "gives the date or time when the file is read" in r
        for r in link["unknown_reasons"]
    ), link["unknown_reasons"]


def test_one_with_an_environment_variable_says_both(ws):
    link = date_link(
        ws,
        f'"dbt run -s stg_orders --target " + os.environ[\'T\'] + " --vars \'{{d: " + {DAY} + "}}\'"',
    )
    assert link["status"] == "resolved", link["unknown_reasons"]
    assert (
        "the command is built on the environment variable(s) T, which have no default in the DAG "
        "file; read as ${NAME}, and on the date or time when the DAG file is parsed; read as "
        "${LP_PARSE_TIME}"
    ) in link["notes"]


def script_task(ws, script: str) -> dict:
    body = f"with DAG('d') as dag:\n    BashOperator(task_id='t', bash_command={script!r})\n"
    return run(ws, body)


def test_a_comment_in_a_script_is_not_read(ws):
    """An apostrophe in a comment opened a quote over the dbt command after it, so the task
    had no link and no unknown; and a script a comment names was taken for one the task runs
    (LP-eh19)."""
    res = script_task(
        ws, "# don't run this in dev\ndbt run --select stg_orders\n# it's done: see run.sh\n"
    )
    link = cmd_link(res)
    assert link["status"] == "resolved", link["unknown_reasons"]
    assert sorted(link["resolved_models"]) == ["model.shop.stg_orders"]
    assert not any("runs a script" in u["reason"] for u in res["unresolved"])


def test_a_file_a_here_document_writes_runs_nothing(ws):
    res = script_task(ws, "cat <<EOF > notes.txt\ndbt test --select stg_orders\nEOF\necho done\n")
    assert [l for l in res["links"] if l["task_id"] == "t"] == []


@pytest.mark.parametrize(
    "command",
    [
        "dbtf run --select stg_orders",
        "python -m dbt.cli.main run --select stg_orders",
        "/opt/venv/bin/python3 -m dbt run --select stg_orders",
    ],
)
def test_another_name_for_dbt_is_read(ws, command):
    """dbt Fusion's ``dbtf``, and dbt run as a Python module (LP-s0tz). Before, ``dbtf`` gave
    neither a link nor an unknown."""
    body = f"with DAG('d') as dag:\n    BashOperator(task_id='t', bash_command={command!r})\n"
    link = cmd_link(run(ws, body))
    assert link["status"] == "resolved", link["unknown_reasons"]
    assert link["resolved_models"] == ["model.shop.stg_orders"]


def test_a_pod_that_runs_dbt_as_a_python_module_is_read(ws):
    body = (
        "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
        "with DAG('d') as dag:\n"
        "    KubernetesPodOperator(task_id='t', image='acme/shop',\n"
        "        cmds=['python', '-m', 'dbt.cli.main'], arguments=['run', '--select', 'stg_orders'])\n"
    )
    link = cmd_link(run(ws, body))
    assert (link["dbt_command"], link["resolved_models"]) == ("run", ["model.shop.stg_orders"])


def test_python_code_that_runs_dbtf_is_unknown(ws):
    body = (
        "import subprocess\nfrom airflow.operators.python import PythonOperator\n"
        "def build():\n    subprocess.run(['dbtf', 'build'], check=True)\n"
        "with DAG('d') as dag:\n    PythonOperator(task_id='t', python_callable=build)\n"
    )
    res = run(ws, body)
    assert [u["category"] for u in res["unresolved"]] == ["python_dbt_call"]


def test_a_build_cut_to_tests_links_the_nodes_it_tests(ws):
    """stg_orders has a test, and stg_products none (LP-tsrw)."""
    command = "dbt build --resource-type test --select stg_orders stg_products"
    body = f"with DAG('d') as dag:\n    BashOperator(task_id='t', bash_command={command!r})\n"
    link = cmd_link(run(ws, body))
    assert (link["status"], link["resolved_models"]) == ("resolved", ["model.shop.stg_orders"])


def test_a_task_s_environment_cuts_them_too(ws):
    body = (
        "with DAG('d') as dag:\n    BashOperator(task_id='t', bash_command='dbt build -s stg_orders',\n"
        "        env={'DBT_EXCLUDE_RESOURCE_TYPES': 'model test unit_test'})\n"
    )
    link = cmd_link(run(ws, body))
    assert (link["status"], link["resolved_models"]) == ("resolved", [])
