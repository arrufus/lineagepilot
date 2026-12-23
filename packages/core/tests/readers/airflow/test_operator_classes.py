"""An operator class of the workspace is followed through its constructor to the known operator
it makes, with what it hands ``super().__init__()`` (LP-2cd)."""

from __future__ import annotations

import shutil
import textwrap
from pathlib import Path

import pytest
from airflow_support import SHOP, find_link, short

from lineagepilot_core.readers.airflow.dag_static import scan_dags

HEADER = """
from airflow import DAG
from airflow.models import BaseOperator
from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
"""


def scan(root: Path, dag: str, files: dict[str, str] | None = None):
    shutil.copytree(SHOP, root / "dbt" / "shop")
    (root / "dags").mkdir()
    for name, text in (files or {}).items():
        path = root / "dags" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(HEADER + textwrap.dedent(text), encoding="utf-8")
    (root / "dags" / "d.py").write_text(HEADER + textwrap.dedent(dag), encoding="utf-8")
    return scan_dags(str(root), ["dags"])


# As seon99il/airflow-template's DbtDockerOperator, in a module of its own
DOCKER = """
import os
TAG = "1.0"

class DbtDockerOperator(DockerOperator):
    def __init__(self, *, project: str, select: str | None = None,
                 image: str = "worker-dbt", **kwargs):
        if ":" in image:
            raise ValueError("no tag")
        kwargs["command"] = ["dbt", "build", "--project-dir", project] + (
            ["--select", select] if select else []
        )
        kwargs.setdefault("auto_remove", "success")
        super().__init__(image=f"{image}:{TAG}", **kwargs)
"""


class TestAClassOfItsOwnModule:
    def test_is_followed_to_the_operator_it_makes(self, tmp_path):
        result = scan(
            tmp_path,
            """
            from operators.dbt import DbtDockerOperator
            with DAG("d") as d:
                DbtDockerOperator(task_id="stg", project="/usr/app/shop", select="stg_orders")
            """,
            {"operators/__init__.py": "", "operators/dbt.py": DOCKER},
        )
        link = find_link(result, "d", "stg")
        assert link["status"] == "resolved" and short(link["resolved_models"]) == ["stg_orders"]
        assert link["dbt_command"] == "build"
        assert (
            "made by DbtDockerOperator, an operator class of the workspace, whose constructor in "
            "dags/operators/dbt.py was followed to the DockerOperator it makes"
        ) in link["notes"]
        assert not [u for u in result["unresolved"] if u.get("mentions_dbt")]

    def test_as_an_attribute_of_its_module(self, tmp_path):
        result = scan(
            tmp_path,
            """
            from operators import dbt
            with DAG("d") as d:
                dbt.DbtDockerOperator(task_id="stg", project="/usr/app/shop", select="stg_orders")
            """,
            {"operators/__init__.py": "", "operators/dbt.py": DOCKER},
        )
        assert find_link(result, "d", "stg")["status"] == "resolved"


class TestAClassOfTheDagFile:
    def test_with_no_constructor_of_its_own(self, tmp_path):
        result = scan(
            tmp_path,
            """
            class Quiet(BashOperator):
                ui_color = "#fff"
            with DAG("d") as d:
                Quiet(task_id="t", bash_command="dbt run --project-dir dbt/shop -s stg_orders")
            """,
        )
        link = find_link(result, "d", "t")
        assert link["status"] == "resolved" and short(link["resolved_models"]) == ["stg_orders"]

    def test_through_another_class_of_the_workspace(self, tmp_path):
        result = scan(
            tmp_path,
            """
            class DbtBash(BashOperator):
                def __init__(self, models, **kwargs):
                    super().__init__(
                        bash_command=f"dbt run --project-dir dbt/shop -s {models}", **kwargs
                    )
            class Staging(DbtBash):
                def __init__(self, **kwargs):
                    super(Staging, self).__init__(models="stg_orders", **kwargs)
            with DAG("d") as d:
                Staging(task_id="t")
            """,
        )
        link = find_link(result, "d", "t")
        assert short(link["resolved_models"]) == ["stg_orders"]
        assert any("made by Staging" in n for n in link["notes"])

    def test_by_its_base_named(self, tmp_path):
        result = scan(
            tmp_path,
            """
            class DbtBash(BashOperator):
                def __init__(self, models, **kwargs):
                    BashOperator.__init__(
                        self, bash_command=f"dbt run --project-dir dbt/shop -s {models}", **kwargs
                    )
            with DAG("d") as d:
                DbtBash("stg_orders", task_id="t")
            """,
        )
        assert short(find_link(result, "d", "t")["resolved_models"]) == ["stg_orders"]

    def test_that_changes_its_keyword_arguments(self, tmp_path):
        result = scan(
            tmp_path,
            """
            class DbtBash(BashOperator):
                def __init__(self, **kwargs):
                    models = kwargs.pop("models", "stg_customers")
                    kwargs.pop("unused", None)
                    kwargs.update({"env": {"A": "1"}})
                    kwargs.setdefault(
                        "bash_command", f"dbt run --project-dir dbt/shop -s {models}"
                    )
                    super().__init__(**kwargs)
            with DAG("d") as d:
                DbtBash(task_id="given", models="stg_orders")
                DbtBash(task_id="default")
            """,
        )
        assert short(find_link(result, "d", "given")["resolved_models"]) == ["stg_orders"]
        assert short(find_link(result, "d", "default")["resolved_models"]) == ["stg_customers"]


class TestOneItCannotFollow:
    def reasons(self, result) -> list[str]:
        return [u["reason"] for u in result["unresolved"] if u.get("task_id") == "t"]

    def test_that_runs_its_command_in_execute(self, tmp_path):
        result = scan(
            tmp_path,
            """
            class DbtRunOperator2(BaseOperator):
                def __init__(self, models, **kwargs):
                    super().__init__(**kwargs)
                    self.models = models
                def execute(self, context):
                    BashOperator(task_id="inner", bash_command=f"dbt run -s {self.models}")
            with DAG("d") as d:
                DbtRunOperator2(task_id="t", models="stg_orders")
            """,
        )
        assert not result["links"]
        assert self.reasons(result) == [
            "DbtRunOperator2 is an operator class of the workspace, in dags/d.py, that makes no "
            "operator the scanner knows when it is made: what it runs, as in its execute(), "
            "cannot be read"
        ]

    @pytest.mark.parametrize(
        "body",
        [
            ["pass"],
            ["super().__init__(**kwargs)", "super().__init__(**kwargs)"],
            ["if False:", "    super().__init__(**kwargs)"],
        ],
    )
    def test_whose_constructor_does_not_hand_its_base_one_call(self, tmp_path, body):
        init = "".join(f"\n        {line}" for line in body)
        result = scan(
            tmp_path,
            "class DbtBash(BashOperator):\n"
            f"    def __init__(self, **kwargs):{init}\n"
            'with DAG("d") as d:\n'
            '    DbtBash(task_id="t", bash_command="dbt run --project-dir dbt/shop")\n',
        )
        assert not result["links"]
        assert any(
            "the constructor of DbtBash, in dags/d.py, does not hand its base one call" in r
            for r in self.reasons(result)
        ), self.reasons(result)

    def test_made_from_too_many_classes(self, tmp_path):
        chain = "\n".join(f"class DbtC{i}(DbtC{i - 1}):\n    pass" for i in range(1, 6))
        result = scan(
            tmp_path,
            f"""
class DbtC0(BashOperator):
    pass
{chain}
with DAG("d") as d:
    DbtC5(task_id="t", bash_command="dbt run --project-dir dbt/shop")
""",
        )
        assert not result["links"]
        assert self.reasons(result) == ["DbtC5 is made from more than 4 classes of the workspace"]
