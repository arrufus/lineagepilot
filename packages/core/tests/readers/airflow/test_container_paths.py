"""A path in a container that names no project (LP-c05, task E.3 of the next phase's plan).

When dbt runs in a container (a DockerOperator, a pod, or ``docker run`` in a shell), the project
path it is given is the container's: ``/app`` or ``/usr/app/dbt``. When that matches no project by
its tail, a bind mount that names the host folder is followed; failing that, the workspace's only
dbt project is taken. Both are ``heuristic``. With two or more projects and no mount, the path stays
unknown. A path outside a container gets neither.
"""

from __future__ import annotations

import shutil
import textwrap

import pytest
from airflow_support import MINI, SHOP, scan

from lineagepilot_core.readers.common.projects import ProjectIndex

HEADER = """\
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from docker.types import Mount
"""


@pytest.fixture
def one(tmp_path):
    """A workspace with one dbt project, under a folder whose name no container path has."""
    shutil.copytree(SHOP, tmp_path / "transform" / "shop")
    (tmp_path / "dags").mkdir()
    return tmp_path


@pytest.fixture
def two(one):
    shutil.copytree(MINI, one / "transform" / "mini")
    return one


def run(ws, body):
    dag = ws / "dags" / "d.py"
    dag.write_text(HEADER + textwrap.dedent(body))
    return {l["task_id"]: l for l in scan([str(dag)], workspace=str(ws))["links"]}


def resolved(link, project="transform/shop"):
    assert link["status"] == "resolved", link["unknown_reasons"]
    assert link["project_path"] == project and link["confidence"] == "heuristic"
    return link


def test_a_bind_mount_names_the_host_folder(two):
    links = run(
        two,
        """
        HOST = "/home/someone/repo/transform/shop"
        with DAG("d") as dag:
            DockerOperator(
                task_id="flag", image="x", command="dbt run --select stg_orders --project-dir /app",
                mounts=[Mount(target="/app/target", source="dbt_target", type="volume"),
                        Mount(source=HOST, target="/app", type="bind")],
            )
            DockerOperator(
                task_id="below", image="x", command="dbt run --project-dir /work/shop",
                mounts=[Mount("/work", "/home/someone/repo/transform", "bind")],
            )
            DockerOperator(
                task_id="cwd", image="x", command="dbt run --select stg_orders", working_dir="/app",
                mounts=[Mount(source=HOST, target="/app", type="bind")],
            )
            DockerOperator(
                task_id="volumes", image="x", command=["dbt", "run", "--project-dir", "/usr/app"],
                volumes=["/srv/repo/transform/mini:/usr/app:ro", "named_volume:/data"],
            )
        """,
    )
    flag = resolved(links["flag"])
    assert [m.split(".")[-1] for m in flag["resolved_models"]] == ["stg_orders"]
    assert any(
        "mounted from the host folder '/home/someone/repo/transform/shop'" in n
        for n in flag["notes"]
    )
    resolved(links["below"])
    resolved(links["cwd"])
    resolved(links["volumes"], "transform/mini")


def test_the_only_project_when_no_mount_names_it(one):
    links = run(
        one,
        """
        with DAG("d") as dag:
            DockerOperator(task_id="docker", image="x", command="dbt run --select stg_orders --project-dir /usr/app/dbt")
            KubernetesPodOperator(task_id="pod", name="p", image="x", cmds=["dbt"], arguments=["run", "--project-dir", "/app"])
            BashOperator(task_id="remote", bash_command="docker run --rm img dbt run --project-dir /app")
            DockerOperator(
                task_id="volume_only", image="x", command="dbt run --project-dir /app",
                mounts=[Mount(source="dbt_vol", target="/app", type="volume")],
            )
        """,
    )
    for task_id in ("docker", "pod", "remote", "volume_only"):
        link = resolved(links[task_id])
        assert any("assumed the only dbt project" in n for n in link["notes"]), task_id


def test_with_two_projects_and_no_mount_the_path_stays_unknown(two):
    links = run(
        two,
        """
        with DAG("d") as dag:
            DockerOperator(task_id="docker", image="x", command="dbt run --project-dir /app")
            KubernetesPodOperator(task_id="pod", name="p", image="x", cmds=["dbt", "run", "--project-dir", "/app"])
            DockerOperator(
                task_id="host_matches_nothing", image="x", command="dbt run --project-dir /app",
                mounts=[Mount(source="/home/someone/elsewhere", target="/app", type="bind")],
            )
            DockerOperator(
                task_id="not_literal", image="x", command="dbt run --project-dir /app",
                mounts=[Mount(source=SOMEWHERE, target="/app", type="bind")],
            )
        """,
    )
    for task_id, link in links.items():
        assert link["status"] == "unknown", task_id
        assert any("matches no dbt project here" in r for r in link["unknown_reasons"]), task_id


def test_a_path_outside_a_container_is_not_guessed(one):
    """A BashOperator runs on the worker: a path there that names no project is not the only
    project's, which could be another repository's."""
    links = run(
        one,
        """
        with DAG("d") as dag:
            BashOperator(task_id="bash", bash_command="dbt run --project-dir /usr/app/dbt")
        """,
    )
    assert links["bash"]["status"] == "unknown"


def test_a_tail_match_still_comes_first(two):
    links = run(
        two,
        """
        with DAG("d") as dag:
            DockerOperator(
                task_id="t", image="x", command="dbt run --project-dir /opt/transform/mini",
                mounts=[Mount(source="/home/someone/repo/transform/shop", target="/opt/transform/mini", type="bind")],
            )
        """,
    )
    resolved(links["t"], "transform/mini")


# --- LP-245: a DockerOperator for an image whose entrypoint is dbt ------------------------------


@pytest.mark.parametrize(
    "command",
    [
        '"run --select stg_orders --project-dir /app"',
        '["run", "--select", "stg_orders", "--project-dir", "/app"]',
        '"build --select stg_orders"',
        '["test", "--select", "stg_orders"]',
    ],
)
def test_a_command_that_starts_with_a_dbt_sub_command_is_dbt_s(one, command):
    links = run(
        one,
        f"""
        with DAG("d") as dag:
            DockerOperator(task_id="dbt", image="ghcr.io/dbt-labs/dbt-postgres:1.9.0", command={command})
        """,
    )
    link = resolved(links["dbt"])
    assert link["dbt_command"] == command.strip('"[').split('"')[0].split()[0]
    assert "assumed the image's entrypoint is dbt" in " ".join(link["notes"])
    assert "stg_orders" in " ".join(link["resolved_models"])


def test_a_mount_still_names_the_project(two):
    links = run(
        two,
        """
        with DAG("d") as dag:
            DockerOperator(
                task_id="dbt",
                image="ghcr.io/dbt-labs/dbt-postgres:1.4.7",
                command=["run", "--project-dir", "/dbt", "--full-refresh"],
                mounts=[Mount(source="/home/someone/transform/shop", target="/dbt", type="bind")],
            )
        """,
    )
    assert resolved(links["dbt"])["dbt_command"] == "run"


@pytest.mark.parametrize(
    "command",
    ['"deps"', '["debug"]', '"echo run"', '"python run.py"', '"runner --select x"', '""'],
)
def test_any_other_command_is_not_taken_for_dbt(one, command):
    links = run(
        one,
        f"""
        with DAG("d") as dag:
            DockerOperator(task_id="dbt", image="ghcr.io/dbt-labs/dbt-postgres:1.9.0", command={command})
        """,
    )
    assert "dbt" not in links


def test_a_pod_keeps_its_own_note(one):
    links = run(
        one,
        """
        with DAG("d") as dag:
            KubernetesPodOperator(task_id="dbt", name="dbt", image="dbt", arguments=["run", "--select", "stg_orders"])
        """,
    )
    assert "no cmds and arguments start with a dbt sub-command" in " ".join(links["dbt"]["notes"])


def test_a_mount_appended_to_a_list_names_the_project(two):
    """F1's ``DBT_MOUNTS = []`` and ``DBT_MOUNTS.append(Mount(...))``, under a test that an
    environment variable's default decides (LP-249)."""
    links = run(
        two,
        """
        import os
        HOST = os.getenv("DBT_PROJECT_HOST", "/home/someone/repo/transform/shop")
        DBT_MOUNTS = []
        if HOST:
            DBT_MOUNTS.append(Mount(source=HOST, target="/app", type="bind"))
        with DAG("d") as dag:
            DockerOperator(
                task_id="t", image="x", command="dbt run --select stg_orders --project-dir /app",
                mounts=DBT_MOUNTS,
            )
        """,
    )
    assert resolved(links["t"])["resolved_models"] == ["model.shop.stg_orders"]


F1_SCRIPT = """
set -euo pipefail
cd "${DBT_PROJECT_DIR}"
FULL_REFRESH_FLAG=""
if [ "${DBT_FULL_REFRESH}" = "true" ]; then
  FULL_REFRESH_FLAG="--full-refresh"
fi
DBT_COMMON_FLAGS="--profiles-dir ${DBT_PROFILES_DIR} --project-dir ${DBT_PROJECT_DIR} --target ${DBT_TARGET}"

dbt build \\
  --select stg_orders \\
  ${DBT_COMMON_FLAGS} \\
  ${FULL_REFRESH_FLAG}
"""


def test_a_script_reads_what_it_sets_and_the_containers_environment(two):
    """F1's ``openf1_dbt_snowflake``: ``bash -lc`` runs a script that makes its flags of
    variables, and the container's ``environment=`` names the project (LP-vbch)."""
    dag = textwrap.dedent(
        """
        ENV = {
            "DBT_PROJECT_DIR": "/app",
            "DBT_PROFILES_DIR": "/root/.dbt",
            "DBT_TARGET": "{{ dag_run.conf.get('target', 'dev') }}",
        }
        with DAG("d") as dag:
            DockerOperator(
                task_id="t", image="x", command=["bash", "-lc", SCRIPT], environment=ENV,
                mounts=[
                    Mount(source="/home/someone/repo/transform/shop", target="/app", type="bind")
                ],
            )
        """
    )
    links = run(two, f"SCRIPT = {F1_SCRIPT!r}\n{dag}")
    link = resolved(links["t"])
    assert link["resolved_models"] == ["model.shop.stg_orders"]
    assert (
        "read as the script sets them: $DBT_COMMON_FLAGS and $FULL_REFRESH_FLAG" in (link["notes"])
    )
    assert (
        "read as the environment sets them: $DBT_PROFILES_DIR and $DBT_PROJECT_DIR"
        in (link["notes"])
    )
    assert link["command_text"].endswith("${DBT_COMMON_FLAGS} ${FULL_REFRESH_FLAG}")


def test_a_value_the_environment_gives_is_as_sure_as_it_is(two):
    """A default the DAG file assumes is noted on the link, as where the value came from."""
    links = run(
        two,
        """
        import os
        with DAG("d") as dag:
            DockerOperator(
                task_id="t", image="x",
                command=["bash", "-c", "dbt run --select stg_orders --project-dir $DIR"],
                environment={"DIR": os.getenv("CONTAINER_DIR", "/app")},
                mounts=[Mount(source="/home/someone/repo/transform/shop", target="/app", type="bind")],
            )
        """,
    )
    link = resolved(links["t"])
    assert any("CONTAINER_DIR" in note for note in link["notes"]), link["notes"]


@pytest.mark.parametrize(
    ("raw", "found"),
    [
        ("/usr/local/airflow/dbt/shop", True),  # the repository, copied in by its name
        ("${AIRFLOW_HOME}/dags/shop", True),
        ("/usr/local/airflow/dbt/other", False),
    ],
)
def test_a_project_at_the_workspaces_root_is_matched_by_its_folder(tmp_path, raw, found):
    """It has no folder of its own here: the workspace's is its (LP-z4f)."""
    root = tmp_path / "shop"
    root.mkdir()
    (root / "dbt_project.yml").write_text("name: shop\n", encoding="utf-8")
    match = ProjectIndex(str(root)).match(raw)
    if found:
        assert match.path == str(root) and match.conf == "heuristic"
        assert "by the workspace folder's name, as the project is at its root" in match.note
    else:
        assert match.path is None
        assert "map it to one with path_map in .lineagepilot/lineage.yml" in match.reason
