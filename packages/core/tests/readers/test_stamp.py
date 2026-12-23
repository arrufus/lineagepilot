"""What a reader's scan was read from (LP-dbg): a reader's stamp changes when anything it may read
does, and only then."""

from __future__ import annotations

import os

import pytest

from lineagepilot_core.readers.common import stamp
from lineagepilot_core.readers.common.stamp import code_stamp, workspace_stamps


def workspace_stamp(workspace, files=(), leave_out=(), owners=lambda r: (), own_only=()):
    """The stamp of a reader that owns no file."""
    found = workspace_stamps(workspace, owners, files, leave_out, own_only)
    return None if found is None else found.of("none")


def dags(relative):
    return ["airflow"] if relative.startswith("dags/") and relative.endswith(".py") else []


@pytest.fixture
def workspace(tmp_path):
    files = {
        "dags/daily.py": "from airflow import DAG\n",
        "dags/lib/helpers.py": "X = 1\n",
        "shop/dbt_project.yml": "name: shop\n",
        "shop/models/orders.sql": "select 1\n",
        "shop/target/manifest.json": "{}",
        "shop/target/run_results.json": "{}",
        ".github/workflows/dbt.yml": "on: push\n",
        ".lineagepilot/lineage.yml": "version: 1\n",
        "node_modules/x/index.js": "",
        ".venv/lib/site.py": "",
        ".mypy_cache/x.json": "",
        "dags/.airflowignore": "lib/\n",
    }
    for name, text in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text, encoding="utf-8")
    return tmp_path


def later(path, by=10**9):
    """Move a file's modification time on, as an edit on a coarse clock would."""
    st = path.stat()
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + by))


def test_it_is_the_same_while_nothing_changes(workspace):
    assert workspace_stamp(workspace) == workspace_stamp(workspace) is not None


@pytest.mark.parametrize(
    "name",
    [
        "dags/daily.py",
        "dags/lib/helpers.py",  # a module a DAG file imports
        "shop/models/orders.sql",
        "shop/dbt_project.yml",
        "shop/target/manifest.json",  # read by name, in a folder no walk goes into
        ".github/workflows/dbt.yml",
        ".lineagepilot/lineage.yml",
        "dags/.airflowignore",
    ],
)
def test_a_file_a_reader_may_read_changes_it(workspace, name):
    before = workspace_stamp(workspace)
    later(workspace / name)
    assert workspace_stamp(workspace) != before


@pytest.mark.parametrize(
    "name",
    [
        "node_modules/x/index.js",
        ".venv/lib/site.py",
        ".mypy_cache/x.json",
        "shop/target/run_results.json",
    ],
)
def test_a_file_in_a_folder_no_reader_walks_does_not(workspace, name):
    before = workspace_stamp(workspace)
    later(workspace / name)
    (workspace / name).write_text("changed", encoding="utf-8")
    assert workspace_stamp(workspace) == before


def test_a_new_or_deleted_file_changes_it(workspace):
    before = workspace_stamp(workspace)
    (workspace / "dags" / "weekly.py").write_text("", encoding="utf-8")
    added = workspace_stamp(workspace)
    (workspace / "dags" / "weekly.py").unlink()
    (workspace / "dags" / "lib" / "helpers.py").unlink()
    assert len({before, added, workspace_stamp(workspace)}) == 3


def test_a_folder_left_out_counts_by_being_there(workspace):
    """A reader asks whether a folder has a ``.git``."""
    before = workspace_stamp(workspace)
    (workspace / "shop" / ".git").mkdir()
    assert workspace_stamp(workspace) != before


def test_a_changed_size_changes_it_on_the_same_clock(workspace):
    path = workspace / "dags" / "daily.py"
    before = workspace_stamp(workspace)
    st = path.stat()
    path.write_text("from airflow import DAG  # longer\n", encoding="utf-8")
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert workspace_stamp(workspace) != before


def test_files_outside_it_are_stamped_too(workspace, tmp_path_factory):
    outside = tmp_path_factory.mktemp("elsewhere") / "manifest.json"
    outside.write_text("{}", encoding="utf-8")
    before = workspace_stamp(workspace, [outside])
    later(outside)
    assert workspace_stamp(workspace, [outside]) != before
    outside.unlink()
    assert workspace_stamp(workspace, [outside]) not in (before, None)


def test_a_folder_left_out_on_purpose_is_not_stamped(workspace):
    kept = workspace / "storage"
    kept.mkdir()
    before = workspace_stamp(workspace, leave_out=[kept])
    (kept / "kept-1.json").write_text("{}", encoding="utf-8")
    assert workspace_stamp(workspace, leave_out=[kept]) == before


def test_a_file_the_system_writes_is_not_stamped(workspace):
    before = workspace_stamp(workspace)
    (workspace / "dags" / ".DS_Store").write_bytes(b"\0")
    assert workspace_stamp(workspace) == before


def test_a_workspace_too_large_is_not_stamped(workspace, monkeypatch):
    monkeypatch.setattr(stamp, "MAX_ENTRIES", 5)
    assert workspace_stamp(workspace) is None


@pytest.mark.skipif(os.name == "nt", reason="links need privileges on Windows")
def test_a_link_counts_by_where_it_leads(tmp_path_factory, workspace):
    """Even to a file of the same size and time, outside the workspace, so not stamped itself."""
    outside = tmp_path_factory.mktemp("elsewhere")
    for name in ("a.py", "b.py"):
        (outside / name).write_text("X = 1\n", encoding="utf-8")
        os.utime(outside / name, ns=(10**18, 10**18))
    link = workspace / "dags" / "current.py"
    link.symlink_to(outside / "a.py")
    before = workspace_stamp(workspace)
    link.unlink()
    link.symlink_to(outside / "b.py")
    assert workspace_stamp(workspace) != before


def test_a_file_a_reader_owns_counts_for_that_reader_alone(workspace):
    """As a changed file is read again by the readers that own it alone (LP-3wq)."""
    before = workspace_stamps(workspace, dags)
    later(workspace / "dags" / "daily.py")
    after = workspace_stamps(workspace, dags)
    assert after.of("airflow") != before.of("airflow")
    assert after.of("looker") == before.of("looker")
    later(workspace / "shop" / "dbt_project.yml")  # no reader owns it: it counts for every one
    last = workspace_stamps(workspace, dags)
    assert last.of("airflow") != after.of("airflow") and last.of("looker") != after.of("looker")


def test_the_projects_own_files_count_only_for_the_readers_that_own_them(workspace):
    """Readers take the dbt project from its manifest: a model edited is a new manifest's."""
    (workspace / "shop" / "models" / "orders.py").write_text("def model(): ...\n", "utf-8")

    def owners(relative):
        return ["dagster"] if relative.endswith(".py") else []

    def stamps():
        return workspace_stamps(workspace, owners, own_only=["shop/models"])

    before = stamps()
    later(workspace / "shop" / "models" / "orders.sql")
    assert stamps() == before
    later(workspace / "shop" / "models" / "orders.py")
    after = stamps()
    assert after.of("dagster") != before.of("dagster") and after.of("looker") == before.of("looker")
    (workspace / "shop" / "models" / "orders.sql").unlink()
    assert stamps() == after
    later(workspace / "shop" / "dbt_project.yml")
    assert stamps().of("looker") != after.of("looker")


@pytest.mark.skipif(os.name == "nt", reason="links need privileges on Windows")
def test_a_link_is_never_followed(workspace, monkeypatch):
    """On Windows, following a link to a share connects to it with the user's credentials."""
    link = workspace / "dags" / "remote.py"
    link.symlink_to("//nowhere/share/remote.py")
    real_stat = os.stat

    def never_through_the_link(path, *args, **kwargs):
        assert not str(path).endswith("remote.py"), "followed the link"
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(stamp.os, "stat", never_through_the_link)
    before = workspace_stamp(workspace)
    assert before is not None
    link.unlink()
    link.symlink_to("//nowhere/share/other.py")
    assert workspace_stamp(workspace) != before


def test_the_code_is_stamped_once_a_process():
    assert code_stamp() == code_stamp() and len(code_stamp()) == 64
