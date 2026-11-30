"""Where a workspace's LookML is (task 9.2): lineagePilot.looker.paths."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from lineagepilot_core.readers.looker import discovery
from lineagepilot_core.readers.looker.discovery import discover, is_looker_file


def write(root: Path, relative: str, text: str = "") -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """A repository with a LookML project beside a dbt project, and a project it imports."""
    root = tmp_path / "repo"
    write(root, "looker/manifest.lkml", 'project_name: "shop"\n')
    write(root, "looker/shop.model.lkml", 'include: "/views/*.view"\n')
    write(root, "looker/views/orders.view.lkml", "view: orders {}\n")
    write(root, "looker/dashboards/sales.dashboard.lookml", "- dashboard: sales\n")
    write(root, "looker/manifest_lock.lkml", "remote_dependency: x {}\n")
    write(root, "looker/legacy.view.lookml", "- view: old\n")  # old YAML LookML: not read
    write(root, "looker/core/manifest.lkml", 'project_name: "core"\n')
    write(root, "looker/core/views/accounts.view.lkml", "view: accounts {}\n")
    write(root, "loose/x.view.lkml", "view: x {}\n")
    write(root, "dbt/dbt_project.yml", "name: shop\n")
    write(root, "node_modules/pkg/y.view.lkml", "view: y {}\n")
    write(root, ".hidden/z.view.lkml", "view: z {}\n")
    return root


class TestWhatItFinds:
    def test_each_kind_of_file_by_default(self, workspace):
        found = discover(str(workspace), discovery.DEFAULT_PATHS)
        assert found.paths == ["."]
        assert found.lookml == [
            "looker/core/views/accounts.view.lkml",
            "looker/shop.model.lkml",
            "looker/views/orders.view.lkml",
            "loose/x.view.lkml",
        ]
        assert found.dashboards == ["looker/dashboards/sales.dashboard.lookml"]
        assert found.manifests == ["looker/core/manifest.lkml", "looker/manifest.lkml"]
        assert found.over_cap == [] and found.problems == [] and found.files == 7
        assert found.to_json()["lookml"] == found.lookml

    def test_each_file_s_project_is_its_nearest_manifest(self, workspace):
        found = discover(str(workspace), discovery.DEFAULT_PATHS)
        assert found.roots["looker/views/orders.view.lkml"] == "looker"
        assert found.roots["looker/dashboards/sales.dashboard.lookml"] == "looker"
        assert found.roots["looker/core/views/accounts.view.lkml"] == "looker/core"
        assert found.roots["looker/core/manifest.lkml"] == "looker/core"
        assert found.roots["loose/x.view.lkml"] == ""  # the workspace's own

    def test_a_manifest_above_the_folders_set_is_found_too(self, workspace):
        found = discover(str(workspace), ["looker/views"])
        assert found.lookml == ["looker/views/orders.view.lkml"]
        assert found.manifests == ["looker/manifest.lkml"]
        assert found.roots["looker/views/orders.view.lkml"] == "looker"

    def test_a_setting_may_name_one_file(self, workspace):
        found = discover(str(workspace), ["looker/views/orders.view.lkml"])
        assert found.lookml == ["looker/views/orders.view.lkml"]
        assert found.manifests == ["looker/manifest.lkml"]

    def test_a_folder_that_holds_none(self, workspace):
        found = discover(str(workspace), ["dbt"])
        assert found.files == 0 and found.paths == ["dbt"]

    @pytest.mark.parametrize(
        ("relative", "wanted"),
        [
            ("a/orders.view.lkml", True),
            ("shop.model.lkml", True),
            ("manifest.lkml", True),
            ("tests.lkml", True),
            ("a/sales.dashboard.lookml", True),
            ("a/manifest_lock.lkml", False),
            ("a/old.view.lookml", False),
            ("a/orders.sql", False),
        ],
    )
    def test_its_files_by_name(self, relative, wanted):
        assert is_looker_file(relative) is wanted


class TestBounds:
    def test_a_file_over_the_cap_is_listed_not_read(self, workspace, monkeypatch):
        monkeypatch.setattr(discovery, "FILE_SIZE_CAP", 20)
        write(workspace, "looker/views/big.view.lkml", "view: big { dimension: x {} }\n")
        found = discover(str(workspace), ["looker/views"])
        assert found.over_cap == ["looker/views/big.view.lkml"]
        assert found.files == 3  # the manifest above, the view, and the one over the cap

    def test_it_stops_at_the_most_files(self, workspace, monkeypatch):
        monkeypatch.setattr(discovery, "MAX_FILES", 2)
        found = discover(str(workspace), discovery.DEFAULT_PATHS)
        assert found.problems == ["more than 2 LookML files; the rest were not read"]

    def test_the_setting_is_bounded(self):
        many = [f"f{i}" for i in range(80)] + ["../out", "/abs", 3, "f1"]
        assert discovery.clean_paths(many) == [f"f{i}" for i in range(50)]

    @pytest.mark.skipif(sys.platform == "win32", reason="symlinks need privileges on Windows")
    def test_links_out_of_the_workspace_are_not_followed(self, workspace, tmp_path):
        outside = write(tmp_path / "outside", "secret.view.lkml", "view: secret {}\n")
        os.symlink(outside, workspace / "looker" / "views" / "linked.view.lkml")
        os.symlink(outside.parent, workspace / "looker" / "linked_folder")
        os.symlink(outside.parent / "manifest.lkml", workspace / "loose" / "manifest.lkml")
        write(tmp_path / "outside", "manifest.lkml", 'project_name: "theirs"\n')
        found = discover(str(workspace), discovery.DEFAULT_PATHS)
        assert not any("linked" in f or "secret" in f for f in found.lookml)
        # A manifest that is a link out of the workspace makes no project
        assert found.roots["loose/x.view.lkml"] == "" and "loose/manifest.lkml" not in (
            found.manifests
        )
