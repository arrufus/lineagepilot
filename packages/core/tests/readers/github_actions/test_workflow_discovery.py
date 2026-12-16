"""Where the workflows are (task 10.8): the setting, the files the reader owns, and what names a
workflow."""

from __future__ import annotations

import os

import pytest

from lineagepilot_core.readers.github_actions import discovery
from lineagepilot_core.readers.github_actions.discovery import (
    clean_paths,
    discover,
    globs,
    id_names,
    is_own,
)


def make(root, *files: str):
    for file in files:
        path = root / file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("on: push\n", encoding="utf-8")
    return root


class TestDiscover:
    def test_the_default_is_the_workspaces_own_folder_only(self, tmp_path):
        make(
            tmp_path,
            ".github/workflows/b.yaml",
            ".github/workflows/a.yml",
            ".github/workflows/notes.md",
            ".github/workflows/nested/c.yml",  # GitHub does not read it
            ".github/dependabot.yml",
            "packages/shop/.github/workflows/d.yml",
        )
        found = discover(str(tmp_path), ["."])
        assert found.workflows == {
            ".github/workflows/a.yml": ".",
            ".github/workflows/b.yaml": ".",
        }
        assert (found.paths, found.problems) == (["."], [])

    def test_the_setting_names_the_folders_that_hold_it(self, tmp_path):
        make(tmp_path, "a/.github/workflows/x.yml", "b/c/.github/workflows/y.yml")
        assert discover(str(tmp_path), ["a"]).workflows == {"a/.github/workflows/x.yml": "a"}
        assert discover(str(tmp_path), ["b/*"]).workflows == {"b/c/.github/workflows/y.yml": "b/c"}
        # Or the folder of the workflows itself
        found = discover(str(tmp_path), ["a/.github/workflows"])
        assert (found.paths, found.workflows) == (["a"], {"a/.github/workflows/x.yml": "a"})

    def test_a_link_out_of_the_workspace_is_not_followed(self, tmp_path):
        outside = make(tmp_path / "outside", "x.yml", "workflows/y.yml")
        space = make(tmp_path / "space", ".github/workflows/a.yml")
        try:
            os.symlink(outside / "x.yml", space / ".github/workflows/x.yml")
            os.symlink(outside, space / "linked")
        except OSError:
            pytest.skip("links cannot be made here")
        assert list(discover(str(space), ["."]).workflows) == [".github/workflows/a.yml"]

    def test_a_folder_named_as_a_workflow_is_not_one(self, tmp_path):
        (tmp_path / ".github/workflows/dir.yml").mkdir(parents=True)
        assert discover(str(tmp_path), ["."]).workflows == {}

    def test_no_more_than_the_bound_are_read(self, tmp_path, monkeypatch):
        make(tmp_path, *(f".github/workflows/{n}.yml" for n in range(4)))
        monkeypatch.setattr(discovery, "MAX_WORKFLOWS", 3)
        found = discover(str(tmp_path), ["."])
        assert len(found.workflows) == 3
        assert found.problems == ["more than 3 workflow files; the rest were not read"]

    def test_a_folder_that_cannot_be_listed_is_a_problem(self, tmp_path, monkeypatch):
        make(tmp_path, ".github/workflows/a.yml")
        listdir = os.listdir

        def refuse(path):
            if str(path).endswith("workflows"):
                raise PermissionError
            return listdir(path)

        monkeypatch.setattr(discovery.os, "listdir", refuse)
        found = discover(str(tmp_path), ["."])
        assert found.workflows == {} and found.problems == [".github/workflows could not be listed"]


class TestSetting:
    def test_it_is_cleaned(self):
        given = [".", "../up", "/abs", 7, ".github/workflows", "a/.github/workflows", "a", "**/b"]
        assert clean_paths(given) == [".", "a", "**/b"]

    @pytest.mark.parametrize(
        ("relative", "paths", "own"),
        [
            (".github/workflows/dbt.yml", ["."], True),
            (".github/workflows/dbt.yaml", ["."], True),
            (".github/workflows/dbt.json", ["."], False),
            (".github/workflows/nested/dbt.yml", ["."], False),
            ("a/.github/workflows/dbt.yml", ["."], False),
            ("a/.github/workflows/dbt.yml", ["a"], True),
            ("a/.github/workflows/dbt.yml", ["*"], True),
            ("a/b/.github/workflows/dbt.yml", ["**/b"], True),
            (".github/workflows/dbt.yml", ["a", "*"], False),
            # An action can be in any folder below
            (".github/actions/dbt/action.yml", ["."], True),
            ("tools/dbt/action.yaml", ["."], True),
            ("tools/dbt/action.yml", ["a"], False),
            ("models/schema.yml", ["."], False),
        ],
    )
    def test_which_files_are_its_own(self, relative, paths, own):
        assert is_own(relative, paths) is own

    def test_the_editor_watches_those(self):
        assert globs([".", "a"]) == [
            ".github/workflows/*.yml",
            ".github/workflows/*.yaml",
            "**/action.yml",
            "**/action.yaml",
            "a/.github/workflows/*.yml",
            "a/.github/workflows/*.yaml",
            "a/**/action.yml",
            "a/**/action.yaml",
        ]


def test_what_names_a_workflow():
    one, two = ".github/workflows/dbt.yml", "a/.github/workflows/dbt.yml"
    other = ".github/workflows/ci.yml"
    assert id_names([one, other]) == {one: "dbt.yml", other: "ci.yml"}
    assert id_names([one, two, other]) == {one: one, two: two, other: "ci.yml"}
