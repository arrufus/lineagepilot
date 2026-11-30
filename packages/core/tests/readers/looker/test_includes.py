"""``include:`` paths and wildcards (task 9.2), as Looker's reference describes them."""

from __future__ import annotations

import time

import pytest

from lineagepilot_core.readers.looker import includes
from lineagepilot_core.readers.looker.includes import Includes, TooMuchWork
from lineagepilot_core.readers.looker.projects import Dependency, Project

SHOP_FILES = [
    "shop.model.lkml",
    "views/orders.view.lkml",
    "views/users.view.lkml",
    "views/old/legacy.view.lkml",
    "views/deep/a/b/orders.view.lkml",
    "explores/orders.explore.lkml",
    "dashboards/sales.dashboard.lookml",
    "refinements/orders.lkml",
    "views/Mixed.View.lkml",
    "views/[odd]?.view.lkml",
]


@pytest.fixture
def projects():
    shop = Project("", "manifest.lkml", "shop")
    shop.local["core"] = Dependency("core", 3, False)
    shop.local["elsewhere"] = Dependency("elsewhere", 4, False)
    shop.remote["block"] = Dependency("block", 5, True)
    core = Project("libs/core", "libs/core/manifest.lkml", "core")
    other = Project("libs/other", "libs/other/manifest.lkml", "other")
    return {"": shop, "libs/core": core, "libs/other": other}


@pytest.fixture
def matcher(projects):
    files = {
        "": SHOP_FILES,
        "libs/core": ["libs/core/views/accounts.view.lkml", "libs/core/core.model.lkml"],
        "libs/other": ["libs/other/views/x.view.lkml"],
    }
    return Includes(files, projects)


def match(matcher, projects, pattern, file="shop.model.lkml", root=""):
    return matcher.match(pattern, file, projects[root])


class TestPaths:
    def test_from_the_project_s_root(self, matcher, projects):
        assert match(matcher, projects, "/views/orders.view.lkml").files == (
            "views/orders.view.lkml",
        )

    @pytest.mark.parametrize(
        "pattern, wanted",
        [
            ("orders.view", "views/orders.view.lkml"),
            ("./orders.view", "views/orders.view.lkml"),
            ("../explores/orders.explore.lkml", "explores/orders.explore.lkml"),
            ("old/legacy.view", "views/old/legacy.view.lkml"),
        ],
    )
    def test_relative_to_the_including_file(self, matcher, projects, pattern, wanted):
        found = match(matcher, projects, pattern, file="views/users.view.lkml")
        assert found.how == "files" and found.files == (wanted,)

    @pytest.mark.parametrize(
        "pattern, wanted",
        [
            ("/views/orders.view", "views/orders.view.lkml"),
            ("/dashboards/sales.dashboard", "dashboards/sales.dashboard.lookml"),
            ("/refinements/orders", "refinements/orders.lkml"),
            ("/views/orders", None),  # only .lkml and .lookml may be left out
        ],
    )
    def test_the_end_of_an_extension_may_be_left_out(self, matcher, projects, pattern, wanted):
        found = match(matcher, projects, pattern)
        assert found.files == ((wanted,) if wanted else ())

    def test_matching_is_case_sensitive(self, matcher, projects):
        assert match(matcher, projects, "/views/mixed.view").how == "none"
        assert match(matcher, projects, "/views/Mixed.View").files == ("views/Mixed.View.lkml",)

    @pytest.mark.parametrize("pattern", ["../outside.view", "/../x.view", "/views/../../x.view"])
    def test_a_path_out_of_its_project_is_not_followed(self, matcher, projects, pattern):
        assert match(matcher, projects, pattern).how == "outside"

    def test_a_path_with_no_wildcard_that_matches_nothing(self, matcher, projects):
        assert match(matcher, projects, "/views/missing.view").how == "none"


class TestWildcards:
    def test_a_star_is_one_name_and_does_not_cross_folders(self, matcher, projects):
        found = match(matcher, projects, "/views/*.view").files
        assert "views/old/legacy.view.lkml" not in found
        assert set(found) == {
            "views/[odd]?.view.lkml",
            "views/orders.view.lkml",
            "views/users.view.lkml",
        }

    def test_two_stars_are_any_folders_none_included(self, matcher, projects):
        found = match(matcher, projects, "/**/orders.view").files
        assert set(found) == {"views/orders.view.lkml", "views/deep/a/b/orders.view.lkml"}
        assert match(matcher, projects, "/views/**/orders.view").files == (
            "views/deep/a/b/orders.view.lkml",
            "views/orders.view.lkml",
        )

    def test_a_star_in_a_folder_is_one_level(self, matcher, projects):
        assert match(matcher, projects, "/*/*.explore.lkml").files == (
            "explores/orders.explore.lkml",
        )

    def test_a_star_within_a_name(self, matcher, projects):
        assert match(matcher, projects, "/views/u*s.view").files == ("views/users.view.lkml",)

    def test_only_a_star_is_a_wildcard(self, matcher, projects):
        assert match(matcher, projects, "/views/[odd]?.view").files == ("views/[odd]?.view.lkml",)
        assert match(matcher, projects, "/views/[o*").files == ("views/[odd]?.view.lkml",)

    def test_a_wildcard_that_matches_nothing_names_no_files(self, matcher, projects):
        found = match(matcher, projects, "/nowhere/*.view")
        assert found.how == "files" and found.files == ()

    def test_files_of_another_project_are_not_matched(self, matcher, projects):
        assert "libs/core/views/accounts.view.lkml" not in match(matcher, projects, "/**/*").files


class TestOtherProjects:
    def test_a_local_dependency_in_the_workspace(self, matcher, projects):
        assert match(matcher, projects, "//core/views/*.view").files == (
            "libs/core/views/accounts.view.lkml",
        )

    def test_a_remote_dependency(self, matcher, projects):
        found = match(matcher, projects, "//block/views/sessions.view")
        assert found.how == "remote" and found.project == "block"

    def test_a_local_dependency_not_in_the_workspace(self, matcher, projects):
        found = match(matcher, projects, "//elsewhere/x.view")
        assert found.how == "project" and found.project == "elsewhere"

    def test_a_project_the_manifest_does_not_import(self, matcher, projects):
        # It is in the workspace, but Looker only reads projects the manifest names
        assert match(matcher, projects, "//other/views/x.view").how == "project"


class TestBounds:
    def test_each_match_is_counted_and_capped(self, projects, monkeypatch):
        files = {"": [f"views/v{i}.view.lkml" for i in range(200)]}
        matcher = Includes(files, projects)
        monkeypatch.setattr(includes, "MAX_MATCH_WORK", 300)
        with pytest.raises(TooMuchWork):
            matcher.match("/**/**/**/*.view", "a.model.lkml", projects[""])

    def test_a_pattern_cannot_backtrack(self, projects):
        name = "a" * 250 + ".view.lkml"
        matcher = Includes({"": [name]}, projects)
        start = time.perf_counter()
        assert matcher.match("/*a*a*a*a*a*a*a*a*b", "x.lkml", projects[""]).files == ()
        assert time.perf_counter() - start < 1

    def test_a_pattern_is_matched_once(self, matcher, projects):
        match(matcher, projects, "/views/*.view")
        work = matcher.work
        match(matcher, projects, "/views/*.view", file="explores/orders.explore.lkml")
        assert matcher.work == work
