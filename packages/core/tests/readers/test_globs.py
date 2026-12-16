"""Patterns that name files (LP-96p): across folders, as Looker's includes have them, and Go's, as
the Databricks CLI 1.28.0 expands a bundle's ``include:``."""

from __future__ import annotations

import os
import time

import pytest

from lineagepilot_core.readers.common import globs
from lineagepilot_core.readers.common.globs import (
    BadPattern,
    TooMuchWork,
    go_glob,
    go_match,
    match_across_folders,
)


class TestAcrossFolders:
    @pytest.mark.parametrize(
        ("pattern", "path", "matches"),
        [
            ("views/*.lkml", "views/a.lkml", True),
            ("**/*.lkml", "a.lkml", True),  # ** may be no folder at all
            ("**/*.lkml", "a/b/c/d.lkml", True),
            ("a/**/b/*.lkml", "a/x/y/b/c.lkml", True),
            ("a/**/b/*.lkml", "a/b/c.lkml", True),
            ("a/**", "a/b/c", True),  # a folder that ends /**, as a pipeline's glob does
            ("a/**", "b/c", False),
            ("*.lkml", "a/b.lkml", False),  # * is one name
        ],
    )
    def test_double_star_is_any_number_of_folders(self, pattern, path, matches):
        assert match_across_folders(pattern.split("/"), path.split("/")) is matches

    def test_the_work_is_counted(self):
        spent = []
        assert match_across_folders(["**", "**", "*.x"], ["a", "b", "c.x"], spent.append)
        assert spent == [4]  # each place the last component could be tried, the end included


class TestGoMatch:
    """Go's ``filepath.Match`` on Linux and macOS: our own cases. Go's table in
    ``path/filepath/match_test.go`` (go1.25.5) was checked too, and agrees, 56 of 56."""

    @pytest.mark.parametrize(
        ("pattern", "name"),
        [
            ("*.yml", "job.yml"),
            ("*.yml", ".hidden.yml"),  # unlike a shell, * matches a leading dot
            ("**.yml", "job.yml"),  # ** is two *
            ("j?b.yml", "job.yml"),
            ("[jk]ob.yml", "kob.yml"),
            ("[a-z]ob.yml", "job.yml"),
            ("[^x]ob.yml", "job.yml"),
            ("\\*.yml", "*.yml"),  # \\ takes the next character as written
            ("[\\]]", "]"),
            ("*a*b*c", "xaybzc"),
            ("résumé*", "résumé.yml"),
            ("", ""),
        ],
    )
    def test_what_matches(self, pattern, name):
        assert go_match(pattern, name)

    @pytest.mark.parametrize(
        ("pattern", "name"),
        [
            ("*.yml", "a/job.yml"),  # never across a /
            ("**/*.yml", "a/b/job.yml"),  # ** does not cross folders either
            ("?", "/"),
            ("[^j]ob.yml", "job.yml"),
            ("[a-c]ob.yml", "job.yml"),
            ("\\*.yml", "x.yml"),
            ("*.yml", "job.yaml"),
            ("job", "job.yml"),  # the whole name, not a part of it
            ("job?", "job"),
        ],
    )
    def test_what_does_not(self, pattern, name):
        assert not go_match(pattern, name)

    def test_a_pattern_of_folders_matches_only_that_many(self):
        assert go_match("resources/**/*.yml", "resources/jobs/a.yml")
        assert not go_match("resources/**/*.yml", "resources/a.yml")
        assert not go_match("resources/**/*.yml", "resources/jobs/x/a.yml")

    @pytest.mark.parametrize(
        "pattern", ["[", "a[", "[]a]", "[-]", "[x-]", "\\", "[a-b-c]", "x[", "[\\"]
    )
    def test_a_malformed_pattern_is_refused_even_where_the_name_fails_first(self, pattern):
        with pytest.raises(BadPattern):
            go_match(pattern, "zzz")

    def test_a_pattern_cannot_backtrack(self):
        start = time.perf_counter()
        assert not go_match("*a" * 50 + "*b", "a" * 5_000)
        assert time.perf_counter() - start < 1


def write(root, *paths):
    for relative in paths:
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x: 1\n")


BUNDLE = (
    "databricks.yml",
    "resources/a.yml",
    "resources/b.yaml",
    "resources/jobs/c.yml",
    "resources/jobs/deep/d.yml",
    "resources/.hidden.yml",
    "resources/pipelines/e.yml",
)


class TestGoGlob:
    @pytest.fixture
    def bundle(self, tmp_path):
        write(tmp_path, *BUNDLE)
        return tmp_path

    def found(self, bundle, pattern, workspace=None):
        return go_glob(str(bundle), pattern, str(workspace or bundle))

    def test_as_the_cli_expands_an_include(self, bundle):
        assert self.found(bundle, "resources/*.yml") == ["resources/.hidden.yml", "resources/a.yml"]
        assert self.found(bundle, "resources/**/*.yml") == [
            "resources/jobs/c.yml",
            "resources/pipelines/e.yml",
        ]  # one folder down, never deeper
        assert self.found(bundle, "*/*/c.yml") == ["resources/jobs/c.yml"]
        assert self.found(bundle, "*.yml") == ["databricks.yml"]
        # Folders as well as files, as Go's Glob names them: the CLI then refuses them
        assert self.found(bundle, "resources/j*") == ["resources/jobs"]

    def test_an_include_is_cleaned_as_filepath_join_cleans_it(self, bundle):
        assert self.found(bundle, "./resources//jobs/../*.yml") == [
            "resources/.hidden.yml",
            "resources/a.yml",
        ]

    @pytest.mark.parametrize("folder", ["b[1]", "back\\slash", "star*"])
    def test_the_bundles_folder_is_never_a_pattern(self, tmp_path, folder):
        """A bundle under a folder whose path Go would read as a pattern: a Windows path's ``\\``
        as an escape, as it failed on Windows (LP-1tq). On Windows ``\\`` is a separator, and a
        name cannot hold ``*``."""
        if os.name == "nt" and "*" in folder:
            pytest.skip("Windows names cannot hold *")
        bundle = tmp_path / folder
        write(bundle, *BUNDLE)
        assert self.found(bundle, "resources/*.yml", tmp_path) == [
            "resources/.hidden.yml",
            "resources/a.yml",
        ]
        assert self.found(bundle, "resources/a.yml", tmp_path) == ["resources/a.yml"]

    def test_an_absolute_include_is_refused(self, bundle):
        with pytest.raises(ValueError, match="relative"):
            self.found(bundle, "/resources/*.yml")

    def test_a_path_with_no_pattern_is_returned_if_it_is_there(self, bundle):
        assert self.found(bundle, "resources/a.yml") == ["resources/a.yml"]
        assert self.found(bundle, "resources/none.yml") == []
        assert self.found(bundle, "resources/*/none.yml") == []

    def test_an_include_may_leave_the_bundle_but_not_the_workspace(self, tmp_path):
        write(tmp_path, "shared/s.yml", "bundle/databricks.yml")
        bundle = tmp_path / "bundle"
        assert self.found(bundle, "../shared/*.yml", tmp_path) == ["../shared/s.yml"]
        assert self.found(bundle, "../shared/s.yml", tmp_path) == ["../shared/s.yml"]
        assert self.found(bundle, "../shared/*.yml") == []
        assert self.found(bundle, "../shared/s.yml") == []

    def test_nothing_outside_the_workspace(self, bundle, tmp_path_factory):
        outside = tmp_path_factory.mktemp("outside")
        write(outside, "secret.yml")
        (bundle / "resources" / "link").symlink_to(outside, target_is_directory=True)
        assert self.found(bundle, "resources/link/*.yml") == []
        assert go_glob(str(outside), "*.yml", str(bundle)) == []
        assert go_glob(str(outside), "secret.yml", str(bundle)) == []
        assert self.found(bundle, f"../{outside.name}/*.yml") == []
        assert self.found(bundle, "resources/l*") == ["resources/link"]  # the name, as written

    def test_a_folder_that_cannot_be_listed_names_nothing(self, bundle):
        locked = bundle / "resources" / "jobs"
        locked.chmod(0)
        try:
            if os.access(locked, os.R_OK):
                pytest.skip("this user can read any folder")
            assert self.found(bundle, "resources/jobs/*.yml") == []
        finally:
            locked.chmod(0o755)

    def test_a_malformed_pattern_is_refused(self, bundle):
        with pytest.raises(BadPattern):
            self.found(bundle, "resources/[.yml")
        with pytest.raises(BadPattern):  # Go checks the whole pattern first
            self.found(bundle, "none/[.yml")

    def test_the_work_is_counted_and_capped(self, bundle):
        spent = []

        def spend(n):
            spent.append(n)
            if sum(spent) > 50:
                raise TooMuchWork

        with pytest.raises(TooMuchWork):
            go_glob(str(bundle), "*/*/*.yml", str(bundle), spend)
        assert globs.MAX_MATCH_WORK == 5_000_000  # Looker's, for a reader's whole read
