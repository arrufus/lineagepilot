"""Hostile bundles (task 10.4): a workspace chooses every file the bundle reader reads, so none may
make it read outside the workspace, run anything, or take unbounded time or memory. Each case ends
in an unknown or a problem that says what was not read, never in an error."""

from __future__ import annotations

import os

import pytest
from test_bundle_loading import bundles, one, reasons, write

from lineagepilot_core.readers.common import globs
from lineagepilot_core.readers.databricks import bundle as bundle_module
from lineagepilot_core.readers.databricks import discovery, scan
from lineagepilot_core.readers.databricks.bundle import REFUSED

needs_fifo = pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="no FIFOs here")


def links_out(tmp_path):
    """A workspace, and a folder beside it with a bundle file and a secret in it."""
    outside = tmp_path / "outside"
    write(outside, {"secret.yml": "resources: {jobs: {secret: {}}}\n"})
    space = tmp_path / "space"
    space.mkdir()
    return space, outside


class TestFiles:
    def test_a_file_over_the_cap_is_not_read(self, tmp_path, monkeypatch):
        monkeypatch.setattr(bundle_module, "FILE_SIZE_CAP", 100)
        bundle = one(tmp_path, {"databricks.yml": "bundle: {name: shop}\n" + "# x\n" * 50})
        assert reasons(bundle) == [("limit", "the file is over 0 MB, and was not read", 1)]
        assert bundle.config is None and bundle.files == []

    def test_what_a_read_may_take_from_every_bundle(self, tmp_path, monkeypatch):
        monkeypatch.setattr(scan, "MAX_TOTAL", 10)
        write(tmp_path, {"a/databricks.yml": "bundle: {name: a}\n", "b/databricks.yml": "x: 1\n"})
        read = scan.read_bundles(os.path.realpath(tmp_path))
        a, b = read.bundles
        assert a.name == "a" and b.config is None
        assert reasons(b) == [
            (
                "limit",
                "the workspace's bundles have over 0 MB of files, and this one was not read",
                1,
            )
        ]
        assert read.problems == ["1 bundle file was not read: over 0 MB was read first"]

    def test_aliases_that_expand_past_the_budget(self, tmp_path):
        lines = ["a: &a [x, x, x, x, x, x, x, x, x, x]"]
        lines += [
            f"{c}: &{c} [*{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}]"
            for p, c in zip("abcdefg", "bcdefgh", strict=True)
        ]
        bundle = one(tmp_path, {"databricks.yml": "\n".join(lines) + "\n"})
        ((category, reason, _),) = reasons(bundle)
        assert category == "limit" and "aliases expand past" in reason

    def test_nesting_too_deep_to_follow(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "a: " + "[" * 5000 + "]" * 5000 + "\n"})
        assert reasons(bundle) == [("limit", "the YAML is nested too deeply", 1)]

    def test_a_file_that_goes_before_its_size_is_read(self, tmp_path, monkeypatch):
        write(tmp_path, {"databricks.yml": "bundle: {name: shop}\n"})

        def gone(path):
            raise FileNotFoundError(path)

        monkeypatch.setattr(os.path, "getsize", gone)
        (bundle,) = bundles(tmp_path)
        assert bundle.problems == ["databricks.yml could not be read"]
        assert bundle.config is None and bundle.unknowns == []

    def test_a_file_replaced_while_it_is_read(self, tmp_path, monkeypatch):
        write(tmp_path, {"databricks.yml": "bundle: {name: shop}\n"})
        monkeypatch.setattr(bundle_module, "read_capped", lambda *_: None)
        (bundle,) = bundles(tmp_path)
        assert bundle.problems == ["databricks.yml could not be read"]
        assert bundle.config is None and bundle.files == []

    @pytest.mark.parametrize(
        ("data", "problem", "line"),
        [
            (b"bundle:\n  name: [unclosed\n", "the YAML cannot be parsed: ", 3),
            (b"bundle: {name: \xff\xfe}\n", "the YAML cannot be parsed: ", 1),
            (b"a: 1\n---\nb: 2\n", "the YAML cannot be parsed: ", 2),
            (b"a: !Custom x\n", "the YAML cannot be parsed: ", 1),
        ],
    )
    def test_a_file_that_cannot_be_parsed(self, tmp_path, data, problem, line):
        (tmp_path / "databricks.yml").write_bytes(data)
        (bundle,) = bundles(tmp_path)
        ((category, reason, at),) = reasons(bundle)
        assert (category, at) == ("syntax_error", line) and reason.startswith(problem)
        assert bundle.files == ["databricks.yml"] and bundle.config is None

    def test_a_file_that_is_not_a_mapping_is_refused(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "include: [a.yml]\n", "a.yml": "- 1\n- 2\n"})
        assert bundle.refused == ["the file is not a mapping of settings"]
        assert bundle.unknowns[0]["file"] == "a.yml"
        assert one(tmp_path / "b", {"databricks.yml": "just text\n"}).refused

    def test_a_file_with_nothing_in_it(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "# a comment\n"})
        assert bundle.target == "default" and bundle.unknowns == []
        bundle = one(tmp_path / "b", {"databricks.yml": "~\n"})
        assert bundle.target == "default" and bundle.unknowns == []

    def test_a_folder_whose_path_the_cli_refuses(self, tmp_path):
        write(tmp_path, {"jobs[1]/databricks.yml": "bundle: {name: x}\n"})
        (bundle,) = bundles(tmp_path)
        assert bundle.refused == ["its folder's path holds one of * ? [ ] ^"]
        assert bundle.name == "x"  # read as far as it can be

    def test_too_many_bundles(self, tmp_path, monkeypatch):
        monkeypatch.setattr(discovery, "MAX_BUNDLES", 2)
        write(tmp_path, {f"b{n}/databricks.yml": "" for n in range(4)})
        found = discovery.discover(str(tmp_path), ["."])
        assert list(found.bundles) == ["b0", "b1"]
        assert found.problems == ["more than 2 bundles; the rest were not read"]


class TestOutOfTheWorkspace:
    def test_a_root_file_that_links_out_is_not_a_bundle(self, tmp_path):
        space, outside = links_out(tmp_path)
        write(outside, {"databricks.yml": "bundle: {name: secret}\n"})
        (space / "databricks.yml").symlink_to(outside / "databricks.yml")
        (space / "linked").symlink_to(outside, target_is_directory=True)
        assert bundles(space) == []

    def test_an_include_that_links_out_is_not_read(self, tmp_path):
        space, outside = links_out(tmp_path)
        (space / "resources").mkdir()
        (space / "resources" / "secret.yml").symlink_to(outside / "secret.yml")
        (space / "linked").symlink_to(outside, target_is_directory=True)
        bundle = one(
            space,
            {
                "databricks.yml": (
                    "include:\n  - resources/*.yml\n  - resources/secret.yml\n  - linked/*.yml\n"
                )
            },
        )
        assert bundle.files == ["databricks.yml"]
        assert reasons(bundle) == [
            (
                "not_literal",
                "the include resources/secret.yml leads out of the workspace, and is not read",
                3,
            )
        ]
        assert "secret" not in repr(bundle.config)

    @needs_fifo
    def test_a_file_that_is_not_a_regular_file(self, tmp_path):
        os.mkfifo(tmp_path / "databricks.yml")
        assert bundles(tmp_path) == []
        os.remove(tmp_path / "databricks.yml")
        write(tmp_path, {"databricks.yml": "include: ['*.yml']\n"})
        os.mkfifo(tmp_path / "pipe.yml")
        (bundle,) = bundles(tmp_path)  # opened without blocking: never waits on a writer
        assert bundle.files == ["databricks.yml"] and bundle.problems == [
            "pipe.yml could not be read"
        ]


class TestIncludesBounded:
    def test_too_many_included_files(self, tmp_path, monkeypatch):
        monkeypatch.setattr(bundle_module, "MAX_INCLUDED", 2)
        bundle = one(
            tmp_path,
            {"databricks.yml": "include: ['*.yml']\n", **{f"{c}.yml": "x: 1\n" for c in "abc"}},
        )
        assert bundle.files == ["databricks.yml", "a.yml", "b.yml"]
        assert reasons(bundle) == [
            ("limit", "the bundle includes over 2 files; the rest were not read", 1)
        ]

    def test_matching_takes_bounded_work(self, tmp_path, monkeypatch):
        monkeypatch.setattr(globs, "MAX_MATCH_WORK", 20)
        bundle = one(
            tmp_path,
            {"databricks.yml": "include: ['*/*/*.yml']\n", "a/b/c.yml": "x: 1\n", "a/b/d.yml": ""},
        )
        assert reasons(bundle) == [
            (
                "limit",
                "matching the include */*/*.yml would take more work than the reader's limit",
                1,
            )
        ]

    def test_entries_that_are_not_patterns_are_passed_over(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "include: [1, {a: b}, null]\n"})
        assert bundle.files == ["databricks.yml"] and bundle.unknowns == []
        # Not a list: the CLI's types drop it
        bundle = one(tmp_path / "b", {"databricks.yml": "include: a.yml\n", "a.yml": "x: 1\n"})
        assert bundle.files == ["databricks.yml"]


class TestMerging:
    def test_a_merge_too_deep_for_the_reader(self, tmp_path, monkeypatch):
        def deep(left, right):
            raise RecursionError

        monkeypatch.setattr(bundle_module, "merge", deep)
        bundle = one(tmp_path, {"databricks.yml": "include: [a.yml]\n", "a.yml": "x: 1\n"})
        assert ("limit", "the files are nested too deeply to merge", 1) in reasons(bundle)
        assert ("limit", "the target is nested too deeply to merge", 1) in reasons(bundle)

    def test_a_targets_git_that_cannot_be_merged(self, tmp_path):
        bundle = one(
            tmp_path,
            {"databricks.yml": "bundle: {git: {branch: a}}\ntargets:\n  dev:\n    git: [x]\n"},
        )
        assert bundle.refused == ["cannot merge a mapping with a list"]

    def test_a_bundle_section_that_is_not_a_mapping(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "bundle: shop\n"})
        assert bundle.name is None and bundle.config.get("bundle", "target").value == "default"

    def test_what_the_cli_refuses_says_so(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "include: ['/x.yml']\n"})
        assert bundle.unknowns[0]["reason"] == f"{REFUSED}: /x.yml: includes must be relative paths"
