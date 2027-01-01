"""Databricks bundles written to make the reader fail or spend without bound (12.3, design §10).

Each test is one finding of the 12.3 review, LP-257.3.4:

- a ``for_each_task`` whose inputs nest too deeply, or are a YAML list, raised;
- references to nested lists overflowed the stack, and ``SET VAR x = x || x`` doubled a text
  each time;
- ``{{ }}``, ``RESTORE`` and a notebook's many-stringed lines took quadratic time;
- a long string aliased in many jobs was copied into each;
- an include, a task's file and ``.git`` were looked at through a link out;
- a job the reader failed on took all Databricks lineage out.

Each parser also gets a property test: any input is read or refused, never raised, and the
linear rewrites agree with the patterns they replace.
"""

from __future__ import annotations

import json
import os
import re
import sys

import pytest
from databricks_support import JOBS, make_repo, nightly, read, reasons, task
from hypothesis import given, settings
from hypothesis import strategies as st

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.bundle_references import MAX_NESTING, BundleReferences
from lineagepilot_core.readers.common.shell import GITHUB_EXPRESSION, JINJA
from lineagepilot_core.readers.databricks import jobs as databricks_jobs
from lineagepilot_core.readers.databricks.git_source import find_checkout
from lineagepilot_core.readers.databricks.jobs import _RESTORE, DYNAMIC_VALUE
from lineagepilot_core.readers.databricks.jupyter import NotNotebook, read_notebook
from lineagepilot_core.readers.databricks.sql_variables import MAX_TEXT, Session, placed

NB = "src/check.py"
CHECK = "# Databricks notebook source\nspark.table('main.orders')\n"
_OLD_RESTORE = re.compile(
    r"^\s*RESTORE\s+(?:TABLE\s+)?((?:`[^`]+`|[\w$]+)(?:\.(?:`[^`]+`|[\w$]+)){0,2})\s+TO\s+"
    r"(?:VERSION|TIMESTAMP)\s+AS\s+OF\b[^;]*;?\s*$",
    re.I,
)


@pytest.fixture
def repo(tmp_path):
    return make_repo(tmp_path / "repo")


def each(inputs: str) -> str:
    return nightly(
        f"- task_key: each\n  for_each_task:\n    inputs: {inputs}\n    task:\n"
        "      task_key: one\n      notebook_task:\n        notebook_path: ../src/check.py\n"
        "        base_parameters: {entity: '{{input}}'}\n"
    )


class TestForEach:
    def test_inputs_nested_too_deeply_are_not_known(self, repo):
        scan = read(repo, {JOBS: each("'" + "[" * 100_000 + "]" * 100_000 + "'"), NB: CHECK})
        record = task(scan, "each")
        why = "it runs its notebook_task once for each of its inputs, known only when the job runs"
        assert [(c, w) for c, w, _ in reasons(record)][-1] == ("loop_or_factory", why)
        assert record["python"] is None

    def test_inputs_written_as_a_yaml_list_are_each_a_run(self, repo):
        scan = read(repo, {JOBS: each("[[1, 2], {a: b}]"), NB: CHECK})
        assert task(scan, "each")["notes"] == [
            "its notebook_task is read once for each of its 2 inputs"
        ]


class TestReferences:
    def test_references_to_lists_nested_past_the_cap_are_not_filled_in(self):
        variables = {}
        for n in range(64):
            inner: object = f"${{var.v{n + 1}}}" if n < 63 else "end"
            for _ in range(20):
                inner = [inner]
            variables[f"v{n}"] = {"default": inner}
        filled = BundleReferences({"variables": variables}).fill("${var.v0}")
        assert {u.reason for u in filled.unfilled} == {
            f"filled in, the value would nest over {MAX_NESTING} deep"
        }

    @settings(max_examples=300, deadline=None)
    @given(
        st.recursive(
            st.sampled_from(["${var.a}", "${var.b}", "${bundle.name}", "x", "$${var.a}", "${"]),
            lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(max_size=3), inner),
            max_leaves=20,
        ),
        st.recursive(
            st.sampled_from(["${var.a}", "${var.b}", "1", "${var.a}${var.a}"]),
            lambda inner: st.lists(inner, max_size=3),
            max_leaves=10,
        ),
    )
    def test_any_references_are_filled_in_or_said(self, value, default):
        config = {"bundle": {"name": "b"}, "variables": {"a": {"default": default}, "b": {}}}
        BundleReferences(config).fill(value)


class TestSqlVariables:
    def test_a_text_doubled_past_the_cap_is_not_known(self):
        text = "DECLARE VARIABLE x STRING DEFAULT 'abcdefgh';\n" + "SET VAR x = x || x;\n" * 26
        text += "EXECUTE IMMEDIATE 'SELECT 1 FROM t' || x;\n"
        [executed] = [e for e in Session("databricks").read(text) if e.texts]
        assert all(len(placed(t)) < MAX_TEXT for t in executed.texts)

    @settings(max_examples=300, deadline=None)
    @given(
        st.lists(
            st.sampled_from(
                ["DECLARE ", "VARIABLE ", "SET ", "VAR ", "x ", "= ", "'a' ", "|| ", "CASE "]
                + ["WHEN ", "THEN ", "END ", "EXECUTE IMMEDIATE ", "(", ")", ";", "\n", "NULL "]
            ),
            max_size=40,
        ).map("".join)
    )
    def test_any_sql_is_read(self, text):
        Session("databricks").read(text)


class TestPatterns:
    @pytest.mark.parametrize("syntax", [JINJA, GITHUB_EXPRESSION, DYNAMIC_VALUE])
    def test_templates_with_no_close_are_found_in_one_pass(self, syntax):
        assert not syntax.search(syntax.opens[0] * 200_000)

    @settings(max_examples=500, deadline=None)
    @given(
        st.sampled_from([JINJA, GITHUB_EXPRESSION, DYNAMIC_VALUE]),
        st.lists(st.sampled_from(["{", "}", "%", "$", "{{", "}}", "{%", "%}", "x", "\n"])).map(
            "".join
        ),
    )
    def test_templates_are_found_as_their_patterns_found_them(self, syntax, text):
        assert list(syntax.spans(text)) == [m.span() for m in syntax.pattern.finditer(text)]

    def test_restore_with_a_long_tail_is_matched_in_one_pass(self):
        assert _RESTORE.match("RESTORE t TO VERSION AS OF 1" + " " * 200_000 + ";x") is None

    @settings(max_examples=500, deadline=None)
    @given(st.lists(st.sampled_from([" ", ";", "\n", "1", "x", "\t", "--"]), max_size=12))
    def test_restore_matches_as_its_old_pattern_did(self, tail):
        text = "RESTORE TABLE a.b TO VERSION AS OF" + "".join(tail)
        old, new = _OLD_RESTORE.match(text), _RESTORE.match(text)
        assert (old and old.groups()) == (new and new.groups())


class TestNotebooks:
    def test_a_line_of_many_strings_is_one_line(self):
        cell = {"cell_type": "code", "source": ["x"] * 200_000 + ["\n", "y"]}
        notebook = read_notebook(json.dumps({"cells": [cell], "metadata": {}}))
        assert [len(line[0]) for line in notebook.cells[0].lines] == [200_000, 1]

    @settings(max_examples=300, deadline=None)
    @given(
        st.lists(
            st.sampled_from(['{"cells": [', '{"cell_type": "code", "source": ', '["a\\n"', "]"])
            | st.sampled_from(["}", ",", '"x"', "[", '"metadata": {}', "null", "\\", "1"]),
            max_size=30,
        ).map("".join)
        | st.text(max_size=200)
    )
    def test_any_notebook_is_read_or_refused(self, text):
        try:
            read_notebook(text)
        except NotNotebook:
            pass


class TestAliases:
    def test_a_string_aliased_past_the_budget_is_a_limit(self, repo, monkeypatch):
        monkeypatch.setattr(safe_yaml, "MAX_EXPANDED_TEXT", 50_000)
        big = "x" * 1_000
        lines = ["resources:", "  jobs:", f"    j0: {{name: &big '{big}'}}"]
        lines += [f"    j{n}: {{name: *big}}" for n in range(1, 100)]
        scan = read(repo, {JOBS: "\n".join(lines) + "\n"})
        assert scan["jobs"] == []
        assert [u["reason"] for u in scan["unknowns"]] == [
            "the YAML's aliases expand past 50,000 characters"
        ]

    def test_without_aliases_a_file_is_within_it(self):
        text = "a: '" + "x" * 1_000 + "'\n"
        assert safe_yaml._check_expansion(safe_yaml.compose(text), 10, 1_001) == (3, 1_001)


@pytest.mark.skipif(sys.platform == "win32", reason="needs symlinks")
class TestLinks:
    def test_an_include_through_a_link_out_is_not_looked_at(self, repo, tmp_path):
        outside = tmp_path / "outside"
        outside.mkdir()
        os.symlink(outside, repo / "linked", target_is_directory=True)
        text = (repo / "databricks.yml").read_text(encoding="utf-8")
        (repo / "databricks.yml").write_text(
            text.replace("  - resources/*.yml\n", "  - resources/*.yml\n  - linked/jobs.yml\n"),
            encoding="utf-8",
        )
        scan = read(repo)
        assert any(
            u["reason"] == "the include linked/jobs.yml leads out of the workspace, and is not read"
            for u in scan["unknowns"]
        )

    def test_a_dot_git_that_links_out_is_not_a_checkout(self, tmp_path):
        outside = tmp_path / "outside"
        (outside / ".git").mkdir(parents=True)
        (outside / ".git" / "config").write_text('[remote "origin"]\n url = x\n', "utf-8")
        space = tmp_path / "space"
        space.mkdir()
        os.symlink(outside / ".git", space / ".git", target_is_directory=True)
        assert find_checkout(str(space), ".") is None


class TestAJobTheReaderFailsOn:
    def test_it_costs_only_itself(self, repo, monkeypatch):
        real = databricks_jobs._Jobs.job

        def failing(self, key, job):
            if key == "bad":
                raise TypeError("a bug")
            return real(self, key, job)

        monkeypatch.setattr(databricks_jobs._Jobs, "job", failing)
        text = "resources:\n  jobs:\n    bad: {name: bad}\n    good: {name: good}\n"
        scan = read(repo, {JOBS: text})
        assert [j["key"] for j in scan["jobs"]] == ["good"]
        assert f"{JOBS}: the reader failed on the job 'bad': TypeError" in scan["problems"]


class TestBundles:
    @settings(max_examples=100, deadline=None)
    @given(
        st.recursive(
            st.none()
            | st.booleans()
            | st.integers()
            | st.text(max_size=10)
            | st.sampled_from(["${var.catalog}", "{{job.id}}", "../src/check.py", "*.yml"]),
            lambda inner: (
                st.lists(inner, max_size=3)
                | st.dictionaries(
                    st.sampled_from(
                        ["tasks", "task_key", "notebook_task", "notebook_path", "for_each_task"]
                        + ["inputs", "task", "spark_python_task", "python_file", "dbt_task"]
                        + ["commands", "sql_task", "file", "path", "parameters", "libraries"]
                    ),
                    inner,
                    max_size=4,
                )
            ),
            max_leaves=14,
        )
    )
    def test_any_job_is_read_or_said(self, tmp_path_factory, value):
        repo = make_repo(tmp_path_factory.mktemp("bundle") / "repo")
        text = json.dumps({"resources": {"jobs": {"nightly": value}}})
        scan = read(repo, {JOBS: text, NB: CHECK})
        assert not [p for p in scan["problems"] if "the reader failed" in p]
