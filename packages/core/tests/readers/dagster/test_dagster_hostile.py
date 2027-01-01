"""Dagster files written to make the reader fail or spend without bound (task 12.3, design §10).

Each test is one finding of the 12.3 review, LP-257.3.3: a pyproject header of ``[`` and spaces,
a ``key:`` glob of many stars and a key template of ``{% if`` took time polynomial or exponential
in their length; a key template was parsed again for each node; a selection nested deeply
overflowed the stack; a call on a long line copied the whole line; and a component or workspace
file, or a job, the reader failed on took all Dagster lineage out. Each parser also gets a
property test: any input is read or refused, never raised, and the linear rewrites agree with
the regular expressions they replace.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from support import copy_impact_shop

from lineagepilot_core.readers.dagster import components, jobs, keys, locations
from lineagepilot_core.readers.dagster.jobs import glob_matches
from lineagepilot_core.readers.dagster.keys import _tags, check_template
from lineagepilot_core.readers.dagster.projects import _table_name, read_tables
from lineagepilot_core.readers.dagster.reader import DagsterReader
from lineagepilot_core.readers.dagster.select_syntax import MAX_NESTING, NotRead, parse

READER = DagsterReader()
PYPROJECT = (
    '[project]\nname = "orch"\n\n[tool.dg]\ndirectory_type = "project"\n\n'
    '[tool.dg.project]\nroot_module = "orch"\n'
)
DEFS = "orchestration/src/orch/defs"
COMPONENT = (
    'type: dagster_dbt.DbtProjectComponent\nattributes:\n  project: "{{ project_root }}/../dbt"\n'
)

# The regular expressions the 12.3 fixes replaced, as oracles for what the rewrites give
_OLD_TABLE = re.compile(r"^\s*\[\s*([A-Za-z0-9_.\-\"' ]+?)\s*\]\s*(?:#.*)?$")
_OLD_TAG = re.compile(r"\{%(-?)\s*(if|elif|else|endif)\b(.*?)\s*(-?)%\}", re.S)


def _old_table(line: str) -> str | None:
    found = _OLD_TABLE.match(line)
    if found is None:
        return None
    return found.group(1).replace('"', "").replace("'", "").replace(" ", "")


def _old_glob(pattern: str, text: str) -> bool:
    return re.fullmatch(".*".join(re.escape(p) for p in pattern.split("*")), text) is not None


def write(root: Path, relative: str, text: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    copy_impact_shop(root / "dbt")
    write(root, "orchestration/pyproject.toml", PYPROJECT)
    return root


def read(repo: Path) -> dict:
    return READER.read(repo / "dbt", repo, ["."], None)


class TestPyprojectTables:
    def test_a_header_of_a_bracket_and_spaces_is_read_in_one_pass(self):
        assert read_tables("[" + " " * 200_000 + "\n" + PYPROJECT)["tool.dg.project"] == {
            "root_module": "orch"
        }

    @pytest.mark.parametrize(
        ("line", "table"),
        [("[ tool . dg ]", "tool.dg"), ("[\t'tool'.\"dg\"\t] # x", "tool.dg"), ("[ ]", "")],
    )
    def test_spaces_and_quotes_around_a_name_are_taken_out(self, line, table):
        assert _table_name(line) == table

    @settings(max_examples=300, deadline=None)
    @given(st.lists(st.sampled_from(list("[] \t.ab\"'#-_x\n")), max_size=24).map("".join))
    def test_a_header_is_read_as_the_old_pattern_read_it(self, line):
        assert _table_name(line) == _old_table(line)

    @settings(max_examples=300, deadline=None)
    @given(
        st.lists(st.sampled_from(["[", "]", " ", "tool.dg", "=", '"x"', "'", "\n", "#"])).map(
            "".join
        )
        | st.text(max_size=200)
    )
    def test_any_pyproject_gives_tables(self, text):
        assert isinstance(read_tables(text), dict)


class TestKeyGlobs:
    def test_many_stars_match_in_one_pass(self):
        assert not glob_matches("a*" * 2_000 + "b", "a" * 100_000)
        assert glob_matches("a*" * 2_000, "a" * 100_000)

    @settings(max_examples=500, deadline=None)
    @given(
        st.lists(st.sampled_from(list("ab*/")), max_size=8).map("".join),
        st.lists(st.sampled_from(list("ab/")), max_size=10).map("".join),
    )
    def test_a_glob_matches_as_the_old_pattern_matched(self, pattern, text):
        assert glob_matches(pattern, text) == _old_glob(pattern, text)


class TestKeyTemplates:
    def test_a_template_of_ifs_with_no_close_is_read_in_one_pass(self):
        assert check_template("{% if " * 100_000) is not None
        assert check_template("{% if" + " " * 100_000 + "x %}") is not None

    def test_a_template_is_parsed_once_for_all_its_nodes(self, monkeypatch):
        template = "{{ node.name }}-" + "x" * 50
        keys._parse.cache_clear()
        found: list[str] = []
        real = keys._tags

        def counting(text):
            found.append(text)
            return real(text)

        monkeypatch.setattr(keys, "_tags", counting)
        for _ in range(3):
            keys._parse(template)
        assert found == [template]

    @settings(max_examples=500, deadline=None)
    @given(
        st.lists(
            st.sampled_from(
                ["{%", "%}", "-", " ", "\n", "if", "elif", "else", "endif", "x", "{", "%"]
                + ["node.name == 'a'"]
            ),
            max_size=14,
        ).map("".join)
    )
    def test_tags_are_found_as_the_old_pattern_found_them(self, template):
        old = [
            (m.start(), m.end(), bool(m.group(1)), m.group(2), m.group(3), bool(m.group(4)))
            for m in _OLD_TAG.finditer(template)
        ]
        new = [
            (t.start, t.end, t.strip_before, t.word, t.rest, t.strip_after) for t in _tags(template)
        ]
        assert new == old

    @settings(max_examples=300, deadline=None)
    @given(
        st.lists(
            st.sampled_from(
                ["{{", "}}", "{%", "%}", " node", ".name", ".meta", "if", "endif", "'"]
            ),
            max_size=30,
        ).map("".join)
        | st.text(max_size=200)
    )
    def test_any_template_is_read_or_refused(self, template):
        assert check_template(template) is None or isinstance(check_template(template), str)


class TestSelections:
    def test_a_selection_nested_past_the_cap_is_not_read(self):
        for text in ("(" * 3_000 + "key:a" + ")" * 3_000, "not " * 2_400 + "a"):
            with pytest.raises(NotRead, match="nests over"):
                parse(text)

    def test_one_nested_to_the_cap_is_read(self):
        depth = MAX_NESTING
        assert parse("(" * depth + "key:a" + ")" * depth)["op"] == "keys"
        assert parse("not " * depth + "a")["op"] == "not"

    @settings(max_examples=500, deadline=None)
    @given(
        st.lists(
            st.sampled_from(
                ["(", ")", " and ", " or ", "not ", "key:", "group:", "a", "*", "+", "2", '"', " "]
            ),
            max_size=60,
        ).map("".join)
        | st.text(max_size=200)
    )
    def test_any_selection_is_read_or_refused(self, text):
        try:
            assert isinstance(parse(text), dict)
        except NotRead:
            pass


class TestLongLines:
    def test_calls_on_one_long_line_are_read(self, tmp_path):
        root = tmp_path / "repo"
        copy_impact_shop(root / "dbt")
        write(root, "orch/shop/__init__.py", "")
        calls = ",".join(["g(1)"] * 20_000)
        write(
            root,
            "orch/shop/defs.py",
            "from dagster import asset, Definitions\n@asset\ndef a():\n"
            f"    x = [{calls}, subprocess.run(['dbt', 'run'])]\n\n"
            "defs = Definitions(assets=[a])\n",
        )
        scan = read(root)
        assert any("runs dbt from Python" in u["reason"] for u in scan["located"])


class TestAFileTheReaderFailsOn:
    def test_a_component_file_costs_only_itself(self, repo, monkeypatch):
        write(repo, f"{DEFS}/bad/defs.yaml", COMPONENT)
        write(repo, f"{DEFS}/good/defs.yaml", COMPONENT)
        real = components._read

        def failing(component, attributes, *args):
            if "bad" in component.name:
                raise TypeError("a bug")
            return real(component, attributes, *args)

        monkeypatch.setattr(components, "_read", failing)
        scan = read(repo)
        assert [d["name"] for d in scan["definitions"]] == ["good"]
        assert (
            f"{DEFS}/bad/defs.yaml: the reader failed on this file: TypeError" in scan["problems"]
        )

    def test_a_workspace_file_costs_only_itself(self, repo, monkeypatch):
        write(repo, "orch/shop/__init__.py", "")
        write(repo, "orch/shop/defs.py", "from dagster import Definitions\ndefs = Definitions()\n")
        write(repo, "workspace.yaml", "load_from:\n  - python_module: orch.shop.defs\n")
        monkeypatch.setattr(
            locations, "_file_entries", lambda *a: (_ for _ in ()).throw(KeyError("a bug"))
        )
        scan = read(repo)
        assert "workspace.yaml: the reader failed on this file: KeyError" in scan["problems"]

    def test_a_job_the_reader_fails_on_is_an_unknown(self, monkeypatch):
        def failing(*args):
            raise ValueError("a bug")

        monkeypatch.setattr(jobs, "_resolve_job", failing)
        job = {"key": "k", "name": "j", "location": "loc", "status": "pending"}
        assets = jobs.Assets()
        assets.nodes.add("model.p.a")
        monkeypatch.setattr(jobs, "_locations", lambda *a: {"loc": assets})
        kept, _ = jobs.resolve([job], [], [], None)
        assert kept[0]["status"] == "unknown"
        assert kept[0]["reason"] == "the reader failed on this job's selection: ValueError"


@pytest.fixture(scope="module")
def shop_repo(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("dg") / "repo"
    copy_impact_shop(root / "dbt")
    write(root, "orchestration/pyproject.toml", PYPROJECT)
    return root


class TestScan:
    @settings(max_examples=150, deadline=None)
    @given(
        st.recursive(
            st.none()
            | st.booleans()
            | st.integers()
            | st.text(max_size=10)
            | st.sampled_from(
                ["{{ project_root }}/../dbt", "+orders", "key:a*", "{{ node.name }}"]
            ),
            lambda inner: (
                st.lists(inner, max_size=3)
                | st.dictionaries(
                    st.sampled_from(
                        ["project", "select", "exclude", "translation", "key", "group_name"]
                        + ["python_module", "python_file", "working_directory", "location_name"]
                    ),
                    inner,
                    max_size=3,
                )
            ),
            max_leaves=10,
        )
    )
    def test_any_component_and_workspace_are_read_or_said(self, shop_repo, value):
        text = json.dumps({"type": "dagster_dbt.DbtProjectComponent", "attributes": value})
        write(shop_repo, f"{DEFS}/a/defs.yaml", text)
        write(shop_repo, "workspace.yaml", json.dumps({"load_from": value}))
        write(shop_repo, "dagster_cloud.yaml", json.dumps({"locations": value}))
        scan = read(shop_repo)
        assert not [p for p in scan["problems"] if "the reader failed" in p]
