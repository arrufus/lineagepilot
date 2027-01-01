"""Airflow files written to make the reader fail or spend without bound (task 12.3, design §10).

Each test is one finding of the 12.3 review, LP-257.3.3: a malformed asset URI took all Airflow
lineage out; ``.airflowignore`` had no total cap; a call on a long line copied the whole line;
each call of an imported helper walked its body again; a ``dbt ls`` line nested too deeply, or
with a ``unique_id`` that is not a string, raised; a ``pyvenv.cfg`` and the workspace walk
followed links; and a reason quoted the file uncut. Each parser also gets a property test: any
input is read or refused, never raised.
"""

from __future__ import annotations

import ast
import os
import sys
import textwrap

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from support import copy_impact_shop

from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.airflow import dag_static
from lineagepilot_core.readers.airflow.assets import identity, table_of, unreadable
from lineagepilot_core.readers.airflow.dag_static import (
    IGNORE_CHECKS_CUT,
    IGNORE_PATTERNS_CUT,
    _airflowignore,
    discover_dag_files,
    scan_dags,
)
from lineagepilot_core.readers.airflow.link import link_airflow
from lineagepilot_core.readers.airflow.scan import scan_airflow
from lineagepilot_core.readers.common import evaluator
from lineagepilot_core.readers.common.manifest import load_dbt_ls_file
from lineagepilot_core.readers.common.safe_io import walk_inside
from lineagepilot_core.readers.common.summary import TEXT_LIMIT

BAD_URIS = ["postgres://[warehouse/shop/main/orders", "postgres://h:port/shop/main/orders"]

_PIECES = ["postgres://", "snowflake://", "x-", "[", "]", ":", "@", "/", "%", "?", "#", "h", "9"]


@pytest.fixture(scope="module")
def shop(tmp_path_factory):
    return copy_impact_shop(tmp_path_factory.mktemp("hostile") / "impact_shop")


def _link(shop, body: str):
    (shop / "dags" / "assets.py").write_text(textwrap.dedent(body), encoding="utf-8")
    graph = index_project(shop).graph
    summary = link_airflow(graph, scan_airflow(shop, shop))
    return graph, summary


class TestAssetUris:
    @pytest.mark.parametrize("uri", BAD_URIS)
    def test_a_uri_that_cannot_be_split_is_a_reason_and_the_rest_is_linked(self, shop, uri):
        graph, _ = _link(
            shop,
            f"""
            from airflow.sdk import DAG, Asset
            from airflow.providers.standard.operators.bash import BashOperator
            with DAG("bad", schedule=[Asset("{uri}")]):
                BashOperator(task_id="t", bash_command="echo dbt", outlets=[Asset("{uri}")])
            with DAG("good"):
                BashOperator(task_id="t", bash_command="echo",
                             outlets=[Asset("postgres://h/impact_shop/main_raw/raw_orders")])
            """,
        )
        assert "source.impact_shop.shop.raw_orders" in {
            e.downstream for e in graph.edges if e.upstream == "airflow:good.t"
        }
        said = [u["reason"] for u in scan_airflow(shop, shop)["unresolved"] if u.get("asset")]
        assert len(said) == 2
        assert all("Airflow cannot read, so it names no table" in why for why in said)

    def test_a_reference_by_such_a_name_names_no_table(self):
        assert table_of("postgres://[x/a/b/c") is None
        assert identity("postgres://h:x/a") == "postgres://h:x/a"

    def test_the_reason_shows_a_long_uri_cut(self):
        why = unreadable("postgres://[" + "a" * 10_000)
        assert why is not None and len(why) < 300

    @settings(max_examples=300, deadline=None)
    @given(st.lists(st.sampled_from(_PIECES), max_size=40).map("".join) | st.text(max_size=80))
    def test_any_uri_names_a_table_or_none(self, uri):
        table_of(uri)
        identity(uri)
        unreadable(uri)


class TestIgnoreFiles:
    def test_patterns_past_the_cap_are_not_read_and_said(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dag_static, "MAX_IGNORE_PATTERNS", 3)
        for folder, patterns in (("a", "x\nq\n"), ("b", "q\nx\n")):
            (tmp_path / folder).mkdir()
            (tmp_path / folder / ".airflowignore").write_text(patterns, encoding="utf-8")
            (tmp_path / folder / "x.py").write_text("# airflow dag\n", encoding="utf-8")
        files, skipped, problems = discover_dag_files(str(tmp_path))
        assert problems.count(IGNORE_PATTERNS_CUT) == 1
        # b's second pattern, x, is past the cap: b/x.py is read
        assert [s["path"] for s in skipped if s["why"] == ".airflowignore"] == ["a/x.py"]
        assert files == [str(tmp_path / "b" / "x.py")]

    def test_checks_past_the_cap_are_not_made_and_said(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dag_static, "MAX_IGNORE_CHECKS", 10)
        (tmp_path / ".airflowignore").write_text("q1\nq2\nq3\nq4\n", encoding="utf-8")
        for n in range(10):
            (tmp_path / f"f{n}.py").write_text("# airflow dag\n", encoding="utf-8")
        files, _, problems = discover_dag_files(str(tmp_path))
        assert problems.count(IGNORE_CHECKS_CUT) == 1
        assert len(files) == 10

    def test_a_file_stops_at_the_patterns_left(self, tmp_path):
        (tmp_path / ".airflowignore").write_text("a\n# not one\nb\nc\n", encoding="utf-8")
        found = _airflowignore(str(tmp_path), str(tmp_path), [], 2)
        assert [i.glob for i in found] == ["a", "b"]

    @settings(max_examples=300, deadline=None)
    @given(
        st.lists(
            st.sampled_from(["*", "**", "/", "[", "]", "(", "!", "#", "a", "\n", "?", "\\"])
        ).map("".join)
        | st.text(max_size=200)
    )
    def test_any_ignore_file_is_read_or_said(self, tmp_path_factory, text):
        folder = tmp_path_factory.mktemp("ignore")
        (folder / ".airflowignore").write_text(text, encoding="utf-8", errors="surrogatepass")
        for pattern in _airflowignore(str(folder), str(folder), []):
            pattern.matches(str(folder / "dags" / "a.py"))


class TestLongLines:
    # Each file is written with newline="\n", so it holds `source` exactly on Windows too: a
    # segment keeps the file's own line endings (test_a_crlf_file_keeps_its_line_endings).

    def test_a_node_on_a_long_line_is_its_own_text(self, tmp_path):
        pad = "é" * evaluator.MAX_SEGMENT
        source = f"x = [{', '.join(['g(1)'] * 3)}, h('dbt run'), '{pad}']\n"
        path = tmp_path / "a.py"
        path.write_text(source, encoding="utf-8", newline="\n")
        scanner = _scanner(tmp_path, path)
        calls = [n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.Call)]
        assert [scanner._segment(c) for c in calls] == ["g(1)", "g(1)", "g(1)", "h('dbt run')"]

    def test_a_node_over_long_lines_is_cut_at_its_columns(self, tmp_path):
        pad = "#" + "x" * evaluator.MAX_SEGMENT
        source = f"y = 1; z = f(1,  {pad}\n  2)  {pad}\n"
        path = tmp_path / "a.py"
        path.write_text(source, encoding="utf-8", newline="\n")
        scanner = _scanner(tmp_path, path)
        call = next(n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.Call))
        assert scanner._segment(call) == f"f(1,  {pad}\n  2)"

    def test_short_lines_are_whole(self, tmp_path):
        source = "a = 1; b = f(2)  # dbt\n"
        path = tmp_path / "a.py"
        path.write_text(source, encoding="utf-8", newline="\n")
        call = next(n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.Call))
        assert _scanner(tmp_path, path)._segment(call) == source

    def test_a_crlf_file_keeps_its_line_endings(self, tmp_path):
        source = "a = 1; b = f(2)  # dbt\r\n"
        path = tmp_path / "a.py"
        path.write_bytes(source.encode("utf-8"))
        call = next(n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.Call))
        assert _scanner(tmp_path, path)._segment(call) == source

    def test_an_imported_helper_is_walked_once_for_all_its_calls(self, tmp_path, monkeypatch):
        path = tmp_path / "a.py"
        path.write_text("x = 1\n", encoding="utf-8")
        scanner = _scanner(tmp_path, path)
        helper = ast.parse("def make():\n    BashOperator(task_id='t')\n").body[0]
        walked: list[ast.AST] = []
        real = ast.walk

        def counting(node):
            walked.append(node)
            return real(node)

        monkeypatch.setattr(dag_static.ast, "walk", counting)
        first = scanner._operators_in(helper)
        assert scanner._operators_in(helper) is first
        assert walked == [helper]


def _scanner(workspace, path):
    from lineagepilot_core.readers.common.projects import ProjectIndex

    index = ProjectIndex(str(workspace))
    loader = dag_static.ModuleLoader(str(workspace), index)
    scanner = dag_static.FileScanner(str(path), index, loader)
    scanner.evaluate(path.read_bytes())
    return scanner


class TestDbtLs:
    def test_a_line_too_deep_or_whose_id_is_not_a_string_is_passed_over(self, tmp_path):
        path = tmp_path / "ls.json"
        good = '{"unique_id": "model.p.a", "resource_type": "model", "name": "a"}'
        lines = ['{"a": ' + "[" * 100_000 + "]" * 100_000 + "}", '{"unique_id": []}']
        lines += ['{"unique_id": 5}', good]
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        rows = load_dbt_ls_file(str(path), str(tmp_path))
        assert [r["unique_id"] for r in rows] == ["model.p.a"]

    @settings(max_examples=200, deadline=None)
    @given(
        st.lists(st.sampled_from(['{"unique_id":', "[", "]", "{", "}", "1", '"x"', ",", "\n"])).map(
            "".join
        )
        | st.text(max_size=200)
    )
    def test_any_dbt_ls_file_gives_rows_or_none(self, tmp_path_factory, text):
        folder = tmp_path_factory.mktemp("ls")
        (folder / "ls.json").write_text(text, encoding="utf-8", errors="surrogatepass")
        for row in load_dbt_ls_file(str(folder / "ls.json"), str(folder)):
            assert isinstance(row["unique_id"], str)


@pytest.mark.skipif(sys.platform == "win32", reason="needs symlinks")
class TestLinks:
    def test_a_link_out_is_listed_as_a_file_and_never_gone_into(self, tmp_path):
        outside = tmp_path / "outside"
        (outside / "deep").mkdir(parents=True)
        (outside / "deep" / "dag.py").write_text("# airflow dag\n", encoding="utf-8")
        space = tmp_path / "space"
        (space / "inner").mkdir(parents=True)
        os.symlink(outside, space / "out", target_is_directory=True)
        os.symlink(space / "inner", space / "in", target_is_directory=True)
        walked = list(walk_inside(str(space), str(space)))
        top = walked[0]
        assert sorted(top[1]) == ["in", "inner"] and top[2] == ["out"]
        assert [w[0] for w in walked[1:]] == [str(space / "inner")]

    def test_a_folder_whose_pyvenv_cfg_links_out_is_an_environment(self, tmp_path):
        outside = tmp_path / "outside"
        outside.mkdir()
        (outside / "pyvenv.cfg").write_text("home = /x\n", encoding="utf-8")
        space = tmp_path / "space"
        (space / "dags" / "tools").mkdir(parents=True)
        os.symlink(outside / "pyvenv.cfg", space / "dags" / "tools" / "pyvenv.cfg")
        (space / "dags" / "tools" / "dag.py").write_text("# airflow dag\n", encoding="utf-8")
        files, skipped, _ = discover_dag_files(str(space / "dags"), workspace=str(space))
        assert files == []
        assert skipped == [{"path": "tools", "why": "a Python environment's packages"}]


class TestReasons:
    def test_a_reason_that_quotes_the_file_is_cut(self, shop):
        selector = "x" * (2 * TEXT_LIMIT)
        graph, _ = _link(
            shop,
            f"""
            from airflow.sdk import DAG
            from cosmos import DbtTaskGroup, RenderConfig, ProjectConfig
            with DAG("cut"):
                DbtTaskGroup(group_id="g", project_config=ProjectConfig("dbt"),
                             render_config=RenderConfig(select=["{selector}"]))
            """,
        )
        reasons = [u.reason for u in graph.unresolved if u.subject.startswith("airflow:cut")]
        assert reasons and all(len(r) < TEXT_LIMIT + 1_000 for r in reasons)


class TestScanner:
    @settings(max_examples=200, deadline=None)
    @given(
        st.lists(
            st.sampled_from(
                ["DAG(", "Asset(", "'postgres://[", "BashOperator(", ")", ",", "[", "]", "\n"]
            ),
            max_size=60,
        ).map("".join)
    )
    def test_any_dag_file_is_scanned_or_said(self, tmp_path_factory, body):
        folder = tmp_path_factory.mktemp("dags")
        (folder / "dags").mkdir()
        header = "from airflow.sdk import DAG, Asset\n"
        (folder / "dags" / "a.py").write_text(header + body, encoding="utf-8")
        scan_dags(str(folder), ["dags"])
