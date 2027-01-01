"""The readers' shared code, given files written to make it fail or spend without bound (12.3).

Each test is one finding of the 12.3 review, LP-257.3.5:

- a YAML scalar PyYAML could not build, such as the date ``2020-99-99`` or ``!!bool maybe``,
  raised ``ValueError``, ``KeyError`` or ``IndexError``, where every caller catches
  ``yaml.YAMLError`` alone;
- JSON nested too deeply for the standard library raised ``RecursionError``, which no caller
  caught, and a manifest's section or field of another type than dbt writes raised later;
- ``{{ }}``, ``{% %}``, ``{# #}``, ``config(`` and ``tags=[`` were found with patterns that took
  time quadratic in a text of openings with no closing;
- the evaluator built an f-string, a ``.format()``, a ``%`` or a ``.join()`` before checking its
  length, 100 MB from a 100 KB line, kept a literal of any length, and split into any number of
  items;
- a selector's depth that is not an integer raised ``ValueError``, and its reasons quoted a
  definition whole;
- the stand-in manifest read every file of the project, each capped and none in total;
- an unknown kept a reason of any length.

Each parser also gets a property test: any input is read or refused, never raised, and the
linear rewrites agree with the patterns they replace.
"""

from __future__ import annotations

import os
import re
import time
import tracemalloc

import pytest
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st

from lineagepilot_core.graph.model import TEXT_LIMIT, Confidence, Evidence, Origin, Unresolved
from lineagepilot_core.parsers import _json, safe_yaml
from lineagepilot_core.readers.common import delimited, shell, sql_tables, standin, yaml_values
from lineagepilot_core.readers.common.evaluator import (
    MAX_ITEMS,
    MAX_STRING,
    Evaluator,
    ModuleLoader,
)
from lineagepilot_core.readers.common.manifest import (
    ManifestError,
    load_manifest,
    manifest_from_dict,
)
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.selector import select
from lineagepilot_core.readers.common.values import Unknown

DEEP = "[" * 100_000 + "]" * 100_000
_OLD_EXPRESSION = re.compile(r"\{\{.*?\}\}", re.S)
_OLD_BLOCK = re.compile(r"\{%.*?%\}", re.S)
_OLD_COMMENT = re.compile(r"\{#.*?#\}", re.S)
_OLD_CONFIG = re.compile(r"""\bconfig\((?P<body>[^)]*)\)""", re.S)
_OLD_TAGS = re.compile(r"""tags\s*=\s*(\[[^\]]*\]|['"][^'"]+['"])""")


def _json_values():
    leaves = st.none() | st.booleans() | st.integers() | st.text(max_size=8)
    return st.recursive(
        leaves,
        lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(max_size=8), inner),
        max_leaves=12,
    )


class TestJson:
    def test_json_too_deep_for_the_decoder_is_a_value_error(self):
        with pytest.raises(ValueError, match="nested too deeply"):
            _json.loads(DEEP)

    def test_a_manifest_too_deep_is_a_manifest_error(self, tmp_path):
        (tmp_path / "manifest.json").write_text('{"nodes": ' + DEEP + "}", encoding="utf-8")
        with pytest.raises(ManifestError, match="TooDeep"):
            load_manifest(str(tmp_path / "manifest.json"), root=str(tmp_path))

    @pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFOs are POSIX's")
    def test_a_fifo_is_refused_without_blocking(self, tmp_path):
        os.mkfifo(tmp_path / "manifest.json")
        with pytest.raises(OSError, match="not a regular file"):
            _json.load_file(tmp_path / "manifest.json")

    @settings(max_examples=300, deadline=None)
    @given(st.text(alphabet='[]{}":,0 \\nul', max_size=60))
    def test_any_text_is_json_or_a_value_error(self, text):
        try:
            _json.loads(text)
        except ValueError:
            pass


# Each raised ValueError, KeyError or IndexError out of PyYAML's constructors before (12.3)
_BAD_SCALARS = [
    "a: 2020-99-99",
    "a: " + "9" * 5_000,
    "a: !!timestamp x",
    "a: !!timestamp 2020-01-01T25:00:00",
    "a: !!bool maybe",
    "a: !!int x",
    "a: !!int ''",
    "a: !!float x",
]


def _loaders(text):
    """Every way the readers turn YAML text into values."""
    yield lambda: safe_yaml.load(text)
    yield lambda: list(safe_yaml.load_documents(text))
    yield lambda: safe_yaml.load(text, core=True)
    yield lambda: list(safe_yaml.load_documents(text, core=True))
    # As the readers call it: an empty document composes to no node, which they read as {}
    yield (
        lambda: (
            (node := safe_yaml.compose(text, core=True)) is None
            or yaml_values.from_yaml(node, "f.yml")
        )
    )


class TestYamlValues:
    @pytest.mark.parametrize("text", _BAD_SCALARS)
    def test_a_scalar_that_cannot_be_built_is_a_yaml_error(self, text):
        for load in _loaders(text):
            try:
                load()
            except yaml.YAMLError:
                pass

    @pytest.mark.parametrize("text", ["a: 2020-99-99", "a: !!bool maybe"])
    def test_it_is_said_as_a_yaml_error_of_its_own(self, text):
        with pytest.raises(safe_yaml.YAMLBadValue, match="its tag or its form cannot be"):
            safe_yaml.load(text)

    def test_a_schema_file_with_one_is_said_and_the_rest_read(self, tmp_path):
        (tmp_path / "dbt_project.yml").write_text("name: p\n", encoding="utf-8")
        (tmp_path / "models").mkdir()
        (tmp_path / "models" / "m.sql").write_text("select 1\n", encoding="utf-8")
        (tmp_path / "models" / "bad.yml").write_text(
            "version: 2\nmodels:\n  - name: m\n    meta: {since: 2020-99-99}\n", encoding="utf-8"
        )
        manifest = standin.build_standin(str(tmp_path))
        assert [node.name for node in manifest.nodes.values()] == ["m"]
        assert any("YAML not parsed" in note and "YAMLBadValue" in note for note in manifest.notes)

    @settings(max_examples=500, deadline=None)
    @given(
        st.lists(
            st.sampled_from(
                [
                    "a: ",
                    "- ",
                    "!!int ",
                    "!!bool ",
                    "!!timestamp ",
                    "!!float ",
                    "!!str ",
                    "2020-",
                    "99-",
                    "01",
                    "T25:00",
                    "x",
                    "1e5",
                    "0x",
                    "0o",
                    "\n",
                    "  ",
                    "{",
                    "}",
                    "[",
                    "]",
                    ", ",
                    "&a ",
                    "*a",
                    "<<: ",
                    ":",
                    "'",
                    '"',
                    "#",
                    "---\n",
                    "~",
                    "yes",
                    ".inf",
                ]
            ),
            max_size=25,
        ).map("".join)
    )
    def test_any_yaml_text_is_values_or_a_yaml_error(self, text):
        for load in _loaders(text):
            try:
                load()
            except yaml.YAMLError:
                pass


class TestManifestTypes:
    def test_a_section_of_another_type_is_read_as_empty(self):
        manifest = manifest_from_dict({"nodes": {}, "sources": "x", "exposures": [1]})
        assert manifest.nodes == {}

    def test_a_field_of_another_type_is_read_as_missing(self):
        raw = {"resource_type": 5, "name": 3, "package_name": [1], "source_name": {}}
        raw["config"] = {"materialized": 3}
        manifest = manifest_from_dict(
            {"nodes": {"model.p.a": raw}, "metadata": {"project_name": ["p"]}}
        )
        node = manifest.nodes["model.p.a"]
        assert (node.resource_type, node.name, node.package_name) == ("model", "a", "p")
        assert node.source_name is None and node.materialized is None
        assert manifest.project_name is None

    @settings(max_examples=300, deadline=None)
    @given(
        st.dictionaries(
            st.sampled_from(["nodes", "sources", "exposures", "metrics", "metadata", "selectors"]),
            _json_values(),
        )
    )
    def test_any_json_is_a_manifest_or_a_manifest_error(self, data):
        try:
            manifest = manifest_from_dict(data)
        except ManifestError:
            return
        for node in manifest.nodes.values():
            assert all(isinstance(t, str) for t in (node.resource_type, node.name))
            assert isinstance(node.package_name, str)
            assert node.materialized is None or isinstance(node.materialized, str)
        assert manifest.project_name is None or isinstance(manifest.project_name, str)


def _selecting(definition) -> dict:
    return {
        "nodes": {
            "model.p.a": {
                "resource_type": "model",
                "name": "a",
                "package_name": "p",
                "tags": ["x"],
                "original_file_path": "models/a.sql",
            }
        },
        "metadata": {"project_name": "p"},
        "selectors": {"s": {"name": "s", "definition": definition}},
    }


class TestSelectorDepth:
    @pytest.mark.parametrize("depth", ["abc", "1.5", "²", True, [1], "1e3"])
    def test_a_depth_that_is_not_an_integer_is_unsupported(self, depth):
        definition = {"method": "tag", "value": "x", "parents": True, "parents_depth": depth}
        found = select(manifest_from_dict(_selecting(definition)), selector="s")
        assert found.ids is None and "is not an integer" in found.reason

    def test_a_long_definition_is_quoted_short(self):
        definition = {"method": "tag", "value": "x", "x" * 100_000: 1}
        found = select(manifest_from_dict(_selecting(definition)), selector="s")
        assert found.ids is None and len(found.reason) < 1_000

    @settings(max_examples=300, deadline=None)
    @given(
        st.dictionaries(
            st.sampled_from(
                ["method", "value", "parents", "parents_depth", "children", "children_depth"]
                + ["union", "intersection", "exclude", "indirect_selection"]
            ),
            _json_values(),
        )
    )
    def test_any_definition_selects_or_says_why_not(self, definition):
        found = select(manifest_from_dict(_selecting(definition)), selector="s")
        assert found.ids is not None or found.reason


def _evaluated(tmp_path, text: str) -> Evaluator:
    (tmp_path / "a.py").write_text(text, encoding="utf-8")
    index = ProjectIndex(str(tmp_path))
    found = Evaluator(str(tmp_path / "a.py"), index, ModuleLoader(str(tmp_path), index, Evaluator))
    assert found.run()
    return found


LONG = 'a = "' + "x" * (MAX_STRING - 1) + '"\n'
MANY = 1_000


class TestEvaluatorStrings:
    @pytest.mark.parametrize(
        "line",
        [
            "b = f'" + "{a}" * MANY + "'\n",
            "b = '" + "{0}" * MANY + "'.format(a)\n",
            "b = '" + "{}" * MANY + "'.format(" + "a, " * MANY + ")\n",
            "b = '" + "%s" * MANY + "' % (" + "a, " * MANY + ")\n",
            "b = ''.join([" + "a, " * MANY + "])\n",
        ],
        ids=["f-string", "format", "format-many", "percent", "join"],
    )
    def test_a_string_too_long_is_known_so_before_it_is_made(self, tmp_path, line):
        tracemalloc.start()
        try:
            found = _evaluated(tmp_path, LONG + line)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        value = found.scope.vars["b"]
        assert isinstance(value, Unknown) and "more than 100000 characters" in value.reason
        assert peak < 20 * 2**20  # it made 100 MB

    def test_a_literal_too_long_is_unknown(self, tmp_path):
        found = _evaluated(tmp_path, 'b = "' + "y" * (MAX_STRING + 1) + '"\n')
        assert isinstance(found.scope.vars["b"], Unknown)

    def test_a_split_into_too_many_items_is_unknown(self, tmp_path):
        found = _evaluated(tmp_path, "b = '" + "x," * MAX_ITEMS + "'.split(',')\n")
        value = found.scope.vars["b"]
        assert isinstance(value, Unknown) and f"more than {MAX_ITEMS} items" in value.reason

    def test_what_fits_is_made_as_before(self, tmp_path):
        found = _evaluated(
            tmp_path,
            "a = 'ab'\nb = f'{a}-{a}'\nc = '{0}{x}'.format(a, x=a)\nd = '%s:%s' % (a, a)\n"
            "e = '/'.join([a, a])\nf = 'a,b'.split(',')\n",
        )
        assert [found.scope.vars[n].value for n in "bcde"] == ["ab-ab", "abab", "ab:ab", "ab/ab"]
        assert [i.value for i in found.scope.vars["f"].items] == ["a", "b"]

    @settings(max_examples=200, deadline=None)
    @given(
        st.lists(
            st.sampled_from(
                ["a", "b", "f'{a}{b}'", "'{}{}'.format(a, b)", "'%s%s' % (a, b)", "a + b"]
                + ["'-'.join([a, b, a])", "a.split('x')", "a * 2", "b.replace('x', a)"]
            ),
            min_size=1,
            max_size=12,
        )
    )
    def test_any_chain_of_strings_is_made_or_unknown(self, tmp_path_factory, steps):
        lines = ['a = "' + "x" * 30_000 + '"', 'b = "yx"']
        lines += [f"{'ab'[n % 2]} = {step}" for n, step in enumerate(steps)]
        found = _evaluated(tmp_path_factory.mktemp("chain"), "\n".join(lines) + "\n")
        for name in "ab":
            value = found.scope.vars[name]
            text = getattr(value, "value", None)
            assert not isinstance(text, str) or len(text) <= MAX_STRING


_TEMPLATE_PIECES = ["{", "}", "%", "#", "{{", "}}", "{%", "%}", "{#", "#}", "x", "\n"]
_CONFIG_PIECES = ["config(", "config", "(", ")", "x", "_", " ", "aconfig(", "é", "tags", "="]
_CONFIG_PIECES += ["[", "]", "'", '"', "tags=[", "tags='"]


class TestTemplates:
    @settings(max_examples=2_000, deadline=None)
    @given(st.lists(st.sampled_from(_TEMPLATE_PIECES), max_size=30).map("".join))
    def test_the_linear_scans_find_what_the_patterns_found(self, text):
        assert delimited.sub(text, (("{{", "}}"),), lambda _: "P") == _OLD_EXPRESSION.sub("P", text)
        assert delimited.found(text, (("{%", "%}"),)) == bool(_OLD_BLOCK.search(text))
        assert delimited.sub(text, standin.JINJA_COMMENT, lambda _: "") == _OLD_COMMENT.sub(
            "", text
        )

    @settings(max_examples=2_000, deadline=None)
    @given(st.lists(st.sampled_from(_CONFIG_PIECES), max_size=25).map("".join))
    def test_configs_and_their_tags_are_found_as_the_patterns_found_them(self, text):
        assert list(standin.configs(text)) == [m["body"] for m in _OLD_CONFIG.finditer(text)]
        found = _OLD_TAGS.search(text)
        assert standin.tags_in(text) == (found.group(1) if found else None)

    @pytest.mark.parametrize(
        ("scan", "piece"),
        [
            (lambda text: delimited.found(text, sql_tables._TEMPLATE_BLOCK), "{%"),
            (lambda text: delimited.sub(text, sql_tables._TEMPLATE_EXPRESSION, str), "{{"),
            (lambda text: delimited.sub(text, standin.JINJA_COMMENT, lambda _: ""), "{#"),
            (lambda text: list(standin.configs(text)), "config("),
            (standin.tags_in, "tags=["),
        ],
        ids=["{%", "{{", "{#", "config(", "tags=["],
    )
    def test_a_megabyte_of_openings_takes_no_time(self, scan, piece):
        started = time.perf_counter()
        scan(piece * 500_000)
        assert time.perf_counter() - started < 2  # 40 KB took 3.3 s

    def test_a_sql_statement_of_unclosed_templates_is_read_quickly(self):
        started = time.perf_counter()
        sql_tables.tables_of("select 1 from t where " + "{{ x " * 20_000, None)
        assert time.perf_counter() - started < 5


class TestStandinBudget:
    def test_files_past_the_budget_are_not_read_and_said(self, tmp_path, monkeypatch):
        monkeypatch.setattr(standin, "MAX_TOTAL", 50_000)
        (tmp_path / "dbt_project.yml").write_text("name: p\n", encoding="utf-8")
        (tmp_path / "models").mkdir()
        for n in range(6):
            body = "select 1 -- " + "x" * 20_000 + f"\n{{{{ config(tags=['t{n}']) }}}}\n"
            (tmp_path / "models" / f"m{n}.sql").write_text(body, encoding="utf-8")
        manifest = standin.build_standin(str(tmp_path))
        tags = {node.name: node.tags for node in manifest.nodes.values()}
        assert tags == {"m0": ["t0"], "m1": ["t1"], "m2": ["t2"], "m3": [], "m4": [], "m5": []}
        assert "3 files were not read: the stand-in reads at most" in manifest.notes[-1]


class TestUnresolved:
    def test_its_texts_are_cut(self):
        evidence = Evidence(Origin.MANIFEST, Confidence.HEURISTIC)
        found = Unresolved("s" * 5_000, "r", "why " * 2_000, evidence)
        assert len(found.subject) == len(found.reason) == TEXT_LIMIT
        assert found.reason.endswith("…") and found.reference == "r"


def _old_within(tokens: list[str]) -> list[tuple[str, ...]]:
    """What ``shell._statements`` gave each statement before 12.3: a copy of the open stack."""
    out, stack, words = [], [], []

    def end() -> None:
        nonlocal words
        if not words:
            return
        for word in words:
            if word in shell._OPENS:
                stack.append(shell._OPENS[word])
            if word not in shell.BEFORE_COMMAND:
                break
        out.append(tuple(stack))
        if words[0] in shell._CLOSES:
            kind = shell._CLOSES[words[0]]
            if kind in stack:
                del stack[len(stack) - 1 - stack[::-1].index(kind) :]
        words = []

    for tok in tokens:
        if tok in shell.SHELL_OPERATORS or set(tok) <= set(";&|()"):
            end()
            if tok == "(":
                stack.append("group")
            elif tok == ")" and stack and stack[-1] == "group":
                stack.pop()
        else:
            words.append(tok)
    end()
    return out


_SHELL_TOKENS = ["{", "}", "(", ")", ";", "&&", "|", "if", "then", "fi", "for", "do", "done"]
_SHELL_TOKENS += ["case", "esac", "while", "until", "select", "x", "dbt", "run", "!", "time"]


class TestShellStatements:
    def test_unclosed_braces_take_little_memory(self):
        tracemalloc.start()
        try:
            shell._statements(["{", "a", ";"] * 10_000)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert peak < 20 * 2**20  # it took 403 MB

    @settings(max_examples=2_000, deadline=None)
    @given(st.lists(st.sampled_from(_SHELL_TOKENS), max_size=40))
    def test_each_statement_is_in_the_kinds_it_was_in(self, tokens):
        found = [s.within for s in shell._statements(tokens)]
        assert found == [frozenset(kinds) for kinds in _old_within(tokens)]
