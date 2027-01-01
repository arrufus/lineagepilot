"""JSON from the workspace, with budgets for depth and size, and the lines JSON loses (LP-0v2).

Power BI's readers caught ``RecursionError`` themselves, and found the line of a name with a class
of their own. orjson refuses a text nested more than 1,024 deep, and the standard library, which
takes what orjson refuses, decodes one 5,000 deep on Python 3.13, so whether a reader got a value
it could not walk depended on the environment.
"""

from __future__ import annotations

import json
import time

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from lineagepilot_core.parsers import _json, safe_json
from lineagepilot_core.parsers.safe_json import (
    MAX_DEPTH,
    JSONTooDeep,
    JSONTooLarge,
    ValueLines,
    error_line,
    key_line,
)


@pytest.fixture(params=["orjson", "stdlib"], autouse=True)
def decoder(request, monkeypatch):
    if request.param == "stdlib":
        monkeypatch.setattr(_json, "orjson", None)
    else:
        pytest.importorskip("orjson")
    return request.param


def nested(depth: int) -> str:
    return "[" * depth + "]" * depth


class TestTheDepth:
    def test_ordinary_json_loads_as_it_did(self):
        text = '{"a": [1, {"b": null}], "c": "[[[", "d": 1.5}'
        assert safe_json.loads(text) == json.loads(text)
        assert safe_json.loads(text.encode()) == json.loads(text)

    def test_the_budget_is_the_last_depth_that_loads(self):
        assert safe_json.loads(nested(MAX_DEPTH))
        with pytest.raises(JSONTooDeep, match=f"nested more than {MAX_DEPTH} deep"):
            safe_json.loads(nested(MAX_DEPTH + 1))

    @pytest.mark.parametrize("depth", [2_000, 100_000], ids=["decodes", "recurses"])
    def test_however_the_decoder_ends_the_answer_is_the_same(self, depth):
        # Past orjson's limit, the standard library decodes the first and recurses on the second
        with pytest.raises(JSONTooDeep) as raised:
            safe_json.loads(b'{"a":\n\n' + nested(depth).encode() + b"}")
        assert raised.value.lineno == 3

    def test_a_text_cut_short_inside_the_nesting_is_still_too_deep(self):
        with pytest.raises(JSONTooDeep):
            safe_json.loads("[" * 100_000)

    def test_objects_count_as_arrays_do(self):
        text = '{"a":' * 3 + "1" + "}" * 3
        assert safe_json.loads(text, max_depth=3) == {"a": {"a": {"a": 1}}}
        with pytest.raises(JSONTooDeep):
            safe_json.loads(text, max_depth=2)

    def test_brackets_in_strings_do_not_count(self):
        text = '[\n"[[[[\\"[[[[",\n[[[]]]]'
        assert safe_json.loads(text, max_depth=4) == ['[[[["[[[[', [[[]]]]
        with pytest.raises(JSONTooDeep) as raised:
            safe_json.loads(text, max_depth=3)
        assert raised.value.lineno == 3

    def test_the_line_is_that_of_the_first_bracket_too_deep(self):
        with pytest.raises(JSONTooDeep) as raised:
            safe_json.loads("[[1],\n[[2]],\n[[[3]]]]", max_depth=3)
        assert raised.value.lineno == 3

    def test_a_decoder_that_gives_up_sooner_is_still_too_deep(self, monkeypatch):
        def recurses(data):
            raise RecursionError

        monkeypatch.setattr(_json, "loads", recurses)
        with pytest.raises(JSONTooDeep) as raised:
            safe_json.loads("[[]]")
        assert raised.value.lineno == 1

    def test_a_wide_value_is_walked_without_recursion(self):
        wide = "[" + ",".join(["[1]"] * 200_000) + "]"
        assert len(safe_json.loads(wide)) == 200_000


class TestTheSize:
    def test_bytes_over_the_budget_are_not_decoded(self):
        assert safe_json.loads(b"[1]", max_bytes=3) == [1]
        with pytest.raises(JSONTooLarge, match="over 3 bytes") as raised:
            safe_json.loads(b"[10]", max_bytes=3)
        assert raised.value.lineno == 1

    def test_a_string_is_measured_in_utf_8(self):
        text = '"' + "é" * 4 + '"'  # 6 characters, 10 bytes
        assert safe_json.loads(text, max_bytes=10) == "éééé"
        with pytest.raises(JSONTooLarge):
            safe_json.loads(text, max_bytes=9)
        with pytest.raises(JSONTooLarge):
            safe_json.loads(text, max_bytes=5)

    def test_a_lone_surrogate_is_measured_too(self):
        assert safe_json.loads('"\ud800"', max_bytes=5) == "\ud800"


class TestTheErrors:
    def test_each_is_a_value_error_with_its_line(self):
        assert issubclass(JSONTooDeep, ValueError) and issubclass(JSONTooLarge, ValueError)
        with pytest.raises(ValueError) as raised:
            safe_json.loads(b'{\n  "model": ')
        assert error_line(raised.value) == 2

    @pytest.mark.parametrize(
        ("error", "line"),
        [
            (JSONTooDeep("x", 7), 7),
            (ValueError("x"), 1),
            (json.JSONDecodeError("x", "\n\n[", 2), 3),
            (type("E", (Exception,), {"lineno": True})(), 1),
            (type("E", (Exception,), {"lineno": 0})(), 1),
        ],
        ids=["ours", "none", "the decoder's", "a bool", "zero"],
    )
    def test_error_line(self, error, line):
        assert error_line(error) == line


class TestTheLines:
    TEXT = (
        "{\n"
        '  "name": "Orders",\n'
        '  "columns": [{"name": "Amount"}, {"name": "Id"}],\n'
        '  "measures": [\n'
        '    {"name": "Amount", "Property": "a\\/b"}\n'
        "  ]\n"
        "}\n"
    )

    def test_each_value_has_its_lines_in_order(self):
        lines = ValueLines(self.TEXT)
        assert lines.found == {"Orders": [2], "Amount": [3, 5], "Id": [3]}
        assert lines.find("Amount") == 3
        assert lines.find("Amount", after=4) == 5

    def test_a_value_not_found_is_at_the_line_asked_from(self):
        lines = ValueLines(self.TEXT)
        assert lines.find("Missing") == 1
        assert lines.find("Missing", after=4) == 4
        assert lines.find("Amount", after=6) == 6

    def test_other_keys_and_escapes(self):
        lines = ValueLines(self.TEXT, ("Property", "Level"))
        assert lines.found == {"a/b": [5]}

    def test_a_key_is_matched_whole(self):
        assert ValueLines('{"rename": "x"}').found == {}

    def test_an_escape_json_lacks_is_skipped(self):
        assert ValueLines('{"name": "\\q", "name": "ok"}').found == {"ok": [1]}

    def test_key_line(self):
        assert key_line(self.TEXT, "measures") == 4
        assert key_line(self.TEXT, "missing") == 1


class TestHostile:
    """What a crafted text cannot make these do (task 12.3, LP-257.3.1)."""

    def test_finding_each_of_many_repeats_in_turn_is_not_quadratic(self):
        """OpenLineage finds each event's ``eventTime`` in order, and Meltano each lock setting's
        ``name``: a text of one value 200,000 times took minutes when each find went through
        every line from the start."""
        repeats = 200_000
        lines = ValueLines('{"name": "x"}\n' * repeats)
        start, after = time.perf_counter(), 0
        for _ in range(repeats):
            after = lines.find("x", after) + 1
        assert after == repeats + 1
        assert time.perf_counter() - start < 5

    @pytest.mark.parametrize(("after", "line"), [(0, 2), (2, 2), (3, 5), (5, 5), (6, 6), (-4, 2)])
    def test_the_first_line_at_or_after(self, after, line):
        assert ValueLines('{\n"name": "x",\n"a": 1,\n\n"name": "x"}').find("x", after) == line

    def test_a_value_not_found_is_at_after_or_line_one(self):
        lines = ValueLines('{"name": "x"}')
        assert (lines.find("y"), lines.find("y", 7)) == (1, 7)


_PIECES = list(' \t\n\r\0"\\:,[]{}-.0123456789eE') + [
    '"name"',
    '"name": "a"',
    "true",
    "null",
    "NaN",
    "\\u0000",
    "\\ud800",
    "[" * 40,
    "]" * 40,
]


@settings(max_examples=400, deadline=None)
@given(st.lists(st.sampled_from(_PIECES), max_size=120).map("".join) | st.text(max_size=200))
def test_any_text_is_a_value_or_a_value_error(text):
    """``loads`` raises nothing but ``ValueError`` (``JSONError`` among them), and ``ValueLines``
    nothing at all, whatever the text."""
    try:
        safe_json.loads(text, max_depth=16)
    except ValueError:
        pass
    lines = ValueLines(text)
    count = text.count("\n") + 1
    for found in lines.found.values():
        assert all(1 <= line <= count for line in found)
        assert found == sorted(found)
