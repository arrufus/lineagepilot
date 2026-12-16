"""A manifest's adapter (task 9.3), and the values of keys a reader names (LP-1l6), read without
decoding the whole file."""

from __future__ import annotations

import json

import pytest

from lineagepilot_core.readers.common import manifest
from lineagepilot_core.readers.common.manifest import adapter_type, string_values

METADATA = {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"}


def write(tmp_path, data, **dump) -> str:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(data, **dump), encoding="utf-8")
    return str(path)


class TestAdapterType:
    def test_first_as_dbt_writes_it(self, tmp_path):
        data = {"metadata": METADATA | {"adapter_type": "snowflake"}, "nodes": {}}
        assert adapter_type(write(tmp_path, data)) == "snowflake"

    def test_after_the_macros_once_sorted(self, tmp_path):
        data = {
            "macros": {"m": {"macro_sql": '{"metadata": {"adapter_type": "x"}}'}},
            "disabled": {"n": [{"config": {"meta": {"metadata": {"adapter_type": "y"}}}}]},
            "metadata": METADATA | {"adapter_type": "bigquery"},
        }
        assert adapter_type(write(tmp_path, data, sort_keys=True, indent=1)) == "bigquery"

    def test_a_match_cut_in_two_by_a_piece(self, tmp_path, monkeypatch):
        monkeypatch.setattr(manifest, "_PIECE", 16)
        data = {"child_map": {"a" * 30: []}, "metadata": METADATA | {"adapter_type": "duckdb"}}
        assert adapter_type(write(tmp_path, data)) == "duckdb"

    @pytest.mark.parametrize(
        "data",
        [
            {"metadata": METADATA},
            {"metadata": METADATA | {"adapter_type": 7}},
            {"metadata": METADATA | {"adapter_type": ""}},
            {"metadata": {"adapter_type": "no schema version"}},
            {"nodes": {}},
            [],
        ],
    )
    def test_none_when_it_is_not_there(self, tmp_path, data):
        assert adapter_type(write(tmp_path, data)) is None

    def test_none_when_it_is_cut_off(self, tmp_path, monkeypatch):
        monkeypatch.setattr(manifest, "_METADATA_WINDOW", 20)
        data = {"metadata": METADATA | {"adapter_type": "duckdb"}}
        assert adapter_type(write(tmp_path, data)) is None

    def test_none_past_the_cap(self, tmp_path, monkeypatch):
        monkeypatch.setattr(manifest, "_PIECE", 16)
        data = {"child_map": {"a" * 100: []}, "metadata": METADATA | {"adapter_type": "duckdb"}}
        assert adapter_type(write(tmp_path, data), size_cap=32) is None

    def test_none_for_no_file(self, tmp_path):
        assert adapter_type(None) is None
        assert adapter_type(tmp_path / "missing.json") is None
        assert adapter_type(tmp_path) is None

    def test_none_when_it_cannot_be_opened(self, tmp_path, monkeypatch):
        path = write(tmp_path, {"metadata": METADATA | {"adapter_type": "duckdb"}})

        def refuse(*args, **kwargs):
            raise PermissionError("no")

        monkeypatch.setattr(manifest.os, "open", refuse)
        assert adapter_type(path) is None


KEYS = ("sql", "sql_on")


def values(path, longest: int = 100, **options) -> set[str] | None:
    return string_values(path, KEYS, longest, **options)


class TestStringValues:
    def test_every_value_of_the_keys_wherever_it_is(self, tmp_path):
        data = {
            "metadata": METADATA,
            "nodes": {
                "model.a": {
                    "config": {"meta": {"joins": [{"join": "b", "sql_on": "${a.id} = ${b.id}"}]}},
                    "meta": {"metrics": {"m": {"sql": "SUM(${x})"}}},
                    "columns": {"c": {"meta": {"dimension": {"sql": "  ${TABLE}.c * 2 "}}}},
                },
            },
            "macros": {"m": {"macro_sql": "select 1", "sql_header": "set x = 1"}},
        }
        assert values(write(tmp_path, data)) == {
            "${a.id} = ${b.id}",
            "SUM(${x})",
            "  ${TABLE}.c * 2 ",
        }

    def test_as_dbt_or_anyone_spaces_it(self, tmp_path):
        data = {"a": {"sql": "x + 1"}, "b": [{"sql_on": "y = z"}]}
        for dump in ({}, {"indent": 2}, {"separators": (",", ":")}, {"sort_keys": True}):
            assert values(write(tmp_path, data, **dump)) == {"x + 1", "y = z"}

    def test_a_value_s_escapes_are_decoded(self, tmp_path):
        text = "CASE WHEN \"a\" = 'b\\c' THEN é\n😀 END"
        for ascii in (True, False):
            assert values(write(tmp_path, {"sql": text}, ensure_ascii=ascii)) == {text}

    def test_only_strings(self, tmp_path):
        data = {"a": {"sql": 7}, "b": {"sql": None}, "c": {"sql": {"sql_on": "inner"}}, "d": []}
        assert values(write(tmp_path, data)) == {"inner"}

    def test_a_key_in_a_string_is_not_one(self, tmp_path):
        data = {"note": '{"sql": "not a key"}', "sql_x": "no", "x_sql": "no"}
        assert values(write(tmp_path, data)) == set()

    def test_a_key_written_with_escapes_is_not_found(self, tmp_path):
        path = tmp_path / "manifest.json"
        path.write_text('{"s\\u0071l": "escaped", "sql": "plain"}', encoding="utf-8")
        assert values(path) == {"plain"}

    def test_up_to_the_longest(self, tmp_path):
        data = {"a": {"sql": "abcde"}, "b": {"sql": "abcdef"}, "c": {"sql": "😀" * 5}}
        # The window holds the longest value however it is escaped: five astral characters are
        # 60 bytes as \ud83d\ude00 escapes
        for ascii in (True, False):
            assert values(write(tmp_path, data, ensure_ascii=ascii), 5) == {"abcde", "😀" * 5}

    def test_a_value_past_the_window_is_not_decoded(self, tmp_path):
        # Five characters' window is 62 bytes: a value longer than that is not even decoded
        assert values(write(tmp_path, {"a": {"sql": "x" * 100}, "b": {"sql": "ok"}}), 5) == {"ok"}

    def test_a_value_that_is_not_json_is_left_out(self, tmp_path):
        path = tmp_path / "manifest.json"
        # A backslash before q fits a string's pattern, but JSON has no such escape
        path.write_text('{"sql": "bad \\q escape", "sql_on": "good"}', encoding="utf-8")
        assert values(path) == {"good"}

    def test_a_key_or_a_value_cut_by_a_piece(self, tmp_path, monkeypatch):
        monkeypatch.setattr(manifest, "_PIECE", 16)
        data = {"filler": "f" * 21, "a": {"sql": "the first"}, "b": {"sql_on": "x" * 40}}
        assert values(write(tmp_path, data)) == {"the first", "x" * 40}

    def test_none_for_no_file(self, tmp_path):
        assert values(None) is None
        assert values(tmp_path / "missing.json") is None
        assert values(tmp_path) is None

    def test_none_past_the_cap(self, tmp_path):
        assert values(write(tmp_path, {"sql": "x" * 100}), size_cap=32) is None

    def test_none_when_it_cannot_be_opened(self, tmp_path, monkeypatch):
        path = write(tmp_path, {"sql": "x"})

        def refuse(*args, **kwargs):
            raise PermissionError("no")

        monkeypatch.setattr(manifest.os, "open", refuse)
        assert values(path) is None
