"""A manifest's adapter, read without decoding the whole file (task 9.3)."""

from __future__ import annotations

import json

import pytest

from lineagepilot_core.readers.common import manifest
from lineagepilot_core.readers.common.manifest import adapter_type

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
