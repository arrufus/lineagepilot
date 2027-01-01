"""Crafted Lightdash SQL and manifests (LP-257.3.2): each is read, or what cannot be read is said,
and none raises an error the reader does not expect."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.common.records import CATEGORIES
from lineagepilot_core.readers.lightdash import sql as lightdash_sql
from lineagepilot_core.readers.lightdash.sql import read_all, read_sql
from lineagepilot_core.readers.lightdash.tables import _version

LONG_REF = "lp_ref_" + "9" * 5000


class TestPlaceholderNames:
    def test_a_name_past_int_is_a_column(self):
        found = read_sql(f"{LONG_REF} + ${{id}}", None)
        assert found["reads"] == [{"column": LONG_REF}, {"field": "id"}]

    def test_a_placeholder_is_still_its_reference(self):
        assert read_sql("${a} + ${b}", None)["reads"] == [{"field": "a"}, {"field": "b"}]


class TestVersions:
    @pytest.mark.parametrize("value", ["²", "1" * 5000, "١", None, "v2", 3])
    def test_any_version_sorts(self, value):
        number, text = _version(value)
        assert isinstance(number, int) and isinstance(text, str)

    def test_a_number_is_its_number(self):
        assert _version(12) == (12, "12") and _version("12") == (12, "12")
        assert _version("1" * 5000) == (-1, "1" * 5000)


class TestTotal:
    def test_past_the_total_it_is_not_parsed(self, monkeypatch):
        monkeypatch.setattr(lightdash_sql, "MAX_SQL_TOTAL", 20)
        found = read_all(["a + b", "c + d", "e + ffffffffffffffff"], None)
        assert [f.get("reads") for f in found] == [
            [{"column": "a"}, {"column": "b"}],
            [{"column": "c"}, {"column": "d"}],
            None,
        ]
        last = found[-1]
        assert last["category"] == "limit" and last["category"] in CATEGORIES
        assert last["reason"] == "the workspace has over 0 MB of SQL, and this was not read"
