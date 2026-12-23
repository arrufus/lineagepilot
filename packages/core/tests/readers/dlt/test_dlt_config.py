"""A dlt project's ``.dlt/config.toml`` (task 11.4, D-ad): the TOML its keys can be written in, and
where dlt looks for each key."""

from __future__ import annotations

import pytest
from dlt_support import RESOURCES, SCRIPT, make_shop, read, reasons, resources

from lineagepilot_core.readers.dlt.config import UNREAD, Config, lookup_paths, read_toml


class TestToml:
    def test_tables_and_plain_values(self):
        text = """
# dlt's configuration
dataset_name = "top"   # a comment
[pipelines.shop]
dataset_name = 'main_raw'
use_single_dataset = false
max = 1_000

[sources."my.source".schema]
naming = "direct"
"""
        assert read_toml(text) == {
            "dataset_name": "top",
            "pipelines": {
                "shop": {"dataset_name": "main_raw", "use_single_dataset": False, "max": 1000}
            },
            "sources": {"my.source": {"schema": {"naming": "direct"}}},
        }

    def test_dotted_keys(self):
        assert read_toml('pipelines.shop.dataset_name = "x"\n') == {
            "pipelines": {"shop": {"dataset_name": "x"}}
        }

    def test_escapes_in_a_basic_string(self):
        assert read_toml('a = "x\\"y\\\\z"\n') == {"a": 'x"y\\z'}

    def test_other_values_are_unread(self):
        text = """
a = [1, 2]
b = [
  "[not a table]",
]
c = { x = 1 }
d = \"\"\"
multi
line
\"\"\"
e = 1.5
[after]
f = "kept"
"""
        found = read_toml(text)
        assert all(found[k] is UNREAD for k in "abcde")
        assert found["after"] == {"f": "kept"}

    def test_an_array_of_tables_is_passed_over(self):
        found = read_toml('[[destinations]]\nname = "x"\n[pipelines]\ndataset_name = "y"\n')
        assert found == {"pipelines": {"dataset_name": "y"}}

    @pytest.mark.parametrize(
        "text",
        ["not toml at all\n", 'a = "x" trailing\n', 'a = """\nnever closed\n', "a = 1\na.b = 2\n"],
    )
    def test_what_is_not_toml_is_refused(self, text):
        with pytest.raises(ValueError):
            read_toml(text)


class TestLookups:
    def test_dlt_s_order_under_the_pipeline_s_name_first(self):
        assert lookup_paths("shop", ("pipelines", "shop"), (), "dataset_name") == [
            ("shop", "pipelines", "shop", "dataset_name"),
            ("shop", "pipelines", "dataset_name"),
            ("shop", "dataset_name"),
            ("pipelines", "shop", "dataset_name"),
            ("pipelines", "dataset_name"),
            ("dataset_name",),
        ]

    def test_the_first_value_found_wins(self):
        config = Config(
            "c", {"dataset_name": "top", "pipelines": {"shop": {"dataset_name": "own"}}}, "h"
        )
        assert config.pipeline_value("shop", "dataset_name") == "own"
        assert config.pipeline_value("other", "dataset_name") == "top"

    def test_a_schema_s_naming(self):
        values = {"schema": {"naming": "direct"}, "sources": {"shop": {"schema": {"naming": "x"}}}}
        config = Config("c", values, "h")
        assert config.naming(None, "shop") == "x"
        assert config.naming(None, "other") == "direct"


class TestInARead:
    @pytest.fixture
    def shop(self, tmp_path):
        return make_shop(tmp_path / "shop")

    CODE = (
        RESOURCES
        + """
pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb")
pipeline.run([orders, raw_customers])
"""
    )

    def test_a_value_that_is_not_read_is_an_unknown(self, shop):
        scan = read(shop, {SCRIPT: self.CODE, "load/.dlt/config.toml": 'dataset_name = ["x"]\n'})
        assert resources(scan)["raw_orders"]["dataset"] is None
        assert any("its dataset_name in load/.dlt/config.toml is not a plain value" in why
                   for _, why in reasons(scan))  # fmt: skip

    def test_a_file_that_is_not_toml_is_a_problem(self, shop):
        scan = read(shop, {SCRIPT: self.CODE, "load/.dlt/config.toml": "not toml\n"})
        assert scan["problems"] == [
            "load/.dlt/config.toml was not read: line 1 is not TOML that dlt's configuration has"
        ]
        assert resources(scan)["raw_orders"]["dataset"] == "shop_dataset"
