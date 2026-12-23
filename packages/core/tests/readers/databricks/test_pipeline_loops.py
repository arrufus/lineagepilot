"""Datasets made in a for-loop over a literal list (LP-7qk): one for each item, as Databricks runs
the file, with what each reads; and the loops that are still an unknown."""

from __future__ import annotations

import re

import pytest
from databricks_support import dataset, line_of, pipeline, reasons
from test_pipeline_python import DLT, LOOP, datasets, of, tables

from lineagepilot_core.readers.common import evaluator

MAKE = """
def make(name, source):
    @dlt.table(name=name)
    def rows():
        return spark.table(source)
"""


def names(scan) -> list[str]:
    return list(datasets(scan))


class TestALoopOverALiteralList:
    """Each pass is read as Python runs it, so each dataset has its own name and reads."""

    def test_a_value_bound_as_a_default_is_each_passs(self, repo):
        """What Databricks documents for a dataset made in a loop."""
        code = f"""{DLT}
for region in ["eu", "us"]:
    @dlt.table(name=f"orders_{{region}}")
    def rows(region=region):
        return spark.table(f"a.{{region}}.orders").join(spark.table("main.customers"))
"""
        scan = of(repo, code)
        assert names(scan) == ["orders_eu", "orders_us"]
        assert tables(scan, "orders_eu") == ["a.eu.orders", "impact_shop.main.customers"]
        assert tables(scan, "orders_us") == ["a.us.orders", "impact_shop.main.customers"]
        assert [reasons(dataset(scan, key)) for key in names(scan)] == [[], []]
        assert all(d["line"] == line_of(code, "def rows") for d in pipeline(scan)["datasets"])

    def test_a_value_the_function_reads_when_it_runs_is_the_loops_last(self, repo):
        """The pipeline calls the function once the file has run, so every dataset reads the last
        region's table, as Databricks warns."""
        code = f"""{DLT}
for region in ["eu", "us"]:
    @dlt.table(name=f"orders_{{region}}")
    def rows():
        return spark.table(f"a.{{region}}.orders")
"""
        scan = of(repo, code)
        assert names(scan) == ["orders_eu", "orders_us"]
        assert tables(scan, "orders_eu") == tables(scan, "orders_us") == ["a.us.orders"]

    @pytest.mark.parametrize(
        "comprehension",
        [
            '[make(name, f"a.b.raw_{name}") for name in ("orders", "customers")]',
            '{make(name, f"a.b.raw_{name}") for name in ["orders", "customers"]}',
            'list(make(name, f"a.b.raw_{name}") for name in ["orders", "customers"])',
        ],
    )
    def test_a_comprehension_that_calls_it_on_each_item(self, repo, comprehension):
        """The function makes a dataset and returns nothing: the comprehension is run as Python
        runs it, not worked out as a list of None (LP-nle4)."""
        code = f"""{DLT}{MAKE}
made = {comprehension}
"""
        scan = of(repo, code)
        assert names(scan) == ["orders", "customers"]
        assert tables(scan, "orders") == ["a.b.raw_orders"]
        assert tables(scan, "customers") == ["a.b.raw_customers"]

    def test_a_function_that_makes_a_dataset_called_on_each_pass(self, repo):
        code = f"""{DLT}{MAKE}
for name in ("orders", "customers"):
    make(name, f"a.b.raw_{{name}}")
"""
        scan = of(repo, code)
        assert names(scan) == ["orders", "customers"]
        assert tables(scan, "orders") == ["a.b.raw_orders"]
        assert tables(scan, "customers") == ["a.b.raw_customers"]

    @pytest.mark.parametrize(
        "loop",
        [
            "for name, source in SOURCES.items():\n    make(name, source)",
            "for name in SOURCES:\n    make(name, SOURCES[name])",
            "for name in SOURCES.keys():\n    make(name, SOURCES[name])",
            "for each in ROWS:\n    make(each['name'], each['source'])",
        ],
    )
    def test_a_dict_its_items_or_a_list_of_dicts(self, repo, loop):
        code = f"""{DLT}{MAKE}
SOURCES = {{"orders": "a.b.raw_orders", "customers": "a.b.raw_customers"}}
ROWS = [
    {{"name": "orders", "source": "a.b.raw_orders"}},
    {{"name": "customers", "source": "a.b.raw_customers"}},
]
{loop}
"""
        scan = of(repo, code)
        assert names(scan) == ["orders", "customers"]
        assert tables(scan, "customers") == ["a.b.raw_customers"]

    def test_the_values_of_a_dict(self, repo):
        code = f"""{DLT}{MAKE}
SOURCES = {{"o": ("orders", "a.b.raw_orders"), "c": ("customers", "a.b.raw_customers")}}
for name, source in SOURCES.values():
    make(name, source)
"""
        assert names(of(repo, code)) == ["orders", "customers"]

    def test_a_list_from_another_file_of_the_workspace(self, repo):
        code = f"""{DLT}from tables import NAMES
{MAKE}
for name in NAMES:
    make(name, f"a.b.raw_{{name}}")
"""
        scan = of(repo, code, tables='NAMES = ["orders", "customers"]\n')
        assert names(scan) == ["orders", "customers"]

    def test_a_list_the_pipelines_configuration_gives(self, repo):
        settings = "catalog: impact_shop\nschema: main_raw\n"
        settings += "configuration: {shop.tables: 'orders,customers'}\n"
        code = f"""{DLT}{MAKE}
for name in spark.conf.get("shop.tables").split(","):
    make(name, f"a.b.raw_{{name}}")
"""
        scan = of(repo, code, settings)
        assert names(scan) == ["orders", "customers"]
        assert tables(scan, "customers") == ["a.b.raw_customers"]

    def test_loops_in_loops(self, repo):
        code = f"""{DLT}{MAKE}
for layer in ["bronze", "silver"]:
    for name in ["orders", "customers"]:
        make(f"{{layer}}_{{name}}", f"a.{{layer}}.{{name}}")
"""
        scan = of(repo, code)
        assert names(scan) == [
            "bronze_orders",
            "bronze_customers",
            "silver_orders",
            "silver_customers",
        ]
        assert tables(scan, "silver_customers") == ["a.silver.customers"]

    def test_a_break_in_a_loop_inside_it_is_that_loops(self, repo):
        code = f"""{DLT}{MAKE}
for name in ["orders", "customers"]:
    for _ in range(3):
        break
    make(name, f"a.b.{{name}}")
else:
    make("after", "a.b.after")
"""
        assert names(of(repo, code)) == ["orders", "customers", "after"]

    def test_a_default_is_what_it_was_when_the_function_was_defined(self, repo):
        """As Python binds it, not what the name is when the function is called."""
        code = f"""{DLT}
SOURCE = "a.b.first"
def make(name, source=SOURCE):
    @dlt.table(name=name)
    def rows():
        return spark.table(source)
SOURCE = "a.b.second"
make("one")
"""
        assert tables(of(repo, code), "one") == ["a.b.first"]


class TestALoopThatIsStillAnUnknown:
    """What the loop goes over is not known, or not all of it is read: one unknown for what is made
    in it, as before, with why."""

    @staticmethod
    def made(scan) -> str:
        """Why the one dataset ``make`` makes in the loop is not known, which says so."""
        assert names(scan) == ["rows"]
        [(category, why, line)] = reasons(dataset(scan, "rows"))
        assert (category, line) == (LOOP, line_of(DLT + MAKE, "@dlt.table"))
        return why

    def test_over_what_is_not_known(self, repo):
        code = f"""{DLT}
for region in regions():
    @dlt.table(name=f"orders_{{region}}")
    def rows(region=region):
        return spark.table(f"a.{{region}}.orders").join(spark.table("main.customers"))
"""
        scan = of(repo, code)
        assert tables(scan, "orders_{region}") == ["impact_shop.main.customers"]
        [(category, why, line)] = reasons(dataset(scan, "orders_{region}"))
        assert (category, line) == (LOOP, line_of(code, "@dlt.table"))
        assert why == (
            "its name=f'orders_{region}' is not known: an f-string part is not resolvable (loop "
            "variable of the for-loop at line 3); nor is all that it reads"
        )

    @pytest.mark.parametrize(
        "body",
        [
            "if name == 'customers':\n        continue\n    make(name, 'a.b.c')",
            "make(name, 'a.b.c')\n    if name == 'orders':\n        break",
            "try:\n        make(name, 'a.b.c')\n    except ValueError:\n        continue",
        ],
    )
    def test_one_that_may_end_a_pass_early(self, repo, body):
        code = f"{DLT}{MAKE}\nfor name in ['orders', 'customers']:\n    {body}\n"
        why = self.made(of(repo, code))
        assert why == "its name=name is not known: loop variable of the for-loop at line 8"

    @pytest.mark.parametrize("over", ["SOURCES", "SOURCES.items()", "SOURCES.values()"])
    def test_a_dict_with_a_key_that_is_not_known(self, repo, over):
        code = f"{DLT}{MAKE}\nSOURCES = {{key(): 'a.b.c'}}\n"
        code += f"for name in {over}:\n    make(name, 'a.b.c')\n"
        assert self.made(of(repo, code)).startswith("its name=name is not known")

    def test_a_while_loop(self, repo):
        code = f"{DLT}{MAKE}\nnames = ['orders']\nwhile names:\n    make(names.pop(), 'a.b.c')\n"
        why = self.made(of(repo, code))
        assert why == "its name=name is not known: .pop() on a ListV value is not evaluated"

    def test_over_more_items_than_are_read(self, repo, monkeypatch):
        monkeypatch.setattr(evaluator, "MAX_PASSES", 2)
        code = f"{DLT}{MAKE}\nfor name in ['a', 'b', 'c']:\n    make(name, 'a.b.c')\n"
        assert self.made(of(repo, code)) == (
            "its name=name is not known: loop variable of the for-loop at line 8, which goes over "
            "3 items, more than the 2 that are read"
        )

    def test_past_half_the_files_budget_of_steps(self, repo, monkeypatch):
        """The passes read are kept, and the rest are one unknown, with room left for the rest of
        the file."""
        monkeypatch.setattr(evaluator, "MAX_STEPS", 600)
        items = [f"t{n}" for n in range(60)]
        code = f"{DLT}{MAKE}\nfor name in {items!r}:\n    make(name, 'a.b.c')\n"
        code += "@dlt.table\ndef last(): return spark.table('a.b.last')\n"
        scan = of(repo, code)
        [(category, why, _)] = reasons(dataset(scan, "rows"))
        found = re.search(
            r", past the (\d+) passes that are read in the file's budget of steps$", why
        )
        assert category == LOOP and found is not None
        read = int(found.group(1))
        assert 0 < read < len(items)
        assert names(scan) == [*items[:read], "rows", "last"]
        assert tables(scan, "last") == ["a.b.last"]
