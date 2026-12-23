"""Resources that a run loads, made the ways mitodl/ol-data-platform makes them (LP-o1sl): by a
decorator that a function of the file returns, by a helper for each key of a literal dict, and as
transformers of a resource the source yields."""

from __future__ import annotations

import pytest
from dlt_support import make_shop, read, reasons, resources

RUN = (
    '\n\ndlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")'
    ".run(shop())\n"
)


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def tables(scan) -> dict[str | None, str | None]:
    return {name: r.get("table") for name, r in resources(scan).items()}


class TestADecoratorAFunctionReturns:
    """``@_resource_for(table_name, "replace")``, where ``_resource_for`` returns
    ``dlt.resource(name=table_name, …)``: the decorator is dlt's, with the call's arguments."""

    FACTORY = (
        "import dlt\n\n\n"
        "def _resource_for(table_name, write_disposition):\n"
        "    return dlt.resource(name=table_name, write_disposition=write_disposition)\n"
    )

    def test_one_on_a_function_of_the_file(self, shop):
        code = self.FACTORY + (
            '\n\n@_resource_for("raw_orders", "replace")\n'
            "def orders():\n"
            '    yield {"id": 1}\n\n\n'
            "@dlt.source\n"
            "def shop():\n"
            "    return orders\n"
        )
        scan = read(shop, code + RUN)
        assert tables(scan) == {"raw_orders": "raw_orders"}
        [resource] = resources(scan).values()
        assert resource["confidence"] == "declared"

    def test_one_in_a_helper_called_for_each_table(self, shop):
        """As zendesk's ``_list_resource()`` does, for each of a literal list's tables."""
        code = self.FACTORY + (
            "\n\n@dlt.source\n"
            "def shop():\n"
            "    def _list_resource(table_name):\n"
            '        @_resource_for(table_name, "replace")\n'
            "        def resource():\n"
            '            yield {"id": 1}\n\n'
            "        return resource\n\n"
            '    return [_list_resource(name) for name in ("raw_orders", "raw_customers")]\n'
        )
        scan = read(shop, code + RUN)
        assert tables(scan) == {"raw_orders": "raw_orders", "raw_customers": "raw_customers"}

    def test_one_whose_name_is_not_known_is_an_unknown(self, shop):
        code = self.FACTORY + (
            "\n\n@_resource_for(nowhere.table, 'replace')\n"
            "def orders():\n"
            '    yield {"id": 1}\n\n\n'
            "@dlt.source\n"
            "def shop():\n"
            "    return orders\n"
        )
        scan = read(shop, code + RUN)
        assert tables(scan) == {None: None}
        assert (
            "not_literal",
            "a resource's name is not known: its name=not known: name 'nowhere' is not bound",
        ) in reasons(scan)

    def test_a_decorator_that_is_not_dlt_s_leaves_the_function_alone(self, shop):
        code = (
            "import dlt\n\n\n"
            "def logged(label):\n"
            "    def wrap(fn):\n"
            "        return fn\n\n"
            "    return wrap\n\n\n"
            '@dlt.resource(name="raw_orders")\n'
            "def orders():\n"
            '    yield {"id": 1}\n\n\n'
            '@logged("x")\n'
            "def helper():\n"
            "    return 1\n\n\n"
            "@dlt.source\n"
            "def shop():\n"
            "    return orders\n"
        )
        scan = read(shop, code + RUN)
        assert tables(scan) == {"raw_orders": "raw_orders"}


class TestANameThatIsNotKnown:
    """dlt names a resource ``name or get_callable_name(f)``, so a ``name=`` that is not known is
    not the function's name: the resource's name is an unknown."""

    def test_on_dlt_s_own_decorator(self, shop):
        code = (
            "import dlt\n\n\n"
            "@dlt.resource(name=nowhere.table)\n"
            "def orders():\n"
            '    yield {"id": 1}\n\n\n'
            "@dlt.source\n"
            "def shop():\n"
            "    return orders\n"
        )
        scan = read(shop, code + RUN)
        assert tables(scan) == {None: None}
        assert any(
            why.startswith("a resource's name is not known: its name=") for _, why in reasons(scan)
        )


class TestTransformers:
    def test_of_a_resource_the_source_yields(self, shop):
        """As youtube's source does: transformers defined in the source, ``data_from`` its
        listing, and yielded with it."""
        code = (
            "import dlt\n\n\n"
            "@dlt.source\n"
            "def shop():\n"
            '    @dlt.resource(name="listing", selected=False)\n'
            "    def listing():\n"
            '        yield {"id": 1}\n\n'
            '    @dlt.transformer(data_from=listing, name="raw_orders")\n'
            "    def orders(item):\n"
            "        yield item\n\n"
            "    @dlt.transformer(data_from=listing)\n"
            "    def raw_customers(item):\n"
            "        yield item\n\n"
            "    yield listing\n"
            "    yield orders\n"
            "    yield raw_customers\n"
        )
        scan = read(shop, code + RUN)
        assert tables(scan) == {"raw_orders": "raw_orders", "raw_customers": "raw_customers"}

    def test_made_by_a_helper_for_each_key_of_a_literal_dict(self, shop):
        """As google_ads' ``_snapshot()`` does, for each key of ``_SNAPSHOTS``."""
        code = (
            "import dlt\n\n"
            '_SNAPSHOTS = {"raw_orders": "a", "raw_customers": "b"}\n\n\n'
            "@dlt.source\n"
            "def shop():\n"
            "    @dlt.resource(selected=False)\n"
            "    def accounts():\n"
            '        yield {"id": 1}\n\n'
            "    def _snapshot(table):\n"
            "        @dlt.transformer(data_from=accounts, name=table)\n"
            "        def snapshot(account):\n"
            "            yield account\n\n"
            "        return snapshot\n\n"
            "    return [accounts, *(_snapshot(key) for key in _SNAPSHOTS)]\n"
        )
        scan = read(shop, code + RUN)
        assert tables(scan) == {"raw_orders": "raw_orders", "raw_customers": "raw_customers"}

    def test_piped_renamed_and_hinted_for_each_table(self, shop):
        """As edxorg_s3's source does: a pipe into a transformer, renamed with ``with_name()``,
        its table set by ``apply_hints()``, for each table it is given."""
        code = (
            "import dlt\n\n\n"
            "@dlt.transformer(standalone=True)\n"
            "def read_tsv(items):\n"
            "    yield from items\n\n\n"
            '@dlt.resource(name="filesystem", standalone=True)\n'
            "def files(glob):\n"
            "    yield [glob]\n\n\n"
            "@dlt.source\n"
            "def shop(tables=None):\n"
            "    for table_name in tables or []:\n"
            "        yield (\n"
            "            (files(glob=table_name) | read_tsv())\n"
            '            .with_name(f"edx_{table_name}")\n'
            '            .apply_hints(table_name=table_name, write_disposition="append")\n'
            "        )\n"
            '\n\ndlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")'
            '.run(shop(tables=["raw_orders", "raw_customers"]))\n'
        )
        scan = read(shop, code)
        assert tables(scan) == {
            "edx_raw_orders": "raw_orders",
            "edx_raw_customers": "raw_customers",
        }
