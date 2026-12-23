"""Dagster's ``@dlt_assets`` (LP-jd7k): a run of its ``dlt_source`` by its ``dlt_pipeline``, as
``DagsterDltResource.run`` makes it in dagster-dlt 0.29.35, or an unknown at the decorator."""

from __future__ import annotations

import pytest
from dlt_support import (
    RAW_CUSTOMERS,
    RAW_ORDERS,
    RESOURCES,
    linked,
    make_shop,
    out,
    pipelines,
    read,
    resources,
    runs,
)

from lineagepilot_core.graph.model import EdgeKind

ASSETS = "load/assets.py"
SOURCE = (
    RESOURCES
    + """

@dlt.source
def shop():
    return orders, raw_customers
"""
)
# The asset's body, as dagster-dlt's examples write it: ``dlt`` is Dagster's resource there
BODY = """
def shop_assets(context, dlt: DagsterDltResource):
    yield from dlt.run(context=context)
"""


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


HEAD = "from dagster_dlt import DagsterDltResource, dlt_assets\n"


def asset(source: str, pipeline: str, head: str = HEAD) -> str:
    """An asset of Dagster's over ``source``, run by ``pipeline``, after ``head``."""
    decorator = (
        f'@dlt_assets(\n    dlt_source={source},\n    dlt_pipeline={pipeline},\n    name="shop",\n)'
    )
    return f"{head}\n\n{decorator}{BODY}"


PIPELINE = 'dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")'


class TestDltAssets:
    def test_it_runs_its_source_by_its_pipeline(self, shop):
        code = SOURCE + asset("shop()", PIPELINE)
        scan = read(shop, {ASSETS: code})
        [run] = runs(scan)
        assert run["notes"] == ["run by Dagster's @dlt_assets on shop_assets()"]
        lines = (shop / ASSETS).read_text(encoding="utf-8").splitlines()
        assert lines[run["line"] - 1].startswith("@dlt_assets(")
        assert set(resources(scan)) == {"raw_orders", "raw_customers"}
        assert {r["dataset"] for r in resources(scan).values()} == {"main_raw"}

    def test_it_loads_the_sources(self, shop):
        graph, _ = linked(shop, {ASSETS: SOURCE + asset("shop()", PIPELINE)})
        loaded = {
            downstream
            for task in ("dlt:shop.raw_orders", "dlt:shop.raw_customers")
            for (kind, downstream) in out(graph, task)
            if kind is EdgeKind.LOADS
        }
        assert loaded == {RAW_ORDERS, RAW_CUSTOMERS}

    def test_the_asset_s_body_runs_no_pipeline_of_its_own(self, shop):
        """``dlt.run(context=…)`` in the body is Dagster's resource, not dlt's ``run``."""
        scan = read(shop, {ASSETS: SOURCE + asset("shop()", PIPELINE)})
        assert set(pipelines(scan)) == {"shop"}
        assert len(runs(scan)) == 1

    def test_the_older_module_and_dlt_s_pipeline_by_its_own_name(self, shop):
        """dagster-embedded-elt's, as wisemuffin/nsw-doe-data-stack-in-a-box imports it."""
        head = (
            "from dagster_embedded_elt.dlt import DagsterDltResource, dlt_assets\n"
            "from dlt import pipeline\n"
        )
        pipeline = 'pipeline(pipeline_name="shop", dataset_name="main_raw", destination="duckdb")'
        scan = read(shop, {ASSETS: SOURCE + asset("shop()", pipeline, head)})
        [run] = runs(scan)
        assert run["notes"] == ["run by Dagster's @dlt_assets on shop_assets()"]
        assert set(resources(scan)) == {"raw_orders", "raw_customers"}

    def test_a_file_that_imports_only_dagster_s_integration_is_read(self, shop):
        """As in munimulislam/potato-platform: the source and the pipeline are another file's."""
        first = SOURCE + (
            "\n\ndef make_pipeline():\n"
            '    return dlt.pipeline(pipeline_name="shop", destination="duckdb", '
            'dataset_name="main_raw")\n'
        )
        assets = (
            "from dagster_dlt import DagsterDltResource, dlt_assets\n"
            "from first import make_pipeline, shop\n\n"
            "data_pipeline = make_pipeline()\n"
        ) + asset("shop()", "data_pipeline", head="")
        scan = read(shop, {"load/first.py": first, ASSETS: assets})
        assert ASSETS in scan["files"]["python"]
        [run] = runs(scan)
        assert run["file"] == ASSETS
        assert set(resources(scan)) == {"raw_orders", "raw_customers"}

    def test_one_a_factory_makes_for_each_call(self, shop):
        """As in mitodl/ol-data-platform: a function that defines the asset and returns it is a
        generator's factory, not a generator, so each call of it is a run."""
        code = SOURCE + (
            "\nfrom dagster_dlt import DagsterDltResource, dlt_assets\n\n\n"
            "def build(*, name, source, pipeline):\n"
            "    @dlt_assets(dlt_source=source, dlt_pipeline=pipeline, name=name)\n"
            "    def _assets(context, dlt: DagsterDltResource):\n"
            "        yield from dlt.run(context=context, dlt_source=source)\n\n"
            "    return _assets\n\n\n"
            f'shop_assets = build(name="shop", source=shop(), pipeline={PIPELINE})\n'
            'other_assets = build(name="other", source=shop(), pipeline=elsewhere.pipeline)\n'
        )
        scan = read(shop, {ASSETS: code})
        [run] = runs(scan)
        assert run["notes"] == ["run by Dagster's @dlt_assets on _assets()"]
        assert set(resources(scan)) == {"raw_orders", "raw_customers"}
        [unknown] = [u for u in scan["unknowns"] if u["file"] == ASSETS]
        assert unknown["reason"] == (
            "Dagster's @dlt_assets on _assets() runs dlt_pipeline=pipeline, which is not known "
            "(name 'elsewhere' is not bound)"
        )

    def test_one_whose_pipeline_is_not_known_is_an_unknown(self, shop):
        scan = read(shop, {ASSETS: SOURCE + asset("shop()", "make_pipeline()")})
        assert runs_of(scan) == []
        [unknown] = [u for u in scan["unknowns"] if u["file"] == ASSETS]
        assert unknown["reason"] == (
            "Dagster's @dlt_assets on shop_assets() runs dlt_pipeline=make_pipeline(), "
            "which is not known"
        )


def runs_of(scan):
    return [run for p in scan["pipelines"] for run in p["runs"]]
