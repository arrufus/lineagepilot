"""Airflow's assets: outlets, inlets, schedules and ``@asset`` (task 11.3, design §7.1, D-w to D-z).

What an asset names is read as the Phase 11 mapping note says, from Airflow's Task SDK 1.4.0 and
the providers at their pins: a URI in its provider's form names a table, without its host; a
dotted name, or a URI not in its provider's form, names one ``heuristic``ally; anything else names
none. An outlet is ``written``, an inlet ``consumes``, and a DAG scheduled on an asset runs after
each task that produces it.
"""

from __future__ import annotations

import textwrap

import pytest
from support import copy_impact_shop

from lineagepilot_core.graph.model import EdgeKind, Node, NodeKind
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.airflow.assets import (
    FORM,
    NAME,
    PROVIDER,
    assets_in,
    condition,
    identity,
    table_of,
)
from lineagepilot_core.readers.airflow.dag_static import scan_dags
from lineagepilot_core.readers.airflow.link import link_airflow
from lineagepilot_core.readers.airflow.scan import scan_airflow
from lineagepilot_core.readers.common.values import CallV, Const, DictV, ListV, Unknown

RAW = "source.impact_shop.shop.raw_orders"
ORDERS = "model.impact_shop.orders"


class TestWhatAnAssetNames:
    @pytest.mark.parametrize(
        ("uri", "parts"),
        [
            ("postgres://warehouse:5432/shop/main/orders", ("shop", "main", "orders")),
            ("postgresql://warehouse/shop/main/orders", ("shop", "main", "orders")),
            ("postgres://warehouse/shop//orders", ("shop", "default", "orders")),
            ("mysql://db:3306/shop/orders", ("shop", "orders")),
            ("mariadb://db/shop/orders", ("shop", "orders")),
            ("trino://trino:8080/hive/main/orders", ("hive", "main", "orders")),
            ("snowflake://org-acct/RAW/SHOP/ORDERS", ("RAW", "SHOP", "ORDERS")),
            (
                "databricks://dbc.cloud.databricks.com/Main/Sales/Orders",
                ("main", "sales", "orders"),
            ),
            ("bigquery://my-project/sales/orders", ("my-project", "sales", "orders")),
            ("redshift://cluster.eu-west-1:5439/dev/public/orders", ("dev", "public", "orders")),
            ("SNOWFLAKE://acct/RAW/SHOP/ORDERS/", ("RAW", "SHOP", "ORDERS")),
            ("postgres://h/shop/main/my%20orders", ("shop", "main", "my orders")),
        ],
    )
    def test_a_uri_in_its_provider_s_form_names_a_table_without_its_host(self, uri, parts):
        table = table_of(uri)
        assert table is not None
        assert (table.parts, table.how) == (parts, PROVIDER)

    @pytest.mark.parametrize(
        ("name", "parts"),
        [("raw.orders", ("raw", "orders")), ("shop.raw.orders", ("shop", "raw", "orders"))],
    )
    def test_a_dotted_name_is_read_as_a_table_s_name(self, name, parts):
        table = table_of(name)
        assert table is not None
        assert (table.parts, table.how) == (parts, NAME)

    def test_a_uri_not_in_its_provider_s_form_is_read_by_its_path(self):
        table = table_of("snowflake://acct/db.schema.orders")
        assert table is not None
        assert (table.parts, table.how, table.scheme) == (
            ("db", "schema", "orders"),
            FORM,
            "snowflake",
        )

    @pytest.mark.parametrize(
        "uri",
        [
            "orders",
            "a.b.c.d",
            "orders ready",
            "x-dbt://shop/main/orders",
            "s3://bucket/raw/orders.parquet",
            "gs://bucket/orders",
            "file:///data/orders.csv",
            "postgres://h/shop",
            "postgres:///shop/main/orders",
            "",
            None,
        ],
    )
    def test_anything_else_names_no_table(self, uri):
        assert table_of(uri) is None

    @pytest.mark.parametrize(
        ("one", "other"),
        [
            ("postgres://h/shop/main/orders", "POSTGRESQL://h:5432/shop/main/orders"),
            (
                "postgres://user:secret@h:5432/shop/main/orders",
                "postgres://h:5432/shop/main/orders",
            ),
            ("s3://b/k?b=2&a=1#part", "s3://b/k?a=1&b=2"),
            ("s3://b/k/", "s3://b/k"),
            ("postgres://h/shop//orders", "postgres://h:5432/shop/default/orders"),
        ],
    )
    def test_two_uris_airflow_normalises_to_one_are_one(self, one, other):
        assert identity(one) == identity(other)

    def test_different_hosts_are_different_assets(self):
        assert identity("postgres://a/shop/main/orders") != identity(
            "postgres://b/shop/main/orders"
        )

    def test_a_name_and_an_x_scheme_stay_as_they_are(self):
        assert identity("orders ready") == "orders ready"
        assert identity("x-team://A/B") == "x-team://A/B"


def _call(func: str, *args, **kwargs) -> CallV:
    return CallV(func, list(args), dict(kwargs))


class TestWhichValuesAreAssets:
    def test_an_airflow_3_asset_s_first_argument_is_its_name(self):
        found, why = assets_in(_call("airflow.sdk.Asset", Const("orders")))
        assert why == []
        assert [(a.kind, a.name, a.uri) for a in found] == [("asset", "orders", "orders")]

    def test_a_name_and_a_uri(self):
        found, _ = assets_in(
            _call("airflow.sdk.Asset", name=Const("orders"), uri=Const("s3://b/orders"))
        )
        assert [(a.name, a.uri) for a in found] == [("orders", "s3://b/orders")]

    def test_airflow_2_s_dataset_takes_its_uri_first_and_its_extra_second(self):
        found, _ = assets_in(
            _call("airflow.datasets.Dataset", Const("s3://b/k"), DictV({"team": Const("x")}))
        )
        assert [(a.name, a.uri) for a in found] == [("s3://b/k", "s3://b/k")]

    def test_a_uri_given_second(self):
        found, _ = assets_in(_call("airflow.sdk.Asset", Const("orders"), Const("s3://b/o")))
        assert [(a.name, a.uri) for a in found] == [("orders", "s3://b/o")]

    def test_a_reference_an_alias_and_a_condition(self):
        both = _call(
            "airflow.sdk.AssetAll",
            _call("airflow.sdk.Asset.ref", name=Const("a")),
            _call("airflow.sdk.AssetAny", _call("airflow.sdk.AssetAlias", Const("al"))),
        )
        found, why = assets_in(ListV([both]))
        assert why == []
        assert [(a.kind, a.name, a.uri) for a in found] == [
            ("ref", "a", None),
            ("alias", "al", None),
        ]

    def test_a_schedule_on_a_timetable_or_on_assets(self):
        call = _call(
            "airflow.timetables.assets.AssetOrTimeSchedule",
            timetable=_call("airflow.timetables.trigger.CronTriggerTimetable", Const("0 * * * *")),
            assets=_call("airflow.sdk.Asset", Const("a")),
        )
        assert [a.name for a in assets_in(call)[0]] == ["a"]

    def test_what_holds_no_asset_holds_none(self):
        for value in (Const("@daily"), Const(None), _call("airflow.lineage.entities.Table")):
            assert assets_in(value) == ([], [])
        ol = _call("openlineage.client.event_v2.Dataset", Const("ns"), Const("t"))
        assert assets_in(ListV([ol])) == ([], [])

    def test_a_helper_s_result_may_be_an_asset(self):
        assert assets_in(ListV([_call("make_asset")]))[1] == [
            "what make_asset() gives, which is not known statically"
        ]
        assert assets_in(_call("make_schedule"), schedule=True) == ([], [])

    def test_what_cannot_be_read_says_why(self):
        found, why = assets_in(
            ListV([Unknown("Variable 'x'"), _call("airflow.sdk.Asset", Unknown("a name"))])
        )
        assert found == []
        assert why == ["Variable 'x'", "an asset whose name or URI is not literal: a name"]
        assert assets_in(_call("airflow.sdk.Asset"))[1] == [
            "an asset with neither a name nor a URI"
        ]
        assert assets_in(_call("airflow.sdk.AssetAlias", Unknown("x")))[1] == [
            "an alias whose name is not literal"
        ]
        assert assets_in(_call("airflow.sdk.Asset.ref", name=Unknown("x")))[1] == [
            "Asset.ref() of a value that is not literal"
        ]
        assert assets_in(None) == ([], [])

    def test_only_assets_make_a_condition(self):
        asset = _call("airflow.sdk.Asset", Const("a"))
        assert condition("&", Const(1), Const(2)) is None
        assert condition("|", asset, Const(2)) is None
        both = condition("|", asset, _call("airflow.sdk.AssetAlias", Const("al")))
        assert isinstance(both, CallV) and both.func == "airflow.sdk.AssetAny"

    def test_a_schedule_that_is_not_known_says_nothing_of_assets(self):
        assert assets_in(Unknown("a constant"), schedule=True) == ([], [])


HEADER = """\
from airflow.sdk import DAG, Asset, AssetAlias, asset, dag, task
from airflow.providers.standard.operators.bash import BashOperator
"""


@pytest.fixture
def scan(tmp_path):
    def run(body: str, header: str = HEADER):
        (tmp_path / "dags").mkdir(exist_ok=True)
        (tmp_path / "dags" / "t.py").write_text(header + textwrap.dedent(body), encoding="utf-8")
        return scan_dags(str(tmp_path), ["dags"])

    return run


def _assets(result):
    return [
        (a["role"], a["dag_id"], a["task_id"], a["kind"], a["name"], a["uri"])
        for a in result["assets"]
    ]


class TestTheScanner:
    def test_a_task_s_outlets_and_inlets(self, scan):
        result = scan(
            """
            RAW = Asset("postgres://h/shop/raw/orders")
            with DAG("load"):
                BashOperator(task_id="pull", bash_command="echo", outlets=[RAW], inlets=[Asset.ref(name="x")])
            """
        )
        assert _assets(result) == [
            ("outlet", "load", "pull", "asset", RAW_URI, RAW_URI),
            ("inlet", "load", "pull", "ref", "x", None),
        ]
        assert result["assets"][0]["location"]["line"] == 6
        assert result["stats"]["assets"] == 2

    def test_a_decorated_task_s_outlets(self, scan):
        result = scan(
            """
            @dag(schedule=None)
            def daily():
                @task(outlets=[Asset("shop.raw.orders")])
                def pull():
                    pass
                pull()
            daily()
            """
        )
        assert _assets(result) == [
            ("outlet", "daily", "pull", "asset", "shop.raw.orders", "shop.raw.orders")
        ]

    def test_a_dag_s_schedule_with_conditions(self, scan):
        result = scan(
            """
            with DAG("both", schedule=(Asset("a") & Asset("b")) | Asset.ref(uri="c")):
                pass
            @dag(schedule=[Asset("d")])
            def decorated():
                pass
            decorated()
            """
        )
        assert _assets(result) == [
            ("schedule", "both", None, "asset", "a", "a"),
            ("schedule", "both", None, "asset", "b", "b"),
            ("schedule", "both", None, "ref", None, "c"),
            ("schedule", "decorated", None, "asset", "d", "d"),
        ]

    def test_an_asset_function_is_a_dag_with_one_task(self, scan):
        result = scan(
            """
            @asset(schedule=[Asset("raw")], uri="snowflake://acct/RAW/SHOP/PAYMENTS")
            def payments(context, raw, upstream_thing, kw=1, *, flag, other=2):
                pass

            @asset(name="named", dag_id="the_dag")
            def renamed():
                pass

            @asset.multi(outlets=[Asset("a1"), Asset("a2")])
            def two(self):
                pass
            """
        )
        assert [(d["dag_id"], d["how"]) for d in result["dags"]] == [
            ("payments", "@asset"),
            ("the_dag", "@asset"),
            ("two", "@asset.multi"),
        ]
        assert [(t["dag_id"], t["task_id"], t["operator"]) for t in result["tasks"]] == [
            ("payments", "payments", "@asset"),
            ("the_dag", "renamed", "@asset"),
            ("two", "two", "@asset.multi"),
        ]
        payments = "snowflake://acct/RAW/SHOP/PAYMENTS"
        assert _assets(result) == [
            ("outlet", "payments", "payments", "asset", "payments", payments),
            ("inlet", "payments", "payments", "ref", "raw", None),
            ("inlet", "payments", "payments", "ref", "upstream_thing", None),
            ("inlet", "payments", "payments", "ref", "flag", None),
            ("schedule", "payments", None, "asset", "raw", "raw"),
            ("outlet", "the_dag", "renamed", "asset", "named", "named"),
            ("outlet", "two", "two", "asset", "a1", "a1"),
            ("outlet", "two", "two", "asset", "a2", "a2"),
        ]

    def test_dagster_s_asset_is_not_airflow_s(self, scan):
        result = scan(
            """
            from dagster import asset as dagster_asset
            @dagster_asset
            def orders():
                pass
            """
        )
        assert result["dags"] == [] and result["assets"] == []

    def test_airflow_2_s_datasets_and_a_cosmos_dag_s_schedule(self, scan):
        result = scan(
            """
            from airflow import DAG as DAG2
            from airflow.datasets import Dataset
            from cosmos import DbtDag, ProjectConfig
            RAW = Dataset("postgres://h/shop/raw/orders")
            with DAG2("load_2", schedule=None):
                BashOperator(task_id="pull", bash_command="echo", outlets=[RAW])
            DbtDag(dag_id="marts", schedule=[RAW], project_config=ProjectConfig("/x"))
            """
        )
        assert _assets(result) == [
            ("outlet", "load_2", "pull", "asset", RAW_URI, RAW_URI),
            ("schedule", "marts", None, "asset", RAW_URI, RAW_URI),
        ]

    def test_what_cannot_be_read_is_an_unknown_about_assets(self, scan):
        result = scan(
            """
            from airflow.sdk import Variable
            with DAG("load", schedule=[Asset(Variable.get("uri"))]):
                BashOperator(task_id="pull", bash_command="echo", outlets=[make_asset()])
            """
        )
        flagged = [
            (u["line"], u["category"], u.get("asset"), u.get("mentions_dbt"))
            for u in result["unresolved"]
        ]
        assert (5, "not_literal", True, False) in flagged
        assert (6, "not_literal", True, False) in flagged
        assert result["assets"] == []

    def test_a_task_made_a_dynamic_number_of_times_says_its_assets_are_not_read(self, scan):
        result = scan(
            """
            with DAG("load"):
                for name in get_names():
                    BashOperator(task_id=name, bash_command="echo", outlets=[Asset("a.b")])
            """
        )
        assert result["assets"] == []
        assert any(u.get("asset") for u in result["unresolved"])


RAW_URI = "postgres://h/shop/raw/orders"

DAGS = """\
from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

RAW = Asset("postgres://warehouse:5432/impact_shop/main_raw/raw_orders")

with DAG("extract_orders"):
    PythonOperator(task_id="pull", python_callable=print, outlets=[RAW])

with DAG("after_extract", schedule=[Asset("postgres://warehouse/impact_shop/main_raw/raw_orders")]):
    BashOperator(task_id="report", bash_command="echo", inlets=[Asset("main.orders")])

with DAG("marts_with_outlet"):
    BashOperator(task_id="build", bash_command="echo", outlets=[Asset("orders_ready"), Asset("snowflake://acct/impact_shop.main.orders")])

with DAG("reverse_etl", schedule=[Asset.ref(name="orders_ready")]):
    BashOperator(task_id="push", bash_command="echo")

with DAG("before_raw", schedule=None):
    BashOperator(task_id="drop", bash_command="echo", outlets=[Asset("upstream_files")])

with DAG("lonely", schedule=[Asset("nobody_makes_this"), Asset("s3://b/k")]):
    BashOperator(task_id="t", bash_command="echo", outlets=[Asset("s3://b/out")])
"""

ORDER = """\
from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.bash import BashOperator

with DAG("extract_orders_upstream", schedule=[Asset("upstream_files")]):
    BashOperator(task_id="wait", bash_command="echo")
"""


@pytest.fixture(scope="module")
def linked(tmp_path_factory):
    root = copy_impact_shop(tmp_path_factory.mktemp("assets") / "impact_shop")
    (root / "dags" / "assets.py").write_text(DAGS, encoding="utf-8")
    (root / "dags" / "order.py").write_text(ORDER, encoding="utf-8")
    graph = index_project(root).graph
    link_airflow(graph, scan_airflow(root, root))
    return graph


def _edges(graph, upstream, kind=None):
    return {
        (e.kind, e.downstream, e.transformation, e.evidence[0].confidence.value)
        for e in graph.edges
        if e.upstream == upstream and (kind is None or e.kind is kind)
    }


class TestTheLinker:
    def test_an_outlet_on_a_source_s_table_loads_the_source(self, linked):
        assert _edges(linked, "airflow:extract_orders.pull", EdgeKind.LOADS) == {
            (EdgeKind.LOADS, RAW, "outlet", "inferred")
        }

    def test_an_outlet_on_a_model_s_table_runs_it_and_says_how_its_uri_was_read(self, linked):
        assert _edges(linked, "airflow:marts_with_outlet.build", EdgeKind.ORCHESTRATES) == {
            (EdgeKind.ORCHESTRATES, ORDERS, "outlet", "heuristic")
        }
        notes = linked.nodes["airflow:marts_with_outlet.build"].properties["notes"]
        assert any("not in the form Airflow's snowflake provider" in n for n in notes)

    def test_an_inlet_consumes_what_it_names(self, linked):
        assert _edges(linked, "airflow:after_extract.report") == {
            (EdgeKind.CONSUMES, ORDERS, "inlet", "heuristic")
        }

    def test_a_dag_scheduled_on_an_asset_runs_after_the_task_that_produces_it(self, linked):
        # the outlet's URI has the port and the schedule's has none: Airflow makes them one
        same = [
            e
            for e in linked.edges
            if e.kind is EdgeKind.TASK_DEPENDS_ON and e.downstream == "airflow:after_extract"
        ]
        assert [(e.upstream, e.transformation) for e in same] == [
            ("airflow:extract_orders.pull", "asset schedule")
        ]
        assert _edges(linked, "airflow:marts_with_outlet.build", EdgeKind.TASK_DEPENDS_ON) == {
            (EdgeKind.TASK_DEPENDS_ON, "airflow:reverse_etl", "asset schedule", "declared")
        }

    def test_either_dag_puts_the_other_in_the_graph(self, linked):
        # reverse_etl touches no dbt, but runs after a task that does
        assert "airflow:reverse_etl.push" in linked.nodes
        # extract_orders_upstream runs after a DAG in the graph only through before_raw, which
        # runs after nothing in the graph: neither is in it
        assert "airflow:before_raw" not in linked.nodes
        assert "airflow:extract_orders_upstream" not in linked.nodes

    def test_a_schedule_nothing_produces_is_only_named(self, linked):
        assert "airflow:lonely" not in linked.nodes
        schedule = linked.nodes["airflow:after_extract"].properties["schedule"]
        assert schedule == [
            {
                "asset": "postgres://warehouse/impact_shop/main_raw/raw_orders",
                "kind": "asset",
                "nodes": ["seed.impact_shop.raw_orders"],
            }
        ]

    def test_a_task_lists_its_outlets_and_inlets(self, linked):
        build = linked.nodes["airflow:marts_with_outlet.build"].properties
        assert [(o["asset"], o["nodes"]) for o in build["outlets"]] == [
            ("orders_ready", []),
            ("snowflake://acct/impact_shop.main.orders", [ORDERS]),
        ]
        assert linked.nodes["airflow:after_extract.report"].properties["inlets"] == [
            {"asset": "main.orders", "kind": "asset", "nodes": [ORDERS]}
        ]


class TestWhatIsNotLinked:
    def _link(self, tmp_path, body, extra_relation=None):
        root = copy_impact_shop(tmp_path / "impact_shop")
        (root / "dags" / "assets.py").write_text(textwrap.dedent(body), encoding="utf-8")
        graph = index_project(root).graph
        if extra_relation:
            graph.add_node(Node(id=extra_relation, kind=NodeKind.RELATION, name=extra_relation))
        summary = link_airflow(graph, scan_airflow(root, root))
        return graph, summary

    def test_a_partial_name_several_relations_end_with_is_an_unknown(self, tmp_path):
        graph, _ = self._link(
            tmp_path,
            """
            from airflow.sdk import DAG, Asset
            from airflow.providers.standard.operators.bash import BashOperator
            with DAG("load"):
                BashOperator(task_id="pull", bash_command="echo", outlets=[Asset("main.orders")])
            """,
            extra_relation="relation:other.main.orders",
        )
        assert _edges(graph, "airflow:load.pull") == set()
        unknowns = [u for u in graph.unresolved if u.subject == "airflow:load.pull"]
        assert len(unknowns) == 1
        assert "the end of 2 relations' names" in unknowns[0].reason

    def test_a_reference_takes_the_uri_of_the_asset_of_its_name_and_an_alias_no_edge(
        self, tmp_path
    ):
        graph, _ = self._link(
            tmp_path,
            """
            from airflow.sdk import DAG, Asset, AssetAlias
            from airflow.providers.standard.operators.bash import BashOperator
            RAW = Asset(name="raw", uri="postgres://h/impact_shop/main_raw/raw_orders")
            with DAG("load"):
                BashOperator(task_id="pull", bash_command="echo", outlets=[RAW, AssetAlias("al"), Asset("main.nothing")])
            with DAG("on_ref", schedule=[Asset.ref(name="raw")]):
                BashOperator(task_id="t", bash_command="echo")
            with DAG("on_alias", schedule=[AssetAlias("al")]):
                BashOperator(task_id="t", bash_command="echo")
            """,
        )
        uri = "postgres://h/impact_shop/main_raw/raw_orders"
        assert graph.nodes["airflow:load.pull"].properties["outlets"] == [
            {"asset": "raw", "kind": "asset", "uri": uri, "nodes": [RAW]},
            {"asset": "al", "kind": "alias", "nodes": []},
            {"asset": "main.nothing", "kind": "asset", "nodes": []},
        ]
        assert {e.downstream for e in graph.edges if e.upstream == "airflow:load.pull"} == {
            "source.impact_shop.shop.raw_orders",
            "airflow:on_ref",
        }
        assert graph.nodes["airflow:on_ref"].properties["schedule"] == [
            {"asset": "raw", "kind": "ref", "uri": uri, "nodes": ["seed.impact_shop.raw_orders"]}
        ]
        assert "airflow:on_alias" not in graph.nodes
        said = [u.reason for u in graph.unresolved if u.subject == "airflow:load.pull"]
        assert len(said) == 1
        assert (
            "its outlets hold the alias 'al', whose assets are known only when it runs" in said[0]
        )

    def test_what_cannot_be_read_is_listed_for_a_dag_in_the_graph_and_counted_otherwise(
        self, tmp_path
    ):
        graph, summary = self._link(
            tmp_path,
            """
            from airflow.sdk import DAG, Asset
            from airflow.providers.standard.operators.bash import BashOperator
            with DAG("in_graph"):
                BashOperator(task_id="pull", bash_command="echo", outlets=[Asset("postgres://h/impact_shop/main_raw/raw_orders")])
                BashOperator(task_id="other", bash_command="echo", outlets=[make_it()])
            with DAG("not_in_graph"):
                BashOperator(task_id="t", bash_command="echo", outlets=[make_it()])
            """,
        )
        listed = [u for u in graph.unresolved if u.subject == "airflow:in_graph.other"]
        assert len(listed) == 1 and "its outlets hold" in listed[0].reason
        assert not any(u.subject.startswith("airflow:not_in_graph") for u in graph.unresolved)
        assert summary.opaque_tasks >= 1
