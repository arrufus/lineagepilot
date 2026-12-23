"""How a changed model computes each column, against its baseline's compiled SQL (LP-85e)."""

from __future__ import annotations

import pytest

from lineagepilot_core.analysis import sql_compare
from lineagepilot_core.analysis.sql_compare import compare_sql, relation_key, relation_names
from lineagepilot_core.graph.model import (
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
)

DECLARED = Evidence(Origin.MANIFEST, Confidence.DECLARED)

# Each side's names for the two relations the model reads, as two environments name them
PROD = {
    "p.m.orders": "model.p.orders",
    "p.m.cust": "model.p.customers",
}
DEV = {
    "d.me.orders": "model.p.orders",
    "d.me.cust": "model.p.customers",
}
BASE = (
    "with o as (select id, amount, status from p.m.orders) "
    "select o.id, o.amount * 2 as doubled, o.status from o"
)
COLUMNS = ["ID", "DOUBLED", "STATUS"]


def compared(before, after, columns=COLUMNS, names_before=PROD, names_after=PROD):
    return compare_sql(before, after, "snowflake", columns, names_before, names_after)


class TestTheSameQuery:
    @pytest.mark.parametrize(
        "after",
        [
            BASE,
            BASE.replace("select id", "SELECT\n    id") + "  -- a comment",
            "/* dbt */ " + BASE,
        ],
    )
    def test_layout_and_comments_aside(self, after):
        assert compared(BASE, after) == sql_compare.SqlComparison(True, ())

    def test_the_names_an_environment_gives_its_relations_aside(self):
        after = BASE.replace("p.m", "d.me")
        assert compared(BASE, after, names_after=DEV).same

    def test_two_part_names(self):
        names = {".marts.orders": "model.p.orders"}
        after = "select id from dbt_me.orders"
        assert compared(
            "select id from marts.orders",
            after,
            ["ID"],
            names,
            {".dbt_me.orders": "model.p.orders"},
        ).same
        assert not compared("select id from marts.orders", after, ["ID"], names, {}).same


class TestOnlyWhatItSelectsChanged:
    @pytest.mark.parametrize(
        ("after", "modified"),
        [
            (BASE.replace("o.amount * 2", "o.amount * 3"), ("DOUBLED",)),
            # In a CTE, read by the columns below it
            (
                BASE.replace(
                    "select id, amount, status", "select id, amount + 1 as amount, status"
                ),
                ("DOUBLED",),
            ),
            # A column nothing below reads
            (
                BASE.replace("select id, amount, status", "select id, amount, status, 1 as unused"),
                (),
            ),
        ],
    )
    def test_the_columns_computed_differently(self, after, modified):
        assert compared(BASE, after) == sql_compare.SqlComparison(False, modified)

    def test_through_a_star(self):
        before = "with o as (select *, amount * 2 as d from p.m.orders) select * from o"
        after = before.replace("amount * 2", "amount * 3")
        assert compared(before, after, ["ID", "AMOUNT", "D"]).modified == ("D",)

    def test_an_aggregate_of_a_grouped_select(self):
        before = "select a, sum(b) as s from p.m.orders group by a"
        after = before.replace("sum(b)", "sum(c)")
        assert compared(before, after, ["A", "S"]).modified == ("S",)

    def test_a_window(self):
        before = "select id, row_number() over (partition by a order by b) as rn from p.m.orders"
        after = before.replace("order by b", "order by c")
        assert compared(before, after, ["ID", "RN"]).modified == ("RN",)

    def test_a_column_named_twice_by_the_same_source(self):
        before = (
            "with o as (select id, amount from p.m.orders) "
            "select o.id + o.id as ids, o.amount + o.amount as twice from o"
        )
        after = before.replace("select id, amount from", "select id, amount * 2 as amount from")
        assert compared(before, after, ["IDS", "TWICE"]).modified == ("TWICE",)

    def test_an_order_that_does_not_limit_the_rows(self):
        before = "with o as (select id, a from p.m.orders) select o.id from o order by o.a"
        after = before.replace("select id, a from", "select id, a + 1 as a from")
        assert compared(before, after, ["ID"]).modified == ()
        limited = compared(before + " limit 5", after + " limit 5", ["ID"])
        assert "a filter, a join or a grouping reads" in limited.reason


# A CTE that computes D, and its edit
CTE = "with o as (select *, a * 2 as d from p.m.orders) "
EDITED = CTE.replace("a * 2", "a * 3")


class TestWhatAColumnReads:
    """What reads a column computed differently, through the clauses and names of a select."""

    def test_an_output_named_in_the_same_select(self):
        # Snowflake, Databricks and DuckDB let an output name another of the same select
        query = "select o.d as x, x + 1 as y, o.id from o"
        assert compared(CTE + query, EDITED + query, ["X", "Y", "ID"]).modified == ("X", "Y")

    def test_an_output_that_names_its_own_source_column(self):
        before = "select cast(a as int) as a, b from p.m.orders"
        after = before.replace("as int", "as bigint")
        assert compared(before, after, ["A", "B"]).modified == ("A",)

    @pytest.mark.parametrize(
        ("cte", "modified"),
        [
            # No source has x: y reads the output, which reads nothing changed
            ("with o as (select id, a from p.m.orders) ", ("Z",)),
            # o has an x of its own too, computed differently: y may read either
            ("with o as (select id, a, a as x from p.m.orders) ", ("Y", "Z")),
        ],
    )
    def test_a_name_both_an_output_and_a_sources(self, cte, modified):
        query = "select o.id as x, x + 1 as y, o.a as z from o"
        edited = cte.replace("select id, a", "select id, a * 2 as a").replace(
            "a as x", "a * 2 as x"
        )
        assert compared(cte + query, edited + query, ["X", "Y", "Z"]).modified == modified

    def test_an_output_named_where_no_source_has_it(self):
        before = "with o as (select id, a from p.m.orders) select o.a as x, x + 1 as y from o"
        after = before.replace("select id, a from", "select id, a * 2 as a from")
        assert compared(before, after, ["X", "Y"]).modified == ("X", "Y")

    @pytest.mark.parametrize(
        ("query", "reason"),
        [
            ("select o.id, o.d + 1 as x from o where x > 5", "a filter, a join or a grouping"),
            (
                "select o.id, row_number() over (order by o.d) as rn from o qualify rn = 1",
                "a filter, a join or a grouping",
            ),
            ("select o.id from o join p.m.cust using (d)", "USING"),
            ("select o.id from o natural join p.m.cust", "NATURAL"),
            ("select o.id, explode(o.d) as e from o", "returns rows"),
            (
                "select o.id, row_number() over w as rn from o window w as (order by o.d)",
                "a filter, a join or a grouping",
            ),
            (
                "select o.id from o start with o.d = 1 connect by prior o.id = o.k",
                "a filter, a join or a grouping",
            ),
            (
                "select o.k, sum(o.v) as s from o group by rollup (o.k, o.d)",
                "a filter, a join or a grouping",
            ),
        ],
    )
    def test_what_may_choose_other_rows(self, query, reason):
        found = compare_sql(CTE + query, EDITED + query, "duckdb", ["ID", "X", "S"], PROD, PROD)
        assert found.modified is None and reason in found.reason


class TestWhatMayChangeEveryColumn:
    @pytest.mark.parametrize(
        ("before", "after", "reason"),
        [
            (BASE, BASE.replace("from p.m.orders)", "from p.m.orders where x = 1)"), "filters"),
            ("select id from raw.orders", "select id from archive.orders", "reads"),
            ("select id from p.m.orders", "select id from p.m.cust", "reads"),
            (
                "with o as (select id, amount from p.m.orders) "
                "select o.id from o where o.amount > 1",
                "with o as (select id, amount * 2 as amount from p.m.orders) "
                "select o.id from o where o.amount > 1",
                "a filter, a join or a grouping reads",
            ),
            (
                "with o as (select id, cid from p.m.orders) select o.id, c.n from o "
                "join p.m.cust c on c.id = o.cid",
                "with o as (select id, cid + 1 as cid from p.m.orders) select o.id, c.n from o "
                "join p.m.cust c on c.id = o.cid",
                "a filter, a join or a grouping reads",
            ),
            (
                "with o as (select id, cid from p.m.orders) select id from p.m.cust "
                "where id in (select cid from o)",
                "with o as (select id, cid * 2 as cid from p.m.orders) select id from "
                "p.m.cust where id in (select cid from o)",
                "a subquery",
            ),
            (
                "select distinct a, b from p.m.orders",
                "select distinct a, b + 1 as b from p.m.orders",
                "DISTINCT",
            ),
            (
                "with o as (select a, b from p.m.orders) select distinct o.a, o.b from o",
                "with o as (select a, b + 1 as b from p.m.orders) select distinct o.a, o.b from o",
                "DISTINCT",
            ),
            (
                "select a, sum(b) as s from p.m.orders group by 1",
                "select a + 1 as a, sum(b) as s from p.m.orders group by 1",
                "by position",
            ),
            (
                "select a, sum(b) as s from p.m.orders group by all",
                "select a + 1 as a, sum(b) as s from p.m.orders group by all",
                "by position",
            ),
            (
                "select a from p.m.orders order by 1 limit 5",
                "select a + 1 as a from p.m.orders order by 1 limit 5",
                "by position",
            ),
            (
                "select max(a) as a from p.m.orders",
                "select a from p.m.orders",
                "grouping its rows and not",
            ),
            (
                "select a from p.m.orders union all select a from p.m.cust",
                "select a + 1 as a from p.m.orders union all select a from p.m.cust",
                "set operation",
            ),
            (
                "select id, row_number() over (order by b) as rn from p.m.orders qualify rn = 1",
                "select id, row_number() over (order by c) as rn from p.m.orders qualify rn = 1",
                "by its alias",
            ),
            (
                "select id, (select max(x) from p.m.cust) as m from p.m.orders",
                "select id, (select min(x) from p.m.cust) as m from p.m.orders",
                "subquery",
            ),
            (
                "select id, explode(a) as e from p.m.orders",
                "select id, explode(b) as e from p.m.orders",
                "returns rows",
            ),
            ("select a, b from p.m.orders", "select a, a as b, b from p.m.orders", "twice"),
            (
                "with o as (select *, 1 as k from p.m.orders) select o.* from o",
                "with o as (select * exclude (a), 1 as k from p.m.orders) select o.* from o",
                "what a * selects changed",
            ),
            ("select 1", "update t set a = 1", "not a query"),
            ("select (", "select 1", "cannot be compared"),
        ],
    )
    def test_every_column(self, before, after, reason):
        found = compared(before, after, ["A", "B", "S", "ID", "RN", "M", "E"])
        assert found.modified is None and not found.same
        assert reason in found.reason

    @pytest.mark.parametrize(
        ("before", "after", "columns", "reason"),
        [
            # Which source an unqualified column, or a column that is not there, comes from
            (
                "with o as (select id, a from p.m.orders) "
                "select o.id, b from o join p.m.cust c on 1 = 1",
                "with o as (select id, a + 1 as a from p.m.orders) "
                "select o.id, b from o join p.m.cust c on 1 = 1",
                ["B"],
                "not known",
            ),
            (BASE, BASE.replace("o.amount * 2", "o.amount * 3"), ["MISSING"], "not known"),
            (
                "with o as (select a from p.m.orders) select o.a from o",
                "with o as (select a + 1 as a from p.m.orders) select o.a from o",
                ["A"],
                None,
            ),
            # A set operation below, or at the end
            (
                "with u as (select a from p.m.orders union all select a from p.m.cust), "
                "v as (select a, 1 as k from u) select v.a, v.k from v",
                "with u as (select a from p.m.orders union all select a from p.m.cust), "
                "v as (select a, 2 as k from u) select v.a, v.k from v",
                ["A"],
                "set operation",
            ),
            (
                "with o as (select a, 1 as k from p.m.orders) select o.a from o "
                "union all select a from p.m.cust",
                "with o as (select a, 2 as k from p.m.orders) select o.a from o "
                "union all select a from p.m.cust",
                ["A"],
                "set operation",
            ),
            # A source's columns read whole, and a lateral view
            (
                "with o as (select a, 1 as k from p.m.orders) select count(o.*) as n from o",
                "with o as (select a, 2 as k from p.m.orders) select count(o.*) as n from o",
                ["N"],
                "read whole",
            ),
            (
                "select id, 1 as k from p.m.orders lateral view explode(a) t as e",
                "select id, 2 as k from p.m.orders lateral view explode(a) t as e",
                ["ID"],
                "lateral",
            ),
            # A column read with a subquery in it
            (
                "with o as (select a, 1 as k from p.m.orders) "
                "select (select max(c.z) as z from p.m.cust c) + o.a as m from o",
                "with o as (select a, 2 as k from p.m.orders) "
                "select (select max(c.z) as z from p.m.cust c) + o.a as m from o",
                ["M"],
                "subquery",
            ),
            # Two stars a column may come from
            (
                "with o as (select a, 1 as k from p.m.orders) "
                "select o.*, c.* from o join p.m.cust c on 1 = 1",
                "with o as (select a, 2 as k from p.m.orders) "
                "select o.*, c.* from o join p.m.cust c on 1 = 1",
                ["A"],
                "not known",
            ),
        ],
    )
    def test_what_cannot_be_followed(self, before, after, columns, reason):
        found = compared(before, after, columns)
        if reason is None:
            assert found.modified == ("A",)
        else:
            assert found.modified is None and reason in found.reason

    def test_too_deep(self, monkeypatch):
        monkeypatch.setattr(sql_compare, "MAX_DEPTH", 0)
        after = BASE.replace("select id, amount, status", "select id, amount + 1 as amount, status")
        assert "deeper" in compared(BASE, after).reason

    def test_over_the_limit(self):
        found = compare_sql(BASE, BASE, "snowflake", COLUMNS, max_chars=10)
        assert found.modified is None and "limit" in found.reason


class TestRelationNames:
    def test_the_relations_a_node_reads_or_is(self):
        graph = MetadataGraph()
        for node_id, relation in (
            ("model.p.orders", "relation:DB.MARTS.ORDERS"),
            ("source.p.raw.orders", "relation:DB.MARTS.ORDERS"),  # a source of the same table
            ("model.p.stg", "relation:DB.STAGING.STG"),
            ("model.p.eph", None),  # ephemeral: no relation
        ):
            node = Node(node_id, NodeKind.MODEL, node_id.rsplit(".", 1)[1], relation_id=relation)
            graph.add_node(node)
            if relation:
                graph.add_node(Node(relation, NodeKind.RELATION, relation))
                graph.add_edge(EdgeKind.MATERIALISES, node_id, relation, DECLARED)
        graph.add_edge(EdgeKind.DEPENDS_ON, "model.p.stg", "model.p.orders", DECLARED)
        graph.add_edge(EdgeKind.DEPENDS_ON, "model.p.eph", "model.p.orders", DECLARED)
        assert relation_names(graph, "model.p.orders") == {
            "db.marts.orders": "model.p.orders",
            ".marts.orders": "model.p.orders",
            "db.staging.stg": "model.p.stg",
            ".staging.stg": "model.p.stg",
        }
        assert relation_key('"DB"', "Marts", None) == "db.marts."
