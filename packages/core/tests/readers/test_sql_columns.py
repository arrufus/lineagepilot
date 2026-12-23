"""A query's columns traced through CTEs and subqueries that select ``*`` beside other columns,
where sqlglot's lineage stops without a schema (LP-f9r)."""

from __future__ import annotations

import pytest
from sqlglot import parse_one

from lineagepilot_core.readers.common import sql_columns
from lineagepilot_core.readers.common.sql_columns import trace_columns


def traced(sql: str, placeholders: bool = False):
    return trace_columns(parse_one(sql, dialect="snowflake"), "snowflake", placeholders)


def chain(select: str, source: str = "s.t", outer: str = "w.a") -> str:
    """A CTE that selects ``select`` from ``source``, under one that selects ``*`` from it."""
    return (
        f"WITH v AS (SELECT {select} FROM {source}), w AS (SELECT * FROM v) SELECT {outer} FROM w"
    )


def column(table: str, name: str, schema: str | None = "S") -> list:
    return [[None, schema, table], name]


class TestAStarOverAStarBesideOtherColumns:
    def test_columns_pass_through_by_name(self):
        sql = (
            "WITH v AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY a ORDER BY s) AS rn FROM d.s.t),"
            " w AS (SELECT * FROM v WHERE rn = 1) SELECT w.a, w.b, w.rn FROM w"
        )
        assert traced(sql) == {
            "A": [[["D", "S", "T"], "A"]],
            "B": [[["D", "S", "T"], "B"]],
            "RN": [[["D", "S", "T"], "A"], [["D", "S", "T"], "S"]],
        }

    def test_joined_to_a_table(self):
        """The shape of a Power BI native query that keeps each invoice's latest version."""
        sql = (
            "WITH v AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY a ORDER BY s) AS rn FROM s.t),"
            " w AS (SELECT * FROM v WHERE rn = 1) "
            "SELECT w.a, u.b, w.a || '|' || u.b AS key, w.a + w.a AS twice, c "
            "FROM w JOIN s.u u ON w.a = u.a"
        )
        assert traced(sql) == {
            "A": [column("T", "A")],
            "B": [column("U", "B")],
            "KEY": [column("T", "A"), column("U", "B")],
            "TWICE": [column("T", "A")],
            "C": None,  # not said which table it is from
        }

    def test_through_subqueries(self):
        sql = "SELECT q.a FROM (SELECT * FROM (SELECT *, 1 AS k FROM s.t) p) q"
        assert traced(sql) == {"A": [column("T", "A")]}

    def test_a_constant_and_a_count_read_no_column(self):
        assert traced(chain("*, 1 AS one", outer="w.one, COUNT(*) AS n")) == {"ONE": [], "N": []}

    def test_a_qualified_star(self):
        found = traced(chain("x.*, 1 AS k", "s.x x JOIN s.y y ON x.i = y.i"))
        assert found == {"A": [column("X", "A")]}

    def test_a_source_that_cannot_be_read_beside_the_star(self):
        found = traced(chain("t.*, f.value AS k", "s.t, LATERAL FLATTEN(input => t.arr) f"))
        assert found == {"A": [column("T", "A")]}

    def test_a_column_untraced_twice(self):
        found = traced(chain("* EXCLUDE (c), 1 AS k", outer="w.a AS x, w.a AS y"))
        assert found == {"X": None, "Y": None}


class TestWhichCteANameIs:
    @pytest.mark.parametrize(
        ("sql", "table"),
        [
            # A CTE does not see itself, unless the WITH is RECURSIVE
            (
                "WITH orders AS (SELECT *, 1 AS k FROM orders), w AS (SELECT * FROM orders) "
                "SELECT w.id FROM w",
                [None, None, "ORDERS"],
            ),
            # nor a CTE after it
            (
                "WITH a AS (SELECT *, 1 AS k FROM b), b AS (SELECT *, 2 AS k FROM s.t), "
                "w AS (SELECT * FROM a) SELECT w.id FROM w",
                [None, None, "B"],
            ),
            (
                "WITH RECURSIVE a AS (SELECT *, 1 AS k FROM b), b AS (SELECT *, 2 AS k FROM s.t), "
                "w AS (SELECT * FROM a) SELECT w.id FROM w",
                [None, "S", "T"],
            ),
            # The nearest WITH that defines the name
            (
                "WITH t AS (SELECT *, 1 AS k FROM s.outer_t) SELECT q.id FROM (WITH t AS "
                "(SELECT *, 2 AS k FROM s.inner_t), w AS (SELECT * FROM t) SELECT * FROM w) q",
                [None, "S", "INNER_T"],
            ),
            (
                "WITH t AS (SELECT *, 1 AS k FROM s.outer_t), w AS (SELECT * FROM t) SELECT q.id "
                "FROM (WITH t AS (SELECT *, 2 AS k FROM s.inner_t) SELECT * FROM w) q",
                [None, "S", "OUTER_T"],
            ),
        ],
    )
    def test_the_cte_a_table_name_is(self, sql, table):
        assert traced(sql) == {"ID": [[table, "ID"]]}


class TestWhatStaysUntraced:
    @pytest.mark.parametrize(
        "sql",
        [
            # A star that leaves a column out or changes it
            chain("* EXCLUDE (c), 1 AS k"),
            chain("* REPLACE (c + 1 AS a), 1 AS k"),
            chain("* RENAME (c AS a), 1 AS k"),
            chain("* ILIKE 'a%', 1 AS k"),
            # Columns named anew
            "WITH v (x, k) AS (SELECT *, 1 AS k FROM s.t), w AS (SELECT * FROM v) "
            "SELECT w.x FROM w",
            "WITH w AS (SELECT * FROM (SELECT *, 1 AS k FROM s.t) AS q (x, k)) SELECT w.x FROM w",
            # A star over two sources, or two stars
            chain("*, 1 AS k", "s.x x JOIN s.y y ON x.i = y.i"),
            chain("x.*, y.*, 1 AS k", "s.x x JOIN s.y y ON x.i = y.i"),
            chain("z.*, 1 AS k", "s.x x"),
            # An unqualified column over two sources
            chain("*, b AS k", "s.x x JOIN s.y y ON x.i = y.i", outer="w.k"),
            # Sources whose columns are not known
            chain("*, 1 AS k", "s.t, LATERAL FLATTEN(input => t.arr) f"),
            chain("*, 1 AS k", "s.t PIVOT (SUM(v) FOR c IN ('x'))"),
            chain("*, 1 AS k", "TABLE(GENERATOR(ROWCOUNT => 3)) g"),
            "WITH v AS (SELECT *, 1 AS k), w AS (SELECT * FROM v) SELECT w.a FROM w",
            # A set operation's columns are by position
            "WITH u AS (SELECT * FROM s.a UNION ALL SELECT * FROM s.b), "
            "v AS (SELECT *, 1 AS k FROM u), w AS (SELECT * FROM v) SELECT w.a FROM w",
            # A subquery's columns are its own, and t.* is all of t's
            chain("*, (SELECT MAX(z) FROM s.z) AS m", outer="w.m"),
            chain("*, COUNT(t.*) OVER () AS n", outer="w.n"),
        ],
    )
    def test_untraced(self, sql):
        found = traced(sql)
        assert found is not None and all(value is None for value in found.values())

    def test_too_deep(self, monkeypatch):
        monkeypatch.setattr(sql_columns, "MAX_DEPTH", 1)
        assert traced(chain("*, 1 AS k")) == {"A": None}

    def test_another_views_table(self):
        sql = chain("*, 1 AS k", "lp_ref_0")
        assert traced(sql) == {"A": None}
        assert traced(sql, placeholders=True) == {"A": [[[None, None, "LP_REF_0"], "A"]]}
        assert traced(chain("*, 1 AS k", "s.lp_ref_0"), placeholders=True) == {"A": None}
