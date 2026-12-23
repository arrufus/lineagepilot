"""The SQL of a Spark Declarative Pipeline (task 10.6): the datasets each statement defines, the
tables each reads, where its names resolve, and what is an unknown."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.common import globs
from lineagepilot_core.readers.common.globs import TooMuchWork, Work
from lineagepilot_core.readers.databricks import pipeline_sql
from lineagepilot_core.readers.databricks.pipeline_sql import SqlSource

NOT_READ = "is not read: only a dataset's query and its flows are"


def source(sql: str, legacy=False, values=None, missing=None, catalog="cat", schema="sch", line=1):
    found = SqlSource(catalog, schema, legacy, values or {}, missing or {}, lambda size: None)
    found.read(sql, line)
    return found


def one(sql: str, **settings):
    """The only dataset of some SQL."""
    [dataset] = source(sql, **settings).datasets
    return dataset


def reads(sql: str, **settings) -> set[str]:
    """What the last dataset of some SQL reads, in names with ``?`` for a part not known."""
    dataset = source(sql, **settings).datasets[-1]
    assert dataset.unknowns == []
    return {".".join(part or "?" for part in r.table) for r in dataset.reads}


class TestStatements:
    @pytest.mark.parametrize(
        ("statement", "kind", "private"),
        [
            ("CREATE MATERIALIZED VIEW d AS SELECT 1", "materialized_view", False),
            ("CREATE OR REFRESH MATERIALIZED VIEW d AS SELECT 1", "materialized_view", False),
            ("CREATE OR REPLACE MATERIALIZED VIEW d AS SELECT 1", "materialized_view", False),
            ("create or refresh streaming table d as select 1", "streaming_table", False),
            ("CREATE STREAMING TABLE IF NOT EXISTS d AS SELECT 1", "streaming_table", False),
            ("CREATE OR REFRESH STREAMING TABLE d", "streaming_table", False),
            ("CREATE VIEW d AS SELECT 1", "view", False),
            ("CREATE TEMPORARY VIEW d AS SELECT 1", "view", True),
            ("CREATE PRIVATE MATERIALIZED VIEW d AS SELECT 1", "materialized_view", True),
            ("CREATE OR REFRESH PRIVATE STREAMING TABLE d AS SELECT 1", "streaming_table", True),
            # As Delta Live Tables had them
            ("CREATE OR REFRESH LIVE TABLE d AS SELECT 1", "materialized_view", False),
            ("CREATE LIVE TABLE LIVE.d AS SELECT 1", "materialized_view", False),
            ("CREATE STREAMING LIVE TABLE d AS SELECT 1", "streaming_table", False),
            ("CREATE INCREMENTAL LIVE TABLE d AS SELECT 1", "streaming_table", False),
            ("CREATE LIVE VIEW d AS SELECT 1", "view", True),
            ("CREATE TEMPORARY LIVE VIEW d AS SELECT 1", "view", True),
        ],
    )
    def test_each_that_defines_a_dataset(self, statement, kind, private):
        found = source(statement)
        [dataset] = found.datasets
        assert (dataset.kind, dataset.name, dataset.private) == (kind, "d", private)
        # One only the pipeline can read is not a table in the catalog
        assert dataset.table == (None if private else ["cat", "sch", "d"])
        assert dataset.unknowns == found.unknowns == found.flows == []

    def test_everything_between_the_name_and_its_query(self):
        """sqlglot parses none of this: a dataset's expectations, its schedule and its clauses."""
        sql = """
        -- the day's orders
        CREATE OR REFRESH STREAMING TABLE `new orders` (
          id INT GENERATED ALWAYS AS (1),
          CONSTRAINT ok EXPECT (id IS NOT NULL AND status AS s) ON VIOLATION DROP ROW
        )
        COMMENT 'x; AS SELECT * FROM comment'
        TBLPROPERTIES ('quality' = 'bronze')
        CLUSTER BY (id)
        SCHEDULE EVERY 1 HOUR
        AS /* here */ SELECT * FROM STREAM(raw.events);
        """
        dataset = one(sql)
        assert dataset.table == ["cat", "sch", "new orders"] and dataset.line == 3
        assert [(r.table, r.line) for r in dataset.reads] == [(["cat", "raw", "events"], 11)]
        assert dataset.unknowns == []

    def test_a_statement_that_is_no_datasets_is_passed_over(self):
        found = source(
            "CREATE FUNCTION f(x INT) RETURNS INT RETURN x; CREATE SCHEMA s; ;; SELECT * FROM t;"
            "ALTER TABLE t SET TBLPROPERTIES ('a' = 'b')"
        )
        assert found.datasets == found.flows == found.unknowns == []

    def test_one_the_reader_does_not_know_is_an_unknown(self):
        found = source("SELECT 1;\nCREATE TABLE plain (id INT)")
        why = "CREATE TABLE is not a pipeline's statement the reader knows, and is not read"
        assert found.unknowns == [(why, 2)] and found.datasets == []

    @pytest.mark.parametrize(
        ("statement", "what", "table"),
        [
            ("INSERT INTO TABLE t SELECT 1", "INSERT into t", "t"),
            ("MERGE INTO t USING x ON t.a = x.a WHEN MATCHED THEN DELETE", "MERGE into t", "t"),
        ],
    )
    def test_what_else_fills_a_dataset_is_not_read(self, statement, what, table):
        """An INSERT that is no flow's, and a MERGE, are not a pipeline's: they are unknowns."""
        [flow] = source("SELECT 1;\n" + statement).flows
        assert (flow.reason, flow.line) == (f"{what} {NOT_READ}", 2)
        assert (flow.table, flow.name) == (["cat", "sch", table], table)

    def test_one_that_names_no_table(self):
        [update, named] = source("UPDATE t SET a = 1; INSERT INTO ${t} SELECT 1").flows
        assert (update.table, update.reason) == (None, f"UPDATE {NOT_READ}")
        assert (named.table, named.reason) == (None, f"INSERT into ${{t}} {NOT_READ}")


def flow(sql: str, **settings):
    """The only flow of some SQL, which is read."""
    [found] = source(sql, **settings).flows
    assert found.reason is None
    return found


def names(reads) -> set[str]:
    return {".".join(part or "?" for part in r.table) for r in reads}


class TestFlows:
    """What fills a streaming table, as a flow does (LP-8mq): the dataset reads what it reads."""

    @pytest.mark.parametrize(
        ("statement", "what", "table", "found"),
        [
            (
                "CREATE FLOW f AS INSERT INTO t BY NAME SELECT * FROM STREAM(x)",
                "CREATE FLOW f",
                "t",
                {"cat.sch.x"},
            ),
            (
                "CREATE FLOW f AS INSERT ONCE INTO LIVE.t BY NAME "
                "SELECT * FROM s.x JOIN y USING (i)",
                "CREATE FLOW f",
                "t",
                {"cat.s.x", "cat.sch.y"},
            ),
            (
                "CREATE FLOW f COMMENT 'into the past' DEPENDS ON (g, h) AS "
                "INSERT INTO t BY NAME (SELECT * FROM x)",
                "CREATE FLOW f",
                "t",
                {"cat.sch.x"},
            ),
            (
                "CREATE FLOW f AS INSERT INTO t BY NAME REPLACE WHERE d >= '2026-01-01' "
                "SELECT * FROM x",
                "CREATE FLOW f",
                "t",
                {"cat.sch.x"},
            ),
            (
                "CREATE FLOW f AS INSERT INTO t BY NAME REPLACE USING (id) SEQUENCE BY s "
                "SELECT * FROM STREAM(x)",
                "CREATE FLOW f",
                "t",
                {"cat.sch.x"},
            ),
            (
                "CREATE FLOW f AS AUTO CDC INTO LIVE.t FROM STREAM(x) KEYS (id) SEQUENCE BY s",
                "CREATE FLOW f",
                "t",
                {"cat.sch.x"},
            ),
            (
                "CREATE FLOW f AS AUTO CDC ONCE INTO t FROM c.s.x KEYS (id) SEQUENCE BY s",
                "CREATE FLOW f",
                "t",
                {"c.s.x"},
            ),
            (
                "CREATE FLOW f AS AUTO CDC INTO t FROM SNAPSHOT (SELECT * FROM x) "
                "WITH VERSION (SELECT max(v) FROM versions) KEYS (id) STORED AS SCD TYPE 2",
                "CREATE FLOW f",
                "t",
                {"cat.sch.x", "cat.sch.versions"},
            ),
            (
                "APPLY CHANGES INTO LIVE.t FROM STREAM(LIVE.x) KEYS (id) SEQUENCE BY s",
                "APPLY CHANGES",
                "t",
                {"cat.sch.x"},
            ),
            (
                "AUTO CDC INTO t FROM stream x KEYS (id) SEQUENCE BY s",
                "AUTO CDC",
                "t",
                {"cat.sch.x"},
            ),
        ],
    )
    def test_each_is_read(self, statement, what, table, found):
        read = flow("SELECT 1;\n" + statement)
        assert (read.what, read.line, read.table, read.name) == (
            what, 2, ["cat", "sch", table], table
        )  # fmt: skip
        assert names(read.reads) == found and read.unknowns == []

    def test_its_clauses_after_keys_name_columns_and_are_not_read(self):
        read = flow(
            "AUTO CDC INTO t FROM STREAM(x) KEYS (id, (other))\n"
            "IGNORE NULL UPDATES APPLY AS DELETE WHEN op = 'DELETE' SEQUENCE BY struct(a, b)\n"
            "COLUMNS * EXCEPT (op) STORED AS SCD TYPE 2 TRACK HISTORY ON * EXCEPT (city)"
        )
        assert names(read.reads) == {"cat.sch.x"} and read.unknowns == []

    def test_each_read_is_at_its_line(self):
        sql = (
            "CREATE STREAMING TABLE t;\n"
            "CREATE FLOW f AS AUTO CDC INTO t\nFROM STREAM(x)\nKEYS (id)\nSEQUENCE BY s;\n"
            "CREATE FLOW g AS INSERT INTO t BY NAME\nSELECT *\nFROM y"
        )
        cdc, insert = source(sql).flows
        assert (cdc.line, [r.line for r in cdc.reads]) == (2, [3])
        assert (insert.line, [r.line for r in insert.reads]) == (6, [8])

    def test_a_table_it_cannot_name_is_an_unknown_of_the_flow(self):
        read = flow("AUTO CDC INTO t FROM STREAM(${src}) KEYS (id) SEQUENCE BY s")
        assert read.reads == []
        [(why, line)] = read.unknowns
        assert why.startswith("the table ${src} is named by ${src}") and line == 1

    @pytest.mark.parametrize(
        ("statement", "why"),
        [
            (
                "CREATE FLOW f AS AUTO CDC INTO ${t} FROM x KEYS (id) SEQUENCE BY s",
                "CREATE FLOW f is not read: what it fills, ${t}, is not known: it holds ${t}, "
                "which neither the pipeline's configuration nor SET gives",
            ),
            ("CREATE FLOW f AS MERGE INTO t USING x ON a", f"CREATE FLOW f {NOT_READ}"),
            ("CREATE FLOW f", f"CREATE FLOW f {NOT_READ}"),
        ],
    )
    def test_one_it_cannot_read(self, statement, why):
        [found] = source(statement).flows
        assert (found.table, found.reason) == (None, why)

    @pytest.mark.parametrize(
        ("statement", "why"),
        [
            ("AUTO CDC INTO t KEYS (id) SEQUENCE BY s", "its AUTO CDC has no FROM"),
            ("CREATE FLOW f AS INSERT INTO t BY NAME", "it has no query"),
            ("CREATE FLOW f AS AUTO CDC INTO t FROM SNAPSHOT () KEYS (id)", "it has no query"),
        ],
    )
    def test_one_with_no_source(self, statement, why):
        read = flow(statement)
        assert read.unknowns == [(f"the SQL cannot be parsed: {why}", 1)] and read.reads == []


class TestAStreamingTablesOwnFlow:
    @pytest.mark.parametrize(
        "flow",
        [
            "FLOW AUTO CDC FROM STREAM(x) KEYS (id) SEQUENCE BY s STORED AS SCD TYPE 1",
            "FLOW AUTO CDC ONCE FROM SNAPSHOT (SELECT * FROM x) KEYS (id)",
            "FLOW INSERT BY NAME SELECT * FROM STREAM(x)",
            "FLOW INSERT ONCE BY NAME SELECT * FROM x",
            "FLOW REPLACE WHERE d > 1 BY NAME SELECT * FROM x",
            "FLOW REPLACE USING (id) SEQUENCE BY s BY NAME SELECT * FROM STREAM(x)",
        ],
    )
    def test_it_is_read_as_the_tables_query(self, flow):
        dataset = one(f"CREATE OR REFRESH STREAMING TABLE t COMMENT 'mine'\n{flow}")
        assert dataset.unknowns == []
        assert names(dataset.reads) == {"cat.sch.x"} and [r.line for r in dataset.reads] == [2]

    def test_its_schema_comes_first(self):
        dataset = one(
            "CREATE STREAMING TABLE t (id INT, CONSTRAINT k EXPECT (id IS NOT NULL))\n"
            "FLOW INSERT BY NAME SELECT * FROM STREAM(x)"
        )
        assert names(dataset.reads) == {"cat.sch.x"} and dataset.unknowns == []

    def test_one_with_no_query(self):
        dataset = one("CREATE STREAMING TABLE t FLOW INSERT BY NAME")
        assert dataset.unknowns == [("the SQL cannot be parsed: it has no query", 1)]


class TestReads:
    @pytest.mark.parametrize(
        ("query", "found"),
        [
            ("SELECT * FROM t", {"cat.sch.t"}),
            ("SELECT * FROM s.t", {"cat.s.t"}),
            ("SELECT * FROM c.s.t", {"c.s.t"}),
            ("SELECT * FROM LIVE.t JOIN live.u USING (i)", {"cat.sch.t", "cat.sch.u"}),
            ("SELECT * FROM STREAM(t)", {"cat.sch.t"}),
            ("SELECT * FROM STREAM t", {"cat.sch.t"}),
            ("SELECT * FROM STREAM(LIVE.t) o JOIN STREAM(c.s.u)", {"cat.sch.t", "c.s.u"}),
            ("SELECT * FROM `a b`.`c`", {"cat.a b.c"}),
            ("SELECT * FROM IDENTIFIER('c.s.t')", {"c.s.t"}),
            ("(SELECT * FROM a) UNION ALL SELECT * FROM b", {"cat.sch.a", "cat.sch.b"}),
            ("SELECT (SELECT max(x) FROM a) FROM b WHERE i IN (SELECT i FROM c)",
             {"cat.sch.a", "cat.sch.b", "cat.sch.c"}),
            ("WITH t AS (SELECT * FROM t) SELECT * FROM t", {"cat.sch.t"}),
            ("VALUES (1, 2)", set()),
            # What reads files reads nothing of dbt's
            ("SELECT * FROM read_files('/Volumes/a', format => 'json')", set()),
            ("SELECT * FROM STREAM(read_files('/Volumes/a'))", set()),
            ("SELECT * FROM STREAM read_files('/Volumes/a')", set()),
            ("SELECT * FROM cloud_files('/a', 'json')", set()),
            ("SELECT raw:items.id::int, watermark FROM delay", {"cat.sch.delay"}),
        ],
    )  # fmt: skip
    def test_the_tables_of_its_query(self, query, found):
        assert reads(f"CREATE MATERIALIZED VIEW d AS {query}") == found

    @pytest.mark.parametrize(
        "watermark",
        [
            "WATERMARK ts DELAY OF INTERVAL 10 MINUTES",
            "WATERMARK ts DELAY OF INTERVAL '1 hour'",
            "WATERMARK to_timestamp(ts)\n  DELAY OF INTERVAL 3 DAYS",
        ],
    )
    def test_a_streams_watermark_is_read_past(self, watermark):
        sql = (
            f"CREATE STREAMING TABLE d AS SELECT * FROM STREAM(a) {watermark} AS x\n"
            "JOIN b ON x.i = b.i"
        )
        dataset = one(sql)
        lines = {r.table[2]: r.line for r in dataset.reads}
        assert lines == {"a": 1, "b": 2 + watermark.count("\n")} and dataset.unknowns == []

    @pytest.mark.parametrize(
        ("query", "why"),
        [
            ("SELEC x", "its query is not a SELECT"),
            ("SELECT * FROM (", "ParseError"),
            ("", "it has no query"),
        ],
    )
    def test_a_query_that_cannot_be_parsed(self, query, why):
        dataset = one(f"CREATE VIEW d AS\n{query}")
        [(reason, _)] = dataset.unknowns
        assert reason == f"the SQL cannot be parsed: {why}" and dataset.reads == []

    def test_one_with_no_query(self):
        [(reason, line)] = one("CREATE MATERIALIZED VIEW d").unknowns
        assert (reason, line) == ("the SQL cannot be parsed: it has no query", 1)

    def test_sql_with_no_end(self):
        found = source("CREATE VIEW d AS SELECT 'unclosed", line=7)
        assert found.unknowns == [("the SQL cannot be read: TokenError", 7)]

    def test_lines_count_from_where_the_sql_starts(self):
        dataset = one("\nCREATE VIEW d AS\nSELECT *\nFROM t", line=10)
        assert (dataset.line, dataset.reads[0].line) == (11, 13)


class TestNames:
    def test_with_no_settings_a_name_is_known_only_in_part(self):
        sql = "CREATE VIEW d AS SELECT * FROM t JOIN s.u JOIN c.s.v"
        dataset = one(sql, catalog=None, schema=None)
        assert dataset.table == [None, None, "d"]
        found = {"?.?.t", "?.s.u", "c.s.v"}
        assert reads(sql, catalog=None, schema=None) == found
        # A catalog says nothing of a name with no schema
        assert reads(sql, schema=None) == {"?.?.t", "cat.s.u", "c.s.v"}

    def test_in_the_legacy_mode_a_name_written_alone_is_the_workspaces(self):
        """Databricks reads it from the workspace's default schema, which is not the pipeline's:
        ``LIVE.`` is what names the pipeline's own."""
        sql = "CREATE LIVE TABLE d AS SELECT * FROM LIVE.a JOIN b JOIN s.c JOIN x.y.z"
        dataset = one(sql, legacy=True)
        assert dataset.table == ["cat", "sch", "d"]
        assert {(*r.table, r.name, r.own) for r in dataset.reads} == {
            ("cat", "sch", "a", "a", True),
            (None, None, "b", "b", False),
            (None, "s", "c", None, False),
            ("x", "y", "z", None, False),
        }

    def test_use_changes_the_names_after_it(self):
        assert one("USE SCHEMA s; CREATE VIEW d AS SELECT 1").table == ["cat", "s", "d"]
        assert one("USE DATABASE s; CREATE VIEW d AS SELECT 1").table == ["cat", "s", "d"]
        assert one("USE s; CREATE VIEW d AS SELECT 1").table == ["cat", "s", "d"]
        assert one("USE c.s; CREATE VIEW d AS SELECT 1").table == ["c", "s", "d"]
        both = "USE CATALOG c; USE SCHEMA s; CREATE VIEW d AS SELECT * FROM t"
        assert one(both).table == ["c", "s", "d"] and reads(both) == {"c.s.t"}
        assert reads(both, legacy=True) == {"c.s.t"}
        sql = "CREATE VIEW a AS SELECT 1; USE c.s; CREATE VIEW b AS SELECT 1"
        before, after = source(sql).datasets
        assert (before.table, after.table) == (["cat", "sch", "a"], ["c", "s", "b"])

    def test_a_catalog_alone_leaves_no_schema_known(self):
        sql = "USE CATALOG c; CREATE VIEW d AS SELECT * FROM s.t"
        assert one(sql).table == [None, None, "d"] and reads(sql) == {"c.s.t"}

    def test_a_use_that_is_not_known(self):
        found = source("USE CATALOG IDENTIFIER(:c);\nCREATE VIEW d AS SELECT * FROM s.t")
        why = "what USE names, IDENTIFIER(…), is not known: it is worked out when it runs"
        assert found.unknowns == [(why, 1)]
        [dataset] = found.datasets
        assert dataset.table == [None, None, "d"] and dataset.reads[0].table == [None, "s", "t"]

    @pytest.mark.parametrize(
        ("name", "why"),
        [
            (
                "IDENTIFIER(:n)",
                "its name, IDENTIFIER(…), is not known: it is worked out when it runs",
            ),
            ("a.b.c.d", "its name, a.b.c.d, is not known: it is not a table's name"),
            ("'d'", "its name, (none), is not known: it is not a table's name"),
            (
                "${env}_orders",
                "its name, ${env}_orders, is not known: it holds ${env}, which neither the "
                "pipeline's configuration nor SET gives",
            ),
        ],
    )
    def test_a_datasets_name_that_is_not_known(self, name, why):
        dataset = one(f"CREATE MATERIALIZED VIEW {name} AS SELECT * FROM t")
        assert dataset.table is None and dataset.unknowns == [(why, 1)]
        assert dataset.reads[0].table == ["cat", "sch", "t"]

    def test_one_named_by_a_literal(self):
        assert one("CREATE VIEW IDENTIFIER('c.s.d') AS SELECT 1").table == ["c", "s", "d"]


class TestValues:
    def test_the_configurations_are_filled_in(self):
        sql = "CREATE VIEW ${to} AS SELECT * FROM ${ from }.t WHERE a = '${nope}'"
        assert one(sql, values={"to": "d", "from": "c.s"}).table == ["cat", "sch", "d"]
        assert reads(sql, values={"to": "d", "from": "c.s"}) == {"c.s.t"}

    def test_set_comes_before_the_configuration_for_what_follows_it(self):
        a, b = "CREATE VIEW a AS SELECT * FROM ${s}.t;", "CREATE VIEW b AS SELECT * FROM ${s}.t;"
        a, b = source(f"{a} SET s = new; {b}", values={"s": "old"}).datasets
        assert a.reads[0].table == ["cat", "old", "t"] and b.reads[0].table == ["cat", "new", "t"]

    def test_a_table_named_by_a_value_that_is_not_known(self):
        sql = "CREATE VIEW d AS SELECT * FROM a JOIN\n${c}.s.t USING (i) WHERE b = ${free}"
        dataset = one(sql, missing={"c": "which is a secret"})
        assert dataset.unknowns == [("the table ${c}.s.t is named by ${c}, which is a secret", 2)]
        assert [r.table[2] for r in dataset.reads] == ["a"]

    def test_set_from_a_value_that_is_not_known(self):
        sql = "SET a = ${b}x; CREATE VIEW d AS SELECT * FROM ${a}.t"
        [(why, _)] = one(sql).unknowns
        assert why == (
            "the table ${a}.t is named by ${a}, which SET gives from ${b}, which neither the "
            "pipeline's configuration nor SET gives"
        )

    @pytest.mark.parametrize("name", [":c.s.t", "STREAM(:c.s.t)", "IDENTIFIER(:t)"])
    def test_a_parameter_a_run_gives(self, name):
        dataset = one(f"CREATE VIEW d AS SELECT * FROM a, {name} WHERE x = :day")
        [(why, _)] = dataset.unknowns
        assert "a parameter that a run may give" in why or "worked out when it runs" in why
        assert [r.table[2] for r in dataset.reads] == ["a"]

    def test_a_value_too_long_to_name_a_table(self):
        sql = f"SET a = {'x' * 1_001}; CREATE VIEW d AS SELECT * FROM ${{a}}.t"
        [(why, _)] = one(sql).unknowns
        assert why.endswith("which SET gives a value of over 1,000 characters")

    def test_a_value_that_makes_the_sql_one_that_cannot_be_read(self):
        found = source("SELECT 1;\nCREATE VIEW d AS SELECT ${a}", values={"a": "'x"})
        assert found.unknowns == [("the SQL cannot be read: TokenError", 2)]

    def test_a_statement_that_is_nothing_but_an_empty_value(self):
        found = source("${a}; CREATE VIEW d AS SELECT 1", values={"a": ""})
        assert found.unknowns == [] and [d.name for d in found.datasets] == ["d"]

    def test_what_is_not_a_set_of_a_value(self):
        assert source("SET; SET TIME ZONE 'UTC'").unknowns == []


class TestBounded:
    """A workspace chooses the SQL, so none may take unbounded time or memory."""

    def test_a_statement_that_grows_too_large(self, monkeypatch):
        monkeypatch.setattr(pipeline_sql, "FILE_SIZE_CAP", 50)
        found = source("CREATE VIEW d AS SELECT '${a}${a}'", values={"a": "x" * 30})
        assert found.unknowns == [("the SQL is over 0 MB once its values are filled in", 1)]

    def test_what_filling_in_values_may_take(self, monkeypatch):
        monkeypatch.setattr(globs, "MAX_MATCH_WORK", 100)
        found = SqlSource("c", "s", False, {"a": "x" * 30}, {}, Work().spend)
        with pytest.raises(TooMuchWork):
            found.read("SELECT '${a}';" * 10)

    def test_a_chain_of_values_not_known_has_a_reason_of_bounded_length(self):
        chain = "".join(f"SET k{i} = ${{k{i - 1}}};" for i in range(1, 200))
        [(why, _)] = one(chain + "CREATE VIEW d AS SELECT * FROM ${k199}.t").unknowns
        assert why.startswith("the table ${k199}.t is named by ${k199}, which SET gives from ")
        assert len(why) < 400

    def test_a_query_too_deep_to_parse(self):
        query = "SELECT * FROM (" * 3_000 + "SELECT 1" + ")" * 3_000
        assert one(f"CREATE VIEW d AS {query}").unknowns == [
            ("the SQL cannot be parsed: RecursionError", 1)
        ]
