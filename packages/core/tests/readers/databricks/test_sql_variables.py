"""A SQL task's session variables, and what each ``EXECUTE IMMEDIATE`` may run (LP-2yac)."""

from __future__ import annotations

import pytest
from databricks_support import JOB, JOBS, S, linked, nightly, read, reasons, task

from lineagepilot_core.graph.model import Confidence, EdgeKind
from lineagepilot_core.readers.databricks.sql_variables import (
    HOLE,
    MAX_CHOICES,
    Session,
    placed,
)

SQL = "src/switch.sql"
TASK = "- task_key: t\n  sql_task:\n    warehouse_id: w\n    file: {path: ../src/switch.sql}\n"
SWITCH = """\
DECLARE OR REPLACE VARIABLE chosen STRING;
DECLARE OR REPLACE VARIABLE source_schema STRING;
DECLARE OR REPLACE VARIABLE view_sql STRING;
SET VAR chosen = (SELECT max(model_source) FROM impact_shop.ops.config);
SET VAR source_schema = CASE chosen WHEN 'dbt' THEN 'main' WHEN 'native' THEN 'gold' END;
SET VAR view_sql = 'CREATE OR REPLACE VIEW impact_shop.serving.orders COMMENT "from '
  || chosen || '" AS SELECT * FROM impact_shop.' || source_schema || '.orders';
EXECUTE IMMEDIATE view_sql;
"""


def runs(text: str) -> list[tuple[int, list[str], str | None]]:
    return [(e.line, [placed(t) for t in e.texts], e.why) for e in Session("databricks").read(text)]


class TestWhatAVariableMayHold:
    def test_each_branch_of_a_case_whose_subject_is_not_known(self):
        [(line, texts, why)] = runs(SWITCH)
        assert line == 8 and why is None
        # One text for each schema: the variable has one value in all the places it is named
        assert texts == [
            f'CREATE OR REPLACE VIEW impact_shop.serving.orders COMMENT "from {HOLE}" AS '
            f"SELECT * FROM impact_shop.{schema}.orders"
            for schema in ("gold", "main")
        ]

    def test_the_branch_a_known_subject_takes(self):
        text = (
            "DECLARE VARIABLE c STRING DEFAULT 'dbt';\n"
            "SET VAR s = CASE c WHEN 'dbt' THEN 'main' ELSE 'gold' END;\n"
            "EXECUTE IMMEDIATE 'SELECT * FROM ' || s || '.t';\n"
            "SET VAR c = 'other';\n"
            "SET VAR s = CASE c WHEN 'dbt' THEN 'main' ELSE 'gold' END;\n"
            "EXECUTE IMMEDIATE 'SELECT * FROM ' || s || '.t';\n"
        )
        assert [texts for _, texts, _ in runs(text)] == [
            ["SELECT * FROM main.t"],
            ["SELECT * FROM gold.t"],
        ]

    def test_a_searched_case_may_take_any_branch_and_null_runs_nothing(self):
        text = (
            "SET VAR s = CASE WHEN x > 1 THEN 'a' END;\n"
            "EXECUTE IMMEDIATE concat('SELECT * FROM ', s, '.t');\n"
        )
        assert runs(text) == [(2, ["SELECT * FROM a.t"], None)]

    def test_a_literal_a_number_and_parentheses(self):
        text = "SET VARIABLE n = (1);\nEXECUTE IMMEDIATE ('SELECT ' || n || ' FROM a.b');\n"
        assert runs(text) == [(2, ["SELECT 1 FROM a.b"], None)]

    def test_a_variable_set_in_a_tuple_is_not_known(self):
        text = "SET VAR (a, b) = (SELECT 1, 2);\nEXECUTE IMMEDIATE 'SELECT * FROM x.' || a;\n"
        assert runs(text) == [(2, [f"SELECT * FROM x.{HOLE}"], None)]

    def test_into_and_using_are_not_part_of_what_it_runs(self):
        text = "EXECUTE IMMEDIATE 'SELECT count(*) FROM a.b' INTO n;\n"
        text += "EXECUTE IMMEDIATE 'SELECT * FROM a.c WHERE x = ?' USING 1;\n"
        assert [texts for _, texts, _ in runs(text)] == [
            ["SELECT count(*) FROM a.b"],
            ["SELECT * FROM a.c WHERE x = ?"],
        ]

    def test_null_runs_nothing(self):
        text = "SET VAR s = NULL;\nEXECUTE IMMEDIATE 'SELECT * FROM a.' || s;\n"
        assert runs(text) == [(2, [], None)]

    def test_a_set_with_no_value_or_that_cannot_be_parsed(self):
        text = (
            "SET VAR s = 'main';\nSET VAR s = (;\nSET spark.x;\n"
            "EXECUTE IMMEDIATE 'SELECT * FROM ' || s || '.t';\n"
        )
        assert runs(text) == [(4, ["SELECT * FROM main.t"], None)]

    def test_text_that_cannot_be_tokenized_runs_nothing(self):
        assert runs("EXECUTE IMMEDIATE 'SELECT 1") == []

    def test_a_statement_it_cannot_parse_sets_nothing(self):
        assert runs("SET VAR = ;\nDECLARE ;\nSELECT 1;\nEXECUTE something;\n") == []


class TestWhatIsNotRead:
    @pytest.mark.parametrize(
        ("text", "why"),
        [
            (
                "SET VAR q = (SELECT max(q) FROM a.b);\nEXECUTE IMMEDIATE q;\n",
                "the SQL it runs is known only when the job runs",
            ),
            ("EXECUTE IMMEDIATE 'a', 'b';\n", "the SQL it runs cannot be parsed"),
            ("EXECUTE IMMEDIATE (;\n", "the SQL it runs cannot be parsed"),
        ],
    )
    def test_why(self, text, why):
        [(_, texts, said)] = runs(text)
        assert (texts, said) == ([], why)

    def test_more_texts_than_are_read(self):
        branches = " ".join(f"WHEN '{n}' THEN '{n}'" for n in range(MAX_CHOICES + 1))
        text = f"SET VAR s = CASE c {branches} END;\nEXECUTE IMMEDIATE 'SELECT * FROM a.' || s;\n"
        [(_, texts, why)] = runs(text)
        assert texts == [] and why == (
            f"the SQL it runs is one of more than {MAX_CHOICES} texts, which are not read"
        )

    def test_too_many_texts_in_one_concatenation(self):
        case = "CASE WHEN a THEN 'x' WHEN b THEN 'y' WHEN c THEN 'z' ELSE 'w' END"
        joined = " || ".join([case] * 5)
        [(_, texts, why)] = runs(f"EXECUTE IMMEDIATE 'SELECT * FROM a.' || {joined};\n")
        assert texts == [] and why == "the SQL it runs is known only when the job runs"

    def test_too_many_ways_to_give_its_variables_values(self):
        sets = "".join(
            f"SET VAR v{n} = CASE c WHEN 'a' THEN 'x' WHEN 'b' THEN 'y' ELSE 'z' END;\n"
            for n in range(6)
        )
        named = " || ".join(f"v{n}" for n in range(6))
        [(_, texts, why)] = runs(f"{sets}EXECUTE IMMEDIATE 'SELECT * FROM a.' || {named};\n")
        assert texts == [] and why == "the SQL it runs is known only when the job runs"


class TestInATask:
    def test_a_table_every_text_names_is_inferred_and_one_some_name_is_guessed(self, repo):
        graph, scan = linked(repo, {JOBS: nightly(TASK), SQL: SWITCH})
        record = task(scan, "t")
        assert record["sql"]["guessed"] == [
            ["impact_shop", "gold", "orders"],
            ["impact_shop", "main", "orders"],
        ]
        assert ["impact_shop", "serving", "orders"] in record["sql"]["writes"]
        assert reasons(record) == []
        edge = graph.edge(EdgeKind.CONSUMES, f"{JOB}.t", f"{S}.orders")
        assert edge is not None
        assert [e.confidence for e in edge.evidence] == [Confidence.HEURISTIC]

    def test_a_table_the_file_names_itself_is_not_guessed(self, repo):
        text = SWITCH + "SELECT * FROM impact_shop.main.orders;\n"
        record = task(read(repo, {JOBS: nightly(TASK), SQL: text}), "t")
        assert record["sql"]["guessed"] == [["impact_shop", "gold", "orders"]]

    def test_a_table_whose_name_is_known_only_when_it_runs(self, repo):
        text = (
            "SET VAR t = (SELECT max(t) FROM a.b);\nEXECUTE IMMEDIATE 'SELECT * FROM a.b.' || t;\n"
        )
        record = task(read(repo, {JOBS: nightly(TASK), SQL: text}), "t")
        why = "EXECUTE IMMEDIATE: a table the SQL it runs names is known only when the job runs"
        assert reasons(record) == [("not_literal", why, 2)]
        assert "guessed" not in record["sql"]

    def test_a_hole_where_a_name_cannot_go(self, repo):
        text = (
            "SET VAR v = (SELECT max(version) FROM a.b);\n"
            "EXECUTE IMMEDIATE 'SELECT * FROM impact_shop.main.orders VERSION AS OF ' || v;\n"
        )
        record = task(read(repo, {JOBS: nightly(TASK), SQL: text}), "t")
        assert ["impact_shop", "main", "orders"] in record["sql"]["reads"]
        assert reasons(record) == [] and "guessed" not in record["sql"]

    def test_a_restore_writes_the_table_it_restores(self, repo):
        text = (
            "SET VAR v = (SELECT max(version) FROM a.b);\n"
            "EXECUTE IMMEDIATE 'RESTORE TABLE impact_shop.main.orders TO VERSION AS OF ' || v;\n"
            "EXECUTE IMMEDIATE 'RESTORE `c`.s.t TO TIMESTAMP AS OF ' || v;\n"
        )
        record = task(read(repo, {JOBS: nightly(TASK), SQL: text}), "t")
        assert record["sql"]["writes"] == [["c", "s", "t"], ["impact_shop", "main", "orders"]]
        assert reasons(record) == []

    def test_a_text_it_may_run_that_cannot_be_read(self, repo):
        text = "EXECUTE IMMEDIATE 'SELECT FROM WHERE (';\n"
        record = task(read(repo, {JOBS: nightly(TASK), SQL: text}), "t")
        [(category, why, line)] = reasons(record)
        assert (category, line) == ("sql", 1)
        assert why.startswith("EXECUTE IMMEDIATE: one of the texts it may run cannot be read")

    def test_what_it_cannot_parse_is_an_unknown_at_its_line(self, repo):
        text = "SELECT 1;\nEXECUTE IMMEDIATE 'a', 'b';\n"
        record = task(read(repo, {JOBS: nightly(TASK), SQL: text}), "t")
        assert reasons(record) == [
            ("sql", "EXECUTE IMMEDIATE: the SQL it runs cannot be parsed", 2)
        ]

    def test_in_a_sql_notebook_across_its_cells(self, repo):
        cell = "\n-- COMMAND ----------\n\n"
        notebook = (
            "-- Databricks notebook source\n"
            "SET VAR s = CASE c WHEN 'x' THEN 'main' ELSE 'gold' END;"
            + cell
            + "EXECUTE IMMEDIATE 'SELECT * FROM impact_shop.' || s || '.orders';\n"
        )
        tasks = "- task_key: t\n  notebook_task: {notebook_path: ../src/report.sql}\n"
        record = task(read(repo, {JOBS: nightly(tasks), "src/report.sql": notebook}), "t")
        assert record["sql"]["guessed"] == [
            ["impact_shop", "gold", "orders"],
            ["impact_shop", "main", "orders"],
        ]
