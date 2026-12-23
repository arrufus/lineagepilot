"""One read of a workspace's Power BI semantic models, in the child process (task 9.6)."""

from __future__ import annotations

from typing import Any

import pytest
from powerbi_graph import FIXTURES
from powerbi_workspace import (
    calculated,
    column,
    measure,
    native,
    navigation,
    partition,
    table,
    write_model,
)

from lineagepilot_core.readers.powerbi import discovery, scan
from lineagepilot_core.readers.powerbi.scan import scan_powerbi


def read(space) -> dict[str, Any]:
    return scan_powerbi(space, space)


def tables(result: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {t["name"]: t for m in result["models"] for t in m["tables"]}


def columns(record: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {c["name"]: c for c in record["columns"]}


def reads(record: dict[str, Any]) -> list[tuple[Any, str]]:
    return [(tuple(r["parts"]), r["column"]) for r in record.get("reads", [])]


class TestTheFixture:
    @pytest.mark.parametrize("fixture", ["shop", "shop-bim"])
    def test_each_table_reads_what_its_partition_names(self, fixture):
        result = read(f"{FIXTURES}/{fixture}")
        assert not result["unknowns"] and not result["problems"]
        [model] = result["models"]
        assert model["name"] == "Shop" and model["compatibility_level"] == 1567
        found = tables(result)
        orders = found["Orders"]
        assert [(r["parts"], r["how"]) for r in orders["reads"]] == [
            (["SHOP_DB", "MARTS", "FCT_ORDERS"], "navigation")
        ]
        order = columns(orders)
        assert reads(order["Order ID"]) == [(("SHOP_DB", "MARTS", "FCT_ORDERS"), "ORDER_ID")]
        assert reads(order["STATUS"]) == [(("SHOP_DB", "MARTS", "FCT_ORDERS"), "STATUS")]
        assert order["Amount Band"]["refs"] == [["Orders", "Amount"]]
        assert order["Total Sales"]["refs"] == [["Orders", "Amount"]]
        # The comment's 'Orders'[STATUS] is not read
        assert order["Sales vs Target"]["refs"] == [
            ["Sales Targets", "Target Amount"],
            ["Orders", "Total Sales"],
        ]
        customers = found["Customers"]
        assert [r["how"] for r in customers["reads"]] == ["sql"]
        assert reads(columns(customers)["Customer Name"]) == [
            (("SHOP_DB", "MARTS", "DIM_CUSTOMERS"), "CUSTOMER_NAME")
        ]
        targets = found["Sales Targets"]
        assert targets["reads"][0]["parts"] == ["ShopPlanning", "dbo", "SalesTargets"]
        assert targets["reads"][0]["heuristic"]  # the database is a parameter's
        assert "heuristic" not in orders["reads"][0] and "file" not in order["Order ID"]
        assert reads(columns(targets)["Fiscal Year"]) == [
            (("ShopPlanning", "dbo", "SalesTargets"), "FiscalYear")
        ]


class TestDax:
    def test_what_each_kind_of_name_is(self, tmp_path):
        write_model(
            tmp_path,
            {
                "Orders": table(
                    "Orders",
                    column("Amount"),
                    column("Region"),
                    measure("Total", "SUM(Orders[Amount])"),
                    measure("Twice", "[Total] * 2"),
                    measure("Iterated", "SUMX(Targets, [Goal])"),
                    measure(
                        "By variable", "VAR t = FILTER(Orders, TRUE()) RETURN SUMX(t, t[Amount])"
                    ),
                    measure("Count", "COUNTROWS(Orders)"),
                    measure("Count targets", "COUNTROWS('Targets') + [Total]"),
                    measure("All targets", "CALCULATE([Total], ALL(Targets))"),
                    measure("Qualified measure", "Orders[Total]"),
                    calculated("Own", "[Amount] + 1"),
                    calculated("Busy", "CALCULATE(COUNTROWS(Targets)) >= 100"),
                    measure("Missing", "'Nowhere'[X] + Orders[Nothing] + [Ghost] + 'Gone'"),
                    measure("Shared name", "[Region]"),
                    partition("Orders", navigation("FCT_ORDERS")),
                ),
                "Targets": table(
                    "Targets",
                    column("Goal"),
                    column("Region"),
                    partition("Targets", navigation("TARGETS")),
                ),
            },
        )
        order = columns(tables(read(tmp_path))["Orders"])
        assert order["Twice"]["refs"] == [["Orders", "Total"]]
        assert order["Iterated"]["refs"] == [["Targets", "Goal"]]
        assert order["By variable"]["refs"] == [["Orders", "Amount"]]
        assert "refs" not in order["Count"]  # it reads rows, not columns
        # A table named alone and nothing of, read at node level (LP-ngf)
        assert order["Count"]["tables"] == ["Orders"]
        assert order["Count targets"]["tables"] == ["Targets"]
        assert order["Count targets"]["refs"] == [["Orders", "Total"]]
        assert order["All targets"]["tables"] == ["Targets"]
        for name in ("Iterated", "By variable", "Twice", "Qualified measure", "Own", "Busy"):
            assert "tables" not in order[name], name  # read through its columns, or none
        assert order["Qualified measure"]["refs"] == [["Orders", "Total"]]
        assert order["Own"]["refs"] == [["Orders", "Amount"]]
        assert order["Shared name"]["refs"] == [["Orders", "Region"]]  # its own table's first
        missing = order["Missing"]
        assert [u["reference"] for u in missing["unknowns"]] == [
            "'Gone'",
            "'Nowhere'[X]",
            "'Orders'[Nothing]",
            "[Ghost]",
        ]
        assert all(u["partial"] and u["category"] == "not_literal" for u in missing["unknowns"])

    def test_a_bare_name_several_tables_have(self, tmp_path):
        write_model(
            tmp_path,
            {
                "A": table("A", column("K"), partition("A", navigation("A"))),
                "B": table("B", column("K"), partition("B", navigation("B"))),
                "M": table("M", measure("Which", "SUM([K])"), partition("M", "#table({}, {})")),
            },
        )
        [unknown] = columns(tables(read(tmp_path))["M"])["Which"]["unknowns"]
        assert "several tables have columns of that name" in unknown["reason"]

    def test_dax_that_cannot_be_read(self, tmp_path):
        write_model(
            tmp_path,
            {
                "T": table(
                    "T",
                    measure("Broken", '"open'),
                    "\tpartition Calc = calculated\n\t\tsource = 'open\n",
                )
            },
        )
        found = tables(read(tmp_path))["T"]
        assert "the calculated table's DAX cannot be read" in found["unknowns"][0]["reason"]
        [unknown] = columns(found)["Broken"]["unknowns"]
        assert unknown["reason"] == "its DAX cannot be read: a string is not closed"

    def test_a_calculated_table_reads_what_its_dax_names(self, tmp_path):
        write_model(
            tmp_path,
            {
                "Orders": table("Orders", column("Region"), partition("Orders", navigation("O"))),
                "Regions": table(
                    "Regions",
                    column("Region", "[Region]"),
                    "\tpartition Regions = calculated\n\t\tsource = DISTINCT(Orders[Region])\n",
                ),
                "Copy": table(
                    "Copy",
                    column("Region", "[Region]"),
                    "\tpartition Copy = calculated\n\t\tsource = ALL(Orders)\n",
                ),
            },
        )
        found = tables(read(tmp_path))
        assert found["Regions"]["tables"] == ["Orders"]
        assert columns(found["Regions"])["Region"]["refs"] == [["Orders", "Region"]]
        assert columns(found["Copy"])["Region"]["tables"] == ["Orders"]


class TestPartitions:
    def test_partitions_the_reader_does_not_read(self, tmp_path):
        write_model(
            tmp_path,
            {
                "T": table(
                    "T",
                    "\tpartition E = entity\n\t\tsource\n\t\t\tentityName: e\n"
                    "\t\t\texpressionSource: 'DirectQuery to AS'\n",
                    "\tpartition Q = query\n\t\tsource = SELECT 1\n",
                    "\tpartition X = inferred\n",
                    "\tpartition N = m\n\t\tmode: import\n",
                    "\tpartition G = calculationGroup\n",
                )
            },
            expressions="expression 'DirectQuery to AS' =\n\t\tlet\n\t\t    S = "
            'AnalysisServices.Database("powerbi://x", "M")\n\t\tin\n\t\t    S\n',
        )
        unknowns = tables(read(tmp_path))["T"]["unknowns"]
        assert [u["category"] for u in unknowns] == [
            "service_object",
            "not_literal",
            "not_literal",
            "not_literal",
        ]
        assert "a SQL query on a data source" in unknowns[1]["reason"]
        assert "of the type 'inferred'" in unknowns[2]["reason"]
        assert unknowns[3]["reason"] == "the partition has no source"

    def test_an_incremental_refresh_policy_is_read_when_there_is_no_m_partition(self, tmp_path):
        policy = "\n".join("\t\t\t\t" + line for line in navigation("BIG").splitlines())
        write_model(
            tmp_path,
            {
                "Big": table(
                    "Big",
                    column("ID"),
                    "\tpartition Big-2024 = policyRange\n",
                    f"\trefreshPolicy\n\t\tsourceExpression =\n{policy}\n",
                )
            },
        )
        found = tables(read(tmp_path))["Big"]
        assert found["reads"][0]["parts"] == ["SHOP_DB", "MARTS", "BIG"]
        assert reads(columns(found)["ID"]) == [(("SHOP_DB", "MARTS", "BIG"), "ID")]

    def test_a_table_of_files_reads_nothing_from_dbt(self, tmp_path):
        write_model(
            tmp_path,
            {"F": table("F", column("A"), partition("F", 'Csv.Document(File.Contents("a.csv"))'))},
        )
        found = tables(read(tmp_path))["F"]
        assert found["not_dbt"] and "reads" not in found and "reads" not in columns(found)["A"]

    def test_a_table_of_files_joined_to_a_dbt_table_reads_it(self, tmp_path):
        """eric-data-ai's AsinProduct (LP-9r9): the table reads what its join reads. Its key, which
        the right outer join keeps to the other table's keys, and the column it expands from the
        other table read dbt columns; the file's own columns read none."""
        m = (
            'let\n    S = Csv.Document(File.Contents("a.csv")),\n'
            '    J = Table.NestedJoin(S, {"ID"}, O, {"ID"}, "O", JoinKind.RightOuter),\n'
            '    E = Table.ExpandTableColumn(J, "O", {"AMOUNT"}, {"Amount"})\nin\n    E'
        )
        write_model(
            tmp_path,
            {
                "O": table("O", column("ID"), partition("O", navigation("ORDERS"))),
                "F": table("F", column("ID"), column("Name"), column("Amount"), partition("F", m)),
            },
        )
        found = tables(read(tmp_path))["F"]
        assert not found.get("not_dbt") and found["reads"][0]["parts"] == [
            "SHOP_DB",
            "MARTS",
            "ORDERS",
        ]
        assert reads(columns(found)["ID"]) == [(("SHOP_DB", "MARTS", "ORDERS"), "ID")]
        assert "reads" not in columns(found)["Name"]
        assert reads(columns(found)["Amount"]) == [(("SHOP_DB", "MARTS", "ORDERS"), "AMOUNT")]
        assert "unknowns" not in found

    def test_a_column_after_a_step_the_reader_does_not_follow(self, tmp_path):
        m = navigation("O").replace(
            "in\n    T", ',\n    P = Table.Pivot(T, {"a"}, "k", "v")\nin\n    P'
        )
        write_model(tmp_path, {"O": table("O", column("A"), partition("O", m))})
        found = columns(tables(read(tmp_path))["O"])["A"]
        assert found["whole"] and not found["unknowns"][0]["partial"]
        assert "Table.Pivot" in found["unknowns"][0]["reason"]


class TestNativeSql:
    def test_the_tables_and_columns_of_a_native_query(self, tmp_path):
        sql = (
            "with recent as (select * from marts.orders where d > 1)\n"
            "select r.id, r.amount * 2 as doubled, c.name from recent r\n"
            "join SHOP_DB.MARTS.CUSTOMERS c on c.id = r.customer_id"
        )
        write_model(
            tmp_path,
            {
                "Q": table(
                    "Q",
                    column("id"),
                    column("Doubled", "DOUBLED"),
                    column("name"),
                    column("missing"),
                    partition("Q", native(sql)),
                )
            },
        )
        found = tables(read(tmp_path))["Q"]
        assert sorted(tuple(r["parts"]) for r in found["reads"]) == [
            ("SHOP_DB", "MARTS", "CUSTOMERS"),
            ("SHOP_DB", "marts", "orders"),
        ]
        cols = columns(found)
        assert reads(cols["id"]) == [(("SHOP_DB", "MARTS", "ORDERS"), "ID")]
        assert reads(cols["Doubled"]) == [(("SHOP_DB", "MARTS", "ORDERS"), "AMOUNT")]
        assert reads(cols["name"]) == [(("SHOP_DB", "MARTS", "CUSTOMERS"), "NAME")]
        assert cols["missing"]["whole"]

    def test_columns_through_ctes_that_select_a_star_beside_others(self, tmp_path):
        """Each column reads its own source, through CTEs that keep each invoice's latest
        version (LP-f9r)."""
        sql = (
            "with versions as (select *, row_number() over (partition by id order by seq desc)"
            " as rn from RAW.INVOICE_CDC),\n"
            "invoices as (select * from versions where rn = 1)\n"
            "select i.id, i.amount, p.paid from invoices i\n"
            "left join RAW.PAYMENTS p on p.id = i.id"
        )
        parts = [column("id"), column("amount"), column("paid"), partition("I", native(sql))]
        write_model(tmp_path, {"I": table("I", *parts)})
        cols = columns(tables(read(tmp_path))["I"])
        assert reads(cols["id"]) == [(("SHOP_DB", "RAW", "INVOICE_CDC"), "ID")]
        assert reads(cols["amount"]) == [(("SHOP_DB", "RAW", "INVOICE_CDC"), "AMOUNT")]
        assert reads(cols["paid"]) == [(("SHOP_DB", "RAW", "PAYMENTS"), "PAID")]

    def test_a_column_added_from_the_querys_columns(self, tmp_path):
        """It reads what the query's columns that its each names read (LP-8xgs)."""
        sql = (
            "select o.amount, d.discount from MARTS.ORDERS o join MARTS.DISCOUNTS d on d.id = o.id"
        )
        added = 'Table.AddColumn(Source, "NET", each [AMOUNT] - [DISCOUNT], Int64.Type)'
        m = native(sql).replace("in\n    Source", f",\n    Net = {added}\nin\n    Net")
        write_model(tmp_path, {"N": table("N", column("NET"), partition("N", m))})
        assert sorted(reads(columns(tables(read(tmp_path))["N"])["NET"])) == [
            (("SHOP_DB", "MARTS", "DISCOUNTS"), "DISCOUNT"),
            (("SHOP_DB", "MARTS", "ORDERS"), "AMOUNT"),
        ]

    def test_select_star_passes_one_tables_columns_on(self, tmp_path):
        write_model(
            tmp_path,
            {"S": table("S", column("ANY"), partition("S", native("select * from orders")))},
        )
        found = tables(read(tmp_path))["S"]
        # One part, and the navigation names no schema: a partial name
        assert found["reads"][0]["parts"] == [None, None, "orders"]
        assert reads(columns(found)["ANY"]) == [((None, None, "ORDERS"), "ANY")]

    def test_a_union_is_read_whole(self, tmp_path):
        write_model(
            tmp_path,
            {
                "U": table(
                    "U",
                    column("A"),
                    partition("U", native("select a from x union select a from y")),
                )
            },
        )
        found = tables(read(tmp_path))["U"]
        assert len(found["reads"]) == 2 and columns(found)["U" and "A"]["whole"]

    @pytest.mark.parametrize(
        ("sql", "reason"),
        [
            ("select from (", "the native query cannot be parsed"),
            ("drop table x", "the native query is not a query"),
        ],
    )
    def test_sql_that_cannot_be_read(self, tmp_path, sql, reason):
        write_model(tmp_path, {"Q": table("Q", column("A"), partition("Q", native(sql)))})
        found = tables(read(tmp_path))["Q"]
        [unknown] = found["unknowns"]
        assert unknown["category"] == "sql" and reason in unknown["reason"]
        assert set(columns(found)["A"]) == {"name", "kind", "type", "line"}

    def test_the_budgets(self, tmp_path, monkeypatch):
        write_model(
            tmp_path, {"Q": table("Q", column("A"), partition("Q", native("select a from t")))}
        )
        monkeypatch.setattr(scan, "MAX_TRACED_TOTAL", 1)
        assert columns(tables(read(tmp_path))["Q"])["A"]["whole"]
        monkeypatch.setattr(scan, "MAX_SQL_TOTAL", 1)
        [unknown] = tables(read(tmp_path))["Q"]["unknowns"]
        assert unknown["category"] == "limit"


class TestFilesNotRead:
    def test_a_file_that_cannot_be_parsed_leaves_the_rest(self, tmp_path):
        model = write_model(
            tmp_path,
            {
                "Good": table("Good", column("A"), partition("Good", navigation("G"))),
                "Bad": "table Bad\n\tcolumn Not Quoted\n",
            },
        )
        (model / "definition" / "tables" / "Latin.tmdl").write_bytes(b"table Caf\xe9\n")
        result = read(tmp_path)
        assert set(tables(result)) == {"Good"}
        assert [
            (u["category"], u["file"].rsplit("/", 1)[-1], u["line"]) for u in result["unknowns"]
        ] == [
            ("syntax_error", "Bad.tmdl", 2),
            ("syntax_error", "Latin.tmdl", 1),
        ]
        assert all(u["whole_file"] and u["subject"] is None for u in result["unknowns"])

    def test_model_bim_that_is_not_a_model(self, tmp_path):
        folder = tmp_path / "Old.SemanticModel"
        folder.mkdir()
        (folder / "model.bim").write_text("{\n", encoding="utf-8")
        result = read(tmp_path)
        [unknown] = result["unknowns"]
        assert (
            unknown["category"] == "syntax_error"
            and unknown["file"] == "Old.SemanticModel/model.bim"
        )
        assert not result["models"]

    def test_caps_and_a_second_model_of_the_same_name(self, tmp_path, monkeypatch):
        write_model(tmp_path, {"A": table("A")}, folder="one")
        write_model(tmp_path, {"A": table("A")}, folder="two")
        result = read(tmp_path)
        assert [m["folder"] for m in result["models"]] == ["one/Shop.SemanticModel"]
        [unknown] = result["unknowns"]
        assert "has the name of the one in one/Shop.SemanticModel" in unknown["reason"]
        monkeypatch.setattr(discovery, "TMDL_SIZE_CAP", 1)
        result = read(tmp_path)
        assert not result["models"]
        assert {u["category"] for u in result["unknowns"]} == {"limit"}
        monkeypatch.setattr(discovery, "TMDL_SIZE_CAP", 4 * 2**20)
        monkeypatch.setattr(scan, "MAX_TOTAL", 40)
        result = read(tmp_path)
        assert any("over 0 MB of Power BI models" in u["reason"] for u in result["unknowns"])

    def test_the_annotation_files_power_bi_consumers(self, tmp_path):
        (tmp_path / ".lineagepilot").mkdir()
        (tmp_path / ".lineagepilot" / "lineage.yml").write_text(
            "consumers:\n  - id: powerbi:table.Shop/Orders\n    name: Orders\n    tool: powerbi\n"
            "    consumes: [model.shop.fct_orders]\n  - id: tableau:x\n    name: X\n"
            "    tool: tableau\n    consumes: [model.shop.fct_orders]\n"
            "acknowledged:\n  - file: pbi/x.tmdl\n    reason: known\n",
            encoding="utf-8",
        )
        annotations = read(tmp_path)["annotations"]
        assert [c["id"] for c in annotations["consumers"]] == ["powerbi:table.Shop/Orders"]
        assert annotations["acknowledged"][0]["file"] == "pbi/x.tmdl"
