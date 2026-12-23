"""What a partition's M reads, followed step by step (task 9.6)."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.powerbi import m_sources
from lineagepilot_core.readers.powerbi.m_sources import Interpreter, Source, Unknown
from lineagepilot_core.readers.powerbi.model import Model, Partition, Shared, Table
from lineagepilot_core.readers.powerbi.tmdl import Expression

NOT_LITERAL, SERVICE = UnknownCategory.NOT_LITERAL, UnknownCategory.SERVICE_OBJECT
SNOWFLAKE = 'Snowflake.Databases("x.snowflakecomputing.com", "WH")'
NAVIGATION = f"""let
    Source = {SNOWFLAKE},
    Db = Source{{[Name="SHOP_DB",Kind="Database"]}}[Data],
    Schema = Db{{[Name="MARTS",Kind="Schema"]}}[Data],
    Orders = Schema{{[Name="FCT_ORDERS",Kind="Table"]}}[Data]{{steps}}
in
    {{last}}"""


def read(
    text: str,
    shared: dict[str, str] | None = None,
    queries: dict[str, str] | None = None,
) -> Source:
    """The partition ``text``, at line 10 of p.tmdl, in a model with these shared expressions and
    other tables' queries."""
    model = Model("Shop", "Shop.SemanticModel", "tmdl", "m.tmdl")
    for name, value in (shared or {}).items():
        model.shared[name.lower()] = Shared(name, "e.tmdl", Expression(value, 1))
    for name, value in (queries or {}).items():
        model.tables.append(
            Table(
                name,
                "t.tmdl",
                1,
                partitions=[Partition(name, "m", "t.tmdl", 1, Expression(value, 1))],
            )
        )
    return Interpreter(model).partition(Expression(text, 10), "p.tmdl")


def steps(more: str = "", last: str = "Orders") -> str:
    return NAVIGATION.replace("{steps}", more).replace("{last}", last)


def only_unknown(source: Source) -> Unknown:
    [unknown] = source.unknowns
    assert not source.reads
    return unknown


class TestNavigation:
    def test_snowflake_names_a_database_a_schema_and_a_table(self):
        source = read(steps())
        [found] = source.reads
        assert found.how == "navigation" and found.connector == "Snowflake.Databases"
        assert found.parts == ("SHOP_DB", "MARTS", "FCT_ORDERS")
        assert not found.heuristic and found.file == "p.tmdl"
        assert found.line == 14  # the step that picks the table
        assert source.lookup("ORDER_ID") == ((0, "ORDER_ID"),)

    def test_databricks_names_a_catalog_as_a_database(self):
        source = read(
            'let\n Source = Databricks.Catalogs("h", "/sql/1.0/w", [Catalog=null]),\n'
            ' c = Source{[Name="main",Kind="Database"]}[Data],\n'
            ' s = c{[Name="marts",Kind="Schema"]}[Data],\n'
            ' t = s{[Name="orders",Kind="Table"]}[Data]\nin t'
        )
        assert source.reads[0].parts == ("main", "marts", "orders")
        # A catalog the options name comes before a schema the navigation picks
        source = read(
            'let\n Source = DatabricksMultiCloud.Catalogs("h", "p", [Catalog="main"]),\n'
            ' s = Source{[Name="marts",Kind="Schema"]}[Data],\n'
            ' t = s{[Name="orders",Kind="View"]}[Data]\nin t'
        )
        assert source.reads[0].parts == ("main", "marts", "orders")

    def test_bigquery_names_a_project_a_dataset_and_a_table(self):
        source = read(
            'let Source = GoogleBigQuery.Database([BillingProject="p"]),\n'
            ' p = Source{[Name="proj"]}[Data],\n d = p{[Name="marts",Kind="Schema"]}[Data],\n'
            ' t = d{[Name="orders",Kind="Table"]}[Data]\nin t'
        )
        assert source.reads[0].parts == ("proj", "marts", "orders")
        assert source.reads[0].line == 13

    def test_sql_server_names_its_database_then_a_schema_and_an_item(self):
        source = read(
            'let S = Sql.Database("srv", "Shop"), T = S{[Schema="dbo",Item="Orders"]}[Data] in T'
        )
        assert source.reads[0].parts == ("Shop", "dbo", "Orders")
        source = read(
            'let S = Sql.Database("srv", "Shop", [HierarchicalNavigation=true]),\n'
            ' d = S{[Name="dbo",Kind="Schema"]}[Data],\n'
            ' t = d{[Name="Orders",Kind="Table"]}[Data] in t'
        )
        assert source.reads[0].parts == ("Shop", "dbo", "Orders")
        # Sql.Databases names no database: the navigation does
        source = read(
            'let S = Sql.Databases("srv"), d = S{[Name="Shop"]}[Data],\n'
            ' t = d{[Schema="dbo",Item="Orders"]}[Data] in t'
        )
        assert source.reads[0].parts == ("Shop", "dbo", "Orders")
        # An item alone, as a partial name
        source = read(
            'let S = Sql.Databases("srv"), t = S{[Item="Orders",Kind="Table"]}[Data] in t'
        )
        assert source.reads[0].parts == (None, None, "Orders")

    def test_navigation_that_stops_before_a_table(self):
        unknown = only_unknown(read(f'let S = {SNOWFLAKE}, d = S{{[Name="SHOP_DB"]}}[Data] in d'))
        assert unknown.category is NOT_LITERAL
        assert "stops at the level 'SHOP_DB', before a table" in unknown.reason
        unknown = only_unknown(
            read(f'let S = {SNOWFLAKE}, d = S{{[Name="SHOP_DB",Kind="Database"]}}[Data] in d')
        )
        assert "stops at the database 'SHOP_DB'" in unknown.reason
        assert "names no table" in only_unknown(read(SNOWFLAKE)).reason
        assert (
            "does not take its [Data]"
            in only_unknown(read(f'let S = {SNOWFLAKE}, d = S{{[Name="A"]}} in d')).reason
        )

    @pytest.mark.parametrize(
        ("selector", "reason"),
        [
            ("{0}", "picks a row by its position"),
            ('{[Id="x"]}', "selects by Id"),
            ("{[]}", "selects by nothing"),
            ('{[Name=Text.Upper("a")]}', "Text.Upper"),
        ],
    )
    def test_navigation_the_reader_cannot_follow(self, selector, reason):
        unknown = only_unknown(read(f"let S = {SNOWFLAKE}, d = S{selector}[Data] in d"))
        assert unknown.category is NOT_LITERAL and reason in unknown.reason
        assert unknown.file == "p.tmdl" and unknown.line == 10

    def test_sql_database_needs_a_database(self):
        assert "names no database" in only_unknown(read('Sql.Database("srv")')).reason
        unknown = only_unknown(read('Sql.Database("srv", Text.From(1))'))
        assert "Text.From" in unknown.reason


class TestNativeQueries:
    def test_value_native_query_runs_on_a_database(self):
        source = read(
            f'let S = Value.NativeQuery({SNOWFLAKE}{{[Name="SHOP_DB"]}}[Data], '
            '"select id from marts.orders", null, [EnableFolding=true]) in S'
        )
        [found] = source.reads
        assert found.how == "sql" and found.dialect == "snowflake"
        assert found.sql == "select id from marts.orders"
        assert found.database == "SHOP_DB" and found.schema is None
        source = read(
            f'let S = {SNOWFLAKE}, d = S{{[Name="SHOP_DB"]}}[Data],\n'
            ' s = d{[Name="MARTS"]}[Data],\n'
            ' q = Value.NativeQuery(s, "select 1") in q'
        )
        assert (source.reads[0].database, source.reads[0].schema) == ("SHOP_DB", "MARTS")
        source = read('Value.NativeQuery(Sql.Database("s", "Shop"), "select 1")')
        assert source.reads[0].database == "Shop" and source.reads[0].dialect == "tsql"

    def test_sql_database_query_option(self):
        source = read('Sql.Database("srv", "Shop", [Query="SELECT * FROM dbo.Orders"])')
        assert source.reads[0].sql == "SELECT * FROM dbo.Orders"
        assert source.reads[0].database == "Shop"

    def test_sql_built_from_a_literal_parameter_is_heuristic(self):
        source = read(
            'Value.NativeQuery(Sql.Database("s", "Shop"), "select * from t where c = \'" & Country '
            '& "\'")',
            shared={"Country": '"FR" meta [IsParameterQuery=true, Type="Text"]'},
        )
        assert source.reads[0].heuristic and source.reads[0].sql == "select * from t where c = 'FR'"

    def test_native_queries_the_reader_cannot_follow(self):
        assert (
            "has no query" in only_unknown(read('Value.NativeQuery(Sql.Database("s", "d"))')).reason
        )
        unknown = only_unknown(read('Value.NativeQuery(PostgreSQL.Database("s", "d"), "select 1")'))
        assert "PostgreSQL.Database, a connector the reader does not read" in unknown.reason
        assert "runs on something" in only_unknown(read('Value.NativeQuery(1, "select 1")')).reason
        assert read('Value.NativeQuery(Csv.Document("x"), "select 1")').not_dbt
        unknown = only_unknown(read('Value.NativeQuery(Sql.Database("s", "d"), Text.From(1))'))
        assert "Text.From" in unknown.reason
        unknown = only_unknown(read('Sql.Database("s", "d", [Query=Text.From(1)])'))
        assert "Text.From" in unknown.reason


class TestParameters:
    def test_a_literal_parameter_is_filled_in_as_heuristic(self):
        source = read(
            "let S = Sql.Database(Server, Database),\n"
            ' T = S{[Schema="dbo",Item="Targets"]}[Data] in T',
            shared={
                "Server": '"srv" meta [IsParameterQuery=true, Type="Text"]',
                "Database": '"Planning" meta [IsParameterQuery=true, Type="Text"]',
            },
        )
        assert source.reads[0].parts == ("Planning", "dbo", "Targets") and source.reads[0].heuristic

    def test_a_name_joined_from_a_parameter(self):
        source = read(
            steps().replace('"FCT_ORDERS"', '"FCT_" & Suffix'),
            shared={"Suffix": '"ORDERS" meta [IsParameterQuery=true]'},
        )
        assert source.reads[0].parts[-1] == "FCT_ORDERS" and source.reads[0].heuristic

    def test_a_parameter_with_no_literal_text(self):
        unknown = only_unknown(
            read(
                'Sql.Database("s", Database)',
                shared={"Database": "List.First({}) meta [IsParameterQuery=true]"},
            )
        )
        assert "the parameter Database has no literal text value" in unknown.reason
        unknown = only_unknown(
            read('Sql.Database("s", Database)', shared={"Database": "1 meta [IsParameterQuery=1]"})
        )
        assert "the database is not literal text" in unknown.reason

    def test_a_name_built_at_run_time(self):
        unknown = only_unknown(read(steps().replace('"FCT_ORDERS"', '"FCT_" & Text.From(1)')))
        assert unknown.category is NOT_LITERAL and "Text.From" in unknown.reason
        unknown = only_unknown(read(steps().replace('"FCT_ORDERS"', '"FCT_" & 1')))
        assert "is not literal text" in unknown.reason
        unknown = only_unknown(read(steps().replace('"FCT_ORDERS"', 'if a then "A" else "B"')))
        assert "chosen by if" in unknown.reason


class TestColumns:
    def test_renames_select_remove_and_retype(self):
        source = read(
            steps(
                ',\n    R = Table.RenameColumns(Orders, {{"ORDER_ID", "Order ID"},\n'
                '        {"AMOUNT", "Amount"}}),\n'
                '    S = Table.SelectColumns(R, {"Order ID", "Amount"}),\n'
                '    T = Table.TransformColumnTypes(S, {{"Amount", Currency.Type}}),\n'
                '    U = Table.RenameColumns(T, {"Amount", "Total"}),\n'
                "    V = Table.SelectRows(U, each [Total] > 0)",
                "V",
            )
        )
        assert source.lookup("Order ID") == ((0, "ORDER_ID"),)
        assert source.lookup("total") == ((0, "AMOUNT"),)
        assert source.lookup("STATUS") == ((0, "STATUS"),)

    def test_swapped_names(self):
        source = read(
            steps(',\n    R = Table.RenameColumns(Orders, {{"A", "B"}, {"B", "A"}})', "R")
        )
        assert source.lookup("A") == ((0, "B"),) and source.lookup("B") == ((0, "A"),)

    @pytest.mark.parametrize(
        "names",
        [
            "Text.Lower",
            "Text.Upper",
            "Text.Proper",
            "each Text.Lower(_)",
            'each Text.Upper(_, "en-US")',
        ],
    )
    def test_names_that_change_only_their_case(self, names):
        """Columns are matched in any case, so each keeps its source (LP-1mi)."""
        source = read(
            steps(
                ',\n    R = Table.RenameColumns(Orders, {"ORDER_ID", "Order ID"}),\n'
                f"    L = Table.TransformColumnNames(R, {names})",
                "L",
            )
        )
        assert source.lookup("order id") == ((0, "ORDER_ID"),)
        assert source.lookup("STATUS") == ((0, "STATUS"),)

    @pytest.mark.parametrize(
        "names",
        [
            "Text.Trim",
            'each Text.Replace(_, "_", " ")',
            "each Text.Lower(Text.Trim(_))",
            "each Text.Lower(x)",
            "Names",
            "",
        ],
    )
    def test_names_changed_otherwise_are_not_known(self, names):
        argument = f", {names}" if names else ""
        source = read(steps(f",\n    L = Table.TransformColumnNames(Orders{argument})", "L"))
        found = source.lookup("STATUS")
        assert isinstance(found, Unknown)
        assert "Table.TransformColumnNames, at line 15" in found.reason
        assert source.reads  # the table is still read

    def test_a_rename_list_that_is_not_literal(self):
        source = read(steps(",\n    R = Table.RenameColumns(Orders, Names)", "R"))
        found = source.lookup("ORDER_ID")
        assert isinstance(found, Unknown) and "Table.RenameColumns, at line 15" in found.reason
        assert source.reads  # the table is still read

    def test_added_duplicated_and_grouped_columns(self):
        source = read(
            steps(
                ',\n    A = Table.AddColumn(Orders, "Year", each Date.Year([ORDER_DATE])),\n'
                '    D = Table.DuplicateColumn(A, "AMOUNT", "Amount Copy"),\n'
                '    I = Table.AddIndexColumn(D, "Index", 1, 1)',
                "I",
            )
        )
        assert source.lookup("Year") == ((0, "ORDER_DATE"),)  # LP-8xgs
        assert isinstance(source.lookup("Index"), Unknown)
        assert source.lookup("Amount Copy") == ((0, "AMOUNT"),)
        assert source.lookup("STATUS") == ((0, "STATUS"),)
        grouped = read(
            steps(
                ',\n    G = Table.Group(Orders, {"STATUS"}, {{"Total", each List.Sum([AMOUNT])}})',
                "G",
            )
        )
        assert grouped.lookup("STATUS") == ((0, "STATUS"),)
        assert isinstance(grouped.lookup("Total"), Unknown)
        assert isinstance(grouped.lookup("AMOUNT"), Unknown)
        for step in (
            "Table.AddColumn(Orders, Name, each 1)",
            "Table.Group(Orders, Keys, {})",
            'Table.DuplicateColumn(Orders, Name, "B")',
        ):
            found = read(steps(f",\n    X = {step}", "X")).lookup("B")
            assert isinstance(found, Unknown) or found == ()

    def test_a_merge_then_an_expand(self):
        customers = (
            f'let S = {SNOWFLAKE}, d = S{{[Name="SHOP_DB"]}}[Data],\n'
            ' s = d{[Name="MARTS"]}[Data],\n'
            ' c = s{[Name="DIM_CUSTOMERS",Kind="Table"]}[Data],\n'
            ' r = Table.RenameColumns(c, {"CUSTOMER_NAME", "Name"}) in r'
        )
        source = read(
            steps(
                ',\n    J = Table.NestedJoin(Orders, {"CUSTOMER_ID"}, Customers, {"CUSTOMER_ID"}, '
                '"Customer", JoinKind.LeftOuter),\n'
                '    E = Table.ExpandTableColumn(J, "Customer", {"Name", "REGION"}, '
                '{"Customer Name", "Region"})',
                "E",
            ),
            queries={"Customers": customers},
        )
        assert [r.parts[-1] for r in source.reads] == ["FCT_ORDERS", "DIM_CUSTOMERS"]
        assert source.lookup("Customer Name") == ((1, "CUSTOMER_NAME"),)
        assert source.lookup("Region") == ((1, "REGION"),)
        assert source.lookup("ORDER_ID") == ((0, "ORDER_ID"),)
        assert isinstance(source.lookup("Customer"), Unknown)
        # Expanding a record column, or a list of names that is not literal, gives no sources
        for step in (
            'Table.ExpandRecordColumn(J, "Customer", {"Name"}, {"Customer Name"})',
            'Table.ExpandTableColumn(J, "Customer", Names)',
            'Table.ExpandTableColumn(J, "Customer", {"A"}, {"B", "C"})',
        ):
            found = read(
                steps(
                    ',\n    J = Table.NestedJoin(Orders, {"K"}, Customers, {"K"}, "Customer"),\n'
                    f"    E = {step}",
                    "E",
                ),
                queries={"Customers": customers},
            )
            assert isinstance(found.lookup("Customer Name"), Unknown)

    def test_a_merge_with_data_written_in_the_query(self):
        """The columns it gives read no dbt column (LP-1mi): Boaxes's tile grid."""
        source = read(
            steps(
                ",\n    Tiles = #table(type table [state = text, tile_x = Int64.Type], "
                '{{"AK", 0}, {"ME", 11}}),\n'
                '    J = Table.NestedJoin(Orders, {"STATE"}, Tiles, {"state"}, "tile"),\n'
                '    E = Table.ExpandTableColumn(J, "tile", {"tile_x"}, {"Tile X"})',
                "E",
            )
        )
        assert [r.parts[-1] for r in source.reads] == ["FCT_ORDERS"]
        assert source.lookup("Tile X") == ()
        assert source.lookup("STATE") == ((0, "STATE"),)
        assert isinstance(source.lookup("tile"), Unknown)

    def test_a_join_with_what_cannot_be_read(self):
        source = read(
            steps(',\n    J = Table.NestedJoin(Orders, {"K"}, Other, {"K"}, "X")', "J"),
            shared={"Other": 'PostgreSQL.Database("h", "d")'},
        )
        assert len(source.reads) == 1 and source.unknowns
        assert "PostgreSQL.Database" in source.unknowns[0].reason
        source = read(
            steps(',\n    J = Table.NestedJoin(Orders, {"K"}, Other, {"K"}, Name)', "J"),
            shared={"Other": '#table({"K"}, {})'},
        )
        assert isinstance(source.lookup("K"), Unknown) and len(source.reads) == 1
        source = read(steps(',\n    J = Table.Join(Orders, {"K"}, Orders, {"K"})', "J"))
        assert len(source.reads) == 2 and isinstance(source.lookup("K"), Unknown)

    def test_a_files_data_joined_to_a_dbt_table(self):
        """eric-data-ai's AsinProduct (LP-9r9): a table built from files, merged with a query that
        reads a dbt table. What the join reads, the table reads; the file's columns are no dbt
        table's, but for its key, whose values a right outer join keeps to the other's keys; and
        those it expands from the other table are that table's."""
        files = (
            'Table.PromoteHeaders(Excel.Workbook(File.Contents("D:\\a.xlsx")){[Item="US"]}[Data])'
        )
        text = (
            f"let\n    Source = {files},\n"
            '    D = Table.Distinct(Source, {"ASIN"}),\n'
            '    M = Table.NestedJoin(D, {"ASIN"}, Mapping, {"ASIN"}, "Mapping", '
            "JoinKind.LeftOuter),\n"
            '    J = Table.NestedJoin(M, {"ASIN"}, Orders, {"ORDER_ID"}, "Orders", '
            "JoinKind.RightOuter),\n"
            '    E = Table.ExpandTableColumn(J, "Orders", {"AMOUNT"}, {"Amount"}),\n'
            '    R = Table.RemoveColumns(E, {"Orders"})\nin\n    R'
        )
        source = read(
            text, shared={"Mapping": 'Excel.Workbook("m.xlsx")'}, queries={"Orders": steps()}
        )
        assert [r.parts[-1] for r in source.reads] == ["FCT_ORDERS"] and not source.not_dbt
        assert source.lookup("ASIN") == ((0, "ORDER_ID"),) and source.lookup("Mapping") == ()
        assert source.lookup("Amount") == ((0, "AMOUNT"),)
        assert source.unknowns == []

    @pytest.mark.parametrize(
        ("kind", "keyed"),
        [
            (", JoinKind.Inner", True),
            (", 0", True),
            (", JoinKind.RightOuter", True),
            (", 2", True),
            (", JoinKind.LeftOuter", False),
            (", JoinKind.FullOuter", False),
            (", JoinKind.LeftAnti", False),
            ("", False),  # LeftOuter, by default
        ],
    )
    def test_which_joins_keep_the_files_keys_to_the_dbt_tables(self, kind, keyed):
        text = (
            'let\n    S = Csv.Document(File.Contents("a.csv")),\n'
            f'    J = Table.NestedJoin(S, "K", Orders, "ORDER_ID", "O"{kind})\nin\n    J'
        )
        source = read(text, queries={"Orders": steps()})
        assert source.lookup("K") == (((0, "ORDER_ID"),) if keyed else ())
        assert source.lookup("OTHER") == ()

    def test_a_files_data_joined_to_what_cannot_be_read_or_to_more_files(self):
        files = 'Csv.Document(File.Contents("a.csv"))'
        joined = f'let S = {files},\n J = Table.NestedJoin(S, {{"K"}}, Other, {{"K"}}, "X") in J'
        found = read(joined, shared={"Other": 'PostgreSQL.Database("h", "d")'})
        assert "PostgreSQL.Database" in only_unknown(found).reason
        # Data of its own on both sides reads nothing of dbt's, as before
        assert read(joined, shared={"Other": 'Excel.Workbook("b.xlsx")'}).not_dbt
        assert read(f"let S = {files},\n J = Table.NestedJoin(S) in J").not_dbt
        both = f'let S = {files},\n J = Table.Join(S, {{"K"}}, Orders, {{"ORDER_ID"}}) in J'
        found = read(both, queries={"Orders": steps()})
        assert [r.parts[-1] for r in found.reads] == ["FCT_ORDERS"]
        assert isinstance(found.lookup("K"), Unknown)

    def test_appended_tables(self):
        source = read(steps(',\n    C = Table.Combine({Orders, Orders, Csv.Document("x")})', "C"))
        assert len(source.reads) == 2 and isinstance(source.lookup("ORDER_ID"), Unknown)
        source = read(steps(",\n    C = Orders & Orders", "C"))
        assert len(source.reads) == 2
        source = read(steps(',\n    C = Orders & PostgreSQL.Database("h", "d")', "C"))
        assert source.unknowns
        assert read('Table.Combine({Csv.Document("a"), Excel.Workbook("b")})').not_dbt
        assert only_unknown(read('Table.Combine({PostgreSQL.Database("h", "d")})'))
        assert only_unknown(read("Table.Combine(Steps)"))

    def test_a_step_the_reader_does_not_follow_column_by_column(self):
        source = read(steps(',\n    P = Table.Pivot(Orders, {"A"}, "K", "V")', "P"))
        found = source.lookup("ORDER_ID")
        assert isinstance(found, Unknown) and "Table.Pivot, at line 15" in found.reason
        assert len(source.reads) == 1
        assert "has no table" in only_unknown(read("Table.Pivot()")).reason
        assert "Text.From" in only_unknown(read("Table.SelectRows(Text.From(1), each true)")).reason


class TestOtherSources:
    @pytest.mark.parametrize(
        "text",
        [
            'Csv.Document(Web.Contents("https://x"), [Delimiter=","])',
            'Excel.Workbook(File.Contents("C:\\b.xlsx")){[Item="Sheet1"]}[Data]',
            '#table({"A"}, {{1}})',
            'Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("x"))))',
            'SharePoint.Files("https://x")',
            "let L = List.Dates(#date(2020,1,1), 3, #duration(1,0,0,0)), "
            "T = Table.FromList(L, Splitter.SplitByNothing()) in T",
        ],
    )
    def test_files_the_web_and_data_in_the_query_read_nothing_from_dbt(self, text):
        source = read(text)
        assert source.not_dbt and not source.reads and not source.unknowns

    @pytest.mark.parametrize(
        ("text", "what"),
        [
            ('PowerPlatform.Dataflows(null){[Id="Workspaces"]}[Data]', "a dataflow"),
            ("PowerBI.Dataflows(null)", "a dataflow"),
            (
                'AnalysisServices.Database("powerbi://api.powerbi.com/v1.0/myorg/W", "M")',
                "another model",
            ),
        ],
    )
    def test_the_power_bi_service(self, text, what):
        unknown = only_unknown(read(text))
        assert (
            unknown.category is SERVICE
            and f"it reads {what} in the Power BI service" in unknown.reason
        )

    def test_other_connectors_and_functions(self):
        unknown = only_unknown(read('AmazonRedshift.Database("h", "d")'))
        assert "AmazonRedshift.Database, a connector the reader does not read" in unknown.reason
        assert "Snowflake.Databases, Databricks.Catalogs" in unknown.reason
        unknown = only_unknown(read('Exotic.Source("x")'))
        assert unknown.reason == "the step calls Exotic.Source, which the reader does not follow"
        unknown = only_unknown(read("Source{0}[Data](1)"))
        assert "cannot name" in unknown.reason
        unknown = only_unknown(read('fnOrders("x")', shared={"fnOrders": "(n) => n"}))
        assert "fnOrders, a function of the model's own M" in unknown.reason
        unknown = only_unknown(read("let f = (n) => n, t = f(1) in t"))
        assert "a function of the model's own M" in unknown.reason
        assert "a function of the model's own M" in only_unknown(read("(x) => x")).reason
        assert "not a table" in only_unknown(read('"text"')).reason
        assert "try" in only_unknown(read("try Orders otherwise null")).reason


class TestNames:
    def test_shared_queries_and_other_tables_queries_are_followed(self):
        staging = steps()
        source = read('let S = #"Staging Orders" in S', shared={"Staging Orders": staging})
        assert source.reads[0].parts == ("SHOP_DB", "MARTS", "FCT_ORDERS")
        assert source.reads[0].file == "e.tmdl" and source.reads[0].line == 5
        source = read("let S = Orders in S", queries={"Orders": staging})
        assert source.reads[0].file == "t.tmdl"
        # Followed once each, however often they are named
        source = read("let a = Orders, b = Orders in a & b", queries={"Orders": staging})
        assert len(source.reads) == 2

    def test_names_that_are_nothing(self):
        unknown = only_unknown(read("let S = Nowhere in S"))
        assert unknown.reason == "Nowhere is not a step, a parameter or a query of the model"
        assert unknown.line == 10

    def test_cycles(self):
        assert "refers to itself" in only_unknown(read("let a = b, b = a in a")).reason
        assert (
            "the expression A refers to itself"
            in only_unknown(read("A", shared={"A": "B", "B": "A"})).reason
        )
        assert (
            "the query Orders refers to itself"
            in only_unknown(read("Orders", queries={"Orders": "Orders"})).reason
        )

    def test_m_that_cannot_be_read(self):
        unknown = only_unknown(read("let\n a = (\nin a"))
        assert unknown.category is NOT_LITERAL and unknown.reason.startswith("the M cannot be read")
        assert unknown.line == 11
        unknown = only_unknown(read("Shared", shared={"Shared": "let"}))
        assert unknown.file == "e.tmdl"
        assert only_unknown(read("Orders", queries={"Orders": "("})).file == "t.tmdl"

    def test_the_caps(self, monkeypatch):
        monkeypatch.setattr(m_sources, "MAX_TOTAL", 10)
        unknown = only_unknown(read(steps()))
        assert unknown.category is UnknownCategory.LIMIT
        monkeypatch.setattr(m_sources, "MAX_TOTAL", 32 * 2**20)
        monkeypatch.setattr(m_sources, "MAX_NESTING", 3)
        unknown = only_unknown(
            read("Table.SelectRows(Table.SelectRows(Table.SelectRows(x, 1), 1), 1)")
        )
        assert unknown.category is UnknownCategory.LIMIT


class TestEntities:
    def test_an_entity_of_another_model_is_a_service_object(self):
        interpreter = Interpreter(_model({"AS": 'AnalysisServices.Database("powerbi://x", "M")'}))
        assert interpreter.entity("AS", "t.tmdl", 3).category is SERVICE

    def test_an_entity_of_a_lake(self):
        interpreter = Interpreter(_model({"Lake": 'Sql.Database("x.fabric.microsoft.com", "g")'}))
        unknown = interpreter.entity("Lake", "t.tmdl", 3)
        assert unknown.category is NOT_LITERAL and "Direct Lake" in unknown.reason
        assert unknown.line == 3
        assert Interpreter(_model({})).entity("", "t.tmdl", 1).category is NOT_LITERAL


def _model(shared: dict[str, str]) -> Model:
    model = Model("Shop", "Shop.SemanticModel", "tmdl", "m.tmdl")
    for name, value in shared.items():
        model.shared[name.lower()] = Shared(name, "e.tmdl", Expression(value, 1))
    return model


class TestAColumnAddedFromTheRowsFields:
    """A column ``Table.AddColumn`` adds reads the columns its ``each`` names, when it is made of
    them and values (LP-8xgs)."""

    def added(self, each: str, before: str = "", table: str = "Orders") -> object:
        more = f'{before},\n    X = Table.AddColumn({table}, "New", {each}, type number)'
        return read(steps(more, "X")).lookup("New")

    @pytest.mark.parametrize(
        ("each", "columns"),
        [
            (
                "each [AMOUNT] + (if [DISCOUNT] = null then 0 else [DISCOUNT])",
                ["AMOUNT", "DISCOUNT"],
            ),
            ("each Date.StartOfMonth([ORDER_DATE])", ["ORDER_DATE"]),
            ('each "Q" & Text.From([quarter])', ["quarter"]),
            ('each if [is_member] then "Member" else "Not a Member"', ["is_member"]),
            ("each try Number.From([A]) otherwise -1", ["A"]),
            ('each Text.Combine({[A], [B]}, ";")', ["A", "B"]),
            ("each Number.Round([A], 2, RoundingMode.Up)", ["A"]),
            ("each not [A] and [B]? = true", ["A", "B"]),
            ("each [A] as number", ["A"]),
            ("each [A] + [a]", ["A"]),  # a column's name in any case, once
            ("each 1", []),
            ("each {1..3}", []),
            ('each error "no"', []),
        ],
    )
    def test_the_columns_it_names(self, each, columns):
        assert self.added(each) == tuple((0, column) for column in columns)

    def test_through_a_renamed_or_an_added_column(self):
        renamed = self.added(
            "each [Amt] * 2",
            ',\n    R = Table.RenameColumns(Orders, {{"AMOUNT", "Amt"}})',
            "R",
        )
        assert renamed == ((0, "AMOUNT"),)
        net = ',\n    N = Table.AddColumn(Orders, "Net", each [AMOUNT] - [DISCOUNT])'
        assert self.added("each [Net] / 2", net, "N") == ((0, "AMOUNT"), (0, "DISCOUNT"))

    @pytest.mark.parametrize(
        "each",
        [
            "each _",  # the row whole
            'each Record.Field(_, "A")',
            "each fxMatch([A])",  # a function of the model's own M
            "each Table.RowCount(Orders)",
            "each Excel.Workbook([Content])",
            "each [A] + Db",  # another step
            "each List.Transform({[A]}, each _ + 1)",
            "(row) => row[A]",
            "each [Rec][A]",
            "each [a = [A]]",
            "each Value.Type([A])",
            "each Orders{0}[A]",
            "each let x = [A] in x",
            "Number.From",
        ],
    )
    def test_what_else_it_may_read_is_not_known(self, each):
        found = self.added(each)
        assert isinstance(found, Unknown) and "Table.AddColumn" in found.reason

    def test_a_library_name_the_model_defines_is_its_own(self):
        own = ',\n    #"Text.From" = (x) => x'
        assert isinstance(self.added("each Text.From([A])", own), Unknown)

    def test_a_column_whose_source_is_not_known(self):
        pivot = ',\n    P = Table.Pivot(Orders, {"a"}, "k", "v")'
        found = self.added("each [A] + 1", pivot, "P")
        assert isinstance(found, Unknown) and "Table.Pivot" in found.reason
