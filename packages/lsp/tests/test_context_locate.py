"""Tasks 2.2 and 2.3 units: positions in YAML, the graph context and on-demand columns."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.graph.model import LineageState, Node, NodeKind
from lineagepilot_core.indexer import index_project

from lineagepilot_lsp.context import GraphContext, OnDemandColumns, clip
from lineagepilot_lsp.locate import Locator, entry_key, location_json, yaml_entries
from lineagepilot_lsp.project import read_project

J = "model.pilot_shop"

# YAML positions


def test_yaml_entries():
    text = """\
version: 2
models:
  - name: orders
    columns:
      - name: Order_ID
      - name: [not, a, name]
      - description: no name
sources:
  - name: ecom
    tables:
      - name: raw_orders
        columns:
          - name: id
exposures:
  - name: dashboard
"""
    entries = yaml_entries(text)
    orders = entries.get("models", "orders")
    assert (orders.start_line, orders.start_character, orders.end_character) == (2, 10, 16)
    assert entries.get("models", "orders", "columns", "order_id").start_line == 4
    assert entries.get("sources", "ecom", "tables", "raw_orders").start_line == 10
    assert entries.get("sources", "ecom", "tables", "raw_orders", "columns", "id").start_line == 12
    assert entries.get("exposures", "dashboard").start_line == 14
    assert len(entries.spans) == 5


@pytest.mark.parametrize(
    "text",
    [
        "- a list",
        "models: {not: a list}",
        "models: [unclosed",
        "",
        "x" * 2_000_001,
        "seeds:\n  - just a string\n",
    ],
)
def test_yaml_without_entries(text):
    assert yaml_entries(text).spans == {}


def test_entry_keys():
    source = Node("source.pkg.ecom.raw", NodeKind.SOURCE, "raw", package="pkg")
    assert entry_key(source) == ("sources", "ecom", "tables", "raw")
    odd = Node("source.other.ecom.raw", NodeKind.SOURCE, "raw", package="pkg")
    assert entry_key(odd) is None
    assert entry_key(Node("relation:db.s.t", NodeKind.RELATION, "t")) is None
    assert entry_key(Node("seed.pkg.s", NodeKind.SEED, "s")) == ("seeds", "s")


# The graph context


@pytest.fixture
def model_graph(workspace):
    """The fixture's model-level graph, with target/compiled written as dbt compile does."""
    manifest = json.loads((workspace / "target" / "manifest.json").read_text())
    for node in manifest["nodes"].values():
        if node.get("compiled_path") and node.get("compiled_code"):
            path = workspace / node["compiled_path"]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(node["compiled_code"])
    graph = index_project(workspace, column_lineage=False).graph
    return graph, read_project(workspace)


def test_on_demand_columns_match_the_indexer(model_graph, workspace):
    graph, project = model_graph
    ctx = GraphContext(graph, project, columns_computing=lambda: True)
    found = ctx.impact([f"{J}.stg_orders#order_total"])
    full = index_project(workspace).graph
    expected = impact(full, [f"{J}.stg_orders#order_total"])
    assert {n: h.columns for n, h in found.nodes.items()} == {
        n: h.columns for n, h in expected.nodes.items()
    }
    assert ctx.on_demand.computed >= 2
    assert graph.column_lineage[f"{J}.orders"].state is LineageState.RESOLVED


def test_on_demand_stops_at_its_budget(model_graph):
    graph, project = model_graph
    ctx = GraphContext(graph, project, columns_computing=lambda: True)
    ctx.on_demand.budget_s = 0
    found = ctx.impact([f"{J}.stg_orders#order_total"])
    assert ctx.on_demand.computed == 0
    orders = found.nodes[f"{J}.orders"]
    assert orders.granularity.value == "model" and orders.confidence.value == "inferred"


def test_on_demand_needs_a_compiled_file_inside_the_project(model_graph, workspace):
    graph, project = model_graph
    on_demand = OnDemandColumns(graph, project)
    on_demand.start_request()
    graph.nodes[f"{J}.orders"].compiled_path = "../../../etc/passwd"
    assert on_demand.status(f"{J}.orders") is None
    (workspace / graph.nodes[f"{J}.customers"].compiled_path).unlink()
    assert on_demand.status(f"{J}.customers") is None
    graph.nodes[f"{J}.locations"].compiled_path = None
    assert on_demand.status(f"{J}.locations") is None
    assert on_demand.status("seed.pilot_shop.raw_orders") is None  # no SQL
    assert on_demand.computed == 0
    # Remembered: the next request does not try again
    assert f"{J}.orders" in on_demand._unavailable


def test_on_demand_follows_no_link_to_another_machine(model_graph, workspace, monkeypatch):
    """LP-j5h: a compiled path is placed in the project without the system resolving it."""
    import os

    graph, project = model_graph
    try:
        os.symlink("//evil-host/share", workspace / "target" / "share")
    except OSError:
        pytest.skip("symlinks are not allowed here")
    graph.nodes[f"{J}.orders"].compiled_path = "target/share/orders.sql"
    seen: list[str] = []

    def traced(real):
        def call(path, *args, **kwargs):
            seen.append(os.fspath(path))
            return real(path, *args, **kwargs)

        return call

    for module, name in ((os, "lstat"), (os, "stat"), (os, "open"), (os.path, "realpath")):
        monkeypatch.setattr(module, name, traced(getattr(module, name)))
    on_demand = OnDemandColumns(graph, project)
    on_demand.start_request()
    assert on_demand.status(f"{J}.orders") is None
    assert [p for p in seen if "evil-host" in p] == []


def test_a_slow_trace_costs_a_request_its_budget_and_no_more(model_graph, monkeypatch):
    """Audit LP-SEC-05: sqlglot runs off the event loop, one model at a time."""
    import threading
    import time

    from lineagepilot_lsp import context

    graph, project = model_graph
    release = threading.Event()
    real_trace = context.trace

    def slow_trace(*args):
        release.wait(10)
        return real_trace(*args)

    monkeypatch.setattr(context, "trace", slow_trace)
    on_demand = OnDemandColumns(graph, project, budget_s=0.1)
    on_demand.start_request()
    started = time.perf_counter()
    assert on_demand.status(f"{J}.orders") is None
    assert time.perf_counter() - started < 1
    # Still tracing orders: nothing else is started meanwhile
    on_demand.start_request()
    assert on_demand.status(f"{J}.customers") is None
    release.set()
    for _ in range(100):
        if f"{J}.orders" in on_demand._late:
            break
        time.sleep(0.05)
    # The next request that asks gets the late result, with no budget left
    on_demand._deadline = 0.0
    assert on_demand.status(f"{J}.orders").state is LineageState.RESOLVED
    assert on_demand.computed == 1


def test_a_trace_that_fails_is_not_tried_again(model_graph, monkeypatch):
    from lineagepilot_lsp import context

    graph, project = model_graph

    def broken(*args):
        raise RecursionError

    monkeypatch.setattr(context, "trace", broken)
    on_demand = OnDemandColumns(graph, project)
    on_demand.start_request()
    assert on_demand.status(f"{J}.orders") is None
    assert f"{J}.orders" in on_demand._unavailable


def test_without_computing_columns_impact_uses_the_graph(model_graph):
    graph, project = model_graph
    ctx = GraphContext(graph, project)
    found = ctx.impact([f"{J}.stg_orders#order_total"])
    assert ctx.on_demand.computed == 0
    assert found.nodes[f"{J}.orders"].granularity.value == "model"


def test_downstream_counts_are_cached(model_graph):
    graph, project = model_graph
    ctx = GraphContext(graph, project)
    first = ctx.downstream_counts(f"{J}.stg_orders")
    # orders, order_items, customers, and the semantic layer on two of them, by what each is
    assert first == {
        ("model", None): 3,
        ("semantic_model", None): 2,
        ("metric", None): 4,
        ("saved_query", None): 1,
    }
    assert ctx.downstream_counts(f"{J}.stg_orders") is first


def test_downstream_counts_do_not_list_the_unknowns(model_graph, monkeypatch):
    """A lens shows none, and every unknown from a reader of pipelines would be listed for each
    node of the file (LP-y3w)."""
    graph, project = model_graph

    def listed(*args):
        raise AssertionError("the unknowns were listed")

    # The module, which the package's function of the same name hides
    monkeypatch.setattr(sys.modules[impact.__module__], "_unknowns", listed)
    counts = GraphContext(graph, project).downstream_counts(f"{J}.stg_orders")
    assert counts[("model", None)] == 3
    with pytest.raises(AssertionError, match="listed"):
        GraphContext(graph, project).impact([f"{J}.stg_orders"])


def test_package_files(model_graph, workspace):
    graph, project = model_graph
    node = graph.add_node(
        Node(
            "model.dbt_utils.helper",
            NodeKind.MODEL,
            "helper",
            package="dbt_utils",
            file_path="models/helper.sql",
        )
    )
    path = workspace / "dbt_packages" / "dbt_utils" / "models" / "helper.sql"
    path.parent.mkdir(parents=True)
    path.write_text("select 1")
    ctx = GraphContext(graph, project)
    assert [n.id for n in ctx.nodes_for_file(path)] == [node.id]
    assert ctx.location(node.id) == {"uri": path.as_uri(), "range": None}
    assert ctx.nodes_for_file(workspace / "dbt_packages" / "other" / "models" / "helper.sql") == []


def test_a_column_without_documentation_opens_its_model(model_graph, workspace):
    graph, project = model_graph
    ctx = GraphContext(graph, project)
    # locations.yml holds a semantic model, not the model's properties (no patch_path)
    undocumented = graph.columns_of(f"{J}.locations")[0]
    assert ctx.location(undocumented.id) == {
        "uri": (workspace / "models" / "marts" / "locations.sql").as_uri(),
        "range": None,
    }
    assert ctx.location("model.pilot_shop.nothing") is None


def test_locator_caches_and_forgets(workspace):
    locator = Locator(read_project(workspace))
    path = workspace / "models" / "marts" / "orders.yml"
    first = locator.entries(path)
    assert locator.entries(path) is first
    locator.forget(path)
    assert locator.entries(path) is not first
    assert locator.entries(workspace / "missing.yml").spans == {}


def test_clip():
    assert clip(None) is None and clip("short") == "short"
    assert clip("x" * 10, 5) == "xxxx…"


# Audit LP-SEC-04: paths from the manifest stay inside the project, or for a DAG file the workspace


def test_a_manifest_path_cannot_leave_the_project(tmp_path, workspace):
    import sys

    outside = tmp_path / "secret"
    outside.mkdir()
    (outside / "schema.yml").write_text("models:\n  - name: stolen\n")
    project = read_project(workspace)
    locator = Locator(project, workspace)
    model = Node("model.pilot_shop.x", NodeKind.MODEL, "x", package="pilot_shop")
    escapes = [
        "../secret/schema.yml",
        str(outside / "schema.yml"),
        "//evil-host/share/schema.yml",
    ]
    if sys.platform != "win32":
        os.symlink(outside / "schema.yml", workspace / "models" / "linked.yml")
        escapes.append("models/linked.yml")
    for relative in escapes:
        assert locator.file(model, relative) is None, relative
    package = Node("model.evil.x", NodeKind.MODEL, "x", package="../../secret")
    assert locator.file(package, "schema.yml") is None
    assert locator.file(model, "models/marts/orders.yml") == workspace / "models/marts/orders.yml"


def test_a_dag_file_may_be_outside_the_project_but_not_the_workspace(tmp_path, workspace):
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags" / "d.py").write_text("# a DAG\n")
    task = Node("airflow:d.t", NodeKind.TASK, "t", tool="airflow")
    inside = Locator(read_project(workspace), tmp_path)
    assert inside.file(task, "../dags/d.py") == tmp_path / "dags" / "d.py"
    assert inside.file(task, "../../etc/passwd") is None
    # With no workspace, the project is the boundary
    alone = Locator(read_project(workspace))
    assert alone.file(task, "../dags/d.py") is None
    # A project outside the workspace folder is its own workspace
    elsewhere = Locator(read_project(workspace), tmp_path / "dags")
    assert elsewhere.workspace == read_project(workspace).root


# Task 7.10: one request's locations in a batch, each folder checked once


def test_a_batch_places_files_as_the_full_check_does(tmp_path, workspace):
    import sys

    outside = tmp_path / "secret"
    outside.mkdir()
    (outside / "x.sql").write_text("select 1\n")
    locator = Locator(read_project(workspace), workspace)
    model = Node("model.pilot_shop.x", NodeKind.MODEL, "x", package="pilot_shop")
    cases = [
        "models/marts/orders.sql",
        "models/marts/orders.yml",
        "models/marts/missing.sql",
        "models/marts",
        "../secret/x.sql",
    ]
    links = sys.platform != "win32"
    if links:
        models = workspace / "models"
        os.symlink(outside / "x.sql", models / "out.sql")
        os.symlink(models / "marts" / "orders.sql", models / "in.sql")
        os.symlink(outside, models / "away")
        # A folder under a link, out of the workspace or inside it, is not itself one
        (outside / "deep").mkdir()
        (outside / "deep" / "y.sql").write_text("select 1\n")
        os.symlink(models, models / "marts" / "up")
        cases += ["models/out.sql", "models/in.sql", "models/away/x.sql"]
        cases += ["models/away/deep/y.sql", "models/marts/up/marts/orders.sql"]
    each = {case: locator.file(model, case) for case in cases}
    with locator.batch():
        assert {case: locator.file(model, case) for case in cases} == each
        with locator.batch():  # a request inside another shares its batch
            assert locator.file(model, cases[0]) == each[cases[0]]
    assert each["models/marts/orders.sql"] == workspace / "models" / "marts" / "orders.sql"
    assert each["models/marts/missing.sql"] is None and each["models/marts"] is None
    assert each["../secret/x.sql"] is None
    if links:
        # A link is followed only while it stays in the workspace, in a batch or not
        assert each["models/in.sql"] == workspace / "models" / "in.sql"
        assert each["models/out.sql"] is None and each["models/away/x.sql"] is None
        assert each["models/away/deep/y.sql"] is None
        up = workspace / "models" / "marts" / "up" / "marts" / "orders.sql"
        assert each["models/marts/up/marts/orders.sql"] == up


def test_a_batch_looks_at_each_folder_once_however_deep(workspace, monkeypatch):
    """A folder in a plain folder has only itself to look at, not every folder from the root."""
    from lineagepilot_lsp import locate

    deep = workspace / "models" / "a" / "b" / "c"
    beside = workspace / "models" / "a" / "b" / "d"
    for folder in (deep, beside):
        folder.mkdir(parents=True)
        (folder / "x.sql").write_text("select 1\n")
        (folder / "y.sql").write_text("select 1\n")
    locator = Locator(read_project(workspace), workspace)
    model = Node("model.pilot_shop.x", NodeKind.MODEL, "x", package="pilot_shop")
    looked, full = [], []
    mode, resolve = locate._mode, locate.resolve_inside
    monkeypatch.setattr(locate, "_mode", lambda path: looked.append(path) or mode(path))
    monkeypatch.setattr(
        locate, "resolve_inside", lambda path, root: full.append(path) or resolve(path, root)
    )
    with locator.batch():
        for folder in ("c", "d"):
            for name in ("x", "y"):
                assert locator.file(model, f"models/a/b/{folder}/{name}.sql")
    assert len(looked) == len(set(looked)) == 4 + 5  # the files, then models, a, b, c and d
    assert full == [os.path.realpath(workspace)]


def test_a_batch_writes_a_uri_as_path_does(workspace):
    names = ["plain.sql", "with space.sql", "50%#1?.sql", "café.sql", "a+b&c=d;e.sql", "~x.sql"]
    paths = [workspace / "models" / name for name in names]
    paths += [workspace / "a folder" / "é" / "x.sql", Path(workspace.anchor) / "top.sql"]
    locator = Locator(read_project(workspace), workspace)
    with locator.batch():
        assert [locator.uri(path) for path in paths] == [path.as_uri() for path in paths]
        assert [locator.uri(str(path)) for path in paths] == [path.as_uri() for path in paths]


def test_a_node_s_location_is_its_place_as_the_protocol_writes_it(model_graph):
    """``Locator.location`` writes what ``Locator.node`` finds, in a batch or not."""
    graph, project = model_graph
    ctx = GraphContext(graph, project)
    ranges = 0
    for node in ctx.graph.nodes.values():
        expected = location_json(ctx.locator.node(node))
        assert ctx.location(node.id) == expected, node.id
        with ctx.batch():
            assert ctx.location(node.id) == expected, node.id
        ranges += bool(expected and expected["range"])
    assert ranges  # sources and exposures are placed at their entries


def test_a_batch_checks_each_folder_once_and_forgets_it_after(tmp_path, workspace, monkeypatch):
    import sys

    from lineagepilot_lsp import locate

    calls = {"folders": 0, "full": 0}
    resolve, full = locate.resolve_inside, locate.regular_file_inside

    def counted_resolve(path, root):
        calls["folders"] += 1
        return resolve(path, root)

    def counted_full(path, root):
        calls["full"] += 1
        return full(path, root)

    monkeypatch.setattr(locate, "resolve_inside", counted_resolve)
    monkeypatch.setattr(locate, "regular_file_inside", counted_full)
    locator = Locator(read_project(workspace), workspace)
    model = Node("model.pilot_shop.x", NodeKind.MODEL, "x", package="pilot_shop")
    names = ["orders.sql", "orders.yml", "customers.sql", "orders.sql"]
    with locator.batch():
        found = [locator.file(model, f"models/marts/{name}") for name in names]
    assert all(found) and calls == {"folders": 1, "full": 0}
    for name in names:
        locator.file(model, f"models/marts/{name}")
    assert calls["full"] == len(names)  # outside a batch, every file is checked in full
    if sys.platform == "win32":
        return
    # Nothing is kept after a request: a file that has become a link out is refused
    outside = tmp_path / "secret.sql"
    outside.write_text("select 1\n")
    orders = workspace / "models" / "marts" / "orders.sql"
    orders.unlink()
    os.symlink(outside, orders)
    with locator.batch():
        assert locator.file(model, "models/marts/orders.sql") is None


def test_a_batch_finds_each_file_once_and_keeps_packages_and_dag_files_apart(
    tmp_path, workspace, monkeypatch
):
    """A review places thousands of rows in fewer files (LP-6ny): in a batch, each file is found
    once, however many nodes are in it, and its URI written once. The same path is a different
    file in a package, and a DAG file may be where a dbt file may not."""
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags" / "d.py").write_text("# a DAG\n")
    helper = workspace / "dbt_packages" / "dbt_utils" / "models" / "helper.sql"
    helper.parent.mkdir(parents=True)
    helper.write_text("select 1")
    locator = Locator(read_project(workspace), tmp_path)
    found = []
    find = Locator._file

    def counted(self, package, relative, tool):
        found.append((package, relative, tool))
        return find(self, package, relative, tool)

    monkeypatch.setattr(Locator, "_file", counted)
    models = [Node(f"{J}.m{n}", NodeKind.MODEL, f"m{n}", package="pilot_shop") for n in range(3)]
    package = Node("model.dbt_utils.helper", NodeKind.MODEL, "helper", package="dbt_utils")
    task = Node("airflow:d.t", NodeKind.TASK, "t", tool="airflow")
    orders = workspace / "models" / "marts" / "orders.sql"
    with locator.batch():
        assert [locator.file(m, "models/marts/orders.sql") for m in models] == [orders] * 3
        assert locator.file(package, "models/helper.sql") == helper
        assert locator.file(models[0], "models/helper.sql") is None  # not the project's
        assert locator.file(task, "../dags/d.py") == tmp_path / "dags" / "d.py"
        assert locator.file(models[0], "../dags/d.py") is None  # outside the project
        uris = [locator.uri(orders) for _ in models]
        assert uris == [orders.as_uri()] * 3 and uris[0] is uris[2]
    assert len(found) == 5
    assert locator.uri(orders) == orders.as_uri()  # and outside a batch, as it is
    locator.file(models[0], "models/marts/orders.sql")
    assert len(found) == 6  # nothing is kept after the request


def test_reading_ahead_reads_each_file_that_places_a_node_once(tmp_path, workspace, monkeypatch):
    """Sources, exposures and the semantic layer are placed by their YAML entries (LP-6ny): each
    of their files is read once, a step at a time, and nothing else is read."""
    from lineagepilot_lsp import locate

    read = []
    entries = locate.yaml_entries
    monkeypatch.setattr(locate, "yaml_entries", lambda text: read.append(text) or entries(text))
    (tmp_path / "secret.yml").write_text("exposures:\n  - name: away\n")
    yml = "models/marts/orders.yml"

    def exposure(name, path):
        return Node(f"exposure.pilot_shop.{name}", NodeKind.EXPOSURE, name, file_path=path)

    nodes = [
        exposure("a", yml),
        exposure("b", yml),  # in the same file
        Node(f"{J}.orders", NodeKind.MODEL, "orders", file_path="models/marts/orders.sql"),
        # Placed by its line, and by its file alone: a tool's node with no entry of its own
        Node(
            "airflow:d.t", NodeKind.TASK, "t", tool="airflow", file_path=yml, properties={"line": 3}
        ),
        Node("lightdash:t.x", NodeKind.CONSUMER, "x", tool="lightdash", file_path=yml),
        exposure("c", "../secret.yml"),  # outside the project
    ]
    locator = Locator(read_project(workspace), workspace)
    # A step for each node, and one for each file found and read: the project's and the outsider
    assert sum(1 for _ in locator.read_ahead(nodes)) == len(nodes) + 2
    assert len(read) == 1 and list(locator._yaml) == [os.path.normcase(workspace / yml)]
    assert locator.node(nodes[1])[0] == workspace / yml
    assert len(read) == 1  # a request finds it read


def test_yaml_entries_bound_aliases():
    import time

    def aliased(models: int, columns: int) -> str:
        names = "\n".join(f"      - name: c{i}" for i in range(columns))
        return "x: &m\n  name: m\n  columns:\n" + names + "\nmodels:\n" + "  - *m\n" * models

    # 2,000 uses of a model with 2,000 columns: refused, quickly, rather than walked
    started = time.perf_counter()
    assert yaml_entries(aliased(2000, 2000)).spans == {}
    assert time.perf_counter() - started < 2
    # Within the budget, each aliased node is read once
    entries = yaml_entries(aliased(200, 200))
    assert entries.get("models", "m") is not None
    assert entries.get("models", "m", "columns", "c199") is not None


def test_yaml_entries_survive_hostile_yaml():
    lol = "a: &a [x, x, x, x, x, x, x, x, x]\n" + "".join(
        f"{c}: &{c} [*{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}]\n"
        for p, c in zip("abcdefgh", "bcdefghi", strict=True)
    )
    assert yaml_entries(lol).spans == {}
    assert yaml_entries("models: " + "[" * 5000 + "]" * 5000).spans == {}


def test_downstream_counts_count_an_exposure_and_its_dashboard_once(model_graph):
    """As the review lists them in one row (task 9.8, LP-4fe): one dashboard, not
    '1 Looker consumer · 1 exposure'. An exposure whose dashboard is not downstream counts."""
    from lineagepilot_core.graph.model import Confidence, EdgeKind, Evidence, Origin

    graph, project = model_graph
    evidence = Evidence(Origin.MANIFEST, Confidence.DECLARED)
    url = "https://shop.looker.com/dashboards/shop::sales_overview"
    exposure, dashboard = "exposure.pilot_shop.sales", "looker:dashboard.sales_overview"
    graph.add_node(Node(exposure, NodeKind.EXPOSURE, "sales", properties={"url": url}))
    graph.add_node(
        Node(dashboard, NodeKind.CONSUMER, "sales_overview", tool="looker", subkind="dashboard")
    )
    for model in ("locations", "customers"):
        graph.add_edge(EdgeKind.DEPENDS_ON, f"{J}.{model}", exposure, evidence)
    graph.add_edge(EdgeKind.CONSUMES, dashboard, f"{J}.customers", evidence)
    ctx = GraphContext(graph, project)
    counts = ctx.downstream_counts(f"{J}.stg_orders")
    assert counts[("consumer", "looker")] == 1 and ("exposure", None) not in counts
    # The dashboard is not downstream of stg_locations: the exposure is counted there
    counts = ctx.downstream_counts(f"{J}.stg_locations")
    assert counts[("exposure", None)] == 1 and ("consumer", "looker") not in counts
    # A reader's new scan may change what an exposure names, and the counts follow
    graph.nodes[exposure].properties["url"] = "https://shop.looker.com/dashboards/42"
    ctx.forget_derived()
    counts = ctx.downstream_counts(f"{J}.stg_orders")
    assert counts[("consumer", "looker")] == 1 and counts[("exposure", None)] == 1
