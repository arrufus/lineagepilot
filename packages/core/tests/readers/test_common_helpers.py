"""What every reader's linker and discovery share, from readers/common (LP-m5a).

Each reader had its own copy of these; the readers' own tests still run through them. These pin
what each does, so that a change to one is a change for every reader on purpose.
"""

from __future__ import annotations

from pathlib import Path

from lineagepilot_core.graph.model import (
    Column,
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
)
from lineagepilot_core.readers.common.folders import MAX_PATHS, clean_paths, files_under
from lineagepilot_core.readers.common.records import (
    MAX_NAME,
    answered,
    located,
    subject_of,
    well_formed_unknown,
)
from lineagepilot_core.readers.common.safe_io import Budget
from lineagepilot_core.readers.common.scan_file import objects, strings
from lineagepilot_core.readers.common.summary import (
    TEXT_LIMIT,
    clip,
    links_to_dbt,
    reader_summary_json,
)

UNKNOWN = {"category": "jinja", "reason": "a macro", "file": "views/a.lkml", "line": 3}


def test_a_settings_folders_are_cleaned_each_once_and_capped():
    assert clean_paths(["bi", "./", "bi", "../out", "/abs", 7, "C:/x", "**/dags"]) == [
        "bi",
        ".",
        "**/dags",
    ]
    assert clean_paths(f"f{n}" for n in range(MAX_PATHS + 10)) == [
        f"f{n}" for n in range(MAX_PATHS)
    ]


def test_the_files_under_a_folder_in_order_leaving_out_state_and_hidden_folders(tmp_path):
    for name in ("b.yml", "a.yml", "sub/c.yml", ".pbi/x.json", "target/m.json", "node_modules/p"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text("x")
    found = [
        Path(p).relative_to(tmp_path).as_posix() for p in files_under(str(tmp_path), str(tmp_path))
    ]
    assert found == ["a.yml", "b.yml", "sub/c.yml"]
    single = str(tmp_path / "a.yml")
    assert list(files_under(single, str(tmp_path))) == [single]


def test_the_objects_and_strings_in_a_records_list():
    assert objects([{"a": 1}, "x", None, {"b": 2}]) == [{"a": 1}, {"b": 2}]
    assert strings(["a", 1, None, "b"]) == ["a", "b"]
    assert objects({"a": 1}) == [] and strings("ab") == [] and objects(None) == []


def test_a_record_is_located_by_a_file_and_a_line():
    assert located({"file": "a.yml", "line": 1})
    assert not located({"file": "", "line": 1})
    assert not located({"file": "a" * (MAX_NAME + 1), "line": 1})
    assert not located({"file": "a.yml", "line": True})  # a bool is not a line
    assert not located({"file": "a.yml", "line": "1"})
    assert not located({"line": 1})


def test_an_unknown_has_a_known_category_a_reason_and_a_place():
    assert well_formed_unknown(UNKNOWN)
    assert not well_formed_unknown({**UNKNOWN, "category": "made_up"})
    assert not well_formed_unknown({**UNKNOWN, "reason": None})
    assert not well_formed_unknown({**UNKNOWN, "line": None})


def test_an_unknowns_subject_is_none_or_one_of_the_readers_ids():
    assert subject_of(UNKNOWN, "looker")
    assert subject_of({**UNKNOWN, "subject": "looker:view.orders"}, "looker")
    assert not subject_of({**UNKNOWN, "subject": "lightdash:chart.x"}, "looker")
    assert not subject_of({**UNKNOWN, "subject": "looker:" + "x" * MAX_NAME}, "looker")
    assert not subject_of({**UNKNOWN, "subject": 3}, "looker")


def test_an_unknown_is_answered_by_its_file_and_line_never_by_a_dag_or_task():
    assert answered(UNKNOWN, [{"file": "views/a.lkml"}])
    assert answered(UNKNOWN, [{"file": "views/a.lkml", "line": 3}])
    assert not answered(UNKNOWN, [{"file": "views/a.lkml", "line": 4}])
    assert not answered(UNKNOWN, [{"file": "views/b.lkml"}, {"line": 3}])
    assert not answered(UNKNOWN, [{"file": "views/a.lkml", "dag_id": "daily"}])
    assert not answered(UNKNOWN, [{"file": "views/a.lkml", "task_id": "run"}])
    assert not answered(UNKNOWN, [])


def test_free_text_is_cut_to_the_limit():
    assert clip(None) is None
    assert clip("a" * TEXT_LIMIT) == "a" * TEXT_LIMIT
    cut = clip("a" * (TEXT_LIMIT + 5))
    assert cut is not None and len(cut) == TEXT_LIMIT and cut.endswith("…")


def test_a_readers_summary_in_the_protocols_shape():
    summary = ReaderSummary(
        tool="looker",
        analysed=True,
        reason=None,
        paths=("bi", "x" * (TEXT_LIMIT + 1)),
        files=4,
        consumers=2,
        problems=("p" * (TEXT_LIMIT + 1),),
    )
    found = reader_summary_json("looker", summary, "the LookML files were not read")
    assert found["tool"] == "looker" and found["analysed"] and found["files"] == 4
    assert found["paths"][0] == "bi" and len(found["paths"][1]) == TEXT_LIMIT
    assert len(found["problems"][0]) == TEXT_LIMIT
    assert set(found) == {
        "tool", "analysed", "reason", "paths", "files", "pipelines", "tasks", "consumers",
        "links", "unknowns", "opaqueTasks", "unlinked", "problems", "export",
    }  # fmt: skip
    assert found["export"] is None


def _links_graph() -> MetadataGraph:
    graph = MetadataGraph()
    graph.add_node(Node("model.p.orders", NodeKind.MODEL, "orders"))
    graph.add_node(Node("source.p.raw.orders", NodeKind.SOURCE, "orders"))
    graph.add_node(Node("relation:db.s.orders", NodeKind.RELATION, "orders"))
    graph.add_column(Column("model.p.orders#id", "model.p.orders", "id"))
    graph.add_node(Node("metric.p.revenue", NodeKind.CONSUMER, "revenue", tool="dbt_semantic"))
    for id_, kind in (("tool:job", NodeKind.PIPELINE), ("tool:a", NodeKind.TASK)):
        graph.add_node(Node(id_, kind, id_, tool="tool"))
    graph.add_node(Node("tool:b", NodeKind.TASK, "b", tool="tool"))
    graph.add_node(Node("other:chart", NodeKind.CONSUMER, "chart", tool="other"))
    graph.add_column(Column("other:chart#x", "other:chart", "x"))
    return graph


def test_a_summarys_links_are_the_edges_by_which_its_nodes_run_load_or_read_dbts():
    """The same edges for every reader (LP-q4c8): Airflow's left out loads, and Dagster's
    counted what its tasks ran alone."""
    graph = _links_graph()
    ran = Evidence(Origin.DAG_STATIC, Confidence.INFERRED)
    edges = [
        (EdgeKind.ORCHESTRATES, "tool:a", "model.p.orders"),
        (EdgeKind.LOADS, "tool:a", "source.p.raw.orders"),
        (EdgeKind.LOADS, "tool:b", "relation:db.s.orders"),
        (EdgeKind.CONSUMES, "tool:b", "model.p.orders#id"),  # a column of dbt's
        (EdgeKind.CONSUMES, "tool:b", "metric.p.revenue"),  # the semantic layer is dbt's
    ]
    for kind, upstream, downstream in edges:
        graph.add_edge(kind, upstream, downstream, ran)
    ours = [n for n in graph.nodes.values() if n.tool == "tool"]
    assert links_to_dbt(graph, ours) == 5


def test_an_edge_to_a_tools_node_or_of_another_kind_is_no_link():
    graph = _links_graph()
    ran = Evidence(Origin.DAG_STATIC, Confidence.INFERRED)
    graph.add_edge(EdgeKind.ORCHESTRATES, "tool:job", "tool:a", ran)  # its own task
    graph.add_edge(EdgeKind.CONSUMES, "tool:b", "tool:a", ran)  # a dataset another one reads
    graph.add_edge(EdgeKind.CONSUMES, "tool:b", "other:chart", ran)  # another tool's
    graph.add_edge(EdgeKind.CONSUMES, "tool:b", "other:chart#x", ran)  # and its column
    graph.add_edge(EdgeKind.TASK_DEPENDS_ON, "tool:b", "tool:a", ran)
    graph.add_edge(EdgeKind.PART_OF, "tool:a", "tool:job", ran)
    ours = [n for n in graph.nodes.values() if n.tool == "tool"]
    assert links_to_dbt(graph, ours) == 0
    graph.add_edge(EdgeKind.CONSUMES, "other:chart", "model.p.orders", ran)
    assert links_to_dbt(graph, ours) == 0  # another reader's link is not this one's


def test_a_reader_with_no_summary_was_not_analysed():
    found = reader_summary_json("powerbi", None, "the Power BI files were not read")
    assert found["tool"] == "powerbi" and not found["analysed"]
    assert found["reason"] == "the Power BI files were not read"
    assert reader_summary_json("powerbi", "not a summary", "why") == {**found, "reason": "why"}


def test_a_budget_reads_the_file_that_crosses_it_whole_and_counts_each_after():
    budget = Budget(10)
    assert budget.allows()
    budget.spend(6)
    assert budget.allows()  # 6 of 10: the next file is read, however large
    budget.spend(30)
    assert not budget.allows() and not budget.allows()
    assert (budget.spent, budget.left_out) == (36, 2)


def test_a_budget_spent_exactly_still_allows_and_says_its_size_in_megabytes():
    budget = Budget(3 * 2**20)
    budget.spend(3 * 2**20)
    assert budget.allows() and budget.left_out == 0
    assert budget.megabytes == 3
