"""MetadataGraph operations."""

from __future__ import annotations

import pytest

from lineagepilot_core.graph import (
    ArtifactVersion,
    Column,
    Confidence,
    EdgeKind,
    Evidence,
    GraphError,
    Location,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    Unresolved,
)
from lineagepilot_core.graph.model import NO_ENTRIES, NO_ITEMS

MANIFEST = Evidence(Origin.MANIFEST, Confidence.DECLARED, ArtifactVersion("manifest.json", "abc"))
PARSED = Evidence(Origin.COMPILED_SQL, Confidence.INFERRED, location=Location("models/b.sql", 3, 4))
GUESSED = Evidence(Origin.DAG_STATIC, Confidence.HEURISTIC)


@pytest.fixture
def graph() -> MetadataGraph:
    g = MetadataGraph(adapter_type="duckdb")
    g.add_node(Node("model.p.a", NodeKind.MODEL, "a", file_path="models/a.sql"))
    g.add_node(
        Node("model.p.b", NodeKind.MODEL, "b", file_path="models/b.sql", patch_path="models/s.yml")
    )
    g.add_node(Node("model.p.c", NodeKind.MODEL, "c", file_path="models\\c.sql", test_count=2))
    g.add_column(Column("model.p.a#id", "model.p.a", "id"))
    g.add_column(Column("model.p.b#id", "model.p.b", "id"))
    g.add_edge(EdgeKind.DEPENDS_ON, "model.p.a", "model.p.b", MANIFEST, transformation="ref")
    g.add_edge(EdgeKind.DEPENDS_ON, "model.p.b", "model.p.c", MANIFEST)
    g.add_edge(EdgeKind.DERIVES, "model.p.a#id", "model.p.b#id", PARSED)
    return g


def test_duplicate_nodes_are_refused(graph):
    with pytest.raises(GraphError, match="duplicate node"):
        graph.add_node(Node("model.p.a", NodeKind.MODEL, "a"))


def test_relations_are_shared():
    g = MetadataGraph()
    first = g.add_node(Node("relation:db.s.t", NodeKind.RELATION, "t"))
    again = g.add_node(Node("relation:db.s.t", NodeKind.RELATION, "t", schema="other"))
    assert again is first and len(g.nodes) == 1


def test_columns_need_their_node_and_a_unique_id(graph):
    with pytest.raises(GraphError, match="unknown node"):
        graph.add_column(Column("model.p.x#id", "model.p.x", "id"))
    with pytest.raises(GraphError, match="duplicate column"):
        graph.add_column(Column("model.p.a#id", "model.p.a", "ID"))
    assert [c.id for c in graph.columns_of("model.p.a")] == ["model.p.a#id"]
    assert graph.columns_of("model.p.c") == []


def test_edges_need_both_ends(graph):
    with pytest.raises(GraphError, match="model.p.ghost is unknown"):
        graph.add_edge(EdgeKind.DEPENDS_ON, "model.p.ghost", "model.p.a", MANIFEST)
    with pytest.raises(GraphError, match="model.p.a#nope is unknown"):
        graph.add_edge(EdgeKind.DERIVES, "model.p.b#id", "model.p.a#nope", PARSED)


def test_columns_without_items_share_an_empty_that_cannot_change(graph):
    """LP-8as: at 5,000 models, an empty list or mapping of its own for each column took 56 MB."""
    tagged = graph.add_column(
        Column("model.p.c#id", "model.p.c", "id", tags=["pii"], meta={"owner": "x"})
    )
    plain = graph.columns["model.p.a#id"]
    assert plain.tags is NO_ITEMS and plain.test_types is NO_ITEMS
    assert plain.meta is NO_ENTRIES and plain.stats is NO_ENTRIES
    assert graph.columns["model.p.b#id"].tags is NO_ITEMS
    assert tagged.tags == ["pii"] and tagged.meta == {"owner": "x"}
    assert tagged.stats is NO_ENTRIES
    for change in (
        lambda: plain.tags.append("pii"),
        lambda: plain.tags.extend(["pii"]),
        lambda: plain.tags.__iadd__(["pii"]),
        lambda: plain.test_types.insert(0, "unique"),
        lambda: plain.meta.__setitem__("owner", "x"),
        lambda: plain.meta.update(owner="x"),
        lambda: plain.stats.setdefault("rows", 1),
        lambda: plain.stats.__ior__({"rows": 1}),
    ):
        with pytest.raises(TypeError, match="shared empty"):
            change()
    assert NO_ITEMS == [] and NO_ENTRIES == {}
    assert list(NO_ITEMS) == [] and dict(NO_ENTRIES) == {}


def test_nodes_without_items_share_the_empties_but_not_properties(graph):
    node = graph.nodes["model.p.a"]
    assert node.tags is NO_ITEMS and node.test_types is NO_ITEMS and node.primary_key is NO_ITEMS
    assert node.meta is NO_ENTRIES
    node.properties["airflow"] = {"dag": "d"}  # readers fill these in as they link
    assert graph.nodes["model.p.b"].properties == {}
    tagged = graph.add_node(Node("model.p.t", NodeKind.MODEL, "t", tags=["pii"]))
    assert tagged.tags == ["pii"] and tagged.meta is NO_ENTRIES


def test_columns_share_texts_equal_to_another_columns(graph):
    """LP-8as: at 5,000 models, columns' copies of the same name, type or description took
    23 MB."""

    def text(value: str) -> str:
        return "".join(value)  # equal, but not the same string

    first = graph.add_column(
        Column("model.p.c#id", "model.p.c", text("id"), text("integer"), description=text("Key"))
    )
    second = graph.add_column(
        Column("model.p.c#k", "model.p.c", text("k"), text("integer"), description=text("Key"))
    )
    assert second.data_type is first.data_type and second.description is first.description
    assert first.name is graph.columns["model.p.a#id"].name
    assert (second.name, second.semantic_type, second.pii_type) == ("k", None, None)


def test_records_hold_their_ends_own_ids(graph):
    """LP-8as: a column and an edge hold the ID strings of the records they name, not the copies
    they were given: at 5,000 models with every reader on, the copies took 51 MB."""
    node = "".join(["model.p.", "c"])  # equal to the node's ID, but not the same string
    column = graph.add_column(Column("model.p.c#id", node, "id"))
    assert column.node_id is graph.nodes["model.p.c"].id
    upstream, downstream = "".join(["model.p.", "b"]), "".join(["model.p.c", "#id"])
    edge = graph.add_edge(EdgeKind.DERIVES, upstream, downstream, PARSED)
    assert edge.upstream is graph.nodes["model.p.b"].id
    assert edge.downstream is graph.columns["model.p.c#id"].id
    assert graph.add_edge(EdgeKind.DERIVES, "model.p.b", "model.p.c#id", GUESSED) is edge
    assert graph.in_edges("model.p.c#id") == [edge]


def test_the_same_edge_collects_evidence(graph):
    edge = graph.add_edge(EdgeKind.DEPENDS_ON, "model.p.a", "model.p.b", GUESSED)
    again = graph.add_edge(EdgeKind.DEPENDS_ON, "model.p.a", "model.p.b", MANIFEST)
    assert edge is again
    assert edge.evidence == [MANIFEST, GUESSED]
    assert edge.transformation == "ref"
    assert len(graph.out_edges("model.p.a")) == 1


def test_confidence_is_the_strongest_evidence():
    g = MetadataGraph()
    g.add_node(Node("a", NodeKind.MODEL, "a"))
    g.add_node(Node("b", NodeKind.MODEL, "b"))
    edge = g.add_edge(EdgeKind.DEPENDS_ON, "a", "b", GUESSED)
    assert edge.confidence is Confidence.HEURISTIC
    g.add_edge(EdgeKind.DEPENDS_ON, "a", "b", PARSED)
    assert edge.confidence is Confidence.INFERRED
    g.add_edge(EdgeKind.DEPENDS_ON, "a", "b", MANIFEST)
    assert edge.confidence is Confidence.DECLARED


def test_adjacency_by_kind(graph):
    assert [e.downstream for e in graph.out_edges("model.p.a")] == ["model.p.b"]
    assert [e.upstream for e in graph.in_edges("model.p.c")] == ["model.p.b"]
    assert graph.out_edges("model.p.a", [EdgeKind.MATERIALISES]) == []
    assert [e.downstream for e in graph.out_edges("model.p.a#id", [EdgeKind.DERIVES])] == [
        "model.p.b#id"
    ]
    assert graph.in_edges("model.p.zzz") == []
    assert graph.edge(EdgeKind.DEPENDS_ON, "model.p.b", "model.p.c") is not None
    assert graph.edge(EdgeKind.DEPENDS_ON, "model.p.c", "model.p.b") is None
    assert len(list(graph.edges)) == 3


def test_files_map_to_nodes(graph):
    assert [n.id for n in graph.nodes_for_file("models/a.sql")] == ["model.p.a"]
    assert [n.id for n in graph.nodes_for_file("./models/s.yml")] == ["model.p.b"]
    assert [n.id for n in graph.nodes_for_file("models/c.sql")] == ["model.p.c"]
    assert [n.id for n in graph.nodes_for_file("models\\c.sql")] == ["model.p.c"]
    assert graph.nodes_for_file("models/none.sql") == []


def test_logical_nodes_for_a_relation(graph):
    graph.add_node(Node("relation:db.s.a", NodeKind.RELATION, "a"))
    graph.add_node(Node("source.p.raw.a", NodeKind.SOURCE, "a"))
    graph.add_edge(EdgeKind.MATERIALISES, "model.p.a", "relation:db.s.a", MANIFEST)
    graph.add_edge(EdgeKind.MATERIALISES, "source.p.raw.a", "relation:db.s.a", MANIFEST)
    assert {n.id for n in graph.logical_nodes_for("relation:db.s.a")} == {
        "model.p.a",
        "source.p.raw.a",
    }


def test_unresolved_and_lookup(graph):
    record = Unresolved("model.p.c", "model.p.ghost", "not found", MANIFEST)
    graph.add_unresolved(record)
    assert graph.unresolved_for("model.p.c") == [record]
    assert graph.unresolved_for("model.p.a") == []
    assert graph.node("model.p.a").name == "a"
    with pytest.raises(KeyError, match="unknown node: nope"):
        graph.node("nope")


def test_has_tests(graph):
    assert graph.node("model.p.c").has_tests
    assert not graph.node("model.p.a").has_tests
    assert not graph.columns["model.p.a#id"].has_tests


def test_stats(graph):
    assert graph.stats() == {
        "nodes": 3,
        "columns": 2,
        "edges": 3,
        "unresolved": 0,
        "node_kinds": {"model": 3},
        "edge_kinds": {"depends_on": 2, "derives": 1},
    }


def test_stats_without_edge_kinds(graph):
    stats = graph.stats(edge_kinds=False)
    assert "edge_kinds" not in stats
    assert stats == {k: v for k, v in graph.stats().items() if k != "edge_kinds"}


def test_remove_edge(graph):
    edge = graph.edge(EdgeKind.DERIVES, "model.p.a#id", "model.p.b#id")
    graph.remove_edge(edge)
    assert graph.edge(EdgeKind.DERIVES, "model.p.a#id", "model.p.b#id") is None
    assert graph.out_edges("model.p.a#id") == [] and graph.in_edges("model.p.b#id") == []
    with pytest.raises(GraphError, match="no such edge"):
        graph.remove_edge(edge)


def test_removing_a_node_takes_its_columns_and_their_edges(graph):
    """A reader's consumer has columns: a Looker view's fields (task 9.4)."""
    graph.add_node(Node("looker:view.v", NodeKind.CONSUMER, "v", tool="looker"))
    graph.add_column(Column("looker:view.v#f", "looker:view.v", "f"))
    graph.add_edge(EdgeKind.CONSUMES, "looker:view.v#f", "model.p.b#id", PARSED)
    graph.add_edge(EdgeKind.CONSUMES, "looker:view.v", "model.p.b", PARSED)
    graph.remove_node("looker:view.v")
    assert "looker:view.v#f" not in graph.columns and graph.columns_of("looker:view.v") == []
    assert graph.in_edges("model.p.b#id") == graph.in_edges("model.p.b#id", (EdgeKind.DERIVES,))
    assert graph.in_edges("model.p.b", (EdgeKind.CONSUMES,)) == []
    graph.add_node(Node("looker:view.v", NodeKind.CONSUMER, "v", tool="looker"))
    graph.add_column(Column("looker:view.v#f", "looker:view.v", "f"))  # no duplicate left behind


def test_remove_unresolved_by_subject_and_origin(graph):
    from_sql = Unresolved("model.p.b", "x", "r", PARSED)
    from_manifest = Unresolved("model.p.b", "y", "r", MANIFEST)
    elsewhere = Unresolved("model.p.c", "z", "r", PARSED)
    for record in (from_sql, from_manifest, elsewhere):
        graph.add_unresolved(record)
    graph.remove_unresolved(["model.p.b"], origin=Origin.COMPILED_SQL)
    assert graph.unresolved == [from_manifest, elsewhere]
    graph.remove_unresolved(["model.p.b", "model.p.c"])
    assert graph.unresolved == []


def test_many_pieces_of_evidence_on_one_edge_stay_cheap():
    """Audit LP-SEC-05: a list search per piece made a DAG scan's links quadratic."""
    import time

    from lineagepilot_core.graph.model import Confidence, Evidence, Location, Origin

    graph = MetadataGraph()
    for name in ("a", "b"):
        graph.add_node(Node(name, NodeKind.MODEL, name))

    def piece(i: int) -> Evidence:
        return Evidence(Origin.DAG_STATIC, Confidence.INFERRED, location=Location(f"d{i}.py", i))

    started = time.perf_counter()
    for _ in range(2):  # the second round adds nothing
        for i in range(20_000):
            graph.add_edge(EdgeKind.DEPENDS_ON, "a", "b", piece(i))
    assert time.perf_counter() - started < 2
    edge = graph.edge(EdgeKind.DEPENDS_ON, "a", "b")
    assert len(edge.evidence) == 20_000
    # Evidence appended directly, as a snapshot loads it, is still seen
    edge.evidence.append(piece(-1))
    graph.add_edge(EdgeKind.DEPENDS_ON, "a", "b", piece(-1))
    assert len(edge.evidence) == 20_001
    graph.remove_edge(edge)
    graph.add_edge(EdgeKind.DEPENDS_ON, "a", "b", piece(1))
    assert len(graph.edge(EdgeKind.DEPENDS_ON, "a", "b").evidence) == 1
