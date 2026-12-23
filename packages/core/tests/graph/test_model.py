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
from lineagepilot_core.graph.model import (
    CONFIDENCE_ORDER,
    NO_ENTRIES,
    NO_ITEMS,
    strongest,
    weakest,
)

MANIFEST = Evidence(Origin.MANIFEST, Confidence.DECLARED, ArtifactVersion("manifest.json", "abc"))
PARSED = Evidence(Origin.COMPILED_SQL, Confidence.INFERRED, location=Location("models/b.sql", 3, 4))
GUESSED = Evidence(Origin.DAG_STATIC, Confidence.HEURISTIC)
RAN = Evidence(Origin.DAG_STATIC, Confidence.OBSERVED)  # as a record of a run would say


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


class TestEvidenceIsShared:
    """LP-1uhu: a linker makes an artifact record and a location for each edge, and the next
    edge's are mostly equal to them. At 5,000 models with every reader on, the copies took 19 MB,
    so an edge takes the last one of its origin where it is equal."""

    @staticmethod
    def made(line: int | None = 7, origin: Origin = Origin.LOOKML) -> Evidence:
        # A new object each time, as a linker makes one for each edge
        path = "".join(["views/", "orders.view.lkml"])
        return Evidence(
            origin,
            Confidence.INFERRED,
            ArtifactVersion(path, "".join(["ab", "c"])),
            Location(path, line, 0, line, 0) if line is not None else None,
        )

    def edges(self, graph, *pieces):
        pairs = [("model.p.a", "model.p.b"), ("model.p.b", "model.p.c"), ("model.p.a", "model.p.c")]
        return [
            graph.add_edge(EdgeKind.CONSUMES, up, down, piece).evidence[-1]
            for (up, down), piece in zip(pairs, pieces, strict=False)
        ]

    def test_equal_evidence_is_one_object(self, graph):
        first, second = self.edges(graph, self.made(), self.made())
        assert second is first

    def test_an_equal_artifact_is_one_object_and_the_line_is_its_own(self, graph):
        first, second = self.edges(graph, self.made(7), self.made(9))
        assert second.artifact is first.artifact and second.location == Location(
            "views/orders.view.lkml", 9, 0, 9, 0
        )

    def test_an_equal_location_is_one_object_whatever_the_artifact(self, graph):
        made = self.made()
        other = Evidence(made.origin, made.confidence, ArtifactVersion("x", "y"), made.location)
        first, second = self.edges(graph, self.made(), other)
        assert second.location is first.location and second.artifact == ArtifactVersion("x", "y")

    def test_each_origin_keeps_its_own_last(self, graph):
        first, between, second = self.edges(
            graph, self.made(), self.made(origin=Origin.LIGHTDASH), self.made()
        )
        assert second is first and between is not first and between.origin is Origin.LIGHTDASH

    def test_what_is_not_equal_is_kept_as_it_is(self, graph):
        made = Evidence(Origin.LOOKML, Confidence.INFERRED, ArtifactVersion("x"), Location("x", 1))
        first, second = self.edges(graph, self.made(), made)
        assert second is made
        empty = Evidence(Origin.LOOKML, Confidence.HEURISTIC)
        assert self.edges(graph, empty, empty)[0] is empty

    def test_edges_with_one_equal_piece_hold_one_tuple(self, graph):
        up, down = "model.p.a", "model.p.c"
        first = graph.add_edge(EdgeKind.CONSUMES, up, down, self.made())
        second = graph.add_edge(EdgeKind.CONSUMES, "model.p.b", down, self.made())
        assert first.evidence is second.evidence and isinstance(first.evidence, tuple)
        graph.add_edge(EdgeKind.CONSUMES, up, down, self.made(9))
        assert len(first.evidence) == 2 and len(second.evidence) == 1

    def test_many_pieces_are_a_list_appended_to(self, graph):
        edge = graph.add_edge(EdgeKind.CONSUMES, "model.p.a", "model.p.c", self.made(0))
        for line in range(1, 20):
            graph.add_edge(EdgeKind.CONSUMES, "model.p.a", "model.p.c", self.made(line))
        assert isinstance(edge.evidence, list) and len(edge.evidence) == 20
        held = edge.evidence
        graph.add_edge(EdgeKind.CONSUMES, "model.p.a", "model.p.c", self.made(20))
        assert edge.evidence is held and len(held) == 21

    def test_evidence_shared_already_is_taken_as_it_is(self, graph):
        first = self.edges(graph, self.made())[0]
        made = self.made()
        edge = graph.add_edge(EdgeKind.CONSUMES, "model.p.b", "model.p.c", made, shared=True)
        assert edge.evidence[0] is made and made == first


def test_the_same_edge_collects_evidence(graph):
    edge = graph.add_edge(EdgeKind.DEPENDS_ON, "model.p.a", "model.p.b", GUESSED)
    again = graph.add_edge(EdgeKind.DEPENDS_ON, "model.p.a", "model.p.b", MANIFEST)
    assert edge is again
    assert edge.evidence == (MANIFEST, GUESSED)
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


class TestTheOneOrder:
    """How sure each confidence is, in one place (LP-sn4)."""

    def test_it_holds_every_confidence_once_strongest_first(self):
        assert CONFIDENCE_ORDER == (
            Confidence.DECLARED,
            Confidence.OBSERVED,
            Confidence.INFERRED,
            Confidence.HEURISTIC,
        )
        assert set(CONFIDENCE_ORDER) == set(Confidence)

    def test_what_a_run_shows_is_below_what_is_declared_and_above_what_is_parsed(self):
        g = MetadataGraph()
        g.add_node(Node("a", NodeKind.MODEL, "a"))
        g.add_node(Node("b", NodeKind.MODEL, "b"))
        edge = g.add_edge(EdgeKind.LOADS, "a", "b", PARSED)
        g.add_edge(EdgeKind.LOADS, "a", "b", RAN)
        assert edge.confidence is Confidence.OBSERVED
        g.add_edge(EdgeKind.LOADS, "a", "b", MANIFEST)
        assert edge.confidence is Confidence.DECLARED

    @pytest.mark.parametrize(
        ("levels", "strong", "weak"),
        [
            (("observed", "declared"), "declared", "observed"),
            (("inferred", "observed"), "observed", "inferred"),
            (("observed", "heuristic"), "observed", "heuristic"),
        ],
    )
    def test_strongest_and_weakest(self, levels, strong, weak):
        """Of confidences, or of their values, as the evaluator gives them."""
        sure = [Confidence(level) for level in levels]
        assert (strongest(*sure), weakest(*sure)) == (Confidence(strong), Confidence(weak))
        assert (strongest(*levels), weakest(*levels)) == (strong, weak)

    def test_a_value_it_does_not_hold_is_an_error_not_the_weakest(self):
        with pytest.raises(KeyError):
            weakest(Confidence.DECLARED, "guessed")  # type: ignore[arg-type]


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


def test_files_it_takes_settings_from_map_to_it_until_it_is_removed(graph):
    settings = ["databricks.yml", "resources/variables.yml"]
    job = graph.add_node(Node("databricks:b/job/j", NodeKind.PIPELINE, "j", config_paths=settings))
    assert graph.nodes_for_file("./databricks.yml") == [job]
    assert graph.nodes_for_file("resources\\variables.yml") == [job]
    graph.remove_node(job.id)
    assert graph.nodes_for_file("databricks.yml") == []
    assert graph.nodes_for_file("resources/variables.yml") == []


def test_a_node_with_no_settings_files_shares_the_empty_list():
    graph = MetadataGraph()
    assert graph.add_node(Node("model.p.x", NodeKind.MODEL, "x")).config_paths is NO_ITEMS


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
