"""Units of the lineage/* handlers: a request that places many nodes builds its answer with the
garbage collector paused (LP-6ny); a review places what loads a changed source (LP-b1i)."""

from __future__ import annotations

import contextlib
import gc

import pytest
from lineagepilot_core.analysis.review import ChangedFile, FileStatus
from lineagepilot_core.graph.model import Confidence, EdgeKind, Evidence, Node, NodeKind, Origin
from lineagepilot_core.indexer import index_project

from lineagepilot_lsp import methods, protocol
from lineagepilot_lsp.context import GraphContext
from lineagepilot_lsp.project import read_project


@pytest.fixture
def collector():
    """Whatever a test does, the collector is on again after it."""
    yield
    gc.enable()


class TestCollectorPaused:
    @pytest.mark.parametrize("enabled", [True, False])
    def test_the_collector_is_off_inside_and_as_it_was_after(self, collector, enabled):
        (gc.enable if enabled else gc.disable)()
        with methods.collector_paused():
            assert not gc.isenabled()
        assert gc.isenabled() is enabled

    def test_it_is_on_again_after_a_failure(self, collector):
        with pytest.raises(ValueError), methods.collector_paused():
            raise ValueError("the request failed")
        assert gc.isenabled()

    def test_one_inside_another_leaves_it_to_the_outer(self, collector):
        with methods.collector_paused():
            with methods.collector_paused():
                pass
            assert not gc.isenabled()
        assert gc.isenabled()

    def test_one_that_ends_first_leaves_it_to_one_begun_after_it(self, collector):
        """A reader's link holds a pause across the event loop's turns, and a request's may
        begin in it and end after it (LP-5lr)."""
        link, request = methods.collector_paused(), methods.collector_paused()
        link.__enter__()
        request.__enter__()
        link.__exit__(None, None, None)
        assert not gc.isenabled()
        request.__exit__(None, None, None)
        assert gc.isenabled() and methods._pauses == 0


class TestBatched:
    def test_a_handler_runs_in_a_batch_with_the_collector_paused(self, collector):
        seen = {}

        class Context:
            @contextlib.contextmanager
            def batch(self):
                seen["batch"] = True
                yield

        @methods._batched
        def handler(ctx):
            seen["collector"] = gc.isenabled()
            return {}

        assert handler(Context()) == {}
        assert seen == {"batch": True, "collector": False} and gc.isenabled()

    @pytest.mark.parametrize("handler", ["graph", "impact", "review"])
    def test_the_requests_that_place_many_nodes_are_batched(self, handler):
        assert getattr(methods, handler).__wrapped__ is not None


class TestReview:
    def test_what_loads_a_changed_source_has_somewhere_to_open(self, tmp_path, workspace):
        """LP-b1i: an Upstream row is placed as an impacted one is, at its task's line."""
        (tmp_path / "dags").mkdir()
        (tmp_path / "dags" / "ingest.py").write_text("# a DAG\n\nload = ...\n")
        graph = index_project(workspace, column_lineage=False).graph
        task = graph.add_node(
            Node(
                "airflow:ingest.load",
                NodeKind.TASK,
                "load",
                tool="airflow",
                subkind="task",
                file_path="../dags/ingest.py",
            )
        )
        task.properties.update(dag="ingest", line=2, col=0)
        source = "source.pilot_shop.ecom.raw_orders"
        graph.add_edge(
            EdgeKind.LOADS, task.id, source, Evidence(Origin.ANNOTATION, Confidence.DECLARED)
        )
        ctx = GraphContext(graph, read_project(workspace), workspace=tmp_path)
        params = protocol.ReviewParams(
            [], protocol.ReviewBaseline(ref=None, commit=None, manifest_path=None)
        )
        files = [ChangedFile("models/staging/__sources.yml", FileStatus.MODIFIED)]
        result = methods.review(ctx, params, files, 0, None, "off")
        assert [row["id"] for row in result["upstream"]] == [task.id]
        location = result["locations"][task.id]
        assert location["uri"] == (tmp_path / "dags" / "ingest.py").as_uri()
        assert location["range"]["start"] == {"line": 2, "character": 0}
        assert source in result["locations"]
