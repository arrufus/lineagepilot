"""Protocol 2 answers from protocol 3's (LP-jsw): what a client built against 0.5.1 gets."""

from __future__ import annotations

import pytest
from conftest import V2_DEFS, validate_v2
from pygls.exceptions import JsonRpcServerError

from lineagepilot_lsp import legacy, protocol
from lineagepilot_lsp.server import LineagePilotServer

ORDERS = "model.shop.orders"
TASK = "airflow:daily.marts"

# A small set of definitions, for the rules of ``fit`` one at a time
DEFS = {
    "Colour": {"enum": ["red", "blue"]},
    "Row": {
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "colour": {"$ref": "#/$defs/Colour"},
            "shade": {"anyOf": [{"$ref": "#/$defs/Colour"}, {"type": "null"}]},
        },
        "required": ["name", "colour"],
        "additionalProperties": False,
    },
    "Rows": {"type": "array", "items": {"$ref": "#/$defs/Row"}},
    "Some": {"type": "array", "items": {"$ref": "#/$defs/Colour"}, "minItems": 1},
    "ByName": {"type": "object", "additionalProperties": {"$ref": "#/$defs/Colour"}},
    "Holder": {
        "type": "object",
        "properties": {"row": {"$ref": "#/$defs/Row"}, "maybe": {"$ref": "#/$defs/Row"}},
        "required": ["row"],
        "additionalProperties": False,
    },
}


def fit(type_name, value):
    return legacy.fit(DEFS, type_name, value)


class TestFit:
    def test_a_value_that_fits_is_kept_whole(self):
        row = {"name": "a", "colour": "red", "shade": None}
        assert fit("Row", row) == row

    def test_a_key_the_definitions_do_not_have_goes(self):
        found = fit("Row", {"name": "a", "colour": "red", "new": 1})
        assert found == {"name": "a", "colour": "red"}

    def test_an_optional_key_whose_value_does_not_fit_goes(self):
        assert fit("Row", {"name": "a", "colour": "red", "shade": "green"}) == {
            "name": "a",
            "colour": "red",
        }

    def test_a_required_key_whose_value_does_not_fit_takes_the_object(self):
        with pytest.raises(legacy._Unfit):
            fit("Row", {"name": "a", "colour": "green"})

    def test_a_required_key_missing_takes_the_object(self):
        with pytest.raises(legacy._Unfit):
            fit("Row", {"name": "a"})

    def test_an_item_that_does_not_fit_goes_from_its_list(self):
        rows = [{"name": "a", "colour": "red"}, {"name": "b", "colour": "green"}]
        assert fit("Rows", rows) == [{"name": "a", "colour": "red"}]

    def test_a_value_a_list_does_not_have_goes_from_it(self):
        assert fit("Some", ["green", "blue"]) == ["blue"]

    def test_a_list_left_shorter_than_it_may_be_does_not_fit(self):
        with pytest.raises(legacy._Unfit):
            fit("Some", ["green"])

    def test_a_map_keeps_the_entries_that_fit(self):
        assert fit("ByName", {"a": "red", "b": "green"}) == {"a": "red"}

    def test_an_object_inside_is_fitted_by_its_own_rules(self):
        held = {"row": {"name": "a", "colour": "red", "new": 1}, "maybe": {"name": "b"}}
        assert fit("Holder", held) == {"row": {"name": "a", "colour": "red"}}
        with pytest.raises(legacy._Unfit):
            fit("Holder", {"row": {"name": "a", "colour": "green"}})

    def test_the_wrong_shape_does_not_fit(self):
        for type_name, value in (("Row", []), ("Rows", {}), ("ByName", "red"), ("Holder", None)):
            with pytest.raises(legacy._Unfit):
                fit(type_name, value)


def graph_node(node_id, kind, tool=None, side="downstream"):
    return {
        "id": node_id,
        "kind": kind,
        "name": node_id.rsplit(".", 1)[-1],
        "side": side,
        "depth": 0 if side == "root" else 1,
        "parent": None,
        "location": None,
        "layer": None,
        "materialization": None,
        "owner": None,
        "description": None,
        "columnLineage": None,
        "columnLineageReason": None,
        "pii": False,
        "tool": tool,
        "subkind": None,
    }


def edge(upstream, downstream, confidence="declared", origins=("annotation",)):
    return {
        "kind": "orchestrates",
        "upstream": upstream,
        "downstream": downstream,
        "relation": None,
        "confidence": confidence,
        "origins": list(origins),
        "transformation": None,
    }


def graph_result(*edges):
    return {
        "root": ORDERS,
        "direction": "downstream",
        "granularity": "model",
        "nodes": [graph_node(ORDERS, "model", side="root"), graph_node(TASK, "task", "airflow")],
        "edges": list(edges),
        "truncated": False,
        "unknowns": [],
    }


class TestAnswer:
    def test_the_frozen_definitions_are_protocol_2s(self):
        assert protocol.FROZEN_DEFS[legacy.VERSION] == V2_DEFS

    def test_a_node_protocol_2_cannot_say_goes_from_the_list(self):
        result = graph_result()
        del result["nodes"][1]["kind"]
        assert [n["id"] for n in legacy.answer("lineage/graph", result)["nodes"]] == [ORDERS]

    def test_a_protocol_3_answer_protocol_2_can_say_is_unchanged(self):
        result = graph_result(edge(TASK, ORDERS))
        protocol.validate("GraphResult", result)
        assert legacy.answer("lineage/graph", result) == result

    def test_protocol_3s_values_go(self):
        result = graph_result(
            edge(TASK, ORDERS, origins=("databricks_bundle", "annotation")),
            edge("dlt:x.y", ORDERS, confidence="observed"),
        )
        protocol.validate("GraphResult", result)
        with pytest.raises(protocol.ValidationError):
            validate_v2("GraphResult", result)
        converted = legacy.answer("lineage/graph", result)
        validate_v2("GraphResult", converted)
        assert [(e["upstream"], e["origins"]) for e in converted["edges"]] == [
            (TASK, ["annotation"])
        ]

    def test_what_protocol_2_has_no_shape_for_is_unrepresentable(self):
        result = graph_result()
        result["direction"] = "sideways"
        with pytest.raises(legacy.Unrepresentable) as raised:
            legacy.answer("lineage/graph", result)
        assert raised.value.method == "lineage/graph"

    def test_a_reader_summary_loses_its_export(self):
        summary = {
            "tool": "dagster",
            "analysed": True,
            "reason": None,
            "paths": ["orchestration"],
            "files": 1,
            "pipelines": 1,
            "tasks": 2,
            "consumers": 0,
            "links": 2,
            "unknowns": 0,
            "opaqueTasks": 0,
            "unlinked": 0,
            "problems": [],
            "export": None,
        }
        protocol.validate("ReaderSummary", summary)
        fitted = legacy.fit(V2_DEFS, "ReaderSummary", summary)
        validate_v2("ReaderSummary", fitted)
        assert fitted == {key: value for key, value in summary.items() if key != "export"}

    def test_a_status_protocol_2_cannot_say_is_unrepresentable(self):
        with pytest.raises(legacy.Unrepresentable) as raised:
            legacy.status({"state": "nowhere"})
        assert raised.value.method == "lineage/status"


def pipeline(tool, name, tasks):
    return {
        "tool": tool,
        "pipeline": name,
        "operator": "SQLExecuteQueryOperator",
        "how": ["sql"],
        "runs": [],
        "runsMore": 0,
        "tasks": tasks,
        "tasksMore": 0,
        "after": [],
        "notes": [],
        "loads": ["raw.orders"],
        "loadsMore": 0,
    }


class TestReviewDetail:
    def test_an_airflow_row_gets_its_dag_and_loses_protocol_3s_keys(self):
        row = {"tool": "airflow", "pipeline": pipeline("airflow", "daily", ["marts"])}
        protocol.validate("ImpactPipeline", row["pipeline"])
        detail = legacy._airflow_detail(row)
        assert detail["dag"] == "daily" and detail["tasks"] == ["marts"]
        assert "tool" not in detail and "pipeline" not in detail
        fitted = legacy.fit(V2_DEFS, "ImpactAirflow", detail)
        validate_v2("ImpactAirflow", fitted)
        assert "loads" not in fitted and "loadsMore" not in fitted
        assert fitted["operator"] == "SQLExecuteQueryOperator"

    def test_what_is_outside_the_workspace_is_protocol_2s_outside_the_project(self):
        """Protocol 3 renamed it when files beside the project came to be reviewed (U3)."""
        review = legacy._review({"impacted": [], "outsideWorkspace": 3}, None)
        assert review["outsideProject"] == 3

    def test_another_row_has_none(self):
        assert legacy._airflow_detail({"tool": "airflow", "pipeline": None}) is None
        dagster = {"tool": "dagster", "pipeline": pipeline("dagster", "nightly", [])}
        assert legacy._airflow_detail(dagster) is None
        assert legacy._airflow_detail({"tool": None}) is None


class TestTheServersAnswer:
    """``LineagePilotServer.answer``: the version the client negotiated decides."""

    def server(self, version):
        server = LineagePilotServer()
        server.protocol_version = version
        server.context = None
        return server

    def test_protocol_3_is_sent_as_it_is_built(self):
        result = graph_result(edge(TASK, ORDERS, confidence="observed"))
        assert self.server(3).answer("lineage/graph", result) is result

    def test_protocol_2_is_fitted(self):
        result = graph_result(edge(TASK, ORDERS, confidence="observed"))
        assert self.server(2).answer("lineage/graph", result)["edges"] == []

    def test_what_protocol_2_cannot_say_is_a_protocol_mismatch(self):
        result = graph_result()
        result["direction"] = "sideways"
        with pytest.raises(JsonRpcServerError) as raised:
            self.server(2).answer("lineage/graph", result)
        assert raised.value.code == protocol.ErrorCode.PROTOCOL_MISMATCH
        assert str(raised.value.message) == (
            "lineage/graph: this answer cannot be given in protocol 2; update LineagePilot"
        )
