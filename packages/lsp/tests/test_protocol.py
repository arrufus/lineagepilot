"""Task 2.3: the shared schema, its generator, and the Python validators it produces."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
from enum import Enum
from typing import Any

import pytest
from conftest import REPO
from lineagepilot_core.analysis.review import FileStatus
from lineagepilot_core.analysis.traversal import Direction, Granularity
from lineagepilot_core.export.graph import ExportFormat
from lineagepilot_core.graph.model import (
    Confidence,
    EdgeKind,
    LineageState,
    NodeKind,
    Origin,
    kind_name,
)

from lineagepilot_lsp import protocol

EXAMPLES = json.loads((REPO / "protocol" / "examples.json").read_text())
SCHEMA = json.loads((REPO / "protocol" / "lineage-protocol.schema.json").read_text())
V2 = json.loads((REPO / "protocol" / "v2" / "lineage-protocol.schema.json").read_text())
V3 = json.loads((REPO / "protocol" / "v3" / "lineage-protocol.schema.json").read_text())


def example(kind: str, match: str) -> dict:
    """The value of the example of a type whose description or JSON contains ``match``."""
    for item in EXAMPLES[kind]:
        if match in item.get("why", "") or match in json.dumps(item["value"]):
            return item["value"]
    raise KeyError(match)


def load_generator():
    spec = importlib.util.spec_from_file_location("generate", REPO / "protocol" / "generate.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["generate"] = module
    spec.loader.exec_module(module)
    return module


generate = load_generator()


@pytest.mark.parametrize("example", EXAMPLES["valid"], ids=lambda e: e["type"])
def test_valid_examples_are_accepted(example):
    protocol.validate(example["type"], example["value"])
    record = protocol.RECORDS.get(example["type"])
    if record is not None:
        built = record.from_json(example["value"])
        assert built.to_json() == example["value"]


@pytest.mark.parametrize("example", EXAMPLES["invalid"], ids=lambda e: e["why"])
def test_invalid_examples_are_rejected(example):
    with pytest.raises(protocol.ValidationError):
        protocol.validate(example["type"], example["value"])


def test_records_build_nested_dataclasses():
    result = protocol.ImpactResult.from_json(example("valid", '"columnLineage": "done"'))
    assert isinstance(result.nodes[0], protocol.ImpactedNode)
    assert result.nodes[0].granularity == "model" and result.counts == {"model": 1}
    location = protocol.Location.from_json(example("valid", '"character": 10'))
    assert isinstance(location.range, protocol.Range) and location.range.start.character == 10
    params = protocol.GraphParams.from_json(example("valid", '"maxNodes": 5000'))
    assert params.max_nodes == 5000 and params.granularity == "column"


def test_errors_name_the_path():
    with pytest.raises(protocol.ValidationError) as e:
        protocol.validate("ImpactResult", example("invalid", "a negative count"))
    assert e.value.path == "ImpactResult.counts.model"
    with pytest.raises(protocol.ValidationError, match="unexpected 'extra'"):
        protocol.GraphParams.from_json(
            {**example("valid", '"depth": 1, "granularity": "model"'), "extra": 1}
        )
    with pytest.raises(protocol.ValidationError, match="must be number"):
        protocol._check({"type": "number"}, float("nan"), "x")
    protocol._check({"type": "number", "maximum": 2}, 1.5, "x")


def test_generated_files_are_up_to_date():
    assert generate.main(["--check"]) == 0


def test_the_generator_rewrites_stale_files(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(generate, "TS_OUT", tmp_path / "protocol.ts")
    monkeypatch.setattr(generate, "PY_OUT", tmp_path / "protocol.py")
    monkeypatch.setattr(generate, "ROOT", tmp_path)
    frozen = tmp_path / "protocol" / "v2" / "lineage-protocol.schema.json"
    frozen.parent.mkdir(parents=True)
    frozen.write_text(json.dumps(V2))
    assert generate.main(["--check"]) == 1
    assert "out of date" in capsys.readouterr().err
    assert generate.main([]) == 0
    assert generate.main(["--check"]) == 0
    assert (tmp_path / "protocol.ts").read_text().startswith("// Generated from")


def schema_with(defs) -> dict:
    return {"$defs": defs, "x-requests": {}, "x-notifications": {}}


@pytest.mark.parametrize(
    "defs, message",
    [
        ({"A": {"type": "string", "pattern": "x"}}, "unsupported keywords ['pattern']"),
        ({"A": {"type": "tuple"}}, "type must be one of"),
        ({"A": {"enum": [1, 2]}}, "only string enums"),
        ({"A": {"$ref": "#/$defs/B"}}, "bad $ref"),
        ({"A": {"$ref": "#/$defs/A", "maxLength": 3}}, "$ref cannot have siblings"),
        (
            {"A": {"type": "object", "properties": {"x": {"type": "string"}}}},
            "additionalProperties to false",
        ),
        (
            {
                "A": {
                    "type": "object",
                    "properties": {},
                    "required": ["x"],
                    "additionalProperties": False,
                }
            },
            "required names unknown properties",
        ),
        ({"A": {"type": "object"}}, "a map needs an additionalProperties schema"),
        (
            {
                "A": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {"x": {"type": "string"}},
                        "additionalProperties": False,
                    },
                }
            },
            "must be named in $defs",
        ),
        ({"A": "string"}, "not a schema object"),
    ],
)
def test_unsupported_schemas_are_refused(tmp_path, monkeypatch, defs, message):
    path = tmp_path / "schema.json"
    path.write_text(json.dumps(schema_with(defs)))
    monkeypatch.setattr(generate, "SCHEMA", path)
    with pytest.raises(generate.SchemaError, match=message.replace("$", r"\$").replace("[", r"\[")):
        generate.load()


def test_methods_must_name_definitions(tmp_path, monkeypatch, capsys):
    for schema, message in [
        (
            {
                "$defs": {},
                "x-requests": {"a/b": {"params": "P", "result": "R"}},
                "x-notifications": {},
            },
            "a/b params",
        ),
        ({"$defs": {}, "x-requests": {}, "x-notifications": {"a/c": "S"}}, "a/c: no $defs entry S"),
    ]:
        path = tmp_path / "schema.json"
        path.write_text(json.dumps(schema))
        monkeypatch.setattr(generate, "SCHEMA", path)
        assert generate.main(["--check"]) == 2
        assert message in capsys.readouterr().err


def test_recursive_definitions_are_refused():
    defs = {
        "A": {"type": "array", "items": {"$ref": "#/$defs/B"}},
        "B": {"type": "array", "items": {"$ref": "#/$defs/A"}},
    }
    with pytest.raises(generate.SchemaError, match="recursive definition"):
        generate.ordered(defs)


def test_zod_for_general_unions():
    assert (
        generate.zod({"anyOf": [{"type": "string"}, {"type": "integer"}]})
        == "z.union([z.string(), z.int()])"
    )
    assert generate.zod({"type": "number", "minimum": 0}) == "z.number().min(0)"
    assert generate.zod({"type": "null"}) == "z.null()"
    assert generate.py_type({"type": "number"}, {}) == "float"


def test_every_method_names_a_record():
    assert "lineage/node" in protocol.REQUESTS
    for method, (params, result) in protocol.REQUESTS.items():
        assert method.startswith("lineage/")
        assert params in protocol.RECORDS and result in protocol.RECORDS
    assert protocol.NOTIFICATIONS == {"lineage/indexUpdated": "Status"}


def _checked(node: Any) -> Any:
    """A schema without its descriptions: what a client's validators check."""
    if isinstance(node, dict):
        return {
            key: _checked(value)
            for key, value in node.items()
            if not (key == "description" and isinstance(value, str))
        }
    if isinstance(node, list):
        return [_checked(value) for value in node]
    return node


class TestProtocol2IsFrozen:
    """protocol/v2/ is protocol 2 as 0.5.1 shipped it (LP-qs3). The extension's validators are
    strict, so a key or a value a client does not know makes it refuse the whole answer: the
    server fits what it sends a protocol 2 client to these definitions (LP-jsw)."""

    def test_the_frozen_schema_is_what_0_5_1_shipped(self):
        content = json.dumps(V2, sort_keys=True).encode()
        expected = "f52f4e8d1f4f4cc09438c0877b94947510b5e8cde8cf9e11fbd6188e5a7bb9d9"
        assert hashlib.sha256(content).hexdigest() == expected

    def test_the_schema_is_protocol_3_beside_protocol_2(self):
        assert SCHEMA["x-protocol-version"] == 3 and SCHEMA["x-protocol-versions"] == [2, 3]
        assert protocol.PROTOCOL_VERSIONS == (2, 3)

    def test_the_server_carries_protocol_2s_definitions(self):
        assert protocol.FROZEN_DEFS == {2: V2["$defs"]}

    def test_protocol_3_answers_every_request_protocol_2_did(self):
        """Only ``lineage/airflow`` is protocol 2's alone; the rest answer with the types they
        did, fitted (``legacy.answer``)."""
        assert set(SCHEMA["x-requests"]) == set(V2["x-requests"])
        for method, pair in SCHEMA["x-requests"].items():
            assert {k: pair[k] for k in ("params", "result")} == {
                k: V2["x-requests"][method][k] for k in ("params", "result")
            }
        assert SCHEMA["x-requests"]["lineage/airflow"].get("until") == 2
        assert SCHEMA["x-notifications"] == V2["x-notifications"]

    def test_a_spoken_version_needs_its_frozen_schema(self, tmp_path, monkeypatch):
        monkeypatch.setattr(generate, "ROOT", tmp_path)
        with pytest.raises(generate.SchemaError, match=r"protocol 2 is spoken, but protocol/v2/"):
            generate.frozen({"x-protocol-versions": [2, 3]})


class TestProtocol3IsFrozen:
    """protocol/v3/ is protocol 3 as 0.6.0 ships it (task 10.9). A shipped client refuses a whole
    answer with a key or a value it does not know, so what comes next is protocol 4."""

    def test_the_frozen_schema_is_what_0_6_0_ships(self):
        content = json.dumps(V3, sort_keys=True).encode()
        expected = "92744bc4ba78da87035559a11c74ef70489eb8a8f7cd4ffb3bcd96d0abfea717"
        assert hashlib.sha256(content).hexdigest() == expected

    def test_the_schema_changes_nothing_but_a_description_while_it_is_protocol_3(self):
        if SCHEMA["x-protocol-version"] == 3:
            assert _checked(SCHEMA) == _checked(V3), "this change needs protocol 4"


# Values protocol 3 has for the readers of phases 10 and 11, which the core does not write yet
# (LP-jsw): a client that knows them already, so a reader adding them changes no protocol
RESERVED = {
    "Confidence": {"observed"},
    "Origin": {"dlt_static", "meltano", "openlineage", "export"},
}


def _enum(name: str) -> set[str]:
    values = SCHEMA["$defs"][name]["enum"]
    assert len(values) == len(set(values)), f"{name} lists a value twice"
    return set(values)


@pytest.mark.parametrize(
    "core",
    [Origin, Confidence, EdgeKind, LineageState, Granularity, FileStatus],
    ids=lambda e: e.__name__,
)
def test_a_core_enum_is_the_schemas(core: type[Enum]):
    """A value only the core has would make the extension refuse whole answers (LP-qs3), and one
    only the schema has is a value nothing sends, unless it is reserved for a reader to come."""
    values = {member.value for member in core}
    assert values <= _enum(core.__name__), "the core writes a value the protocol does not have"
    assert _enum(core.__name__) - values == RESERVED.get(core.__name__, set())


def test_a_reserved_value_is_protocol_3s():
    for name, values in RESERVED.items():
        assert values <= _enum(name) and not values & set(V2["$defs"][name]["enum"])


def test_the_node_kinds_are_what_the_server_writes():
    """Every kind as the core names it, and a column in a graph (``context.node_json``).
    Protocol 2's ``airflow_dag`` and ``airflow_task`` are protocol 1's, which protocol 3 does
    not speak (LP-jsw)."""
    assert _enum("NodeKind") == {kind_name(kind) for kind in NodeKind} | {"column"}
    assert set(V2["$defs"]["NodeKind"]["enum"]) - _enum("NodeKind") == {
        "airflow_dag",
        "airflow_task",
    }


def test_directions_and_export_formats_are_the_cores_and_the_servers_own():
    """``both`` is the server's, for lineage/graph; the PII formats are its own exports."""
    assert _enum("Direction") == {d.value for d in Direction} | {"both"}
    assert _enum("ExportFormat") == {f.value for f in ExportFormat} | {"pii-markdown", "pii-csv"}
