"""Every Power BI file the tests read names a schema, and is valid by it (LP-40d).

The fixtures were written by hand, not by Power BI Desktop (LP-253.17), so nothing showed that
Desktop would open them. Microsoft publishes the schemas their ``$schema`` URLs name. They are
pinned by commit and hash in fixtures/powerbi/schema, with every schema they refer to, and each
file is validated against its own, offline."""

from __future__ import annotations

import hashlib
import json
from functools import cache
from pathlib import Path

import pytest
from jsonschema import Draft7Validator
from powerbi_workspace import field, visual, write_report
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT7

SCHEMA = Path(__file__).parents[2] / "fixtures" / "powerbi" / "schema"
PREFIX = "https://developer.microsoft.com/json-schemas/"
FIXTURES = [
    Path(__file__).parents[2] / "fixtures" / "powerbi",
    Path(__file__).parents[5] / "fixtures" / "impact-shop" / "powerbi",
]
# The files of a project, a report and a semantic model that are JSON
SUFFIXES = (".json", ".pbir", ".pbism", ".pbip", ".platform")


def _retrieve(uri: str) -> Resource:
    if not uri.startswith(PREFIX):
        raise LookupError(f"not a pinned schema: {uri}")  # never fetched
    return Resource.from_contents(
        json.loads((SCHEMA / uri.removeprefix(PREFIX)).read_bytes()),
        default_specification=DRAFT7,
    )


@cache
def validator(url: str) -> Draft7Validator:
    assert url.startswith(PREFIX), url
    schema = json.loads((SCHEMA / url.removeprefix(PREFIX)).read_bytes())
    Draft7Validator.check_schema(schema)
    return Draft7Validator(schema, registry=Registry(retrieve=_retrieve))


def named_files(*roots: Path) -> list[Path]:
    """The JSON files below these folders that name a schema, leaving out the schemas."""
    found = []
    for root in roots:
        for path in sorted(root.rglob("*")):
            if path.is_file() and path.name.endswith(SUFFIXES) and SCHEMA not in path.parents:
                data = json.loads(path.read_bytes())
                if isinstance(data, dict) and "$schema" in data:
                    found.append(path)
    return found


def errors(path: Path) -> list[str]:
    data = json.loads(path.read_bytes())
    return [
        f"{path.name}: {'/'.join(map(str, e.absolute_path))}: {e.message[:200]}"
        for e in validator(data["$schema"]).iter_errors(data)
    ]


def test_the_schemas_are_the_ones_pinned():
    provenance = json.loads((SCHEMA / "PROVENANCE.json").read_text(encoding="utf-8"))
    assert provenance["commit"] in provenance["source"]
    pinned = provenance["sha256"]
    on_disk = sorted(str(p.relative_to(SCHEMA).as_posix()) for p in SCHEMA.rglob("*.json"))
    assert sorted(pinned) == [p for p in on_disk if p != "PROVENANCE.json"]
    for name, digest in pinned.items():
        assert hashlib.sha256((SCHEMA / name).read_bytes()).hexdigest() == digest, name


@pytest.mark.parametrize(
    "path",
    named_files(*FIXTURES),
    ids=lambda p: p.relative_to(p.parents[3]).as_posix(),
)
def test_each_fixture_is_valid_by_its_schema(path):
    assert errors(path) == []


def test_every_kind_of_file_the_fixtures_have_is_checked():
    names = {json.loads(p.read_bytes())["$schema"].split("/")[-3] for p in named_files(*FIXTURES)}
    assert names >= {
        "visualContainer",
        "page",
        "pagesMetadata",
        "report",
        "versionMetadata",
        "definitionProperties",
        "pbipProperties",
        "platformProperties",
    }


def test_what_the_tests_helpers_write_is_valid(tmp_path):
    shown = visual(field("orders", "order_id"), field("orders", "Revenue", kind="Measure"))
    write_report(tmp_path, {"p1": {"visuals": [shown]}})
    written = named_files(tmp_path)
    assert {p.name for p in written} == {"definition.pbir", "report.json", "visual.json"}
    assert [e for p in written for e in errors(p)] == []


def test_a_file_that_breaks_its_schema_is_caught(tmp_path):
    broken = {**visual(field("orders", "order_id")), "position": {"x": "left"}}
    write_report(tmp_path, {"p1": {"visuals": [broken]}})
    [path] = [p for p in named_files(tmp_path) if p.name == "visual.json"]
    assert errors(path)
