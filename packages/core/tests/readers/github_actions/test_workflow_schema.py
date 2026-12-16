"""Every workflow the tests read is one GitHub would take (design D-r): each is validated against
SchemaStore's schema of a workflow file, pinned by commit and hash and kept in the fixtures."""

from __future__ import annotations

import hashlib
import json
from functools import cache
from pathlib import Path

import pytest
from github_patterns import SUPPORTED, UNKNOWN
from github_support import write
from jsonschema import Draft7Validator

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.yaml_values import Value, from_yaml

SCHEMA = (
    Path(__file__).parents[2] / "fixtures" / "github_actions" / "schema" / "github-workflow.json"
)
SHOP = Path(__file__).parents[5] / "fixtures" / "impact-shop"
WORKFLOWS = "**/.github/workflows/*.yml"
# One of the unknowns is a file that cannot be parsed
PARSED = {k: v for k, v in (SUPPORTED | UNKNOWN).items() if k != "YAML that cannot be parsed"}


@cache
def validator() -> Draft7Validator:
    schema = json.loads(SCHEMA.read_bytes())
    Draft7Validator.check_schema(schema)
    return Draft7Validator(schema)


def plain(value: Value):
    """As the reader reads it: YAML 1.2's core schema, where ``on`` is a string."""
    if isinstance(value.value, dict):
        return {key: plain(v) for key, v in value.mapping.items()}
    return [plain(v) for v in value.items] if isinstance(value.value, list) else value.value


def errors(path: Path) -> list[str]:
    node = safe_yaml.compose(path.read_bytes(), 100_000, core=True)
    found = validator().iter_errors(plain(from_yaml(node, path.name)))
    return [f"{path.name}: {'/'.join(map(str, e.absolute_path))}: {e.message[:200]}" for e in found]


def test_the_schema_is_the_one_the_design_pins():
    provenance = json.loads((SCHEMA.parent / "PROVENANCE.json").read_text(encoding="utf-8"))
    assert hashlib.sha256(SCHEMA.read_bytes()).hexdigest() == provenance["sha256"]
    assert (
        provenance["commit"].startswith("a59b634") and provenance["commit"] in provenance["source"]
    )


def test_impact_shops_workflows_are_valid():
    files = sorted(SHOP.glob(WORKFLOWS))
    assert [f.name for f in files] == ["build.yml", "checks.yml", "nightly.yml", "rebuild.yml"]
    assert [e for f in files for e in errors(f)] == []


@pytest.mark.parametrize("name", list(PARSED))
def test_the_pattern_is_a_valid_workflow(tmp_path, name):
    write(tmp_path, PARSED[name].files)
    files = sorted(tmp_path.glob(WORKFLOWS))
    assert files and [e for f in files for e in errors(f)] == []


def test_a_workflow_that_is_not_valid_is_told(tmp_path):
    write(tmp_path, {"x.yml": "on: push\njobs: {build: {steps: [{run: dbt run}]}}\n"})
    assert errors(tmp_path / "x.yml")
