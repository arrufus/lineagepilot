"""Every OpenLineage file the tests read is one OpenLineage's client could have written: each
fixture's events are validated against the spec at the pin, 2-0-2, and each facet the reader reads
against its own facet's schema, kept in the fixtures with their hashes; and so is each event a test
writes (``openlineage_support.write``). The ``$ref``s between them are resolved to the vendored
files alone: a ref to anything else fails the test, and nothing is ever fetched."""

from __future__ import annotations

import hashlib
import json
import socket
import urllib.request

import pytest
from jsonschema import Draft202012Validator
from openlineage_support import (
    FIXTURES,
    POSTGRES,
    SCHEMA,
    SCHEMAS,
    airflow_task,
    dataset,
    dataset_event,
    file_errors,
    job_event,
    job_type,
    parent,
    registry,
    run_event,
    schema_errors,
    table,
    write,
)
from referencing.exceptions import Unresolvable
from support import IMPACT_SHOP, OPENLINEAGE_FOLDERS

# The design's own pin of the spec (design_next_phase section 7.1, the mapping note's Versions)
SPEC_SHA256 = "69f68bee00b9beac88a87059c0102410e7bb05f3f43c46d02a0409831eceb0d2"


def test_the_schemas_are_the_ones_the_design_pins():
    provenance = json.loads((SCHEMA / "PROVENANCE.json").read_text(encoding="utf-8"))
    assert provenance["version"] == "1.55.0" and "1.55.0" in provenance["source"]
    assert sorted(provenance["files"]) == sorted(SCHEMAS)
    for name, pinned in provenance["files"].items():
        data = (SCHEMA / name).read_bytes()
        assert hashlib.sha256(data).hexdigest() == pinned["sha256"], name
        assert json.loads(data)["$id"] == pinned["id"], name
    assert provenance["files"]["OpenLineage.json"]["sha256"] == SPEC_SHA256
    # The facets the reader reads, at the versions the design names
    assert [provenance["files"][f]["id"].split("/")[-2] for f in SCHEMAS[1:]] == [
        "1-2-0",
        "1-0-1",
        "2-0-4",
    ]
    licence = (SCHEMA / "LICENSE").read_text(encoding="utf-8")
    assert "Apache License" in licence and "Version 2.0" in licence


def test_every_fixture_file_is_valid():
    files = sorted(
        p for p in FIXTURES.rglob("*") if p.is_file() and p.suffix in (".json", ".jsonl")
    )
    files = [p for p in files if SCHEMA not in p.parents]
    assert [p.relative_to(FIXTURES).as_posix() for p in files] == [
        "platforms/athena.openlineage.json",
        "platforms/bigquery.openlineage.json",
        "platforms/databricks_provider.openlineage.json",
        "platforms/databricks_unity_catalog.openlineage.json",
        "platforms/fabric.openlineage.json",
        "platforms/hive.openlineage.json",
        "platforms/postgres.openlineage.json",
        "platforms/redshift.openlineage.json",
        "platforms/snowflake.openlineage.json",
        "platforms/snowflake_locator.openlineage.json",
        "platforms/sqlserver.openlineage.json",
        "platforms/trino.openlineage.json",
    ]
    # And the impact shop's own (task 11.7)
    shop = sorted(
        p
        for folder in OPENLINEAGE_FOLDERS
        for p in (IMPACT_SHOP / folder).rglob("*")
        if p.is_file()
    )
    assert [p.relative_to(IMPACT_SHOP).as_posix() for p in shop] == [
        "exports/orders.openlineage.json",
        "openlineage/ingest.jsonl",
        "openlineage/spark.jsonl",
    ]
    files += shop
    assert [e for p in files for e in file_errors(p.read_text(encoding="utf-8"), p.name)] == []


def test_the_events_the_tests_build_are_valid():
    events = [
        run_event("a", [table("db.s.t")], [dataset("s3://b", "k", (POSTGRES, "db.s.u"))]),
        run_event("a.b", run_facets={"parent": parent("default", "a", ("default", "a"))}),
        job_event("a", [table("db.s.t")], job_facets={"jobType": job_type("PYTHON", "JOB")}),
        dataset_event(dataset("s3://b", "k", (POSTGRES, "db.s.t"))),
        airflow_task("ingest", "load_orders", [], [table("db.s.t")]),
    ]
    assert [e for event in events for e in schema_errors(event)] == []


def _without(value, *path):
    """A copy of ``value`` without the key at ``path``."""
    value = json.loads(json.dumps(value))
    holder = value
    for key in path[:-1]:
        holder = holder[key]
    del holder[path[-1]]
    return value


RUN = run_event(
    "a.b",
    [table("db.s.t")],
    [dataset("s3://b", "k", (POSTGRES, "db.s.u"))],
    run_facets={"parent": parent("default", "a", ("default", "a"))},
    job_facets={"jobType": job_type("AIRFLOW")},
)


@pytest.mark.parametrize(
    "event",
    [
        _without(RUN, "eventTime"),
        _without(RUN, "run", "runId"),
        {**RUN, "run": {**RUN["run"], "runId": "not-a-uuid"}},
        _without(RUN, "job", "name"),
        _without(RUN, "producer"),
        # A facet that is not as its own schema has it
        _without(RUN, "run", "facets", "parent", "job"),
        _without(RUN, "job", "facets", "jobType", "processingType"),
        _without(RUN, "outputs", 0, "facets", "symlinks", "identifiers", 0, "type"),
        # An event of no kind: a dataset event with a job; and inputs that are no list
        {**dataset_event(dataset("s3://b", "k")), "job": {"namespace": "n", "name": "j"}},
        {**job_event("a"), "inputs": "not a list"},
    ],
)
def test_an_event_that_is_not_valid_is_told(event):
    assert schema_errors(event)


def test_a_test_cannot_write_one_unless_it_says_so(tmp_path):
    bad = _without(RUN, "eventTime")
    with pytest.raises(AssertionError):
        write(tmp_path, {"x.openlineage.json": bad})
    write(tmp_path, {"x.openlineage.json": bad}, valid=False)
    assert json.loads((tmp_path / "x.openlineage.json").read_text(encoding="utf-8")) == bad


def test_a_ref_to_anything_else_fails_and_is_never_fetched(monkeypatch):
    """The validator resolves the vendored files' refs among themselves; any other, such as a facet
    that was not vendored, fails here, and no connection is opened for it."""

    def forbidden(*a, **k):
        raise AssertionError("the validator must never fetch a $ref")

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    remote = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json"
    validator = Draft202012Validator({"$ref": remote}, registry=registry())
    with pytest.raises(Unresolvable):
        validator.validate({})
    # The facets' refs to the spec are among the vendored files, so they resolve
    assert schema_errors(RUN) == []
