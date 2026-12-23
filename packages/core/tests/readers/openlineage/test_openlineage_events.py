"""What the OpenLineage reader reads in a file's events (task 11.6): one event, a list of them, or
one a line; each kind of event; the facets ``parent``, ``symlinks`` and ``jobType``; each job's
datasets as the union of its events', with the newest ``eventTime`` of each; and the spec's other
versions."""

from __future__ import annotations

import datetime
import json

import pytest
from openlineage_support import (
    DATASET,
    JOB,
    POSTGRES,
    PRODUCER,
    RUN,
    dataset,
    dataset_event,
    job_event,
    job_type,
    jobs,
    lines,
    parent,
    read,
    run_event,
    table,
)

from lineagepilot_core.readers.openlineage.events import (
    Decoded,
    Undecoded,
    event_time,
    kind_of,
    spec_version,
    stated,
)

FILE = "openlineage/events.jsonl"
ORDERS = table("impact_shop.main_raw.raw_orders")
CUSTOMERS = table("impact_shop.main_raw.raw_customers")


def evidence(scan, job=("default", "load"), direction="output", name=None):
    """A dataset's evidence in a job: each file and kind of event, with its line and time."""
    found = jobs(scan)[job]["datasets"]
    data = next(
        d for d in found if d["direction"] == direction and (name is None or d["name"] == name)
    )
    return [(e["file"], e["kind"], e["line"], e["time"]) for e in data["evidence"]]


class TestDecoding:
    def test_one_event_a_list_or_one_a_line(self):
        event = run_event("a")
        for data, json_lines in [
            (json.dumps(event), False),
            (json.dumps([event, event]), False),
            (lines(event, event), True),
        ]:
            values = [v for _, v in Decoded(data.encode(), json_lines, 2**20).items()]
            assert values and all(v == event for v in values)

    def test_the_file_transport_s_events_in_a_json_file(self):
        """The client's file transport appends an event a line, to a file of any name."""
        decoded = Decoded(lines(run_event("a"), run_event("b")).encode(), False, 2**20)
        assert [v["job"]["name"] for _, v in decoded.items()] == ["a", "b"]

    def test_each_value_has_its_line(self):
        text = "\n" + json.dumps(run_event("a")) + "\n\n" + json.dumps(run_event("b")) + "\n"
        assert [line for line, _ in Decoded(text.encode(), True, 2**20).items()] == [2, 4]
        document = json.dumps(
            [run_event("a"), run_event("b", time="2026-12-21T00:00:00Z")], indent=2
        )
        found = [line for line, _ in Decoded(document.encode(), False, 2**20).items()]
        assert found[0] < found[1] and found[0] > 1

    def test_a_line_that_is_not_json_is_said_and_the_rest_read(self):
        text = lines(run_event("a")) + "{not json\n" + lines(run_event("b"))
        found = list(Decoded(text.encode(), True, 2**20).items())
        assert [type(v) for _, v in found] == [dict, Undecoded, dict]
        assert found[1][1].line == 2 and found[1][1].reason.startswith("it is not JSON")

    def test_a_document_that_is_no_event(self):
        assert Decoded(b"3", False, 100).error.reason == "it is not an event, or a list of events"
        assert Decoded(b"[1, 2", False, 100).error is not None


class TestVersions:
    @pytest.mark.parametrize(
        "url, version",
        [
            (RUN, (2, 0, 2)),
            (JOB, (2, 0, 2)),
            (DATASET, (2, 0, 2)),
            ("https://openlineage.io/spec/1-0-5/OpenLineage.json#/definitions/RunEvent", (1, 0, 5)),
            ("http://openlineage.io/spec/2-1-0/OpenLineage.json", (2, 1, 0)),
            ("HTTPS://OpenLineage.io/spec/3-0-0/OpenLineage.json#/$defs/RunEvent", (3, 0, 0)),
            ("https://example.com/spec/2-0-2/OpenLineage.json", None),
            ("https://openlineage.io/spec/facets/1-2-0/ParentRunFacet.json", None),
            ("https://openlineage.io/spec/2-0-2/OpenLineage.json.evil", None),
            (None, None),
            (3, None),
        ],
    )
    def test_the_spec_an_event_names(self, url, version):
        assert spec_version({"schemaURL": url}) == version

    def test_another_major_version_is_an_unknown_that_names_it(self, tmp_path):
        newer = {**run_event("load", [], [ORDERS]), "schemaURL": RUN.replace("2-0-2", "3-0-0")}
        scan = read(tmp_path, {FILE: lines(run_event("first"), newer, newer)}, valid=False)
        assert ("default", "load") not in jobs(scan)
        (unknown,) = scan["unknowns"]
        assert unknown["category"] == "format_version" and unknown["line"] == 2
        assert unknown["reason"] == (
            "2 events are of OpenLineage's spec 3-0-0, of major version 3, which is not read: "
            "the reader reads major versions 1 and 2"
        )

    def test_a_newer_minor_version_is_read_and_its_new_keys_ignored(self, tmp_path):
        event = {
            **run_event("load", [], [ORDERS]),
            "schemaURL": RUN.replace("2-0-2", "2-7-1"),
            "aKeyFromLater": {"x": 1},
        }
        event["job"]["facets"] = {"jobType": {**job_type("SPARK"), "newField": "x"}}
        scan = read(tmp_path, {FILE: lines(event)}, valid=False)
        assert jobs(scan)[("default", "load")]["integration"] == "SPARK"
        assert scan["unknowns"] == [] and scan["problems"] == []

    def test_an_older_major_version_is_read(self, tmp_path):
        event = {**run_event("load", [], [ORDERS]), "schemaURL": RUN.replace("2-0-2", "1-0-5")}
        assert ("default", "load") in jobs(read(tmp_path, {FILE: lines(event)}, valid=False))


class TestWhichFilesAreRead:
    def test_the_first_event_must_have_an_openlineage_schema_url(self, tmp_path):
        """D-ah. In a folder named openlineage any JSON file may be there, so one that is not
        OpenLineage's is passed over; a file named as one says why it is not read."""
        other = json.dumps({"name": "a config file", "eventTime": "x"})
        files = {
            "openlineage/config.json": other,
            "exports/x.openlineage.json": other,
            "openlineage/later.jsonl": lines({"no": "schemaURL"}, run_event("load", [], [ORDERS])),
        }
        scan = read(tmp_path, files, valid=False)
        assert scan["files"] == {"candidates": 3, "read": 0}
        assert scan["jobs"] == []
        assert scan["problems"] == [
            "exports/x.openlineage.json: not read: its first event has no OpenLineage schemaURL"
        ]
        assert list(scan["hashes"]) == ["exports/x.openlineage.json"]

    def test_an_event_after_the_first_with_no_schema_url_is_an_unknown(self, tmp_path):
        missing = {k: v for k, v in run_event("other", [], [ORDERS]).items() if k != "schemaURL"}
        scan = read(tmp_path, {FILE: lines(run_event("load", [], [ORDERS]), missing)}, valid=False)
        assert list(jobs(scan)) == [("default", "load")]
        (unknown,) = scan["unknowns"]
        assert (unknown["category"], unknown["line"]) == ("format_version", 2)
        assert unknown["reason"] == "1 event has no OpenLineage schemaURL, so not read"

    def test_an_object_that_is_no_event_is_an_unknown(self, tmp_path):
        no_job = {"schemaURL": RUN, "eventTime": "2026-12-20T00:00:00Z", "run": {"runId": "x"}}
        nameless = {**run_event("x"), "job": {"namespace": "default"}}
        text = lines(run_event("load"), no_job, nameless, [1, 2], "text")
        scan = read(tmp_path, {FILE: text}, valid=False)
        (unknown,) = scan["unknowns"]
        assert (unknown["category"], unknown["line"]) == ("syntax_error", 2)
        assert unknown["reason"] == (
            "4 objects are not a run, job or dataset event of OpenLineage's, so not read"
        )


class TestEvents:
    def test_a_run_event_is_observed_and_a_job_event_declared(self, tmp_path):
        files = {
            "openlineage/runs.jsonl": lines(run_event("load", [], [ORDERS])),
            "openlineage/jobs.json": job_event("load", [], [ORDERS], time="2026-12-19T00:00:00Z"),
        }
        # In a JSON document, an event's line is that of its eventTime
        assert evidence(read(tmp_path, files)) == [
            ("openlineage/jobs.json", "job", 2, "2026-12-19T00:00:00Z"),
            ("openlineage/runs.jsonl", "run", 1, "2026-12-20T10:00:00Z"),
        ]

    @pytest.mark.parametrize("kind", ["START", "RUNNING", "COMPLETE", "ABORT", "FAIL", "OTHER"])
    def test_a_run_event_of_any_type_is_read(self, kind, tmp_path):
        """A START often names what a COMPLETE does not repeat."""
        scan = read(tmp_path, {FILE: lines(run_event("load", [], [ORDERS], event_type=kind))})
        assert [k for _, k, _, _ in evidence(scan)] == ["run"]

    def test_each_job_s_datasets_are_the_union_of_its_events(self, tmp_path):
        start = run_event("load", [CUSTOMERS], [], event_type="START", time="2026-12-20T01:00:00Z")
        complete = run_event("load", [], [ORDERS], time="2026-12-20T02:00:00Z")
        scan = read(tmp_path, {FILE: lines(start, complete)})
        found = jobs(scan)[("default", "load")]["datasets"]
        assert [(d["direction"], d["name"]) for d in found] == [
            ("input", "impact_shop.main_raw.raw_customers"),
            ("output", "impact_shop.main_raw.raw_orders"),
        ]

    def test_the_evidence_is_the_newest_event_that_showed_it(self, tmp_path):
        """In each file: its line and its time, whatever order the file has them in."""
        newer = run_event("load", [], [ORDERS], time="2026-12-21T00:00:00Z")
        older = run_event("load", [], [ORDERS], time="2026-12-20T00:00:00+02:00")
        undated = {**run_event("load", [], [ORDERS]), "eventTime": "yesterday"}
        files = {
            "openlineage/a.jsonl": lines(older, newer, undated),
            "openlineage/b.jsonl": lines(older),
        }
        scan = read(tmp_path, files, valid=False)
        assert evidence(scan) == [
            ("openlineage/a.jsonl", "run", 2, "2026-12-21T00:00:00Z"),
            ("openlineage/b.jsonl", "run", 1, "2026-12-19T22:00:00Z"),
        ]
        # Each file's newest event, for the review
        assert scan["dates"] == {
            "openlineage/a.jsonl": "2026-12-21T00:00:00Z",
            "openlineage/b.jsonl": "2026-12-19T22:00:00Z",
        }
        assert jobs(scan)[("default", "load")]["files"] == [
            {"file": "openlineage/a.jsonl", "time": "2026-12-21T00:00:00Z"},
            {"file": "openlineage/b.jsonl", "time": "2026-12-19T22:00:00Z"},
        ]

    def test_a_file_with_no_dated_event(self, tmp_path):
        undated = {**run_event("load", [], [ORDERS]), "eventTime": 3}
        scan = read(tmp_path, {FILE: lines(undated)}, valid=False)
        assert scan["dates"] == {FILE: None} and evidence(scan) == [(FILE, "run", 1, None)]

    def test_a_dataset_event_s_symlinks_apply_to_the_same_dataset_in_its_file(self, tmp_path):
        """It declares a dataset with no job, so no edge; its symlinks are the dataset's in the
        file's job and run events, and in no other file's."""
        path = dataset("s3://lake", "raw/orders")
        linked = dataset("s3://lake", "raw/orders", (POSTGRES, "impact_shop.main_raw.raw_orders"))
        files = {
            "openlineage/a.jsonl": lines(dataset_event(linked), run_event("load", [], [path])),
            "openlineage/b.jsonl": lines(run_event("other", [], [path])),
        }
        scan = read(tmp_path, files)
        assert ("s3://lake", "raw/orders") not in {k for k in jobs(scan)}
        (load,) = jobs(scan)[("default", "load")]["datasets"]
        assert load["symlinks"] == [[POSTGRES, "impact_shop.main_raw.raw_orders"]]
        (other,) = jobs(scan)[("default", "other")]["datasets"]
        assert other["symlinks"] == []

    def test_only_a_symlink_to_a_table_is_read(self, tmp_path):
        value = dataset("s3://lake", "raw/orders")
        value["facets"] = {
            "symlinks": {
                "_producer": PRODUCER,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/SymlinksDatasetFacet.json",
                "identifiers": [
                    {"namespace": "hive://m", "name": "main_raw.raw_orders", "type": "TABLE"},
                    {"namespace": "hive://m", "name": "main_raw.v", "type": "VIEW"},
                    {"namespace": "hive://m", "name": "main_raw.lower", "type": "table"},
                    {"namespace": "hive://m", "type": "TABLE"},
                    "not an identifier",
                ],
            }
        }
        scan = read(tmp_path, {FILE: lines(run_event("load", [], [value]))}, valid=False)
        (found,) = jobs(scan)[("default", "load")]["datasets"]
        assert found["symlinks"] == [
            ["hive://m", "main_raw.raw_orders"],
            ["hive://m", "main_raw.lower"],
        ]


class TestJobs:
    def test_the_root_is_the_parent_facet_s_root_or_else_its_job(self, tmp_path):
        """1-2-0's root, which Airflow's provider gives a task's run as its DAG's, and the parent
        alone, as older producers write it."""
        child = run_event(
            "orders_etl.stage.count_orders",
            run_facets={"parent": parent("default", "orders_etl.stage", ("default", "orders_etl"))},
        )
        older = run_event(
            "orders_etl.count", run_facets={"parent": parent("default", "orders_etl")}
        )
        alone = run_event("load_orders")
        scan = read(tmp_path, {FILE: lines(child, older, alone)})
        found = jobs(scan)
        assert found[("default", "orders_etl.stage.count_orders")]["root"] == [
            "default",
            "orders_etl",
        ]
        assert found[("default", "orders_etl.count")]["root"] == ["default", "orders_etl"]
        assert found[("default", "load_orders")]["root"] is None

    def test_the_newest_event_s_root_and_job_type(self, tmp_path):
        first = run_event(
            "job",
            run_facets={"parent": parent("default", "old_root")},
            job_facets={"jobType": job_type("SPARK", "JOB")},
            time="2026-12-21T00:00:00Z",
        )
        second = run_event(
            "job",
            run_facets={"parent": parent("default", "new_root")},
            job_facets={"jobType": job_type("FLINK", "JOB")},
            time="2026-12-20T00:00:00Z",
        )
        found = jobs(read(tmp_path, {FILE: lines(second, first)}))[("default", "job")]
        assert (found["root"], found["integration"]) == (["default", "old_root"], "SPARK")

    def test_a_job_of_the_dbt_integration_is_counted_not_read(self, tmp_path):
        """D-ai: the manifest already says what dbt builds."""
        dbt = run_event(
            "shop.model.orders", [], [ORDERS], job_facets={"jobType": job_type("DBT", "MODEL")}
        )
        scan = read(tmp_path, {FILE: lines(dbt, dbt, run_event("load", [], [ORDERS]))})
        assert list(jobs(scan)) == [("default", "load")]
        assert scan["dbt_jobs"] == 1
        assert scan["problems"] == [
            "1 job is of OpenLineage's dbt integration, counted, not read: the manifest says "
            "what dbt builds"
        ]


class TestTimes:
    @pytest.mark.parametrize(
        "value, expected",
        [
            ("2026-12-20T10:00:00Z", "2026-12-20T10:00:00Z"),
            ("2026-12-20T10:00:00.123Z", "2026-12-20T10:00:00Z"),
            # The Java client's nine digits of a second, which Python 3.10 cannot parse itself
            ("2026-12-20T10:00:00.123456789Z", "2026-12-20T10:00:00Z"),
            ("2026-12-20T12:00:00+02:00", "2026-12-20T10:00:00Z"),
            ("2026-12-20T05:30:00-0430", "2026-12-20T10:00:00Z"),
            ("2026-12-20 10:00:00", "2026-12-20T10:00:00Z"),  # no offset: UTC
            ("2026-12-20T10:00", "2026-12-20T10:00:00Z"),
            ("2026-13-20T10:00:00Z", None),
            ("2026-12-20", None),
            ("yesterday", None),
            ("", None),
            (1766224800, None),
            ("2" * 100, None),
        ],
    )
    def test_an_event_time(self, value, expected):
        assert stated(event_time(value)) == expected

    def test_a_time_is_aware(self):
        assert event_time("2026-12-20T10:00:00Z").tzinfo is not None
        assert event_time("2026-12-20T10:00:00").utcoffset() == datetime.timedelta(0)


@pytest.mark.parametrize(
    "event, kind",
    [
        (run_event("a"), "run"),
        (job_event("a"), "job"),
        (dataset_event(dataset("s3://b", "k")), "dataset"),
        ({"job": {}, "run": 3}, None),
        ({"dataset": {}, "run": {}}, None),
        ({}, None),
    ],
)
def test_the_kind_of_an_event(event, kind):
    assert kind_of(event) == kind
