"""The OpenLineage reader on hostile files (task 11.6's done-when): files and lines over their
caps, a budget for all the files, JSON nested past its limit, bytes that are not UTF-8, ``NaN`` and
duplicate keys, too many events, jobs, datasets and files, links out of the workspace, URLs that
must never be fetched, and names made to become Markdown, HTML or a mention in a review, or too
long to be shown. Each costs what it is, says so, and leaves the rest read."""

from __future__ import annotations

import builtins
import http.client
import io
import json
import os
import re
import socket
import urllib.request

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from markdown_it import MarkdownIt
from openlineage_support import (
    POSTGRES,
    RAW_ORDERS,
    TIME,
    dataset,
    jobs,
    lines,
    linked,
    make_shop,
    ours,
    out,
    parent,
    read,
    run_event,
    table,
    unknowns,
)

from lineagepilot_core.analysis.review import BaseRef, ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import OPENLINEAGE, EdgeKind
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.openlineage import discovery, scan
from lineagepilot_core.readers.openlineage.events import LINE_CAP

FILE = "openlineage/events.jsonl"
NAMED = "events.openlineage.json"
RAW = "impact_shop.main_raw.raw_orders"
LOAD = run_event("load_orders", outputs=[table("impact_shop.main_raw.raw_orders")])
READS = run_event("export_orders", inputs=[table("impact_shop.main.orders")])


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def padded(name: str, size: int) -> str:
    """A run event of about ``size`` bytes, as a facet the reader does not read makes it."""
    padding = {
        "_producer": "https://example.com/padding",
        "_schemaURL": "https://example.com/padding.json#/$defs/Padding",
        "text": "x" * size,
    }
    event = run_event(name, outputs=[table(RAW)])
    event["run"]["facets"] = {"padding": padding}
    return lines(event)


class TestCaps:
    def test_a_file_over_the_cap_is_not_read_and_said(self, shop):
        big = shop / "big.openlineage.json"
        big.write_bytes(b" " * (scan.FILE_CAP + 1))
        found = read(shop, {FILE: lines(LOAD)})
        assert (
            "big.openlineage.json: not read: it is over 16 MB, the cap on one file"
            in (found["problems"])
        )
        assert list(found["hashes"]) == [FILE]
        assert list(jobs(found)) == [("default", "load_orders")]

    def test_the_files_past_the_budget_are_counted(self, shop, monkeypatch):
        monkeypatch.setattr(scan, "TOTAL_BYTES", 2**20)
        files = {f"openlineage/{n}.jsonl": padded(f"load_{n}", 600_000) for n in "abc"}
        found = read(shop, files)
        # The file that crosses the budget is read whole, and each after it is left out
        assert list(found["hashes"]) == ["openlineage/a.jsonl", "openlineage/b.jsonl"]
        assert found["problems"] == ["1 OpenLineage file was not read: over 1 MB was read first"]
        assert {name for _, name in jobs(found)} == {"load_a", "load_b"}

    def test_a_line_over_its_cap_costs_that_line(self, shop):
        text = lines(LOAD) + '{"a": "' + "x" * LINE_CAP + '"}\n' + lines(READS)
        found = read(shop, {FILE: text}, valid=False)
        assert set(jobs(found)) == {("default", "load_orders"), ("default", "export_orders")}
        [unknown] = found["unknowns"]
        assert unknown == {
            "category": "limit",
            "reason": "1 line is not read, the first at line 2: the line is over 4 MB",
            "file": FILE,
            "line": 2,
        }

    def test_too_many_events(self, shop, monkeypatch):
        monkeypatch.setattr(scan, "MAX_EVENTS", 3)
        found = read(
            shop,
            {
                "openlineage/a.jsonl": lines(*(run_event(f"job_{n}") for n in range(4))),
                "openlineage/b.jsonl": lines(LOAD),
            },
        )
        assert [name for _, name in jobs(found)] == ["job_0", "job_1", "job_2"]
        [unknown] = found["unknowns"]
        assert (unknown["category"], unknown["file"], unknown["line"]) == (
            "limit",
            "openlineage/a.jsonl",
            4,
        )
        assert unknown["reason"] == "more than 3 events were read; the rest of the file was not"
        assert found["problems"] == [
            "1 OpenLineage file was not read: over 3 events were read first"
        ]

    def test_too_many_jobs(self, shop, monkeypatch):
        monkeypatch.setattr(scan, "MAX_JOBS", 2)
        found = read(shop, {FILE: lines(*(run_event(f"job_{n}") for n in range(5)))})
        assert len(found["jobs"]) == 2
        assert found["problems"] == [
            "more than 2 OpenLineage jobs were found; 3 more were not read"
        ]
        monkeypatch.setattr(scan, "MAX_JOBS", 4)
        found = read(shop)
        assert found["problems"] == ["more than 4 OpenLineage jobs were found; 1 more was not read"]

    def test_too_many_datasets(self, shop, monkeypatch):
        monkeypatch.setattr(scan, "MAX_DATASETS", 2)
        outputs = [table(f"impact_shop.main_raw.t{n}") for n in range(3)]
        found = read(shop, {FILE: lines(run_event("load", outputs=outputs))})
        [job] = found["jobs"]
        assert len(job["datasets"]) == 2
        assert job["unknowns"] == [
            {
                "category": "limit",
                "reason": "the job names more than 2 datasets; 1 more was not read",
                "file": FILE,
                "line": 1,
            }
        ]

    def test_too_many_files(self, shop, monkeypatch):
        monkeypatch.setattr(discovery, "MAX_FILES", 1)
        found = read(
            shop, {"openlineage/a.jsonl": lines(LOAD), "openlineage/b.jsonl": lines(READS)}
        )
        assert list(found["hashes"]) == ["openlineage/a.jsonl"]
        assert found["problems"] == [
            "more than 1 OpenLineage files were found; the rest were not read"
        ]


class TestNames:
    def test_a_job_s_name_over_the_cap_is_counted_not_read(self, shop):
        long = run_event("j" * 1001, outputs=[table(RAW)])
        graph, found = linked(shop, {FILE: lines(LOAD, long)})
        assert list(jobs(found)) == [("default", "load_orders")]
        assert found["unknowns"] == [
            {
                "category": "limit",
                "reason": (
                    "1 event is of a job whose namespace or name is over 1000 characters, so not "
                    "read"
                ),
                "file": FILE,
                "line": 2,
            }
        ]
        summary = graph.readers[OPENLINEAGE]
        assert (summary.tasks, summary.opaque_tasks) == (1, 1)
        assert all(len(node_id) < 200 for node_id in ours(graph))

    def test_a_dataset_s_name_over_the_cap_is_an_unknown_of_its_job(self, shop):
        event = run_event("load", outputs=[table(RAW), table("t" * 1001)])
        graph, _ = linked(shop, {FILE: lines(event)})
        task = "openlineage:default/load.load"
        assert set(out(graph, task)) == {(EdgeKind.LOADS, RAW_ORDERS)}
        [(subject, label, reason)] = unknowns(graph)
        assert (subject, label) == (task, "limit reached")
        assert reason.startswith(
            f"{FILE}:1: 1 dataset has a namespace or name over 1000 characters, so not read."
        )

    def test_an_id_over_the_protocol_s_cap_is_counted(self, shop):
        # A name of 1000 slashes is 3000 characters escaped in an ID: with its namespace's, over
        # the 4096 an ID may be
        job = run_event("/" * 1000, outputs=[table(RAW)], namespace="/" * 1000)
        graph, _ = linked(shop, {FILE: lines(LOAD, job)})
        assert all(len(node_id) <= 4096 for node_id in graph.nodes)
        summary = graph.readers[OPENLINEAGE]
        assert (summary.tasks, summary.opaque_tasks) == (1, 1)


class TestDecoding:
    def test_a_document_nested_past_the_limit_is_said_wherever_it_is(self, shop):
        deep = "[" * 600 + "]" * 600
        found = read(shop, {NAMED: deep, "openlineage/deep.json": deep}, valid=False)
        assert found["problems"] == [
            f"{NAMED}: not read: the JSON is nested more than 512 deep",
            "openlineage/deep.json: not read: the JSON is nested more than 512 deep",
        ]
        assert found["jobs"] == []

    def test_a_line_nested_past_the_limit_costs_that_line(self, shop):
        deep = '{"a": ' * 600 + "1" + "}" * 600
        found = read(shop, {FILE: lines(LOAD) + deep + "\n" + lines(READS)}, valid=False)
        assert len(found["jobs"]) == 2
        [unknown] = found["unknowns"]
        assert (unknown["category"], unknown["line"]) == ("limit", 2)
        assert unknown["reason"] == (
            "1 line is not read, the first at line 2: the JSON is nested more than 512 deep"
        )

    def test_bytes_that_are_not_utf_8(self, shop):
        bad = b'{"eventTime": "\xff\xfe"}\n'
        files = {FILE: lines(LOAD).encode() + bad + lines(READS).encode(), NAMED: bad}
        found = read(shop, files, valid=False)
        assert len(found["jobs"]) == 2
        [unknown] = found["unknowns"]
        assert (unknown["category"], unknown["file"], unknown["line"]) == ("syntax_error", FILE, 2)
        assert unknown["reason"] == "1 line is not read, the first at line 2: it is not UTF-8"
        # A document that is not UTF-8 is not read at all
        assert found["problems"] == [f"{NAMED}: not read: it is not UTF-8"]

    def test_nan_and_duplicate_keys(self, shop):
        """``NaN`` is no time, so the event has none; of a key given twice, the last is read, as
        Python's own JSON reads it."""
        event = json.dumps(run_event("load", outputs=[table("impact_shop.main_raw.raw_customers")]))
        event = event.replace(f'"eventTime": "{TIME}"', '"eventTime": NaN')
        first = json.dumps([table(RAW)])
        text = event[:-1] + f', "outputs": {first}, "size": Infinity}}\n'
        graph, found = linked(shop, {FILE: text}, valid=False)
        assert found["dates"] == {FILE: None}
        assert set(out(graph, "openlineage:default/load.load")) == {(EdgeKind.LOADS, RAW_ORDERS)}

    def test_a_reader_failure_costs_one_file(self, shop, monkeypatch):
        real = scan._Reading._value

        def failing(self, file, line, value):
            if file.path == "openlineage/a.jsonl":
                raise RecursionError
            return real(self, file, line, value)

        monkeypatch.setattr(scan._Reading, "_value", failing)
        found = read(
            shop, {"openlineage/a.jsonl": lines(LOAD), "openlineage/b.jsonl": lines(READS)}
        )
        assert found["problems"] == [
            "openlineage/a.jsonl: the reader failed on this file: RecursionError"
        ]
        assert list(jobs(found)) == [("default", "export_orders")]


class TestTheWorkspace:
    def test_a_file_that_links_out_is_said_and_never_opened(self, shop, tmp_path, monkeypatch):
        outside = tmp_path / "outside"
        outside.mkdir()
        (outside / "events.jsonl").write_text(lines(LOAD), encoding="utf-8")
        (shop / "openlineage").mkdir()
        (shop / FILE).symlink_to(outside / "events.jsonl")
        # A folder that links out is not gone into, so what is in it is not seen at all
        (shop / "lake").symlink_to(outside, target_is_directory=True)
        (outside / "openlineage").mkdir()
        (outside / "openlineage" / "more.jsonl").write_text(lines(READS), encoding="utf-8")
        opened: list[str] = []
        real_open, real_os_open = builtins.open, os.open

        def spy_open(file, *a, **k):
            opened.append(os.fspath(file) if not isinstance(file, int) else str(file))
            return real_open(file, *a, **k)

        def spy_os_open(path, *a, **k):
            opened.append(os.fspath(path))
            return real_os_open(path, *a, **k)

        monkeypatch.setattr(builtins, "open", spy_open)
        monkeypatch.setattr(io, "open", spy_open)
        monkeypatch.setattr(os, "open", spy_os_open)
        try:
            found = read(shop)
        finally:
            monkeypatch.undo()
        assert found["problems"] == [f"{FILE}: not read: it leads out of the workspace"]
        assert found["hashes"] == {} and found["jobs"] == []
        real = os.path.realpath(outside)
        assert not [p for p in opened if os.path.realpath(p).startswith(real)]

    def test_hidden_files_and_folders_are_not_read(self, shop):
        found = read(
            shop,
            {
                ".hidden/events.openlineage.json": lines(LOAD),
                "openlineage/.events.jsonl": lines(LOAD),
                ".openlineage/events.jsonl": lines(LOAD),
                FILE: lines(READS),
            },
        )
        assert list(found["hashes"]) == [FILE]
        assert found["problems"] == []

    def test_no_url_is_ever_fetched(self, shop, monkeypatch):
        """Every event names its spec's schema, and each facet its own, by URL: they are data."""

        def forbidden(*a, **k):
            raise AssertionError("the reader must never open a connection")

        for name in ("socket", "create_connection", "getaddrinfo"):
            monkeypatch.setattr(socket, name, forbidden)
        monkeypatch.setattr(urllib.request, "urlopen", forbidden)
        monkeypatch.setattr(http.client.HTTPConnection, "connect", forbidden)
        event = run_event(
            "ingest.load",
            outputs=[
                dataset(
                    "s3://shop-lake",
                    "raw/customers",
                    (POSTGRES, "impact_shop.main_raw.raw_customers"),
                )
            ],
            run_facets={"parent": parent("default", "ingest", ("default", "ingest"))},
        )
        event["producer"] = "https://example.com/producer?fetch=me"
        event["run"]["facets"]["parent"]["_schemaURL"] = "http://127.0.0.1:9/never.json"
        try:
            graph, found = linked(shop, {FILE: lines(event)}, valid=False)
        finally:
            monkeypatch.undo()
        assert list(jobs(found)) == [("default", "ingest.load")]
        assert "openlineage:default/ingest.load" in graph.nodes


# How GitHub reads the review: CommonMark with raw HTML, and tables (as LP-SEC-02's tests parse it)
GFM = MarkdownIt("commonmark").enable(["table", "strikethrough"])
LINKING = re.compile(r"@\w|#\d|://|www\.", re.IGNORECASE)
OWN_HTML = re.compile(r"<details><summary>Other changed files \(\d+\)</summary>\n|</details>\n")


def acted_on(markdown: str) -> tuple[list[str], list[str]]:
    """The code spans' contents, and anything outside them that GitHub would act on."""
    codes: list[str] = []
    problems: list[str] = []
    for token in GFM.parse(markdown):
        if token.type == "html_block" and not OWN_HTML.fullmatch(token.content):
            problems.append(f"HTML block {token.content!r}")
        for child in token.children or []:
            if child.type == "code_inline":
                codes.append(child.content)
            elif child.type in ("html_inline", "image", "link_open"):
                problems.append(f"{child.type} {child.content!r}")
            elif child.type == "text" and LINKING.search(child.content):
                problems.append(f"text {child.content!r}")
    return codes, problems


class TestTheReview:
    def test_no_name_becomes_markdown_html_or_a_mention(self, shop):
        """LP-SEC-02: a job's, a namespace's, a dataset's and a file's names, each made to be
        Markdown, HTML, a link, a mention and an issue reference, are code spans in the review."""
        hostile = "@octocat <img src=x onerror=alert(1)> [x](https://evil.example) #12 *b* | c"
        file = "openlineage/@octocat #1 [x](y).jsonl"
        reads = run_event(
            hostile,
            inputs=[table("impact_shop.main.orders")],
            # A dataset whose symlinks are two different relations: an unknown that names it
            outputs=[
                dataset(
                    "s3://lake",
                    f"<b>{hostile}</b>",
                    (POSTGRES, "impact_shop.main_raw.raw_orders"),
                    (POSTGRES, "impact_shop.main_raw.raw_customers"),
                )
            ],
            namespace="<script>@team</script>",
        )
        root = shop
        graph, _ = linked(root, {file: lines(reads)})
        assert len(ours(graph)) == 2 and len(unknowns(graph)) == 1
        changed = [ChangedFile("models/marts/orders.sql", FileStatus.MODIFIED)]
        review = review_changes(graph, changed, read_project(root), base=BaseRef("main", "0" * 40))
        markdown = review["markdown"]
        assert "#### OpenLineage (1 task in 1 pipeline)" in markdown
        codes, problems = acted_on(markdown)
        assert problems == []
        assert any(hostile in code for code in codes)
        assert any(file in code for code in codes)


# Any bytes at all (task 12.3, LP-257.3.1)


_PIECES = [
    b" ",
    b"\n",
    b"\r\n",
    b"\0",
    b"\xff",
    b"\xc3",
    b'"',
    b"\\",
    b"{",
    b"}",
    b"[",
    b"]",
    b":",
    b",",
    b"1",
    b"NaN",
    b'"eventTime"',
    b'"eventTime": "t"',
    b'{"eventTime": "t"}',
    b"[" * 30,
]


@settings(max_examples=300, deadline=None)
@given(
    st.lists(st.sampled_from(_PIECES), max_size=80).map(b"".join) | st.binary(max_size=300),
    st.booleans(),
)
def test_any_bytes_are_values_or_undecoded_at_one_of_their_lines(data, json_lines):
    """A file decodes to values, or to ``Undecoded`` parts, each at a line it has: nothing is
    raised, and a reason never quotes the file."""
    from lineagepilot_core.readers.openlineage.events import Decoded, Undecoded

    decoded = Decoded(data, json_lines, 1_000)
    count = data.count(b"\n") + 1
    if decoded.error is not None:
        assert 1 <= decoded.error.line <= count
        assert len(decoded.error.reason) <= 200
    for line, value in decoded.items():
        assert 1 <= line <= count
        if isinstance(value, Undecoded):
            assert len(value.reason) <= 200
