"""A reader's scan as a file, decoded a batch at a time as it is linked (LP-ey9)."""

from __future__ import annotations

import json
import tracemalloc

import pytest

from lineagepilot_core.readers.common import scan_file
from lineagepilot_core.readers.common.scan_file import (
    Records,
    ScanError,
    ScanFile,
    each,
    strings,
    write_scan,
)

SCAN = {
    "tool": "looker",
    "project": ".",
    "views": [{"name": f"v{n}", "fields": [{"name": "id", "line": n}]} for n in range(50)],
    "paths": ["looker"],
    "problems": [],
    "hashes": {"a.view.lkml": "abc"},
    "annotations": {"tasks": [{"dag_id": "d"}], "file": None},
    "mixed": [1, "two", {"three": 3}, None, [4]],
}


def written(tmp_path, scan, batch_bytes=None) -> ScanFile:
    path = tmp_path / "scan.json"
    write_scan(scan, path, batch_bytes)
    return ScanFile(path.read_bytes())


def decoded(scan: ScanFile) -> dict:
    return {k: list(v) if isinstance(v, Records) else v for k, v in scan.items()}


@pytest.mark.parametrize("batch_bytes", [1, 100, None])
def test_a_scan_is_read_back_as_it_was_written(tmp_path, batch_bytes):
    assert decoded(written(tmp_path, SCAN, batch_bytes)) == SCAN


def test_its_lists_are_records_and_the_rest_is_as_it_was(tmp_path):
    scan = written(tmp_path, SCAN)
    assert isinstance(scan["views"], Records) and len(scan["views"]) == 50
    assert isinstance(scan["paths"], Records) and list(scan["paths"]) == ["looker"]
    # An empty list has no batches: it stays in the header, as a list
    assert scan["problems"] == [] and scan["hashes"] == {"a.view.lkml": "abc"}
    # Lists in a record, or in another value, are plain lists
    assert scan["annotations"]["tasks"] == [{"dag_id": "d"}]
    assert next(iter(scan["views"]))["fields"] == [{"name": "id", "line": 0}]
    assert "views" in scan and "nothing" not in scan and scan.get("nothing") is None
    assert len(scan) == len(SCAN) and set(scan) == set(SCAN)


def test_a_batch_holds_records_up_to_its_size(tmp_path):
    path = tmp_path / "scan.json"
    write_scan({"items": ["x" * 10] * 10, "large": ["y" * 500]}, path, batch_bytes=52)
    header, *lines, end = path.read_bytes().split(b"\n")
    # Four strings of 12 bytes and their commas fit in 52; a record larger than a batch is one
    assert json.loads(header)["sections"] == [["items", 10, 3], ["large", 1, 1]]
    assert [len(json.loads(line)) for line in lines] == [4, 4, 2, 1]
    assert end == b""


def test_only_the_header_is_decoded_until_a_list_is_taken(tmp_path, monkeypatch):
    path = tmp_path / "scan.json"
    write_scan(SCAN, path, batch_bytes=100)
    calls = []
    real = scan_file._decode

    def loads(data):
        calls.append(len(data))
        return real(data)

    monkeypatch.setattr(scan_file, "_decode", loads)
    scan = ScanFile(path.read_bytes())
    assert len(calls) == 1
    views = iter(scan["views"])
    first = next(views)
    assert first["name"] == "v0" and len(calls) == 2  # one batch
    batch = sum(1 for _ in range(10) if next(views)) + 1
    assert len(calls) > 2 and batch == 11
    # Taking them again decodes them again, from the first
    assert [v["name"] for v in scan["views"]] == [f"v{n}" for n in range(50)]


def test_records_taken_one_at_a_time_hold_one_batch_of_them(tmp_path):
    """A linker that does not keep a record holds a batch, not the whole list, decoded."""
    scan = {"records": [{"name": f"record {n}", "values": list(range(20))} for n in range(50_000)]}
    file = written(tmp_path, scan)
    tracemalloc.start()
    try:
        base = tracemalloc.get_traced_memory()[0]
        for _ in file["records"]:
            pass
        one_at_a_time = tracemalloc.get_traced_memory()[1] - base
        tracemalloc.reset_peak()
        base = tracemalloc.get_traced_memory()[0]
        whole = list(file["records"])
        all_at_once = tracemalloc.get_traced_memory()[1] - base
        del whole
    finally:
        tracemalloc.stop()
    assert one_at_a_time * 10 < all_at_once


def test_a_string_orjson_refuses_is_written_too(tmp_path):
    """A lone surrogate, as a file read with surrogate escapes can hold."""
    scan = {"names": ["\ud800", "a"], "head": "\udfff"}
    assert decoded(written(tmp_path, scan)) == scan


@pytest.mark.parametrize(
    ("content", "error"),
    [
        (b"", "it has no header"),
        (b'{"format": 1', "it has no header"),
        (b"{not json\n", "its header is not JSON"),
        (b'{"head": {}, "sections": []}\n', "it is not a scan file of this version"),
        (b'{"format": ["lineagepilot-scan", 2], "head": {}, "sections": []}\n', "version"),
        (b'{"format": ["lineagepilot-scan", 1], "head": [], "sections": []}\n', "not one"),
        (b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": {}}\n', "not one"),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": [["a", 1]]}\n[1]\n',
            "a list in its header is not one",
        ),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": [["a", 1, 2]]}\n[1]\n',
            "a list in its header is not one",
        ),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": [["a", 0, 0]]}\n',
            "a list in its header is not one",
        ),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {"a": 1}, "sections": [["a", 1, 1]]}'
            b"\n[1]\n",
            "a list in its header is not one",
        ),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {}, '
            b'"sections": [["a", 1, 1], ["a", 1, 1]]}\n[1]\n[1]\n',
            "a list in its header is not one",
        ),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": [["a", 1, 1]]}\n',
            "its lines are not the batches its header counts",
        ),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": []}\n[1]\n',
            "its lines are not the batches its header counts",
        ),
        (
            b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": [["a", 1, 1]]}\n[1]',
            "it ends inside a line",
        ),
    ],
)
def test_a_file_that_is_not_one_is_refused(content, error):
    with pytest.raises(ScanError, match=error):
        ScanFile(content)


@pytest.mark.parametrize(
    ("batches", "error"),
    [
        (b"[1, 2\n", "a batch of 'a' is not JSON"),
        (b"{}\n", "a batch of 'a' is not one"),
        (b"[]\n", "a batch of 'a' is not one"),
        (b"[1, 2, 3]\n", "a batch of 'a' is not one"),
        (b"[1]\n", "'a' has fewer records than its count"),
    ],
)
def test_a_batch_that_is_not_one_is_found_as_it_is_taken(batches, error):
    header = b'{"format": ["lineagepilot-scan", 1], "head": {}, "sections": [["a", 2, 1]]}\n'
    scan = ScanFile(header + batches)  # the batches are not decoded yet
    with pytest.raises(ScanError, match=error):
        list(scan["a"])


def test_each_and_strings_take_a_list_from_a_file_or_not(tmp_path):
    scan = written(tmp_path, SCAN)
    for lists in (SCAN, scan):
        assert list(each(lists["mixed"])) == [{"three": 3}]
        assert len(list(each(lists["views"]))) == 50
        assert strings(lists["mixed"]) == ["two"]
        assert strings(lists["paths"]) == ["looker"]
    for value in (None, "views", {"a": 1}, 3):
        assert list(each(value)) == [] and strings(value) == []


def test_the_batch_size_is_read_as_it_is_written(tmp_path, monkeypatch):
    monkeypatch.setattr(scan_file, "BATCH_BYTES", 1)
    path = tmp_path / "scan.json"
    write_scan({"items": [1, 2, 3]}, path)
    assert json.loads(path.read_bytes().split(b"\n")[0])["sections"] == [["items", 3, 3]]


def test_writing_is_atomic(tmp_path, monkeypatch):
    path = tmp_path / "scan.json"
    write_scan({"items": [1]}, path)
    before = path.read_bytes()

    def fails(source, target):
        raise OSError("the disk is full")

    monkeypatch.setattr(scan_file.os, "replace", fails)
    with pytest.raises(OSError):
        write_scan({"items": [2]}, path)
    assert path.read_bytes() == before and sorted(tmp_path.iterdir()) == [path]


def test_records_name_their_list():
    assert repr(Records("views", b"", [], 3)) == "Records('views', 3)"
