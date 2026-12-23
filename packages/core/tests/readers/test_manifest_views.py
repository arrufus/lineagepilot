"""Each manifest decoded once for every reader's child process (LP-dbg)."""

from __future__ import annotations

import dataclasses
import json
import os
import threading
import time

import pytest

from lineagepilot_core.readers import child
from lineagepilot_core.readers.common import manifest as m
from lineagepilot_core.readers.common import manifest_views as views
from lineagepilot_core.readers.registry import READERS

MANIFEST = {
    "metadata": {"project_name": "shop", "dbt_version": "1.10.0", "adapter_type": "duckdb"},
    "nodes": {
        "model.shop.orders": {
            "resource_type": "model",
            "name": "orders",
            "package_name": "shop",
            "fqn": ["shop", "marts", "orders"],
            "original_file_path": "models/marts/orders.sql",
            "tags": ["daily"],
            "config": {"materialized": "table", "meta": {"owner": "a"}, "enabled": True},
            "depends_on": {"nodes": ["source.shop.raw.orders"]},
            "alias": "orders",
            "schema": "marts",
            "access": "public",
            "version": 2,
            "latest_version": 2,
        },
        "test.shop.unique_orders_id.abc": {
            "resource_type": "test",
            "name": "unique_orders_id",
            "package_name": "shop",
            "fqn": ["shop", "unique_orders_id"],
            "original_file_path": "models/schema.yml",
            "depends_on": {"nodes": ["model.shop.orders"]},
            "test_metadata": {"name": "unique"},
        },
    },
    "sources": {
        "source.shop.raw.orders": {
            "resource_type": "source",
            "name": "orders",
            "source_name": "raw",
            "package_name": "shop",
            "fqn": ["shop", "raw", "orders"],
            "original_file_path": "models/sources.yml",
            "meta": {"pii": True},
        }
    },
    "selectors": {"nightly": {"name": "nightly", "definition": "tag:daily", "default": True}},
}


@pytest.fixture
def manifest(tmp_path):
    path = tmp_path / "target" / "manifest.json"
    path.parent.mkdir()
    path.write_text(json.dumps(MANIFEST), encoding="utf-8")
    return path


@pytest.fixture
def kept(tmp_path):
    folder = tmp_path / "views"
    views.keep_in(folder)
    yield folder
    views.keep_in(None)


@pytest.fixture
def decodes(monkeypatch):
    """How many times a manifest was decoded whole."""
    count = []
    real = m._json.load_file

    def load_file(path):
        count.append(path)
        return real(path)

    monkeypatch.setattr(m._json, "load_file", load_file)
    return count


def same(a: m.Manifest, b: m.Manifest) -> None:
    assert [dataclasses.asdict(n) for n in a.nodes.values()] == [
        dataclasses.asdict(n) for n in b.nodes.values()
    ]
    assert (a.selectors, a.project_name, a.metadata, a.path) == (
        b.selectors,
        b.project_name,
        b.metadata,
        b.path,
    )
    assert (a.parents, a.children, a.default_selector) == (
        b.parents,
        b.children,
        b.default_selector,
    )


def test_without_a_folder_each_load_decodes_the_manifest(manifest, decodes):
    m.load_manifest(str(manifest))
    m.load_manifest(str(manifest))
    assert len(decodes) == 2


def test_a_view_is_the_manifest_it_was_made_from(manifest, kept, decodes):
    first = m.load_manifest(str(manifest))
    second = m.load_manifest(str(manifest))
    assert len(decodes) == 1 and len(list(kept.glob(f"*{views.SUFFIX}"))) == 1
    same(first, second)
    views.keep_in(None)
    same(m.load_manifest(str(manifest)), second)


def test_a_changed_manifest_is_decoded_again(manifest, kept, decodes):
    m.load_manifest(str(manifest))
    changed = dict(MANIFEST, metadata={**MANIFEST["metadata"], "project_name": "store"})
    manifest.write_text(json.dumps(changed), encoding="utf-8")
    st = manifest.stat()
    os.utime(manifest, ns=(st.st_atime_ns, st.st_mtime_ns + 10**9))
    assert m.load_manifest(str(manifest)).project_name == "store"
    assert len(decodes) == 2


def test_a_view_that_cannot_be_read_is_replaced(manifest, kept, decodes):
    m.load_manifest(str(manifest))
    (view,) = kept.glob(f"*{views.SUFFIX}")
    view.write_text('{"format": 1, "fields": [], "nodes": [[', encoding="utf-8")
    same(m.load_manifest(str(manifest)), m.load_manifest(str(manifest)))
    assert len(decodes) == 2


def test_a_view_of_another_layout_is_not_used(manifest, kept, decodes):
    m.load_manifest(str(manifest))
    (view,) = kept.glob(f"*{views.SUFFIX}")
    data = json.loads(view.read_text(encoding="utf-8"))
    view.write_text(json.dumps({**data, "fields": data["fields"][:-1]}), encoding="utf-8")
    m.load_manifest(str(manifest))
    assert len(decodes) == 2


def test_a_view_larger_than_the_cap_is_not_read(manifest, kept, decodes):
    m.load_manifest(str(manifest))
    (view,) = kept.glob(f"*{views.SUFFIX}")
    made = []
    again = m.manifest_from_dict(MANIFEST, path=str(manifest))
    views.load(str(manifest), lambda: made.append(1) or again, view.stat().st_size - 1)
    assert made == [1]


def test_a_manifest_that_cannot_be_decoded_is_an_error_and_leaves_no_view(tmp_path, kept):
    path = tmp_path / "manifest.json"
    path.write_text("{", encoding="utf-8")
    with pytest.raises(m.ManifestError, match="cannot read the manifest"):
        m.load_manifest(str(path))
    assert not list(kept.glob(f"*{views.SUFFIX}"))


def test_a_manifest_changed_as_it_was_decoded_leaves_no_view(manifest, kept, monkeypatch):
    real = m._json.load_file

    def load_file(path):
        data = real(path)
        st = manifest.stat()
        os.utime(manifest, ns=(st.st_atime_ns, st.st_mtime_ns + 10**9))
        return data

    monkeypatch.setattr(m._json, "load_file", load_file)
    m.load_manifest(str(manifest))
    assert not list(kept.glob(f"*{views.SUFFIX}"))


def test_only_the_most_recently_used_views_are_kept(tmp_path, kept, monkeypatch):
    monkeypatch.setattr(views, "KEEP", 2)
    for name in "abc":
        path = tmp_path / name / "manifest.json"
        path.parent.mkdir()
        path.write_text(json.dumps(MANIFEST), encoding="utf-8")
        m.load_manifest(str(path))
        time.sleep(0.01)  # their times differ, on any file system's clock
    assert len(list(kept.glob(f"*{views.SUFFIX}"))) == 2


def test_a_folder_that_cannot_be_written_to_costs_a_decode(manifest, tmp_path, decodes):
    blocker = tmp_path / "file"
    blocker.write_text("", encoding="utf-8")
    views.keep_in(blocker / "views")  # under a file: never a folder
    try:
        same(m.load_manifest(str(manifest)), m.load_manifest(str(manifest)))
    finally:
        views.keep_in(None)
    assert len(decodes) == 2


def test_a_child_waits_for_the_view_another_is_making(manifest, kept, decodes):
    """Two children reading at once decode the manifest once: the one that finds the lock held
    reads the view the other writes."""
    key = views._key(str(manifest))
    kept.mkdir()
    taken, done = threading.Event(), threading.Event()

    def other():
        with views._locked(kept / f"{key}.lock", time.monotonic() + 5) as held:
            assert held
            taken.set()
            time.sleep(0.3)
            views._write(kept, kept / f"{key}{views.SUFFIX}", views._dump(made, m))
        done.set()

    made = m.manifest_from_dict(MANIFEST, path=str(manifest))
    thread = threading.Thread(target=other)
    thread.start()
    taken.wait(5)
    found = m.load_manifest(str(manifest))
    thread.join(5)
    assert done.is_set() and decodes == []
    same(found, made)


def test_a_child_that_waits_too_long_decodes_it_itself(manifest, kept, decodes, monkeypatch):
    monkeypatch.setattr(views, "WAIT_S", 0.2)
    key = views._key(str(manifest))
    kept.mkdir()
    with views._locked(kept / f"{key}.lock", time.monotonic() + 5) as held:
        assert held
        began = time.monotonic()
        m.load_manifest(str(manifest))
        assert 0.2 <= time.monotonic() - began < 5
    assert len(decodes) == 1
    # It did not hold the lock, so it wrote no view that the other might be writing
    assert not list(kept.glob(f"*{views.SUFFIX}"))


def test_the_child_keeps_views_where_it_is_told(manifest, tmp_path):
    reader = READERS["airflow"]
    body = child.request(
        reader,
        tmp_path,
        tmp_path,
        ["."],
        manifest,
        tmp_path / "out" / "scan.json",
        views=tmp_path / "views",
    )
    assert body["manifestViews"] == str(tmp_path / "views")
    assert "manifestViews" not in child.request(
        reader, tmp_path, tmp_path, ["."], manifest, tmp_path / "out" / "scan.json"
    )
    try:
        child.write_scan_for(body)
        assert views.folder() == tmp_path / "views"
    finally:
        views.keep_in(None)
