"""The LookML parser gives the tree lkml 1.3.7 gives for each fixture file (task 9.1).

lkml's trees are recorded in tests/fixtures/looker/lookml_trees.json by
``scripts/lookml_conformance.py --record``, which CI also runs against lkml itself, with LookML
generated at random. This test needs no lkml.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.readers.looker import lookml

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "looker"
RECORDED = json.loads((FIXTURES / "lookml_trees.json").read_text(encoding="utf-8"))


def comparable(items: tuple[lookml.Item, ...]) -> list[Any]:
    """The form the script records: kind, key, name, line of the key, and value, item by item."""
    out: list[Any] = []
    for item in items:
        if isinstance(item, lookml.Block):
            out.append(["block", item.key, item.name, item.line, comparable(item.items)])
        elif isinstance(item, lookml.Pair):
            out.append(["pair", item.key, item.line, item.value.kind, item.value.text])
        else:
            listed = [
                ["pair", i.key, i.line, i.value.kind, i.value.text]
                if isinstance(i, lookml.Pair)
                else ["value", i.kind, i.text]
                for i in item.items
            ]
            out.append(["list", item.key, item.line, listed])
    return out


def test_every_fixture_file_is_recorded():
    assert sorted(RECORDED) == sorted(p.name for p in (FIXTURES / "lookml").glob("*.lkml"))


@pytest.mark.parametrize("name", sorted(RECORDED))
def test_the_tree_is_lkmls(name):
    text = (FIXTURES / "lookml" / name).read_text(encoding="utf-8")
    assert comparable(lookml.parse(text)) == RECORDED[name]
