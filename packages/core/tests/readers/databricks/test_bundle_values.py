"""A bundle's values with where each was written, merged as the Databricks CLI merges files
(task 10.4, ``libs/dyn/merge/merge.go`` at ``v1.28.0``)."""

from __future__ import annotations

import pytest
import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common import yaml_values
from lineagepilot_core.readers.databricks.values import MergeError, Value, from_yaml, merge, plain


def read(text: str, file: str = "databricks.yml") -> Value:
    node = safe_yaml.compose(text, core=True)
    assert node is not None
    return from_yaml(node, file)


class TestFromYaml:
    def test_each_value_is_where_it_was_written(self):
        value = read("bundle:\n  name: shop\nresources:\n  jobs:\n    nightly:\n      name: n\n")
        assert plain(value) == {
            "bundle": {"name": "shop"},
            "resources": {"jobs": {"nightly": {"name": "n"}}},
        }
        nightly = value.get("resources", "jobs", "nightly")
        assert nightly is not None and (nightly.file, nightly.line) == ("databricks.yml", 5)
        name = value.get("bundle", "name")
        assert name is not None and (name.text, name.line) == ("shop", 2)

    def test_a_list_item_is_at_its_dash(self):
        value = read("include:\n  - a.yml\n  - b.yml\n")
        include = value.get("include")
        assert include is not None
        assert [(i.text, i.line) for i in include.items] == [("a.yml", 2), ("b.yml", 3)]

    def test_yaml_1_2_as_the_cli_reads_it(self):
        value = read("a: on\nb: yes\nc: true\nd: 0777\ne: 2026-12-14\nf: ~\n")
        assert plain(value) == {
            "a": "on",
            "b": "yes",
            "c": True,
            "d": 777,
            "e": "2026-12-14",
            "f": None,
        }

    def test_merge_keys_and_aliases(self):
        value = read("base: &base\n  timeout: 10\n  retries: 1\njob:\n  <<: *base\n  retries: 3\n")
        assert plain(value.get("job")) == {"timeout": 10, "retries": 3}

    def test_a_key_is_its_text_as_written(self):
        assert plain(read("1: a\ntrue: b\n")) == {"1": "a", "true": "b"}

    def test_a_key_that_is_not_a_string_is_an_error(self):
        with pytest.raises(yaml.YAMLError):
            read("? [a, b]\n: c\n")

    def test_a_tagged_value_the_cli_cannot_use_is_its_text(self):
        assert plain(read("a: !!binary aGk=\n")) == {"a": "aGk="}

    def test_nesting_past_what_python_can_follow_is_too_deep(self, monkeypatch):
        def deep(*_):
            raise RecursionError

        monkeypatch.setattr(yaml_values, "_convert", deep)
        with pytest.raises(safe_yaml.YAMLTooDeep):
            read("a: 1\n")

    def test_nothing_is_none(self):
        assert plain(None) is None

    def test_walk(self):
        value = read("a:\n  b: [1, 2]\n")
        assert sorted(
            str(v.value) for v in value.walk() if not isinstance(v.value, dict | list)
        ) == ["1", "2"]


def v(value, file="a.yml", line=1) -> Value:
    """A value, and what is in it, all in one place."""
    if isinstance(value, dict):
        value = {k: v(i, file, line) for k, i in value.items()}
    elif isinstance(value, list):
        value = [v(i, file, line) for i in value]
    return Value(value, file, line)


class TestMerge:
    def test_mappings_merge_key_by_key_the_later_winning(self):
        left = v({"bundle": {"name": "a", "x": 1}, "only": 1}, "a.yml")
        right = v({"bundle": {"name": "b"}, "more": 2}, "b.yml")
        merged = merge(left, right)
        assert plain(merged) == {"bundle": {"name": "b", "x": 1}, "only": 1, "more": 2}
        assert merged is not None and merged.file == "a.yml"  # where it was first written
        name = merged.get("bundle", "name")
        assert name is not None and name.file == "b.yml"

    def test_lists_are_put_together(self):
        assert plain(merge(v({"l": [1, 2]}), v({"l": [3]}))) == {"l": [1, 2, 3]}

    def test_a_null_gives_the_other_side(self):
        assert plain(merge(v({"a": None}), v({"a": {"b": 1}}))) == {"a": {"b": 1}}
        assert plain(merge(v({"a": {"b": 1}}), v({"a": None}))) == {"a": {"b": 1}}
        assert merge(None, v(1)) == v(1) and merge(v(1), None) == v(1)

    def test_a_value_is_the_later_one(self):
        assert plain(merge(v({"a": 1}), v({"a": "two"}))) == {"a": "two"}

    @pytest.mark.parametrize(
        ("left", "right", "reason"),
        [
            ({"a": {"b": 1}}, {"a": [1]}, "cannot merge a mapping with a list"),
            ({"a": [1]}, {"a": "x"}, "cannot merge a list with a value"),
            ({"a": 1}, {"a": {"b": 1}}, "cannot merge a value with a mapping"),
        ],
    )
    def test_what_cannot_be_merged_is_refused_at_the_later_value(self, left, right, reason):
        with pytest.raises(MergeError, match=reason) as raised:
            merge(v(left, "a.yml", 1), v(right, "b.yml", 7))
        assert (raised.value.file, raised.value.line) == ("b.yml", 7)
