"""A YAML document's values, each with where it was written, for readers of declarative files
(tasks 10.4 and 10.8).

The Databricks CLI keeps its configuration as ``dyn`` values, each with its file and line
(``libs/dyn`` at ``v1.28.0``), and a GitHub Actions step is the evidence of its job's links by its
file and line. So the readers keep them too.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml

# What a value may be once read: the core schema's scalars, and None for a null
_SCALARS = (str, int, float, bool, type(None))


@dataclass(slots=True)
class Value:
    """A value of the configuration: a ``dict[str, Value]``, a ``list[Value]``, or a scalar; with
    the file it was written in, relative to the workspace, and its line, from 1. A value in a
    mapping is at its key's line, where a job is at ``nightly:``, not at the first line of its
    settings."""

    value: Any
    file: str
    line: int

    @property
    def mapping(self) -> dict[str, Value]:
        """Its keys, or none if it is not a mapping."""
        return self.value if isinstance(self.value, dict) else {}

    @property
    def items(self) -> list[Value]:
        """Its items, or none if it is not a list."""
        return self.value if isinstance(self.value, list) else []

    @property
    def text(self) -> str | None:
        """The value, if it is a string."""
        return self.value if isinstance(self.value, str) else None

    def get(self, *path: str) -> Value | None:
        """The value at a path of keys, or None where one is missing."""
        found: Value | None = self
        for key in path:
            found = found.mapping.get(key) if found is not None else None
        return found

    def walk(self) -> Iterator[Value]:
        """This value and every value inside it."""
        stack = [self]
        while stack:
            value = stack.pop()
            yield value
            if isinstance(value.value, dict):
                stack.extend(value.value.values())
            elif isinstance(value.value, list):
                stack.extend(value.value)


def from_yaml(node: yaml.Node, file: str) -> Value:
    """A composed document (``safe_yaml.compose`` with ``core=True``) as values in ``file``. A
    mapping's ``<<`` merges, as the CLI's YAML has them. A mapping's key is its text as written;
    a key that is a mapping or a list is a ``yaml.YAMLError``, as it is for the CLI."""
    loader = safe_yaml.CoreLoader("")
    try:
        return _convert(node, file, loader)
    except RecursionError:
        raise safe_yaml.YAMLTooDeep("the YAML is nested too deeply") from None
    finally:
        loader.dispose()


def _convert(node: yaml.Node, file: str, loader: safe_yaml.CoreLoader) -> Value:
    line = node.start_mark.line + 1
    if isinstance(node, yaml.MappingNode):
        loader.flatten_mapping(node)  # the pairs ``<<`` brings, before the mapping's own
        out: dict[str, Value] = {}
        for key, item in node.value:
            if not isinstance(key, yaml.ScalarNode):
                raise yaml.MarkedYAMLError(
                    problem="a key is not a string", problem_mark=key.start_mark
                )
            child = _convert(item, file, loader)
            child.line = key.start_mark.line + 1
            out[key.value] = child
        return Value(out, file, line)
    if isinstance(node, yaml.SequenceNode):
        return Value([_convert(item, file, loader) for item in node.value], file, line)
    scalar = safe_yaml.construct(loader, loader.construct_object, node)
    # A tag such as !!binary gives what the CLI could not use as a setting: its text, as written
    return Value(scalar if isinstance(scalar, _SCALARS) else node.value, file, line)
