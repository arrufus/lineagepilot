"""A bundle's configuration, each value with where it was written (task 10.4).

The Databricks CLI keeps its configuration as ``dyn`` values, each with its file and line
(``libs/dyn`` at ``v1.28.0``). So does the reader: a bundle is many files merged, and then a
target merged over them, and an unknown or a link must still point at the line that caused it.

Files are merged as the CLI merges them (``libs/dyn/merge/merge.go``):

- a null on either side gives the other side;
- two mappings are merged key by key, the later winning where both have a key;
- two lists become one, the later's items after the earlier's;
- of two other values, the later wins;
- a mapping and a list, or either and another value, cannot be merged: the CLI refuses the bundle.

A mapping keeps where it was first written, so a job defined in one file and changed by a target
is still placed where it was defined.
"""

from __future__ import annotations

from typing import Any

from lineagepilot_core.readers.common.yaml_values import Value, from_yaml

__all__ = ["MergeError", "Value", "from_yaml", "merge", "plain"]


class MergeError(ValueError):
    """Two values the CLI cannot merge, at the later one."""

    def __init__(self, reason: str, file: str, line: int) -> None:
        super().__init__(reason)
        self.reason = reason
        self.file = file
        self.line = line


def merge(left: Value | None, right: Value | None) -> Value | None:
    """``right`` merged over ``left``, as the CLI merges a later file over an earlier one. Raises
    ``MergeError`` where they cannot be merged."""
    if left is None or left.value is None:
        return right
    if right is None or right.value is None:
        return left
    if isinstance(left.value, dict) and isinstance(right.value, dict):
        out = dict(left.value)
        for key, item in right.value.items():
            out[key] = merge(out[key], item) if key in out else item
        return Value(out, left.file, left.line)
    if isinstance(left.value, list) and isinstance(right.value, list):
        return Value(left.value + right.value, left.file, left.line)
    if isinstance(left.value, dict | list) or isinstance(right.value, dict | list):
        reason = f"cannot merge {_kind(left)} with {_kind(right)}"
        raise MergeError(reason, right.file, right.line)
    return right


def _kind(value: Value) -> str:
    if isinstance(value.value, dict):
        return "a mapping"
    if isinstance(value.value, list):
        return "a list"
    return "a value"


def plain(value: Value | None) -> Any:
    """The configuration as plain data, without where it was written."""
    if value is None:
        return None
    if isinstance(value.value, dict):
        return {key: plain(item) for key, item in value.value.items()}
    if isinstance(value.value, list):
        return [plain(item) for item in value.value]
    return value.value
