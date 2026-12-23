"""dlt's naming conventions, as dlt 1.33.0 applies them to a table's and a dataset's name
(task 11.4, the mapping note's D-aa).

Each convention is a port of its module in ``dlt/common/normalizers/naming/``, at the pin, and
nothing else: the same regular expressions, in the same order, with the same shortening of a name
that is longer than the destination allows. That module is named in each class.

- ``snake_case`` (``snake_case.py``) is dlt's default. It trims a name; turns ``+`` and ``*``
  into ``x``, ``-`` into ``_``, ``@`` into ``a`` and ``|`` into ``l``; turns any other character
  that is not a letter, a digit or ``_`` into ``_``; breaks camel case into snake case, and
  lowercases it; puts ``_`` before a leading digit and turns each trailing ``_`` into ``x``; and
  collapses runs of ``_``.
- ``duck_case`` (``duck_case.py``) keeps every character but new lines and double quotes, and
  collapses runs of ``_``. It is case sensitive.
- ``direct`` (``direct.py``) changes only new lines, quotes and its separator, ``▶``. It is case
  sensitive.
- ``sql_cs_v1`` (``sql_cs_v1.py``) turns what is not a letter, a digit or ``_`` into ``_``, puts
  ``_`` before a leading digit, drops trailing ``_`` and collapses runs of it. It is case
  sensitive; ``sql_ci_v1`` (``sql_ci_v1.py``) is the same, lowercased.
- ``s3_tables`` (``s3_tables.py``) is snake case, with 255 characters at most, and drops the
  leading ``_`` of a table's name.

A name longer than ``max_length`` keeps its start and its end around a tag made from the name as
it was given (``naming.py``, ``shorten_identifier``), as dlt shortens it.
"""

from __future__ import annotations

import base64
import hashlib
import math
import re
from dataclasses import dataclass
from typing import ClassVar

# ``sql_cs_v1.py``, which snake_case takes them from
RE_UNDERSCORES = re.compile("__+")
RE_LEADING_DIGITS = re.compile(r"^\d+")
RE_ENDING_UNDERSCORES = re.compile(r"_+$")
RE_NON_ALPHANUMERIC = re.compile(r"[^a-zA-Z\d_]+")
# ``naming.py``
RE_LEADING_UNDERSCORES = re.compile(r"^_+")
_DEFAULT_COLLISION_PROB = 0.001
_TR_TABLE = bytes.maketrans(b"/+", b"ab")
# ``s3_tables.py``
S3_TABLES_MAX_IDENTIFIER_LENGTH = 255

DEFAULT = "snake_case"
# dlt's module of conventions, which a configuration may name in full
MODULE = "dlt.common.normalizers.naming"


@dataclass(frozen=True)
class Naming:
    """One of dlt's naming conventions, with the longest name its destination takes: ``naming.py``'s
    ``NamingConvention``. ``normalize_identifier`` gives None where dlt raises, for a name that is
    blank."""

    max_length: int | None = None

    name: ClassVar[str] = ""
    PATH_SEPARATOR: ClassVar[str] = "__"
    is_case_sensitive: ClassVar[bool] = False

    def normalize_identifier(self, identifier: str) -> str | None:
        stripped = identifier.strip()
        return stripped or None

    def normalize_table_identifier(self, identifier: str) -> str | None:
        return self.normalize_identifier(identifier)

    def make_path(self, *identifiers: str) -> str:
        return self.PATH_SEPARATOR.join(i for i in identifiers if i.strip())

    def break_path(self, path: str) -> list[str]:
        return [i for i in path.split(self.PATH_SEPARATOR) if i.strip()]

    def normalize_tables_path(self, path: str) -> str | None:
        """A table's name, as dlt makes it from a resource's ``table_name`` or its name: each part
        of a path of tables normalised, joined again, and the whole shortened."""
        parts = [self.normalize_table_identifier(i) for i in self.break_path(path)]
        if not parts or any(p is None for p in parts):
            return None
        return shorten_identifier(self.make_path(*parts), path, self.max_length)  # type: ignore[arg-type]


def shorten_identifier(
    normalized: str,
    identifier: str,
    max_length: int | None,
    collision_prob: float = _DEFAULT_COLLISION_PROB,
) -> str:
    """``naming.py``'s ``shorten_identifier``: a name over ``max_length`` keeps its start and its
    end around a tag made from ``identifier``, the name as it was given."""
    if max_length and len(normalized) > max_length:
        tag = _compute_tag(identifier, collision_prob)
        normalized = _trim_and_tag(normalized, tag, max_length)
    return normalized


def _compute_tag(identifier: str, collision_prob: float) -> str:
    tl_bytes = int(((2 + 1) * math.log2(1 / (collision_prob)) // 8) + 1)
    return (
        base64.b64encode(hashlib.shake_128(identifier.encode("utf-8")).digest(tl_bytes))
        .rstrip(b"=")
        .translate(_TR_TABLE)
        .lower()
        .decode("ascii")
    )


def _trim_and_tag(identifier: str, tag: str, max_length: int) -> str:
    remaining_length = max(max_length - len(tag), 0)
    remaining_overflow = remaining_length % 2
    return (
        identifier[: remaining_length // 2 + remaining_overflow]
        + tag
        + identifier[len(identifier) - remaining_length // 2 :]
    )


class SqlCsV1(Naming):
    """``sql_cs_v1.py``."""

    name = "sql_cs_v1"
    is_case_sensitive = True

    def normalize_identifier(self, identifier: str) -> str | None:
        stripped = super().normalize_identifier(identifier)
        if stripped is None:
            return None
        norm = RE_NON_ALPHANUMERIC.sub("_", stripped)
        if RE_LEADING_DIGITS.match(norm):
            norm = "_" + norm
        if norm != "_":
            norm = RE_ENDING_UNDERSCORES.sub("", norm)
        norm = RE_UNDERSCORES.sub("_", norm)
        return shorten_identifier(norm, stripped, self.max_length)


class SqlCiV1(SqlCsV1):
    """``sql_ci_v1.py``: ``sql_cs_v1``, lowercased."""

    name = "sql_ci_v1"
    is_case_sensitive = False

    def normalize_identifier(self, identifier: str) -> str | None:
        norm = super().normalize_identifier(identifier)
        return norm.lower() if norm is not None else None


class SnakeCase(Naming):
    """``snake_case.py``, dlt's default."""

    name = "snake_case"
    _SNAKE_CASE_BREAK_1: ClassVar[re.Pattern[str]] = re.compile("([^_])([A-Z][a-z]+)")
    _SNAKE_CASE_BREAK_2: ClassVar[re.Pattern[str]] = re.compile("([a-z0-9])([A-Z])")
    _TR_REDUCE_ALPHABET: ClassVar[dict[int, int]] = str.maketrans("+-*@|", "x_xal")

    def normalize_identifier(self, identifier: str) -> str | None:
        stripped = super().normalize_identifier(identifier)
        if stripped is None:
            return None
        return self._normalize(stripped)

    def _normalize(self, identifier: str) -> str:
        norm = identifier.translate(self._TR_REDUCE_ALPHABET)
        norm = RE_NON_ALPHANUMERIC.sub("_", norm)
        return shorten_identifier(self._to_snake_case(norm), identifier, self.max_length)

    @classmethod
    def _to_snake_case(cls, identifier: str) -> str:
        identifier = cls._SNAKE_CASE_BREAK_1.sub(r"\1_\2", identifier)
        identifier = cls._SNAKE_CASE_BREAK_2.sub(r"\1_\2", identifier).lower()
        if RE_LEADING_DIGITS.match(identifier):
            identifier = "_" + identifier
        stripped = identifier.rstrip("_")
        stripped += "x" * (len(identifier) - len(stripped))
        return RE_UNDERSCORES.sub("_", stripped)


class DuckCase(SnakeCase):
    """``duck_case.py``: every character but new lines and double quotes, case sensitive."""

    name = "duck_case"
    is_case_sensitive = True
    _CLEANUP_TABLE: ClassVar[dict[int, int]] = str.maketrans('\n\r"', "___")

    def _normalize(self, identifier: str) -> str:
        norm = identifier.translate(self._CLEANUP_TABLE)
        return shorten_identifier(RE_UNDERSCORES.sub("_", norm), identifier, self.max_length)


class Direct(Naming):
    """``direct.py``: the name nearly as it is given, case sensitive, with ``▶`` between the
    tables of a path."""

    name = "direct"
    PATH_SEPARATOR = "▶"
    is_case_sensitive = True
    _CLEANUP_TABLE: ClassVar[dict[int, int]] = str.maketrans("\n\r'\"▶", "_____")

    def normalize_identifier(self, identifier: str) -> str | None:
        stripped = super().normalize_identifier(identifier)
        if stripped is None:
            return None
        norm = stripped.translate(self._CLEANUP_TABLE)
        return shorten_identifier(norm, stripped, self.max_length)


class S3Tables(SnakeCase):
    """``s3_tables.py``: snake case, of 255 characters at most, with no leading ``_`` on a
    table's name."""

    name = "s3_tables"

    def normalize_table_identifier(self, identifier: str) -> str | None:
        norm = super().normalize_table_identifier(identifier)
        return RE_LEADING_UNDERSCORES.sub("", norm) if norm is not None else None


CONVENTIONS: dict[str, type[Naming]] = {
    c.name: c for c in (SnakeCase, DuckCase, Direct, SqlCsV1, SqlCiV1, S3Tables)
}


def convention_name(reference: str) -> str | None:
    """The convention a configuration or a destination names, by its name or by its module in
    dlt; None for one of the project's own."""
    name = reference.strip()
    if name.startswith(f"{MODULE}."):
        name = name[len(MODULE) + 1 :]
    return name if name in CONVENTIONS else None


def naming(name: str, max_length: int | None) -> Naming | None:
    """The convention ``name``, with ``max_length``, as ``import_normalizers`` makes it. s3_tables
    takes 255 characters by default, and refuses more: None, as dlt raises then."""
    kind = CONVENTIONS[name]
    if kind is S3Tables:
        if max_length is None:
            max_length = S3_TABLES_MAX_IDENTIFIER_LENGTH
        elif max_length > S3_TABLES_MAX_IDENTIFIER_LENGTH:
            return None
    return kind(max_length)
