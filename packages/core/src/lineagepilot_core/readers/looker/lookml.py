"""A bounded LookML parser (task 9.1).

LookML files come from the workspace, so they are untrusted. This parser reads them as text,
within three caps: the size of the text, how deeply blocks nest, and the length of any one value.
It never recurses, so the nesting cap is not Python's recursion limit, and any input ends in a
tree or a :class:`LookMLError` with the line that caused it.

**Why not lkml.** ``lkml`` 1.3.7, the usual Python LookML parser, was measured for task 9.1 and
not shipped (owner's decision, 27 November 2026; design_next_phase section 7.1). A lone ``;``
makes its lexer loop forever (its issue #91, open since March 2024). It silently drops whatever
follows a stray top-level ``}`` or a NUL character. It does not parse CRLF files. And it is 4 to
10 times slower than this parser, keeping every space and comment as a token. It is still the
reference: ``scripts/lookml_conformance.py`` checks, in CI, that the two give the same tree
for valid LookML.

**The grammar**, lkml's:

- A document is a sequence of items. An item is a key, one or more ``:``, and then a block, a
  list or a value.
- A block is an optional name (a literal), then ``{``, items, and ``}``: ``view: orders { … }``,
  ``derived_table: { … }``. A refinement's name keeps its ``+``.
- A list is ``[``, then values or pairs, never both, separated by commas, then ``]``. It may start
  and end with a comma, but ``[,]`` is not a list.
- A value is a literal (``yes``, ``number``, ``analytics.orders``); a quoted string; or, for the
  keys in :data:`EXPRESSION_KEYS`, everything up to the first ``;;``, as Looker reads SQL and
  HTML. A ``-`` followed by a space and a literal is one literal (``- 5`` is ``-5``).
- ``#`` starts a comment, except inside a literal, a quoted string or a value ending in ``;;``.

**Where it differs from lkml**, on inputs lkml cannot read or reads wrongly:

- A lone ``;`` is an error at its line, and so is a ``}`` that closes nothing, a NUL character, or
  a ``;;`` after a value that does not take one.
- CRLF and CR line endings are read as LF, and a byte order mark is skipped.
- Whitespace is allowed between an expression key and its colon (``sql : … ;;``).
- A key that appears twice in a block is kept twice, in order. lkml raises an error; which one
  Looker uses is the reader's question, not the parser's.

**What it gives.** Each item carries the line of its key. A value carries the line of its first
character: for SQL, the first line that is not blank, so the line of anything inside it is that
line plus the newlines before it. Quoted strings are kept as written, backslashes and all, and a
value that ends in ``;;`` is kept without the leading and trailing whitespace.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass

# Characters, after line endings are read as LF. The reader reads at most this many bytes.
MAX_TEXT = 2 * 1024 * 1024
# Blocks inside blocks. Real LookML goes about five deep (explore, aggregate_table, query, …).
MAX_DEPTH = 50
# Characters in one value or key, as the DAG scan caps one SQL string
MAX_VALUE = 200_000
# How much of the source an error message quotes
_SNIPPET = 40

# The keys whose value runs to the first ";;", as lkml 1.3.7 lists them (lkml/keys.py)
EXPRESSION_KEYS = frozenset(
    {
        "expression_custom_filter",
        "expression",
        "html",
        "sql_trigger_value",
        "sql_table_name",
        "sql_distinct_key",
        "sql_start",
        "sql_always_having",
        "sql_always_where",
        "sql_trigger",
        "sql_foreign_key",
        "sql_where",
        "sql_end",
        "sql_create",
        "sql_latitude",
        "sql_longitude",
        "sql_step",
        "sql_on",
        "sql",
        "sql_preamble",
    }
)

LITERAL = "literal"
QUOTED = "quoted"
# A value that runs to ";;": SQL, HTML or a Looker expression
EXPRESSION = "expression"

_EXPRESSION_KEY = "|".join(sorted(EXPRESSION_KEYS, key=len, reverse=True))
# Every character starts exactly one of these, so the tokens cover the text with no gaps. A literal
# starts with anything that starts nothing else and runs to a space, ":", a brace, "," or "]", as
# lkml's lexer reads one: so "string;" and "a#b" are literals.
_TOKEN = re.compile(
    r"(?P<space>[ \t\n]+)"
    r"|(?P<comment>#[^\n]*)"
    rf"|(?P<key>(?:{_EXPRESSION_KEY}))(?P<gap>[ \t\n]*):(?P<expression>.*?);;"
    rf"|(?P<unended>(?:{_EXPRESSION_KEY})[ \t\n]*:)"
    r'|"(?P<quoted>[^"\\]*(?:\\.[^"\\]*)*)"'
    r'|(?P<unclosed>")'
    r"|(?P<end>;;)"
    r"|(?P<semicolon>;)"
    r"|(?P<mark>[{}\[\],:])"
    r'|(?P<literal>[^\x00 \t\n:{}\[\],#;"][^\x00 \t\n:{},\]]*)',
    re.DOTALL,
)

# Token kinds, besides the marks themselves ("{", "}", "[", "]", ",", ":")
_LITERAL, _QUOTED, _PAIR, _END, _EOF = "literal", "quoted", "pair", ";;", "eof"


class LookMLError(Exception):
    """Text the parser does not read, at a line. ``limit`` is true when a cap was reached, and
    false for a syntax error."""

    def __init__(self, reason: str, line: int, *, limit: bool = False) -> None:
        super().__init__(f"line {line}: {reason}")
        self.reason = reason
        self.line = line
        self.limit = limit


@dataclass(frozen=True, slots=True)
class Value:
    """A value: a literal, a quoted string as written, or what runs to ``;;``, stripped."""

    text: str
    line: int
    kind: str


@dataclass(frozen=True, slots=True)
class Pair:
    """``key: value``, at the line of its key."""

    key: str
    line: int
    value: Value


@dataclass(frozen=True, slots=True)
class ListValue:
    """``key: [ … ]``: values, or pairs, never both."""

    key: str
    line: int
    items: tuple[Value, ...] | tuple[Pair, ...]


@dataclass(frozen=True, slots=True)
class Block:
    """``key: name { … }``, the name being None when there is none."""

    key: str
    line: int
    name: str | None
    items: tuple[Item, ...]


Item = Block | Pair | ListValue
# (kind, text, line, after_space, (expression, its line) for a pair that runs to ";;")
_Token = tuple[str, "str | None", int, bool, "tuple[str, int] | None"]


def parse(text: str) -> tuple[Item, ...]:
    """The items of a LookML file. Raises :class:`LookMLError` on anything it does not read."""
    if len(text) > MAX_TEXT:
        raise LookMLError(f"the file is over {MAX_TEXT:,} characters", 1, limit=True)
    if text.startswith("﻿"):
        text = text[1:]
    if "\r" in text:
        text = text.replace("\r\n", "\n").replace("\r", "\n")
    nul = text.find("\0")
    if nul >= 0:
        raise LookMLError("the file holds a NUL character", text.count("\n", 0, nul) + 1)
    return _Parser(_tokens(text)).document()


def _snippet(text: str) -> str:
    return repr(text if len(text) <= _SNIPPET else text[:_SNIPPET] + "…")


def _capped(value: str, line: int) -> str:
    if len(value) > MAX_VALUE:
        raise LookMLError(f"a value is over {MAX_VALUE:,} characters", line, limit=True)
    return value


def _tokens(text: str) -> Iterator[_Token]:
    line, spaced, position = 1, False, 0
    for match in _TOKEN.finditer(text):
        if match.start() != position:  # pragma: no cover - every character but NUL starts one
            raise AssertionError(f"no LookML token at character {position}")
        position = match.end()
        kind = match.lastgroup
        if kind == "space":
            line += text.count("\n", match.start(), position)
            spaced = True
            continue
        if kind == "comment":
            spaced = True
            continue
        if kind == "literal":
            yield _LITERAL, _capped(match.group(kind), line), line, spaced, None
        elif kind == "mark":
            yield match.group(kind), None, line, spaced, None
        elif kind == "quoted":
            value = _capped(match.group(kind), line)
            yield _QUOTED, value, line, spaced, None
            line += value.count("\n")
        elif kind == "expression":
            body = _capped(match.group(kind), line)
            start = line + match.group("gap").count("\n")
            stripped = body.strip()
            first = start + body.count("\n", 0, len(body) - len(body.lstrip()))
            yield _PAIR, match.group("key"), line, spaced, (stripped, first)
            line = start + body.count("\n")
        elif kind == "end":
            yield _END, None, line, spaced, None
        elif kind == "unended":
            key = match.group(kind).rstrip(": \t\n")
            raise LookMLError(f"the value of {key!r} never ends with ';;'", line)
        elif kind == "unclosed":
            raise LookMLError("a string starts here and is never closed", line)
        else:  # a lone semicolon
            raise LookMLError("a lone ';' (LookML ends SQL with ';;')", line)
        spaced = False
    if position != len(text):  # pragma: no cover - as above
        raise AssertionError(f"no LookML token at character {position}")
    yield _EOF, None, line, spaced, None


def _found(token: _Token) -> str:
    kind, text = token[0], token[1]
    if kind == _EOF:
        return "the end of the file"
    if kind in (_LITERAL, _PAIR):
        return _snippet(text or "")
    if kind == _QUOTED:
        return "a quoted string"
    return repr(kind)


@dataclass(slots=True)
class _Open:
    key: str
    line: int
    name: str | None
    outer: list[Item]


class _Parser:
    """Reads tokens into items, with an explicit stack of open blocks instead of recursion."""

    def __init__(self, tokens: Iterator[_Token]) -> None:
        self._tokens = tokens
        self._back: list[_Token] = []

    def _next(self) -> _Token:
        return self._back.pop() if self._back else next(self._tokens)

    def _peek(self) -> _Token:
        token = self._next()
        self._back.append(token)
        return token

    @staticmethod
    def _unexpected(token: _Token, wanted: str) -> LookMLError:
        return LookMLError(f"expected {wanted}, found {_found(token)}", token[2])

    def document(self) -> tuple[Item, ...]:
        stack: list[_Open] = []
        items: list[Item] = []
        token = self._next()
        while True:
            kind = token[0]
            if kind == _EOF:
                if stack:
                    raise LookMLError(
                        f"the block {stack[-1].key!r} is never closed", stack[-1].line
                    )
                return tuple(items)
            if kind == "}":
                if not stack:
                    raise LookMLError("this '}' closes no block", token[2])
                block = stack.pop()
                done = Block(block.key, block.line, block.name, tuple(items))
                items = block.outer
                items.append(done)
                token = self._next()
                continue
            if kind == _PAIR:
                items.append(self._expression_pair(token))
                token = self._next()
                continue
            if kind != _LITERAL:
                raise self._unexpected(token, "a key")
            key, line = token[1] or "", token[2]
            token = self._colons(key)
            kind = token[0]
            name: str | None = None
            if kind == _LITERAL:
                after = self._next()
                if after[0] != "{":
                    value, token = self._literal(token, after)
                    items.append(Pair(key, line, value))
                    continue
                name, token = token[1], after
                kind = "{"
            if kind == "{":
                if len(stack) >= MAX_DEPTH:
                    raise LookMLError(
                        f"blocks nest more than {MAX_DEPTH} deep", token[2], limit=True
                    )
                stack.append(_Open(key, line, name, items))
                items = []
                token = self._next()
            elif kind == "[":
                items.append(self._list(key, line))
                token = self._next()
            elif kind == _QUOTED:
                items.append(Pair(key, line, Value(token[1] or "", token[2], QUOTED)))
                token = self._next()
            else:
                raise self._unexpected(token, f"a value for {_snippet(key)}")

    def _colons(self, key: str) -> _Token:
        """Past the ``:`` after a key (lkml reads ``a:: b`` too), to the token after them."""
        token = self._next()
        if token[0] != ":":
            raise self._unexpected(token, f"':' after {_snippet(key)}")
        while token[0] == ":":
            token = self._next()
        return token

    @staticmethod
    def _expression_pair(token: _Token) -> Pair:
        text, line = token[4] or ("", token[2])
        return Pair(token[1] or "", token[2], Value(text, line, EXPRESSION))

    def _literal(self, token: _Token, after: _Token) -> tuple[Value, _Token]:
        """A literal value and the token after it. ``- 5`` is ``-5``, as lkml reads it."""
        if token[1] == "-" and after[3]:
            if after[0] != _LITERAL:
                raise self._unexpected(after, "a literal after '-'")
            return Value("-" + (after[1] or ""), token[2], LITERAL), self._next()
        return Value(token[1] or "", token[2], LITERAL), after

    def _value(self, token: _Token) -> tuple[Value, _Token]:
        if token[0] == _LITERAL:
            return self._literal(token, self._next())
        if token[0] == _QUOTED:
            return Value(token[1] or "", token[2], QUOTED), self._next()
        raise self._unexpected(token, "a value")

    def _pair(self, token: _Token) -> tuple[Pair, _Token]:
        if token[0] == _PAIR:
            return self._expression_pair(token), self._next()
        if token[0] != _LITERAL:
            raise self._unexpected(token, "a key")
        key, line = token[1] or "", token[2]
        value, token = self._value(self._colons(key))
        return Pair(key, line, value), token

    def _list(self, key: str, line: int) -> ListValue:
        """After ``[``, up to and including ``]``."""
        token = self._next()
        leading = token[0] == ","
        if leading:
            token = self._next()
        if token[0] == "]" and not leading:
            return ListValue(key, line, ())
        pairs = token[0] == _PAIR or (token[0] == _LITERAL and self._peek()[0] == ":")
        found: list = []
        while True:
            if pairs:
                pair, token = self._pair(token)
                found.append(pair)
            else:
                value, token = self._value(token)
                found.append(value)
            if token[0] == "]":
                return ListValue(key, line, tuple(found))
            if token[0] != ",":
                raise self._unexpected(token, "',' or ']'")
            token = self._next()
            if token[0] == "]":  # a trailing comma
                return ListValue(key, line, tuple(found))
