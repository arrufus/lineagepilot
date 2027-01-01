"""Power Query M, parsed and never evaluated (task 9.6).

The tokens are M's, as its specification has them (learn.microsoft.com/powerquery-m/m-spec-
lexical-structure): identifiers, with dots (``Table.RenameColumns``) or quoted (``#"Renamed
Columns"``); text, with ``""`` as a quote and ``#(lf)``-style escapes; numbers; ``//`` and
``/* */`` comments; and the operators. The parser reads expressions into a small tree:

- ``let`` with its steps, by name, and its ``in``;
- calls, records (``[Name="SHOP_DB", Kind="Database"]``), lists, item access
  (``Source{[Name="SHOP_DB"]}``) and field access (``[Data]``);
- the binary operators, by M's precedence, and ``meta``, which parameters use.

What a lineage reader never needs to look inside (functions, ``each``, ``if``, ``try``, types and
unary operators) is parsed for its extent and kept as ``Other``. An implicit field access,
``[Amount]`` in an ``each``, is an ``Other`` of kind ``field`` whose one part is its name, a
``Text`` (LP-8xgs).

The parser recurses once per level of nesting, and nesting is capped at ``MAX_DEPTH``; text is
capped at ``MAX_CHARS`` and tokens at ``MAX_TOKENS``. A cap reached is an ``MError`` with
``limit`` set. A level can take more than one frame, as a type's ``function as`` does, so the
stack running out is an ``MError`` with ``limit`` set too. Any other fault is an ``MError`` at the
line, from 1, that causes it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

MAX_CHARS = 1_000_000
MAX_TOKENS = 300_000
MAX_DEPTH = 100

_TOKEN = re.compile(
    r"(?P<space>\s+)"
    r"|(?P<comment>//[^\n]*)"
    r'|(?P<quoted>#"[^"]*(?:""[^"]*)*")'
    r'|(?P<text>"[^"]*(?:""[^"]*)*")'
    r"|(?P<number>0[xX][0-9A-Fa-f]+|(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?)"
    r"|(?P<hash>#[A-Za-z]+)"
    r"|(?P<word>[^\W\d]\w*(?:\.[^\W\d]\w*)*)"
    r"|(?P<op>=>|<=|>=|<>|\?\?|\.\.\.|\.\.|[=<>+\-*/&(){}\[\],;?@!])",
    re.S,
)
_ESCAPE = re.compile(r"#\(([^)]*)\)")
_ESCAPES = {"cr": "\r", "lf": "\n", "tab": "\t", "#": "#"}
_KEYWORDS = frozenset(
    {
        "let",
        "in",
        "if",
        "then",
        "else",
        "each",
        "try",
        "otherwise",
        "catch",
        "error",
        "type",
        "and",
        "or",
        "not",
        "meta",
        "is",
        "as",
        "section",
        "shared",
    }
)
# Binary operators, by precedence from the loosest: M's specification, section 12
_PRECEDENCE = {
    "??": 1,
    "or": 2,
    "and": 3,
    "is": 4,
    "as": 4,
    "=": 5,
    "<>": 5,
    "<": 6,
    ">": 6,
    "<=": 6,
    ">=": 6,
    "+": 7,
    "-": 7,
    "&": 7,
    "*": 8,
    "/": 8,
    "meta": 9,
}


class MError(Exception):
    def __init__(self, message: str, line: int, limit: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.line = line
        self.limit = limit


@dataclass(slots=True)
class Ident:
    name: str
    line: int


@dataclass(slots=True)
class Text:
    value: str
    line: int


@dataclass(slots=True)
class Literal:
    """A number, ``true``, ``false`` or ``null``."""

    value: str
    line: int


@dataclass(slots=True)
class Call:
    function: Node
    args: list[Node]
    line: int


@dataclass(slots=True)
class Record:
    fields: list[tuple[str, Node]]
    line: int

    def get(self, name: str) -> Node | None:
        for key, value in self.fields:
            if key == name:
                return value
        return None


@dataclass(slots=True)
class ListOf:
    items: list[Node]
    line: int


@dataclass(slots=True)
class Item:
    """``target{selector}``: a row of a table, or an item of a list."""

    target: Node
    selector: Node
    line: int


@dataclass(slots=True)
class FieldOf:
    """``target[name]``."""

    target: Node
    name: str
    line: int


@dataclass(slots=True)
class Let:
    steps: list[tuple[str, Node, int]]
    body: Node
    line: int


@dataclass(slots=True)
class Binary:
    op: str
    left: Node
    right: Node
    line: int


@dataclass(slots=True)
class Meta:
    value: Node
    meta: Node
    line: int


@dataclass(slots=True)
class Other:
    """What the reader does not look inside: a function, ``each``, ``if``, ``try``, a type."""

    kind: str
    line: int
    parts: list[Node] = field(default_factory=list)


Node = (
    Ident | Text | Literal | Call | Record | ListOf | Item | FieldOf | Let | Binary | Meta | Other
)


@dataclass(slots=True)
class _Token:
    kind: str
    value: str
    line: int
    start: int
    end: int


def parse(text: str) -> Node:
    """One M expression, such as a partition's query. Raises ``MError``."""
    if len(text) > MAX_CHARS:
        raise MError(f"the M is over {MAX_CHARS:,} characters", 1, limit=True)
    try:
        return _Parser(text, _tokens(text)).document()
    except RecursionError:
        # MAX_DEPTH counts expressions, and a level of one can take many frames: a type's
        # ``function as`` or a chain of operators (LP-257.3.2)
        raise MError("the M nests too deeply to read", 1, limit=True) from None


def decode_text(raw: str) -> str:
    """A text literal's value: ``""`` is a quote, and ``#(cr,lf)``, ``#(tab)``, ``#(#)`` and
    ``#(000D)`` are escapes."""
    inner = raw[1:-1].replace('""', '"')

    def escape(found: re.Match[str]) -> str:
        out = []
        for part in found.group(1).split(","):
            part = part.strip()
            if part in _ESCAPES:
                out.append(_ESCAPES[part])
            elif re.fullmatch(r"[0-9A-Fa-f]{4}|[0-9A-Fa-f]{8}", part):
                try:
                    out.append(chr(int(part, 16)))
                except (ValueError, OverflowError):  # past U+10FFFF; Python 3.10 overflows
                    return found.group(0)
            else:
                return found.group(0)
        return "".join(out)

    return _ESCAPE.sub(escape, inner)


def _tokens(text: str) -> list[_Token]:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    out: list[_Token] = []
    pos, line = 0, 1
    size = len(text)
    while pos < size:
        if text.startswith("/*", pos):
            # Found by hand: a regular expression would scan to the end for each one not closed
            end = text.find("*/", pos + 2)
            if end < 0:
                raise MError("a comment is not closed", line)
            line += text.count("\n", pos, end)
            pos = end + 2
            continue
        found = _TOKEN.match(text, pos)
        if found is None:
            if text[pos] == '"' or text.startswith('#"', pos):
                raise MError("a text is not closed", line)
            raise MError(f"{text[pos]!r} is not M", line)
        kind = found.lastgroup or ""
        value = found.group(0)
        if kind not in ("space", "comment"):
            out.append(_Token(kind, value, line, pos, found.end()))
            if len(out) > MAX_TOKENS:
                raise MError(f"the M has over {MAX_TOKENS:,} tokens", line, limit=True)
        line += value.count("\n")
        pos = found.end()
    out.append(_Token("eof", "", line, size, size))
    return out


class _Parser:
    def __init__(self, source: str, tokens: list[_Token]) -> None:
        self.source = source.replace("\r\n", "\n").replace("\r", "\n")
        self.tokens = tokens
        self.i = 0
        self.depth = 0
        self.closing = self._pairs()

    def _pairs(self) -> dict[int, int]:
        """Each opening bracket's closing one, by token index."""
        pairs: dict[int, int] = {}
        stack: list[int] = []
        closers = {")": "(", "]": "[", "}": "{"}
        for index, token in enumerate(self.tokens):
            if token.kind != "op":
                continue
            if token.value in "([{":
                stack.append(index)
            elif token.value in closers:
                if not stack or self.tokens[stack[-1]].value != closers[token.value]:
                    raise MError(f"{token.value!r} closes nothing", token.line)
                pairs[stack.pop()] = index
        if stack:
            opened = self.tokens[stack[-1]]
            raise MError(f"{opened.value!r} is not closed", opened.line)
        return pairs

    # Tokens

    def peek(self, ahead: int = 0) -> _Token:
        return self.tokens[min(self.i + ahead, len(self.tokens) - 1)]

    def next(self) -> _Token:
        token = self.tokens[self.i]
        if token.kind != "eof":
            self.i += 1
        return token

    def is_op(self, value: str, ahead: int = 0) -> bool:
        token = self.peek(ahead)
        return token.kind == "op" and token.value == value

    def is_word(self, value: str, ahead: int = 0) -> bool:
        token = self.peek(ahead)
        return token.kind == "word" and token.value == value

    def expect_op(self, value: str) -> _Token:
        if not self.is_op(value):
            raise MError(f"expected {value!r}, found {self._shown()}", self.peek().line)
        return self.next()

    def expect_word(self, value: str) -> _Token:
        if not self.is_word(value):
            raise MError(f"expected {value!r}, found {self._shown()}", self.peek().line)
        return self.next()

    def _shown(self) -> str:
        token = self.peek()
        return "the end" if token.kind == "eof" else repr(token.value[:40])

    # Expressions

    def document(self) -> Node:
        node = self.expression()
        if self.peek().kind != "eof":
            raise MError(f"unexpected {self._shown()}", self.peek().line)
        return node

    def expression(self) -> Node:
        self.depth += 1
        if self.depth > MAX_DEPTH:
            raise MError(f"the M nests deeper than {MAX_DEPTH} levels", self.peek().line, True)
        try:
            token = self.peek()
            if token.kind == "word":
                if token.value == "let":
                    return self._let()
                if token.value == "if":
                    self.next()
                    condition = self.expression()
                    self.expect_word("then")
                    yes = self.expression()
                    self.expect_word("else")
                    return Other("if", token.line, [condition, yes, self.expression()])
                if token.value == "each":
                    self.next()
                    return Other("each", token.line, [self.expression()])
                if token.value == "try":
                    self.next()
                    parts = [self.expression()]
                    if self.is_word("otherwise") or self.is_word("catch"):
                        self.next()
                        parts.append(self.expression())
                    return Other("try", token.line, parts)
                if token.value == "error":
                    self.next()
                    return Other("error", token.line, [self.expression()])
            if self._is_function():
                return self._function()
            return self._binary(0)
        finally:
            self.depth -= 1

    def _let(self) -> Let:
        line = self.expect_word("let").line
        steps: list[tuple[str, Node, int]] = []
        while True:
            token = self.next()
            if token.kind == "word" and token.value not in _KEYWORDS:
                name = token.value
            elif token.kind == "quoted":
                name = decode_text(token.value[1:])
            else:
                raise MError(f"a let step has no name: {token.value[:40]!r}", token.line)
            self.expect_op("=")
            steps.append((name, self.expression(), token.line))
            if not self.is_op(","):
                break
            self.next()
        self.expect_word("in")
        return Let(steps, self.expression(), line)

    def _is_function(self) -> bool:
        if not self.is_op("("):
            return False
        after = self.closing[self.i] + 1
        token = self.tokens[after]
        return (token.kind == "op" and token.value == "=>") or (
            token.kind == "word" and token.value == "as"
        )

    def _function(self) -> Other:
        line = self.peek().line
        self.i = self.closing[self.i] + 1
        if self.is_word("as"):
            self.next()
            self._type()
        self.expect_op("=>")
        return Other("function", line, [self.expression()])

    def _binary(self, least: int) -> Node:
        left = self._unary()
        while True:
            token = self.peek()
            precedence = _PRECEDENCE.get(token.value) if token.kind in ("op", "word") else None
            if precedence is None or precedence < least:
                return left
            self.next()
            if token.value in ("is", "as"):
                right: Node = self._type()
            else:
                right = self._binary(precedence + 1)
            if token.value == "meta":
                left = Meta(left, right, token.line)
            else:
                left = Binary(token.value, left, right, token.line)

    def _unary(self) -> Node:
        token = self.peek()
        prefixes = 0
        while (token.kind == "op" and token.value in ("+", "-")) or (
            token.kind == "word" and token.value == "not"
        ):
            self.next()
            prefixes += 1
            token = self.peek()
        if token.kind == "word" and token.value == "type":
            self.next()
            node: Node = self._type()
        else:
            node = self._postfix()
        return Other("unary", token.line, [node]) if prefixes else node

    def _type(self) -> Other:
        """A type, after ``type``, ``as`` or ``is``: parsed for its extent only."""
        token = self.peek()
        while self.is_word("nullable"):
            self.next()
        if self.is_word("table") or self.is_word("record") or self.is_word("list"):
            self.next()
            if self.is_op("[") or self.is_op("{"):
                self.i = self.closing[self.i] + 1
        elif self.is_word("function"):
            self.next()
            if self.is_op("("):
                self.i = self.closing[self.i] + 1
            if self.is_word("as"):
                self.next()
                self._type()
        elif self.is_op("[") or self.is_op("{") or self.is_op("("):
            self.i = self.closing[self.i] + 1
        else:
            self._postfix()
        return Other("type", token.line)

    def _postfix(self) -> Node:
        node = self._primary()
        while True:
            token = self.peek()
            if token.kind != "op":
                return node
            if token.value == "(":
                node = Call(node, self._arguments(), token.line)
            elif token.value == "{":
                self.next()
                selector = self.expression()
                self.expect_op("}")
                if self.is_op("?"):
                    self.next()
                node = Item(node, selector, token.line)
            elif token.value == "[":
                if self.is_op("[", 1):  # a projection, [[A], [B]]
                    self.i = self.closing[self.i] + 1
                    node = Other("projection", token.line, [node])
                else:
                    self.next()
                    name = self._name()
                    self.expect_op("]")
                    node = FieldOf(node, name, token.line)
                if self.is_op("?"):
                    self.next()
            else:
                return node

    def _arguments(self) -> list[Node]:
        self.expect_op("(")
        args: list[Node] = []
        if self.is_op(")"):
            self.next()
            return args
        while True:
            args.append(self.expression())
            if self.is_op(","):
                self.next()
                continue
            self.expect_op(")")
            return args

    def _primary(self) -> Node:
        token = self.peek()
        if token.kind == "word":
            if token.value in ("true", "false", "null"):
                self.next()
                return Literal(token.value, token.line)
            if token.value in ("let", "if", "each", "try", "error"):
                return self.expression()
            if token.value in _KEYWORDS:
                raise MError(f"unexpected {token.value!r}", token.line)
            self.next()
            return Ident(token.value, token.line)
        if token.kind == "quoted":
            self.next()
            return Ident(decode_text(token.value[1:]), token.line)
        if token.kind == "hash":
            self.next()
            return Ident(token.value, token.line)
        if token.kind == "text":
            self.next()
            return Text(decode_text(token.value), token.line)
        if token.kind == "number":
            self.next()
            return Literal(token.value, token.line)
        if token.kind == "op":
            if token.value == "(":
                if self._is_function():
                    return self._function()
                self.next()
                node = self.expression()
                self.expect_op(")")
                return node
            if token.value == "[":
                return self._record()
            if token.value == "{":
                return self._list()
            if token.value == "@":
                while self.is_op("@"):
                    self.next()
                return self._primary()
        raise MError(f"unexpected {self._shown()}", token.line)

    def _record(self) -> Node:
        line = self.expect_op("[").line
        if self.is_op("]"):
            self.next()
            return Record([], line)
        if self.is_op("["):  # an implicit projection, [[A], [B]]
            self.i = self.closing[self.i - 1] + 1
            return Other("projection", line)
        name = self._name()
        if self.is_op("]"):  # implicit field access, [Amount] in an each
            self.next()
            if self.is_op("?"):
                self.next()
            return Other("field", line, [Text(name, line)])
        fields: list[tuple[str, Node]] = []
        while True:
            self.expect_op("=")
            fields.append((name, self.expression()))
            if self.is_op(","):
                self.next()
                name = self._name()
                continue
            self.expect_op("]")
            return Record(fields, line)

    def _list(self) -> ListOf:
        line = self.expect_op("{").line
        items: list[Node] = []
        if self.is_op("}"):
            self.next()
            return ListOf(items, line)
        while True:
            item = self.expression()
            if self.is_op(".."):
                self.next()
                item = Other("range", line, [item, self.expression()])
            items.append(item)
            if self.is_op(","):
                self.next()
                continue
            self.expect_op("}")
            return ListOf(items, line)

    def _name(self) -> str:
        """A field's name in a record or a field access: a generalized identifier, which may hold
        spaces and dots (``[Base Line]``), or a quoted one."""
        first = self.peek()
        if first.kind == "quoted":
            self.next()
            return decode_text(first.value[1:])
        start = first.start
        end = start
        while True:
            token = self.peek()
            if token.kind == "eof" or (token.kind == "op" and token.value in ("=", "]", ",")):
                break
            if token.kind in ("text", "quoted") or (token.kind == "op" and token.value in "[{("):
                raise MError(f"a field's name cannot hold {token.value[:40]!r}", token.line)
            end = token.end
            self.next()
        name = self.source[start:end].strip()
        if not name:
            raise MError(f"a field has no name: found {self._shown()}", first.line)
        return name
