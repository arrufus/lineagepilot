"""The SQL of a Spark Declarative Pipeline: the datasets it defines, and the tables each one reads
(task 10.6).

The statements are Spark 4.3.0's, with Databricks' SQL reference for pipelines as published on 13
December 2026 (D-r):

- **Read:** ``CREATE [OR REFRESH] [PRIVATE] MATERIALIZED VIEW``, ``CREATE [OR REFRESH] [PRIVATE]
  STREAMING TABLE`` and ``CREATE [TEMPORARY] VIEW``, each with its ``AS`` query. Their older names,
  from Delta Live Tables, are read as the same statements: ``CREATE LIVE TABLE`` is a materialized
  view, ``CREATE STREAMING LIVE TABLE`` a streaming table, ``CREATE LIVE VIEW`` a temporary view.
- **Read as what fills a dataset (LP-8mq):** ``CREATE FLOW f AS INSERT [ONCE] INTO t BY NAME``
  with its query, ``CREATE FLOW f AS AUTO CDC [ONCE] INTO t`` and the older ``AUTO CDC INTO t``
  and ``APPLY CHANGES INTO t`` that stand alone, and a streaming table's own ``FLOW INSERT``,
  ``FLOW REPLACE`` and ``FLOW AUTO CDC``. What such a flow reads, the dataset it fills does: the
  table after ``AUTO CDC``'s ``FROM``, or its ``FROM SNAPSHOT`` and ``WITH VERSION`` queries, or
  the query of an ``INSERT`` or ``REPLACE``. The clauses after ``KEYS`` name the source's columns,
  and are not read.
- **An unknown:** anything else that defines or fills a dataset, such as ``MERGE``, ``UPDATE`` or
  an ``INSERT`` that is not a flow's.
- **Followed:** ``USE CATALOG`` and ``USE SCHEMA``, which change the names after them in the same
  file or notebook, and ``SET``, whose value is used as ``${key}`` after it, before the pipeline's
  ``configuration``.

sqlglot parses queries, but not the statements around them: their expectations, schedules, flows
and ``LIVE`` fall back to a ``Command`` with nothing in it, or fail. So a statement's head is read
here from sqlglot's tokens, as far as the ``AS`` outside any parentheses, and what follows it is
parsed as the query it is.

A ``${key}`` is text put into the SQL before it runs. A table named by one whose value cannot be
read is an unknown, as is a table named by a ``:name`` parameter, which a run may give.

A pipeline's Python (``pipeline_python``, task 10.7) gives what it defines in the same records,
names its tables by the same rules, and has the SQL it runs read here too.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from sqlglot import exp, parse_one, tokenize
from sqlglot.tokens import Token, TokenType

from lineagepilot_core.graph.ids import split_relation_name
from lineagepilot_core.parsers.sql_parser import is_table, source_tables
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.databricks.bundle import FILE_SIZE_CAP
from lineagepilot_core.readers.databricks.resources import DIALECT

# What each dataset is called in the graph: its task's subkind (D-n). A table is Python's alone,
# whose decorator of that name makes a streaming table or a materialized view, as its query is
TABLE = "table"
MATERIALIZED_VIEW = "materialized_view"
STREAMING_TABLE = "streaming_table"
VIEW = "view"
# A value longer than this names no table, and is not put into the SQL
MAX_VALUE = 1_000
# A reason can name the reason before it, as each SET of a chain does
_MAX_WHY = 300
_PARAMETER = re.compile(r"\$\{([^{}]{1,200})\}")
_SET = re.compile(r"\ASET\s+([^=]{1,200}?)\s*=\s*(.*)\Z", re.I | re.S)
# What stands for a value that is not known, in SQL that still parses
_HOLE = re.compile(r"__lp_unknown_([0-9]+)__")
_WORD = re.compile(r"\w+")
_NOT_GIVEN = "which neither the pipeline's configuration nor SET gives"
# What may come between CREATE and TABLE or VIEW
_MODIFIERS = frozenset(
    {
        "OR",
        "REFRESH",
        "REPLACE",
        "PRIVATE",
        "TEMPORARY",
        "TEMP",
        "GLOBAL",
        "INCREMENTAL",
        "STREAMING",
        "LIVE",
        "MATERIALIZED",
        "EXTERNAL",
    }
)
# What CREATE makes that is no dataset
_NOT_DATASETS = frozenset(
    {"FUNCTION", "SCHEMA", "DATABASE", "NAMESPACE", "CATALOG", "VOLUME", "CONNECTION"}
)
# The statements other than CREATE that write a table
_WRITES = frozenset({"APPLY", "AUTO", "INSERT", "MERGE", "COPY", "UPDATE", "DELETE"})
# What starts a query that stands alone, and the statements that only tell of tables
_QUERIES = frozenset({"SELECT", "WITH", "FROM", "VALUES", "TABLE"})
_TELLS = frozenset({"SHOW", "DESCRIBE", "DESC", "EXPLAIN"})
# What a streaming table's own FLOW may be
_FLOWS = {"AUTO": "AUTO CDC", "INSERT": "INSERT", "REPLACE": "REPLACE"}
# What a :name parameter follows where it names a table
_BEFORE_A_TABLE = frozenset({TokenType.FROM, TokenType.JOIN, TokenType.COMMA, TokenType.L_PAREN})
# Tokens a WATERMARK's column may be before its DELAY OF
_MAX_WATERMARK = 50

# A table's name: [catalog, schema, table], None where it is not known
Table = list[str | None]
# Something not read: why, on which line, and its category when that is not SQL's
Unread = tuple[str, int] | tuple[str, int, UnknownCategory]


@dataclass(slots=True)
class TableRead:
    """A table a query reads, as its names resolve, and where. ``name`` is its name when it was
    written alone or with ``LIVE.``, which may be a private dataset's; ``own``, whether it was
    written with ``LIVE.``, and so is the pipeline's dataset of that name; ``guessed``, whether the
    name rests on a guess, such as an environment variable's default."""

    table: Table
    line: int
    name: str | None = None
    own: bool = False
    guessed: bool = False


@dataclass(slots=True)
class Dataset:
    """A dataset as a statement defines it."""

    kind: str
    name: str  # as the pipeline writes it, without LIVE.
    table: Table | None  # None for one that is not in the catalog, or whose name is not known
    line: int
    private: bool = False  # only the pipeline can read it, by its name
    reads: list[TableRead] = field(default_factory=list)
    unknowns: list[Unread] = field(default_factory=list)
    guessed: bool = False  # its name rests on a guess


@dataclass(slots=True)
class Flow:
    """What fills a dataset that something else defines: a SQL flow or a function in Python, with
    what it reads, or a statement that is not read, which says why in ``reason``."""

    table: Table | None  # the dataset it fills, where that is known
    name: str | None
    reason: str | None
    line: int
    what: str = ""  # as a message names it
    reads: list[TableRead] = field(default_factory=list)
    unknowns: list[Unread] = field(default_factory=list)
    category: UnknownCategory = UnknownCategory.SQL  # its reason's


class SqlSource:
    """One SQL file, or SQL notebook, of a pipeline. ``catalog`` and ``schema`` are the pipeline's
    defaults, None where they are not known; ``legacy``, whether its schema is the older ``target``,
    with which a name written without ``LIVE.`` is the workspace's own, not the pipeline's.
    ``values`` are its configuration's, and ``missing`` those that cannot be read, with why.
    ``spend`` is told how far the SQL grows as its values are put in, and raises to stop it."""

    def __init__(
        self,
        catalog: str | None,
        schema: str | None,
        legacy: bool,
        values: Mapping[str, str],
        missing: Mapping[str, str],
        spend: Callable[[int], None],
    ) -> None:
        self.catalog = catalog
        self.schema = schema
        self.legacy = legacy
        self.values = dict(values)
        self.missing = dict(missing)
        self.spend = spend
        self.datasets: list[Dataset] = []
        self.flows: list[Flow] = []
        self.unknowns: list[Unread] = []
        self.holes: list[tuple[str, str]] = []  # (as written, why its value is not known)

    def read(self, text: str, first_line: int = 1) -> None:
        """A file's SQL, or one cell of a notebook, which starts on ``first_line``."""
        tokens = _tokens(text)
        if isinstance(tokens, str):
            self.unknowns.append((tokens, first_line))
            return
        statement: list[Token] = []
        for token in [*tokens, None]:
            if token is not None and token.token_type is not TokenType.SEMICOLON:
                statement.append(token)
            elif statement:
                raw = text[statement[0].start : statement[-1].end + 1]
                self._statement(raw, first_line + statement[0].line - 1)
                statement = []

    def named(self, name: str, line: int, own: bool = False) -> TableRead | None:
        """The table that Python names by this text, such as ``spark.read.table``'s; ``own``, when
        it names a dataset of the pipeline's. None when it is no table's name."""
        found = parts_of(name)
        if found is None:
            return None
        live, parts = found
        own = own or live
        alone = parts[0] if len(parts) == 1 else None
        return TableRead(self._table(parts, own), line, alone, own)

    def run(self, text: str, line: int) -> Dataset:
        """What Python has Spark run as ``text``, which starts on ``line``: the tables it reads and
        what of it is not read, as a dataset's with no name. ``USE`` and ``SET`` are followed."""
        found = Dataset(VIEW, "", None, line)
        self.holes = []
        self.spend(len(text))
        filled = self._fill(text)
        if filled is None:
            why = f"the SQL is over {FILE_SIZE_CAP // 2**20} MB once its values are filled in"
            found.unknowns.append((why, line, UnknownCategory.LIMIT))
            return found
        tokens = _tokens(filled)
        if isinstance(tokens, str):
            found.unknowns.append((tokens, line))
            return found
        while tokens and tokens[-1].token_type is TokenType.SEMICOLON:
            tokens.pop()
        first = _word(tokens, 0)
        if first in _QUERIES or _type(tokens, 0) is TokenType.L_PAREN:
            self._query(found, filled, tokens, line)
        elif first == "SET":
            self._set(filled)
        elif first == "USE":
            before = len(self.unknowns)
            self._use(tokens, line)
            found.unknowns, self.unknowns = self.unknowns[before:], self.unknowns[:before]
        elif tokens and first not in _TELLS:
            found.unknowns.append((f"it runs {first or 'SQL'}, which is not read", line))
        return found

    # Statements

    def _statement(self, raw: str, line: int) -> None:
        self.holes = []
        text = self._fill(raw)
        if text is None:
            why = f"the SQL is over {FILE_SIZE_CAP // 2**20} MB once its values are filled in"
            self.unknowns.append((why, line))
            return
        tokens = _tokens(text)
        if isinstance(tokens, str):
            self.unknowns.append((tokens, line))
            return
        if not tokens:
            return
        first = _word(tokens, 0)
        if first == "SET":
            self._set(text)
        elif first == "USE":
            self._use(tokens, line)
        elif first == "CREATE":
            self._create(text, tokens, line)
        elif first in _WRITES:
            into = next((i for i in range(len(tokens)) if _word(tokens, i) == "INTO"), None)
            what = "APPLY CHANGES" if first == "APPLY" else "AUTO CDC" if first == "AUTO" else first
            # Delta Live Tables' APPLY CHANGES INTO, and AUTO CDC INTO, stood alone
            self._flow(what, text, tokens, into, line, cdc=first in ("APPLY", "AUTO"))

    def _set(self, text: str) -> None:
        """``SET key = value``: the value as it is written, quotes and all, for what follows."""
        found = _SET.match(text)
        if found is None:
            return
        key, value = found.group(1), found.group(2)
        self.values.pop(key, None)
        hole = _HOLE.search(value)
        if hole is not None:
            shown, why = self.holes[int(hole.group(1))]
            self.missing[key] = f"which SET gives from {shown}, {why}"[:_MAX_WHY]
        elif len(value) > MAX_VALUE:
            self.missing[key] = f"which SET gives a value of over {MAX_VALUE:,} characters"
        else:
            self.values[key] = " ".join(value.splitlines())

    def _use(self, tokens: list[Token], line: int) -> None:
        """``USE CATALOG c``, ``USE SCHEMA s`` and ``USE c.s``: where the names after it are."""
        what = _word(tokens, 1)
        named = what in ("CATALOG", "SCHEMA", "DATABASE", "NAMESPACE") and len(tokens) > 2
        parts, (shown, why), _ = self._name(tokens, 2 if named else 1)
        if parts is None:
            self.unknowns.append((f"what USE names, {shown}, is not known: {why}", line))
        self.legacy = False  # it says where a name is, whatever the pipeline's settings
        if what == "CATALOG" and named:
            # What schema a catalog alone leaves current is not documented for pipelines, so a name
            # written alone is matched by itself
            self.catalog, self.schema = (parts[-1] if parts else None), None
            return
        self.schema = parts[-1] if parts else None
        if parts is not None and len(parts) > 1:
            self.catalog = parts[-2]

    def _create(self, text: str, tokens: list[Token], line: int) -> None:
        i = 1
        modifiers = set()
        while _word(tokens, i) in _MODIFIERS:
            modifiers.add(_word(tokens, i))
            i += 1
        what = _word(tokens, i)
        if what in _NOT_DATASETS:
            return
        if what == "FLOW":
            self._create_flow(text, tokens, i + 1, line)
            return
        kind = _kind(what, modifiers)
        if kind is None:
            written = " ".join(_word(tokens, j) or "…" for j in range(min(i + 1, len(tokens))))
            why = f"{written} is not a pipeline's statement the reader knows, and is not read"
            self.unknowns.append((why, line))
            return
        i += 1
        if [_word(tokens, i + k) for k in range(3)] == ["IF", "NOT", "EXISTS"]:
            i += 3
        parts, (shown, why_not), i = self._name(tokens, i)
        private = bool(modifiers & {"PRIVATE", "TEMPORARY", "TEMP"}) or (
            kind == VIEW and "LIVE" in modifiers
        )
        dataset = Dataset(kind, shown, None, line, private)
        if parts is None:
            dataset.unknowns.append((f"its name, {shown}, is not known: {why_not}", line))
        else:
            live, parts = _without_live(parts)
            dataset.name = ".".join(parts)
            if not private:
                dataset.table = self._table(parts, own=True)
        self.datasets.append(dataset)
        self._body(dataset, text, tokens, i, line)

    def _body(self, dataset: Dataset, text: str, tokens: list[Token], i: int, line: int) -> None:
        """What follows a dataset's name: its query, after the ``AS`` outside any parentheses, or
        its own flow."""
        depth = 0
        for j in range(i, len(tokens)):
            kind = tokens[j].token_type
            if kind is TokenType.L_PAREN:
                depth += 1
            elif kind is TokenType.R_PAREN:
                depth -= 1
            elif depth:
                continue
            elif kind is TokenType.ALIAS:
                self._query(dataset, text, tokens[j + 1 :], line)
                return
            elif _word(tokens, j) == "FLOW" and _word(tokens, j + 1) in _FLOWS:
                if _word(tokens, j + 1) == "AUTO":
                    k = j + 3 if _word(tokens, j + 2) == "CDC" else j + 2
                    self._cdc(dataset, text, tokens, k, line)
                else:  # INSERT [ONCE] BY NAME, REPLACE WHERE … BY NAME, REPLACE USING …
                    self._insert(dataset, text, tokens, j + 2, line)
                return
        if dataset.kind != STREAMING_TABLE:  # one that flows fill has no query of its own
            dataset.unknowns.append(("the SQL cannot be parsed: it has no query", line))

    def _create_flow(self, text: str, tokens: list[Token], i: int, line: int) -> None:
        """``CREATE FLOW f [COMMENT …] [DEPENDS ON (…)] AS`` and what follows: ``AUTO CDC [ONCE]
        INTO t`` or ``INSERT [ONCE] INTO t BY NAME``, which are read, or else an unknown."""
        _, (flow, _), _ = self._name(tokens, i)
        depth = 0
        for k in range(i, len(tokens)):
            kind = tokens[k].token_type
            depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(kind, 0)
            if depth or kind is not TokenType.ALIAS:
                continue
            into = next((j for j in range(k, len(tokens)) if _word(tokens, j) == "INTO"), None)
            body = _word(tokens, k + 1)
            if body not in ("AUTO", "INSERT"):
                into = None  # what it fills is not read as a table's name
            self._flow(f"CREATE FLOW {flow}", text, tokens, into, line, cdc=body == "AUTO")
            return
        self._flow(f"CREATE FLOW {flow}", text, tokens, None, line, cdc=False)

    def _flow(
        self, what: str, text: str, tokens: list[Token], into: int | None, line: int, cdc: bool
    ) -> None:
        """A statement that fills a dataset. A flow's, with ``INTO`` at ``into``, is read: ``cdc``
        when it is ``AUTO CDC``'s or ``APPLY CHANGES``', else ``INSERT``'s. Another is an unknown
        about the dataset, which names the statement."""
        table = name = None
        read = what.startswith("CREATE FLOW") or cdc
        if into is None:
            self.flows.append(Flow(None, None, _not_read(what), line))
            return
        i = into + 1
        if _word(tokens, i) == "TABLE":
            i += 1
        parts, (shown, why), after = self._name(tokens, i)
        if parts is None:
            reason = _not_read(f"{what} into {shown}")
            if read:
                reason = f"{what} is not read: what it fills, {shown}, is not known: {why}"
            self.flows.append(Flow(None, None, reason, line))
            return
        _, parts = _without_live(parts)
        table = self._table(parts, own=True)
        name = parts[0] if len(parts) == 1 else None
        if not read:
            self.flows.append(Flow(table, name, _not_read(f"{what} into {shown}"), line))
            return
        flow = Flow(table, name, None, line, what)
        if cdc:
            self._cdc(flow, text, tokens, after, line)
        else:
            self._insert(flow, text, tokens, after, line)
        self.flows.append(flow)

    def _cdc(self, into: Dataset | Flow, text: str, tokens: list[Token], i: int, line: int) -> None:
        """What ``AUTO CDC`` reads from ``[ONCE] FROM`` at ``i``: the source as far as ``KEYS``, or
        a ``SNAPSHOT``'s query and the query of its ``WITH VERSION``."""
        if _word(tokens, i) == "ONCE":
            i += 1
        if _word(tokens, i) != "FROM":
            into.unknowns.append(("the SQL cannot be parsed: its AUTO CDC has no FROM", line))
            return
        if _word(tokens, i + 1) == "SNAPSHOT" and _type(tokens, i + 2) is TokenType.L_PAREN:
            end = _closing(tokens, i + 2)
            self._query(into, text, tokens[i + 3 : end], line)
            versions = end + 3
            if [_word(tokens, end + 1), _word(tokens, end + 2)] == ["WITH", "VERSION"] and (
                _type(tokens, versions) is TokenType.L_PAREN
            ):
                self._query(into, text, tokens[versions + 1 : _closing(tokens, versions)], line)
            return
        depth = 0
        end = len(tokens)
        for k in range(i + 1, len(tokens)):
            depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(tokens[k].token_type, 0)
            if not depth and _word(tokens, k) == "KEYS":
                end = k
                break
        # FROM and its source alone are a query that reads the source, as sqlglot parses them
        self._query(into, text, tokens[i:end], line)

    def _insert(
        self, into: Dataset | Flow, text: str, tokens: list[Token], i: int, line: int
    ) -> None:
        """What an ``INSERT`` or ``REPLACE`` flow reads: the query after its ``BY NAME`` and any
        ``REPLACE`` clause, which starts with the first word of a query outside any parentheses."""
        depth = 0
        for k in range(i, len(tokens)):
            kind = tokens[k].token_type
            starts = _word(tokens, k) in _QUERIES or (
                kind is TokenType.L_PAREN
                and [_word(tokens, k - 2), _word(tokens, k - 1)] == ["BY", "NAME"]
            )
            if not depth and starts:
                self._query(into, text, tokens[k:], line)
                return
            depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(kind, 0)
        into.unknowns.append(("the SQL cannot be parsed: it has no query", line))

    # Queries

    def _query(self, dataset: Dataset | Flow, text: str, tokens: list[Token], line: int) -> None:
        """The tables a dataset's query reads, or a flow's."""
        if not tokens:
            dataset.unknowns.append(("the SQL cannot be parsed: it has no query", line))
            return
        first = line + tokens[0].line - 1
        sql = self._plain(text, tokens)
        try:
            tree = parse_one(sql, dialect=DIALECT)
            tables = source_tables(tree) if isinstance(tree, exp.Query) else []
        except Exception as e:  # sqlglot can raise others than its own on hostile input
            dataset.unknowns.append((f"the SQL cannot be parsed: {type(e).__name__}", first))
            return
        if not isinstance(tree, exp.Query | exp.Values):
            dataset.unknowns.append(("the SQL cannot be parsed: its query is not a SELECT", first))
            return
        for table in tables:
            at = first + (table.this.meta.get("line") or 1) - 1
            parts = [p for p in (table.catalog, table.db, table.name) if p]
            if not is_table(table):
                if not isinstance(table.this, exp.Anonymous) or not _is_identifier(table.this):
                    continue  # a function that gives rows, as read_files does, reads no table
                literal = _literal_identifier(table.this)
                if literal is None:
                    why = "a table is named by IDENTIFIER(…), which is worked out when it runs"
                    dataset.unknowns.append((why, at))
                    continue
                parts = literal
            hole = next((m for p in parts for m in [_HOLE.search(p)] if m), None)
            if hole is not None:
                shown, why = self.holes[int(hole.group(1))]
                name = self._shown(".".join(parts))
                dataset.unknowns.append((f"the table {name} is named by {shown}, {why}", at))
                continue
            live, parts = _without_live(parts)
            name = parts[0] if len(parts) == 1 else None
            dataset.reads.append(TableRead(self._table(parts, own=live), at, name, live))

    def _plain(self, text: str, tokens: list[Token]) -> str:
        """A query as sqlglot reads it: without its streams' watermarks, which sqlglot does not know
        and which read no table, and with something in place of each ``:name`` that may name one,
        which sqlglot would leave out of the name. The lines stay as they are."""
        edits: list[tuple[int, int, str]] = []
        k = 0
        while k < len(tokens):
            token = tokens[k]
            if _word(tokens, k) == "WATERMARK" and (end := _watermark(tokens, k)) is not None:
                lines = text.count("\n", token.start, tokens[end].end + 1)
                edits.append((token.start, tokens[end].end + 1, " " + "\n" * lines))
                k = end
            elif (
                token.token_type is TokenType.COLON
                and k > 0
                and (
                    tokens[k - 1].token_type in _BEFORE_A_TABLE or _word(tokens, k - 1) == "STREAM"
                )
                and _word(tokens, k + 1)
                and tokens[k + 1].start == token.end + 1
            ):
                after = tokens[k + 1]
                hole = self._hole(f":{after.text}", "a parameter that a run may give")
                edits.append((token.start, after.end + 1, hole))
                k += 1
            k += 1
        out = []
        at = tokens[0].start
        for start, end, instead in edits:
            out += [text[at:start], instead]
            at = end
        return "".join([*out, text[at : tokens[-1].end + 1]])

    # Names

    def _name(self, tokens: list[Token], i: int) -> tuple[list[str] | None, tuple[str, str], int]:
        """The name at ``tokens[i]``, in parts; as it is shown, with why it is not known when it is
        not, and then the parts are None; and where the next token is."""
        if _word(tokens, i) == "IDENTIFIER" and _type(tokens, i + 1) is TokenType.L_PAREN:
            end = i + 2
            depth = 1
            while end < len(tokens) and depth:
                depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(_type(tokens, end), 0)
                end += 1
            if end == i + 4 and _type(tokens, i + 2) is TokenType.STRING:
                return self._checked(_split(tokens[i + 2].text), tokens[i + 2].text, end)
            return None, ("IDENTIFIER(…)", "it is worked out when it runs"), end
        parts: list[str] = []
        while i < len(tokens):
            token = tokens[i]
            if token.token_type is not TokenType.IDENTIFIER and not _word(tokens, i):
                break
            parts.append(token.text)
            i += 1
            if _type(tokens, i) is not TokenType.DOT:
                break
            i += 1
        return self._checked(parts or None, ".".join(parts), i)

    def _checked(
        self, parts: list[str] | None, text: str, i: int
    ) -> tuple[list[str] | None, tuple[str, str], int]:
        shown = self._shown(text) or "(none)"
        hole = _HOLE.search(text)
        if hole is not None:
            return None, (shown, f"it holds {', '.join(self.holes[int(hole.group(1))])}"), i
        if parts is None or not 1 <= len(parts) <= 3:
            return None, (shown, "it is not a table's name"), i
        return parts, (shown, ""), i

    def _table(self, parts: list[str], own: bool) -> Table:
        """A name in full, as far as it is known. ``own`` is a name of the pipeline's own: a dataset
        it defines, or one it reads through ``LIVE.``"""
        if len(parts) == 3:
            return list(parts)
        # In the legacy mode a name of the workspace's own has the workspace's defaults, which are
        # not in the bundle
        catalog, schema = (None, None) if self.legacy and not own else (self.catalog, self.schema)
        if len(parts) == 2:
            return [catalog, *parts]
        return [catalog if schema is not None else None, schema, parts[0]]

    # Values

    def _fill(self, raw: str) -> str | None:
        """A statement with each ``${key}`` filled in, or with something in its place when its value
        is not known. None when that would make it too large."""
        out: list[str] = []
        at = size = 0
        for found in _PARAMETER.finditer(raw):
            key = found.group(1).strip()
            value = self.values.get(key)
            if value is None:
                why = self.missing.get(key, _NOT_GIVEN)
                value = self._hole(found.group(0), why)
            out += [raw[at : found.start()], value]
            at = found.end()
            size += len(value)
            if size > FILE_SIZE_CAP:
                return None
        if not out:
            return raw
        self.spend(size)
        return "".join([*out, raw[at:]])

    def _hole(self, shown: str, why: str) -> str:
        self.holes.append((shown, why))
        return f"__lp_unknown_{len(self.holes) - 1}__"

    def _shown(self, text: str) -> str:
        return _HOLE.sub(lambda m: self.holes[int(m.group(1))][0], text)[:200]


def _tokens(text: str) -> list[Token] | str:
    """The SQL's tokens, or why it has none."""
    try:
        return tokenize(text, read=DIALECT)
    except Exception as e:  # as the parser's
        return f"the SQL cannot be read: {type(e).__name__}"


def _type(tokens: list[Token], i: int) -> TokenType | None:
    return tokens[i].token_type if 0 <= i < len(tokens) else None


def _word(tokens: list[Token], i: int) -> str:
    """The token at ``i`` as an upper-case word, when it is one and not a quoted name or text."""
    if _type(tokens, i) in (None, TokenType.IDENTIFIER, TokenType.STRING):
        return ""
    return tokens[i].text.upper() if _WORD.fullmatch(tokens[i].text) else ""


def _kind(what: str, modifiers: set[str]) -> str | None:
    """What ``CREATE <modifiers> TABLE`` or ``VIEW`` defines in a pipeline, or None for what a
    pipeline does not."""
    if what == "VIEW":
        return MATERIALIZED_VIEW if "MATERIALIZED" in modifiers else VIEW
    if what == "TABLE" and modifiers & {"STREAMING", "INCREMENTAL"}:
        return STREAMING_TABLE
    if what == "TABLE" and "LIVE" in modifiers:
        return MATERIALIZED_VIEW
    return None


def _closing(tokens: list[Token], i: int) -> int:
    """Where the parenthesis that opens at ``i`` closes, or the end."""
    depth = 0
    for k in range(i, len(tokens)):
        depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(tokens[k].token_type, 0)
        if not depth:
            return k
    return len(tokens)


def _not_read(what: str) -> str:
    return f"{what} is not read: only a dataset's query and its flows are"


def parts_of(name: str) -> tuple[bool, list[str]] | None:
    """A table's name in parts, and whether ``LIVE.`` came before them. None when it is none."""
    parts = _split(name)
    return _without_live(parts) if parts is not None and len(parts) <= 3 else None


def _without_live(parts: list[str]) -> tuple[bool, list[str]]:
    """Whether a name is ``LIVE.<name>``, and the name without it."""
    if len(parts) == 2 and parts[0].upper() == "LIVE":
        return True, parts[1:]
    return False, parts


def _watermark(tokens: list[Token], k: int) -> int | None:
    """The last token of the ``WATERMARK <column> DELAY OF INTERVAL <n> <unit>`` at ``k``; None when
    it is not one, as a column named watermark is not."""
    for m in range(k + 2, min(k + _MAX_WATERMARK, len(tokens) - 3)):
        if [_word(tokens, m + n) for n in range(3)] == ["DELAY", "OF", "INTERVAL"]:
            unit = _word(tokens, m + 4).rstrip("S")
            return m + 4 if unit in _UNITS else m + 3
    return None


_UNITS = frozenset(
    {"MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "YEAR"}
)


def _is_identifier(function: exp.Anonymous) -> bool:
    return str(function.this).upper() == "IDENTIFIER"


def _literal_identifier(function: exp.Anonymous) -> list[str] | None:
    """The name in ``IDENTIFIER('a.b.c')``, in parts; None when it is worked out when it runs."""
    arguments = function.expressions
    if len(arguments) != 1 or not arguments[0].is_string:
        return None
    parts = _split(arguments[0].name)
    return parts if parts is not None and len(parts) <= 3 else None


def _split(name: str) -> list[str] | None:
    parts = split_relation_name(name) if len(name) <= MAX_VALUE else None
    return [part for part, _ in parts] if parts else None
