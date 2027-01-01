"""Databricks SQL's session variables, as far as a task's SQL sets them from literals, and the SQL
each ``EXECUTE IMMEDIATE`` may then run (LP-2yac).

A SQL file task runs its statements one at a time, so SQL that needs a name worked out first is
written with session variables::

    DECLARE OR REPLACE VARIABLE source_schema STRING;
    SET VAR source_schema = CASE chosen WHEN 'dbt' THEN 'dbt_marts' WHEN 'native' THEN 'gold' END;
    SET VAR view_sql = 'CREATE OR REPLACE VIEW s.v AS SELECT * FROM n.' || source_schema || '.t';
    EXECUTE IMMEDIATE view_sql;

- **What a variable may hold** is worked out from what it is set to: a string or number, ``NULL``,
  another variable, ``||`` and ``concat`` of those, and a ``CASE``. A ``CASE`` may take each of
  its branches, unless its subject is known, as ``CASE 'dbt' WHEN …`` is. Anything else, such as
  a query, is known only when the job runs: a hole in the text. A variable named twice in one
  expression has one value there: each of its values is tried in turn.
- **What ``EXECUTE IMMEDIATE`` runs** is each text its statement or variable may hold, up to
  ``MAX_CHOICES`` of them; a text that is ``NULL`` runs nothing. A hole is put in as a name of its
  own, ``HOLE``, so a table whose name has one is known only when it runs; or as ``0``, where a
  name cannot go, as after ``VERSION AS OF``. A text that is all hole, and too many texts, are not
  read.
- **Nothing runs**: the SQL is tokenized and parsed by sqlglot, never sent anywhere.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from itertools import product

import sqlglot
from sqlglot import exp
from sqlglot.tokens import Token, TokenType

# The texts an EXECUTE IMMEDIATE may run, past which it is not read; and the ways of giving the
# variables an expression names their values, past which it is not worked out
MAX_CHOICES = 16
# The most characters a text built with ``||`` or ``concat`` may hold: past it, not known.
# ``SET VAR x = x || x`` doubled it each time it ran (12.3)
MAX_TEXT = 1_000_000
_MAX_TRIES = 256
# A part of a text known only when the job runs, where a name may go, and where one may not
HOLE = "lp_known_when_it_runs"
_NUMBER = "0"
_UNKNOWN = "\x00"  # such a part, inside a text
_IMMEDIATE = re.compile(r"^\s*EXECUTE\s+IMMEDIATE\s+", re.I)
_STARTS = re.compile(r"^\s*(DECLARE|SET|EXECUTE)\b", re.I)

# What a value may be: each text it may hold, None for NULL. A value that is not known at all is
# None in place of the set
Choices = frozenset[str | None]
_NULL: Choices = frozenset({None})
_HOLE: Choices = frozenset({_UNKNOWN})


@dataclass
class Executed:
    """An ``EXECUTE IMMEDIATE`` at ``line``: the texts it may run, each with ``_UNKNOWN`` where a
    part is known only when it runs (``placed`` fills those in); or, with none, why it is not
    read."""

    line: int
    texts: list[str]
    why: str | None = None


class Session:
    """The session variables of a task's SQL, statement by statement, across its cells."""

    def __init__(self, dialect: str) -> None:
        self.dialect = dialect
        self.variables: dict[str, Choices | None] = {}

    def read(self, text: str, first_line: int = 1) -> list[Executed]:
        """Each ``EXECUTE IMMEDIATE`` of ``text``, after the variables it sets before it."""
        found: list[Executed] = []
        for statement, line in _statements(text, self.dialect):
            begins = _STARTS.match(statement)
            if begins is None:
                continue
            if begins.group(1).upper() == "EXECUTE":
                executed = self._execute(statement, first_line + line - 1)
                if executed is not None:
                    found.append(executed)
                continue
            try:
                tree = sqlglot.parse_one(statement, dialect=self.dialect)
            except Exception:  # sqlglot can raise others than its own, as pipeline_sql says (12.3)
                continue
            if isinstance(tree, exp.Declare):
                self._declare(tree)
            elif isinstance(tree, exp.Set):
                self._set(tree)
        return found

    def _declare(self, tree: exp.Declare) -> None:
        for item in tree.expressions:
            names = item.this if isinstance(item.this, list) else [item.this]
            default = item.args.get("default")
            value = self._choices(default) if isinstance(default, exp.Expression) else _NULL
            for name in names:
                if isinstance(name, exp.Expression):
                    self.variables[name.name.lower()] = value

    def _set(self, tree: exp.Set) -> None:
        for item in tree.expressions:
            assignment = item.this if isinstance(item, exp.SetItem) else None
            if not isinstance(assignment, exp.EQ):
                continue
            target, value = assignment.this, assignment.expression
            if isinstance(target, exp.Column) and not target.table:
                self.variables[target.name.lower()] = self._choices(value)
            elif isinstance(target, exp.Tuple):
                for column in target.expressions:
                    if isinstance(column, exp.Column):
                        self.variables[column.name.lower()] = None

    def _execute(self, statement: str, line: int) -> Executed | None:
        rest = _IMMEDIATE.sub("", statement, count=1)
        if rest == statement:
            return None
        written = _before_clauses(rest, self.dialect)
        try:
            tree = sqlglot.parse_one(f"SELECT {written}", dialect=self.dialect)
        except Exception:  # sqlglot can raise others than its own, as pipeline_sql says (12.3)
            tree = None
        expressions = tree.expressions if isinstance(tree, exp.Select) else []
        if len(expressions) != 1:
            return Executed(line, [], "the SQL it runs cannot be parsed")
        choices = self._choices(expressions[0])
        texts = sorted(c for c in choices if c is not None) if choices is not None else []
        if choices is None or any(not t.replace(_UNKNOWN, "").strip() for t in texts):
            return Executed(line, [], "the SQL it runs is known only when the job runs")
        if len(texts) > MAX_CHOICES:
            why = f"the SQL it runs is one of more than {MAX_CHOICES} texts, which are not read"
            return Executed(line, [], why)
        return Executed(line, texts)

    def _choices(self, node: exp.Expression) -> Choices | None:
        """What an expression may be, with each variable it names given each of its values in
        turn; None when it is not known at all."""
        names = sorted({c.name.lower() for c in node.find_all(exp.Column) if not c.table})
        domains = [sorted(self.variables.get(name) or _HOLE, key=str) for name in names]
        tries = 1
        for domain in domains:
            tries *= len(domain)
        if tries > _MAX_TRIES:
            return None
        found: set[str | None] = set()
        for chosen in product(*domains):
            value = self._value(node, dict(zip(names, chosen, strict=True)))
            if value is None:
                return None
            found |= value
        return frozenset(found)

    def _value(self, node: exp.Expression, env: dict[str, str | None]) -> Choices | None:
        """What an expression may be when each variable it names has the value ``env`` gives it;
        None when it is not known at all."""
        if isinstance(node, exp.Paren):
            return self._value(node.this, env)
        if isinstance(node, exp.Literal):
            return frozenset({node.this}) if isinstance(node.this, str) else None
        if isinstance(node, exp.Null):
            return _NULL
        if isinstance(node, exp.Column) and not node.table:
            return frozenset({env.get(node.name.lower(), _UNKNOWN)})
        if isinstance(node, exp.DPipe):
            return self._joined([node.this, node.expression], env)
        if isinstance(node, exp.Concat):
            return self._joined(list(node.expressions), env)
        if isinstance(node, exp.Case):
            return self._case(node, env)
        return _HOLE

    def _joined(self, parts: list[exp.Expression], env: dict[str, str | None]) -> Choices | None:
        """What ``||`` or ``concat`` of the parts may be. NULL in a part makes the whole NULL, as
        in Databricks."""
        each: list[Choices] = []
        tries = 1
        for part in parts:
            value = self._value(part, env)
            if value is None:
                return None
            each.append(value)
            tries *= len(value)
            if tries > _MAX_TRIES:
                return None
        joined: set[str | None] = set()
        for chosen in product(*each):
            if None in chosen:
                joined.add(None)
                continue
            if sum(len(c) for c in chosen if c is not None) > MAX_TEXT:
                return None
            joined.add("".join(c for c in chosen if c is not None))
        return frozenset(joined)

    def _case(self, node: exp.Case, env: dict[str, str | None]) -> Choices | None:
        """Each branch a ``CASE`` may take: when its subject is known, the one whose ``WHEN`` it
        is, else its ``ELSE`` or NULL; when it is not, or it has no subject, any of them."""
        subject = self._value(node.this, env) if node.this is not None else None
        known = subject is not None and all(s is None or _UNKNOWN not in s for s in subject)
        found: set[str | None] = set()
        matched: set[str | None] = set()
        for branch in node.args.get("ifs") or ():
            if known and subject is not None:
                when = self._value(branch.this, env)
                if when is not None and not subject & when:
                    continue
                matched |= when or set()
            value = self._value(branch.args["true"], env)
            if value is None:
                return None
            found |= value
        if not known or subject is None or subject - matched:
            default = node.args.get("default")
            value = self._value(default, env) if isinstance(default, exp.Expression) else _NULL
            if value is None:
                return None
            found |= value
        return frozenset(found)


def placed(text: str, where_a_name_goes: bool = True) -> str:
    """A text an ``EXECUTE IMMEDIATE`` may run, its holes filled in: with ``HOLE``, a name, or
    with ``0`` where a name cannot go."""
    return text.replace(_UNKNOWN, HOLE if where_a_name_goes else _NUMBER)


def _statements(text: str, dialect: str) -> list[tuple[str, int]]:
    """Each statement of the text, split on semicolons, and the line it starts on."""
    try:
        tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(text)
    except Exception:  # sqlglot can raise others than its own, as pipeline_sql says (12.3)
        return []
    found: list[tuple[str, int]] = []
    statement: list[Token] = []
    for token in [*tokens, None]:
        if token is not None and token.token_type is not TokenType.SEMICOLON:
            statement.append(token)
        elif statement:
            found.append((text[statement[0].start : statement[-1].end + 1], statement[0].line))
            statement = []
    return found


def _before_clauses(text: str, dialect: str) -> str:
    """What ``EXECUTE IMMEDIATE`` runs, without the ``INTO`` and ``USING`` that may follow."""
    try:
        tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(text)
    except Exception:  # sqlglot can raise others than its own, as pipeline_sql says (12.3)
        return text.strip()
    for token in tokens:
        if token.token_type is TokenType.INTO or token.text.upper() == "USING":
            return text[: token.start].strip()
    return text.strip()
