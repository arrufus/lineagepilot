"""Check the LookML parser against lkml 1.3.7 (task 9.1, design_next_phase section 9).

lkml is the reference for what valid LookML parses to, though it is not shipped
(``readers/looker/lookml.py`` says why). CI runs this with lkml installed beside the package:

    uv run --no-config --no-project --python 3.13 --with "lkml==1.3.7" --with-editable . \
        python scripts/lookml_conformance.py

Both parsers read every file in tests/fixtures/looker/lookml/, and LookML generated at random from
a fixed seed. Each tree is compared as kind, key, name, line of the key and value, item by item.
With ``--record FILE``, lkml's trees for the fixture files are written to that file:
tests/fixtures/looker/lookml_trees.json is what the offline test reads.

The generated LookML is valid and keeps each key once per block, as lkml requires; the inputs on
which the two parsers differ on purpose are unit tests (tests/readers/looker/test_lookml.py).
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from importlib.metadata import version
from pathlib import Path
from typing import Any

import lkml
from lkml.tree import BlockNode, ExpressionSyntaxToken, ListNode, PairNode, QuotedSyntaxToken

from lineagepilot_core.readers.looker import lookml

LKML_VERSION = "1.3.7"
FIXTURES = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "looker" / "lookml"
SEED = 9_1
GENERATED = 3_000


def tree_of_ours(items: tuple[lookml.Item, ...]) -> list[Any]:
    """The comparable form of this parser's items."""
    out: list[Any] = []
    for item in items:
        if isinstance(item, lookml.Block):
            out.append(["block", item.key, item.name, item.line, tree_of_ours(item.items)])
        elif isinstance(item, lookml.Pair):
            out.append(["pair", item.key, item.line, item.value.kind, item.value.text])
        else:
            out.append(["list", item.key, item.line, [_list_item_of_ours(i) for i in item.items]])
    return out


def _list_item_of_ours(item: lookml.Value | lookml.Pair) -> list[Any]:
    if isinstance(item, lookml.Pair):
        return ["pair", item.key, item.line, item.value.kind, item.value.text]
    return ["value", item.kind, item.text]


def _kind_of_lkml(token: Any) -> str:
    if isinstance(token, ExpressionSyntaxToken):
        return lookml.EXPRESSION
    if isinstance(token, QuotedSyntaxToken):
        return lookml.QUOTED
    return lookml.LITERAL


def tree_of_lkml(items: Any) -> list[Any]:
    """The same form of lkml's parse tree. lkml gives a value the line it ends on, so only
    keys' lines are compared; this parser's value lines are unit tests."""
    out: list[Any] = []
    for item in items:
        if isinstance(item, BlockNode):
            name = item.name.value if item.name is not None else None
            out.append(
                [
                    "block",
                    item.type.value,
                    name,
                    item.line_number,
                    tree_of_lkml(item.container.items),
                ]
            )
        elif isinstance(item, PairNode):
            out.append(
                [
                    "pair",
                    item.type.value,
                    item.line_number,
                    _kind_of_lkml(item.value),
                    item.value.value,
                ]
            )
        elif isinstance(item, ListNode):
            listed = []
            for entry in item.items:
                if isinstance(entry, PairNode):
                    listed.append(
                        [
                            "pair",
                            entry.type.value,
                            entry.line_number,
                            _kind_of_lkml(entry.value),
                            entry.value.value,
                        ]
                    )
                else:
                    listed.append(["value", _kind_of_lkml(entry), entry.value])
            out.append(["list", item.type.value, item.line_number, listed])
        else:
            raise TypeError(f"unexpected lkml node {item!r}")
    return out


def parse_both(text: str) -> tuple[Any, Any]:
    """Each parser's tree, or the name of the error it raised."""
    try:
        ours: Any = tree_of_ours(lookml.parse(text))
    except lookml.LookMLError as e:
        ours = f"LookMLError: {e}"
    try:
        theirs: Any = tree_of_lkml(lkml.parse(text).container.items)
    except Exception as e:  # lkml raises SyntaxError, KeyError and IndexError
        theirs = f"{type(e).__name__}: {e}"
    return ours, theirs


# Generated LookML. Every piece is valid, and every block holds each key at most once.

# Literals cannot hold a space, ":", a brace, "," or "]", but may hold ";", "#", '"' and "["
_WORDS = [
    "orders",
    "customers",
    "id",
    "created",
    "amount",
    "yes",
    "no",
    "number",
    "string",
    "time",
    "left_outer",
    "many_to_one",
    "analytics.orders",
    "a.b.c",
    "5",
    "1.5",
    "+orders",
    "x_1",
    "$orders.id",
    "string;",
    "a#b",
    'a"b',
    "a[b",
    "100%",
    "*",
    "-1",
    "ñame",
    "/views/*.view",
]
_STRINGS = [
    "",
    "Orders",
    "two\nlines",
    'say \\"hi\\"',
    "back\\\\slash",
    "{% if x %}y{% endif %}",
    "a;;b",
    "# not a comment",
    "{}[],:",
    "https://example.com/x?y=1",
    "naïve ✓",
    "\t tab",
]
_SQL = [
    "${TABLE}.id",
    "  ${TABLE}.amount * 100  ",
    "SELECT id,\n  amount\nFROM ${orders.SQL_TABLE_NAME}",
    "CASE WHEN ${status} = 'x' THEN 1 ELSE 0 END",
    "{% condition f %} x {% endcondition %}",
    "-- a comment; with one semicolon\nSELECT 1",
    "",
    '\n\n  SELECT "q" # not a lookml comment\n',
    '<a href="{{ value }}">{{ rendered_value }}</a>',
    "${a} ; ${b}",
]
_GAPS = [" ", "  ", "\t", "\n", "\n\n  ", " # a comment\n", "\n# a comment\n  "]
_AFTER_COLON = ["", " ", "\n"]
_BEFORE_END = [" ", "", "\n  "]


class Generator:
    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.count = 0

    def gap(self, optional: bool = False) -> str:
        if optional and self.rng.random() < 0.3:
            return ""
        return self.rng.choice(_GAPS)

    def key(self) -> str:
        self.count += 1
        return (
            self.rng.choice(
                [
                    "view",
                    "dimension",
                    "measure",
                    "explore",
                    "join",
                    "type",
                    "label",
                    "k",
                    "field",
                    "hidden",
                    "value_format",
                ]
            )
            + f"_{self.count}"
        )

    def colon(self) -> str:
        return self.rng.choice([":", ":", ":", "::"]) + self.rng.choice([" ", " ", "", "\n  "])

    def literal(self) -> str:
        word = self.rng.choice(_WORDS)
        return "- " + word.lstrip("-+") if self.rng.random() < 0.05 else word

    def quoted(self) -> str:
        return '"' + self.rng.choice(_STRINGS) + '"'

    def value(self) -> str:
        return self.literal() if self.rng.random() < 0.6 else self.quoted()

    def expression(self, used: set[str]) -> str | None:
        free = sorted(lookml.EXPRESSION_KEYS - used)
        if not free:
            return None
        key = self.rng.choice(free)
        used.add(key)
        after, sql, before = (self.rng.choice(x) for x in (_AFTER_COLON, _SQL, _BEFORE_END))
        return f"{key}:{after}{sql}{before};;"

    def items(self, depth: int, budget: int) -> str:
        parts, used = [], set()
        for _ in range(self.rng.randint(0, budget)):
            roll = self.rng.random()
            if roll < 0.15:
                piece = self.expression(used)
                if piece is None:
                    continue
            elif roll < 0.45 and depth < 6:
                name = self.rng.choice(["", self.literal().replace("- ", "-") + " "])
                inner = self.items(depth + 1, max(1, budget - 2))
                piece = (
                    f"{self.key()}{self.colon()}{name}{{{self.gap(True)}{inner}{self.gap(True)}}}"
                )
            elif roll < 0.65:
                piece = f"{self.key()}{self.colon()}{self.list()}"
            else:
                piece = f"{self.key()}{self.colon()}{self.value()}"
            parts.append(piece)
        return "".join(p + self.gap() for p in parts)

    def list(self) -> str:
        n = self.rng.randint(0, 5)
        if n == 0:
            return "[" + self.gap(True) + "]"
        if self.rng.random() < 0.3:
            used: set[str] = set()
            entries = []
            for _ in range(n):
                if self.rng.random() < 0.15 and (expr := self.expression(used)):
                    entries.append(expr)
                else:
                    entries.append(f"{self.key()}{self.colon()}{self.value()}")
        else:
            entries = [self.value() for _ in range(n)]
        lead = "," if self.rng.random() < 0.1 else ""
        trail = "," if self.rng.random() < 0.2 else ""
        sep = self.rng.choice([",", ", ", ",\n  ", " , "])
        return f"[{lead}{self.gap(True)}{sep.join(entries)}{trail}{self.gap(True)}]"

    def document(self) -> str:
        return self.gap(True) + self.items(0, 8)


def cases() -> list[tuple[str, str]]:
    found = [(p.name, p.read_text(encoding="utf-8")) for p in sorted(FIXTURES.glob("*.lkml"))]
    gen = Generator(random.Random(SEED))
    found += [(f"generated {i}", gen.document()) for i in range(GENERATED)]
    return found


def main() -> int:
    options = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    options.add_argument("--record", type=Path, help="write lkml's trees for the fixture files")
    options.add_argument(
        "--any-version",
        action="store_true",
        help=f"compare with the lkml installed, not only {LKML_VERSION}: the drift watch's newest",
    )
    args = options.parse_args()
    if version("lkml") != LKML_VERSION and not args.any_version:
        sys.stderr.write(f"lkml is {version('lkml')}, not {LKML_VERSION}\n")
        return 2

    differ, failed, recorded = 0, 0, {}
    every = cases()
    for name, text in every:
        ours, theirs = parse_both(text)
        if isinstance(theirs, str):
            # Generated LookML is valid, and so are the fixtures: lkml must read every one
            failed += 1
            sys.stderr.write(f"lkml cannot read {name}: {theirs}\n{text}\n\n")
            continue
        if ours != theirs:
            differ += 1
            sys.stderr.write(f"DIFFERENT: {name}\n{text}\nours:  {ours}\nlkml:  {theirs}\n\n")
        if not name.startswith("generated"):
            recorded[name] = theirs

    sys.stdout.write(
        f"{len(every) - differ - failed} of {len(every)} agree "
        f"({len(every) - GENERATED} fixture files, {GENERATED} generated); "
        f"{differ} differ, {failed} unread by lkml\n"
    )
    if args.record:
        args.record.write_text(
            json.dumps(recorded, indent=1, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        sys.stdout.write(f"recorded {len(recorded)} trees in {args.record}\n")
    return 1 if differ or failed else 0


if __name__ == "__main__":
    sys.exit(main())
