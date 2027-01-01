"""LookML's structure: includes, extends and refinements, resolved as Looker does (task 9.2).

Looker's reference, as published on 26 November 2026, says how, and the reader follows it.

**Includes make a model.** A model has the files it includes, and the files they include, in
order: a file's own includes come before it, and a file is taken once, where it is first included.
Refinements are applied in that order, so one view can be refined differently in two models. So
each model is read on its own: its scope is that ordered list of files.

A file no other file includes, such as a view file of a Looker Block that ships no model, is
read the same way, as a scope of its own. So every view in the workspace is read, whether or not a
model includes it, and each says which models it is in.

**Extends copy, refinements change.** For a view or an explore, Looker applies, each step winning
over the ones before it:

1. what it extends, in the order listed, a later one winning over an earlier one;
2. what its refinements extend, appended to that list;
3. the object itself;
4. its refinements, in scope order.

What is extended is the object as resolved in the same scope, refinements and all, without its
``extension``, ``final`` or ``extends``. A chain of extends is followed up to ``MAX_EXTENDS``,
and an object named twice in one ``extends`` is extended once.

**Merging** is by name, parameter by parameter: a field, a join or any other named block merges
with the one of the same name, and ``derived_table: { … }`` with ``derived_table``. A later value
replaces an earlier one, except that:

- the additive parameters (``ADDITIVE``) keep both, such as a field's ``link`` and an explore's
  ``join``;
- a list with ``EXTENDED*`` in it has the earlier list put in its place;
- a ``sql:`` with ``${EXTENDED}`` in it has the earlier ``sql:`` put in its place.

Each of these can double what it merges, and a chain of extends doubles it again at each step, so
what merging builds is counted against ``MAX_MERGED`` before it is built, and a ``sql:`` filled
in past ``MAX_VALUE`` characters, which is as long as a value written can be, is not built
(LP-257.3.2). Either ends the read with ``TooMuchWork``.

**What it gives** is each view, as each model sees it, and each model's explores, with the
parameters later tasks read (``to_json``): a view's table, its derived table and its fields
(tasks 9.3 and 9.4), and an explore's views. Constants are filled in, and Liquid is an unknown.

**Unknowns**, each at the line that causes it: an ``extends`` that names an object the scope does
not have, or that comes back to itself; a refinement of an object the scope does not have; and an
object defined twice in one scope, which Looker rejects. Each is ``not_literal``.

Variants: a view resolved from the same definitions, the same extends and the same refinements in
two scopes is the same, and is resolved once.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.looker import liquid
from lineagepilot_core.readers.looker.ids import explore_id, field_id, model_name, view_id
from lineagepilot_core.readers.looker.lookml import MAX_VALUE, Block, Item, ListValue, Pair, Value
from lineagepilot_core.readers.looker.projects import Constants, Project

VIEW, EXPLORE = "view", "explore"
# Parameters whose values add up when merged, from Looker's reference on extends and refinements
ADDITIVE = frozenset(
    {
        "action",
        "filters",
        "link",
        "allowed_value",
        "bind_filters",
        "dev_filters",
        "sorts",
        "extends",
        "access_filter",
        "aggregate_table",
        "join",
        "query",
    }
)
# What an extending object does not take from what it extends
NOT_INHERITED = frozenset({"extension", "final", "extends"})
EXTENDED_LIST = "EXTENDED*"
EXTENDED_SQL = "${EXTENDED}"
# A chain of extends longer than this is not followed
MAX_EXTENDS = 50
# Files and includes walked, and objects resolved, across every scope of one read
MAX_SCOPE_WORK = 2_000_000
# What merging builds, across one read: the characters of each SQL text with ${EXTENDED} filled in,
# and the items of each list and parameter it joins or copies
MAX_MERGED = 32 * 1024 * 1024
FIELD_KEYS = ("dimension", "dimension_group", "measure", "filter", "parameter")
# The SQL a field's value is computed from (task 9.4 reads what each names)
_FIELD_VALUES = ("sql", "sql_start", "sql_end", "sql_latitude", "sql_longitude", "sql_distinct_key")
_FIELD_LISTS = ("timeframes", "intervals")
# A parameter its block may hold more than once, each kept: a case: dimension's when: (LP-qezc)
_REPEATED = frozenset({("case", "when")})


class TooMuchWork(Exception):
    """The includes or the objects would take more work than ``MAX_SCOPE_WORK``."""


# ---------------------------------------------------------------------------------------------
# Merged LookML
# ---------------------------------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Leaf:
    """``key: value``, from ``file``."""

    key: str
    line: int
    value: Value
    file: str


@dataclass(frozen=True, slots=True)
class Seq:
    """``key: [ … ]``, each item with the file it came from."""

    key: str
    line: int
    items: tuple[tuple[Value | Pair, str], ...]
    file: str


@dataclass(frozen=True, slots=True)
class Obj:
    """A block, its parameters by slot: ``(key, name)`` for a named block, ``(key, None)`` for
    anything else."""

    key: str
    line: int
    name: str | None
    file: str
    slots: dict[tuple[str, str | None], Entry]

    def get(self, key: str, name: str | None = None) -> Entry | None:
        return self.slots.get((key, name))

    def named(self, key: str) -> list[Obj]:
        """The named blocks of a key, in order: a view's dimensions."""
        return [
            e
            for (k, n), e in self.slots.items()
            if k == key and n is not None and isinstance(e, Obj)
        ]


@dataclass(frozen=True, slots=True)
class Many:
    """An additive parameter written more than once: each is kept, in order."""

    key: str
    entries: tuple[Entry, ...]


Entry = Leaf | Seq | Obj | Many


Spend = Callable[[int], None]


def _free(n: int) -> None:
    """Merging outside a read, as the tests merge, is not counted."""


def build(block: Block, file: str, spend: Spend = _free) -> Obj:
    """A block as merged LookML: a parameter written twice is merged as a refinement would be,
    but for a case:'s when:, of which each is kept."""
    slots: dict[tuple[str, str | None], Entry] = {}
    repeated: dict[tuple[str, str | None], list[Entry]] = {}
    for item in block.items:
        entry = _entry(item, file, spend)
        slot = (item.key, entry.name if isinstance(entry, Obj) else None)
        if (block.key, item.key) in _REPEATED and slot in slots:
            repeated.setdefault(slot, list(_all(slots[slot]))).append(entry)
            slots[slot] = entry  # in order; made a Many once every one is known
        elif slot not in slots:
            slots[slot] = entry
        else:
            slots[slot] = _combine(slots[slot], entry, spend)
    for slot, entries in repeated.items():
        slots[slot] = Many(slot[0], tuple(entries))
    return Obj(block.key, block.line, block.name, file, slots)


def _entry(item: Item, file: str, spend: Spend) -> Entry:
    if isinstance(item, Block):
        return build(item, file, spend)
    if isinstance(item, ListValue):
        return Seq(item.key, item.line, tuple((v, file) for v in item.items), file)
    return Leaf(item.key, item.line, item.value, file)


def merge(base: Obj, over: Obj, spend: Spend = _free) -> Obj:
    """``over`` merged onto ``base``: what ``over`` writes wins, as described above."""
    spend(len(base.slots) + len(over.slots))
    slots = dict(base.slots)
    for slot, entry in over.slots.items():
        slots[slot] = _combine(slots[slot], entry, spend) if slot in slots else entry
    return Obj(base.key, base.line, base.name, base.file, slots)


def _combine(base: Entry, over: Entry, spend: Spend = _free) -> Entry:
    key = _key(over)
    if key in ADDITIVE and not (isinstance(over, Obj) and over.name is not None):
        if isinstance(base, Seq) and isinstance(over, Seq):
            spend(len(base.items) + len(over.items))
            return Seq(key, over.line, base.items + over.items, over.file)
        earlier = base.entries if isinstance(base, Many) else (base,)
        later = over.entries if isinstance(over, Many) else (over,)
        spend(len(earlier) + len(later))
        return Many(key, earlier + later)
    if isinstance(base, Obj) and isinstance(over, Obj):
        return merge(base, over, spend)
    if isinstance(base, Seq) and isinstance(over, Seq):
        extended = sum(isinstance(i, Value) and i.text == EXTENDED_LIST for i, _ in over.items)
        spend(len(over.items) + extended * len(base.items))
        return _extended_list(base, over)
    if isinstance(base, Leaf) and isinstance(over, Leaf) and key == "sql":
        text = over.value.text
        if EXTENDED_SQL in text:
            size = len(text) + text.count(EXTENDED_SQL) * len(base.value.text)
            if size > MAX_VALUE:
                raise TooMuchWork
            spend(size)
            value = Value(
                text.replace(EXTENDED_SQL, base.value.text), over.value.line, over.value.kind
            )
            return Leaf(key, over.line, value, over.file)
    return over


def _key(entry: Entry) -> str:
    return entry.key


def _extended_list(base: Seq, over: Seq) -> Seq:
    """``over``, with ``EXTENDED*`` replaced by ``base``'s items."""
    items: list[tuple[Value | Pair, str]] = []
    for item, file in over.items:
        if isinstance(item, Value) and item.text == EXTENDED_LIST:
            items.extend(base.items)
        else:
            items.append((item, file))
    return Seq(over.key, over.line, tuple(items), over.file)


def without(obj: Obj, keys: frozenset[str]) -> Obj:
    return Obj(
        obj.key,
        obj.line,
        obj.name,
        obj.file,
        {slot: e for slot, e in obj.slots.items() if slot[0] not in keys},
    )


# ---------------------------------------------------------------------------------------------
# Scopes and resolution
# ---------------------------------------------------------------------------------------------
@dataclass
class LookMLFile:
    """A LookML file the reader parsed (``items`` empty if it could not be), and its project."""

    path: str
    project: Project
    items: tuple[Item, ...] = ()


@dataclass
class _Scope:
    """A model, or a file no other includes, with the objects its files define and refine."""

    root: str
    model: str | None
    project: Project
    defs: dict[str, dict[str, tuple[Block, str]]] = field(
        default_factory=lambda: {VIEW: {}, EXPLORE: {}}
    )
    refs: dict[str, defaultdict[str, list[tuple[Block, str]]]] = field(
        default_factory=lambda: {VIEW: defaultdict(list), EXPLORE: defaultdict(list)}
    )
    sigs: dict[tuple[str, str], int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _Variant:
    """One object, as resolved from these definitions."""

    kind: str
    name: str
    block: Block
    file: str
    extends: tuple[int, ...]  # the variants it extends, in order
    refinements: tuple[tuple[Block, str], ...]


class Structure:
    """Every scope of a workspace's LookML, and what each resolves to."""

    def __init__(
        self,
        files: dict[str, LookMLFile],
        edges: dict[str, list[str]],
        projects: dict[str, Project],
        constants: Constants,
        unknowns: dict[tuple[Any, ...], dict[str, Any]],
    ) -> None:
        self.files = files
        self.edges = edges
        self.projects = projects
        self.constants = constants
        self.unknowns = unknowns
        self.work = 0
        self.merged = 0
        self._ids: dict[tuple[Any, ...], int] = {}
        self._variants: list[_Variant] = []
        # How long each variant's longest chain of extends is
        self._depth: list[int] = []
        self._built: dict[int, Obj] = {}
        self._blocks: dict[int, Obj] = {}
        self._files_of: dict[int, frozenset[str]] = {}
        self.views: dict[tuple[int, str | None], dict[str, Any]] = {}
        self.explores: dict[tuple[str | None, str, int], dict[str, Any]] = {}
        self.models: dict[str, str] = {}

    # Scopes

    def roots(self) -> list[str]:
        """Each model, and each file no other file includes, in path order. A file reached from
        none of them, as in a cycle of includes, is a root too, first by path."""
        included = {f for source, targets in self.edges.items() for f in targets if f != source}
        return [f for f in sorted(self.files) if f not in included]

    def read(self) -> None:
        """Read every scope: each root's, then one for each file none of them reached."""
        reached: set[str] = set()
        for root in self.roots():
            reached.update(self._read(root))
        for path in sorted(self.files):
            if path not in reached:
                reached.update(self._read(path))

    def _read(self, root: str) -> list[str]:
        order = self._order(root)
        self._read_scope(root, order)
        return order

    def _order(self, root: str) -> list[str]:
        """The scope's files, in Looker's order: each file's includes before it, each file once."""
        order: list[str] = []
        seen = {root}
        stack = [(root, iter(self.edges.get(root, ())))]
        while stack:
            file, targets = stack[-1]
            target = next(targets, None)
            self._count()
            if target is None:
                stack.pop()
                order.append(file)
            elif target not in seen:
                seen.add(target)
                stack.append((target, iter(self.edges.get(target, ()))))
        return order

    def _count(self, n: int = 1) -> None:
        self.work += n
        if self.work > MAX_SCOPE_WORK:
            raise TooMuchWork

    def _spend(self, n: int) -> None:
        """What merging is about to build, counted before it is built."""
        self.merged += n
        if self.merged > MAX_MERGED:
            raise TooMuchWork

    def _read_scope(self, root: str, order: list[str]) -> None:
        model = model_name(root)
        scope = _Scope(root, model, self.files[root].project)
        if model is not None:
            self.models[model] = root
        for path in order:
            lookml = self.files.get(path)
            for item in lookml.items if lookml else ():
                if isinstance(item, Block) and item.key in (VIEW, EXPLORE) and item.name:
                    self._collect(scope, item, path)
        for kind in (VIEW, EXPLORE):
            for name, refinements in scope.refs[kind].items():
                if name not in scope.defs[kind]:
                    for block, path in refinements:
                        self._unknown(
                            UnknownCategory.NOT_LITERAL,
                            f"a refinement of the {kind} {name!r}, which no file read with it "
                            "defines",
                            path,
                            block.line,
                            self._subject(kind, name, scope),
                        )
            for name in scope.defs[kind]:
                self._count()
                variant = self._sig(scope, kind, name, ())
                self._project(scope, kind, name, variant)

    def _collect(self, scope: _Scope, block: Block, path: str) -> None:
        kind, name = block.key, block.name or ""
        if name.startswith("+"):
            scope.refs[kind][name[1:]].append((block, path))
        elif name in scope.defs[kind]:
            first, where = scope.defs[kind][name]
            self._unknown(
                UnknownCategory.NOT_LITERAL,
                f"the {kind} {name!r} is defined again here, and first in {where} at line "
                f"{first.line}; Looker rejects a model with both",
                path,
                block.line,
                self._subject(kind, name, scope),
            )
        else:
            scope.defs[kind][name] = (block, path)

    def _sig(self, scope: _Scope, kind: str, name: str, using: tuple[str, ...]) -> int:
        """The variant ``name`` resolves to in ``scope``."""
        if (kind, name) in scope.sigs:
            return scope.sigs[(kind, name)]
        block, path = scope.defs[kind][name]
        refinements = tuple(scope.refs[kind].get(name, ()))
        extends: list[int] = []
        for target, line, where in _extends(block, path, refinements):
            self._count()
            subject = self._subject(kind, name, scope)
            if target == name or target in using:
                self._unknown(
                    UnknownCategory.NOT_LITERAL,
                    f"extends the {kind} {target!r}, which extends {name!r} in turn",
                    where,
                    line,
                    subject,
                )
            elif target not in scope.defs[kind]:
                self._unknown(
                    UnknownCategory.NOT_LITERAL,
                    f"extends the {kind} {target!r}, which no file read with it defines",
                    where,
                    line,
                    subject,
                )
            else:
                # Followed only while the chain is short: by how deep this read has gone, and by
                # how long the chain of what it extends already is
                extended = (
                    None
                    if len(using) >= MAX_EXTENDS
                    else self._sig(scope, kind, target, (*using, name))
                )
                if extended is None or self._depth[extended] >= MAX_EXTENDS:
                    self._unknown(
                        UnknownCategory.LIMIT,
                        f"extends {target!r}, through more than {MAX_EXTENDS} others",
                        where,
                        line,
                        subject,
                    )
                elif extended not in extends:  # named twice, it adds nothing the second time
                    extends.append(extended)
        key = (kind, path, block.line, tuple(extends), tuple((p, b.line) for b, p in refinements))
        if key not in self._ids:
            self._ids[key] = len(self._variants)
            self._variants.append(_Variant(kind, name, block, path, tuple(extends), refinements))
            self._depth.append(1 + max((self._depth[e] for e in extends), default=-1))
        scope.sigs[(kind, name)] = self._ids[key]
        return self._ids[key]

    def resolved(self, variant: int) -> Obj:
        """The object a variant resolves to, built once."""
        if variant in self._built:
            return self._built[variant]
        found = self._variants[variant]
        result: Obj | None = None
        for extended in found.extends:
            base = without(self.resolved(extended), NOT_INHERITED)
            result = base if result is None else merge(result, base, self._spend)
        own = self._block(found.block, found.file)
        result = own if result is None else merge(result, own, self._spend)
        for block, path in found.refinements:
            result = merge(result, self._block(block, path), self._spend)
        # It is the object itself, where it is defined, whatever it extends
        result = Obj(own.key, own.line, own.name, own.file, result.slots)
        self._count(len(result.slots))
        self._built[variant] = result
        return result

    def _block(self, block: Block, path: str) -> Obj:
        if id(block) not in self._blocks:
            self._blocks[id(block)] = build(block, path, self._spend)
        return self._blocks[id(block)]

    def _files(self, variant: int) -> frozenset[str]:
        """Every file a variant is resolved from."""
        if variant not in self._files_of:
            found = self._variants[variant]
            files = {found.file, *(p for _, p in found.refinements)}
            for extended in found.extends:
                files |= self._files(extended)
            self._files_of[variant] = frozenset(files)
        return self._files_of[variant]

    # What it gives

    def _project(self, scope: _Scope, kind: str, name: str, variant: int) -> None:
        # Constants depend on the model only for files of a project it imports
        imported = any(self.files[f].project is not scope.project for f in self._files(variant))
        context = scope.project.root if imported else None
        if kind == VIEW:
            key = (variant, context)
            if key not in self.views:
                self.views[key] = self._view_json(variant, scope.project)
            if scope.model is not None and scope.model not in self.views[key]["models"]:
                self.views[key]["models"].append(scope.model)
        else:
            key2 = (scope.model, name, variant if scope.model is None else -1)
            if key2 not in self.explores:
                self.explores[key2] = self._explore_json(variant, scope)

    def _view_json(self, variant: int, root: Project) -> dict[str, Any]:
        found = self._variants[variant]
        obj = self.resolved(variant)
        required = _text(obj.get("extension")) == "required"
        # A view that must be extended is not used on its own: what it reads is the unknown of the
        # views that extend it, whose values come from the same lines
        emit = not required
        subject = view_id(found.name)
        out: dict[str, Any] = {
            "name": found.name,
            "file": found.file,
            "line": found.block.line,
            "models": [],
            "extension_required": required,
            "extends": [self._variants[v].name for v in found.extends],
            "refinements": [{"file": p, "line": b.line} for b, p in found.refinements],
        }
        table = self._value(obj.get("sql_table_name"), root, subject, emit)
        if table is not None:
            out["sql_table_name"] = table
        derived = obj.get("derived_table")
        if isinstance(derived, Obj):
            out["derived_table"] = self._derived_json(derived, root, subject, emit)
        # In the order they are written, those a view extends first
        out["fields"] = [
            self._field_json(e, root, found.name, emit)
            for (key, name), e in obj.slots.items()
            if key in FIELD_KEYS and name is not None and isinstance(e, Obj)
        ]
        return out

    def _derived_json(
        self, derived: Obj, root: Project, subject: str, emit: bool
    ) -> dict[str, Any]:
        out: dict[str, Any] = {"file": derived.file, "line": derived.line}
        sql = self._value(derived.get("sql"), root, subject, emit)
        if sql is not None:
            out["sql"] = sql
        [source] = derived.named("explore_source")[:1] or [None]
        if source is not None:
            out["explore_source"] = {
                "explore": source.name,
                "file": source.file,
                "line": source.line,
                "columns": [
                    {
                        "name": c.name,
                        "file": c.file,
                        "line": c.line,
                        **_present("field", self._value(c.get("field"), root, subject, emit)),
                    }
                    for c in source.named("column")
                ],
                "derived_columns": [
                    {
                        "name": c.name,
                        "file": c.file,
                        "line": c.line,
                        **_present("sql", self._value(c.get("sql"), root, subject, emit)),
                    }
                    for c in source.named("derived_column")
                ],
            }
        return out

    def _field_json(self, obj: Obj, root: Project, view: str, emit: bool) -> dict[str, Any]:
        subject = field_id(view, obj.name or "")
        out: dict[str, Any] = {
            "kind": obj.key,
            "name": obj.name,
            "file": obj.file,
            "line": obj.line,
        }
        kind = _text(obj.get("type"))
        if kind is not None:
            out["type"] = kind
        for key in _FIELD_VALUES:
            out.update(_present(key, self._value(obj.get(key), root, subject, emit)))
        for key in _FIELD_LISTS:
            values = obj.get(key)
            if isinstance(values, Seq):
                out[key] = [v.text for v, _ in values.items if isinstance(v, Value)]
        filtered = _filtered(obj.get("filters"))
        if filtered:
            out["filters"] = list(dict.fromkeys(filtered))
        case = obj.get("case")
        if isinstance(case, Obj):
            whens = (w for w in _all(case.get("when")) if isinstance(w, Obj))
            values = (self._value(w.get("sql"), root, subject, emit) for w in whens)
            out["case"] = [value for value in values if value is not None]
        return out

    def _explore_json(self, variant: int, scope: _Scope) -> dict[str, Any]:
        found = self._variants[variant]
        obj = self.resolved(variant)
        required = _text(obj.get("extension")) == "required"
        emit = not required
        subject = self._subject(EXPLORE, found.name, scope)
        out: dict[str, Any] = {
            "name": found.name,
            "model": scope.model,
            "file": found.file,
            "line": found.block.line,
            "extension_required": required,
            "extends": [self._variants[v].name for v in found.extends],
            "refinements": [{"file": p, "line": b.line} for b, p in found.refinements],
        }
        for key in ("view_name", "from", "sql_table_name"):
            out.update(_present(key, self._value(obj.get(key), scope.project, subject, emit)))
        out["joins"] = [
            {
                "name": join.name,
                "file": join.file,
                "line": join.line,
                **_present("from", self._value(join.get("from"), scope.project, subject, emit)),
            }
            for join in obj.named("join")
        ]
        return out

    def _value(
        self, entry: Entry | None, root: Project, subject: str | None, emit: bool
    ) -> dict[str, Any] | None:
        """A value as later tasks read it: constants filled in, templated filters set aside, and
        whether Liquid is left in it. With ``emit``, each unknown in it is reported at its line,
        about ``subject`` (None: its file)."""
        if not isinstance(entry, Leaf):
            return None
        text, line = entry.value.text, entry.value.line
        own = self.files[entry.file].project if entry.file in self.files else root
        filled = self.constants.fill(text, own, root)
        for offset, unread in filled.unread if emit else ():
            self._unknown(
                unread.category,
                f"{entry.key}: {unread.reason}",
                entry.file,
                line + text.count("\n", 0, offset),
                subject,
            )
        template = liquid.read(filled.text)
        if template.liquid and emit:
            first = template.liquid[0]
            more = len(template.liquid) - 1
            self._unknown(
                UnknownCategory.LIQUID,
                f"{entry.key} uses Liquid, {first.quoted()}"
                + (f", and {more} more tag{'s' if more > 1 else ''}" if more else ""),
                entry.file,
                line + text.count("\n", 0, filled.written(first.start)),
                subject,
            )
        out: dict[str, Any] = {"text": template.text, "file": entry.file, "line": line}
        if template.liquid:
            out["liquid"] = True
        if filled.unread:
            out["unread"] = True
        return out

    def _subject(self, kind: str, name: str, scope: _Scope) -> str | None:
        """The ID an unknown about an object is about: a view's, an explore's in its model, and
        None (the file) for an explore in no model."""
        if kind == VIEW:
            return view_id(name)
        return explore_id(scope.model, name) if scope.model is not None else None

    def _unknown(
        self, category: UnknownCategory, reason: str, file: str, line: int, subject: str | None
    ) -> None:
        record = {
            "category": category.value,
            "reason": reason,
            "file": file,
            "line": line,
            "subject": subject,
        }
        self.unknowns.setdefault((category.value, subject, file, line, reason), record)


def _extends(
    block: Block, path: str, refinements: Iterable[tuple[Block, str]]
) -> list[tuple[str, int, str]]:
    """What an object extends, then what its refinements do: (name, line, file)."""
    found = []
    for item, where in ((block, path), *refinements):
        for part in item.items:
            if isinstance(part, ListValue) and part.key == "extends":
                found += [(v.text, part.line, where) for v in part.items if isinstance(v, Value)]
    return found


def _seqs(entry: Entry | None) -> list[Seq]:
    """A list parameter, as one list or, additive and written more than once, several."""
    if isinstance(entry, Seq):
        return [entry]
    if isinstance(entry, Many):
        return [e for e in entry.entries if isinstance(e, Seq)]
    return []


def _all(entry: Entry | None) -> tuple[Entry, ...]:
    """Each of a parameter's entries: one, or each of several (``Many``)."""
    if entry is None:
        return ()
    return entry.entries if isinstance(entry, Many) else (entry,)


def _filtered(entry: Entry | None) -> list[str]:
    """The fields a measure's filters name, in order: in the list form, filters: [status: "done"],
    or in the older block form, filters: { field: status value: "done" }, which may be written once
    for each field (LP-ngp)."""
    names = []
    for one in _all(entry):
        if isinstance(one, Seq):
            names += [p.key for p, _ in one.items if isinstance(p, Pair)]
        elif isinstance(one, Obj) and (name := _text(one.get("field"))):
            names.append(name)
    return names


def _text(entry: Entry | None) -> str | None:
    return entry.value.text if isinstance(entry, Leaf) else None


def _present(key: str, value: Any) -> dict[str, Any]:
    return {} if value is None else {key: value}
