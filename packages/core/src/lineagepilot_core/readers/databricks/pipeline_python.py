"""The Python of a Spark Declarative Pipeline: the datasets it defines, and the tables each one
reads (task 10.7).

A source file is read by the shared evaluator (``common/evaluator``): parsed, and never imported or
run. The functions are those of the pins (D-r), ``pyspark.pipelines`` in Spark 4.3.0 and the
``databricks-dlt`` 0.3.0 stub, whatever the file calls the module:

- **A dataset:** a function under ``@dp.table``, ``@dp.materialized_view``, ``@dp.temporary_view``,
  ``@dlt.table`` or ``@dlt.view``, named by ``name=`` or else as the function is, and a
  ``create_streaming_table()``. The stub's older names for these, such as ``dlt.create_table``, are
  the same functions.
- **What fills a streaming table:** a function under ``@append_flow(target=…)``, and the ``source``
  of ``create_auto_cdc_flow``, ``apply_changes`` and ``apply_changes_from_snapshot``.
- **Ignored:** the ``expect`` functions, and ``dlt``'s event hooks, which change no lineage.
- **An unknown that names it:** anything else called on either module. A file that a pipeline runs
  has Databricks' ``dlt``, so one that uses dlthub's library of that name is unknowns too.

What a dataset reads is what its function reads, with the helpers it calls: ``spark.read.table``,
``spark.readStream.table``, ``spark.table``, ``dlt.read``, ``dlt.read_stream`` and the SQL of
``spark.sql``, which ``pipeline_sql`` reads. The pipeline calls those functions once the file has
run, so they are read then, with what the file has made of its names. ``spark.conf.get`` gives what
the pipeline's ``configuration`` does.

A ``for`` over a literal list, tuple, set or dict, or a dict's ``items()``, of up to 100 items, is
run once for each item, as Python runs it (LP-7qk): a dataset made in it is one for each, named
with that pass's values. Its function is called once the file has run, so it reads with the values
the loop left, unless they are passed to a function that makes it or bound as its defaults, as
Databricks documents. A name that is not known, or one made in any other loop, is an unknown, as it
is for the other readers. So is a call that may read a table and is not followed: one given the
Spark session, or whose result is what a dataset is. A dataset's table is never left out without
saying so.
"""

from __future__ import annotations

import ast
import builtins
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from typing import Any, NamedTuple

from lineagepilot_core.readers.common import evaluator
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.evaluator import (
    MAX_IMPORT_DEPTH,
    Ctx,
    Evaluator,
    Foreign,
    Scope,
    all_args,
    clone,
)
from lineagepilot_core.readers.common.safe_io import Budget, Workspace
from lineagepilot_core.readers.common.values import (
    MAX_REASON,
    CallV,
    Const,
    DictV,
    FuncV,
    ListV,
    Sym,
    Unknown,
    Val,
    as_str,
)
from lineagepilot_core.readers.databricks.pipeline_sql import (
    MATERIALIZED_VIEW,
    MAX_VALUE,
    STREAMING_TABLE,
    TABLE,
    VIEW,
    Dataset,
    Flow,
    SqlSource,
    TableRead,
    Unread,
    parts_of,
)

DLT = "dlt"
DP = "pyspark.pipelines"
# The Spark session, whatever the file calls it: a pipeline's source is given one as ``spark``
SPARK = "pyspark.spark"

_DATASETS = {
    f"{DP}.table": TABLE,
    f"{DP}.materialized_view": MATERIALIZED_VIEW,
    f"{DP}.temporary_view": VIEW,
    f"{DLT}.table": TABLE,
    f"{DLT}.create_table": TABLE,
    f"{DLT}.view": VIEW,
    f"{DLT}.create_view": VIEW,
}
_STREAMING_TABLES = frozenset(
    {
        f"{DP}.create_streaming_table",
        f"{DLT}.create_streaming_table",
        f"{DLT}.create_target_table",
        f"{DLT}.create_streaming_live_table",
    }
)
# Where a flow's target is when it is not given by name: pyspark's takes it by name only
_APPEND_FLOWS = {f"{DP}.append_flow": None, f"{DLT}.append_flow": 1}
_CDC = frozenset(
    {f"{DP}.create_auto_cdc_flow", f"{DLT}.apply_changes", f"{DLT}.apply_changes_from_snapshot"}
)
_SINK = f"{DP}.create_sink"
_READS = frozenset({f"{DLT}.read", f"{DLT}.read_stream", f"{DLT}.readStream"})
_EXPECTATIONS = ("", "_or_drop", "_or_fail", "_all", "_all_or_drop", "_all_or_fail")
_NO_LINEAGE = frozenset(
    {f"{module}.expect{which}" for module in (DP, DLT) for which in _EXPECTATIONS}
    | {f"{DLT}.on_event_hook", f"{DLT}.enable_local_execution"}
)
_FUNCTIONS = (
    *_DATASETS,
    *sorted(_STREAMING_TABLES),
    *_APPEND_FLOWS,
    *sorted(_CDC),
    _SINK,
    *sorted(_READS),
    *sorted(_NO_LINEAGE),
)
_MODULES = (f"{DP}.", f"{DLT}.")
# The names on Databricks' ``dlt`` that this reader reads: a file that uses one is Databricks'
# code, not dlthub's (D-v)
DLT_NAMES = frozenset(
    name.removeprefix(f"{DLT}.") for name in _FUNCTIONS if name.startswith(f"{DLT}.")
)

# What makes the Spark session, and the methods of its readers that only set them up
_SESSIONS = ("getOrCreate", "getActiveSession", "active")
_SETS_UP = frozenset({"format", "option", "options", "schema"})
# The methods of a DataFrame that put another one into it, and those that write a table
_JOINS = frozenset(
    {"join", "crossJoin", "union", "unionAll", "unionByName", "intersect", "intersectAll"}
    | {"subtract", "exceptAll", "join_asof", "lateralJoin"}
)
_WRITES = frozenset({"saveAsTable", "insertInto", "toTable"})

# Top-level packages that are never workspace modules: the engine's, and the standard ones a
# pipeline's source uses
LIBRARIES = frozenset(
    {"dlt", "pyspark", "delta", "databricks", "pandas", "numpy", "yaml", "requests", "pytest"}
    | {"os", "sys", "pathlib", "json", "typing", "datetime", "re", "logging", "functools"}
    | {"itertools", "collections", "dataclasses", "enum", "subprocess", "__future__", "abc"}
    | {"contextlib", "time", "math", "uuid", "hashlib", "operator", "warnings", "decimal"}
)
# The kind of a function under one of the pipeline modules' decorators
API = "pipeline"


@dataclass
class FrameV(CallV):
    """A DataFrame, and the tables that go into it: ``reads`` and ``unread``, and those of the
    ``parents`` it is made from. One made inside a dataset's function has given them already."""

    reads: tuple[TableRead, ...] = ()
    unread: tuple[Unread, ...] = ()
    parents: tuple[FrameV, ...] = ()
    owner: Any = None  # the dataset or flow whose function made it
    rel: str = ""  # the file whose lines its reads are on
    used: bool = False  # a dataset reads it


@dataclass
class ReaderV(CallV):
    """``spark.read.format(…)``: a reader that is set up, waiting for its table or files."""


@dataclass
class DecoratorV(CallV):
    """``dlt.table(name=…)``, waiting for the function it is called with."""

    node: Any = None


@dataclass
class _Body:
    """A dataset's or a flow's function, to be read once the file has run."""

    of: Dataset | Flow
    function: FuncV
    place: tuple[Any, ...]  # the module it is in, and the call that led there
    ctx: Ctx


class Uncalled(NamedTuple):
    """What a function would define that nothing in its file calls: an unknown, unless another of
    the pipeline's sources calls it."""

    function: tuple[str, str]  # its file and name
    unread: Unread


class PipelineLoader(evaluator.ModuleLoader):
    """The modules that one pipeline's Python sources import. ``settings`` gives a file the names
    and values the pipeline does, which the file's own ``USE`` and ``SET`` then change."""

    def __init__(
        self, space: str, index: Workspace, settings: Callable[[], SqlSource], budget: Budget
    ) -> None:
        super().__init__(space, index, PipelineSource)
        self.settings = settings
        self.budget = budget

    def modules(self) -> Iterator[PipelineSource]:
        """Each workspace module read so far."""
        for module in list(self.cache.values()):
            if isinstance(module, PipelineSource):
                yield module


class PipelineSource(Evaluator):
    """One Python file of a pipeline. It gives what it defines as ``SqlSource`` does."""

    no_import = LIBRARIES
    library_prefixes = tuple(f"{name}." for name in sorted(LIBRARIES))
    self_running = (API,)
    not_parsed = UnknownCategory.SYNTAX_ERROR
    made_in_a_loop = "datasets made a dynamic number of times"
    # A dataset made in a loop over a literal list is one for each item, as Databricks documents
    unrolls_loops = True

    def __init__(
        self,
        path: str,
        index: Workspace,
        loader: PipelineLoader,
        emit: bool = True,
        import_depth: int = 0,
    ) -> None:
        super().__init__(path, index, loader, emit, import_depth)
        self.sql = loader.settings()
        self.scope.vars["spark"] = Sym(SPARK)
        self.datasets: list[Dataset] = []
        self.flows: list[Flow] = []
        self.unknowns: list[Unread] = []
        self.uncalled: list[Uncalled] = []
        self.followed: set[tuple[str, str]] = set()  # the functions whose calls were read
        self.sinks: set[str] = set()
        self.notes: dict[str, None] = {}
        # Whether it defines anything when it is imported: importing it then defines that
        self.defines = False
        self._bodies: list[_Body] = []
        self._running: Dataset | Flow | None = None  # whose function is being read
        self._frames = 0  # those made in it, or used by it
        self._used: dict[tuple[int, int], FrameV] = {}
        self._loose: list[FrameV] = []  # made outside any dataset's function
        self._decorators: dict[int, DecoratorV] = {}  # each by the call that makes it
        self._wrapped: dict[int, tuple[FuncV, Uncalled]] = {}  # under another's decorator
        self._run: set[int] = set()  # the functions that were read, each by its node
        self._in_uncalled = False
        self._said: set[tuple[int, str, int]] = set()
        self._written = _Written()

    def evaluate(self, data: bytes) -> bool:
        read = super().evaluate(data)
        for record in self.unresolved:
            category = UnknownCategory(record["category"])
            self.unknowns.append((record["reason"], max(record["line"], 1), category))
        return read

    # Records

    def _line(self, node: ast.AST) -> int:
        """The line a node is on in this file: in a helper from another, that of its call."""
        at = getattr(node, "lineno", 1), getattr(node, "col_offset", 0)
        return max(self._loc(*at)["line"], 1)

    def _unread(
        self,
        reason: str,
        node: ast.AST,
        ctx: Ctx,
        category: UnknownCategory = UnknownCategory.NOT_LITERAL,
    ) -> Unread:
        """Something not read, as a record. One that is only known when a loop runs says so."""
        if self._foreign is not None:
            at = getattr(node, "lineno", 1)
            reason += f" (in {self._foreign.name}() in {self._foreign.rel}, line {at})"
        if ctx.dynamic and category is UnknownCategory.NOT_LITERAL:
            category = UnknownCategory.LOOP_OR_FACTORY
        return _clipped(reason, MAX_REASON), self._line(node), category

    def _say(self, unread: Unread, ctx: Ctx) -> None:
        """Put an unknown on the dataset whose function is being read, or else on the pipeline."""
        if not (self.emit and ctx.emit) or self._in_uncalled:
            return
        mark = (id(self._running), unread[0], unread[1])
        if mark not in self._said:
            self._said.add(mark)
            (self._running.unknowns if self._running else self.unknowns).append(unread)

    def _given(
        self, node: ast.expr, args: list[Val], kwargs: dict[str, Val], has_star: bool
    ) -> _Given:
        return _Given(node, args, kwargs, has_star, self._written)

    def _guessed(self, value: Val) -> bool:
        """Whether a name rests on a guess, whose note goes on the pipeline."""
        if value.conf != "heuristic":
            return False
        self.notes.update(dict.fromkeys(value.notes))
        return True

    # What the module's functions define

    def _api(self, decorator: ast.expr, scope: Scope) -> str | None:
        """The pipeline module's function a decorator is, or None when it is another's."""
        if isinstance(decorator, ast.Name):
            made = scope.lookup(decorator.id)
            if isinstance(made, DecoratorV):
                return made.func
        target = decorator.func if isinstance(decorator, ast.Call) else decorator
        name = self._dotted_name(target, scope) or ""
        return name if name.startswith(_MODULES) else None

    def _decorator_kind(
        self, st: ast.FunctionDef | ast.AsyncFunctionDef, scope: Scope
    ) -> tuple[str, dict[str, Val]]:
        return (API if any(self._api(d, scope) for d in st.decorator_list) else "plain"), {}

    def _defined(self, fv: FuncV, scope: Scope, ctx: Ctx) -> None:
        super()._defined(fv, scope, ctx)
        for decorator in fv.node.decorator_list:
            api = self._api(decorator, scope)
            if api is None:
                name = self._dotted_name(_called(decorator), scope) or self._written.shown(
                    decorator
                )
                top = name.split(".")[0]
                if fv.kind != API and top not in LIBRARIES and not hasattr(builtins, top):
                    why = (
                        f"{fv.name}() is decorated with {_clipped(name)}, which is not followed, "
                        "and reads tables or defines them: it may be a dataset"
                    )
                    unread = self._unread(why, fv.node, ctx, UnknownCategory.WRAPPER)
                    # No other file can call one that is inside a function
                    called_as = self.rel, "" if ctx.funcs else fv.name
                    self._wrapped.setdefault(id(fv.node), (fv, Uncalled(called_as, unread)))
                continue
            made = scope.lookup(decorator.id) if isinstance(decorator, ast.Name) else None
            if isinstance(made, DecoratorV):
                given = made.args, made.kwargs, made.has_star
            elif isinstance(decorator, ast.Call):
                given = self._call_args(decorator, scope, ctx)
            else:
                given = [], {}, False
            self._declare(api, decorator, fv, *given, ctx)

    def _declare(
        self,
        api: str,
        node: ast.expr,
        function: FuncV | None,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        ctx: Ctx,
    ) -> None:
        """A call to one of the modules' functions, with the function it is given, if any."""
        if api in _NO_LINEAGE:
            return
        if not (self.emit and ctx.emit):
            self.defines = True
            return
        short = api.replace(f"{DP}.", "dp.")
        if self._in_uncalled:
            by = ctx.funcs[0]
            why = f"{short}() is called in {by}(), which nothing in the pipeline's sources calls"
            unread = (_clipped(why, MAX_REASON), self._line(node), UnknownCategory.LOOP_OR_FACTORY)
            self.uncalled.append(Uncalled((self.rel, by), unread))
            return
        given = self._given(node, args, kwargs, has_star)
        if api in _DATASETS or api in _STREAMING_TABLES:
            self._dataset(_DATASETS.get(api, STREAMING_TABLE), node, function, given, ctx)
        elif api in _APPEND_FLOWS:
            named = as_str(given.value("name", None if api.startswith(DP) else 0))
            name = named or (function.name if function else "")
            what = f"the flow {_clipped(name)}"
            flow = self._flow(what, _APPEND_FLOWS[api], node, given, ctx)
            if flow.reason is None:
                self._body(flow, function, node, ctx)
        elif api in _CDC:
            self._change_feed(short, node, given, ctx)
        elif api == _SINK:
            name = as_str(given.value("name", 0)) or ""
            if len(name) <= MAX_VALUE:
                self.sinks.add(name.lower())
        else:
            why = f"{short}() is not a function the reader knows, so what it does is not read"
            unread = self._unread(why, node, ctx, UnknownCategory.NOT_FOLLOWED)
            target = as_str(kwargs.get("target"))
            found = self.sql.named(target, unread[1], own=True) if target else None
            if found is None:
                self._say(unread, ctx)
            else:
                flow = Flow(found.table, found.name, unread[0], unread[1])
                flow.category = UnknownCategory.NOT_FOLLOWED
                self.flows.append(flow)

    def _dataset(
        self, kind: str, node: ast.expr, function: FuncV | None, given: _Given, ctx: Ctx
    ) -> None:
        value = given.value("name", 0)
        default = function.name if function is not None else ""
        if not given.star and (value is None or (isinstance(value, Const) and not value.value)):
            value = Const(default)
        line = self._line(function.node if function is not None else node)
        text = as_str(value)
        parts = parts_of(text) if text is not None else None
        private = kind == VIEW
        for flag in () if private else ("private", "temporary"):  # the older name of the same
            chosen = given.value(flag)
            private = private or (isinstance(chosen, Const) and bool(chosen.value))
        if parts is None:
            shown = given.shown("name", 0)
            named_by = (
                self._written.template(given.node_of("name", 0)) or _clipped(default) or shown
            )
            dataset = Dataset(kind, named_by, None, line, private)
            why = _why(value) if text is None else "it is not a table's name"
            unread = self._unread(f"its name={shown} is not known: {why}", node, ctx)
            dataset.unknowns.append(unread)
        else:
            dataset = Dataset(kind, ".".join(parts[1]), None, line, private)
            dataset.guessed = self._guessed(value)  # type: ignore[arg-type]
            named = self.sql.named(text, line, own=True)  # type: ignore[arg-type]
            if named is not None and not private:
                dataset.table = named.table
        self.datasets.append(dataset)
        if kind != STREAMING_TABLE:  # one that flows fill has no function of its own
            self._body(dataset, function, node, ctx)

    def _flow(
        self, what: str, position: int | None, node: ast.expr, given: _Given, ctx: Ctx
    ) -> Flow:
        """What fills the dataset that ``target`` names."""
        flow = Flow(None, None, None, self._line(node), what)
        value = given.value("target", position)
        text = as_str(value)
        found = self.sql.named(text, flow.line, own=True) if text is not None else None
        if found is None:
            shown = given.shown("target", position)
            why = _why(value) if text is None else "it is not a table's name"
            unread = self._unread(
                f"{what} fills target={shown}, which is not known: {why}", node, ctx
            )
            flow.reason, _, flow.category = unread  # type: ignore[misc]
        else:
            flow.table, flow.name = found.table, found.name
        self.flows.append(flow)
        return flow

    def _change_feed(self, short: str, node: ast.expr, given: _Given, ctx: Ctx) -> None:
        """AUTO CDC, and the older APPLY CHANGES: a target, and the source whose changes fill it,
        which may be a function that gives each snapshot of it."""
        flow = self._flow(f"{short}()", 0, node, given, ctx)
        if flow.reason is not None:
            return
        value = given.value("source", 1)
        if value is None or (isinstance(value, Const) and value.value is None):
            value = given.value("snapshot_and_version")
        if isinstance(value, FuncV):
            self._body(flow, value, node, ctx)
            return
        text = as_str(value)
        found = self.sql.named(text, flow.line, own=True) if text is not None else None
        if found is not None and value is not None:
            found.guessed = self._guessed(value)
            flow.reads.append(found)
            return
        why = _why(value) if text is None else "it is not a table's name"
        shown = given.shown("source", 1)
        unread = self._unread(f"the source={shown} of {short}() is not known: {why}", node, ctx)
        flow.unknowns.append(unread)

    # The functions of datasets and flows, which the pipeline calls once the file has run

    def _body(self, of: Dataset | Flow, function: FuncV | None, node: ast.expr, ctx: Ctx) -> None:
        if function is None:
            why = "the function that gives its rows is not known"
            of.unknowns.append(self._unread(why, node, ctx))
            return
        place = self._place()
        if function.imported_from and function.imported_from != self.path:
            module = self._module_at(function.imported_from)
            if module is not None:
                site = (self._line(node), 0)
                place = (
                    module.path,
                    module.imports,
                    module.lines,
                    module.scope,
                    module.import_depth,
                    Foreign(module.rel, function.name, site),
                )
        self._bodies.append(_Body(of, function, place, ctx))

    def _place(self) -> tuple[Any, ...]:
        """Where the code being read is, as ``_follow`` changes it."""
        return (
            self.path,
            self.imports,
            self.lines,
            self.scope,
            self.import_depth,
            self._foreign,
        )

    def _go_to(self, place: tuple[Any, ...]) -> None:
        (
            self.path,
            self.imports,
            self.lines,
            self.scope,
            self.import_depth,
            self._foreign,
        ) = place

    def _read_body(self, body: _Body) -> None:
        of, node = body.of, body.function.node
        before = len(of.unknowns)
        here = self._place()
        self._go_to(body.place)
        self._running, self._frames = of, 0
        ctx = self.ctx_type(dynamic=body.ctx.dynamic)
        try:
            value = self._exec_function(body.function, node, [], {}, False, ctx)
            if not (of.reads or self._frames or len(of.unknowns) > before):
                # Nothing in it is a DataFrame the reader knows, so what it gives is not known
                if type(value) is CallV:
                    why = f"it is what {value.func}() gives, which is not followed"
                    self._say(self._unread(why, node, ctx, UnknownCategory.NOT_FOLLOWED), ctx)
                elif isinstance(value, Unknown):
                    why = f"what its function gives is not known: {value.reason}"
                    self._say(self._unread(why, node, ctx), ctx)
        finally:
            self._running = None
            self._go_to(here)
        if before and ctx.dynamic:
            # One unknown for a dataset made in a loop: its name is not known, nor what it reads
            loop = UnknownCategory.LOOP_OR_FACTORY
            kept = [u for u in of.unknowns[before:] if u[2:] != (loop,)]
            if len(of.unknowns) - before > len(kept):
                (reason, *rest), *_ = of.unknowns[:before]
                of.unknowns[:] = [(f"{reason}; nor is all that it reads", *rest), *kept]  # type: ignore[list-item]

    def _scan_uncalled(self) -> None:
        # Not a for: a function that defines a dataset may be called by one
        for body in _growing(self._bodies):
            self._read_body(body)
        for frame in self._loose:
            if not frame.used:
                self._left_out(frame)
        self._in_uncalled = True
        for fv, uncalled in self._wrapped.values():
            if id(fv.node) not in self._run and self._uses_spark(fv):
                self.uncalled.append(uncalled)
        super()._scan_uncalled()

    def _left_out(self, frame: FrameV) -> None:
        """A table that is read when the file runs, and that no dataset's function uses."""
        for read in frame.reads:
            name = ".".join(part for part in read.table if part)
            why = (
                f"{name} is read outside the functions of the pipeline's datasets, so which of "
                "them it decides is not known"
            )
            self.unknowns.append((why, read.line, UnknownCategory.NOT_LITERAL))
        self.unknowns += frame.unread

    def _uses_spark(self, function: FuncV) -> bool:
        """Whether a function has the Spark session or a pipeline module in it."""
        scope = function.defining_scope or self.scope
        for node in ast.walk(function.node):
            if isinstance(node, ast.Name):
                value = scope.lookup(node.id)
                if isinstance(value, Sym) and (
                    value.name in (SPARK, DLT, DP) or value.name.startswith(_MODULES)
                ):
                    return True
        return False

    # Calls

    def _call_function(
        self,
        fv: FuncV,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        scope: Scope,
        ctx: Ctx,
    ) -> Val:
        if fv.imported_from and fv.imported_from != self.path:
            module = self._module_at(fv.imported_from) if self._foreign is None else None
            if module is None:
                return self._not_followed(fv, node, ctx, "it is in another module")
            return self._follow(fv, module, node, args, kwargs, has_star, ctx)
        self.called.add(id(fv.node))
        return self._exec_function(fv, node, args, kwargs, has_star, ctx)

    def _exec_function(
        self,
        fv: FuncV,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        ctx: Ctx,
    ) -> Val:
        if not self._in_uncalled:
            self.followed.add((self.index.relative(self.path), fv.name))
            self._run.add(id(fv.node))
        return super()._exec_function(fv, node, args, kwargs, has_star, ctx)

    def _not_followed(self, fv: FuncV, node: ast.Call, ctx: Ctx, why: str) -> Val:
        if fv.name not in ctx.funcs:  # what a function that calls itself reads is read already
            reason = f"the call to {fv.name}() is not followed ({why})"
            self._say(self._unread(reason, node, ctx, UnknownCategory.NOT_FOLLOWED), ctx)
        return super()._not_followed(fv, node, ctx, why)

    def _call_named(
        self,
        fname: str,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        scope: Scope,
        ctx: Ctx,
    ) -> Val:
        made: Val | None = None
        if isinstance(node.func, ast.Call):
            made = self._decorators.get(id(node.func))
        elif isinstance(node.func, ast.Name):
            made = scope.lookup(node.func.id)
        if isinstance(made, DecoratorV) and args:
            function = args[0] if isinstance(args[0], FuncV) else None
            self._declare(
                made.func, made.node, function, made.args, made.kwargs, made.has_star, ctx
            )
            return args[0]
        value = super()._call_named(fname, node, args, kwargs, has_star, scope, ctx)
        if type(value) is not CallV:
            return value
        given = [*args, *kwargs.values()]
        frames = self._frames_in(given)
        top = fname.split(".")[0]
        if any(_is_spark(v) for v in given) and not (
            top in LIBRARIES or hasattr(builtins, fname or " ")
        ):
            why = f"{fname or 'a call'}() is given the Spark session, and is not followed"
            self._say(self._unread(why, node, ctx, UnknownCategory.NOT_FOLLOWED), ctx)
            return self._frame(node, ctx, parents=frames)
        return self._frame(node, ctx, parents=frames) if frames else value

    def _tool_call(
        self,
        fname: str,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        scope: Scope,
        ctx: Ctx,
    ) -> Val | None:
        given = self._given(node, args, kwargs, has_star)
        if fname.startswith(_MODULES):
            if fname in _READS:
                return self._table(given, "name", 0, ctx, own=True)
            takes_function = fname in _DATASETS or fname in _APPEND_FLOWS or fname in _NO_LINEAGE
            if takes_function and not (args and isinstance(args[0], FuncV)):
                made = DecoratorV(fname, args, kwargs, node.lineno, has_star=has_star, node=node)
                self._decorators[id(node)] = made
                return made
            if takes_function:
                self._declare(fname, node, args[0], args[1:], kwargs, has_star, ctx)  # type: ignore[arg-type]
                return args[0]
            self._declare(fname, node, None, args, kwargs, has_star, ctx)
            return Const(None)
        if fname.startswith(f"{SPARK}."):
            return self._spark(fname[len(SPARK) + 1 :], given, ctx)
        if fname.endswith(_SESSIONS) and "Session" in fname:
            return Sym(SPARK)
        if fname.endswith("DeltaTable.forName"):
            return self._table(given, "tableOrViewName", 1, ctx)
        return None

    def _spark(self, method: str, given: _Given, ctx: Ctx) -> Val:
        """A method of the Spark session, or of its readers and its configuration."""
        if method in ("table", "read.table", "readStream.table"):
            return self._table(given, "tableName", 0, ctx)
        if method == "sql":
            return self._run_sql(given, ctx)
        if method in ("conf.get", "conf.set"):
            return self._configuration(method, given, ctx)
        if method == "newSession":
            return Sym(SPARK)
        reader, _, last = method.partition(".")
        if reader in ("read", "readStream") and last in _SETS_UP:
            return ReaderV(method, [], {}, given.node.lineno)
        if reader in ("catalog", "conf", "sparkContext", "udf", "streams"):
            return Unknown(f"spark.{method}() is worked out when it runs", line=given.node.lineno)
        return self._frame(given.node, ctx)  # files, or rows made in the code: no table

    def _tool_attribute(self, base: Val, attr: str, node: ast.Attribute) -> Val | None:
        if isinstance(base, FrameV | ReaderV):
            return base  # df.write, df.na, df.stat: still about the same tables
        if type(base) is Unknown and attr in ("read", "readStream"):
            return ReaderV(attr, [], {}, node.lineno)  # self.spark.read, of a class's own session
        return None

    def _tool_method(
        self,
        base: Val,
        meth: str,
        args: list[Val],
        kwargs: dict[str, Val],
        node: ast.Call,
        scope: Scope,
        ctx: Ctx,
    ) -> Val | None:
        given = self._given(node, args, kwargs, False)
        if meth in _WRITES:
            why = f"{meth}() writes {given.shown('name', 0)}, which no dataset's definition says"
            self._say(self._unread(why, node, ctx, UnknownCategory.NOT_FOLLOWED), ctx)
            return base
        if isinstance(base, ReaderV):
            if meth == "table":
                return self._table(given, "tableName", 0, ctx)
            return base if meth in _SETS_UP else self._frame(node, ctx)
        if isinstance(base, FrameV):
            first = args[0] if args else None
            if meth == "transform" and isinstance(first, FuncV) and first.kind != "lambda":
                return self._call_function(
                    first, node, [base, *args[1:]], kwargs, False, scope, ctx
                )
            if meth in _JOINS and type(first) is CallV:
                why = f"{meth}() is given what {first.func}() gives, which is not followed"
                self._say(self._unread(why, node, ctx, UnknownCategory.NOT_FOLLOWED), ctx)
        elif isinstance(base, CallV) and "Session" in base.func:
            return Sym(SPARK) if meth == "getOrCreate" else base  # SparkSession.builder.appName(…)
        elif type(base) is Unknown and len(args) == 1:
            # A session the reader has lost sight of, such as self.spark
            text = as_str(args[0])
            if meth == "table" and text is not None:
                return self._table(given, "tableName", 0, ctx)
            if meth == "sql" and text is not None:
                return self._run_sql(given, ctx)
        frames = self._frames_in([base, *args, *kwargs.values()])
        if not frames:
            return base if type(base) is CallV else None  # still what that call gives
        if len(frames) == 1 and frames[0] is base:
            return base
        return self._frame(node, ctx, parents=frames)

    # What is read

    def _frame(
        self,
        node: ast.AST,
        ctx: Ctx,
        reads: tuple[TableRead, ...] = (),
        unread: tuple[Unread, ...] = (),
        parents: tuple[FrameV, ...] = (),
    ) -> FrameV:
        """A DataFrame. In a dataset's function, what it reads is what the dataset reads."""
        frame = FrameV("spark", [], {}, getattr(node, "lineno", 0), reads=reads, unread=unread)
        frame.parents, frame.owner, frame.rel = parents, self._running, self.rel
        if self._running is None:
            if self.emit and ctx.emit and not self._in_uncalled and (reads or unread):
                self._loose.append(frame)
        elif ctx.emit:
            self._frames += 1
            self._running.reads += reads
            for one in unread:
                self._say(one, ctx)
        return frame

    def _frames_in(self, values: list[Val]) -> tuple[FrameV, ...]:
        """The DataFrames among values, or in a list or mapping of them, each once."""
        found: dict[int, FrameV] = {}
        for value in values:
            inside: list[Val] = [value]
            if isinstance(value, ListV):
                inside = value.items
            elif isinstance(value, DictV):
                inside = list(value.items.values())
            self._spend(len(inside))
            found.update((id(v), v) for v in inside if isinstance(v, FrameV))
        return tuple(found.values())

    def _spend(self, steps: int) -> None:
        """Work that grows with a value's size, against the file's steps."""
        self.steps += steps
        self._step()

    def eval(self, node: ast.expr | None, scope: Scope, ctx: Ctx) -> Val:
        value = super().eval(node, scope, ctx)
        if self._running is not None and ctx.emit and isinstance(value, FrameV):
            self._use(value, node, ctx)
        return value

    def _use(self, frame: FrameV, node: ast.AST | None, ctx: Ctx) -> None:
        """A dataset's function uses a DataFrame that was made outside it, such as at the top of
        the file: the dataset reads what went into it."""
        running = self._running
        if running is None or frame.owner is running:
            return
        waiting = [frame]
        while waiting:
            frame = waiting.pop()
            mark = (id(running), id(frame))
            if mark in self._used:
                continue
            self._spend(len(frame.reads) + len(frame.unread))
            self._used[mark] = frame
            frame.used = True
            self._frames += 1
            waiting += frame.parents
            if frame.rel == self.rel:
                running.reads += frame.reads
                unread = frame.unread
            else:  # its lines are another file's
                at = self._line(node) if node is not None else 1
                for r in frame.reads:
                    running.reads.append(TableRead(r.table, at, r.name, r.own, r.guessed))
                unread = tuple((u[0], at, *u[2:]) for u in frame.unread)  # type: ignore[misc]
            for one in unread:
                self._say(one, ctx)

    def _table(
        self, given: _Given, name: str, position: int, ctx: Ctx, own: bool = False
    ) -> FrameV:
        """A table read by its name: one of the pipeline's datasets, when it is ``own``."""
        node = given.node
        value = given.value(name, position)
        text = as_str(value)
        found = self.sql.named(text, self._line(node), own) if text is not None else None
        if found is not None and value is not None:
            found.guessed = self._guessed(value)
            return self._frame(node, ctx, reads=(found,))
        why = _why(value) if text is None else "it is not a table's name"
        shown = given.shown(name, position)
        unread = self._unread(f"the table {shown} that it reads is not known: {why}", node, ctx)
        return self._frame(node, ctx, unread=(unread,))

    def _run_sql(self, given: _Given, ctx: Ctx) -> FrameV:
        """``spark.sql``: what its query reads, at the query's own lines where it is written there
        as one string."""
        node = given.node
        if self.emit and not ctx.emit:
            return self._frame(node, ctx)
        value = given.value("sqlQuery", 0)
        text = as_str(value)
        if text is None or value is None:
            why = f"the SQL it runs is not known: {_why(value)}"
            return self._frame(node, ctx, unread=(self._unread(why, node, ctx),))
        written = given.node_of("sqlQuery", 0)
        line = self._line(node)
        inside = (
            self._foreign is None
            and isinstance(written, ast.Constant | ast.JoinedStr)
            and (written.end_lineno or 0) - written.lineno == text.count("\n")
        )
        found = self.sql.run(text, written.lineno if inside and written is not None else line)
        guessed = self._guessed(value)
        for read in found.reads:
            read.guessed = guessed
            read.line = read.line if inside else line
        unread = [(u[0], u[1] if inside else line, *u[2:]) for u in found.unknowns]
        return self._frame(node, ctx, tuple(found.reads), tuple(unread))  # type: ignore[arg-type]

    def _configuration(self, method: str, given: _Given, ctx: Ctx) -> Val:
        """``spark.conf``: what the pipeline's ``configuration`` gives, or what ``set`` did."""
        line = given.node.lineno
        value = given.value("key", 0)
        key = as_str(value)
        if key is None:
            return Unknown(f"spark.conf is asked for a key that is not known: {_why(value)}")
        values, missing = self.sql.values, self.sql.missing
        if method == "conf.set":
            if ctx.emit:
                text = as_str(given.value("value", 1))
                values.pop(key, None)
                if text is None or ctx.dynamic or ctx.branch:
                    missing[key] = "which the code sets to a value that is not known"
                else:
                    values[key] = text
            return Const(None)
        if key in values:
            return Const(values[key], conf="inferred")
        default = given.value("default", 1)
        if key not in missing and default is not None:
            return clone(default)
        why = missing.get(key, "which the pipeline's configuration does not give")
        return Unknown(f"it is the setting {_clipped(key)}, {why}", line=line)

    # What the evaluator leaves to a reader

    def _truth(self, test: ast.expr, scope: Scope, ctx: Ctx) -> bool | None:
        """Both branches are read where a guess would choose one: either may define a dataset."""
        return None if self._guessed_test(test, scope) else super()._truth(test, scope, ctx)

    def _merge_into(self, scope: Scope, variants: list[Scope], reason: str) -> None:
        """``try: from pyspark import pipelines as dp``, ``except ImportError: import dlt as dp``:
        the module is the first, whose functions the other's are."""
        super()._merge_into(scope, variants, reason)
        for variant in variants:
            for name, value in variant.vars.items():
                if (
                    isinstance(value, Sym)
                    and value.name in (DLT, DP, SPARK)
                    and isinstance(scope.vars.get(name), Unknown)
                ):
                    scope.vars[name] = value

    def _e_Lambda(self, node: ast.Lambda, scope: Scope, ctx: Ctx) -> Val:
        """A function, for a decorator that is called with one. In a dataset's function, what it
        reads is read here, where it is written."""
        if self._running is not None:
            inner = Scope(scope)
            for name in all_args(node.args):
                inner.vars[name] = Unknown(f"parameter {name!r} of a lambda")
            self.eval(node.body, inner, ctx)
        place = {"lineno": node.lineno, "col_offset": node.col_offset}
        body: list[ast.stmt] = [ast.Return(value=node.body, **place)]
        function = ast.FunctionDef("lambda", node.args, body, [], **place)  # type: ignore[call-overload]
        defaults = self._defaults_of(node.args, scope)
        return FuncV("lambda", function, "lambda", defining_scope=scope, defaults=defaults)

    def _scan_nested_operators(self, node: ast.AST, scope: Scope, ctx: Ctx, where: str) -> None:
        """A comprehension, or another expression the evaluator does not work out: the tables read
        in it are read, with what it loops over not known."""
        inner = Scope(scope)
        line = getattr(node, "lineno", 0)
        loops = getattr(node, "generators", ())
        if loops and not ctx.dynamic:
            ctx = replace(ctx, dynamic=f"inside a comprehension (line {line})")
        for loop in loops:
            self.eval(loop.iter, inner, ctx)
            unknown = Unknown(f"loop variable of the comprehension at line {line}")
            self._bind(loop.target, unknown, inner, ctx)
            for test in loop.ifs:
                self.eval(test, inner, ctx)
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.expr):
                self.eval(child, inner, ctx)

    # Imports

    def _module_at(self, path: str | None) -> PipelineSource | None:
        """A workspace module, read; None when there is none, or it is too many imports away."""
        if path is None or path == self.path or self.import_depth >= MAX_IMPORT_DEPTH:
            return None
        module = self.module_at(path)
        return module if isinstance(module, PipelineSource) else None

    def _import(self, st: ast.Import | ast.ImportFrom, scope: Scope) -> None:
        """An import runs the module, so what it defines is the pipeline's: each is read, which says
        whether it defines anything. A name is bound to what it is in its module, so that ``dp`` and
        ``spark`` are known when they come from one; and ``import *`` binds them all."""
        super()._import(st, scope)
        if isinstance(st, ast.Import):
            for alias in st.names:
                self._module_at(self.loader.find(alias.name, self.path))
            return
        name, level = st.module or "", st.level or 0
        module = self._module_at(self.loader.find(name, self.path, level))
        for alias in st.names:
            if alias.name == "*":
                if f"{name}." in _MODULES:
                    for function in _FUNCTIONS:
                        if function.rpartition(".")[0] == name:
                            scope.vars[function.rpartition(".")[2]] = Sym(function)
                names = list(module.scope.vars) if module is not None else []
                self._spend(len(names))
                for public in names:
                    if not public.startswith("_"):
                        self._bind_import(module, name, level, public, public, scope)
                continue
            local = alias.asname or alias.name
            dotted = f"{name}.{alias.name}" if name else alias.name
            if module is not None and alias.name in module.scope.vars:
                self._bind_import(module, name, level, alias.name, local, scope)
            elif alias.name == "spark" and not level and name.split(".")[0] in LIBRARIES:
                scope.vars[local] = Sym(SPARK)  # from databricks.sdk.runtime import spark
            else:
                self._module_at(self.loader.find(dotted, self.path, level))

    def _bind_import(
        self,
        module: PipelineSource | None,
        name: str,
        level: int,
        attribute: str,
        local: str,
        scope: Scope,
    ) -> None:
        value = module.scope.vars[attribute] if module is not None else None
        dotted = f"{name}.{attribute}" if name else attribute
        scope.vars[local] = Sym(value.name if isinstance(value, Sym) else dotted)
        self.imports[local] = (name, attribute, level)


class _Given:
    """What a call is given: each argument by its name, or by its place."""

    def __init__(
        self,
        node: ast.expr,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        written: _Written,
    ) -> None:
        self.node = node
        self.args = args
        self.kwargs = kwargs
        self.star = has_star
        self.written = written

    def value(self, name: str, position: int | None = None) -> Val | None:
        if name in self.kwargs:
            return self.kwargs[name]
        if position is not None and position < len(self.args):
            return self.args[position]
        return Unknown("it may come from a * or ** value") if self.star else None

    def node_of(self, name: str, position: int | None = None) -> ast.expr | None:
        """Where the argument is written, when it is written in the call."""
        if not isinstance(self.node, ast.Call):
            return None
        for keyword in self.node.keywords:
            if keyword.arg == name:
                return keyword.value
        starred = any(isinstance(a, ast.Starred) for a in self.node.args)
        if position is None or starred or position >= len(self.node.args):
            return None
        return self.node.args[position]

    def shown(self, name: str, position: int | None = None) -> str:
        """The argument as the code writes it."""
        node = self.node_of(name, position)
        return self.written.shown(node) if node is not None else "(none)"


class _Written:
    """Expressions as the code writes them, clipped. Each is worked out once: a helper's is the same
    at every call of it, and may be as long as its file."""

    def __init__(self) -> None:
        self._shown: dict[int, str] = {}  # by the node, which its file keeps
        self._templates: dict[int, str] = {}

    def shown(self, node: ast.expr) -> str:
        if id(node) not in self._shown:
            self._shown[id(node)] = _clipped(ast.unparse(node))
        return self._shown[id(node)]

    def template(self, node: ast.expr | None) -> str | None:
        """An f-string as a name with its parts in braces, as SQL's ``${part}`` is:
        ``orders_{region}``. None for anything else."""
        if not isinstance(node, ast.JoinedStr):
            return None
        if id(node) not in self._templates:
            parts = [
                "{" + ast.unparse(part.value) + "}"
                if isinstance(part, ast.FormattedValue)
                else str(getattr(part, "value", ""))
                for part in node.values
            ]
            self._templates[id(node)] = _clipped("".join(parts))
        return self._templates[id(node)]


def _clipped(text: str, most: int = 100) -> str:
    return text if len(text) <= most else text[:most] + "…"


def _why(value: Val | None) -> str:
    """Why a value is not the text it should be."""
    if value is None:
        return "it is not given"
    if isinstance(value, Unknown):
        return value.reason
    if isinstance(value, CallV):
        return f"it is what {value.func or 'a call'}() gives"
    if isinstance(value, Sym):
        return f"the value of {value.name} is not known here"
    return "it is not text"


def _called(decorator: ast.expr) -> ast.expr:
    return decorator.func if isinstance(decorator, ast.Call) else decorator


def _is_spark(value: Val) -> bool:
    return isinstance(value, Sym) and value.name == SPARK


def _growing(items: list[_Body]) -> Iterator[_Body]:
    """Each item, with those added to the list on the way."""
    i = 0
    while i < len(items):
        yield items[i]
        i += 1
