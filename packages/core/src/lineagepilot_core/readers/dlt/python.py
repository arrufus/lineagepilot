"""The Python of a dlt pipeline: what it loads, and where (task 11.4).

A file that D-v says is dlthub's is read by the shared evaluator (``common/evaluator``): parsed,
and never imported or run. What it reads is dlt 1.33.0's, whatever the file calls the module:

- **A pipeline:** ``dlt.pipeline(pipeline_name=…, destination=…, dataset_name=…)``, and the
  pipeline ``dlt.run`` makes when it is given none. Its ``run`` and ``extract`` load what they are
  given: resources, sources, or data with a ``table_name``. ``run(dataset_name=…)`` and
  ``run(destination=…)`` stay the pipeline's, as dlt keeps them.
- **Resources and sources:** a function under ``@dlt.resource``, ``@dlt.transformer`` or
  ``@dlt.source``, or ``dlt.resource(data, …)``; ``apply_hints``, ``with_name``,
  ``with_resources``, a source's ``resources``, and ``|``. A source's function is run, as dlt runs
  it when it is called, for the resources it returns or yields.
- **Verified sources:** ``rest_api_source``, ``rest_api`` and ``rest_api_resources`` with a
  literal configuration, and ``sql_database`` and ``sql_table``, from ``dlt.sources``.
- **dlt's dbt runner:** ``dlt.dbt.package(pipeline, location)``, with ``run_all``, ``run`` and
  ``test``, read by the shared pieces as a DAG's dbt command is (task 10.3).
- **Dagster's** ``@dlt_assets(dlt_source=…, dlt_pipeline=…)``, of ``dagster_dlt`` or the older
  ``dagster_embedded_elt.dlt``: a run of its source by its pipeline, at the decorator, as
  ``DagsterDltResource.run`` makes it in dagster-dlt 0.29.35 (LP-jd7k). One whose source or
  pipeline is not known is an unknown there.
- **Ignored:** names on the module that change no table, such as ``dlt.secrets``.
- **An unknown:** a table named by a function, ``dlt.mark.with_table_name`` or ``make_hints``
  with a ``table_name``; data that is none of these; and a name that is not literal.

A table's name is the resource's ``table_name``, or its name, and ``run``'s ``table_name``, which
dlt applies to every resource, comes after both. The dataset is ``run``'s ``dataset_name``, or
else ``dlt.pipeline``'s, or else the configuration's (D-ad), or else dlt's default. Both are
normalised by the naming convention, as dlt normalises them (``naming``), so the linker matches
them to dbt's relations as written in the warehouse.

A ``for`` over a literal list is run once for each item, as Python runs it (LP-7qk). A function
that nothing in the file calls is read as if it were called, and what it loads is ``heuristic``.
"""

from __future__ import annotations

import ast
import os
import posixpath
from dataclasses import dataclass, field, replace
from typing import Any

from lineagepilot_core.graph.ids import id_name
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.dbt_commands import command_link
from lineagepilot_core.readers.common.evaluator import (
    Ctx,
    Evaluator,
    ModuleLoader,
    Scope,
    safe_percent,
)
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import is_absolute, resolve_inside
from lineagepilot_core.readers.common.shell import parse_dbt_argv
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
    as_str_list,
    weakest,
)
from lineagepilot_core.readers.dlt import destinations, naming
from lineagepilot_core.readers.dlt.config import UNREAD, Config, Configs

DLT = "dlt"
SOURCES = "dlt.sources"
REST_API = f"{SOURCES}.rest_api"
SQL_DATABASE = f"{SOURCES}.sql_database"
# dlt's own tables, which a pipeline loads with whatever it loads (D-ac)
DLT_TABLES = ("_dlt_loads", "_dlt_version", "_dlt_pipeline_state")
# The suffix of dlt's default dataset (``pipeline.py``'s ``DEFAULT_DATASET_SUFFIX``)
DEFAULT_DATASET_SUFFIX = "_dataset"
# The kinds of a function under one of dlt's decorators, which dlt runs, not the file
RESOURCE, TRANSFORMER, SOURCE, DESTINATION = (
    "dlt_resource",
    "dlt_transformer",
    "dlt_source",
    "dlt_destination",
)
_DECORATORS = {
    f"{DLT}.resource": RESOURCE,
    f"{DLT}.transformer": TRANSFORMER,
    f"{DLT}.source": SOURCE,
    f"{DLT}.destination": DESTINATION,
}
# Dagster's decorator that runs a dlt source by a dlt pipeline: dagster-dlt's, and the older
# dagster-embedded-elt's (``dagster_dlt/asset_decorator.py``, ``resource.py``'s ``run``)
DAGSTER_ASSETS = frozenset(
    {
        "dagster_dlt.dlt_assets",
        "dagster_dlt.asset_decorator.dlt_assets",
        "dagster_embedded_elt.dlt.dlt_assets",
        "dagster_embedded_elt.dlt.asset_decorator.dlt_assets",
    }
)
# Names on the module that put a table's name in the data, known only when the resource runs
_MARKS_TABLE = frozenset({f"{DLT}.mark.with_table_name"})
_MARKS_HINTS = frozenset({f"{DLT}.mark.make_hints", f"{DLT}.mark.make_nested_hints"})
# A resource's methods that give the resource itself, its tables unchanged
_SAME_RESOURCE = frozenset(
    {"add_map", "add_filter", "add_yield_map", "add_limit", "bind", "parallelize", "select_tables"}
)
# Top-level packages that are never workspace modules
LIBRARIES = frozenset(
    {"dlt", "dbt", "pandas", "numpy", "pyarrow", "requests", "sqlalchemy", "pytest", "yaml"}
    | {"os", "sys", "pathlib", "json", "typing", "datetime", "re", "logging", "functools"}
    | {"itertools", "collections", "dataclasses", "enum", "subprocess", "__future__", "abc"}
    | {"contextlib", "time", "math", "uuid", "hashlib", "operator", "warnings", "decimal"}
)
_ENV_READS = ("os.getenv", "os.environ.get", "getenv", "environ.get")


@dataclass
class Resource:
    """A resource as dlt makes one: what names its table, and where it is named."""

    name: str | None
    file: str
    line: int
    why: str | None = None  # why its name is not known
    table: str | None = None  # its table_name, when it has one
    table_unknown: str | None = None  # why its table is known only when it runs
    max_table_nesting: int | None = None
    selected: bool = True
    kind: str = "resource"
    conf: str = "declared"
    notes: tuple[str, ...] = ()

    def copy(self) -> Resource:
        return replace(self)


@dataclass
class Source:
    """A source as dlt makes one when its function is called: its resources, in order."""

    name: str | None
    file: str
    line: int
    resources: list[Resource] = field(default_factory=list)
    max_table_nesting: int | None = None
    # Why its tables are known only when it runs: ``sql_database`` with no ``table_names`` (D-ab)
    all_tables: str | None = None
    unknowns: list[dict[str, Any]] = field(default_factory=list)

    def copy(self) -> Source:
        return replace(
            self, resources=[r.copy() for r in self.resources], unknowns=list(self.unknowns)
        )


@dataclass
class Pipeline:
    """What ``dlt.pipeline`` is given, and what its runs have set since."""

    name: str | None
    file: str
    line: int
    named: str = "argument"  # or config, default, or path when it is not known
    why: str | None = None
    name_conf: str = "declared"
    destination: Val | None = None
    dataset: Val | None = None
    dev_mode: bool = False
    layout: Val | None = None
    single_dataset: Val | None = None
    config: Config | None = None
    default_schema: str | None = None
    notes: list[str] = field(default_factory=list)

    @property
    def key(self) -> str:
        """What names it in the scan: its name, or the file's path when that is not known."""
        return self.name if self.name is not None else self.file


@dataclass
class ResourceV(Val):
    res: Resource


@dataclass
class SourceV(Val):
    src: Source


@dataclass
class SourceFnV(Val):
    """A function under ``@dlt.source``: calling it makes a source."""

    function: FuncV
    kwargs: dict[str, Val]
    path: str  # the module it is defined in
    line: int


@dataclass
class PipelineV(Val):
    pipe: Pipeline


@dataclass
class DestinationV(Val):
    """A destination's factory, called or not, or a function under ``@dlt.destination``, which is
    ``function``."""

    name: str
    kwargs: dict[str, Val] = field(default_factory=dict)
    function: str | None = None


@dataclass
class RunnerV(Val):
    """``dlt.dbt.package(pipeline, location)``: the dbt project it runs."""

    pipe: Pipeline | None
    location: Val | None
    file: str
    line: int


@dataclass
class DecoratorV(CallV):
    """``dlt.resource(name=…)``, waiting for the function it is called with."""

    kind: str = ""


@dataclass
class MarkV(CallV):
    """``dlt.mark.with_table_name(…)``: data with its table's name in it."""


def _clipped(text: str, limit: int = 120) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _shown(value: Val | None) -> str:
    """A value as the reason for an unknown shows it."""
    if value is None:
        return "nothing"
    text = as_str(value)
    if text is not None:
        return repr(_clipped(text))
    if isinstance(value, Unknown):
        return f"not known: {_clipped(value.reason, 300)}"
    if isinstance(value, CallV):
        return f"what {_clipped(value.func or 'a call')}() gives"
    if isinstance(value, Sym):
        return _clipped(value.name)
    return f"a {type(value).__name__.removesuffix('V').lower()} value"


def _integer(value: Val | None) -> int | None:
    if isinstance(value, Const) and type(value.value) is int:
        return value.value
    return None


def _truthy(value: Val | None) -> bool | None:
    if value is None or (isinstance(value, Const) and value.value is None):
        return None
    if isinstance(value, Const) and isinstance(value.value, (bool, int, str)):
        return bool(value.value)
    return None


def _given(value: Val | None) -> bool:
    return value is not None and not (isinstance(value, Const) and value.value is None)


def _arg(args: list[Val], kwargs: dict[str, Val], name: str, position: int | None) -> Val | None:
    if name in kwargs:
        return kwargs[name]
    if position is not None and position < len(args):
        return args[position]
    return None


class DltScanner(Evaluator):
    """One Python file that uses dlthub's dlt: its pipelines' runs, as records."""

    no_import = LIBRARIES
    library_prefixes = tuple(f"{name}." for name in sorted(LIBRARIES))
    self_running = (RESOURCE, TRANSFORMER, SOURCE, DESTINATION)
    not_parsed = UnknownCategory.SYNTAX_ERROR
    made_in_a_loop = "resources or pipelines made a dynamic number of times"
    unrolls_loops = True
    # A dlt pipeline is a script that is run, so ``if __name__ == "__main__":`` runs
    runs_as_main = True
    index: ProjectIndex

    def __init__(
        self,
        path: str,
        index: ProjectIndex,  # type: ignore[override]
        loader: ModuleLoader,
        emit: bool = True,
        import_depth: int = 0,
    ) -> None:
        super().__init__(path, index, loader, emit, import_depth)
        self.configs: Configs | None = getattr(loader, "configs", None)
        self.runs: list[dict[str, Any]] = []
        self.runners: list[dict[str, Any]] = []
        self.pipelines: dict[int, Pipeline] = {}
        self.unknowns: list[dict[str, Any]] = []
        self.configs_read: dict[str, str] = {}
        # What each source function yields, as it runs: one list for each call, with how dynamic
        # the code was when it was called
        self._yields: list[tuple[list[tuple[Val, bool]], str | None]] = []
        self._said: set[tuple[Any, ...]] = set()

    # Records

    def _line(self, node: ast.AST) -> int:
        at = getattr(node, "lineno", 1), getattr(node, "col_offset", 0)
        return max(self._loc(*at)["line"], 1)

    def _where(self, node: ast.AST) -> tuple[str, int]:
        """The file and line a node is in, in a helper's file too."""
        here = self._here(getattr(node, "lineno", 1), 0)
        return here["file"], max(here["line"], 1)

    def _record_ok(self, ctx: Ctx) -> bool:
        return self.emit and ctx.emit

    def _unknown(
        self,
        reason: str,
        node: ast.AST,
        ctx: Ctx,
        category: UnknownCategory = UnknownCategory.NOT_LITERAL,
    ) -> dict[str, Any]:
        """An unknown at a node, in the file scanned. One known only when a loop runs says so."""
        if self._foreign is not None:
            at = getattr(node, "lineno", 1)
            reason += f" (in {self._foreign.name}() in {self._foreign.rel}, line {at})"
        if ctx.dynamic and category is UnknownCategory.NOT_LITERAL and not ctx.uncalled:
            category = UnknownCategory.LOOP_OR_FACTORY
        return {
            "category": category.value,
            "reason": _clipped(reason, MAX_REASON),
            "file": self.rel,
            "line": self._line(node),
        }

    def _note_config(self, config: Config) -> str:
        self.configs_read[config.file] = config.sha256
        return f"from {config.file}, which an environment variable may override"

    # Decorators

    def _api(self, decorator: ast.expr, scope: Scope) -> str | None:
        """Which of dlt's decorators this is, or None."""
        made = self._made(decorator, scope)
        if made is not None:
            return made.func
        target = decorator.func if isinstance(decorator, ast.Call) else decorator
        name = self._dotted_name(target, scope) or ""
        return name if name in _DECORATORS else None

    def _made(self, decorator: ast.expr, scope: Scope) -> DecoratorV | None:
        """The decorator of dlt's that ``decorator`` is when it is not written as dlt's own: a name
        bound to ``dlt.resource(name=…)``, or a call of a function of the file that returns one,
        as ``@_resource_for(table_name)`` does (LP-o1sl). The call is worked out without records,
        once for the kind and once for the arguments of each definition."""
        if isinstance(decorator, ast.Name):
            made = scope.lookup(decorator.id)
            return made if isinstance(made, DecoratorV) else None
        if not (isinstance(decorator, ast.Call) and isinstance(decorator.func, ast.Name)):
            return None
        factory = scope.lookup(decorator.func.id)
        if not isinstance(factory, FuncV) or factory.kind != "plain":
            return None
        made = self.eval(decorator, scope, self.ctx_type(emit=False))
        return made if isinstance(made, DecoratorV) else None

    def _decorator_kind(
        self, st: ast.FunctionDef | ast.AsyncFunctionDef, scope: Scope
    ) -> tuple[str, dict[str, Val]]:
        for decorator in st.decorator_list:
            api = self._api(decorator, scope)
            if api is not None:
                return _DECORATORS[api], {}
        return "plain", {}

    def _defined(self, fv: FuncV, scope: Scope, ctx: Ctx) -> None:
        super()._defined(fv, scope, ctx)
        for decorator in fv.node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            if self._dotted_name(decorator.func, scope) in DAGSTER_ASSETS:
                self._dagster_assets(fv, decorator, scope, ctx)
                return
        if fv.kind not in self.self_running:
            return
        for decorator in fv.node.decorator_list:
            api = self._api(decorator, scope)
            if api is None:
                continue
            made = self._made(decorator, scope)
            if made is not None:
                args, kwargs = made.args, made.kwargs
            elif isinstance(decorator, ast.Call):
                args, kwargs, _ = self._call_args(decorator, scope, replace(ctx, emit=False))
            else:
                args, kwargs = [], {}
            kind = _DECORATORS[api]
            scope.vars[fv.name] = self._decorated(kind, fv, args, kwargs, scope, decorator)
            return

    def _dagster_assets(self, fv: FuncV, decorator: ast.Call, scope: Scope, ctx: Ctx) -> None:
        """Dagster's ``@dlt_assets``: Dagster runs the asset, and ``DagsterDltResource.run`` runs
        ``dlt_pipeline.run(dlt_source)``, the decorator's unless the body gives others."""
        _, kwargs, _ = self._call_args(decorator, scope, ctx)
        source, pipeline = kwargs.get("dlt_source"), kwargs.get("dlt_pipeline")
        by = f"run by Dagster's @dlt_assets on {fv.name}()"
        if isinstance(pipeline, PipelineV) and _given(source):
            self._run(pipeline.pipe, decorator, [source], {}, ctx, note=by)
            return
        if not self._record_ok(ctx):
            return
        written = {kw.arg: kw.value for kw in decorator.keywords if kw.arg}
        shown, why = [], []
        for key, value in (("dlt_source", source), ("dlt_pipeline", pipeline)):
            if isinstance(value, PipelineV) if key == "dlt_pipeline" else _given(value):
                continue
            text = written.get(key)
            shown.append(f"{key}={_clipped(ast.unparse(text))}" if text is not None else key)
            if isinstance(value, Unknown):
                why.append(_clipped(value.reason, 200))
        are = "is" if len(shown) == 1 else "are"
        reason = f"Dagster's @dlt_assets on {fv.name}() runs {' and '.join(shown)}, which {are} "
        reason += "not known" + (f" ({'; '.join(why)})" if why else "")
        self.unknowns.append(self._unknown(reason, decorator, ctx))

    def _decorated(
        self,
        kind: str,
        fv: FuncV,
        args: list[Val],
        kwargs: dict[str, Val],
        scope: Scope,
        at: ast.AST | None = None,
    ) -> Val:
        """What one of dlt's decorators makes of a function. ``at`` is the decorator, where the
        resource is named."""
        if kind == SOURCE:
            return SourceFnV(fv, kwargs, self.path, self._where(at or fv.node)[1])
        if kind == DESTINATION:
            return DestinationV(destinations.CUSTOM, function=fv.name)
        res = self._resource(fv.name, at or fv.node, kwargs, kind)
        res.table_unknown = res.table_unknown or self._marks_in(fv, scope)
        if kind == TRANSFORMER:
            res.kind = "transformer"
        return ResourceV(res)

    def _resource(
        self, default: str | None, node: ast.AST, kwargs: dict[str, Val], kind: str
    ) -> Resource:
        """A resource named by ``name=``, or else by ``default``, as ``@dlt.resource`` names it:
        ``name or get_callable_name(f)``. A ``name=`` that is not known, or a function that dlt
        calls for the name when the resource is called, leaves it with no name (LP-o1sl)."""
        file, line = self._where(node)
        named = kwargs.get("name")
        res = Resource(default, file, line)
        if _given(named):
            text = as_str(named)
            if text is not None:
                res.name = text
                res.conf, res.notes = named.conf, named.notes  # type: ignore[union-attr]
            else:
                res.name = None
                res.why = f"its name={_shown(named)}"
        if res.name is None and res.why is None:
            res.why = "it has no name"
        self._hints(res, kwargs)
        selected = kwargs.get("selected")
        if isinstance(selected, Const) and selected.value is False:
            res.selected = False
        return res

    def _hints(self, res: Resource, kwargs: dict[str, Val]) -> None:
        """``table_name`` and ``max_table_nesting``, given to a resource or to ``apply_hints``."""
        table = kwargs.get("table_name")
        if _given(table):
            text = as_str(table)
            if text is not None:
                res.table, res.table_unknown = text, None
                res.conf = weakest(res.conf, table.conf)  # type: ignore[union-attr]
                res.notes = tuple(dict.fromkeys(res.notes + table.notes))  # type: ignore[union-attr]
            elif isinstance(table, FuncV) or (
                isinstance(table, Unknown) and table.reason == "lambda"
            ):
                res.table_unknown = (
                    "its table_name is a function, so its tables are known only when it runs"
                )
            else:
                res.table_unknown = f"its table_name={_shown(table)}"
        nesting = kwargs.get("max_table_nesting")
        if _integer(nesting) is not None:
            res.max_table_nesting = _integer(nesting)

    def _marks_in(self, fv: FuncV, scope: Scope) -> str | None:
        """Why a resource's function names its tables in its data, if it does."""
        for node in ast.walk(fv.node):
            if not isinstance(node, ast.Call):
                continue
            name = self._dotted_name(node.func, fv.defining_scope or scope) or ""
            if name in _MARKS_TABLE or (
                name in _MARKS_HINTS and any(k.arg == "table_name" for k in node.keywords)
            ):
                short = name.removeprefix(f"{DLT}.")
                return (
                    f"its data names its tables with dlt.{short}(), "
                    "so they are known only when it runs"
                )
        return None

    # Values from other modules

    _OURS = (ResourceV, SourceV, SourceFnV, PipelineV, DestinationV, RunnerV)

    def _import_from(self, local: str, path: str, attr: str | None) -> Val | None:
        module = self.module_at(path)
        if module is not None and attr is not None:
            found = module.scope.vars.get(attr)
            if isinstance(found, self._OURS):
                return found
        return super()._import_from(local, path, attr)

    def _module_attr(self, module: str, attr: str) -> Val | None:
        path = self.loader.find(module, self.path)
        if path is not None:
            found = self.module_at(path)
            value = found.scope.vars.get(attr) if found is not None else None
            if isinstance(value, self._OURS):
                return value
        return super()._module_attr(module, attr)

    def _workspace_value(self, fname: str) -> Val | None:
        """One of dlt's values that a workspace module binds, called by its dotted name."""
        if "." not in fname or fname.startswith(self.library_prefixes):
            return None
        module, attr = fname.rsplit(".", 1)
        value = self._module_attr(module, attr)
        return value if isinstance(value, self._OURS) else None

    # Calls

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
        local = scope.lookup(node.func.id) if isinstance(node.func, ast.Name) else None
        if not isinstance(local, self._OURS):
            local = self._workspace_value(fname)
        if isinstance(local, self._OURS):
            return self._call_value(local, node, args, kwargs, has_star, ctx)
        if not (fname == DLT or fname.startswith(f"{DLT}.")):
            return None
        line = node.lineno
        if fname == f"{DLT}.pipeline":
            return PipelineV(self._pipeline(node, args, kwargs, ctx))
        if fname == f"{DLT}.run":
            pipe = self._pipeline(node, [], {}, ctx)
            self._run(pipe, node, args, kwargs, ctx)
            return Unknown("what dlt.run() gives is not known", line=line)
        if fname in (f"{DLT}.resource", f"{DLT}.transformer"):
            kind = _DECORATORS[fname]
            data = _arg(args, kwargs, "data", 0)
            if data is None:
                return DecoratorV(fname, args, kwargs, line=line, kind=kind)
            if isinstance(data, FuncV):
                return self._decorated(kind, data, args[1:], kwargs, scope, node)
            return ResourceV(self._resource(None, node, kwargs, kind))
        if fname in (f"{DLT}.source", f"{DLT}.destination"):
            given = _arg(args, kwargs, "func", 0)
            if isinstance(given, FuncV):
                return self._decorated(_DECORATORS[fname], given, args[1:], kwargs, scope, node)
            return DecoratorV(fname, args, kwargs, line=line, kind=_DECORATORS[fname])
        if fname == f"{DLT}.defer":
            return args[0] if args else Unknown("dlt.defer() with nothing to defer", line=line)
        if fname == f"{DLT}.dbt.package":
            pipeline = _arg(args, kwargs, "pipeline", 0)
            location = _arg(args, kwargs, "package_location", 1)
            pipe = pipeline.pipe if isinstance(pipeline, PipelineV) else None
            file, at = self._where(node)
            return RunnerV(pipe, location, file, at)
        if fname.startswith(f"{destinations.MODULE}."):
            return DestinationV(fname.removeprefix(f"{destinations.MODULE}."), kwargs)
        if fname in (f"{REST_API}.rest_api_source", f"{REST_API}.rest_api"):
            return SourceV(self._rest_api(fname, node, args, kwargs, ctx))
        if fname == f"{REST_API}.rest_api_resources":
            src = self._rest_api(fname, node, args, kwargs, ctx)
            return ListV([ResourceV(r) for r in src.resources])
        if fname in (SQL_DATABASE, f"{SQL_DATABASE}.sql_database"):
            return SourceV(self._sql_database(node, args, kwargs))
        if fname == f"{SQL_DATABASE}.sql_table":
            return ResourceV(self._sql_table(node, args, kwargs))
        if fname in _MARKS_TABLE or (fname in _MARKS_HINTS and "table_name" in kwargs):
            return MarkV(fname, args, kwargs, line=line)
        return None

    def _call_value(
        self,
        value: Val,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        ctx: Ctx,
    ) -> Val:
        """A call to a resource, which binds its arguments and gives it back, or to a source's
        function, which makes the source."""
        if isinstance(value, SourceFnV):
            return self._call_source(value, node, args, kwargs, has_star, ctx)
        if isinstance(value, DestinationV):
            return value
        if isinstance(value, ResourceV):
            return value
        return Unknown(f"a call to a {type(value).__name__} value", line=node.lineno)

    def _call_source(
        self,
        made: SourceFnV,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        ctx: Ctx,
    ) -> Val:
        """A source, made as dlt makes it: its function is run, and gives its resources, returned
        or yielded."""
        fv = made.function
        file, line = self._where(node)
        named = made.kwargs.get("name")
        src = Source(as_str(named) if _given(named) else fv.name, file, line)
        if _given(named) and as_str(named) is None:
            src.unknowns.append(self._unknown(f"the source's name={_shown(named)}", node, ctx))
        src.max_table_nesting = _integer(made.kwargs.get("max_table_nesting"))
        self._generators[id(fv.node)] = False
        self._yields.append(([], ctx.dynamic))
        try:
            if made.path != self.path:
                module = self.module_at(made.path)
                if module is None:
                    result: Val = Unknown(f"the module of {fv.name}() was not read")
                else:
                    result = self._follow(fv, module, node, args, kwargs, has_star, ctx)
            else:
                self.called.add(id(fv.node))
                result = self._exec_function(fv, node, args, kwargs, has_star, ctx)
        finally:
            yielded = self._yields.pop()[0]
        items: list[tuple[Val, bool]] = list(yielded)
        if not (isinstance(result, Const) and result.value is None and yielded):
            items.append((result, False))
        for value, in_loop in items:
            self._source_items(src, value, in_loop, node, ctx)
        return SourceV(src)

    def _source_items(
        self, src: Source, value: Val, in_loop: bool, node: ast.AST, ctx: Ctx
    ) -> None:
        """What a source's function gives: resources, or lists of them."""
        if isinstance(value, ListV):
            for item in value.items:
                self._source_items(src, item, in_loop, node, ctx)
            return
        if isinstance(value, ResourceV) and not in_loop:
            src.resources.append(value.res.copy())
            return
        if isinstance(value, SourceV) and not in_loop:
            src.resources += [r.copy() for r in value.src.resources]
            src.all_tables = src.all_tables or value.src.all_tables
            src.unknowns += value.src.unknowns
            return
        if isinstance(value, Const) and value.value is None:
            return
        why = (
            "resources made a dynamic number of times"
            if in_loop
            else f"what it gives, {_shown(value)}, is not a resource the reader knows"
        )
        src.unknowns.append(self._unknown(f"the source {src.name}(): {why}", node, ctx))

    def _e_Yield(self, node: ast.Yield, scope: Scope, ctx: Ctx) -> Val:
        value = self.eval(node.value, scope, ctx) if node.value is not None else Const(None)
        if self._yields:
            self._yields[-1][0].append((value, self._in_a_loop(ctx)))
        return Unknown("what is sent into a generator", line=node.lineno)

    def _e_YieldFrom(self, node: ast.YieldFrom, scope: Scope, ctx: Ctx) -> Val:
        value = self.eval(node.value, scope, ctx)
        if self._yields:
            self._yields[-1][0].append((value, self._in_a_loop(ctx)))
        return Unknown("what a generator returns", line=node.lineno)

    def _in_a_loop(self, ctx: Ctx) -> bool:
        """Whether a source's function yields in a loop that is not run pass by pass: code that
        runs a number of times that is not known, since the source was called."""
        return bool(ctx.dynamic) and ctx.dynamic != self._yields[-1][1]

    # Verified sources

    def _rest_api(
        self, fname: str, node: ast.Call, args: list[Val], kwargs: dict[str, Val], ctx: Ctx
    ) -> Source:
        """A REST API source's resources, from a literal configuration: each named by its
        ``name``, a string or a dict's, with its ``table_name`` when it has one
        (``dlt/sources/rest_api/__init__.py``)."""
        file, line = self._where(node)
        if fname.endswith(".rest_api"):  # rest_api(client=…, resources=…, resource_defaults=…)
            config: Val | None = DictV(dict(kwargs))
            default = "rest_api"
        else:
            config = _arg(args, kwargs, "config", 0)
            default = "rest_api"
        named = kwargs.get("name") if not fname.endswith(".rest_api") else None
        src = Source(as_str(named) if _given(named) else default, file, line)
        src.max_table_nesting = _integer(kwargs.get("max_table_nesting"))
        resources = config.items.get("resources") if isinstance(config, DictV) else None
        defaults = config.items.get("resource_defaults") if isinstance(config, DictV) else None
        if not isinstance(resources, ListV):
            shown = _shown(resources if isinstance(config, DictV) else config)
            src.unknowns.append(
                self._unknown(
                    f"the REST API's resources are not known: its configuration is {shown}",
                    node,
                    ctx,
                )
            )
            return src
        base = defaults.items if isinstance(defaults, DictV) else {}
        for entry in resources.items:
            if isinstance(entry, ResourceV):
                src.resources.append(entry.res.copy())
                continue
            text = as_str(entry)
            if text is not None:
                given: dict[str, Val] = {**base, "name": entry}
            elif isinstance(entry, DictV):
                given = {**base, **entry.items}
            else:
                src.unknowns.append(
                    self._unknown(f"a REST API resource is {_shown(entry)}", node, ctx)
                )
                continue
            res = self._resource(None, node, given, RESOURCE)
            res.kind = "rest_api"
            if res.name is None:
                src.unknowns.append(
                    self._unknown(f"a REST API resource's name is not known: {res.why}", node, ctx)
                )
                continue
            src.resources.append(res)
        return src

    def _sql_database(self, node: ast.Call, args: list[Val], kwargs: dict[str, Val]) -> Source:
        """``sql_database``: one resource for each of its ``table_names``, named after it; with
        none, every table the database has, known only when it runs (D-ab)."""
        file, line = self._where(node)
        src = Source("sql_database", file, line)
        names = _arg(args, kwargs, "table_names", 3)
        if not _given(names):
            src.all_tables = (
                "sql_database() has no table_names, so it loads every table the database has"
            )
            return src
        tables = as_str_list(names)
        if tables is None:
            src.all_tables = f"sql_database()'s table_names={_shown(names)}"
            return src
        for table in tables:
            res = Resource(table, file, line, kind="sql_table")
            res.conf, res.notes = names.conf, names.notes  # type: ignore[union-attr]
            src.resources.append(res)
        return src

    def _sql_table(self, node: ast.Call, args: list[Val], kwargs: dict[str, Val]) -> Resource:
        """``sql_table(table=…)``: a resource named after its table."""
        table = _arg(args, kwargs, "table", 1)
        text = as_str(table)
        file, line = self._where(node)
        res = Resource(text, file, line, kind="sql_table")
        if text is None:
            res.why = f"sql_table()'s table={_shown(table)}"
        else:
            res.conf, res.notes = table.conf, table.notes  # type: ignore[union-attr]
        return res

    # Methods and attributes

    def _tool_attribute(self, base: Val, attr: str, node: ast.Attribute) -> Val | None:
        if isinstance(base, SourceV):
            if attr == "resources":
                return DictV({r.name: ResourceV(r) for r in base.src.resources if r.name})
            for res in base.src.resources:
                if res.name == attr:
                    return ResourceV(res)
            return None
        if isinstance(base, ResourceV) and attr == "name" and base.res.name is not None:
            return Const(base.res.name, conf=base.res.conf, notes=base.res.notes)
        if isinstance(base, PipelineV) and attr == "pipeline_name" and base.pipe.name:
            return Const(base.pipe.name, conf=base.pipe.name_conf)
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
        line = node.lineno
        if isinstance(base, PipelineV):
            if meth in ("run", "extract"):
                self._run(base.pipe, node, args, kwargs, ctx, meth)
                return Unknown(f"what pipeline.{meth}() gives is not known", line=line)
            return None
        if isinstance(base, ResourceV):
            if meth == "apply_hints":
                self._hints(base.res, kwargs)
                if _given(kwargs.get("table_name")):
                    base.res.file, base.res.line = self._where(node)
                return base
            if meth == "with_name" and args:
                res = base.res.copy()
                text = as_str(args[0])
                if text is None:
                    res.name, res.why = None, f"with_name({_shown(args[0])})"
                else:
                    res.name, res.why = text, None
                res.file, res.line = self._where(node)
                return ResourceV(res)
            if meth in _SAME_RESOURCE:
                return base
            return None
        if isinstance(base, SourceV):
            if meth == "with_resources":
                return SourceV(self._with_resources(base.src, args, node, ctx))
            if meth in ("add_limit", "parallelize"):
                return base
            if meth == "clone":
                return SourceV(base.src.copy())
            return None
        if isinstance(base, RunnerV):
            if meth in ("run_all", "run", "test"):
                self._dbt(base, meth, node, args, kwargs, ctx)
                return Unknown(f"what the runner's {meth}() gives is not known", line=line)
            return None
        if isinstance(base, CallV) and base.func == f"{DLT}.attach" and meth in ("run", "extract"):
            if self._record_ok(ctx):
                why = (
                    f"the pipeline dlt.attach() gives is restored from its state when it runs, "
                    f"so what its {meth}() loads, and where, is not read"
                )
                self.unknowns.append(self._unknown(why, node, ctx))
            return Unknown("what an attached pipeline's run gives is not known", line=line)
        return None

    def _with_resources(self, src: Source, args: list[Val], node: ast.AST, ctx: Ctx) -> Source:
        """``with_resources(*names)``: a copy of the source with those resources selected."""
        picked = src.copy()
        names = [as_str(a) for a in args]
        if any(n is None for n in names):
            picked.unknowns.append(
                self._unknown(
                    f"with_resources() is given names that are not known, so which of "
                    f"{src.name}'s resources it selects is not read",
                    node,
                    ctx,
                )
            )
            return picked
        for res in picked.resources:
            res.selected = res.name in names
        return picked

    def _operator(
        self, op: ast.operator, left: Val, right: Val, node: ast.AST, ctx: Ctx
    ) -> Val | None:
        """``resource | transformer``: the transformer, fed by the resource. ``| function`` maps
        the resource's data, and leaves its tables as they are."""
        if not isinstance(op, ast.BitOr) or not isinstance(left, ResourceV):
            return None
        if isinstance(right, ResourceV):
            return right
        return left

    def _bind(self, target: ast.expr, val: Val, scope: Scope, ctx: Ctx) -> None:
        """``resource.max_table_nesting = 1``, and the same on a source, as dlt sets it."""
        if isinstance(target, ast.Attribute) and target.attr == "max_table_nesting":
            owner = self.eval(target.value, scope, replace(ctx, emit=False))
            if isinstance(owner, ResourceV):
                owner.res.max_table_nesting = _integer(val)
            elif isinstance(owner, SourceV):
                owner.src.max_table_nesting = _integer(val)
            return
        super()._bind(target, val, scope, ctx)

    # The pipeline

    def _pipeline(
        self, node: ast.Call, args: list[Val], kwargs: dict[str, Val], ctx: Ctx
    ) -> Pipeline:
        """``dlt.pipeline(…)``: its name, destination and dataset, from the call, or else from
        the configuration, as dlt resolves them (D-ad)."""
        file, line = self._where(node)
        config = self.configs.for_script(self.home) if self.configs is not None else None
        if config is not None:  # read, whether or not it gives a value: its change matters
            self.configs_read[config.file] = config.sha256
        named = _arg(args, kwargs, "pipeline_name", 0)
        pipe = Pipeline(None, file, line, config=config)
        if _given(named):
            text = as_str(named)
            if text is not None and text.strip():
                pipe.name, pipe.name_conf = text, named.conf  # type: ignore[union-attr]
                pipe.notes += list(named.notes)  # type: ignore[union-attr]
            else:
                pipe.named, pipe.why = "path", f"its pipeline_name={_shown(named)}"
        if pipe.name is None and pipe.why is None:
            found = config.pipeline_value(None, "pipeline_name") if config else None
            if isinstance(found, str) and found.strip():
                pipe.name, pipe.named, pipe.name_conf = found, "config", "heuristic"
                pipe.notes.append(f"its name is {self._note_config(config)}")  # type: ignore[arg-type]
            else:
                stem = posixpath.splitext(posixpath.basename(file))[0] or "pipeline"
                pipe.name, pipe.named = f"dlt_{stem}", "default"
                pipe.notes.append(f"named by dlt's default, dlt_ and the stem of {file}")
        key = pipe.name if pipe.named != "path" else None
        pipe.destination = self._setting(
            pipe, key, args, kwargs, "destination", 3, ("destination_type", "destination_name")
        )
        pipe.dataset = self._setting(pipe, key, args, kwargs, "dataset_name", 5, ("dataset_name",))
        pipe.layout = self._setting(
            pipe, key, args, kwargs, "dataset_name_layout", None, ("dataset_name_layout",)
        )
        pipe.single_dataset = self._setting(
            pipe, key, args, kwargs, "use_single_dataset", None, ("use_single_dataset",)
        )
        dev = self._setting(pipe, key, args, kwargs, "dev_mode", 9, ("dev_mode",))
        full = self._setting(pipe, key, args, kwargs, "full_refresh", 8, ("full_refresh",))
        pipe.dev_mode = bool(_truthy(dev) or _truthy(full))
        if self._record_ok(ctx):
            self.pipelines.setdefault(id(pipe), pipe)
        return pipe

    def _setting(
        self,
        pipe: Pipeline,
        name: str | None,
        args: list[Val],
        kwargs: dict[str, Val],
        key: str,
        position: int | None,
        keys: tuple[str, ...],
    ) -> Val | None:
        """One of ``dlt.pipeline``'s arguments, or else its configuration's value, ``heuristic``
        with a note that says where it came from."""
        value = _arg(args, kwargs, key, position)
        if _given(value):
            return value
        if pipe.config is None:
            return None
        for each in keys:
            found = pipe.config.pipeline_value(name, each)
            if found is UNREAD:
                self._note_config(pipe.config)
                return Unknown(f"its {each} in {pipe.config.file} is not a plain value")
            if isinstance(found, (str, bool, int)):
                note = f"its {key} is {self._note_config(pipe.config)}"
                return Const(found, conf="heuristic", notes=(note,))
        return None

    # A run

    def _run(
        self,
        pipe: Pipeline,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        ctx: Ctx,
        meth: str = "run",
        note: str | None = None,
    ) -> None:
        """What a pipeline's ``run`` or ``extract`` loads, as a record, with a ``note`` on what
        runs it."""
        data = _arg(args, kwargs, "data", 0)
        if meth == "run":
            for key, attr in (("dataset_name", "dataset"), ("destination", "destination")):
                if _given(kwargs.get(key)):
                    setattr(pipe, attr, kwargs[key])  # dlt keeps them for the pipeline's next runs
        if not self._record_ok(ctx):
            return
        self.pipelines.setdefault(id(pipe), pipe)
        record: dict[str, Any] = {
            "pipeline": pipe.key,
            "file": self.rel,
            "line": self._line(node),
            "notes": [],
            "unknowns": [],
            "resources": [],
            "opaque": 0,
        }
        if note is not None:
            record["notes"].append(note)
        if ctx.uncalled:
            by = ctx.funcs[0] if ctx.funcs else "a function"
            record["notes"].append(f"loaded in {by}(), which nothing in {self.rel} calls")
            record["uncalled"] = True
        items = self._items(data, kwargs, node, ctx, record)
        schema = kwargs.get("schema")
        schema_name = None
        if isinstance(schema, CallV) and schema.func == f"{DLT}.Schema":
            schema_name = as_str(schema.arg("name", 0))
        self._place(pipe, record, items, kwargs, schema_name, node, ctx)
        mark = (record["pipeline"], record["line"], repr(record["resources"]), ctx.passes)
        if mark not in self._said:
            self._said.add(mark)
            self.runs.append(record)

    def _items(
        self,
        data: Val | None,
        kwargs: dict[str, Val],
        node: ast.Call,
        ctx: Ctx,
        record: dict[str, Any],
    ) -> list[tuple[Source | None, Resource]]:
        """The resources a run loads, with the source each is in, and an unknown for data that is
        none of them."""
        found: list[tuple[Source | None, Resource]] = []
        table = kwargs.get("table_name")

        def visit(value: Val | None, depth: int = 0) -> None:
            if isinstance(value, ListV) and depth < 3:
                for item in value.items:
                    visit(item, depth + 1)
                return
            if isinstance(value, ResourceV):
                found.append((None, value.res.copy()))
                return
            if isinstance(value, SourceV):
                src = value.src
                record["unknowns"] += src.unknowns
                for res in src.resources:
                    if res.selected:
                        found.append((src, res.copy()))
                if src.all_tables:
                    found.append((src, Resource(src.name, src.file, src.line, kind="all_tables")))
                return
            if isinstance(value, SourceFnV):  # a source's function, given uncalled
                visit(self._call_source(value, node, [], {}, False, ctx), depth)
                return
            if isinstance(value, MarkV):
                why = (
                    f"its data names its tables with {value.func.removeprefix('dlt.')}(), "
                    "so they are known only when it runs"
                )
                record["unknowns"].append(
                    self._unknown(f"what {self._what(node)} loads: {why}", node, ctx)
                )
                record["opaque"] += 1
                return
            file, line = self._where(node)
            if _given(table):
                res = Resource(None, file, line, kind="data")
                self._hints(res, {"table_name": table})
                res.name = res.table
                if res.name is None:
                    res.why = res.table_unknown
                found.append((None, res))
                return
            if isinstance(value, FuncV):
                found.append((None, Resource(value.name, file, line, kind="data")))
                return
            name = self._generator_name(node)
            if name is not None:
                found.append((None, Resource(name, file, line, kind="data")))
                return
            category = UnknownCategory.NOT_LITERAL
            what = _shown(value)
            if isinstance(value, CallV) and value.func.startswith(f"{DLT}."):
                category = UnknownCategory.NOT_FOLLOWED
                what = f"{value.func}(), which the reader does not read"
            why = f"what {self._what(node)} loads is {what}, so its tables are not known"
            record["unknowns"].append(self._unknown(why, node, ctx, category))
            record["opaque"] += 1

        visit(data)
        return found

    def _what(self, node: ast.Call) -> str:
        func = node.func
        if isinstance(func, ast.Attribute):
            return f"{func.attr}()"
        return "dlt.run()"

    def _generator_name(self, node: ast.Call) -> str | None:
        """The name dlt gives the data a generator function makes, when a run is given its call:
        the function's (``DltResource.from_data``)."""
        data = node.args[0] if node.args else None
        if isinstance(data, ast.Call) and isinstance(data.func, ast.Name):
            made = self.scope.lookup(data.func.id)
            if isinstance(made, FuncV) and self._generators.get(id(made.node)):
                return made.name
        return None

    def _place(
        self,
        pipe: Pipeline,
        record: dict[str, Any],
        items: list[tuple[Source | None, Resource]],
        kwargs: dict[str, Val],
        schema_name: str | None,
        node: ast.Call,
        ctx: Ctx,
    ) -> None:
        """Where each resource of a run loads: its dataset and table, each normalised by the
        naming convention, as dlt names them in the warehouse."""
        where = self._destination(pipe)
        record["destination"] = where.name if where is not None else None
        if where is None or not where.known:
            record["notes"].append(
                "its destination is not known, so its tables are named in snake case, at any "
                "length, as dlt names them by default"
            )
        if where is not None and not where.tables:
            record["unlinked"] = where.no_tables()
        first_schema = items[0][0].name if items and items[0][0] is not None else pipe.name
        if pipe.default_schema is None:
            pipe.default_schema = first_schema
        convention, why = self._naming(pipe, where, first_schema)
        if convention is None:
            record["unknowns"].append(
                self._unknown(why or "the naming convention is not known", node, ctx)
            )
            record["opaque"] += len(items)
            return
        record["case_sensitive"] = convention.is_case_sensitive
        record["separator"] = convention.PATH_SEPARATOR
        record["dlt_tables"] = [convention.normalize_table_identifier(t) for t in DLT_TABLES]
        dataset, conf, notes = self._dataset(pipe, where, convention, record, node, ctx)
        run_table = kwargs.get("table_name")
        for src, res in items:
            if _given(run_table) and res.kind != "all_tables":
                self._hints(res, {"table_name": run_table})
            out: dict[str, Any] = {
                "resource": res.name,
                "kind": res.kind,
                "file": res.file,
                "line": res.line,
                "notes": list(res.notes),
                "confidence": weakest(res.conf, conf),
                "dataset": dataset,
                "dataset_notes": notes,
                "max_table_nesting": res.max_table_nesting
                if res.max_table_nesting is not None
                else (src.max_table_nesting if src is not None else None),
                "unknowns": [],
            }
            if src is not None and dataset is not None:
                single = _truthy(pipe.single_dataset)
                if single is False and src.name and src.name != pipe.default_schema:
                    shown = f"{dataset}_{src.name}"
                    out["dataset"] = convention.normalize_table_identifier(shown)
                    out["dataset_notes"] = [
                        *notes,
                        f"the source {src.name} is not the pipeline's default schema, "
                        "and use_single_dataset is false",
                    ]
            if res.kind == "all_tables":
                out["all_tables"] = src.all_tables if src is not None else None
            elif res.name is None:
                out["unknowns"].append(
                    self._unknown(f"a resource's name is not known: {res.why}", node, ctx)
                )
            elif res.table_unknown:
                out["unknowns"].append(
                    self._unknown(f"the resource {res.name}: {res.table_unknown}", node, ctx)
                )
            else:
                shown = res.table or res.name
                out["shown"] = shown
                out["table"] = convention.normalize_tables_path(shown)
                if out["table"] is None:
                    out["unknowns"].append(
                        self._unknown(f"the resource {res.name}'s table name is blank", node, ctx)
                    )
            record["resources"].append(out)

    def _destination(self, pipe: Pipeline) -> destinations.Destination | None:
        """The destination the pipeline loads into, if it is known."""
        value = pipe.destination
        if isinstance(value, DestinationV):
            found = replace(destinations.destination(value.name), function=value.function)
            naming_kw = as_str(value.kwargs.get("naming_convention"))
            if naming_kw:
                found = replace(found, naming=naming_kw)
            return found
        if isinstance(value, Sym) and value.name.startswith(f"{destinations.MODULE}."):
            return destinations.destination(value.name)
        text = as_str(value)
        return destinations.destination(text) if text else None

    def _naming(
        self, pipe: Pipeline, where: destinations.Destination | None, schema: str | None
    ) -> tuple[naming.Naming | None, str | None]:
        """The naming convention of a run: the configuration's, or else the destination's, or
        else snake case; with the destination's longest name."""
        reference = None
        if pipe.config is not None:
            found = pipe.config.naming(pipe.name if pipe.named != "path" else None, schema)
            if found is UNREAD or (found is not None and not isinstance(found, str)):
                self._note_config(pipe.config)
                return None, f"the naming convention in {pipe.config.file} is not a plain string"
            if isinstance(found, str):
                reference = found
                pipe.notes.append(f"its naming convention is {self._note_config(pipe.config)}")
        if reference is None:
            reference = where.naming if where is not None else naming.DEFAULT
        name = naming.convention_name(reference)
        if name is None:
            return (
                None,
                f"the naming convention {_clipped(reference)} is the project's own, "
                "so its tables' names are not known",
            )
        made = naming.naming(name, where.max_length if where is not None else None)
        if made is None:
            return (
                None,
                f"dlt refuses the naming convention {name} "
                f"with the destination {where.name if where else ''}",
            )
        return made, None

    def _dataset(
        self,
        pipe: Pipeline,
        where: destinations.Destination | None,
        convention: naming.Naming,
        record: dict[str, Any],
        node: ast.Call,
        ctx: Ctx,
    ) -> tuple[str | None, str, list[str]]:
        """The dataset a run loads into, normalised, how sure it is, and its notes."""
        notes: list[str] = []
        value = pipe.dataset
        if pipe.dev_mode:
            why = "the pipeline runs with dev_mode, which gives each run a dataset of its own"
            record["unknowns"].append(self._unknown(why, node, ctx))
            record["dev_mode"] = True
            return None, "heuristic", notes
        if _given(value):
            text = as_str(value)
            if text is None:
                why = f"the dataset_name={_shown(value)}, so its tables are matched by name alone"
                record["unknowns"].append(self._unknown(why, node, ctx))
                return None, "heuristic", notes
            conf = value.conf  # type: ignore[union-attr]
            notes += list(value.notes)  # type: ignore[union-attr]
        else:
            if pipe.name is None:
                why = "the dataset is dlt's default, from the pipeline's name, which is not known"
                record["unknowns"].append(self._unknown(why, node, ctx))
                return None, "heuristic", notes
            text = pipe.name + DEFAULT_DATASET_SUFFIX
            conf = "heuristic"
            notes.append(f"its dataset is dlt's default, {text}")
        layout = as_str(pipe.layout)
        # A width or precision in the layout would allocate memory, as the evaluator's own % does
        # not let a file's format do (LP-257.3.1)
        if layout and "%s" in layout and safe_percent(layout):
            try:
                text = layout % text
            except (TypeError, ValueError):
                pass
            conf = weakest(conf, pipe.layout.conf)  # type: ignore[union-attr]
            notes += list(pipe.layout.notes)  # type: ignore[union-attr]
        dataset = convention.normalize_table_identifier(text)
        return dataset, conf, notes

    # dlt's dbt runner

    def _dbt(
        self,
        runner: RunnerV,
        meth: str,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        ctx: Ctx,
    ) -> None:
        """What ``run_all``, ``run`` or ``test`` runs, by the shared pieces: ``run_all`` runs
        ``deps``, the source tests if it has a selector, ``seed`` and ``run``
        (``dlt/helpers/dbt/runner.py``)."""
        if not self._record_ok(ctx):
            return
        pipe = runner.pipe
        if pipe is not None:
            self.pipelines.setdefault(id(pipe), pipe)
        record: dict[str, Any] = {
            "pipeline": pipe.key if pipe is not None else self.rel,
            "file": self.rel,
            "line": self._line(node),
            "folder": None,
            "runs": [],
            "unknowns": [],
        }
        if pipe is None:
            why = "dlt.dbt.package() is given a pipeline that is not known"
            record["unknowns"].append(self._unknown(why, node, ctx))
        location = runner.location
        text = as_str(location)
        if text is None:
            why = f"the dbt project's package_location={_shown(location)}"
            record["unknowns"].append(self._unknown(why, node, ctx))
            self.runners.append(record)
            return
        if _is_git_url(text):
            name = text.rstrip("/").rsplit("/", 1)[-1].rsplit(":", 1)[-1].removesuffix(".git")
            record["folder"] = name or "dbt"
            why = f"the dbt project is cloned from {_clipped(text)} when the pipeline runs"
            record["unknowns"].append(
                self._unknown(why, node, ctx, UnknownCategory.REMOTE_MANIFEST)
            )
            self.runners.append(record)
            return
        # dlt takes a path from the folder it is run in: the script's, as for its configuration
        folder = text if is_absolute(text) else os.path.join(os.path.dirname(self.home), text)
        folder = os.path.normpath(folder)
        record["folder"] = self._folder_name(folder)
        for command, params in _commands(meth, args, kwargs):
            if params is None:
                why = f"the runner's {meth}() is given parameters that are not known"
                record["unknowns"].append(self._unknown(why, node, ctx))
                continue
            invocation = parse_dbt_argv([command, *params])
            invocation.project_dir = folder
            link = command_link(
                invocation,
                self.index,
                file=self.rel,
                line=record["line"],
                text=" ".join(["dbt", command, *params]),
                label="package_location",
            )
            if link.get("other_project"):
                why = (
                    f"the dbt project at {_clipped(text)} is another one, "
                    "which its own server reads"
                )
                record["unknowns"].append(
                    self._unknown(why, node, ctx, UnknownCategory.REMOTE_MANIFEST)
                )
                continue
            record["runs"].append(link)
        self.runners.append(record)

    def _folder_name(self, folder: str) -> str:
        """The runner's folder, by its own name: the workspace's root, whose name is the clone's,
        by its dbt project's name instead, or ``dbt``."""
        # The path is the pipeline's: it is checked as a string, and each link on it before it is
        # followed, so nothing outside the workspace is looked at (LP-257.3.1)
        if resolve_inside(folder, self.index.workspace) != self.index.workspace:
            return os.path.basename(folder.rstrip(os.sep)) or "dbt"
        if isinstance(self.index, ProjectIndex) and self.index.is_project(folder):
            manifest = self.index.manifest_for(self.index.workspace).manifest
            if manifest is not None and manifest.project_name:
                return manifest.project_name
        return "dbt"


def _commands(
    meth: str, args: list[Val], kwargs: dict[str, Val]
) -> list[tuple[str, list[str] | None]]:
    """The dbt commands a runner's method runs, each with its parameters: None for those that
    are not known."""

    def params(value: Val | None, default: list[str]) -> list[str] | None:
        if value is None or (isinstance(value, Const) and value.value is None):
            return default
        return as_str_list(value)

    if meth == "run":
        return [("run", params(_arg(args, kwargs, "cmd_params", 0), ["--fail-fast"]))]
    if meth == "test":
        return [("test", params(_arg(args, kwargs, "cmd_params", 0), []))]
    commands: list[tuple[str, list[str] | None]] = [("deps", [])]
    selector = _arg(args, kwargs, "source_tests_selector", 2)
    if _given(selector):
        text = as_str(selector)
        commands.append(("test", ["-s", text] if text is not None else None))
    commands.append(("seed", []))
    commands.append(("run", params(_arg(args, kwargs, "run_params", 0), ["--fail-fast"])))
    return commands


def _is_git_url(text: str) -> bool:
    """Whether dlt takes a package location for a repository to clone: a URL, ``git@…``, or a
    path that ends ``.git`` (``dlt/helpers/dbt/__init__.py`` asks ``giturlparse``)."""
    lowered = text.lower()
    return lowered.startswith(
        ("http://", "https://", "ssh://", "git://", "git+", "git@")
    ) or lowered.rstrip("/").endswith(".git")


def pipeline_id_name(key: str) -> str:
    """A pipeline's part of its IDs: its name, or its file's path, escaped (D-s)."""
    return id_name(key)
