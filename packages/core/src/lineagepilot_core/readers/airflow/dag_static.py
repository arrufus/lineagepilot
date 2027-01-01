"""AST-only scanner for Airflow DAG files (task 5.1, design section 6.2).

DAG files are untrusted workspace input. They are read with the shared safe evaluator
(``readers.common.evaluator``, task 8.4): as bytes, with a size cap, parsed with
:func:`ast.parse`, and never imported, executed or ``eval``-ed. Whatever it cannot evaluate becomes
an ``Unknown`` value, and links that depend on it become ``unknown`` records. This module says what
Airflow's calls mean: DAGs, operators, task groups, dependencies and the dbt they run.

The result is plain JSON, with nothing about the machine in it, so the language server can read it
from a child process and reviews stay comparable.
"""

from __future__ import annotations

import ast
import copy
import fnmatch
import json
import os
import posixpath
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from lineagepilot_core.readers.airflow import cosmos as cz
from lineagepilot_core.readers.airflow.assets import NOT_INLETS, Named, assets_in, condition
from lineagepilot_core.readers.common import evaluator
from lineagepilot_core.readers.common.categories import UnknownCategory, most_specific
from lineagepilot_core.readers.common.dbt_commands import (
    RESOURCE_TYPES_FOR_COMMAND,
    Container,
    find_project,
    select_nodes,
    why,
)
from lineagepilot_core.readers.common.evaluator import (
    FILE_SIZE_CAP,
    MAX_SEGMENT,
    MAX_STEPS,
    Evaluator,
    Return,
    Scope,
    all_args,
    call_name,
    clone,
    root_name,
    scrub,
    to_str,
)
from lineagepilot_core.readers.common.folders import (
    MAX_CHECKED,
    SKIP_SCAN_DIRS,
    clean_paths,
    glob_match,
)

# The DAG scan's names for the shared folder helpers (task 8.2), which the reader and the
# hardening tests import from here
from lineagepilot_core.readers.common.folders import clean_folder as clean_dag_folder  # noqa: F401
from lineagepilot_core.readers.common.folders import in_folders as in_dag_folder  # noqa: F401
from lineagepilot_core.readers.common.folders import is_dbt_project as _is_dbt_project
from lineagepilot_core.readers.common.folders import resolve_folders as resolve_dag_folders
from lineagepilot_core.readers.common.manifest import (
    Manifest,
    ManifestError,
    load_dbt_ls_file,
    manifest_from_dict,
)
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import (
    Budget,
    env_tail,
    is_absolute,
    is_inside,
    read_capped,
    regular_file_inside,
    to_posix,
    walk_inside,
)
from lineagepilot_core.readers.common.selector import COSMOS, DBT
from lineagepilot_core.readers.common.selector import select as run_select
from lineagepilot_core.readers.common.shell import (
    BUILDING_COMMANDS,
    DBT_NAME,
    DBT_VARIABLES,
    DbtInvocation,
    executed,
    find_dbt_in_argv,
    find_dbt_in_shell,
    from_environment,
    parse_dbt_argv,
    runs_a_variable,
)
from lineagepilot_core.readers.common.sql_tables import tables_of
from lineagepilot_core.readers.common.values import (
    PARSE_TIME,
    CallV,
    Const,
    DagV,
    DictV,
    EnvPath,
    FuncV,
    ListV,
    PartialV,
    TaskV,
    Unknown,
    Val,
    as_str,
    as_str_list,
    collect_meta,
    text_of,
    weakest,
)
from lineagepilot_core.rules.safe_regex import SafeRegex, UnsafePattern

ORIGIN = "dag_static"
MAX_DAG_FILES = 5_000
# A DockerOperator whose command starts with a dbt sub-command, for a dbt image (LP-245)
DOCKER_ENTRYPOINT_NOTE = (
    "the command starts with a dbt sub-command: assumed the image's entrypoint is dbt"
)
MAX_SQL_BYTES = 200_000
NO_IMPORT_TOP = {
    "airflow",
    "cosmos",
    "pendulum",
    "datetime",
    "os",
    "pathlib",
    "typing",
    "json",
    "sys",
    "logging",
    "re",
    "collections",
    "functools",
    "itertools",
    "dataclasses",
    "enum",
    "subprocess",
    "airflow_dbt",
    "airflow_dbt_python",
    "dbt",
    "kubernetes",
    "docker",
    "yaml",
    "__future__",
}
KNOWN_LIBRARY_PREFIXES = (
    "cosmos.",
    "airflow.",
    "pendulum.",
    "datetime.",
    "pathlib.",
    "os.",
    "typing.",
    "json.",
)
SHELL_OPS = {"BashOperator": "bash", "SSHOperator": "ssh"}
# Operators whose SQL says which tables they touch: (the keyword arguments that can hold SQL)
SQL_ARGUMENTS = ("sql", "hql", "query", "statement")
SQL_OPS = {
    "SQLExecuteQueryOperator",
    "PostgresOperator",
    "SnowflakeOperator",
    "MySqlOperator",
    "MsSqlOperator",
    "OracleOperator",
    "SqliteOperator",
    "TrinoOperator",
    "VerticaOperator",
    "ExasolOperator",
    "JdbcOperator",
    "HiveOperator",
    "AthenaOperator",
    "RedshiftSQLOperator",
    "RedshiftDataOperator",
    "BigQueryExecuteQueryOperator",
    "BigQueryInsertJobOperator",
    "BigQueryCheckOperator",
    "BigQueryValueCheckOperator",
    "DatabricksSqlOperator",
    "SnowflakeSqlApiOperator",
    "SQLCheckOperator",
    "SQLValueCheckOperator",
    "SQLThresholdCheckOperator",
    "BranchSQLOperator",
    "SQLColumnCheckOperator",
    "SQLTableCheckOperator",
    "SQLIntervalCheckOperator",
}
# These name a table rather than give a statement
SQL_TABLE_OPS = {"SQLColumnCheckOperator", "SQLTableCheckOperator", "SQLIntervalCheckOperator"}
_CREATES_TASKS = re.compile(r"dag|task|operator|group", re.I)
POD_OPS = {"KubernetesPodOperator", "GKEStartPodOperator", "EksPodOperator", "AKSPodOperator"}
DOCKER_OPS = {"DockerOperator", "DockerSwarmOperator"}


# ---------------------------------------------------------------------------------------------
# context and handles
# ---------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class DagInfo:
    dag_id: str | None
    reason: str | None
    conf: str
    line: int
    col: int
    owner: str | None = None


@dataclass(frozen=True)
class Ctx(evaluator.Ctx):
    """Where the code being evaluated is, with the DAG and the task groups it is in."""

    dag: DagInfo | None = None
    group_prefix: tuple[str, ...] = ()
    # The operator class of the workspace whose constructor made the task, said on its link
    # (LP-2cd)
    built_by: str | None = None
    # Why an operator class of the workspace that the call makes could not be followed
    unread_class: str | None = None

    @property
    def prefix(self) -> str:
        return "".join(f"{g}." for g in self.group_prefix)


@dataclass
class TaskHandle:
    dag_id: str | None
    task_id: str | None
    kind: str
    line: int
    col: int
    prefix_parts: tuple[str, ...] | None = None
    owner: str | None = None
    # The DAG it is in, which a task joined to it takes if it has none (LP-4aw)
    dag_info: DagInfo | None = field(default=None, compare=False, repr=False)
    # Where an operator with no DAG was made: it takes one from a task it is joined to
    site: tuple[Any, ...] | None = field(default=None, compare=False, repr=False)
    # Made by a pass of a loop over what a manifest holds, so what joins it is as sure as the
    # manifest is (LP-244)
    in_a_pass: bool = field(default=False, compare=False, repr=False)


# ---------------------------------------------------------------------------------------------
# workspace module loader (cross-module constants)
# ---------------------------------------------------------------------------------------------
class ModuleLoader(evaluator.ModuleLoader):
    """The shared loader, reading modules with the DAG scan, and the operators a helper makes."""

    def __init__(self, workspace: str, index: ProjectIndex):
        super().__init__(workspace, index, FileScanner)
        self._operators: dict[tuple[str, str], set[str]] = {}

    def operators_in(self, path: str, name: str) -> set[str]:
        key = (path, name)
        if key not in self._operators:
            self._operators[key] = _operators_defined_in(path, name, self.workspace, self.budget)
        return self._operators[key]


# ---------------------------------------------------------------------------------------------
# the scanner
# ---------------------------------------------------------------------------------------------
class FileScanner(Evaluator):
    """One DAG file: the shared evaluator (task 8.4), and what Airflow's calls mean."""

    no_import = NO_IMPORT_TOP
    library_prefixes = KNOWN_LIBRARY_PREFIXES
    # An @asset function makes its DAG where it is defined, and runs only when Airflow runs it
    self_running = ("task", "dag", "asset", "asset_multi")
    not_parsed = UnknownCategory.DAG_NOT_LOADABLE
    made_in_a_loop = "tasks created a dynamic number of times"
    # A for-loop over a literal list, or over what a manifest holds, is run pass by pass (LP-nle4)
    unrolls_loops = True
    ctx_type = Ctx
    loader: ModuleLoader
    index: ProjectIndex  # a DAG's dbt projects are found in it

    def __init__(
        self,
        path: str,
        index: ProjectIndex,
        loader: ModuleLoader,
        emit: bool = True,
        import_depth: int = 0,
        inherited: dict[tuple[Any, ...], DagInfo] | None = None,
    ):
        super().__init__(path, index, loader, emit, import_depth)
        # The operators each imported function calls, by the function (``_operators_in``)
        self._called_operators: dict[int, tuple[ast.AST, list[str]]] = {}
        # The DAG each operator with no DAG takes from a task it is joined to, by where it is
        # made: found in one read of the file (adopted) and used in the next (LP-4aw)
        self.inherited = inherited or {}
        self.adopted: dict[tuple[Any, ...], DagInfo] = {}
        self.links: list[dict[str, Any]] = []
        self.sql: list[dict[str, Any]] = []
        # Each asset a task's outlets or inlets, or a DAG's schedule, names (task 11.3)
        self.assets: list[dict[str, Any]] = []
        self.other_project_links = 0
        self.reads_manifest = False  # the file reads manifest.json at parse time
        self.dependencies: list[dict[str, Any]] = []
        self.dags: list[dict[str, Any]] = []
        # Whether a DAG is made when the file is loaded, not only in a function never called
        self.loads_a_dag = False
        self.tasks: list[dict[str, Any]] = []
        # What a branch a guess skipped made, by id, with the unknown a link of it reported
        self._guessed: dict[int, dict[str, Any] | None] = {}
        # What each command of the file parses to, by its text and environment (LP-d5w)
        self._commands: dict[tuple[Any, ...], Any] = {}
        # Each dbt manifest.json the file opens that the workspace has, by its path (LP-244)
        self._manifests: dict[str, ManifestFile] = {}
        self._manifest_notes: set[str] = set()  # the note each value read from one has
        self._pass_notes: dict[int, str] = {}  # what a pass of a loop over one makes says, by line
        # What the constructor of each operator class being followed hands its base, innermost
        # last, with the names of its bases (LP-2cd)
        self._constructing: list[tuple[set[str], list[tuple[list[Val], dict[str, Val], bool]]]] = []

    def run(self) -> bool:
        done = super().run()
        self._drop_repeated_alternatives()
        return done

    def _drop_repeated_alternatives(self) -> None:
        """A task a skipped branch makes, the same as one the code the guess chose makes, is the
        same task built another way (LP-246): ``if MODE == "docker": return DockerOperator(...)``
        before ``return BashOperator(...)``, both running one command. It is kept only where it
        runs something else."""
        if not self._guessed:
            return

        def same(rec: dict[str, Any]) -> tuple[Any, ...]:
            return tuple(
                repr(rec.get(k))
                for k in (
                    "dag_id",
                    "task_id",
                    "group_id",
                    "dbt_command",
                    "command_index",
                    "project_path",
                    "status",
                    "resolved_nodes",
                )
            )

        chosen = {same(r) for r in self.links if id(r) not in self._guessed}
        dropped = [r for r in self.links if id(r) in self._guessed and same(r) in chosen]
        gone = {id(r) for r in dropped}
        gone_unknowns = {id(self._guessed[id(r)]) for r in dropped if self._guessed[id(r)]}
        self.links = [r for r in self.links if id(r) not in gone]
        self.unresolved = [u for u in self.unresolved if id(u) not in gone_unknowns]
        tasks = {(t["dag_id"], t["task_id"]) for t in self.tasks if id(t) not in self._guessed}
        self.tasks = [
            t
            for t in self.tasks
            if id(t) not in self._guessed or (t["dag_id"], t["task_id"]) not in tasks
        ]

    # This module's budgets, which the hardening tests set
    @property
    def max_steps(self) -> int:
        return MAX_STEPS

    @property
    def file_size_cap(self) -> int:
        return FILE_SIZE_CAP

    def _dynamic_category(self) -> UnknownCategory:
        if self.reads_manifest:
            return UnknownCategory.MANIFEST_GENERATED
        return UnknownCategory.LOOP_OR_FACTORY

    def _why(self, rec: dict[str, Any], category: UnknownCategory, reason: str) -> None:
        why(rec, category, reason)

    # --- the shared evaluator's hooks ---------------------------------------------------------
    def _defined(self, fv: FuncV, scope: Scope, ctx: Ctx) -> None:  # type: ignore[override]
        st, kind, dkw = fv.node, fv.kind, fv.decorator_kwargs
        if kind in ("task", "task_bash"):
            self._subprocess_heuristic(st, st.name, ctx)
        if kind == "dag":
            dag_id_v = dkw.get("dag_id")
            dag_id = as_str(dag_id_v) if dag_id_v is not None else st.name
            reason = None if dag_id is not None else "dag_id in @dag(...) is not resolvable"
            conf = dag_id_v.conf if dag_id_v is not None else "declared"
            info = DagInfo(dag_id, reason, conf, st.lineno, st.col_offset, _owner_of(dkw))
            self._record_dag(info, "@dag", ctx)
            self._schedule_assets(dag_id, dkw.get("schedule"), st.lineno, st.col_offset, ctx)
            inner = Scope(scope)
            for a in all_args(st.args):
                inner.vars[a] = Unknown(
                    f"parameter {a!r} of @dag function {st.name!r} (DAG params are runtime values)"
                )
            try:
                self.exec_block(
                    st.body,
                    inner,
                    replace(ctx, dag=info, group_prefix=(), funcs=ctx.funcs + (st.name,)),
                )
            except Return:
                pass
        elif kind in ("asset", "asset_multi") and not ctx.funcs:
            self._asset_function(fv, ctx)  # Airflow reads only one at a module's top level
        elif kind == "plain" and not ctx.funcs:
            self._subprocess_heuristic(st, st.name, ctx)

    def _enter(self, v: Val, node: ast.expr, ctx: Ctx) -> Ctx:  # type: ignore[override]
        new_ctx = ctx
        if isinstance(v, DagV):
            new_ctx = replace(new_ctx, dag=_dag_info(v, node), group_prefix=())
        elif isinstance(v, TaskV) and getattr(v.handle, "kind", "") in (
            "task_group",
            "cosmos_task_group",
        ):
            gid = v.handle.task_id
            if v.handle.kind == "task_group" and gid is not None:
                pref = getattr(v.handle, "prefix_parts", None)
                new_ctx = replace(
                    new_ctx,
                    group_prefix=tuple(pref) if pref is not None else new_ctx.group_prefix,
                )
            elif gid is None:
                new_ctx = replace(
                    new_ctx,
                    dynamic=new_ctx.dynamic
                    or "inside a TaskGroup whose group_id is not resolvable",
                )
        return new_ctx

    def _operator(  # type: ignore[override]
        self, op: ast.operator, left: Val, right: Val, node: ast.AST, ctx: Ctx
    ) -> Val | None:
        if isinstance(op, (ast.BitAnd, ast.BitOr)):
            return condition("&" if isinstance(op, ast.BitAnd) else "|", left, right)
        if not isinstance(op, (ast.RShift, ast.LShift)):
            return None
        line = getattr(node, "lineno", 0)
        col = getattr(node, "col_offset", 0)
        lt, rt = _task_list(left), _task_list(right)
        if lt is None and rt is None:
            return Unknown("bit shift over non-task values", line=line)
        if lt is None or rt is None:
            self._unresolved(
                line,
                col,
                "dependency operand is not a known task (>>/<<)",
                ctx,
                dag_id=ctx.dag.dag_id if ctx.dag else None,
                category=UnknownCategory.DEPENDENCY,
            )
            return right
        ups, downs = (lt, rt) if isinstance(op, ast.RShift) else (rt, lt)
        for u in ups:
            for d in downs:
                self._edge(u, d, line, col, ctx, ">>" if isinstance(op, ast.RShift) else "<<")
        return right

    def _tool_attribute(self, base: Val, attr: str, node: ast.Attribute) -> Val | None:
        if isinstance(base, TaskV) and attr == "output":
            return base
        return None

    def _tool_method(  # type: ignore[override]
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
        manifest = self._manifest_method(base, meth, args, node, ctx)
        if manifest is not None:
            return manifest
        if meth == "__init__" and self._constructing:
            bases, handed = self._constructing[-1]
            target = node.func.value if isinstance(node.func, ast.Attribute) else None
            if (
                isinstance(target, ast.Call)
                and isinstance(target.func, ast.Name)
                and target.func.id == "super"
            ):
                handed.append(self._call_args(node, scope, ctx))  # super().__init__(...)
                return Const(None)
            if isinstance(target, (ast.Name, ast.Attribute)) and call_name(node)[:-9] in bases:
                given, named, star = self._call_args(node, scope, ctx)
                handed.append((given[1:], named, star))  # Base.__init__(self, ...), unresolved
                return Const(None)
        if isinstance(base, TaskV) and meth in ("set_upstream", "set_downstream"):
            others = _task_list(args[0]) if args else None
            if others is None:
                self._unresolved(
                    line,
                    node.col_offset,
                    f".{meth}() argument is not a known task",
                    ctx,
                    dag_id=ctx.dag.dag_id if ctx.dag else None,
                    category=UnknownCategory.DEPENDENCY,
                )
            else:
                for o in others:
                    if meth == "set_downstream":
                        self._edge(base.handle, o, line, node.col_offset, ctx, meth)
                    else:
                        self._edge(o, base.handle, line, node.col_offset, ctx, meth)
            return Const(None)
        if isinstance(base, PartialV) and meth in ("expand", "expand_kwargs"):
            if meth == "expand_kwargs":
                merged = dict(base.kwargs)
                return self._create_task(
                    base.func,
                    node,
                    [],
                    merged,
                    False,
                    scope,
                    replace(
                        ctx,
                        dynamic=ctx.dynamic or ".expand_kwargs() mapping over non-literal input",
                    ),
                )
            merged = dict(base.kwargs)
            dyn = None
            for k, v in kwargs.items():
                if not isinstance(v, ListV):
                    dyn = f".expand({k}=...) over a non-literal value"
                merged[k] = v
            mctx = replace(ctx, dynamic=ctx.dynamic or dyn)
            return self._create_task(
                base.func, node, [], merged, False, scope, mctx, mapped=set(kwargs)
            )
        return None

    def _tool_call(  # type: ignore[override]
        self,
        fname: str,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        scope: Scope,
        ctx: Ctx,
    ) -> Val | None:
        line, col = node.lineno, node.col_offset
        last = fname.rsplit(".", 1)[-1]
        # Airflow Variables: use the default, flagged heuristic
        if fname.endswith("Variable.get"):
            key = as_str(args[0]) if args else None
            default = (
                kwargs.get("default_var")
                or kwargs.get("default")
                or (args[1] if len(args) > 1 else None)
            )
            if default is None or (isinstance(default, Const) and default.value is None):
                return Unknown(f"Airflow Variable {key!r} has no default", line=line)
            return clone(default).with_meta(
                "heuristic", (f"Airflow Variable {key!r} assumed unset; used default_var",)
            )
        if last == "partial" and fname.count("."):
            owner = fname.rsplit(".", 1)[0]
            if _classify(owner) is not None:
                return PartialV(owner, kwargs, line=line, col=col)
        if last == "__init__" and self._constructing:
            bases, handed = self._constructing[-1]
            if fname[:-9] in bases or call_name(node)[:-9] in bases:
                handed.append((args[1:], kwargs, has_star))  # Base.__init__(self, ...)
                return Const(None)
        made = self._construct(fname, node, args, kwargs, has_star, scope, ctx)
        if isinstance(made, Val):
            return made
        if made is not None:  # an operator, though what it runs cannot be read
            ctx = replace(ctx, unread_class=made)
            return self._create_task(fname, node, args, kwargs, has_star, scope, ctx)
        kind = _classify(fname)
        if kind is not None:
            return self._create_task(fname, node, args, kwargs, has_star, scope, ctx)
        if last in ("load", "loads") and len(args) == 1 and isinstance(args[0], ManifestFile):
            return args[0].content  # json.load(f) of a manifest the workspace has (LP-244)
        if last == "open" and args and "manifest.json" in (text_of(args[0]) or ""):
            return self._open_manifest(args[0], line, col, ctx)
        if last in ("open", "load", "loads", "read_text", "load_manifest") and any(
            "manifest.json" in (to_str(a) or "") for a in args
        ):
            self.reads_manifest = True
            self._unresolved(
                line,
                col,
                "reads a dbt manifest.json at DAG-parse time; tasks generated from it are dynamic",
                ctx,
                dag_id=ctx.dag.dag_id if ctx.dag else None,
                category=UnknownCategory.MANIFEST_GENERATED,
                mentions_dbt=True,
            )
            return Unknown("contents of manifest.json read at parse time", line=line)
        return None

    def _construct(
        self,
        fname: str,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        scope: Scope,
        ctx: Ctx,
    ) -> Val | str | None:
        """An operator class of the workspace, such as ``class DbtDockerOperator(DockerOperator)``
        imported from a module of its own: its constructor is run as Python runs it, with the
        call's arguments, and the operator it makes is the one its base makes with what it hands
        ``super().__init__()`` (LP-2cd). A class made from another of the workspace's is followed
        to it, up to ``MAX_CLASS_DEPTH``. Why not, for a class of the workspace that cannot be
        followed; None for any other call."""
        found = self._workspace_class(fname, node.func)
        if found is None:
            return None
        cls, fs = found
        named = cls.name
        for _ in range(MAX_CLASS_DEPTH):
            where = fs.rel
            init = next(
                (
                    st
                    for st in cls.body
                    if isinstance(st, ast.FunctionDef) and st.name == "__init__"
                ),
                None,
            )
            base = _operator_base(cls, fs)
            if base is None:
                return None  # not an operator
            if base[1] == "operator":
                return (
                    f"{named} is an operator class of the workspace, in {where}, that makes no "
                    "operator the scanner knows when it is made: what it runs, as in its "
                    "execute(), cannot be read"
                )
            if init is not None:
                handed = self._run_constructor(cls, init, fs, node, args, kwargs, has_star, ctx)
                if handed is None:
                    return (
                        f"the constructor of {cls.name}, in {where}, does not hand its base one "
                        "call to __init__() the scanner can read"
                    )
                args, kwargs, has_star = handed
            name, _, workspace = base
            if workspace is None:
                note = (
                    f"made by {named}, an operator class of the workspace, whose constructor "
                    f"in {where} was followed to the {name.rsplit('.', 1)[-1]} it makes"
                )
                return self._create_task(
                    name, node, args, kwargs, has_star, scope, replace(ctx, built_by=note)
                )
            cls, fs = workspace
        return f"{named} is made from more than {MAX_CLASS_DEPTH} classes of the workspace"

    def _workspace_class(self, fname: str, func: ast.expr) -> tuple[ast.ClassDef, Evaluator] | None:
        """The class a call names, when the file scanned defines it or imports it from another
        module of the workspace, as a helper is (LP-z2x); None for any other. Not from inside a
        helper or a module read for its constants."""
        if self.import_depth or self._foreign is not None or self._constructing:
            return None
        if isinstance(func, ast.Name) and fname == func.id and func.id in self.classes:
            return self.classes[func.id], self
        return _imported_class(self, fname, func)

    def _run_constructor(
        self,
        cls: ast.ClassDef,
        init: ast.FunctionDef,
        fs: Evaluator,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        ctx: Ctx,
    ) -> tuple[list[Val], dict[str, Val], bool] | None:
        """What a class's ``__init__`` hands its base, run with the call's arguments in the
        names of the module that defines it; None unless it hands it exactly once."""
        fv = FuncV(f"{cls.name}.__init__", init, "plain", defining_scope=fs.scope)
        bases = {n for n in (fs._dotted_name(b, fs.scope) for b in cls.bases) if n}
        bases |= {ast.unparse(b) for b in cls.bases}  # as written, for Base.__init__(self)
        handed: list[tuple[list[Val], dict[str, Val], bool]] = []
        saved = (self.path, self.imports, self.lines, self.scope)
        if fs is not self:
            self.path, self.imports, self.lines, self.scope = (
                fs.path,
                fs.imports,
                fs.lines,
                fs.scope,
            )
        self._constructing.append((bases, handed))
        try:
            this = Unknown(f"the {cls.name} being made")
            self._exec_function(fv, node, [this, *args], kwargs, has_star, replace(ctx, emit=False))
        except Return:
            pass
        finally:
            self._constructing.pop()
            self.path, self.imports, self.lines, self.scope = saved
        return handed[0] if len(handed) == 1 else None

    def _manifest_method(
        self, base: Val, meth: str, args: list[Val], node: ast.Call, ctx: Ctx
    ) -> Val | None:
        """``f.read()`` of a manifest the workspace has, and ``Path(p).read_text()`` or
        ``Path(p).open()`` of a manifest.json's path (LP-244)."""
        if isinstance(base, ManifestFile) and meth == "read" and not args:
            return base  # json.loads() of it is its content
        if meth in ("read_text", "open") and "manifest.json" in (text_of(base) or ""):
            return self._open_manifest(base, node.lineno, node.col_offset, ctx)
        return None

    def _passes(self, st: ast.For, iterated: Val, scope: Scope) -> list[Val] | str | None:
        """A for-loop run pass by pass, as Python runs it when it parses the file: one over what
        a manifest of the workspace holds, such as its nodes (LP-244), or over a literal list,
        tuple, set or dict (LP-nle4). Any other loop is read as one, its tasks dynamic."""
        read = [n for n in iterated.notes if n in self._manifest_notes]
        if not read:
            return super()._passes(st, iterated, scope)
        self._pass_notes[st.lineno] = (
            f"made by a pass of the for-loop at line {st.lineno}: {read[0]}"
        )
        return self._literal_passes(st, iterated)

    def _over_a_manifest(self, ctx: Ctx) -> bool:
        """Whether the code is in a pass of a loop over what a manifest holds, which makes what
        it makes as sure as that manifest is: ``heuristic`` (LP-244)."""
        return any(loop in self._pass_notes for loop, _ in ctx.passes)

    def _guessed_test(self, test: ast.expr, scope: Scope) -> bool:
        """A test is a guess when a value it weighs is one, such as an environment variable's
        default. What a manifest of the workspace holds is not: what a test of it makes already
        says the manifest where the DAG runs may differ (LP-244)."""
        if not super()._guessed_test(test, scope):
            return False
        if not self._manifest_notes:
            return True
        ctx = self.ctx_type(emit=False)
        waiting = [test]
        while waiting:
            node = waiting.pop()
            if isinstance(node, ast.BoolOp):
                waiting += node.values
            elif isinstance(node, ast.UnaryOp):
                waiting.append(node.operand)
            elif isinstance(node, ast.Compare):
                waiting += [node.left, *node.comparators]
            else:
                v = self.eval(node, scope, ctx)
                if v.conf == "heuristic" and not self._manifest_notes.intersection(v.notes):
                    return True
        return False

    def _open_manifest(self, path: Val, line: int, col: int, ctx: Ctx) -> Val:
        """A dbt manifest.json the DAG file opens when it is parsed. One the workspace has is
        read as Python reads it, so a loop over its nodes makes its tasks, each ``heuristic``:
        the manifest where the DAG runs may not be this one (LP-244). Any other is an unknown,
        and so are the tasks made from it."""
        self.reads_manifest = True
        found = self._manifest_in_workspace(path)
        if isinstance(found, ManifestFile):
            return found
        self._unresolved(
            line,
            col,
            f"reads a dbt manifest.json at DAG-parse time, and {found}; tasks generated from it "
            "are dynamic",
            ctx,
            dag_id=ctx.dag.dag_id if ctx.dag else None,
            category=UnknownCategory.MANIFEST_GENERATED,
            mentions_dbt=True,
        )
        return Unknown(
            "the nodes of a dbt manifest.json the DAG file reads when it is parsed", line=line
        )

    def _manifest_in_workspace(self, path: Val) -> ManifestFile | str:
        """The manifest.json at ``path``, if a dbt project of the workspace has it, found as a
        project's path is, or else why not."""
        text = text_of(path)
        if text is None:
            return "its path is not known"
        folder, inside = posixpath.dirname(text), posixpath.basename(text)
        if posixpath.basename(folder) == "target":
            folder, inside = posixpath.dirname(folder), f"target/{inside}"
        if folder:
            match = self.index.match(folder)
            project, conf, note = match.path, match.conf, match.note
            if project is None:
                return f"no dbt project in the workspace is at {folder}"
        else:
            project, conf, note = self.index.only_project(), "heuristic", None
            if project is None:
                return "its dbt project is not known"
        full = posixpath.join(project, inside)
        relative = self.index.relative(full)
        if full in self._manifests:
            return self._manifests[full]
        if not self.loader.budget.allows():
            return f"the scan read over {self.loader.budget.megabytes} MB before it"
        data = read_capped(full, MAX_MANIFEST_BYTES, self.index.workspace)
        if data is None:
            return (
                f"{relative} is not a file in the workspace, or is over "
                f"{MAX_MANIFEST_BYTES >> 20} MB"
            )
        self.loader.budget.spend(len(data))
        try:
            raw = json.loads(data)
        except (ValueError, RecursionError):
            return f"{relative} is not JSON"
        if not isinstance(raw, dict) or not isinstance(raw.get("nodes"), dict):
            return f"{relative} is not a dbt manifest"
        read_as = (
            f"read from {relative}, the manifest in the workspace, as the DAG file reads it when "
            "it is parsed; the one where it runs may differ"
        )
        notes = tuple(n for n in (read_as, note) if n)
        left = [MAX_MANIFEST_VALUES]
        try:
            content = _from_json(raw, weakest(conf, "heuristic"), notes, left)
        except (_TooManyValues, RecursionError):
            return f"{relative} holds more than {MAX_MANIFEST_VALUES:,} values"
        self._charge((MAX_MANIFEST_VALUES - left[0]) // MANIFEST_VALUES_PER_STEP)
        found = ManifestFile(content, relative, conf=content.conf, notes=notes)
        self._manifests[full] = found
        self._manifest_notes.add(read_as)
        return found

    def _skipped(self, body: list[ast.stmt], test: ast.expr, scope: Scope, ctx: Ctx) -> None:
        """A branch not taken because a guess decided its test, such as an environment variable's
        default: it may well run, so it is scanned too, in a copy of the scope, and what it
        creates is ``heuristic``, with a note that says so (LP-246). What it binds is not kept:
        the rest of the file goes on as the guess has it."""
        if not ctx.emit or not body:
            return
        note = (
            f"created only if the test at line {test.lineno} goes the other way: an environment "
            "variable's default decided it"
        )
        if ctx.guessed:
            note = f"{ctx.guessed}; {note}"
        try:
            self.exec_block(body, scope.copy(), replace(ctx, branch=True, guessed=note))
        except Return:
            pass

    def _decorator_kind(
        self, st: ast.FunctionDef | ast.AsyncFunctionDef, scope: Scope
    ) -> tuple[str, dict[str, Val]]:
        for dec in st.decorator_list:
            call_kwargs: dict[str, Val] = {}
            target = dec
            if isinstance(dec, ast.Call):
                target = dec.func
                for kw in dec.keywords:
                    if kw.arg:
                        call_kwargs[kw.arg] = self.eval(kw.value, scope, Ctx(emit=False))
                if dec.args and isinstance(dec.func, (ast.Name, ast.Attribute)):
                    call_kwargs.setdefault("_pos0", self.eval(dec.args[0], scope, Ctx(emit=False)))
            name = self._dotted_name(target, scope)
            if not name:
                continue
            last = name.rsplit(".", 1)[-1]
            parts = name.split(".")
            if last == "dag":
                return "dag", call_kwargs
            # Airflow's own, not Dagster's or another library's @asset (task 11.3)
            if name.startswith("airflow.") and last == "asset":
                return "asset", call_kwargs
            if name.startswith("airflow.") and last == "multi" and parts[-2:-1] == ["asset"]:
                return "asset_multi", call_kwargs
            if last == "task_group":
                return "task_group", call_kwargs
            if last == "bash" and len(parts) >= 2 and parts[-2] == "task":
                return "task_bash", call_kwargs
            if last == "task" or (len(parts) >= 2 and parts[-2] == "task"):
                return "task", call_kwargs
        return "plain", {}

    def _scan_nested_operators(self, node: ast.AST, scope: Scope, ctx: Ctx, where: str) -> None:
        """Operators created inside expressions not evaluated (comprehensions) become unknown."""
        if not ctx.emit:
            return
        for sub in ast.walk(node):
            if isinstance(sub, ast.Call) and sub is not node:
                name = self._dotted_name(sub.func, scope) or ""
                kind = _classify(name)
                if kind and kind not in ("dag", "task_group", "chain", "generic"):
                    self._unresolved(
                        sub.lineno,
                        sub.col_offset,
                        f"{name.rsplit('.', 1)[-1]} created inside a {where}; tasks are dynamic",
                        ctx,
                        dag_id=ctx.dag.dag_id if ctx.dag else None,
                        category=self._dynamic_category(),
                        mentions_dbt=kind in ("bash", "pod", "docker", "ssh")
                        and "dbt" in self._segment(sub).lower()
                        or kind not in ("bash", "pod", "docker", "ssh", "sql"),
                    )

    def _maybe_wrapper(
        self, fname: str, local: str | None, node: ast.Call, kwargs: dict[str, Val], ctx: Ctx
    ) -> None:
        """Flag calls that may create dbt tasks: workspace wrappers, dbt-flavoured calls."""
        if not ctx.emit or fname.startswith(KNOWN_LIBRARY_PREFIXES):
            return
        dbt_kw = [k for k in kwargs if "dbt" in k.lower()]
        last = fname.rsplit(".", 1)[-1]
        info = None
        if local and local in self.imports:
            mod, attr, level = self.imports[local]
            path = self.loader.find(mod, self.path, level)
            if path is not None and attr:
                info = self.loader.operators_in(path, attr)
                if info:
                    self._unresolved(
                        node.lineno,
                        node.col_offset,
                        f"{fname}(...) is defined in {self.index.relative(path)} and creates "
                        f"{', '.join(sorted(info))} at parse time "
                        f"from non-literal inputs; tasks not resolved statically",
                        ctx,
                        dag_id=ctx.dag.dag_id if ctx.dag else None,
                        category=UnknownCategory.WRAPPER,
                        mentions_dbt=True,
                    )
                    return
        if dbt_kw:
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"unrecognised call {fname}(...) with dbt-related arguments {dbt_kw}; "
                "may create dbt tasks",
                ctx,
                dag_id=ctx.dag.dag_id if ctx.dag else None,
                category=UnknownCategory.WRAPPER,
                mentions_dbt=True,
            )
        elif DBT_NAME.search(last) and _CREATES_TASKS.search(last):
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"{fname}(...) looks like it creates dbt tasks; what it creates cannot be read",
                ctx,
                dag_id=ctx.dag.dag_id if ctx.dag else None,
                category=UnknownCategory.WRAPPER,
                mentions_dbt=True,
            )

    def _operators_in(self, function: ast.AST) -> list[str]:
        """The operators an imported function's body calls, walked once for all its calls: each
        call walked the whole body again (12.3)."""
        found = self._called_operators.get(id(function))
        if found is None or found[0] is not function:
            names = (call_name(c) for c in ast.walk(function) if isinstance(c, ast.Call))
            ops = sorted({n for n in names if _classify(n) not in (None, "generic", "chain")})
            found = self._called_operators[id(function)] = (function, ops)
        return found[1]

    def _no_dbt_command(self, handle: TaskHandle, node: ast.AST, ctx: Ctx, seen_in: str) -> None:
        """A task that mentions dbt in which no dbt command could be read: never nothing."""
        if not DBT_NAME.search(seen_in):
            return
        self._unresolved(
            node.lineno,  # type: ignore[attr-defined]
            node.col_offset,  # type: ignore[attr-defined]
            "this task mentions dbt, and no dbt command could be read in it; it may be in the "
            "image, or in a form the scanner does not know",
            ctx,
            dag_id=handle.dag_id,
            task_id=handle.task_id,
            category=UnknownCategory.OTHER_OPERATOR,
            mentions_dbt=True,
        )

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
        if fv.kind == "task":
            return self._decorated_task(fv, node, ctx, None)
        if fv.kind == "task_bash":
            self.called.add(id(fv.node))
            cmd = self._exec_function(fv, node, args, kwargs, has_star, replace(ctx, emit=False))
            return self._decorated_task(fv, node, ctx, cmd)
        if fv.kind == "dag":
            return DagV(as_str(fv.decorator_kwargs.get("dag_id")) or fv.name)
        if fv.imported_from:
            ops = self._operators_in(fv.node)
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"call to {fv.name}() imported from another module is not followed",
                ctx,
                category=UnknownCategory.WRAPPER,
                dag_id=ctx.dag.dag_id if ctx.dag else None,
                mentions_dbt=bool(ops) or "dbt" in self._segment(node).lower(),
            )
            return Unknown(f"call to imported function {fv.name}", line=node.lineno)
        self.called.add(id(fv.node))
        gctx = ctx
        handle = None
        if fv.kind == "task_group":
            gid = (
                as_str(fv.decorator_kwargs.get("group_id") or fv.decorator_kwargs.get("_pos0"))
                or fv.name
            )
            handle = TaskHandle(
                ctx.dag.dag_id if ctx.dag else None,
                ctx.prefix + gid,
                "task_group",
                node.lineno,
                node.col_offset,
                prefix_parts=ctx.group_prefix + (gid,),
                dag_info=ctx.dag,
            )
            self._record_task(handle, "@task_group", ctx)
            gctx = replace(ctx, group_prefix=ctx.group_prefix + (gid,))
        ret = self._exec_function(fv, node, args, kwargs, has_star, gctx)
        return TaskV(handle) if handle is not None else ret

    def _not_followed(self, fv: FuncV, node: ast.Call, ctx: Ctx, why: str) -> Val:
        """A call we do not follow; if the function builds operators, say so at the call site."""
        ops = sorted(
            {
                n
                for n in (call_name(c) for c in ast.walk(fv.node) if isinstance(c, ast.Call))
                if _classify(n) not in (None, "generic", "chain")
            }
        )
        if ops:
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"call to {fv.name}() not followed ({why}); it creates {', '.join(ops)}",
                ctx,
                dag_id=ctx.dag.dag_id if ctx.dag else None,
                category=UnknownCategory.NOT_FOLLOWED,
                mentions_dbt=True,
            )
        return Unknown(f"call to {fv.name}() not followed ({why})", line=node.lineno)

    def _decorated_task(self, fv: FuncV, node: ast.Call, ctx: Ctx, bash_cmd: Val | None) -> Val:
        tid_v = fv.decorator_kwargs.get("task_id")
        tid = as_str(tid_v) if tid_v is not None else fv.name
        dag = ctx.dag
        owner = _owner_of(fv.decorator_kwargs) or (dag.owner if dag else None)
        handle = TaskHandle(
            dag.dag_id if dag else None,
            (ctx.prefix + tid) if tid else None,
            "decorated_task",
            node.lineno,
            node.col_offset,
            owner=owner,
            dag_info=dag,
        )
        self._record_task(handle, "@task.bash" if fv.kind == "task_bash" else "@task", ctx)
        self._task_assets(handle, fv.decorator_kwargs, node, ctx)
        if fv.kind == "task_bash":
            self._shell_task(
                "task_bash",
                handle,
                bash_cmd,
                node,
                ctx,
                {},
                Const(tid) if tid else Unknown("task_id"),
            )
        return TaskV(handle)

    # --- task creation --------------------------------------------------------------------
    def _create_task(
        self,
        fname: str,
        node: ast.Call,
        args: list[Val],
        kwargs: dict[str, Val],
        has_star: bool,
        scope: Scope,
        ctx: Ctx,
        mapped: set[str] | None = None,
    ) -> Val:
        # An operator class of the workspace that cannot be followed is an operator still (LP-2cd)
        kind = "generic" if ctx.unread_class else _classify(fname)
        line, col = node.lineno, node.col_offset
        if kind == "dag":
            dag_id_v = kwargs.get("dag_id") or (args[0] if args else None)
            dag_id = as_str(dag_id_v)
            reason = None
            if dag_id is None:
                reason = "dag_id is not statically resolvable" + (
                    f": {dag_id_v.reason}" if isinstance(dag_id_v, Unknown) else ""
                )
            dv = DagV(
                dag_id,
                reason,
                conf=dag_id_v.conf if dag_id_v is not None and dag_id is not None else "declared",
                notes=dag_id_v.notes if dag_id_v is not None else (),
                owner=_owner_of(kwargs),
            )
            self._record_dag(_dag_info(dv, node), "DAG()", ctx)
            if dag_id is not None:
                self._schedule_assets(dag_id, kwargs.get("schedule"), line, col, ctx)
            return dv
        if kind == "chain":
            items = [_task_list(a) for a in args]
            if any(i is None for i in items):
                self._unresolved(
                    line,
                    col,
                    f"{fname}() has an argument that is not a known task",
                    ctx,
                    category=UnknownCategory.DEPENDENCY,
                )
            elif fname.rsplit(".", 1)[-1] == "cross_downstream" and len(items) == 2:
                for u in items[0]:  # type: ignore[union-attr]
                    for d in items[1]:  # type: ignore[union-attr]
                        self._edge(u, d, line, col, ctx, "cross_downstream")
            else:
                for a, b in zip(items, items[1:], strict=False):
                    if len(a) > 1 and len(b) > 1:  # type: ignore[arg-type]
                        if len(a) != len(b):  # type: ignore[arg-type]
                            self._unresolved(
                                line,
                                col,
                                "chain() with lists of different lengths",
                                ctx,
                                category=UnknownCategory.DEPENDENCY,
                            )
                            continue
                        pairs = list(zip(a, b, strict=False))  # type: ignore[arg-type]
                    else:
                        pairs = [(u, d) for u in a for d in b]  # type: ignore[union-attr]
                    for u, d in pairs:
                        self._edge(u, d, line, col, ctx, "chain")
            return Const(None)
        dag_kw = kwargs.get("dag")
        dag = ctx.dag
        if isinstance(dag_kw, DagV):
            dag = _dag_info(dag_kw, node)
        dag_id = dag.dag_id if dag else None
        if kind == "task_group":
            gid_v = kwargs.get("group_id") or (args[0] if args else None)
            gid = as_str(gid_v)
            prefix_on = kwargs.get("prefix_group_id")
            no_prefix = isinstance(prefix_on, Const) and prefix_on.value is False
            parts = ctx.group_prefix if no_prefix else (ctx.group_prefix + (gid,) if gid else None)
            handle = TaskHandle(
                dag_id,
                (ctx.prefix + gid) if gid else None,
                "task_group",
                line,
                col,
                prefix_parts=parts,
                dag_info=dag,
            )
            self._record_task(handle, fname, ctx)
            return TaskV(handle)
        if kind in ("cosmos_dag", "cosmos_task_group"):
            call = CallV(fname, args, kwargs, line=line, col=col, has_star=has_star)
            return self._cosmos(kind, call, node, ctx, dag)
        tid_v = kwargs.get("task_id")
        tid = as_str(tid_v)
        site = None
        if dag is None and (dag_kw is None or (isinstance(dag_kw, Const) and dag_kw.value is None)):
            # Airflow puts it in the DAG of a task it is joined to, by >> or the like (LP-4aw)
            site = (line, col, ctx.call_sites, ctx.passes)
            dag = self.inherited.get(site)
            if dag is not None:
                site, dag_id = None, dag.dag_id
        owner = _owner_of(kwargs) or (dag.owner if dag else None)
        handle = TaskHandle(
            dag_id,
            (ctx.prefix + tid) if tid else None,
            "operator",
            line,
            col,
            owner=owner,
            dag_info=dag,
            site=site,
        )
        self._record_task(handle, fname, ctx)
        self._task_assets(handle, kwargs, node, ctx)
        if kind == "cosmos_operator":
            self._cosmos_operator(fname, handle, node, kwargs, ctx, dag, tid_v, mapped or set())
        elif kind == "airflow_dbt_operator":
            self._airflow_dbt_operator(fname, handle, node, kwargs, ctx, tid_v)
        elif kind in ("bash", "ssh"):
            cmd_key = "bash_command" if kind == "bash" else "command"
            self._shell_task(
                kind, handle, kwargs.get(cmd_key), node, ctx, kwargs, tid_v, mapped=mapped
            )
        elif kind == "pod":
            self._argv_task(kind, handle, node, ctx, kwargs, tid_v, container=Container())
        elif kind == "docker":
            cmd = kwargs.get("command")
            box = _docker_container(kwargs)
            if isinstance(cmd, ListV):
                # Its environment is what a shell it starts reads, as for a command string
                given = {"cmds": cmd, "env_vars": kwargs.get("environment")}
                self._argv_task(kind, handle, node, ctx, given, tid_v, container=box)
            else:
                self._shell_task(kind, handle, cmd, node, ctx, kwargs, tid_v, container=box)
        elif kind == "sql":
            self._sql_task(fname, handle, node, kwargs, ctx)
        elif kind == "generic" and (
            re.search(r"\bdbt\b", self._segment(node), re.I)
            or "dbt" in fname.rsplit(".", 1)[-1].lower()
        ):
            self._unresolved(
                line,
                col,
                ctx.unread_class
                or f"{fname.rsplit('.', 1)[-1]} mentions dbt, but what it runs cannot be read",
                ctx,
                dag_id=dag_id,
                task_id=handle.task_id,
                category=UnknownCategory.OTHER_OPERATOR,
                mentions_dbt=True,
            )
        return TaskV(handle)

    # --- records for DAGs, tasks and edges ---------------------------------------------------
    def _record_dag(self, info: DagInfo, how: str, ctx: Ctx) -> None:
        if not ctx.emit:
            return
        self.loads_a_dag = self.loads_a_dag or not ctx.uncalled
        key = ("dag", info.line, info.col, ctx.call_sites, ctx.passes)
        if key in self._seen:
            return
        self._seen.add(key)
        self.dags.append(
            {
                "dag_id": info.dag_id,
                "how": how,
                "location": self._loc(info.line, info.col),
                "confidence": info.conf,
                "owner": info.owner,
            }
        )
        if info.dag_id is None:
            self._unresolved(
                info.line,
                info.col,
                info.reason or "dag_id not resolvable",
                ctx,
                category=UnknownCategory.NOT_LITERAL,
                mentions_dbt=False,
            )

    def _record_task(self, handle: TaskHandle, fname: str, ctx: Ctx) -> None:
        handle.in_a_pass = handle.in_a_pass or self._over_a_manifest(ctx)
        if not ctx.emit:
            return
        key = ("task", handle.line, handle.col, ctx.call_sites, ctx.passes)
        if key in self._seen:
            return
        self._seen.add(key)
        self.tasks.append(
            {
                "dag_id": handle.dag_id,
                "task_id": handle.task_id,
                # @asset.multi is the decorator's own name, as @asset is (task 11.3)
                "operator": fname if fname == "@asset.multi" else fname.rsplit(".", 1)[-1],
                "kind": handle.kind,
                "location": self._loc(handle.line, handle.col),
                "dynamic": ctx.dynamic,
                "owner": handle.owner,
            }
        )
        if ctx.guessed:
            self._guessed[id(self.tasks[-1])] = None

    # --- assets (task 11.3) ------------------------------------------------------------------
    def _task_assets(
        self, handle: TaskHandle, kwargs: Mapping[str, Val], node: ast.AST, ctx: Ctx
    ) -> None:
        """The assets a task's ``outlets`` and ``inlets`` name, at the task."""
        line, col = node.lineno, node.col_offset  # type: ignore[attr-defined]
        for role, key in (("outlet", "outlets"), ("inlet", "inlets")):
            value = kwargs.get(key)
            if value is not None:
                found, why = assets_in(value)
                self._asset_records(role, found, why, handle.dag_id, handle.task_id, line, col, ctx)

    def _schedule_assets(
        self, dag_id: str | None, schedule: Val | None, line: int, col: int, ctx: Ctx
    ) -> None:
        """The assets a DAG's ``schedule`` names, at the DAG. A schedule that is not known names
        none, unless it is a list, which only assets are, or its text names an asset."""
        if schedule is None:
            return
        found, why = assets_in(schedule, schedule=True)
        if not found and isinstance(schedule, Unknown):
            text = "".join(self.lines[max(line - 1, 0) : line + 2])
            if len(text) > 3 * MAX_SEGMENT:
                # A long line: around the DAG only, as each DAG on it would search it all (12.3)
                own = self.lines[line - 1] if 0 < line <= len(self.lines) else ""
                text = own[max(col - MAX_SEGMENT, 0) : col + MAX_SEGMENT]
            if re.search(r"\b(asset|dataset)", text, re.I):
                why = [schedule.reason]
        self._asset_records("schedule", found, why, dag_id, None, line, col, ctx)

    def _asset_records(
        self,
        role: str,
        found: list[Named],
        why: list[str],
        dag_id: str | None,
        task_id: str | None,
        line: int,
        col: int,
        ctx: Ctx,
    ) -> None:
        """One record for each asset found, and an unknown for what could not be read. Neither is
        linked to dbt here: the linker matches each to a relation (D-w to D-y). What cannot be
        read is counted, or listed if the DAG is in the graph (``asset``)."""
        if not ctx.emit or not (found or why):
            return
        words = {"outlet": "its outlets", "inlet": "its inlets", "schedule": "its schedule"}[role]
        if dag_id is None or (role != "schedule" and task_id is None) or ctx.dynamic:
            self._unresolved(
                line,
                col,
                f"{words} name assets, but "
                + ("its DAG id" if role == "schedule" else "the task's DAG or id")
                + " is not resolvable",
                ctx,
                dag_id=dag_id,
                task_id=task_id,
                category=UnknownCategory.NOT_LITERAL,
                mentions_dbt=False,
                asset=True,
            )
            return
        for reason in why:
            self._unresolved(
                line,
                col,
                f"{words} hold {reason}",
                ctx,
                dag_id=dag_id,
                task_id=task_id,
                category=UnknownCategory.NOT_LITERAL,
                mentions_dbt=False,
                asset=True,
            )
        location = self._site_loc(*ctx.call_sites[0]) if ctx.call_sites else self._loc(line, col)
        for named in found:
            key = (role, dag_id, task_id, named.kind, named.name, named.uri, line, col)
            key += (ctx.call_sites, ctx.passes)
            if ("asset", key) in self._seen:
                continue
            self._seen.add(("asset", key))
            notes = list(named.notes)
            conf = named.conf
            if ctx.guessed:
                notes.append(ctx.guessed)
                conf = weakest(conf, "heuristic")
            record = {
                "origin": ORIGIN,
                "role": role,
                "dag_id": dag_id,
                "task_id": task_id,
                "kind": named.kind,
                "name": named.name,
                "uri": named.uri,
                "location": location,
                "confidence": conf,
                "notes": notes,
            }
            self.assets.append(record)
            if named.kind == "alias":
                # Listed, and said: what an alias holds is known only when the task runs (LP-4dz6)
                self._unresolved(
                    line,
                    col,
                    f"{words} hold the alias {named.name!r}, whose assets are known only when "
                    "it runs",
                    ctx,
                    dag_id=dag_id,
                    task_id=task_id,
                    category=UnknownCategory.NOT_LITERAL,
                    mentions_dbt=False,
                    asset=True,
                )

    def _asset_function(self, fv: FuncV, ctx: Ctx) -> None:
        """An ``@asset`` function: a DAG with one task, as Airflow makes it (decorators.py, Task
        SDK 1.4.0). ``@asset``'s DAG is its ``dag_id=``, or else the asset's name, which is its
        ``name=`` or else the function's name; its task is the function's name; its outlet is the
        asset, whose URI is ``uri=`` or else its name; and each parameter without a default, but
        ``self``, ``context`` and ``outlet_events``, is an inlet that names an asset by its name.
        ``@asset.multi``'s DAG is its ``dag_id=``, or else the function's name, and its outlets are
        its ``outlets``."""
        st, dkw = fv.node, fv.decorator_kwargs
        given = [v for v in (dkw.get("name"), dkw.get("uri"), dkw.get("dag_id")) if v is not None]
        line = st.decorator_list[0].lineno if st.decorator_list else st.lineno
        col = st.decorator_list[0].col_offset if st.decorator_list else st.col_offset
        outlets: list[Named] = []
        why: list[str] = []
        if fv.kind == "asset":
            name = as_str(dkw["name"]) if "name" in dkw else st.name
            uri = as_str(dkw["uri"]) if "uri" in dkw else name
            default = name
            if name is not None and uri is not None:
                outlets.append(Named("asset", name, uri, *collect_meta(*given), line=line))
        else:
            default = st.name
            outlets, why = assets_in(dkw.get("outlets"))
        dag_id = as_str(dkw["dag_id"]) if "dag_id" in dkw else default
        reason = None if dag_id is not None else "the DAG id of an @asset function is not literal"
        conf = collect_meta(*given)[0]
        info = DagInfo(dag_id, reason, conf, line, col, _owner_of(dkw))
        self._record_dag(info, "@asset.multi" if fv.kind == "asset_multi" else "@asset", ctx)
        if dag_id is None:
            return
        handle = TaskHandle(dag_id, st.name, "asset", line, col, owner=info.owner, dag_info=info)
        self._record_task(handle, "@asset.multi" if fv.kind == "asset_multi" else "@asset", ctx)
        if fv.kind == "asset" and not outlets:
            why.append("an asset whose name or URI is not literal")
        self._asset_records("outlet", outlets, why, dag_id, st.name, line, col, ctx)
        args = st.args
        positional = args.posonlyargs + args.args
        required = positional[: len(positional) - len(args.defaults)]
        required += [a for a, d in zip(args.kwonlyargs, args.kw_defaults, strict=True) if d is None]
        inlets = [Named("ref", a.arg, None, line=line) for a in required if a.arg not in NOT_INLETS]
        self._asset_records("inlet", inlets, [], dag_id, st.name, line, col, ctx)
        self._schedule_assets(dag_id, dkw.get("schedule"), line, col, ctx)

    def _edge(
        self, up: TaskHandle, down: TaskHandle, line: int, col: int, ctx: Ctx, how: str
    ) -> None:
        if not ctx.emit:
            return
        _join(up, down, self.adopted)
        key = (
            "edge",
            up.dag_id or down.dag_id,
            up.task_id,
            down.task_id,
            id(up) if not up.task_id else 0,
            id(down) if not down.task_id else 0,
        )
        if key in self._seen:
            return
        self._seen.add(key)
        dag_id = up.dag_id or down.dag_id
        rec = {
            "edge": "task_depends_on",
            "origin": ORIGIN,
            "dag_id": dag_id,
            "upstream": f"airflow:{dag_id}.{up.task_id}" if up.task_id else None,
            "downstream": f"airflow:{dag_id}.{down.task_id}" if down.task_id else None,
            "how": how,
            # One a manifest's content makes is as sure as it is (LP-244)
            "confidence": (
                "heuristic"
                if ctx.dynamic or self._over_a_manifest(ctx) or up.in_a_pass or down.in_a_pass
                else "declared"
            ),
            "location": self._loc(line, col),
        }
        if ctx.dynamic or not up.task_id or not down.task_id:
            rec["status"] = "unknown"
            rec["reason"] = ctx.dynamic or "task id not resolvable"
        self.dependencies.append(rec)

    # --- dbt links ------------------------------------------------------------------------
    def _base_link(
        self,
        kind: str,
        node: ast.AST,
        ctx: Ctx,
        dag: DagInfo | None,
        task_id: str | None,
        group_id: str | None = None,
    ) -> dict[str, Any]:
        rec: dict[str, Any] = {
            "origin": ORIGIN,
            "kind": kind,
            "confidence": "declared",
            "location": self._loc(node.lineno, node.col_offset),  # type: ignore[attr-defined]
            "dag_id": dag.dag_id if dag else None,
            "task_id": task_id,
            "group_id": group_id,
            "dbt_command": None,
            "project_path": None,
            "manifest": None,
            "select": [],
            "exclude": [],
            "selector": None,
            "resolved_models": None,
            "resolved_nodes": None,
            "status": "unknown",
            "unknown_reasons": [],
            "categories": [],
            "notes": [],
            "owner": dag.owner if dag else None,
        }
        if ctx.call_sites:
            # report the outermost call site (where a user looks); keep where the call was built
            rec["constructed_at"] = self._here(node.lineno, node.col_offset)  # type: ignore[attr-defined]
            rec["location"] = self._site_loc(*ctx.call_sites[0])
            rec["via_call_at"] = [list(cs) for cs in ctx.call_sites]
        if self._foreign is not None:
            rec["notes"].append(
                f"built by {self._foreign.name}() in {self._foreign.rel}, a helper imported from "
                "another workspace file and followed one level"
            )
        if ctx.built_by:
            rec["notes"].append(ctx.built_by)
        if dag is None:
            self._why(rec, UnknownCategory.NOT_LITERAL, "task is not inside a resolvable DAG")
        elif dag.dag_id is None:
            self._why(rec, UnknownCategory.NOT_LITERAL, dag.reason or "dag_id not resolvable")
        else:
            rec["confidence"] = weakest(rec["confidence"], dag.conf)
        if ctx.dynamic:
            self._why(rec, self._dynamic_category(), ctx.dynamic)
        if ctx.branch:
            rec["notes"].append("defined inside a conditional branch")
        if ctx.guessed:
            rec["notes"].append(ctx.guessed)
            rec["confidence"] = weakest(rec["confidence"], "heuristic")
        for loop, _ in ctx.passes:
            if loop in self._pass_notes:  # a loop over what a manifest holds (LP-244)
                rec["notes"].append(self._pass_notes[loop])
                rec["confidence"] = weakest(rec["confidence"], "heuristic")
        return rec

    def _finish(self, rec: dict[str, Any], ctx: Ctx) -> None:
        if not ctx.emit:
            return
        if rec.get("other_project"):
            self.other_project_links += 1
            return
        key = (
            "link",
            rec["location"]["line"],
            rec["location"]["col"],
            rec.get("command_index"),
            ctx.call_sites,
            ctx.passes,
            ctx.guessed,  # a skipped branch's task at the same call is weighed once all is read
        )
        if key in self._seen:
            return
        self._seen.add(key)
        rec["notes"] = list(dict.fromkeys(rec["notes"]))
        rec["unknown_reasons"] = list(dict.fromkeys(rec["unknown_reasons"]))
        rec["in_scope"] = (
            (rec.get("dbt_command") in BUILDING_COMMANDS)
            or rec["kind"].startswith("cosmos_dag")
            or rec["kind"] == "cosmos_task_group"
        )
        if rec["resolved_models"] is not None and not rec["unknown_reasons"]:
            rec["status"] = "resolved"
        else:
            rec["status"] = "unknown"
            if rec["resolved_models"] is None and not rec["unknown_reasons"]:
                self._why(rec, UnknownCategory.NOT_LITERAL, "model set not resolvable")
            # never hand out a model set for an unknown link; keep it only as a diagnostic
            if rec["resolved_models"] is not None:
                rec["partial_models"] = rec["resolved_models"]
            rec["resolved_models"] = None
            rec["resolved_nodes"] = None
        self.links.append(rec)
        before = len(self.unresolved)
        if rec["status"] == "unknown":
            rec["category"] = most_specific(rec["categories"])
            self._unresolved(
                rec["location"]["line"],
                rec["location"]["col"],
                "; ".join(rec["unknown_reasons"]),
                ctx,
                dag_id=rec["dag_id"],
                task_id=rec.get("task_id") or rec.get("group_id"),
                category=UnknownCategory(rec["category"]),
                at_site=True,
                mentions_dbt=True,
            )
        if ctx.guessed:
            self._guessed[id(rec)] = self.unresolved[-1] if len(self.unresolved) > before else None

    def _resolve_project(
        self,
        rec: dict[str, Any],
        raw: Val | None,
        base_dir: str | None,
        ctx: Ctx,
        label: str = "project_dir",
        container: Container | None = None,
    ) -> str | None:
        """Turn a project path value into a workspace dbt project directory, as
        ``find_project`` does with the string the value is (``container`` is explained there)."""
        if raw is None:
            return find_project(rec, None, base_dir, self.index, label, container)
        s = as_str(raw)
        if s is None and isinstance(raw, EnvPath) and env_tail(raw.text) is not None:
            s = raw.text
            rec["notes"].append(
                f"{label} is built on {_built_on(raw.names)}: the project is matched by the path "
                "after the variable"
            )
            raw = Const(s, conf="heuristic")
        if s is None:
            self._why(
                rec,
                UnknownCategory.NOT_LITERAL,
                f"{label} not resolvable" + (f": {raw.reason}" if isinstance(raw, Unknown) else ""),
            )
            return None
        rec["confidence"] = weakest(rec["confidence"], raw.conf)
        rec["notes"].extend(raw.notes)
        return find_project(rec, s, base_dir, self.index, label, container)

    def _link_from_invocation(
        self,
        kind: str,
        handle: TaskHandle,
        inv: DbtInvocation,
        idx: int,
        total: int,
        node: ast.AST,
        ctx: Ctx,
        base_conf: str,
        base_notes: tuple[str, ...],
        tid_v: Val | None,
        env: Val | None = None,
        mapped: bool = False,
        task_cwd: Val | None = None,
        container: Container | None = None,
        earlier: bool = False,
    ) -> None:
        if inv.remote and container is None:
            container = Container()  # `docker run ... dbt run`: its paths are the container's
        rec = self._base_link(kind, node, ctx, _dag_of(handle, ctx), handle.task_id)
        rec["owner"] = handle.owner or rec["owner"]
        if handle.task_id is None:
            self._why(
                rec,
                UnknownCategory.NOT_LITERAL,
                "task_id not resolvable"
                + (f": {tid_v.reason}" if isinstance(tid_v, Unknown) else ""),
            )
        if total > 1:
            rec["command_index"] = idx
        rec["confidence"] = weakest(rec["confidence"], base_conf)
        if inv.set_aside("the task runs"):
            # A templated --target or --profiles-dir: the manifest's nodes, whatever its value
            # (LP-n97b)
            rec["confidence"] = weakest(rec["confidence"], "heuristic")
        rec["notes"].extend(base_notes)
        rec["notes"].extend(inv.notes)
        if isinstance(env, DictV):
            # A variable the command read from the task's environment is as sure as its value
            for name in inv.environment_read:
                value = env.items.get(name)
                if value is not None:
                    rec["confidence"] = weakest(rec["confidence"], value.conf)
                    rec["notes"].extend(n for n in value.notes if n not in rec["notes"])
        rec["dbt_command"] = inv.command
        rec["select"], rec["exclude"], rec["selector"] = inv.select, inv.exclude, inv.selector
        rec["target"] = inv.target
        rec["command_text"] = inv.raw[:500]
        if mapped:
            rec["notes"].append(
                "dynamic task mapping over a literal list: union of all mapped values"
            )
        if not inv.remote:
            _tests_from(inv, {"env": env})
        for category, reason in inv.unknowns():
            self._why(rec, category, reason)
        project_raw: Val | None = Const(inv.project_dir) if inv.project_dir else None
        if project_raw is None and isinstance(env, DictV) and "DBT_PROJECT_DIR" in env.items:
            project_raw = env.items["DBT_PROJECT_DIR"]
            rec["notes"].append("project dir from env DBT_PROJECT_DIR")
        if inv.remote:
            rec["notes"].append(
                "dbt runs in another container or machine; its working directory is not known"
            )
        base_dir = inv.cwd
        if task_cwd is not None and not inv.remote:
            cwd_s = as_str(task_cwd)
            if cwd_s is None and isinstance(task_cwd, EnvPath) and env_tail(task_cwd.text):
                cwd_s = task_cwd.text  # matched by the path after the variable (LP-0o1)
            if cwd_s is None:
                self._why(
                    rec,
                    UnknownCategory.NOT_LITERAL,
                    "the task's working directory is not resolvable",
                )
            else:
                rec["confidence"] = weakest(rec["confidence"], task_cwd.conf)
                rec["notes"].extend(task_cwd.notes)
                if base_dir is None:
                    base_dir = cwd_s
                elif not is_absolute(base_dir):
                    base_dir = posixpath.normpath(posixpath.join(cwd_s, base_dir))
        proj = self._resolve_project(rec, project_raw, base_dir, ctx, container=container)
        if proj:
            rec["project_path"] = self.index.relative(proj)
            if self.index.is_other_project(proj):
                rec["other_project"] = True
            elif "dbt_command" not in inv.unknown_fields:
                select_nodes(
                    rec,
                    self.index.manifest_for(proj),
                    inv.command,
                    inv.select,
                    inv.exclude,
                    inv.selector,
                    self.index,
                    earlier=earlier,
                    indirect=inv.indirect_selection,
                    resource_types=inv.resource_types,
                    exclude_resource_types=inv.exclude_resource_types,
                )
        self._finish(rec, ctx)

    def _in_shell(
        self, text: str, env: dict[str, str], unread: Iterable[str]
    ) -> tuple[list[DbtInvocation], str | None, str]:
        """``find_dbt_in_shell``, and what the shell runs of ``text`` (LP-eh19), worked out once
        for each command of the file: a helper that gives a long command to a thousand tasks has
        it parsed once (LP-d5w). A text not parsed before costs the file's steps by its length,
        so a file of many long commands stops at its budget, as other work does. Each task gets
        its own copy of the invocations, which it changes."""
        key = ("shell", text, tuple(sorted(env.items())), tuple(sorted(unread)))
        if key not in self._commands:
            self._charge(len(text) // SHELL_CHARACTERS_PER_STEP)
            invs, err = find_dbt_in_shell(text, env=env, unread=unread)
            self._commands[key] = (invs, err, executed(text).strip())
        invs, err, run = self._commands[key]
        return copy.deepcopy(invs), err, run

    def _in_argv(
        self, parts: list[str], env: dict[str, str], unread: Iterable[str]
    ) -> list[DbtInvocation]:
        """``find_dbt_in_argv``, worked out once for each command of the file, as ``_in_shell``
        does for a shell command."""
        key = ("argv", tuple(parts), tuple(sorted(env.items())), tuple(sorted(unread)))
        if key not in self._commands:
            self._charge(sum(len(part) for part in parts) // SHELL_CHARACTERS_PER_STEP)
            self._commands[key] = find_dbt_in_argv(parts, env=env, unread=unread)
        return copy.deepcopy(self._commands[key])

    def _shell_task(
        self,
        kind: str,
        handle: TaskHandle,
        cmd: Val | None,
        node: ast.AST,
        ctx: Ctx,
        kwargs: dict[str, Val],
        tid_v: Val | None,
        mapped: set[str] | None = None,
        container: Container | None = None,
    ) -> None:
        if not ctx.emit:
            return
        if cmd is None and kind == "docker":  # what it runs is in the image
            self._no_dbt_command(handle, node, ctx, self._segment(node))
        commands: list[Val] = []
        if isinstance(cmd, ListV) and mapped and ("bash_command" in mapped or "command" in mapped):
            commands = list(cmd.items)
        elif cmd is not None:
            commands = [cmd]
        for c in commands:
            text = as_str(c)
            env_src = (
                c
                if text is None and isinstance(c, EnvPath) and not runs_a_variable(c.text)
                else None
            )
            if env_src is not None:
                # Parsed as a shell would see it: ${NAME} is unknown in a selector, and a path
                # after it can still name the project (LP-0o1)
                text = env_src.text
                c = Const(text, notes=(f"the command is built on {_built_on(c.names, True)}",))
            if text is None:
                reason = "shell command not statically resolvable" + (
                    f": {c.reason}" if isinstance(c, Unknown) else ""
                )
                self._unresolved(
                    node.lineno,
                    node.col_offset,
                    reason,
                    ctx,
                    dag_id=handle.dag_id,
                    task_id=handle.task_id,  # type: ignore[attr-defined]
                    category=UnknownCategory.NOT_LITERAL,
                    mentions_dbt="dbt" in self._segment(node).lower(),
                )
                continue
            shell_env = _shell_env(kwargs.get("env") or kwargs.get("environment"))
            # ${NAME} for a variable the DAG file reads when it is parsed: not the shell's own
            unread = env_src.names if env_src is not None else ()
            invs, err, run = self._in_shell(text, shell_env, unread)
            entrypoint: tuple[str, ...] = ()
            if not invs and kind == "docker" and _starts_with_a_dbt_command(run):
                # A dbt image runs its entrypoint, dbt, with the command (LP-245)
                invs, err, _ = self._in_shell(f"dbt {text}", shell_env, unread)
                entrypoint = (DOCKER_ENTRYPOINT_NOTE,) if invs else ()
            _explain_env(invs, env_src)
            if env_src is not None and not invs:
                # No dbt in what is known, and the variable may hold it: as unknown as before
                self._unresolved(
                    node.lineno,
                    node.col_offset,
                    f"shell command not statically resolvable: {env_src.reason}",
                    ctx,
                    dag_id=handle.dag_id,
                    task_id=handle.task_id,  # type: ignore[attr-defined]
                    category=UnknownCategory.NOT_LITERAL,
                    mentions_dbt="dbt" in self._segment(node).lower(),
                )
                continue
            if err:
                self._unresolved(
                    node.lineno,
                    node.col_offset,
                    err,
                    ctx,
                    dag_id=handle.dag_id,
                    task_id=handle.task_id,  # type: ignore[attr-defined]
                    category=UnknownCategory.NOT_LITERAL,
                    mentions_dbt=True,
                )
            if not invs:
                if re.search(r"\.(sh|bash)(\s|$)", run) and not run.startswith("echo"):
                    self._unresolved(
                        node.lineno,
                        node.col_offset,
                        f"shell command runs a script; its contents are not analysed: {run[:120]}",  # type: ignore[attr-defined]
                        ctx,
                        dag_id=handle.dag_id,
                        task_id=handle.task_id,
                        category=UnknownCategory.SHELL_SCRIPT,
                        mentions_dbt="dbt" in (run + self._segment(node)).lower(),
                    )
                elif run and not run.startswith("echo"):
                    # A container runs its image's entrypoint, which may be dbt (`run --target
                    # dev`): the whole call says whether it is about dbt, as for an argv
                    self._no_dbt_command(
                        handle,
                        node,
                        ctx,
                        f"{self._segment(node)} {run}" if kind == "docker" else run,
                    )
                continue
            earlier = False  # whether a command before this one runs nodes
            for i, inv in enumerate(invs):
                self._link_from_invocation(
                    kind,
                    handle,
                    inv,
                    i,
                    len(invs),
                    node,
                    ctx,
                    weakest(c.conf, "heuristic" if entrypoint else "declared"),
                    c.notes + entrypoint,
                    tid_v,
                    env=kwargs.get("env") or kwargs.get("environment"),
                    mapped=bool(mapped),
                    task_cwd=kwargs.get("cwd") or kwargs.get("working_dir"),
                    container=container,
                    earlier=earlier,
                )
                earlier = earlier or inv.command in RESOURCE_TYPES_FOR_COMMAND

    def _argv_task(
        self,
        kind: str,
        handle: TaskHandle,
        node: ast.AST,
        ctx: Ctx,
        kwargs: dict[str, Val],
        tid_v: Val | None,
        container: Container | None = None,
    ) -> None:
        if not ctx.emit:
            return
        cmds = kwargs.get("cmds")
        arguments = kwargs.get("arguments")
        parts: list[str] = []
        conf_vals = []
        for v in (cmds, arguments):
            if v is None:
                continue
            lst = _argv_texts(v)
            if lst is None:
                self._unresolved(
                    node.lineno,
                    node.col_offset,
                    "container command/arguments not statically resolvable",  # type: ignore[attr-defined]
                    ctx,
                    dag_id=handle.dag_id,
                    task_id=handle.task_id,
                    category=UnknownCategory.NOT_LITERAL,
                    mentions_dbt="dbt" in self._segment(node).lower(),
                )
                return
            parts.extend(lst)
            conf_vals.append(v)
        if not parts:  # what it runs is in the image
            self._no_dbt_command(handle, node, ctx, self._segment(node))
            return
        if cmds is None:
            parts_note = ("no cmds: assumed the image entrypoint is dbt-compatible with arguments",)
        else:
            parts_note = ()
        placeholders = [
            name
            for v in (cmds, arguments)
            for item in (v.items if isinstance(v, ListV) else [v])
            if isinstance(item, EnvPath)
            for name in item.names
        ]
        invs = self._in_argv(parts, _shell_env(kwargs.get("env_vars")), placeholders)
        if not invs and cmds is None and parts and parts[0] in BUILDING_COMMANDS:
            invs = [parse_dbt_argv(parts)]
            parts_note = (
                "no cmds and arguments start with a dbt sub-command: "
                "assumed the image entrypoint is dbt",
            )
        elif not invs and kind == "docker" and parts and parts[0] in BUILDING_COMMANDS:
            # A DockerOperator's command is the image's CMD, given to its entrypoint (LP-245)
            invs = [parse_dbt_argv(parts)]
            parts_note = (DOCKER_ENTRYPOINT_NOTE,)
        if not invs:
            self._no_dbt_command(handle, node, ctx, self._segment(node) + " ".join(parts))
        _explain_env(
            invs,
            *(
                item
                for v in (cmds, arguments)
                for item in (v.items if isinstance(v, ListV) else [v])
            ),
        )
        conf, notes = collect_meta(*conf_vals)
        for i, inv in enumerate(invs):
            self._link_from_invocation(
                kind,
                handle,
                inv,
                i,
                len(invs),
                node,
                ctx,
                weakest(conf, "heuristic" if parts_note else "declared"),
                notes + parts_note,
                tid_v,
                env=kwargs.get("env_vars"),
                container=container,
            )

    def _sql_task(
        self, fname: str, handle: TaskHandle, node: ast.Call, kwargs: dict[str, Val], ctx: Ctx
    ) -> None:
        """Keep the literal SQL of a SQL operator; ``_read_sql`` parses it once the file is read."""
        if not ctx.emit:
            return
        last = fname.rsplit(".", 1)[-1]
        rec: dict[str, Any] = {
            "origin": ORIGIN,
            "kind": "sql",
            "operator": last,
            "dag_id": handle.dag_id,
            "task_id": handle.task_id,
            "owner": handle.owner,
            "location": self._loc(node.lineno, node.col_offset),
            "confidence": "inferred",
            "statements": [],
            "reads": [],
            "writes": [],
            "status": "unknown",
            "notes": [],
        }
        value = kwargs.get("table") if last in SQL_TABLE_OPS else self._sql_argument(kwargs)
        if value is None:
            return
        rec["confidence"] = weakest(rec["confidence"], value.conf)
        rec["notes"].extend(collect_meta(value)[1])
        if ctx.dynamic or handle.dag_id is None or handle.task_id is None:
            why = ctx.dynamic or "the task's DAG or id is not resolvable"
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"a SQL task: {why}",
                ctx,
                dag_id=handle.dag_id,
                task_id=handle.task_id,
                category=UnknownCategory.SQL,
                mentions_dbt=False,
            )
            return
        if last in SQL_TABLE_OPS:
            name = as_str(value)
            if name is None or "{{" in name:
                self._unresolved(
                    node.lineno,
                    node.col_offset,
                    "the table a SQL check reads is only known at run time",
                    ctx,
                    dag_id=handle.dag_id,
                    task_id=handle.task_id,
                    category=UnknownCategory.SQL,
                    mentions_dbt=False,
                )
                return
            rec["statements"] = [f"SELECT * FROM {name}"]
            self.sql.append(rec)
            return
        items = as_str_list(value)
        if items is None:
            reason = "its SQL is not literal" + (
                f": {value.reason}" if isinstance(value, Unknown) else ""
            )
            self._unresolved(
                node.lineno,
                node.col_offset,
                reason,
                ctx,
                dag_id=handle.dag_id,
                task_id=handle.task_id,
                category=UnknownCategory.SQL,
                mentions_dbt=False,
            )
            return
        statements = []
        for item in items:
            text = self._sql_text(item, node, ctx, handle)
            if text is None:
                return
            statements.append(text)
        rec["statements"] = statements
        self.sql.append(rec)

    @staticmethod
    def _sql_argument(kwargs: dict[str, Val]) -> Val | None:
        for key in SQL_ARGUMENTS:
            if key in kwargs:
                return kwargs[key]
        configuration = kwargs.get("configuration")  # BigQueryInsertJobOperator
        query = configuration.items.get("query") if isinstance(configuration, DictV) else None
        return query.items.get("query") if isinstance(query, DictV) else None

    def _sql_text(self, item: str, node: ast.Call, ctx: Ctx, handle: TaskHandle) -> str | None:
        """A statement, or the file a ``.sql`` value names, which Airflow reads as a template."""
        if len(item) > MAX_SQL_BYTES:
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"its SQL is over {MAX_SQL_BYTES} characters",
                ctx,
                dag_id=handle.dag_id,
                task_id=handle.task_id,
                category=UnknownCategory.SQL,
                mentions_dbt=False,
            )
            return None
        if not item.strip().lower().endswith(".sql"):
            return item
        # Airflow finds a template next to the DAG file, wherever the operator was built
        path = os.path.join(os.path.dirname(self.home), item.strip())
        budget = self.loader.budget
        if not budget.allows():
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"its SQL file {item.strip()} was not read: the scan read over "
                f"{budget.megabytes} MB before it",
                ctx,
                dag_id=handle.dag_id,
                task_id=handle.task_id,
                category=UnknownCategory.LIMIT,
                mentions_dbt=False,
            )
            return None
        data = read_capped(path, MAX_SQL_BYTES, self.index.workspace)
        if data is not None:
            budget.spend(len(data))
        if data is None:
            self._unresolved(
                node.lineno,
                node.col_offset,
                f"its SQL file {item.strip()} is not next to the DAG file",
                ctx,
                dag_id=handle.dag_id,
                task_id=handle.task_id,
                category=UnknownCategory.SQL,
                mentions_dbt=False,
            )
            return None
        return data.decode("utf-8", "replace")

    def _cosmos_operator(
        self,
        fname: str,
        handle: TaskHandle,
        node: ast.AST,
        kwargs: dict[str, Val],
        ctx: Ctx,
        dag: DagInfo | None,
        tid_v: Val | None,
        mapped: set[str],
    ) -> None:
        if not ctx.emit:
            return
        m = cz.COSMOS_OPERATOR_RE.match(fname.rsplit(".", 1)[-1])
        command = cz.OPERATOR_COMMANDS[m.group("cmd")] if m else None
        rec = self._base_link("cosmos_operator", node, ctx, dag, handle.task_id)
        rec["owner"] = handle.owner or rec["owner"]
        if handle.task_id is None:
            self._why(
                rec,
                UnknownCategory.NOT_LITERAL,
                "task_id not resolvable"
                + (f": {tid_v.reason}" if isinstance(tid_v, Unknown) else ""),
            )
        rec["dbt_command"] = command
        rec["operator"] = fname.rsplit(".", 1)[-1]
        select: list[str] = []
        exclude: list[str] = []
        selector: str | None = None
        for key in ("select", "models"):
            v = kwargs.get(key)
            if v is None:
                continue
            lst = as_str_list(v)
            if lst is None:
                self._why(
                    rec,
                    UnknownCategory.NOT_LITERAL,
                    f"{key}= is not literal" + (f": {v.reason}" if isinstance(v, Unknown) else ""),
                )
            else:
                select.extend(x for s in lst for x in s.split())
                rec["confidence"] = weakest(rec["confidence"], v.conf)
        ev = kwargs.get("exclude")
        if ev is not None:
            lst = as_str_list(ev)
            if lst is None:
                self._why(rec, UnknownCategory.NOT_LITERAL, "exclude= is not literal")
            else:
                exclude.extend(x for s in lst for x in s.split())
        sv = kwargs.get("selector")
        if sv is not None:
            selector = as_str(sv)
            if selector is None:
                self._why(rec, UnknownCategory.NOT_LITERAL, "selector= is not literal")
        args = [command.split()[0] if command else "run"]
        flags = kwargs.get("dbt_cmd_flags")
        if flags is not None:
            fl = as_str_list(flags)
            if fl is None:
                self._why(rec, UnknownCategory.NOT_LITERAL, "dbt_cmd_flags is not literal")
            else:
                args += fl
        inv = parse_dbt_argv(args)
        select.extend(inv.select)
        exclude.extend(inv.exclude)
        selector = selector or inv.selector
        _tests_from(inv, kwargs)
        for category, reason in inv.unknowns():
            self._why(rec, category, reason)
        if any("{{" in s for s in select + exclude):
            self._why(rec, UnknownCategory.JINJA, "Jinja template in select/exclude")
        if "render_config" in kwargs:
            # A DbtDag's or a DbtTaskGroup's: what it selects is not what the operator runs (LP-247)
            self._why(
                rec,
                UnknownCategory.UNSUPPORTED_SELECTOR,
                f"render_config= is an argument of DbtDag and DbtTaskGroup, not of "
                f"{rec['operator']}, which takes select= itself: Cosmos drops it, or fails to "
                "load the DAG, so what it selects is not used",
            )
        if mapped & {"select", "models", "exclude"}:
            rec["notes"].append(
                "dynamic task mapping over a literal list: union of all mapped values"
            )
        rec["select"], rec["exclude"], rec["selector"] = select, exclude, selector
        proj = self._resolve_project(rec, kwargs.get("project_dir"), None, ctx)
        if proj:
            rec["project_path"] = self.index.relative(proj)
            if self.index.is_other_project(proj):
                rec["other_project"] = True
            else:
                select_nodes(
                    rec,
                    self.index.manifest_for(proj),
                    command,
                    select,
                    exclude,
                    selector,
                    self.index,
                    indirect=inv.indirect_selection,
                    resource_types=inv.resource_types,
                    exclude_resource_types=inv.exclude_resource_types,
                )
        self._finish(rec, ctx)

    def _airflow_dbt_operator(
        self,
        fname: str,
        handle: TaskHandle,
        node: ast.AST,
        kwargs: dict[str, Val],
        ctx: Ctx,
        tid_v: Val | None,
    ) -> None:
        if not ctx.emit:
            return
        last = fname.rsplit(".", 1)[-1]
        m = re.match(
            r"^Dbt(Run|Test|Build|Seed|Snapshot|Deps|Compile|Ls|Docs\w*|Source\w*|Clean|Debug|Parse)\w*Operator$",
            last,
        )
        command = m.group(1).lower() if m else None
        args: list[str] = [command or "run"]
        for key, flag in (
            ("select", "--select"),
            ("models", "--select"),
            ("exclude", "--exclude"),
            ("selector", "--selector"),
        ):
            v = kwargs.get(key)
            if v is None:
                continue
            lst = as_str_list(v)
            if lst is None:
                args += [flag, "{{ unresolved }}"]
            else:
                args += [flag, *lst]
        inv = parse_dbt_argv(args)
        _tests_from(inv, kwargs)
        inv.command = command
        pd = kwargs.get("dir") or kwargs.get("project_dir")
        if pd is not None and as_str(pd) is not None:
            inv.project_dir = as_str(pd)
        elif isinstance(pd, EnvPath) and env_tail(pd.text) is not None:
            inv.project_dir = pd.text  # matched by the path after the variable (LP-0o1)
        self._link_from_invocation(
            "airflow_dbt_operator", handle, inv, 0, 1, node, ctx, "declared", (), tid_v
        )

    def _cosmos(self, kind: str, call: CallV, node: ast.Call, ctx: Ctx, dag: DagInfo | None) -> Val:
        spec = cz.parse_cosmos("dag" if kind == "cosmos_dag" else "task_group", call)
        dag_v: Val = DagV(None)
        if kind == "cosmos_dag":
            dag_id = as_str(spec.dag_id)
            reason = None if dag_id else "DbtDag dag_id is not resolvable"
            dag_v = DagV(
                dag_id,
                reason,
                conf=spec.dag_id.conf if spec.dag_id is not None and dag_id else "declared",
                owner=_owner_of(call.kwargs),
            )
            info = _dag_info(dag_v, node)  # type: ignore[arg-type]
            self._record_dag(info, "DbtDag()", ctx)
            if dag_id is not None:
                schedule = call.kwargs.get("schedule")
                self._schedule_assets(dag_id, schedule, node.lineno, node.col_offset, ctx)
            dag = info
            group_id = None
            prefix = ""
            ret: Val = dag_v
        else:
            group_id = as_str(spec.group_id)
            prefix = ctx.prefix + (f"{group_id}." if group_id else "")
            handle = TaskHandle(
                dag.dag_id if dag else None,
                (ctx.prefix + group_id) if group_id else None,
                "cosmos_task_group",
                node.lineno,
                node.col_offset,
                owner=_owner_of(call.kwargs) or (dag.owner if dag else None),
                dag_info=dag,
            )
            self._record_task(handle, "DbtTaskGroup", ctx)
            ret = TaskV(handle)
        if not ctx.emit:
            return ret
        rec = self._base_link(
            kind, node, ctx, dag, None, (ctx.prefix + group_id) if group_id else None
        )
        rec["dbt_command"] = "cosmos_render"
        rec["task_id_pattern"] = cz.pattern_for(spec, prefix)
        rec["cosmos"] = {
            "test_behavior": spec.test_behavior,
            "load_method": spec.load_method or "automatic",
            "execution_mode": spec.execution_mode,
            "source_rendering_behavior": spec.source_rendering,
            "seed_rendering_behavior": spec.seed_rendering,
            "group_nodes_by_folder": spec.group_nodes_by_folder,
            "project_path_from": spec.render_project_source,
        }
        rec["notes"].extend(spec.notes)
        if kind == "cosmos_task_group":
            rec["owner"] = ret.handle.owner  # type: ignore[attr-defined]
        for reason in spec.unknown:
            self._why(rec, UnknownCategory.NOT_LITERAL, reason)
        if kind == "cosmos_task_group" and group_id is None:
            self._why(rec, UnknownCategory.NOT_LITERAL, "DbtTaskGroup group_id not resolvable")
        if call.has_star:
            self._why(rec, UnknownCategory.NOT_LITERAL, "DbtDag/DbtTaskGroup called with **kwargs")
        if spec.group_id is not None and spec.group_id.notes:
            rec["notes"].extend(spec.group_id.notes)
        sel = as_str_list(spec.select)
        exc = as_str_list(spec.exclude)
        selector = as_str(spec.selector) if spec.selector is not None else None
        if sel is None:
            self._why(
                rec,
                UnknownCategory.NOT_LITERAL,
                "RenderConfig.select is not literal"
                + (f": {spec.select.reason}" if isinstance(spec.select, Unknown) else ""),
            )
        if exc is None:
            self._why(rec, UnknownCategory.NOT_LITERAL, "RenderConfig.exclude is not literal")
        if spec.selector is not None and selector is None:
            self._why(rec, UnknownCategory.NOT_LITERAL, "RenderConfig.selector is not literal")
        rec["select"], rec["exclude"], rec["selector"] = sel or [], exc or [], selector
        for v in (spec.select, spec.exclude, spec.selector):
            if v is not None and not isinstance(v, Unknown):
                rec["confidence"] = weakest(rec["confidence"], v.conf)
                rec["notes"].extend(collect_meta(v)[1])
        if any("{{" in s for s in (sel or []) + (exc or [])):
            self._why(rec, UnknownCategory.JINJA, "Jinja template in RenderConfig select/exclude")
        manifest, project_dir = self._cosmos_manifest(rec, spec, ctx)
        if manifest is not None and sel is not None and exc is not None:
            ids = self._cosmos_select(rec, manifest, spec, sel, exc, selector)
            if ids is not None:
                rec["resolved_nodes"] = ids
                rec["resolved_models"] = [
                    i for i in ids if manifest.nodes[i].resource_type == "model"
                ]
                excluded_tests: set[str] = set()
                if exc:
                    es = run_select(manifest, exc, None, None, resource_types=("test",))
                    excluded_tests = es.ids or set()
                pname = as_str(spec.project_name) or (
                    manifest.project_name or os.path.basename(project_dir or "") or "project"
                )
                rec["cosmos"]["versions"] = cz.SUPPORTED_COSMOS
                rows, extra, why = cz.expand_tasks(
                    manifest, ids, spec, prefix, excluded_tests, pname
                )
                if spec.group_nodes_by_folder:
                    rec["notes"].append(
                        "group_nodes_by_folder: task ids assume Cosmos' default "
                        "non-hierarchical naming "
                        "(same-named folders collapse, order-dependent); "
                        "enable_hierarchical_naming_for_group_nodes_by_folder changes them"
                    )
                if why:
                    rec["notes"].append(why)
                    rec["tasks"] = None
                else:
                    rec["tasks"] = rows
                    rec["extra_tasks"] = extra
        self._finish(rec, ctx)
        return ret

    def _cosmos_manifest(
        self, rec: dict[str, Any], spec: cz.CosmosSpec, ctx: Ctx
    ) -> tuple[Manifest | None, str | None]:
        """Which nodes Cosmos renders from: dbt ls file, declared manifest, or the project's own."""
        project_dir = None
        if spec.render_project is not None:
            project_dir = self._resolve_project(
                rec, spec.render_project, None, ctx, label=spec.render_project_source or "project"
            )
        if project_dir:
            rec["project_path"] = self.index.relative(project_dir)
            if self.index.is_other_project(project_dir):
                rec["other_project"] = True
                return None, project_dir
        lm = spec.load_method or "automatic"
        if lm == "dbt_ls_file":
            p = as_str(spec.dbt_ls_path)
            if p is None:
                self._why(
                    rec,
                    UnknownCategory.NOT_LITERAL,
                    "LoadMode.DBT_LS_FILE with a non-literal dbt_ls_path",
                )
                return None, project_dir
            real = regular_file_inside(p, self.index.workspace)
            if real is None:
                self._why(
                    rec, UnknownCategory.NO_PROJECT, f"dbt ls file {p} not found in the workspace"
                )
                return None, project_dir
            try:
                rows = load_dbt_ls_file(real, self.index.workspace)
                nodes = {r["unique_id"]: r for r in rows}
                m = manifest_from_dict({"metadata": {"project_name": None}, "nodes": nodes}, real)
            except (OSError, ManifestError) as exc:
                self._why(rec, UnknownCategory.NO_PROJECT, f"dbt ls file unreadable: {exc}")
                return None, project_dir
            rec["manifest"] = {"kind": "dbt_ls_file", "path": self.index.relative(real)}
            rec["notes"].append(
                "LoadMode.DBT_LS_FILE: Cosmos renders exactly the nodes listed in the dbt ls file"
            )
            rec["confidence"] = weakest(rec["confidence"], "inferred")
            rec["_ls_file"] = True
            return m, project_dir
        if spec.manifest_path is not None and lm in ("automatic", "dbt_manifest"):
            mp = as_str(spec.manifest_path)
            from_env = (
                mp is None
                and isinstance(spec.manifest_path, EnvPath)
                and env_tail(spec.manifest_path.text) is not None
            )
            if from_env:
                # ${AIRFLOW_HOME}/dags/dbt/x/target/manifest.json: only the owning project can be
                # matched, by the path after the variable (LP-0o1)
                mp = spec.manifest_path.text  # type: ignore[union-attr]
            if mp is None:
                self._why(
                    rec, UnknownCategory.NOT_LITERAL, "ProjectConfig.manifest_path is not literal"
                )
                return None, project_dir
            rec["confidence"] = weakest(rec["confidence"], spec.manifest_path.conf)
            rec["notes"].extend(spec.manifest_path.notes)
            if re.match(r"^[a-z][a-z0-9+.-]*://", mp):
                self._why(
                    rec,
                    UnknownCategory.REMOTE_MANIFEST,
                    f"manifest is remote ({mp}); not readable offline",
                )
                if not project_dir and spec.execution_project is not None:
                    pd = self._resolve_project(
                        rec,
                        spec.execution_project,
                        None,
                        ctx,
                        label="ExecutionConfig.dbt_project_path",
                    )
                    if pd:
                        rec["project_path"] = self.index.relative(pd)
                return None, project_dir
            declared = None if from_env else regular_file_inside(mp, self.index.workspace)
            choice = self.index.load_declared(declared) if declared else None
            if choice is None or choice.manifest is None:
                # remap a container path to the workspace project that owns it
                parent = posixpath.dirname(mp)
                pdir = (
                    posixpath.dirname(parent) if posixpath.basename(parent) == "target" else parent
                )
                pm = self.index.match(pdir)
                remapped = (
                    regular_file_inside(
                        os.path.join(pm.path, posixpath.basename(parent), posixpath.basename(mp)),
                        self.index.workspace,
                    )
                    if pm.path
                    else None
                )
                if remapped:
                    choice = self.index.load_declared(remapped)
                    rec["notes"].append(f"manifest path {mp!r} remapped: {pm.note}")
                    rec["confidence"] = weakest(rec["confidence"], "heuristic")
                    if not project_dir:
                        project_dir = pm.path
                        rec["project_path"] = self.index.relative(pm.path)  # type: ignore[arg-type]
                else:
                    self._why(
                        rec,
                        UnknownCategory.NO_PROJECT,
                        f"declared manifest {mp} not found in the workspace",
                    )
                    return None, project_dir
            if not project_dir:
                parent = os.path.dirname(choice.manifest.path or "")  # type: ignore[union-attr]
                project_dir = (
                    os.path.dirname(parent) if os.path.basename(parent) == "target" else parent
                )
                rec["project_path"] = self.index.relative(project_dir)
            if self.index.is_other_project(project_dir):
                rec["other_project"] = True
                return None, project_dir
            rec["manifest"] = {
                "kind": "dag_declared",
                "path": self.index.relative(choice.manifest.path),  # type: ignore[union-attr,arg-type]
                **choice.manifest.artifact_version(),
            }  # type: ignore[union-attr]
            return choice.manifest, project_dir
        if project_dir is None:
            if not rec["unknown_reasons"]:
                self._why(
                    rec,
                    UnknownCategory.NO_PROJECT,
                    "no dbt project path or manifest path found in the Cosmos config",
                )
            return None, None
        choice = self.index.manifest_for(project_dir)
        if choice.manifest is None:
            self._why(rec, UnknownCategory.NO_PROJECT, choice.reason or "no manifest")
            return None, project_dir
        if choice.kind == "stand_in" and not choice.manifest.of_type("model"):
            self._why(
                rec,
                UnknownCategory.GENERATED_PROJECT,
                "dbt project has no model files in the workspace (generated at build time?)",
            )
        rec["manifest"] = {
            "kind": choice.kind,
            "path": self.index.relative(choice.manifest.path) if choice.manifest.path else None,
            **choice.manifest.artifact_version(),
        }
        rec["notes"].extend(choice.notes)
        rec["confidence"] = weakest(rec["confidence"], choice.conf)
        if lm == "automatic":
            rec["notes"].append(
                "LoadMode.AUTOMATIC without manifest_path: Cosmos runs dbt ls at parse time; "
                "resolved over the project's manifest instead"
            )
        return choice.manifest, project_dir

    def _cosmos_select(
        self,
        rec: dict[str, Any],
        m: Manifest,
        spec: cz.CosmosSpec,
        sel: list[str],
        exc: list[str],
        selector: str | None,
    ) -> list[str] | None:
        types = ["model", "snapshot"] + ([] if spec.seed_rendering == "none" else ["seed"])
        if rec.pop("_ls_file", False):
            ids = sorted(uid for uid, n in m.nodes.items() if n.resource_type in types)
            return ids
        # Without a manifest of its own, Cosmos asks dbt ls, which uses the project's default
        # selector when nothing is selected. From a manifest, and with its own parser, it takes
        # every node (LP-66uw)
        asks_dbt = rec["manifest"]["kind"] != "dag_declared" and (
            spec.load_method in (None, "automatic", "dbt_ls", "dbt_ls_cache")
        )
        s = run_select(
            m,
            sel or None,
            exc or None,
            selector,
            resource_types=types,
            by=DBT if asks_dbt else COSMOS,
        )
        if s.unknown:
            self._why(rec, UnknownCategory.UNSUPPORTED_SELECTOR, s.why)
            return None
        rec["notes"].extend(s.notes)
        if s.default:
            rec["default_selector"] = s.default
        externals = [n.unique_id for n in m.nodes.values() if n.external]
        if externals:
            rec["notes"].append(
                f"{len(externals)} external (e.g. dbt-loom) nodes in the manifest "
                "are not rendered by Cosmos"
            )
        return sorted(s.ids)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------------


_HOST_PATH = ("/", "./", "../", "~", "$")


def _docker_container(kwargs: dict[str, Val]) -> Container:
    """A DockerOperator's bind mounts: ``mounts=[Mount(target=..., source=..., type="bind")]``,
    and the older ``volumes=["/host/path:/container/path:ro"]``. A volume, a mount whose type is
    not ``"bind"``, and anything not literal are left out: they name no host folder."""
    found: list[tuple[str, str]] = []
    mounts = kwargs.get("mounts")
    for item in mounts.items if isinstance(mounts, ListV) else []:
        if not (isinstance(item, CallV) and item.func.rsplit(".", 1)[-1] == "Mount"):
            continue
        target = as_str(item.arg("target", 0))
        source = text_of(item.arg("source", 1))
        if target and source and as_str(item.arg("type", 2)) == "bind" and is_absolute(target):
            found.append((target, source))
    volumes = kwargs.get("volumes")
    for item in volumes.items if isinstance(volumes, ListV) else []:
        spec = text_of(item)
        if spec is None or spec.count(":") not in (1, 2):
            continue
        source, target = spec.split(":")[:2]
        if source.startswith(_HOST_PATH) and is_absolute(target):
            found.append((target, source))
    return Container(tuple(found))


def _explain_env(invs: list[DbtInvocation], *sources: Val | None) -> None:
    """A field left unknown by ``${NAME}`` says where the variable came from in the DAG file."""
    env = [s for s in sources if isinstance(s, EnvPath)]
    if not env:
        return
    for inv in invs:
        for key, reason in list(inv.unknown_fields.items()):
            if "$" in reason:
                inv.unknown_fields[key] = f"{reason}: {env[0].reason}"


def _argv_texts(v: Val | None) -> list[str] | None:
    """A container's ``cmds`` or ``arguments`` as strings, an environment variable with no
    default written as ``${NAME}``; None when a part is unknown in any other way."""
    if isinstance(v, EnvPath):
        return [v.text]
    if isinstance(v, ListV):
        out: list[str] = []
        for item in v.items:
            text = item.text if isinstance(item, EnvPath) else as_str(item)
            if text is None:
                return None
            out.append(text)
        return out
    return as_str_list(v)


def _built_on(names: tuple[str, ...], read_as: bool = False) -> str:
    """What a value written with ``${NAME}`` placeholders is built on, as a note says it: an
    environment variable with no default, or the date the DAG file is parsed (LP-ppdq). With
    ``read_as``, how the shell parser reads each."""
    env = [name for name in names if name != PARSE_TIME]
    parts = []
    if env:
        parts.append(
            f"the environment variable(s) {', '.join(env)}, which have no default in the DAG file"
            + ("; read as ${NAME}" if read_as else "")
        )
    if PARSE_TIME in names:
        parts.append(
            "the date or time when the DAG file is parsed"
            + ("; read as ${" + PARSE_TIME + "}" if read_as else "")
        )
    return ", and on ".join(parts)


# What one of the evaluator's steps costs, in characters of a command parsed: about the same time
# on an M-series Mac, 2 to 3 microseconds (LP-d5w)
SHELL_CHARACTERS_PER_STEP = 8


# A dbt manifest.json a DAG file opens when it is parsed, read as Python reads it when the
# workspace has it (LP-244): no larger than this, and with no more values than this, which cost
# the file's steps
MAX_MANIFEST_BYTES = 32 * 1024 * 1024
MAX_MANIFEST_VALUES = 200_000
MANIFEST_VALUES_PER_STEP = 8


@dataclass
class ManifestFile(Val):
    """A dbt manifest.json of the workspace that the DAG file opens when it is parsed: what
    ``json.load`` gives of it is ``content``, and ``path`` is where it is (LP-244)."""

    content: Val
    path: str


class _TooManyValues(Exception):
    pass


def _from_json(value: Any, conf: str, notes: tuple[str, ...], left: list[int]) -> Val:
    """JSON as the evaluator's values, each with ``conf`` and ``notes``; ``left`` counts down
    the values it may make."""
    left[0] -= 1
    if left[0] < 0:
        raise _TooManyValues
    if isinstance(value, dict):
        items = {str(k): _from_json(v, conf, notes, left) for k, v in value.items()}
        return DictV(items, conf=conf, notes=notes)
    if isinstance(value, list):
        return ListV([_from_json(v, conf, notes, left) for v in value], conf=conf, notes=notes)
    return Const(value, conf=conf, notes=notes)


def _shell_env(env: Val | None) -> dict[str, str]:
    """What a task's ``env=`` or ``environment=`` sets the shell's variables to, of its literal
    values (LP-vbch)."""
    if not isinstance(env, DictV):
        return {}
    return {name: s for name, value in env.items.items() if (s := as_str(value)) is not None}


def _tests_from(inv: DbtInvocation, kwargs: Mapping[str, Val | None]) -> None:
    """Which tests a dbt command selects, when its flags do not say: what the operator's
    ``indirect_selection=`` says, which Cosmos and airflow-dbt-python make a flag of, or else its
    ``env=`` (LP-ishc). The resource types it runs, from its ``env=`` too (LP-tsrw)."""
    given = {"indirect_selection=": kwargs.get("indirect_selection")}
    env = kwargs.get("env")
    if isinstance(env, DictV):
        given |= {name: env.items.get(name) for name in DBT_VARIABLES}
    from_environment(
        inv,
        {
            name: as_str(value)
            for name, value in given.items()
            if value is not None and not (isinstance(value, Const) and value.value is None)
        },
    )


def _owner_of(kwargs: dict[str, Val]) -> str | None:
    """``owner=``, or ``default_args={"owner": ...}``: who Airflow says the task belongs to."""
    owner = as_str(kwargs.get("owner"))
    if owner:
        return owner
    default_args = kwargs.get("default_args")
    return as_str(default_args.items.get("owner")) if isinstance(default_args, DictV) else None


def _task_list(v: Val) -> list[TaskHandle] | None:
    if isinstance(v, TaskV):
        return [v.handle] if v.handle is not None else None
    if isinstance(v, ListV):
        out = []
        for i in v.items:
            if not isinstance(i, TaskV) or i.handle is None:
                return None
            out.append(i.handle)
        return out
    return None


def _dag_info(v: DagV, node: ast.AST) -> DagInfo:
    line, col = getattr(node, "lineno", 0), getattr(node, "col_offset", 0)
    return DagInfo(v.dag_id, v.reason, v.conf, line, col, v.owner)


def _join(a: TaskHandle, b: TaskHandle, adopted: dict[tuple[Any, ...], DagInfo]) -> None:
    """Two tasks joined by ``>>``, ``<<``, ``set_upstream``, ``set_downstream`` or ``chain``: as
    Airflow's ``_set_relatives`` does, an operator with no DAG takes the other's (LP-4aw). It
    takes it from then on in this read of the file, so ``a >> b >> c`` reaches ``c``; and where
    it was made in the next."""
    for task, other in ((a, b), (b, a)):
        if task.site is not None and other.site is None and other.dag_info is not None:
            adopted.setdefault(task.site, other.dag_info)
            task.dag_id, task.dag_info, task.site = other.dag_info.dag_id, other.dag_info, None


def _starts_with_a_dbt_command(text: str) -> bool:
    """Whether a container's command starts with a dbt sub-command that runs nodes, such as
    ``run --target dev``: one for an image whose entrypoint is dbt."""
    words = text.split(None, 1)
    return bool(words) and words[0] in BUILDING_COMMANDS


def _dag_of(handle: TaskHandle, ctx: Ctx) -> DagInfo | None:
    if ctx.dag and ctx.dag.dag_id == handle.dag_id:
        return ctx.dag
    if handle.dag_id is not None:
        return DagInfo(handle.dag_id, None, "declared", handle.line, handle.col)
    return ctx.dag


# The most classes of the workspace an operator class is followed through to a known operator
MAX_CLASS_DEPTH = 4
# What a known operator is, to which an operator class of the workspace is followed (LP-2cd)
_FOLLOWED_TO = frozenset({"bash", "ssh", "pod", "docker", "sql", "cosmos_operator"})


def _operator_base(
    cls: ast.ClassDef, fs: Evaluator
) -> tuple[str, str, tuple[ast.ClassDef, Evaluator] | None] | None:
    """What a class of the workspace is made from, by its dotted name: a known operator
    (``known``), another class of the workspace, with the module that defines it
    (``workspace``), or another operator, such as ``BaseOperator`` (``operator``). None if it is
    not an operator."""
    other = None
    for base in cls.bases:
        name = fs._dotted_name(base, fs.scope)
        if not name:
            continue
        kind = _classify(name)
        if kind in _FOLLOWED_TO or kind == "airflow_dbt_operator":
            return name, "known", None
        if isinstance(base, ast.Name) and name == base.id and base.id in fs.classes:
            return name, "workspace", (fs.classes[base.id], fs)
        found = _imported_class(fs, name, base)
        if found is not None:
            return name, "workspace", found
        if kind == "generic":
            other = other or (name, "operator", None)
    return other


def _imported_class(
    fs: Evaluator, fname: str, func: ast.expr
) -> tuple[ast.ClassDef, Evaluator] | None:
    """The class ``fname`` names, imported into ``fs``'s module from another module of the
    workspace: by ``from module import Name`` or as ``module.Name``."""
    if fname.startswith(fs.library_prefixes) or "." not in fname:
        return None
    local = root_name(func)
    if local is None:
        return None
    level = fs.imports[local][2] if local in fs.imports else 0
    if isinstance(func, ast.Name):
        if local not in fs.imports:
            return None
        module, name = fs.imports[local][0], fs.imports[local][1] or ""
    else:
        module, name = fname.rsplit(".", 1)
    path = fs.loader.find(module, fs.path, level)
    if path is None or path == fs.path:
        return None
    found = fs.module_at(path)
    if found is None or name not in found.classes:
        return None
    return found.classes[name], found


def _classify(fname: str) -> str | None:
    if not fname:
        return None
    last = fname.rsplit(".", 1)[-1]
    if last == "DAG":
        return "dag"
    if last in ("chain", "cross_downstream", "chain_linear"):
        return "chain"
    if last == "TaskGroup":
        return "task_group"
    if fname.startswith(("airflow_dbt.", "airflow_dbt_python.")) and re.match(
        r"^Dbt\w+Operator$", last
    ):
        return "airflow_dbt_operator"
    if last == "DbtDag":
        return "cosmos_dag"
    if last == "DbtTaskGroup":
        return "cosmos_task_group"
    if cz.COSMOS_OPERATOR_RE.match(last):
        return "cosmos_operator"
    if last in SHELL_OPS:
        return SHELL_OPS[last]
    if last in SQL_OPS:
        return "sql"
    if last in POD_OPS:
        return "pod"
    if last in DOCKER_OPS:
        return "docker"
    if last.endswith(("Operator", "Sensor")):
        return "generic"
    return None


def _operators_defined_in(path: str, name: str, workspace: str, budget: Budget) -> set[str]:
    """Operator classes constructed inside definition ``name`` of a workspace module (AST only);
    none once the scan has read its budget."""
    found: set[str] = set()
    if not budget.allows():
        return found
    data = read_capped(path, FILE_SIZE_CAP, workspace)
    if data is None:
        return found
    budget.spend(len(data))
    try:
        tree = ast.parse(data)
    except (SyntaxError, ValueError, RecursionError, MemoryError):
        return found
    for st in tree.body:
        if (
            isinstance(st, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and st.name == name
        ):
            for sub in ast.walk(st):
                if isinstance(sub, ast.Call):
                    n = call_name(sub)
                    k = _classify(n)
                    if k and k not in ("generic", "chain"):
                        found.add(n)
    return found


# ---------------------------------------------------------------------------------------------
# directory scan
# ---------------------------------------------------------------------------------------------
# Folders that hold DAG files, relative to the workspace. Most repositories call theirs "dags",
# at the top or below something like "airflow". If none of them holds a DAG file, the workspace is
# read as the DAG folder, as a repository synced into one is (LP-nqk)
DEFAULT_DAG_FOLDERS = ("**/dags",)


def default_dag_folders(paths: Iterable[Any]) -> bool:
    """Whether these are the default folders, which read the workspace if they hold no DAG."""
    return clean_paths(paths) == list(DEFAULT_DAG_FOLDERS)


# Why a file of the whole workspace was not taken for a DAG file
NO_DAG_MADE = (
    "makes no DAG when it is loaded, and it was read with the whole workspace, not in a folder "
    "of DAG files"
)
# Why the whole workspace was read, in the scan's problems
WHOLE_WORKSPACE = (
    "no folder called dags holds a DAG file, so the whole workspace was read as the DAG folder, "
    "as Airflow reads a repository synced into it; set lineagePilot.airflow.dagFolders to read "
    "only the folders that hold them"
)
MAX_IGNORE_FILE = 100_000
# The most .airflowignore patterns read in one scan, and the most times a path is checked against
# one: every folder may hold a file, and each path is checked against all the patterns above it,
# so a crafted repository could make the walk as slow as it liked (12.3)
MAX_IGNORE_PATTERNS = 2_000
MAX_IGNORE_CHECKS = 1_000_000
IGNORE_PATTERNS_CUT = (
    f"the .airflowignore files hold over {MAX_IGNORE_PATTERNS:,} patterns, and the rest were not "
    "read, so files they would skip may be read"
)
IGNORE_CHECKS_CUT = (
    f"over {MAX_IGNORE_CHECKS:,} checks of paths against .airflowignore patterns were made, and "
    "the rest of the paths were not checked, so files the patterns would skip may be read"
)


@dataclass
class _Ignore:
    """One line of an ``.airflowignore``, which applies below its own folder. Airflow reads these
    as regular expressions before version 3 and as globs from it, and a repository does not say
    which it runs on, so a path is skipped if either reading matches. What is skipped is
    reported."""

    base: str
    regex: SafeRegex | None
    glob: str

    def matches(self, path: str) -> bool:
        if not is_inside(path, self.base) or path == self.base:
            return False
        relative = to_posix(os.path.relpath(path, self.base))
        if self.regex is not None and self.regex.search(relative):
            return True
        glob = self.glob.rstrip("/")
        if "/" in glob:
            return glob_match(relative, glob.lstrip("/"))
        return any(fnmatch.fnmatchcase(part, glob) for part in relative.split("/"))


class _Ignores:
    """The ``.airflowignore`` patterns read so far in a walk, to ``MAX_IGNORE_PATTERNS``, and the
    checks of paths against them, to ``MAX_IGNORE_CHECKS``. Past either, the problem is said
    once."""

    def __init__(self, problems: list[str]) -> None:
        self.patterns: list[_Ignore] = []
        self.checks = 0
        self.problems = problems
        self.full = False

    def read(self, folder: str, workspace: str) -> None:
        if self.full:
            return
        room = MAX_IGNORE_PATTERNS - len(self.patterns)
        found = _airflowignore(folder, workspace, self.problems, room + 1)
        if len(found) > room:
            found = found[:room]
            self.full = True
            self.problems.append(IGNORE_PATTERNS_CUT)
        self.patterns.extend(found)

    def matches(self, path: str) -> bool:
        if self.checks > MAX_IGNORE_CHECKS:
            return False
        self.checks += len(self.patterns)
        if self.checks > MAX_IGNORE_CHECKS:
            self.problems.append(IGNORE_CHECKS_CUT)
            return False
        return any(i.matches(path) for i in self.patterns)


def _airflowignore(
    folder: str, workspace: str, problems: list[str], most: int = MAX_IGNORE_PATTERNS
) -> list[_Ignore]:
    """The patterns of the folder's ``.airflowignore``, if it is a file inside the workspace, to
    ``most`` of them. A
    pattern is never echoed into ``problems``: the file may be a link to something private, and
    what is reported reaches logs and pasted output (audit LP-SEC-01)."""
    path = os.path.join(folder, ".airflowignore")
    data = read_capped(path, MAX_IGNORE_FILE, workspace)
    if data is None:
        return []
    where = to_posix(os.path.relpath(path, workspace))
    found: list[_Ignore] = []
    for number, line in enumerate(data.decode("utf-8", "replace").splitlines(), 1):
        line = line.split("#", 1)[0].strip()
        if not line or line.startswith("!"):
            continue
        if len(found) >= most:
            break
        try:
            regex: SafeRegex | None = SafeRegex(line)
        except UnsafePattern:
            regex = None
            problems.append(
                f"{where} line {number} is not a safe regular expression; it is only read as a glob"
            )
        found.append(_Ignore(folder, regex, line))
    return found


def discover_dag_files(
    root: str,
    safe_mode: bool = True,
    workspace: str | None = None,
    checking: Budget | None = None,
) -> tuple[list[str], list[dict[str, str]], list[str]]:
    """Python files Airflow would consider: its safe-mode heuristic, ``.airflowignore``, and no
    dbt project folders, whose Python models are not DAGs. Nothing outside ``workspace`` (by
    default ``root``) is read or listed. The heuristic reads each file, from ``checking``: past
    it, a file is skipped unread (LP-3h5)."""
    checking = Budget(MAX_CHECKED) if checking is None else checking
    files: list[str] = []
    skipped: list[dict[str, str]] = []
    problems: list[str] = []
    root = os.path.realpath(root)
    space = os.path.realpath(workspace) if workspace else root
    if os.path.isfile(root):
        return [root], [], []
    ignore = _Ignores(problems)
    for dirpath, dirnames, filenames in walk_inside(root, space):
        ignore.read(dirpath, space)
        keep = []
        for d in sorted(dirnames):
            full = os.path.join(dirpath, d)
            if d in SKIP_SCAN_DIRS or d.startswith("."):
                continue
            # lexists: a pyvenv.cfg that is a link marks an environment too, and is not followed
            if d == "site-packages" or os.path.lexists(os.path.join(full, "pyvenv.cfg")):
                skipped.append(
                    {
                        "path": to_posix(os.path.relpath(full, root)),
                        "why": "a Python environment's packages",
                    }
                )
                continue
            if _is_dbt_project(full, space):
                skipped.append(
                    {"path": to_posix(os.path.relpath(full, root)), "why": "dbt project directory"}
                )
                continue
            if ignore.matches(full):
                skipped.append(
                    {"path": to_posix(os.path.relpath(full, root)), "why": ".airflowignore"}
                )
                continue
            keep.append(d)
        dirnames[:] = keep
        for fn in sorted(filenames):
            if not fn.endswith(".py"):
                continue
            full = os.path.join(dirpath, fn)
            relative = to_posix(os.path.relpath(full, root))
            if ignore.matches(full):
                skipped.append({"path": relative, "why": ".airflowignore"})
                continue
            if safe_mode:
                if not checking.allows():
                    skipped.append(
                        {
                            "path": relative,
                            "why": f"not checked: over {checking.megabytes} MB of Python in the "
                            "DAG folders was read first",
                        }
                    )
                    continue
                head = read_capped(full, FILE_SIZE_CAP, space)
                if head is None:
                    # Over the cap, or not a regular file: FileScanner says which
                    files.append(full)
                    continue
                checking.spend(len(head))
                head = head.lower()
                if b"dag" not in head or b"airflow" not in head:
                    skipped.append(
                        {
                            "path": relative,
                            "why": "Airflow safe-mode heuristic (no 'dag' and 'airflow')",
                        }
                    )
                    continue
            files.append(full)
    return files, skipped, problems


def _discover(
    folders: list[str], ws: str, index: ProjectIndex, safe_mode: bool
) -> tuple[list[str], list[dict[str, str]], list[str], Budget]:
    """The DAG files in these folders, what was skipped, the problems and the budget spent."""
    files: list[str] = []
    skipped: list[dict[str, str]] = []
    problems: list[str] = []
    checking = Budget(MAX_CHECKED)
    for folder in folders:
        found, skips, ignored = discover_dag_files(folder, safe_mode, ws, checking)
        files.extend(found)
        prefix = "" if folder == ws else f"{index.relative(folder)}/"
        skipped.extend({**s, "path": f"{prefix}{s['path']}"} for s in skips)
        problems.extend(ignored)
    return files, skipped, problems, checking


def scan_dags(
    workspace: str,
    dag_folders: Iterable[str] = DEFAULT_DAG_FOLDERS,
    manifests: dict[str, str] | None = None,
    path_map: dict[str, str] | None = None,
    focus_project: str | None = None,
    safe_mode: bool = True,
) -> dict[str, Any]:
    """Read the DAG files under ``dag_folders``, as JSON with nothing about the machine in it.

    Args:
        workspace: the folder DAG files and imported modules must be inside
        dag_folders: folders or patterns relative to the workspace (``resolve_dag_folders``);
            if the default's hold no DAG file, the workspace is read (``WHOLE_WORKSPACE``)
        manifests: a project's root to its manifest, when it is not ``target/manifest.json``
        path_map: an absolute container path to an absolute folder in the workspace
        focus_project: the one project wanted; links to others are counted, not resolved
    """
    ws = os.path.realpath(workspace)
    patterns = list(dag_folders)
    index = ProjectIndex(ws, manifests, path_map, focus_project)
    loader = ModuleLoader(ws, index)
    folders = resolve_dag_folders(ws, patterns)
    files, skipped, problems, checking = _discover(folders, ws, index, safe_mode)
    whole = not files and default_dag_folders(patterns) and folders != [ws]
    if whole:
        # No folder called dags holds a DAG file: read the workspace as the DAG folder, as with a
        # repository git-sync puts there (LP-nqk). What was skipped there is skipped again
        folders = [ws]
        files, skipped, problems, checking = _discover(folders, ws, index, safe_mode)
        problems.insert(0, WHOLE_WORKSPACE)
    if checking.left_out:
        problems.append(
            f"{checking.left_out} Python file{'s were' if checking.left_out > 1 else ' was'} not "
            f"checked for DAGs: over {checking.megabytes} MB in the DAG folders was read first"
        )
    ordered = sorted(set(files))
    if len(ordered) > MAX_DAG_FILES:
        problems.append(f"{len(ordered)} DAG files found; only the first {MAX_DAG_FILES} were read")
        ordered = ordered[:MAX_DAG_FILES]
    out: dict[str, Any] = {
        "scanner": {"origin": ORIGIN, "executes_user_code": False},
        "patterns": patterns,
        "folders": [index.relative(f) for f in folders],
        "whole_workspace": whole,
        "dbt_projects": [index.relative(p) for p in index.projects],
        "files": {},
        # The workspace modules each DAG file's reading read, where there are any (LP-7po5)
        "modules": {},
        "skipped": sorted(skipped, key=lambda s: s["path"]),
        "problems": problems,
        "dags": [],
        "tasks": [],
        "links": [],
        "sql": [],
        "assets": [],
        "dependencies": [],
        "unresolved": [],
        "other_project_links": 0,
    }
    for f in ordered:
        fs = FileScanner(f, index, loader, emit=True)
        failed = False
        try:
            fs.run()
            if fs.adopted:
                # A task with no DAG took one from a task it is joined to, after its records were
                # made: read the file again, with it in that DAG where it is made (LP-4aw)
                fs = FileScanner(f, index, loader, emit=True, inherited=fs.adopted)
                fs.run()
            _read_sql(fs, index)
        except Exception as exc:  # a bug here must cost one file, and say so
            failed = True
            fs._unresolved(
                0,
                0,
                f"the scanner failed on this file: {type(exc).__name__}",
                Ctx(),
                force=True,
                category=UnknownCategory.DAG_NOT_LOADABLE,
                mentions_dbt=True,
            )
        if whole and not fs.loads_a_dag and not failed:
            # Read with the rest of the workspace, a module of a library or its tests mentions
            # DAGs and Airflow too: Airflow loads DAGs only from a file that makes one
            out["skipped"].append({"path": fs.rel, "why": NO_DAG_MADE})
            continue
        out["files"][fs.rel] = fs.sha256
        modules = fs.modules_reached()
        if modules:
            out["modules"][fs.rel] = modules
        out["dags"].extend(fs.dags)
        out["tasks"].extend(fs.tasks)
        out["links"].extend(fs.links)
        out["sql"].extend(fs.sql)
        out["assets"].extend(fs.assets)
        out["dependencies"].extend(fs.dependencies)
        out["unresolved"].extend(fs.unresolved)
        out["other_project_links"] += fs.other_project_links
    out["skipped"].sort(key=lambda s: s["path"])
    # Choosing a manifest happens as files need one, and can add to these
    out["problems"] = sorted(index.problems) + problems
    out["stats"] = {
        "files_scanned": len(out["files"]),
        "files_skipped": sum(1 for x in out["skipped"] if x["why"] != "dbt project directory"),
        "dbt_project_dirs_skipped": sum(
            1 for x in out["skipped"] if x["why"] == "dbt project directory"
        ),
        "dags": len(out["dags"]),
        "links": len(out["links"]),
        "links_resolved": sum(1 for x in out["links"] if x["status"] == "resolved"),
        "links_unknown": sum(1 for x in out["links"] if x["status"] == "unknown"),
        "sql_tasks": len(out["sql"]),
        "assets": len(out["assets"]),
        "dependencies": len(out["dependencies"]),
        "unresolved": len(out["unresolved"]),
    }
    return scrub(out, to_posix(ws))


def _read_sql(fs: FileScanner, index: ProjectIndex) -> None:
    """Parse the literal SQL of the file's SQL operators with sqlglot, in the project's dialect."""
    for rec in fs.sql:
        statements = rec.pop("statements", [])
        reads: list[list[str | None]] = []
        writes: list[list[str | None]] = []
        dialect = _dialect(index)
        for sql in statements:
            found = tables_of(sql, dialect)
            if isinstance(found, str):
                rec["status"], rec["reason"] = "unknown", found
                break
            reads.extend(found[0])
            writes.extend(found[1])
        else:
            rec["status"] = "resolved"
        rec["reads"] = sorted({tuple(r): r for r in reads}.values(), key=str)
        rec["writes"] = sorted({tuple(r): r for r in writes}.values(), key=str)
        if rec["status"] == "unknown":
            fs._unresolved(
                rec["location"]["line"],
                rec["location"]["col"],
                rec["reason"],
                Ctx(emit=True),
                dag_id=rec["dag_id"],
                task_id=rec["task_id"],
                category=UnknownCategory.SQL,
                mentions_dbt=False,
            )


def _dialect(index: ProjectIndex) -> str | None:
    project = index.focus or index.only_project()
    if project is None:
        return None
    manifest = index.manifest_for(project).manifest
    adapter = manifest.metadata.get("adapter_type") if manifest is not None else None
    return adapter if isinstance(adapter, str) else None
