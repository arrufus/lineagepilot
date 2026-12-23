"""The Python a job's task runs: the tables it reads and writes (LP-p38q).

A ``spark_python_task``'s file and a ``notebook_task``'s Python notebook are read as a pipeline's
Python is (``pipeline_python``): parsed, and never imported or run. What differs for a task:

- **It runs as ``__main__``**, as Databricks runs a task's file, so ``if __name__ == "__main__":``
  runs, with the functions it calls. A function that nothing calls is not run.
- **A table it reads, anywhere in the file, is the task's:** ``spark.table``, ``spark.read.table``,
  ``spark.readStream.table``, ``DeltaTable.forName(…).toDF()``, and what the SQL of ``spark.sql``
  reads, as ``sql_tables`` reads a SQL task's.
- **A table it writes:** ``saveAsTable``, ``insertInto``, ``toTable`` and ``writeTo``; the
  ``merge``, ``update`` and ``delete`` of ``DeltaTable.forName(…)``; and what ``spark.sql``'s SQL
  writes.
- **A function given to ``foreachBatch``** is called with the batch, as Spark calls it.
- **A widget**, ``dbutils.widgets.get`` or ``getArgument``, has the value the job gives it: the
  job's parameter of that name, which Databricks puts before the task's, or else the task's
  ``base_parameters``. Without either it has its default, from ``dbutils.widgets.text`` or the
  like, which a run may change, and so is a guess.

A name that is not known is an unknown of the task, as one in a pipeline is of its dataset. How a
file runs dbt, through ``subprocess`` or ``dbtRunner``, is not read: a file that names dbt is still
said to (LP-4dz6).
"""

from __future__ import annotations

import ast
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from lineagepilot_core.readers.common import evaluator
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.evaluator import Ctx, Scope
from lineagepilot_core.readers.common.safe_io import Budget, Workspace
from lineagepilot_core.readers.common.sql_tables import tables_of
from lineagepilot_core.readers.common.values import Const, FuncV, Sym, Unknown, Val, as_str
from lineagepilot_core.readers.databricks.pipeline_python import (
    FrameV,
    PipelineLoader,
    PipelineSource,
    _Given,
    _why,
)
from lineagepilot_core.readers.databricks.pipeline_sql import SqlSource, TableRead, Unread, parts_of
from lineagepilot_core.readers.databricks.resources import DIALECT

# Databricks' utilities, which a notebook has as ``dbutils``
DBUTILS = "databricks.dbutils"
# What writes a table, and the name of the argument that names it
_WRITES = {
    "saveAsTable": "name",
    "insertInto": "tableName",
    "toTable": "tableName",
    "writeTo": "table",
}
# What of a Delta table writes it, and what reads it
_DELTA_WRITES = frozenset({"merge", "update", "updateExpr", "delete"})
# The widgets a notebook makes, each with its default second
_WIDGETS = frozenset({"text", "dropdown", "combobox", "multiselect"})


@dataclass
class Widget:
    """The value the job gives a widget: None when it is known only when the job runs, with why."""

    value: str | None
    why: str = ""


@dataclass
class DeltaV(FrameV):
    """``DeltaTable.forName(…)``: a table that is read or written by what is done to it next."""

    table: TableRead | None = None
    why: Unread | None = None


class TaskLoader(PipelineLoader):
    """The modules that a task's Python imports, read as it is. ``widgets`` are the job's."""

    def __init__(
        self,
        space: str,
        index: Workspace,
        settings: Callable[[], SqlSource],
        budget: Budget,
        widgets: Mapping[str, Widget],
    ) -> None:
        evaluator.ModuleLoader.__init__(self, space, index, TaskSource)
        self.settings = settings
        self.budget = budget
        self.widgets = dict(widgets)


class TaskSource(PipelineSource):
    """One Python file, or Python notebook, that a job's task runs."""

    runs_as_main = True
    # main(), what it calls, a batch's function and the helpers that write the table
    max_call_depth = 8
    made_in_a_loop = "tables read or written a dynamic number of times"

    def __init__(
        self,
        path: str,
        index: Workspace,
        loader: PipelineLoader,
        emit: bool = True,
        import_depth: int = 0,
    ) -> None:
        super().__init__(path, index, loader, emit, import_depth)
        self.scope.vars["dbutils"] = Sym(DBUTILS)
        self.given: dict[str, Widget] = getattr(loader, "widgets", {})
        self.defaults: dict[str, Val | None] = {}  # each widget the file makes, with its default
        self.reads: list[TableRead] = []
        self.writes: list[TableRead] = []

    # What it reads and writes

    def _emits(self, ctx: Ctx) -> bool:
        return self.emit and ctx.emit and not self._in_uncalled

    def _frame(
        self,
        node: ast.AST,
        ctx: Ctx,
        reads: tuple[TableRead, ...] = (),
        unread: tuple[Unread, ...] = (),
        parents: tuple[FrameV, ...] = (),
    ) -> FrameV:
        """A DataFrame: what it reads, the task reads."""
        frame = FrameV("spark", [], {}, getattr(node, "lineno", 0), reads=reads, unread=unread)
        frame.parents, frame.rel = parents, self.rel
        if self._emits(ctx):
            self.reads += reads
            for one in unread:
                self._say(one, ctx)
        return frame

    def _wrote(self, table: TableRead | None, why: Unread | None, ctx: Ctx) -> None:
        if not self._emits(ctx):
            return
        if table is not None:
            self.writes.append(table)
        elif why is not None:
            self._say(why, ctx)

    def _named_table(
        self, given: _Given, name: str, position: int, ctx: Ctx, does: str
    ) -> tuple[TableRead | None, Unread | None]:
        """The table an argument names, or why it is not known."""
        node = given.node
        value = given.value(name, position)
        text = as_str(value)
        found = parts_of(text) if text is not None else None
        if found is not None and value is not None:
            parts = found[1]
            table = [None] * (3 - len(parts)) + list(parts)
            return TableRead(table, self._line(node), guessed=self._guessed(value)), None
        why = _why(value) if text is None else "it is not a table's name"
        shown = given.shown(name, position)
        return None, self._unread(
            f"the table {shown} that it {does} is not known: {why}", node, ctx
        )

    def _run_sql(self, given: _Given, ctx: Ctx) -> FrameV:
        """``spark.sql``: the tables its SQL reads, and those it writes, at the call's line."""
        node = given.node
        if not self._emits(ctx):
            return self._frame(node, ctx)
        value = given.value("sqlQuery", 0)
        text = as_str(value)
        if text is None or value is None:
            why = f"the SQL it runs is not known: {_why(value)}"
            return self._frame(node, ctx, unread=(self._unread(why, node, ctx),))
        self._spend(len(text))
        found = tables_of(text, DIALECT)
        if isinstance(found, str):
            unread = self._unread(found, node, ctx, UnknownCategory.SQL)
            return self._frame(node, ctx, unread=(unread,))
        line, guessed = self._line(node), self._guessed(value)
        for table in found[1]:
            if table[2]:
                self._wrote(TableRead(table, line, guessed=guessed), None, ctx)
        reads = tuple(TableRead(t, line, guessed=guessed) for t in found[0] if t[2])
        return self._frame(node, ctx, reads)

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
        _, mark, method = fname.rpartition("dbutils.")
        if mark and (fname.startswith(f"{DBUTILS}.") or fname.startswith("databricks.")):
            return self._dbutils(method, self._given(node, args, kwargs, has_star), ctx)
        if fname.endswith("DeltaTable.forName"):
            given = self._given(node, args, kwargs, has_star)
            table, why = self._named_table(given, "tableOrViewName", 1, ctx, "reads or writes")
            return DeltaV("delta", [], {}, node.lineno, table=table, why=why)
        return super()._tool_call(fname, node, args, kwargs, has_star, scope, ctx)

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
        if isinstance(base, DeltaV):
            if meth in _DELTA_WRITES:
                self._wrote(base.table, base.why, ctx)
                return base
            if meth == "toDF":
                reads = (base.table,) if base.table is not None else ()
                unread = (base.why,) if base.why is not None else ()
                return self._frame(node, ctx, reads, unread)
            return base  # alias(), and what only says what it is
        if meth in _WRITES:
            given = self._given(node, args, kwargs, False)
            self._wrote(*self._named_table(given, _WRITES[meth], 0, ctx, "writes"), ctx)
            return base
        if meth == "foreachBatch" and args and isinstance(args[0], FuncV):
            # Spark calls it with each batch, and the batch's number
            batch = base if isinstance(base, FrameV) else self._frame(node, ctx)
            self._call_function(args[0], node, [batch, Const(0)], {}, False, scope, ctx)
            return base
        return super()._tool_method(base, meth, args, kwargs, node, scope, ctx)

    def _dbutils(self, method: str, given: _Given, ctx: Ctx) -> Val:
        """Databricks' utilities: what a widget holds, and what is worked out only when it runs."""
        line = given.node.lineno
        group, _, name = method.partition(".")
        if group == "widgets" and name in _WIDGETS:
            widget = as_str(given.value("name", 0))
            if widget is not None:
                self.defaults[widget] = given.value("defaultValue", 1)
            return Const(None)
        if group == "widgets" and name in ("get", "getArgument"):
            return self._widget(given, name == "getArgument")
        if group == "widgets" or (group == "notebook" and name == "exit"):
            return Const(None)
        if group == "notebook" and name == "run":
            why = f"it runs the notebook {given.shown('path', 0)}, which is not followed"
            self._say(self._unread(why, given.node, ctx, UnknownCategory.NOT_FOLLOWED), ctx)
        return Unknown(f"dbutils.{method}() is worked out when it runs", line=line)

    def _widget(self, given: _Given, optional: bool) -> Val:
        """A widget's value: the job's, or else its default, which a run may change."""
        line = given.node.lineno
        name = as_str(given.value("name", 0))
        if name is None:
            shown = given.shown("name", 0)
            return Unknown(f"the name of the widget {shown} is not known", line=line)
        widget = self.given.get(name)
        if widget is not None:
            if widget.value is None:
                return Unknown(f"the widget {name} {widget.why}", line=line)
            return Const(widget.value, conf="inferred")
        default = self.defaults.get(name) if name in self.defaults else None
        if default is None and optional:
            default = given.value("optional", 1)
        text = as_str(default) if default is not None else None
        if text is None:
            return Unknown(f"the widget {name} is given when the job runs", line=line)
        note = f"the widget {name} has its default, {text[:60]}, which a run may change"
        return Const(text, conf="heuristic", notes=(note,))
