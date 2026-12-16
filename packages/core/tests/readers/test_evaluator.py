"""The shared evaluator's own bounds (``readers/common/evaluator``), whichever reader uses it."""

from __future__ import annotations

import ast
from types import SimpleNamespace

import pytest

from lineagepilot_core.readers.common import evaluator
from lineagepilot_core.readers.common.evaluator import MAX_IMPORT_DEPTH, Evaluator, ModuleLoader
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.values import MAX_REASON, Const, Unknown


def evaluated(tmp_path, files: dict[str, str]) -> Evaluator:
    """The last of ``files``, evaluated with the others beside it."""
    for name, text in files.items():
        (tmp_path / name).write_text(text, encoding="utf-8")
    index = ProjectIndex(str(tmp_path))
    found = Evaluator(str(tmp_path / name), index, ModuleLoader(str(tmp_path), index, Evaluator))
    assert found.run()
    return found


def test_a_reason_that_holds_the_one_before_it_stays_short(tmp_path):
    """Each f-string of a chain says why the last is not known, so a long chain took a time that
    grew with its square."""
    found = evaluated(tmp_path, {"a.py": "x = nope\n" + 'x = f"{x}"\n' * 200})
    value = found.scope.vars["x"]
    assert isinstance(value, Unknown) and len(value.reason) == MAX_REASON + 1
    assert value.reason.endswith("…")


def test_a_function_called_many_times_is_looked_through_once(tmp_path, monkeypatch):
    walked = []

    def walk(node):
        walked.append(node)
        return ast.walk(node)

    monkeypatch.setattr(
        evaluator, "ast", SimpleNamespace(**{**vars(ast), "walk": walk}), raising=True
    )
    found = evaluated(
        tmp_path,
        {"a.py": "def one(): return 1\ndef many(): yield 1\n" + "x = one()\ny = many()\n" * 50},
    )
    assert found.scope.vars["x"] == Const(1)
    assert "generator function many()" in found.scope.vars["y"].reason  # type: ignore[attr-defined]
    functions = [n.name for n in walked if isinstance(n, ast.FunctionDef)]
    # Once to see whether it is a generator, and once to see whether it runs dbt
    assert sorted(functions) == ["many", "many", "one", "one"]


@pytest.mark.parametrize("last", [MAX_IMPORT_DEPTH, MAX_IMPORT_DEPTH + 1])
def test_a_module_too_many_imports_away_is_still_read_nearer(tmp_path, last):
    """``m<n>`` is one import further than the one before. The furthest is not read from there, and
    that is no reason not to read it when the file scanned imports it too."""
    chain = {
        f"m{i}.py": f"from m{i + 1} import X\nY = X\n" if i < last else "X = Y = 'found'\n"
        for i in range(1, last + 1)
    }
    main = f"from m1 import Y\nfrom m{last} import X\nfar = Y\nnear = X\n"
    found = evaluated(tmp_path, {**chain, "main.py": main})
    near, far = found.scope.vars["near"], found.scope.vars["far"]
    assert isinstance(near, Const) and near.value == "found"
    assert isinstance(far, Const) == (last <= MAX_IMPORT_DEPTH)
