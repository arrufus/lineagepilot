"""The shared evaluator's own bounds (``readers/common/evaluator``), whichever reader uses it."""

from __future__ import annotations

import ast
import textwrap
from types import SimpleNamespace

import pytest

from lineagepilot_core.readers.common import evaluator
from lineagepilot_core.readers.common.evaluator import MAX_IMPORT_DEPTH, Evaluator, ModuleLoader
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import Workspace
from lineagepilot_core.readers.common.values import MAX_REASON, Const, EnvPath, Unknown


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
    checked = []
    real = evaluator.is_generator

    def is_generator(fn):
        checked.append(fn.name)
        return real(fn)

    monkeypatch.setattr(evaluator, "is_generator", is_generator)
    found = evaluated(
        tmp_path,
        {"a.py": "def one(): return 1\ndef many(): yield 1\n" + "x = one()\ny = many()\n" * 50},
    )
    assert found.scope.vars["x"] == Const(1)
    assert "generator function many()" in found.scope.vars["y"].reason  # type: ignore[attr-defined]
    functions = [n.name for n in walked if isinstance(n, ast.FunctionDef)]
    # Once to see whether it is a generator, and once to see whether it runs dbt
    assert sorted(checked) == ["many", "one"]
    assert sorted(functions) == ["many", "one"]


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


def test_the_workspace_is_enough_where_there_is_no_dbt_project(tmp_path, monkeypatch):
    """A reader with no dbt project to link to, such as dlt's, gives the evaluator the workspace
    alone, and no dbt project is looked for (LP-0v2)."""
    monkeypatch.setattr(ProjectIndex, "_discover", lambda self: pytest.fail("looked for dbt"))
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "constants.py").write_text("NAME = 'orders'\n", encoding="utf-8")
    (tmp_path / "main.py").write_text("from pkg.constants import NAME\nx = NAME\n", "utf-8")
    loader = ModuleLoader(str(tmp_path), None, Evaluator)
    assert isinstance(loader.index, Workspace) and not isinstance(loader.index, ProjectIndex)
    found = Evaluator(str(tmp_path / "main.py"), loader.index, loader)
    assert found.run() and found.rel == "main.py"
    x = found.scope.vars["x"]
    assert isinstance(x, Const) and x.value == "orders"
    assert x.notes == ("NAME resolved via import from pkg/constants.py",)
    assert issubclass(ProjectIndex, Workspace)


def var(tmp_path, body: str, name: str = "x", files: dict[str, str] | None = None):
    """``name`` as ``body``, the file scanned, leaves it."""
    return evaluated(tmp_path, {**(files or {}), "main.py": textwrap.dedent(body)}).scope.vars[name]


def consts(value) -> list:
    assert isinstance(value, evaluator.ListV), value
    assert all(isinstance(i, Const) for i in value.items), value
    return [i.value for i in value.items]  # type: ignore[attr-defined]


class TestAComprehensionOverLiteralLists:
    """A comprehension over literal lists and dicts is worked out as Python would, when all it
    makes is data: edwinweber's ``" ".join([f"{m}_cv" for m in MODELS])`` (LP-90cq)."""

    @pytest.mark.parametrize(
        "expr, expected",
        [
            ('[f"{m}_cv" for m in M]', ["a_cv", "b_cv", "c_cv"]),
            ("[m for m in M if m != 'b']", ["a", "c"]),
            ("[m for m in M if m != 'b' if m != 'c']", ["a"]),
            ("[m + n for m in M for n in ('1', '2') if m == 'a']", ["a1", "a2"]),
            ("[m for m in M if m.startswith(('a', 'c'))]", ["a", "c"]),
            ("[k for k in D]", ["one", "two"]),
            ("[k for k in D.keys()]", ["one", "two"]),
            ("[v for v in D.values()]", ["1", "2"]),
            ("[f'{k}={v}' for k, v in D.items()]", ["one=1", "two=2"]),
            ("[[m] for m in M[0]]", None),  # a string's letters: not a literal list
            ("list({m.lower() for m in ['A', 'a', 'B']})", ["a", "b"]),
        ],
    )
    def test_its_values(self, tmp_path, expr, expected):
        body = f"""
            M = ["a", "b", "c"]
            D = {{"one": "1", "two": "2"}}
            x = {expr}
        """
        found = var(tmp_path, body)
        if expected is None:
            assert not isinstance(found, evaluator.ListV) or not all(
                isinstance(i, Const) for i in found.items
            )
        else:
            assert consts(found) == expected

    def test_a_set_keeps_each_value_once_and_in_order(self, tmp_path):
        assert consts(var(tmp_path, "x = {m.lower() for m in ['B', 'a', 'b', 'A']}")) == ["b", "a"]

    def test_a_dict(self, tmp_path):
        found = var(tmp_path, "x = {m: f'stg_{m}' for m in ['orders', 'payments']}")
        assert isinstance(found, evaluator.DictV)
        assert {k: v.value for k, v in found.items.items()} == {  # type: ignore[attr-defined]
            "orders": "stg_orders",
            "payments": "stg_payments",
        }

    def test_a_generator_given_to_join(self, tmp_path):
        found = var(tmp_path, "x = ' '.join(f'+{m}' for m in ['a', 'b'])")
        assert found == Const("+a +b") or (isinstance(found, Const) and found.value == "+a +b")

    def test_the_name_it_binds_stays_inside_it(self, tmp_path):
        found = evaluated(tmp_path, {"main.py": "m = 'kept'\nx = [m for m in ['a']]\n"})
        assert found.scope.vars["m"].value == "kept"  # type: ignore[attr-defined]

    def test_a_list_whose_items_are_not_known_is_not_worked_out(self, tmp_path):
        found = var(tmp_path, "import os\nx = [m for m in [os.getenv('A'), 'b']]\n")
        assert isinstance(found, Unknown) and "comprehension" in found.reason

    @pytest.mark.parametrize(
        "expr",
        [
            "[m for m in nope()]",
            "[m for m in M if os.getenv(m)]",
            "[os.getenv(m) for m in M]",
            "[make(m) for m in M]",
            "{Path(m): m for m in M}",
        ],
    )
    def test_what_it_cannot_work_out_stays_unknown(self, tmp_path, expr):
        body = f"""
            import os
            from pathlib import Path
            M = ["a", "b"]
            def make(m):
                return SomeTool(m)
            x = {expr}
        """
        found = var(tmp_path, body)
        assert isinstance(found, Unknown) and "comprehension (dynamic)" in found.reason

    def test_a_function_whose_values_are_not_data_is_not_counted_as_run(self, tmp_path):
        body = "def make(m):\n    return SomeTool(m)\nx = [make(m) for m in ['a']]\n"
        found = evaluated(tmp_path, {"main.py": body})
        assert not found.called

    def test_a_function_whose_values_are_data_is_counted_as_run(self, tmp_path):
        body = "def make(m):\n    return m.upper()\nx = [make(m) for m in ['a']]\n"
        found = evaluated(tmp_path, {"main.py": body})
        assert consts(found.scope.vars["x"]) == ["A"] and found.called

    def test_too_many_values_are_not_worked_out(self, tmp_path, monkeypatch):
        monkeypatch.setattr(evaluator, "MAX_COMPREHENSION", 3)
        assert consts(var(tmp_path, "x = [m for m in ['a', 'b', 'c']]")) == ["a", "b", "c"]
        found = var(tmp_path, "x = [m for m in ['a', 'b', 'c', 'd']]")
        assert isinstance(found, Unknown)

    def test_nested_loops_that_keep_nothing_still_stop(self, tmp_path, monkeypatch):
        monkeypatch.setattr(evaluator, "MAX_COMPREHENSION", 5)
        found = var(tmp_path, "L = ['a', 'b', 'c']\nx = [m for m in L for n in L if m == 'z']\n")
        assert isinstance(found, Unknown)
        # Two items bound outside and two inside: within the bound
        assert (
            consts(var(tmp_path, "L = ['a']\nx = [m for m in L for n in ['b', 'c'] if 0]\n")) == []
        )


class TestStringMethods:
    @pytest.mark.parametrize(
        "expr, expected",
        [
            ("'a.b.c'.replace('.', '_', 1)", "a_b.c"),
            ("'a.b.c'.replace('.', '_', 0)", "a.b.c"),
            ("'a.b.c'.replace('.', '_', -1)", "a_b_c"),
            ("'dbt run'.startswith('dbt ')", True),
            ("'dbt run'.startswith(('x', 'dbt'))", True),
            ("'dbt run'.endswith('build')", False),
            ("'dbt run'.endswith(['run'])", True),  # as a tuple would
        ],
    )
    def test_known(self, tmp_path, expr, expected):
        found = var(tmp_path, f"x = {expr}")
        assert isinstance(found, Const) and found.value == expected

    @pytest.mark.parametrize(
        "expr, why",
        [
            ("'a.b'.replace('.', '_', N)", "count that is not known"),
            ("'a.b'.replace('.', '_', True)", "count that is not known"),
            ("'dbt run'.startswith(N)", "argument that is not known"),
            ("'dbt run'.endswith(('run', N))", "argument that is not known"),
        ],
    )
    def test_not_known(self, tmp_path, expr, why):
        found = var(tmp_path, f"import os\nN = os.getenv('N')\nx = {expr}\n")
        assert isinstance(found, Unknown) and why in found.reason


class TestAGuessStaysAGuess:
    """An environment variable's default is a guess, and a string or list made from it is one
    too, with its note: ``.split()``, ``.join()`` and the rest made it ``inferred`` (LP-90cq)."""

    NOTE = "environment variable 'M' assumed unset; used its default"

    @pytest.mark.parametrize(
        "expr",
        [
            "A.split(',')",
            "' '.join(A.split(','))",
            "' '.join([m for m in A.split(',')])",
            "' '.join(['x', A])",
            "A.replace('x', 'z')",
            "A.strip()",
            "A.startswith('x')",
            "'{}/dbt'.format(A)",
            "'run {}'.format('x').replace('x', A)",
        ],
    )
    def test_through_each_method(self, tmp_path, expr):
        found = var(tmp_path, f"import os\nA = os.getenv('M', 'x,y')\nx = {expr}\n")
        assert found.conf == "heuristic" and found.notes == (self.NOTE,), found
        if isinstance(found, evaluator.ListV):
            assert all(i.conf == "heuristic" and i.notes == (self.NOTE,) for i in found.items)

    def test_a_literal_is_as_sure_as_before(self, tmp_path):
        found = var(tmp_path, "x = ' '.join('a,b'.split(','))")
        assert found == Const("a b", conf="inferred")


class TestAHelperAModuleOfConstantsCalls:
    """A module read for its constants may work one out with another module's helper; what the
    helper returns is kept when it is data (LP-90cq). One level still: that helper's own imported
    helpers are not followed."""

    HELPERS = textwrap.dedent(
        """
        from deeper import deep

        def norm(name):
            return name.lower().replace(" ", "_")

        def tool(name):
            return SomeTool(name)

        def twice(name):
            return deep(name)
        """
    )

    def files(self, consts_body: str) -> dict[str, str]:
        return {
            "helpers.py": self.HELPERS,
            "deeper.py": "def deep(name):\n    return name * 2\n",
            "consts.py": textwrap.dedent(consts_body),
        }

    def test_its_value_is_kept_when_it_is_data(self, tmp_path):
        body = "from consts import NAMES\nx = NAMES\n"
        consts_body = """
            from helpers import norm
            NAMES = [norm(n) for n in ["Orders", "Order Lines"]]
        """
        assert consts(var(tmp_path, body, files=self.files(consts_body))) == [
            "orders",
            "order_lines",
        ]

    def test_with_a_module_import(self, tmp_path):
        body = "import consts\nx = consts.NAME\n"
        consts_body = "import helpers\nNAME = helpers.norm('My Model')\n"
        found = var(tmp_path, body, files=self.files(consts_body))
        assert isinstance(found, Const) and found.value == "my_model"

    @pytest.mark.parametrize("call", ["tool('a')", "twice('a')"])
    def test_anything_else_stays_a_call(self, tmp_path, call):
        body = "from consts import NAME\nx = NAME\n"
        consts_body = f"from helpers import tool, twice\nNAME = {call}\n"
        found = var(tmp_path, body, files=self.files(consts_body))
        assert not isinstance(found, Const), found


class TestSlicesLengthsAndGrownLists:
    """``trimmed[len("dbt ") :]``, ``name[0]`` and ``MOUNTS.append(...)``, which dms-snowpipe's
    and F1's DAGs use, are worked out (LP-249)."""

    @pytest.mark.parametrize(
        "expr, expected",
        [
            ("'dbt run'[len('dbt ') :]", "run"),
            ("'dbt run'[:3]", "dbt"),
            ("'dbt run'[-3:]", "run"),
            ("'abcdef'[::2]", "ace"),
            ("'abcdef'[1:None]", "bcdef"),
            ("'abc'[0]", "a"),
            ("'abc'[-1]", "c"),
            ("['a', 'b', 'c'][1:]", ["b", "c"]),
            ("['a', 'b', 'c'][::-1]", ["c", "b", "a"]),
            ("len('dbt ')", 4),
            ("len(['a', 'b'])", 2),
            ("len({'a': 1})", 1),
        ],
    )
    def test_known(self, tmp_path, expr, expected):
        found = var(tmp_path, f"x = {expr}")
        if isinstance(expected, list):
            assert consts(found) == expected
        else:
            assert isinstance(found, Const) and found.value == expected, found

    @pytest.mark.parametrize(
        "expr, why",
        [
            ("'abc'[N:]", "bounds are not known"),
            ("'abc'[::0]", "step of 0"),
            ("'abc'[9]", "string index out of range"),
            ("'abc'[True]", "subscript of a non-literal value"),
            ("len(N)", "len() of a value"),
            ("len([*N])", "len() of a value"),
            ("N[1:]", "N"),
        ],
    )
    def test_not_known(self, tmp_path, expr, why):
        found = var(tmp_path, f"import os\nN = os.environ['N']\nx = {expr}\n")
        assert isinstance(found, Unknown) and why in found.reason, found

    def test_a_slice_keeps_what_it_is_cut_from(self, tmp_path):
        found = var(tmp_path, "import os\nA = os.getenv('A', 'dbt run')\nx = A[4:]\n")
        assert found.value == "run" and found.conf == "heuristic" and found.notes  # type: ignore[attr-defined]

    @pytest.mark.parametrize(
        "body, expected",
        [
            ("x = []\nx.append('a')\nx.append('b')\n", ["a", "b"]),
            ("x = ['a']\nx.extend(['b', 'c'])\n", ["a", "b", "c"]),
            ("x = []\nif True:\n    x.append('a')\n", ["a"]),
            ("x = []\nif False:\n    x.append('a')\n", []),
            ("def f():\n    out = []\n    out.append('a')\n    return out\nx = f()\n", ["a"]),
        ],
    )
    def test_a_list_grown(self, tmp_path, body, expected):
        assert consts(var(tmp_path, body)) == expected

    @pytest.mark.parametrize(
        "body, why",
        [
            ("import os\nx = []\nif os.environ['A']:\n    x.append('a')\n", "differs between"),
            ("import os\nx = []\nfor m in os.environ['A']:\n    x.append(m)\n", "for-loop"),
            ("import os\nx = []\nx.extend(os.environ['A'])\n", "extended with a value"),
        ],
    )
    def test_a_list_grown_where_it_is_not_known_how(self, tmp_path, body, why):
        found = var(tmp_path, body)
        assert isinstance(found, Unknown) and why in found.reason, found

    def test_a_list_another_scope_holds_is_as_before(self, tmp_path):
        """Python grows it too, but the scope that runs ``.append`` is not the one that holds it,
        and a helper may be run more than once while it is read."""
        found = var(tmp_path, "x = []\ndef f():\n    x.append('a')\nf()\n")
        assert consts(found) == []

    def test_what_is_appended_is_made_once(self, tmp_path, monkeypatch):
        seen = []
        original = Evaluator.eval

        def counting(self, node, scope, ctx):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "make":
                seen.append(node.lineno)
            return original(self, node, scope, ctx)

        monkeypatch.setattr(Evaluator, "eval", counting)
        var(tmp_path, "def make():\n    return 'a'\nx = []\nx.append(make())\n")
        assert seen == [4]


DATES = (
    "import datetime as dt\nimport time\nimport pendulum\n"
    "from datetime import date, datetime, timedelta\n"
)


class TestADateWorkedOutWhenTheFileIsRead:
    """``date.today().strftime("%Y-%m-%d")``, which My-Spotify-Wrapped puts in a command's
    ``--vars``, is a placeholder, as an environment variable with no default is (LP-ppdq)."""

    @pytest.mark.parametrize(
        "expr",
        [
            'date.today().strftime("%Y-%m-%d")',
            '(date.today() - timedelta(days=7)).strftime("%Y-%m-%d")',
            '(timedelta(hours=1) + datetime.now()).strftime("%Y%m%dT%H%M%S")',
            "dt.datetime.utcnow().isoformat()",
            'datetime.now().isoformat(timespec="seconds")',
            "datetime.now().date().isoformat()",
            "str(date.today())",
            "str(datetime.now().date())",
            'f"{date.today()}"',
            'f"{datetime.now():%Y-%m-%d}"',
            'time.strftime("%Y%m%d")',
            'pendulum.now("UTC").subtract(days=1).to_date_string()',
            'pendulum.today().format("YYYY-MM-DD")',
        ],
    )
    def test_its_text_is_a_placeholder(self, tmp_path, expr):
        found = var(tmp_path, f"{DATES}x = {expr}")
        assert isinstance(found, EnvPath), found
        assert (found.text, found.names) == ("${LP_PARSE_TIME}", ("LP_PARSE_TIME",))
        assert "gives the date or time when the file is read" in found.reason

    def test_in_a_string_it_is_written_where_it_goes(self, tmp_path):
        found = var(tmp_path, DATES + 'x = "run_" + date.today().strftime("%Y") + "_x"')
        assert isinstance(found, EnvPath) and found.text == "run_${LP_PARSE_TIME}_x"

    @pytest.mark.parametrize(
        "expr",
        [
            # its text may hold a blank, which a shell splits on
            'datetime.now().strftime("%Y-%m-%d %H:%M")',
            'datetime.now().strftime("%c")',
            "str(datetime.now())",
            'f"{datetime.now()}"',
            'f"{datetime.now():%d %b}"',
            'datetime.now().isoformat(" ")',
            # a format that is not known
            "datetime.now().strftime(FMT)",
            # a date that is not the one the file is read on
            'datetime(2024, 1, 1).strftime("%Y")',
        ],
    )
    def test_one_that_may_hold_a_blank_is_unknown_as_before(self, tmp_path, expr):
        found = var(tmp_path, f"{DATES}x = {expr}")
        assert isinstance(found, Unknown) and not isinstance(found, EnvPath), found


class TestADictWhoseKeysAreKnown:
    """A dict a loop fills, as one over a manifest's nodes does, can be asked for a key and
    gone over, as Python does (LP-244)."""

    @pytest.mark.parametrize(
        ("expr", "expected"),
        [
            ('"a" in d', True),
            ('"b" in d', False),
            ('"b" not in d', True),
            ('"a" in {"a": 1}', True),
        ],
    )
    def test_a_key_in_it(self, tmp_path, expr, expected):
        found = var(tmp_path, f'd = dict()\nd["a"] = 1\nx = {expr}\n')
        assert found == Const(expected, conf="declared"), found

    def test_a_key_in_one_with_a_key_not_known_is_not_known(self, tmp_path):
        found = var(tmp_path, 'k = f()\nx = "a" in {k: 1}\n')
        assert isinstance(found, Unknown), found

    def test_its_keys_values_and_items(self, tmp_path):
        body = 'd = {"a": 1, "b": 2}\n'
        for name in "kvi":
            (tmp_path / name).mkdir()
        assert consts(var(tmp_path / "k", body + "x = list(d.keys())", files={})) == ["a", "b"]
        assert consts(var(tmp_path / "v", body + "x = list(d.values())", files={})) == [1, 2]
        pairs = var(tmp_path / "i", body + "x = list(d.items())", files={})
        assert [consts(p) for p in pairs.items] == [["a", 1], ["b", 2]]

    def test_those_of_one_with_a_key_not_known_are_not_known(self, tmp_path):
        found = var(tmp_path, "k = f()\nx = list({k: 1}.values())\n")
        assert isinstance(found, Unknown), found

    def test_a_string_of_an_environment_path_and_an_unknown_names_the_unknown(self, tmp_path):
        found = var(tmp_path, 'import os\nH = os.environ["HOME"]\nx = H + y\n')
        assert isinstance(found, Unknown) and not isinstance(found, EnvPath), found
        assert "HOME" not in found.reason, found.reason


class TestADictChangedInPlace:
    """``d.setdefault()``, ``d.update()`` and ``d.pop()`` change a dict whose keys are all known,
    as a constructor changes its ``**kwargs`` (LP-2cd)."""

    def values(self, found) -> dict:
        assert isinstance(found, evaluator.DictV), found
        return {k: v.value for k, v in found.items.items()}  # type: ignore[attr-defined]

    def test_setdefault(self, tmp_path):
        found = var(tmp_path, 'd = {"a": 1}\nd.setdefault("a", 2)\nd.setdefault("b", 3)\nx = d\n')
        assert self.values(found) == {"a": 1, "b": 3}

    def test_what_setdefault_gives(self, tmp_path):
        assert var(tmp_path, 'd = {"a": 1}\nx = d.setdefault("a", 2)\n') == Const(1)

    def test_update(self, tmp_path):
        found = var(tmp_path, 'd = {"a": 1}\nd.update({"a": 2}, b=3)\nx = d\n')
        assert self.values(found) == {"a": 2, "b": 3}

    def test_pop(self, tmp_path):
        found = var(tmp_path, 'd = {"a": 1, "b": 2}\ny = d.pop("a")\nz = d.pop("c", 9)\nx = d\n')
        assert self.values(found) == {"b": 2}
        (tmp_path / "y").mkdir()
        assert var(tmp_path / "y", 'd = {"a": 1}\nx = d.pop("a")\n') == Const(1)

    @pytest.mark.parametrize(
        "change",
        ["d.pop(k, None)", "d.setdefault(k, 1)", "d.update(e)", "d.pop(1, None)"],
    )
    def test_one_not_known_leaves_the_dict_not_known(self, tmp_path, change):
        found = var(tmp_path, f'k = f()\ne = g()\nd = {{"a": 1}}\n{change}\nx = d\n')
        assert isinstance(found, Unknown), found

    def test_a_keyword_only_parameter_is_not_in_its_kwargs(self, tmp_path):
        found = var(tmp_path, "def f(*, a, **kw):\n    return kw\nx = f(a=1, b=2)\n")
        assert self.values(found) == {"b": 2}


class TestAGenerator:
    """A function is a generator for a ``yield`` in its own body only, as Python decides it, so a
    factory that defines a generator and returns it is followed (LP-jd7k)."""

    @staticmethod
    def function(code: str) -> ast.FunctionDef:
        [fn] = ast.parse(textwrap.dedent(code)).body
        assert isinstance(fn, ast.FunctionDef)
        return fn

    @pytest.mark.parametrize(
        "code",
        [
            "def f():\n    yield 1\n",
            "def f():\n    yield from range(3)\n",
            "def f():\n    if x:\n        for y in z:\n            x = yield y\n",
            # What a nested definition's decorators and defaults hold is the outer function's
            "def f():\n    def g(a=(yield)):\n        return a\n",
            "def f():\n    @(yield)\n    def g():\n        return 1\n",
            "def f():\n    h = lambda a=(yield): a\n",
        ],
    )
    def test_a_yield_of_its_own(self, code):
        assert evaluator.is_generator(self.function(code))

    @pytest.mark.parametrize(
        "code",
        [
            "def f():\n    return 1\n",
            "def f():\n    def g():\n        yield 1\n    return g\n",
            "def f():\n    async def g():\n        yield 1\n    return g\n",
            "def f():\n    class C:\n        def g(self):\n            yield 1\n    return C\n",
            "def f():\n    return lambda: (yield)\n",
        ],
    )
    def test_a_yield_of_a_function_defined_in_it(self, code):
        assert not evaluator.is_generator(self.function(code))

    def test_a_factory_of_generators_is_followed(self, tmp_path):
        code = (
            "def factory(name):\n"
            "    def rows():\n"
            "        yield name\n"
            "    return name\n"
            "\n"
            'x = factory("orders")\n'
        )
        found = evaluated(tmp_path, {"a.py": code})
        assert found.scope.vars["x"] == Const("orders")
