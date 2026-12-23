"""The selector engine against real ``dbt ls`` answers recorded on our own fixture project."""

from __future__ import annotations

import copy
import json
import shutil

import pytest
from airflow_support import FIXTURES, SHOP

from lineagepilot_core.readers.common.dbt_commands import RUNS
from lineagepilot_core.readers.common.manifest import manifest_from_dict
from lineagepilot_core.readers.common.selector import (
    COSMOS,
    DAGSTER,
    DBT,
    EAGER,
    INDIRECT,
    SelectorEngine,
    UnsupportedSelector,
    _PathGlob,
    is_selected_node,
    leaf_wildcards,
    parse_spec,
    select,
)
from lineagepilot_core.readers.common.standin import build_standin


def _marking(manifest, default):
    """The manifest of the project whose ``selectors.yml`` marks this selector as its default."""
    if default is None:
        return manifest
    marked = copy.copy(manifest)
    entry = {**manifest.selectors[default], "default": True}
    marked.selectors = {**manifest.selectors, default: entry}
    marked._engine = None
    return marked


def _of(manifest, version=None, selectors=None):
    """The manifest as another dbt wrote it, or with these selectors as well as its own."""
    pinned = copy.copy(manifest)
    if version is not None:
        pinned.metadata = {**manifest.metadata, "dbt_version": version}
    pinned.selectors = {**manifest.selectors}
    for name, definition in (selectors or {}).items():
        pinned.selectors[name] = {"name": name, "definition": definition}
    pinned._engine = None  # its selector engine knows which version it is for
    return pinned


def _cases(answers):
    return [pytest.param(c, id=c["label"]) for c in answers["cases"]]


def test_recorded_answers_come_from_real_dbt(dbt_ls_answers):
    assert dbt_ls_answers["dbt_version"].startswith("1.")
    assert len(dbt_ls_answers["cases"]) >= 20
    assert all(c["dbt_returncode"] == 0 for c in dbt_ls_answers["cases"])


def test_engine_matches_dbt_ls_on_every_supported_expression(shop_manifest, dbt_ls_answers):
    disagreements = []
    for c in _cases_for_no_command(dbt_ls_answers):
        manifest = _marking(shop_manifest, c["default_selector"])
        got = select(manifest, c["select"], c["exclude"], c["selector"])
        if c["label"].startswith("UNSUPPORTED"):
            assert got.unknown, f"{c['label']} must be unknown, not a guess"
            continue
        if got.unknown or sorted(got.ids) != c["dbt_ids"]:
            disagreements.append((c["label"], got.reason, sorted(got.ids or []), c["dbt_ids"]))
    assert disagreements == []


def test_engine_matches_dbt_ls_on_the_tests_of_every_expression(shop_manifest, dbt_ls_answers):
    """For a command that runs tests, as ``dbt test`` does (LP-9329), with each
    ``--indirect-selection`` (LP-ishc)."""
    kinds = set()
    for c in _supported(dbt_ls_answers):
        got = _with_tests(shop_manifest, c)
        assert sorted(got.ids) == c["dbt_ids"], c["label"]
        assert sorted(got.tests) == c["dbt_test_ids"], c["label"]
        kinds |= {shop_manifest.nodes[t].test_type for t in got.tests}
        # Without being asked, a selection has no tests to give
        assert not select(shop_manifest, c["select"], c["exclude"], c["selector"]).tests
    assert kinds == {"generic", "singular", "unit"}


def _cases_for_no_command(answers):
    """The others name one selector in another, which each command selects in its own way."""
    return [c for c in answers["cases"] if c["command"] is None]


def _naming(manifest, answers):
    """The manifest with the selectors that name others, as the dbt that answered wrote them."""
    named = {n: s["definition"] for n, s in answers["naming_selectors"].items()}
    return _of(manifest, answers["dbt_version"], named)


def _assert_naming_answers(manifest, answers):
    """Each case as ``dbt run``, ``dbt test`` or ``dbt build`` selects it (LP-9xqb)."""
    asked = [c for c in answers["cases"] if c["command"]]
    manifest = _naming(manifest, answers)
    for c in asked:
        of = {"runs": RUNS[c["command"]], "tests": c["command"] != "run"}
        got = select(manifest, c["select"], c["exclude"], c["selector"], **of)
        if c["command"] != "test":
            assert sorted(got.ids) == c["dbt_ids"], c["label"]
        assert sorted(got.tests) == c["dbt_test_ids"], c["label"]
    return asked


def test_engine_matches_dbt_ls_on_selectors_that_name_others(shop_manifest, dbt_ls_answers):
    asked = _assert_naming_answers(shop_manifest, dbt_ls_answers)
    assert len(asked) >= 39
    assert {c["command"] for c in asked} == {"run", "test", "build"}


def _with_tests(manifest, case):
    manifest = _marking(manifest, case["default_selector"])
    asked = (case["select"], case["exclude"], case["selector"])
    return select(manifest, *asked, tests=True, indirect=case["indirect_selection"] or EAGER)


def test_each_kind_of_indirect_selection_was_asked_for_and_differs(dbt_ls_answers):
    """So that the answers above test something: what dbt itself said for one selection."""
    cases = {c["label"]: c for c in dbt_ls_answers["cases"]}
    assert {c["indirect_selection"] or EAGER for c in cases.values()} == set(INDIRECT)
    for asked in ("a model that shares a test", "a source and what reads it"):
        sizes = [len(cases[f"{asked}, {i}"]["dbt_test_ids"]) for i in INDIRECT if i != EAGER]
        assert sizes[0] > sizes[2] == 0
    alone = [len(cases[f"parents above, {i}"]["dbt_test_ids"]) for i in INDIRECT if i != EAGER]
    assert alone == [1, 2, 0]


def test_the_default_selector_was_asked_for_and_is_not_everything(dbt_ls_answers):
    """LP-66uw: what dbt itself said, so that the answers above test something."""
    cases = {c["label"]: c["dbt_ids"] for c in dbt_ls_answers["cases"]}
    assert cases["default selector"] == cases["yaml selector union+exclude"]
    assert cases["default selector"] != cases["everything"]
    # Only for a command that selects nothing and excludes nothing
    without = [i for i in cases["everything"] if i != "model.shop.dim_customers"]
    assert cases["default selector, an exclusion alone"] == without


class TestTheDefaultSelector:
    """LP-66uw: what dbt runs when a command selects nothing."""

    def test_it_is_said_to_be_what_runs(self, shop_manifest):
        manifest = _marking(shop_manifest, "nightly")
        got = select(manifest)
        assert got.ids == select(manifest, selector="nightly").ids
        assert got.default == "nightly"
        assert got.notes == ["nothing selected: dbt runs the default selector, 'nightly'"]

    @pytest.mark.parametrize(
        "asked", [{"select": ["fqn:*"]}, {"exclude": ["tag:gone"]}, {"selector": "core_not_python"}]
    )
    def test_not_where_something_is_selected_or_excluded(self, shop_manifest, asked):
        got = select(_marking(shop_manifest, "nightly"), **asked)
        assert got.ids == select(shop_manifest, **asked).ids
        assert got.default is None and got.notes == []

    def test_not_for_a_caller_that_runs_no_dbt_command(self, shop_manifest):
        for by in (COSMOS, DAGSTER):
            got = select(_marking(shop_manifest, "nightly"), by=by)
            assert got.ids == select(shop_manifest).ids and got.default is None

    def test_its_tests_may_be_selected_without_their_nodes(self, shop_manifest):
        manifest = _marking(shop_manifest, "nightly")
        manifest.selectors["nightly"]["definition"] = "test_type:unit"
        got = select(manifest, tests=True)
        assert got.ids == set() and got.alone == got.tests != set()

    @pytest.mark.parametrize("marked", [False, None, "true", 1])
    def test_only_true_marks_one(self, shop_manifest, marked):
        manifest = _marking(shop_manifest, "nightly")
        manifest.selectors["nightly"]["default"] = marked
        assert manifest.default_selector is None
        assert select(manifest).ids == select(shop_manifest).ids

    def test_one_the_engine_does_not_run_is_unknown(self, shop_manifest):
        manifest = _marking(shop_manifest, "nightly")
        manifest.selectors["nightly"]["definition"] = "result:error"
        assert select(manifest).unknown
        assert not select(manifest, ["stg_orders"]).unknown


def _supported(answers):
    cases = _cases_for_no_command(answers)
    return [c for c in cases if not c["label"].startswith("UNSUPPORTED")]


@pytest.fixture(scope="module")
def standin(tmp_path_factory, dbt_ls_answers):
    """The stand-in of the shop whose ``selectors.yml`` also has the selectors that name others,
    as dbt was asked with them (LP-t2zz)."""
    root = tmp_path_factory.mktemp("standin") / "shop"
    shutil.copytree(SHOP, root, ignore=shutil.ignore_patterns("target"))
    naming = dbt_ls_answers["naming_selectors"]
    own = build_standin(str(root)).selectors
    written = "".join(
        f"  - {json.dumps({'name': name, 'definition': s['definition']})}\n"
        for name, s in naming.items()
        if name not in own
    )
    assert written
    path = root / "selectors.yml"
    path.write_text(path.read_text(encoding="utf-8") + written, encoding="utf-8")
    built = build_standin(str(root))
    assert built.approximate and naming.keys() <= built.selectors.keys()
    return built


def test_standin_manifest_matches_dbt_ls_on_our_project(standin, dbt_ls_answers):
    """The approximate stand-in, built from files only, also agrees with dbt on this project,
    its YAML selectors included (LP-t2zz)."""
    bad = []
    for c in _supported(dbt_ls_answers):
        marked = _marking(standin, c["default_selector"])
        got = select(marked, c["select"], c["exclude"], c["selector"])
        if _by_group_or_access(c, standin):
            # Groups and access are dbt's: not in the stand-in, so unknown rather than a guess
            assert got.unknown, c["label"]
            continue
        if got.unknown or sorted(got.ids) != c["dbt_ids"]:
            bad.append(c["label"])
    assert bad == []


def _tested(manifest, tests):
    """What each test tests: the stand-in's tests have IDs of their own."""
    return {tuple(sorted(manifest.parents[t])) for t in tests}


def test_standin_manifest_s_tests_test_what_dbt_s_do(standin, shop_manifest, dbt_ls_answers):
    for c in _supported(dbt_ls_answers):
        if _by_group_or_access(c, standin):
            continue  # the stand-in has no groups or access levels
        if "config.severity:warn" in c["select"]:
            continue  # or severities
        got = _with_tests(standin, c)
        assert _tested(standin, got.tests) == _tested(shop_manifest, c["dbt_test_ids"]), c["label"]


def test_standin_manifest_runs_selectors_that_name_others_as_dbt_does(
    standin, shop_manifest, dbt_ls_answers
):
    """As ``dbt run``, ``dbt test`` and ``dbt build`` select each, by the stand-in's own
    ``selectors.yml`` (LP-t2zz, LP-9xqb)."""
    asked = [c for c in dbt_ls_answers["cases"] if c["command"]]
    assert len(asked) >= 39
    for c in asked:
        of = {"runs": RUNS[c["command"]], "tests": c["command"] != "run"}
        got = select(standin, c["select"], c["exclude"], c["selector"], **of)
        assert not got.unknown, c["label"]
        if c["command"] != "test":
            assert sorted(got.ids) == c["dbt_ids"], c["label"]
        assert _tested(standin, got.tests) == _tested(shop_manifest, c["dbt_test_ids"]), c["label"]


def _by_group_or_access(case: dict, manifest) -> bool:
    """Whether the case selects by group or access, itself or through a YAML selector."""
    named = [manifest.selectors.get(n) for n in (case["selector"], case["default_selector"]) if n]
    specs = [*case["select"], *case["exclude"], *(json.dumps(s["definition"]) for s in named)]
    return any(m in spec for spec in specs for m in ("group", "access"))


def test_selection_notes_mark_approximate_manifests():
    standin = build_standin(str(SHOP))
    got = select(standin, ["stg_orders"])
    assert got.ids == {"model.shop.stg_orders"}
    assert any("approximate" in n for n in got.notes)


@pytest.mark.parametrize(
    "raw, method, args, value",
    [
        ("tag:daily", "tag", [], "daily"),
        ("config.materialized:view", "config", ["materialized"], "view"),
        ("models/staging", "path", [], "models/staging"),
        ("fct_orders.sql", "file", [], "fct_orders.sql"),
        ("2+fct_orders+3", "fqn", [], "fct_orders"),
    ],
)
def test_parse_spec(raw, method, args, value):
    c = parse_spec(raw)
    assert (c.method, c.args, c.value) == (method, args, value)


def test_parse_spec_depths():
    c = parse_spec("2+fct_orders+3")
    assert c.parents and c.parents_depth == 2 and c.children and c.children_depth == 3


@pytest.mark.parametrize("raw", ["@+x", "nosuch:x", "result:error", "config:x"])
def test_unsupported_specs_raise(raw):
    with pytest.raises(UnsupportedSelector):
        parse_spec(raw)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"select": ["resource_type:bogus"]},
        {"select": ["source:a.b.c.d"]},
        {"select": ["path:/abs/path"]},
        {"selector": "missing"},
        {"select": ["selector:missing"]},
        {"select": ["exposure:weekly_report"]},
    ],
)
def test_unsupported_selections_are_unknown_not_empty(shop_manifest, kwargs):
    got = select(shop_manifest, **kwargs)
    assert got.unknown and got.reason


def test_selector_overrides_select_like_dbt(shop_manifest):
    got = select(shop_manifest, ["stg_orders"], ["fct_orders"], "finance_and_children")
    assert "model.shop.fct_orders" in got.ids
    assert any("ignored" in n for n in got.notes)


def test_selector_method_in_cli_string(shop_manifest):
    got = select(shop_manifest, ["selector:upstream_of_ltv"])
    assert "model.shop.customer_ltv" in got.ids


def test_other_resource_types_and_external_nodes():
    data = {
        "metadata": {"project_name": "p"},
        "nodes": {
            "model.p.a": {
                "resource_type": "model",
                "name": "a",
                "package_name": "p",
                "fqn": ["p", "a"],
                "original_file_path": "models/a.sql",
                "depends_on": {"nodes": ["model.q.ext"]},
            },
            "model.q.ext": {
                "resource_type": "model",
                "name": "ext",
                "package_name": "q",
                "fqn": ["q", "ext"],
                "original_file_path": "",
                "depends_on": {"nodes": []},
            },
            "test.p.t": {
                "resource_type": "test",
                "name": "t",
                "package_name": "p",
                "fqn": ["p", "t"],
                "original_file_path": "tests/t.sql",
                "config": {"severity": "WARN"},
                "depends_on": {"nodes": ["model.p.a"]},
            },
        },
        "sources": {},
    }
    m = manifest_from_dict(data)
    assert select(m, ["+a"]).ids == {"model.p.a"}
    assert select(m, ["+a"], include_external=True).ids == {"model.p.a", "model.q.ext"}
    assert select(m, ["config.severity:warn"], resource_types=("test",)).ids == {"test.p.t"}
    assert select(m, ["package:this"], resource_types=None).ids == {"model.p.a", "test.p.t"}


def test_config_booleans_and_lists():
    data = {
        "metadata": {"project_name": "p"},
        "nodes": {
            "model.p.a": {
                "resource_type": "model",
                "name": "a",
                "package_name": "p",
                "fqn": ["p", "a"],
                "original_file_path": "models/a.sql",
                "config": {"contract": {"enforced": True}, "grants": ["x", True]},
                "depends_on": {"nodes": []},
            }
        },
    }
    m = manifest_from_dict(data)
    assert select(m, ["config.contract.enforced:true"]).ids == {"model.p.a"}
    assert select(m, ["config.grants:true"]).ids == {"model.p.a"}
    assert select(m, ["config.grants:false"]).ids == set()
    assert select(m, ["config.missing:x"]).ids == set()


def test_path_glob():
    glob = _PathGlob("models/**/stg_*.sql")
    assert (
        glob.match("models/a/b/stg_x.sql")
        and glob.match("models/stg_x.sql")
        and not glob.match("models/a/x.sql")
        and not glob.match("models/a/bstg_x.sql")
    )
    assert _PathGlob("m/[ab].sql").match("m/a.sql")
    assert _PathGlob("m/[ab.sql").match("m/[ab.sql")
    assert _PathGlob("m/?.sql").match("m/x.sql")
    assert not _PathGlob("m/?.sql").match("m/x/y.sql")
    assert _PathGlob("models/**").match("models/a/b.sql")
    assert _PathGlob("**/b.sql").match("b.sql")


def test_a_hostile_path_glob_is_fast_and_never_raises():
    import time

    path = "models/" + "a" * 250 + "/" + "a" * 250
    started = time.perf_counter()
    for pattern in ("*a*a*a*a*a*a*a*a*b", "**/**/**/**/**/*a*a*a*b", "**/" * 20 + "b"):
        assert not _PathGlob(pattern).match(path)
    assert time.perf_counter() - started < 1
    assert not _PathGlob("m/[z-a].sql").match("m/a.sql")  # an empty range: no error
    m = manifest_from_dict(
        {
            "nodes": {
                "model.p.a": {
                    "resource_type": "model",
                    "name": "a",
                    "fqn": ["p", "a"],
                    "original_file_path": "models/a.sql",
                    "package_name": "p",
                }
            }
        }
    )
    assert select(m, ["path:models/[z-a]*"]).ids == set()


def test_is_selected_node_edges():
    assert not is_selected_node([], "x", False)
    assert not is_selected_node(["p", "a"], "p.a.b", False)
    assert is_selected_node(["p", "m", "v2"], "m", True)
    assert not is_selected_node(["p", "dir", "a"], "p.*.b", False)


def test_yaml_definition_shapes(shop_manifest):
    eng = SelectorEngine(shop_manifest)
    assert eng._definition({"tag": "core"}, 1) == eng.union(["tag:core"])
    assert eng._definition(
        {
            "method": "tag",
            "value": "finance",
            "exclude": [{"method": "fqn", "value": "fct_orders"}],
        },
        1,
    ) == eng.union(["tag:finance"]) - eng.union(["fct_orders"])
    assert eng._definition(
        {"intersection": [{"exclude": ["tag:hourly"]}, "tag:finance"]}, 1
    ) == eng.union(["tag:finance"]) - eng.union(["tag:hourly"])
    for bad in (
        ["not", "a", "dict"],
        {"union": "x"},
        {"method": "tag"},
        {"method": "tag", "value": "x", "weird": 1},
        {"method": "nosuch", "value": "x"},
        {"method": "state", "value": "x"},
        {"method": "tag", "value": "x", "exclude": "y"},
    ):
        with pytest.raises(UnsupportedSelector):
            eng._definition(bad, 1)
    assert eng._definition({"union": []}, 1) == set()
    assert eng._definition({"intersection": []}, 1) == set()
    assert eng._definition(
        {"method": "selector", "value": "nightly"}, 1
    ) == eng.select_yaml_selector("nightly")
    with pytest.raises(UnsupportedSelector):
        eng.select_yaml_selector("nightly", _depth=99)


def test_yaml_selector_without_definition():
    m = manifest_from_dict(
        {"metadata": {"project_name": "p"}, "nodes": {}, "selectors": {"s": {"name": "s"}}}
    )
    assert select(m, selector="s").unknown


class TestSemanticsFollowTheManifestsDbtVersion:
    """dbt 1.10 made a bare wildcard also match a node's leaf name. These answers are real dbt's,
    from scripts/selector_conformance.py, which CI runs on both sides of that change."""

    @pytest.fixture
    def older(self):
        path = FIXTURES / "dbt" / "shop_dbt_ls_1.9.json"
        return json.loads(path.read_text(encoding="utf-8"))

    def test_the_answers_differ_so_this_tests_something(self, older, dbt_ls_answers):
        newer = {c["label"]: c for c in dbt_ls_answers["cases"]}
        differs = {
            c["label"] for c in older["cases"] if c["dbt_ids"] != newer[c["label"]]["dbt_ids"]
        }
        naming = (
            "a named selector and its children",
            "a named selector and one level of parents",
            "a named selector less a model",
            "a named selector with @",
        )
        assert differs == {
            "wildcard prefix",
            *(f"{label}, {command}" for label in naming for command in ("run", "build")),
        }
        # dbt before 1.12 refuses ``selector:`` in --select and --exclude, so it was not asked
        only_newer = newer.keys() - {c["label"] for c in older["cases"]}
        assert only_newer and all(label.startswith("selector: ") for label in only_newer)
        assert older["dbt_version"].startswith("1.9") and dbt_ls_answers["dbt_version"] >= "1.10"

    def test_a_manifest_from_before_1_10_gets_the_older_answers(self, shop_manifest, older):
        manifest = _of(shop_manifest, "1.9.10")
        for case in _cases_for_no_command(older):
            if case["label"].startswith("UNSUPPORTED"):
                continue
            asked = (case["select"], case["exclude"], case["selector"], ("model",))
            marked = _marking(manifest, case["default_selector"])
            assert sorted(select(marked, *asked).ids) == case["dbt_ids"], case["label"]
            tests = _with_tests(manifest, case).tests
            assert sorted(tests) == case["dbt_test_ids"], case["label"]

    def test_so_do_its_selectors_that_name_others(self, shop_manifest, older):
        assert len(_assert_naming_answers(shop_manifest, older)) >= 21

    def test_applying_the_newer_rule_there_would_be_wrong(self, shop_manifest, older):
        wildcard = next(c for c in older["cases"] if c["label"] == "wildcard prefix")
        newer = select(_of(shop_manifest, "1.10.0"), ["stg_*"], [], None, ("model",))
        assert sorted(newer.ids) != wildcard["dbt_ids"]

    @pytest.mark.parametrize(
        ("version", "expected"),
        [
            ("1.9.10", False),
            ("1.8.0", False),
            ("0.21.1", False),
            ("1.10.0", True),
            ("1.12.6", True),
            ("2.0.9", True),  # Fusion
            ("not a version", True),
            (None, True),
        ],
    )
    def test_the_version_gate(self, version, expected):
        assert leaf_wildcards(version) is expected


class TestASelectorThatNamesAnother:
    """LP-9xqb: ``selector`` is a method since dbt 1.12. Before, dbt only put the definition of
    the one that is named in its place. What real dbt answers is in the recorded cases."""

    ORDERS = {"method": "fqn", "value": "fct_orders"}
    BELOW = {"method": "selector", "value": "orders", "children": True}

    def ids(self, manifest, *args, **kwargs):
        got = select(manifest, *args, **kwargs)
        assert not got.unknown, got.reason
        return {uid.removeprefix("model.shop.") for uid in got.ids}

    @pytest.mark.parametrize(
        ("version", "follows"),
        [("1.5.0", False), ("1.11.17", False), ("1.12.0", True), ("2.0.9", True), (None, True)],
    )
    def test_its_children_are_followed_since_1_12(self, shop_manifest, version, follows):
        manifest = _of(shop_manifest, None, {"orders": self.ORDERS, "below": self.BELOW})
        manifest.metadata = {**manifest.metadata, "dbt_version": version}
        below = self.ids(manifest, ["fct_orders+"])
        assert len(below) > 1
        assert self.ids(manifest, selector="below") == (below if follows else {"fct_orders"})

    def test_a_wildcard_names_several(self, shop_manifest):
        some = {"a_1": "fct_orders", "a_2": "stg_orders", "b": "stg_customers"}
        manifest = _of(
            shop_manifest, "1.12.6", {**some, "c": {"method": "selector", "value": "a_*"}}
        )
        assert self.ids(manifest, selector="c") == {"fct_orders", "stg_orders"}
        assert self.ids(manifest, ["selector:a_?"]) == {"fct_orders", "stg_orders"}
        # As a command's --selector, it is one selector's name
        assert "'a_*' not found" in select(manifest, selector="a_*").reason

    @pytest.mark.parametrize(
        ("version", "asked", "reason"),
        [
            ("1.12.6", {"select": ["selector:gone"]}, "'gone' not found"),
            ("1.12.6", {"select": ["selector:gone*"]}, "'gone*' not found"),
            (
                "1.11.17",
                {"select": ["selector:orders"]},
                "only since dbt 1.12, and the manifest is",
            ),
            ("1.11.17", {"exclude": ["selector:orders"]}, "from dbt 1.11.17"),
            ("1.12.6", {"selector": "itself"}, "'itself' names itself"),
            ("1.12.6", {"selector": "round"}, "names itself"),
            ("1.12.6", {"select": ["selector:r*"]}, "names itself"),
        ],
    )
    def test_what_dbt_refuses_is_an_unknown(self, shop_manifest, version, asked, reason):
        manifest = _of(
            shop_manifest,
            version,
            {
                "orders": self.ORDERS,
                "itself": {"method": "selector", "value": "it*", "parents": True},
                "round": {"union": ["orders", {"method": "selector", "value": "about"}]},
                "about": {"method": "selector", "value": "round"},
            },
        )
        got = select(manifest, **asked)
        assert got.unknown and reason in got.reason

    def test_naming_one_twice_is_not_a_circle(self, shop_manifest):
        twice = {"union": [{"method": "selector", "value": "orders"}, self.BELOW]}
        manifest = _of(shop_manifest, "1.12.6", {"orders": self.ORDERS, "twice": twice})
        assert self.ids(manifest, selector="twice") == self.ids(manifest, ["fct_orders+"])

    def test_many_that_each_name_the_one_before_twice_take_no_time(self, shop_manifest):
        chain = {"s0": self.ORDERS}
        for i in range(1, 19):
            named = {"method": "selector", "value": f"s{i - 1}"}
            chain[f"s{i}"] = {"union": [named] * 8}
        assert self.ids(_of(shop_manifest, "1.12.6", chain), selector="s18") == {"fct_orders"}

    @pytest.mark.parametrize(
        ("command", "models", "left_out"),
        [("run", set(), True), ("build", set(), True), (None, {"stg_orders"}, False)],
    )
    def test_only_what_the_command_runs_is_followed(self, shop_manifest, command, models, left_out):
        """``dbt run`` runs no source, so a selector that picks sources has no children for it."""
        raw = {"method": "source", "value": "raw"}
        below = {"method": "selector", "value": "raw", "children": True, "children_depth": 1}
        manifest = _of(shop_manifest, "1.12.6", {"raw": raw, "below": below})
        got = select(manifest, selector="below", runs=RUNS.get(command))
        assert {f"model.shop.{m}" for m in models} <= got.ids and bool(got.ids) == bool(models)
        assert [n for n in got.notes if "follows its parents and children from only" in n] == (
            got.notes if left_out else []
        )
        assert len(got.notes) == int(left_out)
        # Not where dbt picks the sources itself, and not in Fusion
        assert select(manifest, ["source:raw+1"], runs=RUNS.get(command)).notes == []
        fusion = select(
            _of(shop_manifest, "2.0.9", {"raw": raw, "below": below}),
            selector="below",
            runs=RUNS.get(command),
        )
        assert "model.shop.stg_orders" in fusion.ids and fusion.notes == []

    def test_dbt_test_runs_the_tests_of_the_one_it_names_alone(self, shop_manifest):
        manifest = _of(shop_manifest, "1.12.6", {"orders": self.ORDERS, "below": self.BELOW})
        alone = select(manifest, ["fct_orders"], tests=True, runs=RUNS["test"])
        got = select(manifest, selector="below", tests=True, runs=RUNS["test"])
        assert got.tests == alone.tests != set()
        assert "model.shop.fct_orders" in got.ids and got.alone == set()
        # dbt build runs its models, and so follows them
        built = select(manifest, selector="below", tests=True, runs=RUNS["build"])
        assert built.tests > got.tests and built.ids > got.ids

    def test_a_cautious_test_needs_both_its_models_from_what_dbt_test_kept(self, shop_manifest):
        """dbt test keeps no model of the one that is named, so a test it shares with another part
        still waits for it. dbt build keeps the model, and runs that test."""
        shared = ["fct_orders", "dim_customers"]
        manifest = _of(shop_manifest, "1.12.6", {"orders": self.ORDERS})
        asked = ["selector:orders", "dim_customers"]
        whole = select(manifest, shared, tests=True, indirect="cautious").tests
        built = select(manifest, asked, tests=True, indirect="cautious", runs=RUNS["build"]).tests
        tested = select(manifest, asked, tests=True, indirect="cautious", runs=RUNS["test"]).tests
        assert tested < built == whole

    def test_fusion_adds_the_tests_of_the_parents_it_follows(self, shop_manifest):
        asked = {"select": ["1+selector:ltv"], "tests": True, "runs": RUNS["build"]}
        named = {"ltv": {"method": "fqn", "value": "customer_ltv"}}
        core, fusion = (select(_of(shop_manifest, v, named), **asked) for v in ("1.12.6", "2.0.9"))
        assert core.ids == fusion.ids and core.tests < fusion.tests
        written = select(shop_manifest, ["1+customer_ltv"], tests=True)
        assert fusion.tests == written.tests

    def test_an_exclude_beside_a_method_in_a_union(self, shop_manifest):
        """dbt Core takes the ``exclude`` alone, as the union's, and Fusion takes the part whole."""
        part = {"method": "tag", "value": "finance", "exclude": ["fqn:fct_orders"]}
        named = {"less": {"union": [part, "stg_customers"]}}
        finance = self.ids(shop_manifest, ["tag:finance"]) - {"fct_orders"}
        for version in ("1.9.10", "1.12.6"):
            assert self.ids(_of(shop_manifest, version, named), selector="less") == {
                "stg_customers"
            }
        fusion = _of(shop_manifest, "2.0.9", named)
        assert self.ids(fusion, selector="less") == {"stg_customers", *finance}
        # Before 1.12 the manifest has this for a part that names another selector, too
        both = {**named, "part": part}
        older = _of(shop_manifest, "1.9.10", both)
        assert self.ids(older, selector="less") == {"stg_customers", *finance}
        assert self.ids(older, selector="less", by=DAGSTER) == {"stg_customers"}
        assert self.ids(_of(shop_manifest, "1.12.6", both), selector="less") == {"stg_customers"}

    def test_cosmos_puts_the_one_it_names_in_its_place(self, shop_manifest):
        manifest = _of(shop_manifest, "1.12.6", {"orders": self.ORDERS, "below": self.BELOW})
        assert self.ids(manifest, selector="below", by=COSMOS) == {"fct_orders"}
        refused = select(manifest, ["selector:orders"], by=COSMOS)
        assert refused.reason == "'selector:orders': selector is not a method that Cosmos can use"

    def test_dagster_cannot_run_one_since_1_12(self, shop_manifest):
        named = {"orders": self.ORDERS, "below": self.BELOW}
        older = _of(shop_manifest, "1.11.17", named)
        assert self.ids(older, selector="below", by=DAGSTER) == {"fct_orders"}
        got = select(_of(shop_manifest, "1.12.6", named), selector="below", by=DAGSTER)
        assert got.reason == "'selector:orders': selector is not a method that dagster-dbt can use"
        assert self.ids(older, selector="orders", by=DAGSTER) == {"fct_orders"}
        assert self.ids(older, selector="below", by=DBT) == {"fct_orders"}

    def test_a_name_as_long_as_a_book_is_not_matched(self, shop_manifest):
        for method in ("selector", "fqn"):
            named = {"long": {"method": method, "value": "*a" * 600}}
            assert (
                "longer than" in select(_of(shop_manifest, "1.12.6", named), selector="long").reason
            )


class TestWhatIsWorkedOutOnce:
    NAMES = (
        "stg_customers",
        "fct_orders",
        "fct_revenue",
        "fct_revenue.v1",
        "fct_revenue.v2",
        "fct_revenue_v1",
        "fct_revenue_v2",
        "shop",
        "marts",
        "staging",
        "marts.finance",
        "shop.staging",
        "shop.staging.stg_orders",
        "shop.marts.finance.fct_orders",
        "finance.fct_orders",
        "nothing_called_this",
        "shop.nothing",
    )

    @pytest.mark.parametrize("name", NAMES)
    def test_the_names_index_says_what_the_definition_says(self, shop_manifest, name):
        by_definition = {
            n.unique_id
            for n in shop_manifest.nodes.values()
            if n.resource_type != "source"
            and n.fqn
            and (
                is_selected_node(n.fqn, name, n.version is not None)
                or is_selected_node(n.fqn[1:], name, n.version is not None)
            )
        }
        assert SelectorEngine(shop_manifest)._select_by(parse_spec(name)) == by_definition

    def test_a_manifest_has_one_engine(self, shop_manifest):
        first = shop_manifest.selector_engine(SelectorEngine)
        assert shop_manifest.selector_engine(SelectorEngine) is first
        select(shop_manifest, ["stg_customers"])
        assert ("fqn", (), "stg_customers") in first._methods

    def test_what_is_kept_cannot_be_changed_by_a_later_selection(self, shop_manifest):
        first = select(shop_manifest, ["stg_customers+"]).ids
        select(shop_manifest, ["stg_customers"], ["stg_customers"])
        assert select(shop_manifest, ["stg_customers+"]).ids == first


def test_only_dbt_runs_by_selectors_yml(shop_manifest):
    """dbt reads the file when the command runs, and Cosmos and dagster-dbt the manifest's copy,
    which dbt's partial parse leaves as it was when only the file changed (LP-pwr6)."""
    written = copy.copy(shop_manifest)
    written._engine = None
    entry = {"name": "finance_and_children", "definition": "stg_orders"}
    written.selectors_yml = {**shop_manifest.selectors, "finance_and_children": entry}
    got = select(written, selector="finance_and_children")
    assert got.ids == {"model.shop.stg_orders"}
    assert [n.split(":")[0] for n in got.notes] == ["YAML selector 'finance_and_children'"]
    for by in (COSMOS, DAGSTER):
        theirs = select(written, selector="finance_and_children", by=by)
        assert theirs.ids == select(shop_manifest, selector="finance_and_children", by=by).ids
        assert "model.shop.fct_orders" in theirs.ids and theirs.notes == []


class TestTheKindTheCommandSays:
    """dbt Fusion takes the kind of indirect selection that the command, or its environment,
    says over a YAML selector's own, and dbt Core keeps the selector's. Both were run on one
    project, with each kind said each way (dbt 2.0.9 and 1.12.6, LP-7747)."""

    ORDERS = "test.shop.not_null_fct_orders_order_id.4e687af8d0"
    SHARED = {
        "test.shop.assert_orders_have_payments",
        "test.shop.relationships_fct_orders_customer_id__customer_id__ref_dim_customers_.d5636051d4",
    }
    NAMED = {
        "alone": {"method": "fqn", "value": "fct_orders", "indirect_selection": "empty"},
        "eager": {"method": "fqn", "value": "fct_orders", "indirect_selection": "eager"},
        "parts": {
            "union": [
                {"method": "fqn", "value": "fct_orders", "indirect_selection": "empty"},
                "stg_payments",
            ]
        },
    }

    def picked(self, manifest, version, selector, indirect=EAGER, told=True):
        got = select(
            _of(manifest, version, self.NAMED),
            selector=selector,
            tests=True,
            indirect=indirect,
            told=told,
        )
        assert not got.unknown, got.reason
        return {t for t in got.tests if not t.startswith("unit_test.")}

    @pytest.mark.parametrize("version", ["2.0.9", "1.12.6"])
    def test_said_by_nobody_it_is_the_selectors(self, shop_manifest, version):
        assert self.picked(shop_manifest, version, "alone", told=False) == set()
        assert self.ORDERS in self.picked(shop_manifest, version, "eager", "empty", told=False)

    def test_fusion_takes_the_commands(self, shop_manifest):
        assert self.picked(shop_manifest, "2.0.9", "alone") == {self.ORDERS, *self.SHARED}
        assert self.picked(shop_manifest, "2.0.9", "eager", "empty") == set()
        assert self.picked(shop_manifest, "2.0.9", "alone", "cautious") == {self.ORDERS}

    def test_core_keeps_the_selectors(self, shop_manifest):
        assert self.picked(shop_manifest, "1.12.6", "alone") == set()
        assert self.ORDERS in self.picked(shop_manifest, "1.12.6", "eager", "empty")

    def test_a_part_that_says_none_takes_the_commands_in_both(self, shop_manifest):
        fusion = self.picked(shop_manifest, "2.0.9", "parts")
        core = self.picked(shop_manifest, "1.12.6", "parts")
        assert self.ORDERS in fusion and self.ORDERS not in core
        assert core and core < fusion

    def test_selectors_yml_as_the_manifest_has_it_is_not_said_to_differ(self, shop_manifest):
        """selectors.yml's selector is compared with the manifest's copy under the kind the command
        says, which dbt Fusion takes over the selector's own, as dbt runs it (LP-pwr6)."""
        fusion = _of(shop_manifest, "2.0.9", self.NAMED)
        fusion.selectors_yml = copy.deepcopy(fusion.selectors)
        got = select(fusion, selector="alone", tests=True, indirect=EAGER, told=True)
        assert not got.unknown, got.reason
        assert self.ORDERS in got.tests
        assert not any("selectors.yml" in note for note in got.notes), got.notes

    def test_dagster_picks_as_dbt_core_does(self, shop_manifest):
        got = select(
            _of(shop_manifest, "2.0.9", self.NAMED),
            selector="alone",
            tests=True,
            told=True,
            by=DAGSTER,
        )
        assert got.unknown or not got.tests & {self.ORDERS, *self.SHARED}

    def test_cosmos_reads_no_kind_in_a_selector(self, shop_manifest):
        """Cosmos's parser makes the selector statements, as RenderConfig(select=...) gives them,
        and reads no indirect_selection in it, so the tests are of the kind it is given
        (LP-ao9g)."""
        got = select(
            _of(shop_manifest, "2.0.9", self.NAMED),
            selector="alone",
            tests=True,
            told=True,
            by=COSMOS,
        )
        assert not got.unknown, got.reason
        assert {self.ORDERS, *self.SHARED} <= got.tests


class TestCosmosFromAManifest:
    """Given a manifest, Cosmos parses its YAML selectors itself, and renders what that gives,
    where it differs from what dbt runs (LP-ao9g)."""

    LESS = {
        "method": "tag",
        "value": "finance",
        "exclude": [{"method": "fqn", "value": "fct_orders"}],
    }

    def ids(self, manifest, name, by):
        got = select(manifest, selector=name, by=by)
        assert not got.unknown, got.reason
        return {uid.removeprefix("model.shop.") for uid in got.ids}

    def test_a_named_selector_in_a_union_loses_its_exclude(self, shop_manifest):
        named = {"method": "selector", "value": "less"}
        union = {"union": [named, {"method": "fqn", "value": "stg_customers"}]}
        manifest = _of(shop_manifest, "1.12.6", {"less": self.LESS, "more": union})
        dbt = self.ids(manifest, "more", DBT)
        cosmos = self.ids(manifest, "more", COSMOS)
        assert "fct_orders" not in dbt and cosmos == dbt | {"fct_orders"}

    def test_a_union_in_an_intersection_is_intersected(self, shop_manifest):
        inner = {
            "union": [
                {"method": "fqn", "value": "fct_orders"},
                {"method": "tag", "value": "finance"},
            ]
        }
        both = {"intersection": [inner, {"method": "tag", "value": "finance"}]}
        manifest = _of(shop_manifest, "1.12.6", {"both": both})
        assert self.ids(manifest, "both", COSMOS) < self.ids(manifest, "both", DBT)

    def test_what_cosmos_fails_on_is_unknown(self, shop_manifest):
        manifest = _of(
            shop_manifest,
            "1.12.6",
            {
                "deep": {
                    "method": "fqn",
                    "value": "fct_orders",
                    "parents": True,
                    "parents_depth": "2",
                }
            },
        )
        got = select(manifest, selector="deep", by=COSMOS)
        assert got.unknown and "Cosmos cannot parse the YAML selector 'deep'" in got.reason
        assert "and the DAG does not load" in got.reason
        assert not select(manifest, selector="deep").unknown

    def test_a_selector_it_reads_as_dbt_does(self, shop_manifest):
        for name in ("finance_and_children", "upstream_of_ltv", "core_not_python"):
            assert self.ids(shop_manifest, name, COSMOS) == self.ids(shop_manifest, name, DBT), name
