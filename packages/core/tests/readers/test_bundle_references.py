"""A Databricks bundle's ``${...}`` references, as the Databricks CLI 1.28.0 fills them in (LP-96p).

The syntax cases are our own. The CLI's ``libs/dyn/dynvar/testdata/reference_vectors.json`` at
``v1.28.0`` was checked too, and agrees, 55 of 55; it is under the Databricks License, so it is not
copied here.
"""

from __future__ import annotations

import datetime
import time

import pytest

from lineagepilot_core.readers.common import bundle_references
from lineagepilot_core.readers.common.bundle_references import (
    BundleReferences,
    Unfilled,
    find_references,
    path_parts,
    unescape,
)
from lineagepilot_core.readers.common.categories import UnknownCategory


class TestSyntax:
    @pytest.mark.parametrize(
        ("text", "paths"),
        [
            ("${var.x}", ["var.x"]),
            ("${bundle.name}-${bundle.target}", ["bundle.name", "bundle.target"]),
            ("${resources.jobs.my-job.id}", ["resources.jobs.my-job.id"]),
            ("${var.a__b--c_-d}", ["var.a__b--c_-d"]),
            ("${_private.__x}", ["_private.__x"]),
            ("${var.café.naïve}", ["var.café.naïve"]),
            ("${var.作业2}", ["var.作业2"]),
            ("${var.list[0]}", ["var.list[0]"]),
            ("${var.list[0][12].field}", ["var.list[0][12].field"]),
            ("${tasks[3]}", ["tasks[3]"]),  # one name may have indexes too
            ("x ${a.b} y", ["a.b"]),
        ],
    )
    def test_what_is_a_reference(self, text, paths):
        assert [r.path for r in find_references(text)] == paths

    @pytest.mark.parametrize(
        "text",
        [
            "${var.x-}",  # a name ends in a letter or number
            "${var._x_}",
            "${var.-x}",
            "${var.1x}",  # and starts with a letter, after any _
            "${var.x.}",
            "${var..x}",
            "${a[0].b}",  # indexes on the first name end the path
            "${var.x[a]}",
            "${var.x",
            "$var.x",
            "{var.x}",
            "${var.x 1}",
            "${var.🙂}",
            "${}",
            "",
        ],
    )
    def test_what_is_not(self, text):
        assert find_references(text) == []

    def test_a_reference_after_a_dollar_is_escaped(self):
        assert find_references("$${var.x}") == []
        assert [r.path for r in find_references("$${a.b} ${c.d}")] == ["c.d"]
        assert unescape("$${a.b} ${c.d}") == "${a.b} ${c.d}"

    def test_a_path_in_parts(self):
        assert path_parts("var.list[0][12].field") == ("var", "list", 0, 12, "field")
        assert path_parts("bundle.name") == ("bundle", "name")

    def test_the_pattern_cannot_backtrack(self):
        hostile = "${" + "a-" * 50_000 + "!"
        start = time.perf_counter()
        assert find_references(hostile * 3) == []
        assert time.perf_counter() - start < 1


CONFIG = {
    "bundle": {"name": "shop", "target": "dev"},
    "variables": {
        "catalog": {"default": "main"},
        "schema": {"default": "${var.catalog}_${bundle.target}"},
        "threads": {"default": 4},
        "full": {"default": True},
        "ratio": {"default": 1.5},
        "models": {"default": ["orders", "${var.catalog}"]},
        "cluster": {"type": "complex", "default": {"spark_version": "15.4", "nodes": [1, 2]}},
        "warehouse": {"lookup": {"warehouse": "Shared"}},
        "required": {"description": "given at deploy"},
        "escaped": {"default": "$${var.catalog}"},
    },
    "resources": {
        "jobs": {"nightly": {"name": "Nightly ${bundle.target}"}},
        "pipelines": {"ingest": {"catalog": "${var.catalog}", "schema": "raw"}},
    },
}


def fill(value, config=CONFIG):
    return BundleReferences(config).fill(value)


class TestFilling:
    def test_a_variable_is_its_default_with_its_own_references_filled_in(self):
        filled = fill("dbt run --target ${bundle.target} --vars '{schema: ${var.schema}}'")
        assert filled.value == "dbt run --target dev --vars '{schema: main_dev}'"
        assert filled.unfilled == []
        assert filled.variables == ["schema", "catalog"]

    def test_a_value_of_one_reference_keeps_its_type(self):
        assert fill("${var.threads}").value == 4
        assert fill("${var.full}").value is True
        assert fill("${var.models}").value == ["orders", "main"]
        assert fill("${var.cluster}").value == {"spark_version": "15.4", "nodes": [1, 2]}
        assert fill("${var.cluster.nodes[1]}").value == 2
        assert fill("${variables.cluster.value.spark_version}").value == "15.4"
        assert fill("${variables.threads.default}").value == 4  # the configuration's, as written

    def test_inside_a_string_a_value_is_written_as_go_writes_it(self):
        assert (
            fill("--threads ${var.threads} --full ${var.full}").value == "--threads 4 --full true"
        )
        assert fill("x${var.ratio}").value == "x1.5"

    @pytest.mark.parametrize(
        ("number", "text"),
        [
            (100.0, "100"),
            (1e6, "1e+06"),
            (1234567.0, "1.234567e+06"),
            (123456.5, "123456.5"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (-2.5, "-2.5"),
            (0.0, "0"),
            (float("inf"), "+Inf"),
            (float("nan"), "NaN"),
        ],
    )
    def test_a_float_as_go_writes_it(self, number, text):
        config = {"variables": {"n": {"default": number}}}
        assert fill("${var.n}!", config).value == f"{text}!"

    def test_a_value_of_another_type_is_its_text(self):
        config = {"variables": {"day": {"default": datetime.date(2026, 12, 14)}}}
        assert fill("--vars day:${var.day}", config).value == "--vars day:2026-12-14"
        # A null is Go's <nil>, as the CLI writes it
        assert fill("v=${bundle.x}", {"bundle": {"x": None}}).value == "v=<nil>"

    def test_a_list_or_mapping_cannot_go_inside_a_string(self):
        filled = fill("x ${var.models}")
        assert filled.value == "x ${var.models}"
        assert filled.unfilled == [
            Unfilled("${var.models}", "a list or mapping cannot be put inside a string")
        ]

    def test_resources_and_the_bundle_are_followed_within_the_configuration(self):
        filled = fill(["${resources.jobs.nightly.name}", "${resources.pipelines.ingest.catalog}"])
        assert filled.value == ["Nightly dev", "main"]
        assert fill({"k": "${bundle.name}"}).value == {"k": "shop"}

    @pytest.mark.parametrize(
        ("text", "reason"),
        [
            ("${var.warehouse}", "looked up in the workspace"),
            ("${var.required}", "has no default"),
            ("${var.nothing}", "no variable 'nothing' is defined"),
            ("${var.cluster.memory}", "no such field"),
            ("${resources.jobs.nightly.id}", "Databricks does, when the bundle is deployed"),
            ("${bundle.git.commit}", "the Databricks CLI does, when it deploys"),
            ("${variables.nothing.default}", "has no such value"),
            ("${workspace.file_path}", "the workspace's"),
            ("${workspace.current_user.userName}", "the workspace's"),
            ("${artifacts.wheel.path}", "an artifact's"),
            ("${foo.bar}", "leaves it as written"),
        ],
    )
    def test_what_is_known_only_when_the_bundle_is_deployed_is_left_as_written(self, text, reason):
        filled = fill(f"cd {text} && dbt run")
        assert filled.value == f"cd {text} && dbt run"
        [unfilled] = filled.unfilled
        assert unfilled.reference == text and reason in unfilled.reason
        assert unfilled.category is UnknownCategory.NOT_LITERAL

    def test_one_reference_unfilled_leaves_the_others_filled(self):
        filled = fill("${bundle.target}/${workspace.root_path}/${var.catalog}")
        assert filled.value == "dev/${workspace.root_path}/main"
        assert [u.reference for u in filled.unfilled] == ["${workspace.root_path}"]

    def test_an_escaped_reference_reaches_databricks_as_written(self):
        assert fill("$${var.catalog} ${var.catalog}").value == "${var.catalog} main"
        # Taken from a variable, it stays escaped until the end: it is never filled in
        assert fill("${var.escaped}").value == "${var.catalog}"

    def test_a_cycle_is_left_as_written(self):
        config = {"variables": {"a": {"default": "${var.b}"}, "b": {"default": "x${var.a}"}}}
        filled = fill("${var.a}", config)
        assert filled.value == "x${var.a}"
        assert [u.reason for u in filled.unfilled] == ["refers to itself: var.a -> var.b -> var.a"]

    def test_each_reference_is_looked_up_once(self, monkeypatch):
        resolver = BundleReferences(CONFIG)
        looked = []
        lookup = resolver._lookup
        monkeypatch.setattr(
            resolver, "_lookup", lambda r, out: looked.append(r.path) or lookup(r, out)
        )
        assert resolver.fill(["${var.schema}", "${var.schema}"]).value == ["main_dev", "main_dev"]
        assert resolver.fill("${var.catalog}").value == "main"
        assert looked == ["var.schema", "var.catalog", "bundle.target"]


class TestBounds:
    def test_a_reference_keeps_each_of_its_unknowns_and_variables_once(self):
        """Ten references to a variable that holds ten more, eight times: 10^8 copies before."""
        config = {"variables": {"v0": {"default": ["${var.missing}"] * 10}}}
        for n in range(1, 9):
            config["variables"][f"v{n}"] = {"default": [f"${{var.v{n - 1}}}"] * 10}
        resolver = BundleReferences(config)
        start = time.perf_counter()
        filled = resolver.fill("${var.v8}")
        assert time.perf_counter() - start < 10
        # v5 would hold 1,111,111 values: v4 is kept as written in it, and v5 in v6
        assert [u.reference for u in filled.unfilled] == [
            "${var.missing}",
            "${var.v4}",
            "${var.v5}",
        ]
        assert filled.variables == [f"v{n}" for n in range(8, -1, -1)]
        # At most a variable and an unknown for each level below a reference
        assert max(len(u) + len(names) for *_, u, names in resolver._found.values()) <= 2 * 9

    def test_references_to_lists_of_references_cannot_grow_without_end(self, monkeypatch):
        """A "billion laughs" through variables, as YAML's aliases are one (safe_yaml)."""
        monkeypatch.setattr(bundle_references, "MAX_NODES", 1_000)
        config = {"variables": {"v0": {"default": ["x"] * 10}}}
        for n in range(1, 8):
            config["variables"][f"v{n}"] = {"default": [f"${{var.v{n - 1}}}"] * 10}
        start = time.perf_counter()
        resolver = BundleReferences(config)
        filled = resolver.fill("${var.v7}")
        # Counted, not timed (LP-g8p1): each reference keeps what it gives once, so the work is
        # the references', not ten times their children's at each level. The time is a backstop
        # for an expansion with no bound at all, which takes minutes, on any machine
        kept = [len(unfilled) + len(names) for _, _, unfilled, names in resolver._found.values()]
        assert max(kept) <= 2 * 8  # at most a variable and an unknown for each level below
        assert time.perf_counter() - start < 10
        # Where a value would pass the bound, what it refers to is kept as written
        assert bundle_references._size(filled.value) <= 1_000
        assert {u.category for u in filled.unfilled} == {UnknownCategory.LIMIT}
        assert "${var.v2}" in {u.reference for u in filled.unfilled}
        assert fill("${var.v1}", config).value == [["x"] * 10] * 10  # 111 values: within it
        assert fill("${var.v2}", config).value == "${var.v2}"  # 1,111: kept as written

    def test_past_the_bound_a_mapping_or_list_is_kept_as_written(self, monkeypatch):
        monkeypatch.setattr(bundle_references, "MAX_NODES", 50)
        config = {"variables": {"big": {"default": ["x"] * 30}}}
        value = [{"a": ["${var.big}"]}, {"b": ["${var.big}", "${var.big}"]}]
        filled = fill(value, config)
        assert filled.value == [{"a": [["x"] * 30]}, {"b": ["${var.big}", "${var.big}"]}]
        assert [(u.reference, u.category) for u in filled.unfilled] == [
            ("${var.big}", UnknownCategory.LIMIT)
        ]

    def test_a_string_that_would_grow_past_its_bound_is_kept(self, monkeypatch):
        monkeypatch.setattr(bundle_references, "MAX_TEXT", 1_000)
        config = {"variables": {"v0": {"default": "x" * 10}}}
        for n in range(1, 12):
            config["variables"][f"v{n}"] = {"default": f"${{var.v{n - 1}}}" * 4}
        filled = fill("${var.v11}", config)
        assert len(filled.value) <= 1_000
        assert (
            Unfilled(
                "${var.v3}",
                "filled in, the value would be longer than 1000 characters",
                UnknownCategory.LIMIT,
            )
            in filled.unfilled
        )
        assert fill("${var.v3}", config).value == "x" * 640

    def test_the_work_for_one_configuration_is_capped(self, monkeypatch):
        monkeypatch.setattr(bundle_references, "MAX_WORK", 100)
        resolver = BundleReferences({"variables": {"a": {"default": "y" * 60}}})
        assert resolver.fill("${var.a}!").value == "y" * 60 + "!"
        filled = resolver.fill("${var.a}?")
        assert filled.value == "${var.a}?"
        assert "more work than the reader's limit" in filled.unfilled[0].reason

    def test_a_long_chain_stops_at_the_depth_bound(self, monkeypatch):
        monkeypatch.setattr(bundle_references, "MAX_DEPTH", 5)
        config = {"variables": {f"v{n}": {"default": f"${{var.v{n + 1}}}"} for n in range(10)}}
        config["variables"]["v10"] = {"default": "end"}
        filled = fill("${var.v0}", config)
        assert filled.value == "${var.v5}"
        assert filled.unfilled[0].category is UnknownCategory.LIMIT
        assert fill("${var.v6}", config).value == "end"
