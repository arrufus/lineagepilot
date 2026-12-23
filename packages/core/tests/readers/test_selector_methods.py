"""The selector methods Phase 10's readers need (task 10.3, S2, LP-nrk): ``group:``, ``access:``,
``version:`` and ``test_type:`` (LP-9329), which the manifest answers, and ``state:modified``, the
usual selection in CI, which is what changed. Real dbt's answers on the shop fixture are in
test_selector.py, from scripts/selector_conformance.py; these cover what that project has no
example of."""

from __future__ import annotations

from pathlib import Path

import pytest

from lineagepilot_core.readers.common.manifest import manifest_from_dict
from lineagepilot_core.readers.common.selector import (
    NeedsChanges,
    SelectorEngine,
    UnsupportedSelector,
    select,
)
from lineagepilot_core.readers.common.standin import build_standin


def node(uid: str, *, parents=(), version=None, latest=None, **raw) -> dict:
    kind, package, *rest = uid.split(".")
    name = rest[0]
    return {
        "unique_id": uid,
        "resource_type": kind,
        "name": name,
        "package_name": package,
        "fqn": [package, name] + ([f"v{version}"] if version is not None else []),
        "original_file_path": f"models/{name}.sql",
        "depends_on": {"nodes": list(parents)},
        "version": version,
        "latest_version": latest,
        **raw,
    }


@pytest.fixture
def manifest():
    nodes = [
        node("model.p.a", config={"group": "finance"}, access="public"),
        node("model.p.b", config={"group": "fin_ops"}, access="protected", parents=["model.p.a"]),
        node("model.p.c", config={"group": None}, access="private", parents=["model.p.b"]),
        node("model.p.m.v1", version=1, latest=2),
        node("model.p.m.v2", version=2, latest=2),
        node("model.p.m.v3", version=3, latest=2),
        # dbt reads a version of 0 as no version, for old and prerelease
        node("model.p.z.v0", version=0, latest=1),
        node("model.p.t.va", version="a", latest="b"),
        node("model.p.t.vb", version="b", latest="b"),
        node("seed.p.s", config={"group": "finance"}, access="public"),
        node("test.p.not_null_a", config={"group": "finance"}, parents=["model.p.a"]),
    ]
    raw = {
        "metadata": {"project_name": "p", "dbt_version": "1.12.6"},
        "nodes": {n["unique_id"]: n for n in nodes},
        "sources": {
            "source.p.raw.orders": node("source.p.raw.orders", config={"group": "finance"})
        },
        "metrics": {"metric.p.revenue": node("metric.p.revenue", config={"group": "finance"})},
        "selectors": {
            "ci": {"definition": {"method": "state", "value": "modified", "children": True}},
            "finance": {"definition": {"method": "group", "value": "finance"}},
        },
    }
    return manifest_from_dict(raw)


def ids(manifest, *select_, exclude=(), changed=None, types=None) -> set[str] | None:
    return select(manifest, list(select_), list(exclude), None, types, changed=changed).ids


class TestGroup:
    def test_the_nodes_and_metrics_in_a_group(self, manifest):
        assert ids(manifest, "group:finance") == {
            "model.p.a",
            "seed.p.s",
            "test.p.not_null_a",
            "metric.p.revenue",
        }

    def test_its_name_is_a_wildcard(self, manifest):
        assert ids(manifest, "group:fin*", types=("model",)) == {"model.p.a", "model.p.b"}

    def test_a_yaml_selector_and_the_graph(self, manifest):
        assert select(manifest, selector="finance").ids == {"model.p.a"}
        assert ids(manifest, "group:fin_ops+", types=("model",)) == {"model.p.b", "model.p.c"}


class TestAccess:
    def test_models_only(self, manifest):
        assert ids(manifest, "access:public") == {"model.p.a"}
        assert ids(manifest, "access:protected") == {"model.p.b"}
        assert ids(manifest, "access:private") == {"model.p.c"}

    def test_a_level_dbt_does_not_have_selects_nothing_as_in_dbt(self, manifest):
        assert ids(manifest, "access:Public") == set()


class TestVersion:
    def test_latest_old_prerelease_and_none(self, manifest):
        assert ids(manifest, "version:latest") == {"model.p.m.v2", "model.p.t.vb"}
        assert ids(manifest, "version:old") == {"model.p.m.v1", "model.p.t.va"}
        assert ids(manifest, "version:prerelease") == {"model.p.m.v3"}
        assert ids(manifest, "version:none") == {"model.p.a", "model.p.b", "model.p.c"}

    def test_a_kind_dbt_does_not_have(self, manifest):
        got = select(manifest, ["version:newest"])
        assert got.unknown and "latest, prerelease, old or none" in (got.reason or "")


class TestTestType:
    """What the manifest's dbt says each type is, and the tests of a selection (LP-9329)."""

    def manifest(self, schema="v12", selectors=None):
        generic = {"test_metadata": {"name": "not_null", "kwargs": {}}}
        nodes = [
            node("model.p.a"),
            node("model.p.b", parents=["model.p.a"]),
            node("test.p.g", parents=["model.p.a"], **generic),
            node("test.p.shared", parents=["model.p.a", "model.p.b"], **generic),
            node("test.p.s", parents=["model.p.b"]),
            node("test.p.of_a_source", parents=["source.p.raw.t"], **generic),
        ]
        raw = {
            "metadata": {
                "project_name": "p",
                "dbt_schema_version": f"https://schemas.getdbt.com/dbt/manifest/{schema}.json",
            },
            "nodes": {n["unique_id"]: n for n in nodes},
            "sources": {"source.p.raw.t": node("source.p.raw.t")},
            "unit_tests": {"unit_test.p.a.u": node("unit_test.p.a.u", parents=["model.p.a"])},
            "selectors": selectors or {},
        }
        return manifest_from_dict(raw)

    def picked(self, manifest, *chosen, **more) -> set[str]:
        got = select(manifest, list(chosen), tests=True, **more)
        assert got.reason is None
        return {uid.rsplit(".", 1)[-1] for uid in got.tests}

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("generic", {"g", "shared", "of_a_source"}),
            ("schema", {"g", "shared", "of_a_source"}),
            ("singular", {"s"}),
            ("data", {"g", "shared", "of_a_source", "s"}),
            ("unit", {"u"}),
        ],
    )
    def test_each_type(self, name, expected):
        assert self.picked(self.manifest(), f"test_type:{name}") == expected

    def test_before_dbt_1_8_data_was_singular_and_there_was_no_unit(self):
        older = self.manifest("v11")
        assert self.picked(older, "test_type:data") == {"s"}
        assert self.picked(older, "test_type:generic") == {"g", "shared", "of_a_source"}
        got = select(older, ["test_type:unit"])
        assert got.unknown and "takes data, generic, schema, singular" in (got.reason or "")

    @pytest.mark.parametrize("name", ["units", "Unit", "*", "dat", ""])
    def test_a_type_dbt_does_not_have(self, name):
        got = select(self.manifest(), [f"test_type:{name}"])
        assert got.unknown and "invalid test type" in (got.reason or "")

    def test_the_tests_are_added_before_the_parts_are_combined(self):
        manifest = self.manifest()
        assert self.picked(manifest, "a,test_type:unit") == {"u"}
        assert self.picked(manifest, "a", exclude=["b"]) == {"g", "u"}
        assert self.picked(manifest, "a", exclude=["test_type:data"]) == {"u"}
        assert self.picked(manifest, "state:modified", changed=["model.p.b"]) == {"shared", "s"}

    def test_those_selected_without_a_node_they_test(self):
        def alone(*chosen, **more):
            return select(self.manifest(), list(chosen), tests=True, **more).alone

        assert alone("test_type:unit") == {"unit_test.p.a.u"}
        assert alone("a", "test_type:data") == {"test.p.s", "test.p.of_a_source"}
        assert alone("a") == alone() == set()
        # A source is a node too, though no command builds it
        assert alone("source:raw") == set()

    def test_a_yaml_selector_keeps_out_the_tests_it_excludes(self):
        """dbt 1.12 adds no tests to what ``selector:`` picks, as they are there already."""
        manifest = self.manifest(
            selectors={
                "no_units": {
                    "definition": {
                        "union": [
                            {"method": "fqn", "value": "a"},
                            {"exclude": [{"method": "test_type", "value": "unit"}]},
                        ]
                    }
                }
            }
        )
        assert self.picked(manifest, "selector:no_units") == {"g", "shared"}
        assert self.picked(manifest, selector="no_units") == {"g", "shared"}

    def test_a_yaml_selector_that_names_itself_is_unknown(self):
        manifest = self.manifest(selectors={"loop": {"definition": "selector:loop"}})
        for asked in ({"select": ["selector:loop"]}, {"selector": "loop"}):
            got = select(manifest, **asked)
            assert got.unknown and "names itself" in (got.reason or "")

    def test_a_yaml_selector_named_in_a_selection_is_given_what_changed(self, manifest):
        got = select(manifest, ["selector:ci"], changed=["model.p.b"])
        assert got.ids == {"model.p.b", "model.p.c"}
        assert select(manifest, ["selector:ci"]).state


class TestIndirectSelection:
    """What ``scripts/selector_conformance.py`` does not ask dbt for (LP-ishc)."""

    @pytest.fixture
    def manifest(self):
        return TestTestType().manifest(
            selectors={
                "odd": {"definition": {**_FQN_A, "indirect_selection": "Cautious"}},
                "listed": {"definition": {**_FQN_A, "indirect_selection": ["cautious"]}},
                "both": {
                    "definition": {
                        "union": [
                            {**_FQN_A, "indirect_selection": "cautious"},
                            {"method": "fqn", "value": "b", "indirect_selection": "cautious"},
                        ]
                    }
                },
            }
        )

    def run_by(self, manifest, *chosen, **more) -> set[str]:
        return TestTestType().picked(manifest, *chosen, **more)

    def test_a_test_waits_for_the_part_that_selects_its_other_parent(self, manifest):
        assert self.run_by(manifest, "a", indirect="cautious") == {"g", "u"}
        assert self.run_by(manifest, "a", "b", indirect="cautious") == {"g", "u", "s", "shared"}
        assert self.run_by(manifest, "b", indirect="buildable") == {"s", "shared"}  # a is above b
        # A YAML selector's parts do not wait for each other: dbt takes no second look there
        assert self.run_by(manifest, selector="both", indirect="eager") == {"g", "u", "s"}

    def test_what_it_waits_for_decides_nothing_when_no_test_is_asked_for(self, manifest):
        for kind in ("eager", "cautious", "buildable", "empty"):
            got = select(manifest, ["a"], indirect=kind)
            assert got.ids == {"model.p.a"} and got.tests == set()

    def test_a_kind_dbt_does_not_have(self, manifest):
        got = select(manifest, ["a"], tests=True, indirect="none")
        assert got.unknown and got.reason == (
            "invalid indirect selection 'none': dbt takes eager, cautious, buildable, empty"
        )
        # A YAML selector's is read as it is written, and dbt fails on one it does not have
        for name in ("odd", "listed"):
            got = select(manifest, selector=name)
            assert got.unknown and "invalid indirect selection" in (got.reason or "")


_FQN_A = {"method": "fqn", "value": "a"}


class TestAStandIn:
    """A stand-in manifest is read from the project's files without dbt: it has versions, but no
    groups or access levels, so those are unknown rather than a guess."""

    @pytest.fixture
    def standin(self, tmp_path: Path):
        (tmp_path / "dbt_project.yml").write_text("name: p\nversion: '1'\nprofile: p\n")
        models = tmp_path / "models"
        models.mkdir()
        for name in ("m_v1", "m_v2", "plain"):
            (models / f"{name}.sql").write_text("select 1\n")
        (models / "schema.yml").write_text(
            "version: 2\nmodels:\n  - name: m\n    latest_version: 1\n"
            "    versions:\n      - v: 1\n      - v: 2\n"
        )
        return build_standin(str(tmp_path))

    def test_versions(self, standin):
        assert select(standin, ["version:latest"]).ids == {"model.p.m.v1"}
        assert select(standin, ["version:prerelease"]).ids == {"model.p.m.v2"}

    @pytest.mark.parametrize("spec", ["group:finance", "access:public"])
    def test_groups_and_access_are_unknown(self, standin, spec):
        got = select(standin, [spec])
        assert got.unknown and not got.state
        assert "stand-in manifest" in (got.reason or "")


class TestStateModified:
    def test_without_the_changes_it_is_unknown_and_says_it_is_what_changed(self, manifest):
        got = select(manifest, ["state:modified+"])
        assert got.unknown and got.state
        assert got.reason == (
            "state:modified+ selects what differs from the manifest --state names: the nodes "
            "a change touches, so they are known for a given change only"
        )

    def test_with_them_it_is_the_changed_nodes(self, manifest):
        assert ids(manifest, "state:modified", changed=["model.p.a"]) == {"model.p.a"}
        assert ids(manifest, "state:modified+", changed=["model.p.a"], types=("model",)) == {
            "model.p.a",
            "model.p.b",
            "model.p.c",
        }
        # a change to what the manifest does not have is no node
        assert ids(manifest, "state:modified", changed=["model.p.gone"]) == set()

    def test_it_combines_as_any_method_does(self, manifest):
        changed = ["model.p.a", "model.p.b"]
        assert ids(manifest, "state:modified,group:finance", changed=changed) == {"model.p.a"}
        assert ids(
            manifest, "access:*", "version:none", exclude=["state:modified"], changed=changed
        ) == {"model.p.c"}
        assert select(manifest, selector="ci", changed=["model.p.b"]).ids == {
            "model.p.b",
            "model.p.c",
        }
        assert select(manifest, selector="ci").state

    def test_only_modified_is_read(self, manifest):
        for spec in ("state:new", "state:modified.body", "state:unmodified"):
            got = select(manifest, [spec], changed=["model.p.a"])
            assert got.unknown and not got.state, spec
            assert "only state:modified is read" in (got.reason or "")

    def test_something_else_it_cannot_read_is_not_put_down_to_the_changes(self, manifest):
        got = select(manifest, ["state:modified+", "result:error"])
        assert got.unknown and not got.state
        assert "result" in (got.reason or "")

    def test_the_engine_asked_directly_needs_them(self, manifest):
        engine = SelectorEngine(manifest)
        with pytest.raises(NeedsChanges):
            engine.union(["state:modified"])
        assert issubclass(NeedsChanges, UnsupportedSelector)
