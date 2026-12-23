"""A Meltano project as Meltano reads it, without running it: its files and their
``include_paths``, its environment (D-ae), its plugins' definitions from the project, a lock file
or the Hub at the pin, what a plugin inherits, and Meltano's variables."""

from __future__ import annotations

import pytest
from meltano_support import (
    DUCKDB,
    EL,
    HOME,
    PROJECT,
    TAP,
    job,
    lock,
    make_shop,
    notes,
    pipelines,
    project,
    read,
    reasons,
    streams,
    tasks,
)

from lineagepilot_core.readers.common.yaml_values import Value
from lineagepilot_core.readers.meltano import hub
from lineagepilot_core.readers.meltano import project as meltano_project

DAILY = job("tap-csv target-duckdb")
ORDERS = ["main_raw", "raw_orders"]
CUSTOMERS = ["main_raw", "raw_customers"]
HUB_NOTE = (
    f"from the Meltano Hub's definition at {hub.HUB_COMMIT[:7]}, as the project has no lock file"
)


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def loader(**config):
    """The shop's loader with this config, or none."""
    found = {k: v for k, v in DUCKDB.items() if k != "config"}
    return {**found, "config": config} if config else found


def environment(name, kind, plugin, **values):
    return {"name": name, "config": {"plugins": {kind: [{"name": plugin, **values}]}}}


class TestFiles:
    def test_include_paths_are_merged_in_order(self, shop):
        other = {"name": "tap-other", "variant": "x", "select": ["x.*"]}
        files = {
            PROJECT: project(loaders=(), include_paths=["./config/*.yml", "jobs.yml"]),
            f"{HOME}/config/b-loaders.yml": project(extractors=(), loaders=(DUCKDB,)),
            # Lists one after another: this extractor is added to meltano.yml's
            f"{HOME}/config/a-more.yml": project(extractors=(other,), loaders=()),
            f"{HOME}/jobs.yml": project(extractors=(), loaders=(), jobs=(DAILY,)),
            # Never a hidden file, nor one the patterns do not name
            f"{HOME}/config/.hidden.yml": "jobs: [{name: hidden, tasks: [tap-csv]}]\n",
            f"{HOME}/other.yml": "jobs: [{name: other, tasks: [tap-csv]}]\n",
        }
        scan = read(shop, files)
        in_order = [
            PROJECT,
            f"{HOME}/config/a-more.yml",
            f"{HOME}/config/b-loaders.yml",
            f"{HOME}/jobs.yml",
        ]
        assert pipelines(scan)["job/daily"]["config_paths"] == in_order
        assert sorted(scan["hashes"]) == sorted(in_order)
        assert streams(scan) == {
            "raw_orders": (ORDERS, "inferred"),
            "raw_customers": (CUSTOMERS, "inferred"),
        }
        # tap-other, which no job runs, is paired with the project's one loader (D-af)
        assert list(tasks(scan, "plugins")) == ["tap-other-to-target-duckdb"]

    def test_a_pattern_with_folders(self, shop):
        files = {
            PROJECT: project(include_paths=["conf/**/*.yaml"]),
            f"{HOME}/conf/a/b/jobs.yaml": project(extractors=(), loaders=(), jobs=(DAILY,)),
        }
        assert set(pipelines(read(shop, files))) == {"job/daily"}

    def test_an_include_that_leaves_the_project(self, shop):
        scan = read(shop, project(jobs=(DAILY,), include_paths=["../*.yml", "/etc/*.yml"]))
        assert scan["problems"] == [
            f"{PROJECT}: include_paths '../*.yml' is not a pattern in the project's folder; "
            "ignored",
            f"{PROJECT}: include_paths '/etc/*.yml' is not a pattern in the project's folder; "
            "ignored",
        ]
        assert list(scan["hashes"]) == [PROJECT]

    def test_an_include_that_cannot_be_parsed(self, shop):
        files = {
            PROJECT: project(jobs=(DAILY,), include_paths=["more.yml"]),
            f"{HOME}/more.yml": "jobs: [\n",
        }
        scan = read(shop, files)
        [unknown] = scan["unknowns"]
        assert (unknown["category"], unknown["file"]) == ("syntax_error", f"{HOME}/more.yml")
        assert unknown["reason"].startswith("the YAML cannot be parsed")
        # and the rest of the project is still read
        assert set(streams(scan)) == {"raw_orders", "raw_customers"}

    @pytest.mark.parametrize(
        "text, reason",
        [
            ("plugins: [\n", "the YAML cannot be parsed"),
            ("- a list\n", "the file is not a mapping, so Meltano cannot load it"),
        ],
    )
    def test_a_project_file_that_cannot_be_read(self, shop, text, reason):
        scan = read(shop, text, valid=False)
        [unknown] = scan["unknowns"]
        assert (unknown["category"], unknown["file"]) == ("syntax_error", PROJECT)
        assert unknown["reason"].startswith(reason)
        assert scan["pipelines"] == [] and scan["files"] == {"projects": [HOME], "read": 0}

    def test_a_file_over_the_cap(self, shop, monkeypatch):
        monkeypatch.setattr(meltano_project, "FILE_SIZE_CAP", 100)
        scan = read(shop, project(jobs=(DAILY,)))
        [unknown] = scan["unknowns"]
        assert unknown["category"] == "limit" and unknown["file"] == PROJECT
        assert unknown["reason"] == "the file is over 0 MB, and was not read"

    def test_over_the_budget(self, shop, monkeypatch):
        monkeypatch.setattr(meltano_project, "MAX_TOTAL", 10)
        files = {
            PROJECT: project(jobs=(DAILY,), include_paths=["more.yml"]),
            f"{HOME}/more.yml": "jobs: []\n",
        }
        scan = read(shop, files)
        [unknown] = scan["unknowns"]
        assert (unknown["category"], unknown["file"]) == ("limit", f"{HOME}/more.yml")
        assert scan["problems"] == ["1 Meltano file was not read: over 0 MB was read first"]

    def test_comments_alone(self, shop):
        scan = read(shop, "# nothing yet\n")
        assert scan["pipelines"] == [] and scan["unknowns"] == []
        assert scan["files"] == {"projects": [HOME], "read": 1}

    def test_a_plugin_defined_twice(self, shop):
        again = {**DUCKDB, "config": {"default_target_schema": "other"}}
        scan = read(shop, project(loaders=(DUCKDB, again), jobs=(DAILY,)), valid=False)
        assert streams(scan)["raw_orders"] == (ORDERS, "inferred")
        assert [p.split(": ", 1)[1] for p in scan["problems"]] == [
            "the loader target-duckdb is defined again; the first is read"
        ]


class TestEnvironment:
    """D-ae: ``default_environment``, laid over the plugins' own values."""

    ENVIRONMENTS = [
        environment(
            "dev", "loaders", "target-duckdb", config={"default_target_schema": "main_raw"}
        ),
        environment("prod", "loaders", "target-duckdb", config={"default_target_schema": "prod"}),
    ]

    def test_its_config_is_laid_over_the_plugin_s(self, shop):
        text = project(
            loaders=(loader(default_target_schema="top_raw"),),
            jobs=(DAILY,),
            default_environment="dev",
            environments=self.ENVIRONMENTS,
        )
        scan = read(shop, text)
        assert streams(scan)["raw_orders"] == (ORDERS, "inferred")
        note = "read in Meltano's environment dev, the project's default_environment"
        assert pipelines(scan)["job/daily"]["environment"] == "dev"
        assert pipelines(scan)["job/daily"]["notes"] == [note] and note in notes(scan)

    def test_another_environment_is_not_read(self, shop):
        text = project(
            loaders=(loader(default_target_schema="main_raw"),),
            jobs=(DAILY,),
            default_environment="dev",
            environments=[{"name": "dev"}, self.ENVIRONMENTS[1]],
        )
        assert streams(read(shop, text))["raw_orders"] == (ORDERS, "inferred")

    def test_its_extras_too(self, shop):
        dev = environment("dev", "extractors", "tap-csv", select=["raw_orders.*"])
        text = project(jobs=(DAILY,), default_environment="dev", environments=[dev])
        assert set(streams(read(shop, text))) == {"raw_orders"}

    def test_with_none_the_top_level_values_alone(self, shop):
        text = project(
            loaders=(loader(default_target_schema="main_raw"),),
            jobs=(DAILY,),
            environments=self.ENVIRONMENTS[1:],
        )
        scan = read(shop, text)
        assert streams(scan)["raw_orders"] == (ORDERS, "inferred")
        assert pipelines(scan)["job/daily"]["environment"] is None
        assert pipelines(scan)["job/daily"]["notes"] == []

    def test_one_that_is_not_there(self, shop):
        text = project(jobs=(DAILY,), default_environment="staging", environments=[{"name": "dev"}])
        scan = read(shop, text)
        assert scan["problems"] == [
            f"{PROJECT}: default_environment 'staging' is not one of the project's environments, "
            "so the top-level values are read alone"
        ]
        assert streams(scan)["raw_orders"] == (ORDERS, "inferred")

    def test_its_name_is_a_variable(self, shop):
        text = project(
            loaders=(loader(default_target_schema="main_${MELTANO_ENVIRONMENT}"),),
            jobs=(DAILY,),
            default_environment="raw",
            environments=[{"name": "raw"}],
        )
        assert streams(read(shop, text))["raw_orders"] == (ORDERS, "inferred")


class TestDefinitions:
    """A plugin's namespace, settings and commands: the project's own, a lock file's, or the
    Hub's at the pin, which is ``heuristic``."""

    def test_a_lock_file_s_namespace_and_setting(self, shop):
        tap_lock = lock("extractors", "tap-csv", "meltanolabs", namespace="tap_shop")
        setting = {"name": "default_target_schema", "value": "$MELTANO_EXTRACT__LOAD_SCHEMA"}
        loader_lock = lock("loaders", "target-duckdb", "meltanolabs", settings=[setting])
        files = {
            PROJECT: project(loaders=(loader(),), jobs=(DAILY,)),
            **dict([tap_lock, loader_lock]),
        }
        scan = read(shop, files)
        assert streams(scan)["raw_orders"] == (["tap_shop", "raw_orders"], "inferred")
        assert sorted(scan["hashes"]) == sorted([PROJECT, tap_lock[0], loader_lock[0]])
        assert pipelines(scan)["job/daily"]["config_paths"] == [
            PROJECT,
            loader_lock[0],
            tap_lock[0],
        ]

    def test_the_hub_s_at_the_pin(self, shop):
        """No lock file: the Hub's default_target_schema, and the namespace, both guesses."""
        scan = read(shop, project(loaders=(loader(),), jobs=(DAILY,)))
        assert streams(scan)["raw_orders"] == (["tap_csv", "raw_orders"], "heuristic")
        assert notes(scan) == [
            f"its default_target_schema is {HUB_NOTE}",
            "tap-csv's namespace is taken to be its name with - as _, as the project has no lock "
            "file for it",
        ]

    def test_the_hub_s_namespace(self, shop):
        assert hub.NAMESPACES["tap-github"]["airbyte"] == "tap_airbyte"
        tap = {"name": "tap-github", "variant": "airbyte", "select": ["raw_orders.*"]}
        text = project(
            extractors=(tap,), loaders=(loader(),), jobs=(job("tap-github target-duckdb"),)
        )
        scan = read(shop, text)
        el = "tap-github-to-target-duckdb"
        assert streams(scan, task=el) == {
            "raw_orders": (["tap_airbyte", "raw_orders"], "heuristic")
        }
        assert f"its namespace is {HUB_NOTE}" in notes(scan, task=el)

    def test_the_hub_s_select(self, shop):
        """tap-github's Hub definition selects ``*.*`` but its traffic streams."""
        tap = {"name": "tap-github", "variant": "meltanolabs"}
        text = project(extractors=(tap,), jobs=(job("tap-github target-duckdb"),))
        [pending] = tasks(read(shop, text))["tap-github-to-target-duckdb"]["all_tables"]
        assert (pending["schema"], pending["except"]) == ("main_raw", [])
        assert pending["why"] == (
            "the extractor tap-github selects *.*, so its streams are known only from the tap's "
            "catalog"
        )

    def test_the_hub_s_default_variant(self, shop):
        duckdb = {"name": "target-duckdb", "config": {"default_target_schema": "main_raw"}}
        scan = read(shop, project(loaders=(duckdb,), jobs=(DAILY,)))
        assert streams(scan)["raw_orders"] == (ORDERS, "heuristic")
        assert (
            "target-duckdb is taken to be the Hub's default variant, meltanolabs, as neither "
            "meltano.yml nor a lock file names one"
        ) in notes(scan)

    def test_a_lock_file_names_the_variant(self, shop):
        """With no variant in meltano.yml, the lock file of the Hub's default variant is read."""
        path, text = lock("loaders", "target-duckdb", "meltanolabs")
        duckdb = {"name": "target-duckdb", "config": {"default_target_schema": "main_raw"}}
        scan = read(shop, {PROJECT: project(loaders=(duckdb,), jobs=(DAILY,)), path: text})
        assert streams(scan)["raw_orders"] == (ORDERS, "inferred")

    def test_load_schema(self, shop):
        tap = {**TAP, "load_schema": "main_raw"}
        scan = read(shop, project(extractors=(tap,), loaders=(loader(),), jobs=(DAILY,)))
        # The schema is the project's, but the setting that names it the Hub's
        assert streams(scan)["raw_orders"] == (ORDERS, "heuristic")

    @pytest.mark.parametrize(
        "text, reason",
        [
            ("{not json", "the JSON cannot be parsed"),
            ("[]", "the lock file is not a JSON object, so Meltano cannot read it"),
        ],
    )
    def test_a_lock_file_that_cannot_be_read(self, shop, text, reason):
        path = f"{HOME}/plugins/loaders/target-duckdb--meltanolabs.lock"
        scan = read(shop, {PROJECT: project(jobs=(DAILY,)), path: text})
        [unknown] = scan["unknowns"]
        assert (unknown["category"], unknown["file"]) == ("syntax_error", path)
        assert unknown["reason"].startswith(reason)
        # and the Hub's definition is read in its place
        assert streams(scan)["raw_orders"] == (ORDERS, "inferred")

    def test_a_variant_that_cannot_name_a_lock_file(self, shop):
        duckdb = {**DUCKDB, "variant": "../../x"}
        scan = read(shop, project(loaders=(duckdb,), jobs=(DAILY,)))
        assert list(scan["hashes"]) == [PROJECT]
        [(category, reason)] = reasons(scan)
        assert category == "call_not_followed"
        assert reason.startswith(
            "the loader target-duckdb is target-duckdb, variant ../../x, whose naming of tables is "
            "not read"
        )

    def test_a_custom_plugin(self, shop):
        """A namespace and no inherit_from: the project's own definition."""
        tap = {"name": "tap-shop", "namespace": "tap_shop", "select": ["raw_orders.*"]}
        text = project(
            extractors=(tap,), loaders=(loader(),), jobs=(job("tap-shop target-duckdb"),)
        )
        scan = read(shop, text)
        assert streams(scan, task="tap-shop-to-target-duckdb") == {
            "raw_orders": (["tap_shop", "raw_orders"], "heuristic")  # the Hub's setting
        }


class TestInheritance:
    ORDERS_TAP = {"name": "tap-csv--orders", "inherit_from": "tap-csv", "select": ["raw_orders.*"]}
    EL = "tap-csv--orders-to-target-duckdb"

    def test_a_plugin_takes_what_it_inherits_from_below_its_own(self, shop):
        tap = {**TAP, "load_schema": "main_raw"}
        text = project(
            extractors=(tap, self.ORDERS_TAP),
            loaders=(loader(default_target_schema="$MELTANO_EXTRACT__LOAD_SCHEMA"),),
            jobs=(job("tap-csv--orders target-duckdb"),),
        )
        scan = read(shop, text)
        # Its select is its own, and its load_schema its parent's
        assert streams(scan, task=self.EL) == {"raw_orders": (ORDERS, "inferred")}
        # tap-csv itself is run by nothing, and paired with the loader (D-af)
        assert list(tasks(scan, "plugins")) == ["tap-csv-to-target-duckdb"]

    def test_its_namespace_is_its_own_name(self, shop):
        """As Meltano gives it, with - as _, and the default load_schema is that."""
        text = project(
            extractors=(TAP, self.ORDERS_TAP),
            loaders=(loader(default_target_schema="$MELTANO_EXTRACT__LOAD_SCHEMA"),),
            jobs=(job("tap-csv--orders target-duckdb"),),
        )
        assert streams(read(shop, text), task=self.EL) == {
            "raw_orders": (["tap_csv__orders", "raw_orders"], "inferred")
        }

    def test_a_loader_inherits_its_variant(self, shop):
        child = {"name": "target-duckdb--raw", "inherit_from": "target-duckdb"}
        text = project(loaders=(DUCKDB, child), jobs=(job("tap-csv target-duckdb--raw"),))
        found = streams(read(shop, text), task="tap-csv-to-target-duckdb--raw")
        assert found["raw_orders"] == (ORDERS, "inferred")

    def test_one_of_the_hub_s_by_its_lock_file(self, shop):
        """``inherit_from`` a plugin the project does not have: the lock file is the parent's."""
        child = {"name": "target-raw", "inherit_from": "target-duckdb", "variant": "meltanolabs"}
        setting = {"name": "default_target_schema", "value": "main_raw"}
        path, text = lock("loaders", "target-duckdb", "meltanolabs", settings=[setting])
        files = {PROJECT: project(loaders=(child,), jobs=(job("tap-csv target-raw"),)), path: text}
        found = streams(read(shop, files), task="tap-csv-to-target-raw")
        assert found["raw_orders"] == (ORDERS, "inferred")

    def test_a_loop_of_them(self, shop):
        a = {"name": "tap-a", "inherit_from": "tap-b", "select": ["raw_orders.*"]}
        b = {"name": "tap-b", "inherit_from": "tap-a"}
        scan = read(shop, project(extractors=(a, b), jobs=(job("tap-a target-duckdb"),)))
        assert streams(scan, task="tap-a-to-target-duckdb") == {"raw_orders": (ORDERS, "inferred")}
        assert [p.split(": ", 1)[1] for p in scan["problems"]] == [
            f"the extractor {name}'s inherit_from goes round a loop, which Meltano cannot load; it "
            "is read as inheriting from no plugin of the project"
            for name in ("tap-a", "tap-b")
        ]


class TestVariables:
    def test_a_variable_from_the_shell(self, shop):
        text = project(loaders=(loader(default_target_schema="$TARGET_SCHEMA"),), jobs=(DAILY,))
        scan = read(shop, text)
        assert reasons(scan) == [
            (
                "not_literal",
                "the loader target-duckdb's default_target_schema is $TARGET_SCHEMA, which comes "
                "from the shell or .env and is not read, so the schema its tables are in is not "
                "known",
            )
        ]
        task = tasks(scan)[EL]
        assert task["streams"] == []
        assert task["probes"] == [[None, "raw_orders"], [None, "raw_customers"]]

    @pytest.mark.parametrize(
        "written, schema",
        [
            ("${MELTANO_EXTRACTOR_NAMESPACE}_raw", "tap_csv_raw"),
            ("main_raw", "main_raw"),
            # Escaped, as Meltano keeps it; and only a name in capitals is a variable without {}
            ("\\${MAIN}_raw", "${MAIN}_raw"),
            ("$main_raw", "$main_raw"),
        ],
    )
    def test_meltano_s_own_and_escapes(self, shop, written, schema):
        text = project(loaders=(loader(default_target_schema=written),), jobs=(DAILY,))
        assert streams(read(shop, text))["raw_orders"][0] == [schema, "raw_orders"]

    def test_expand(self):
        expanded = meltano_project.expand(
            "$MELTANO_PROJECT_ROOT/..", {"MELTANO_PROJECT_ROOT": "/m"}
        )
        assert (expanded.text, expanded.missing, expanded.used) == (
            "/m/..",
            None,
            ["MELTANO_PROJECT_ROOT"],
        )
        expanded = meltano_project.expand("${A}_$B", {})
        assert (expanded.text, expanded.missing) == ("${A}_$B", "A")


def test_meltano_s_deep_merge():
    def value(item):
        if isinstance(item, dict):
            return Value({k: value(v) for k, v in item.items()}, "f", 1)
        if isinstance(item, list):
            return Value([value(v) for v in item], "f", 1)
        return Value(item, "f", 1)

    left = value({"a": {"x": 1}, "l": [1], "s": "y", "t": {"k": 1}})
    right = value({"a": {"y": 2}, "l": [2], "s": "z", "t": "scalar"})
    merged = meltano_project.plain(meltano_project.merge(left, right))
    assert merged == {"a": {"x": 1, "y": 2}, "l": [1, 2], "s": "z", "t": "scalar"}
