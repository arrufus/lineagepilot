"""A project's jobs and schedules as Meltano runs them: each job's blocks in order, a schedule's
``cron``, an older schedule as a pipeline of its own, and each dbt utility's commands."""

from __future__ import annotations

import pytest
from meltano_support import (
    DBT,
    EL,
    HOME,
    PROJECT,
    TAP,
    job,
    lock,
    make_shop,
    pipelines,
    project,
    read,
    reasons,
    streams,
    tasks,
    write,
)

from lineagepilot_core.readers.meltano import hub

BUILD = "dbt-duckdb:build"
ORDERS = ["main_raw", "raw_orders"]
# An older schedule, with its extractor and loader
ELT = {
    "name": "elt",
    "interval": "@daily",
    "extractor": "tap-csv",
    "loader": "target-duckdb",
    "transform": "skip",
    "start_date": "2026-01-01",
}


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def dbt(**commands):
    """The shop's dbt utility, with these commands of its own."""
    return {**DBT, "commands": commands} if commands else dict(DBT)


class TestJobs:
    def test_its_blocks_in_order(self, shop):
        daily = job("tap-csv target-duckdb", BUILD)
        scan = read(shop, project(utilities=(dbt(build="build"),), jobs=(daily,)))
        found = pipelines(scan)["job/daily"]
        assert found["names"] == [HOME, "job", "daily"] and found["subkind"] == "job"
        assert [(t["key"], t["subkind"]) for t in found["tasks"]] == [
            (EL, "extract_load"),
            (BUILD, "command"),
        ]
        assert [(o["from"], o["to"]) for o in found["order"]] == [(EL, BUILD)]

    def test_tasks_as_meltano_flattens_them(self, shop):
        """A string is split at spaces, and a list in the list is flattened."""
        daily = job(["tap-csv", "target-duckdb"], BUILD)
        found = tasks(read(shop, project(utilities=(dbt(build="build"),), jobs=(daily,))))
        assert list(found) == [EL, BUILD]

    def test_a_job_in_another_s_tasks_is_its_tasks(self, shop):
        load = job("tap-csv target-duckdb", name="load")
        daily = job("load", BUILD)
        scan = read(shop, project(utilities=(dbt(build="build"),), jobs=(load, daily)))
        assert list(tasks(scan)) == [EL, BUILD]
        assert list(tasks(scan, "job/load")) == [EL]

    def test_a_block_twice_is_one_task(self, shop):
        daily = job("tap-csv target-duckdb", BUILD, "tap-csv target-duckdb")
        found = pipelines(read(shop, project(utilities=(dbt(build="build"),), jobs=(daily,))))
        record = found["job/daily"]
        assert [t["key"] for t in record["tasks"]] == [EL, BUILD]
        assert [(o["from"], o["to"]) for o in record["order"]] == [(EL, BUILD), (BUILD, EL)]
        assert len(record["tasks"][0]["streams"]) == 4  # twice each, as one state

    def test_mappers_between_an_extractor_and_its_loader(self, shop):
        mapper = {
            "name": "meltano-map-transformer",
            "variant": "meltano",
            "mappings": [
                {
                    "name": "rename",
                    "config": {"stream_maps": {"orders": {"__alias__": "raw_orders"}}},
                }
            ],
        }
        tap = {**TAP, "select": ["orders.*"]}
        text = project(
            extractors=(tap,), mappers=(mapper,), jobs=(job("tap-csv rename target-duckdb"),)
        )
        assert streams(read(shop, text)) == {"raw_orders": (ORDERS, "inferred")}

    @pytest.mark.parametrize(
        "tasks_, category, reason",
        [
            (
                "tap-csv target-nothing",
                "dependency",
                "the job's tasks name target-nothing, which is not a plugin or a job of the "
                "project, so Meltano refuses the job",
            ),
            (
                "tap-csv",
                "syntax_error",
                "the extractor tap-csv is not followed by a loader in the job's tasks, so Meltano "
                "refuses the job",
            ),
            (
                "target-duckdb",
                "syntax_error",
                "the loader target-duckdb does not follow an extractor in the job's tasks, so "
                "Meltano refuses the job",
            ),
        ],
    )
    def test_tasks_meltano_refuses(self, shop, tasks_, category, reason):
        scan = read(shop, project(jobs=(job(tasks_),)))
        assert reasons(scan)[0] == (category, reason)

    def test_a_job_defined_twice(self, shop):
        text = project(
            jobs=(job("tap-csv target-duckdb"), job(BUILD)), utilities=(dbt(build="build"),)
        )
        scan = read(shop, text)
        assert list(tasks(scan)) == [EL]
        assert [p.split(": ", 1)[1] for p in scan["problems"]] == [
            "the job daily is defined again; the first is read"
        ]


class TestSchedules:
    def test_a_schedule_s_interval_is_the_job_s_cron(self, shop):
        schedules = (
            {"name": "daily-shop", "interval": "@daily", "job": "daily"},
            {"name": "hourly-shop", "interval": "0 * * * *", "job": "daily"},
            {"name": "once", "interval": "@once", "job": "daily"},
        )
        scan = read(shop, project(jobs=(job("tap-csv target-duckdb"),), schedules=schedules))
        assert pipelines(scan)["job/daily"]["crons"] == ["@daily", "0 * * * *"]

    def test_a_schedule_of_a_job_the_project_has_not(self, shop):
        schedules = ({"name": "nightly", "interval": "@daily", "job": "nightly"},)
        scan = read(shop, project(jobs=(job("tap-csv target-duckdb"),), schedules=schedules))
        [unknown] = scan["unknowns"]
        assert (unknown["category"], unknown["file"]) == ("dependency", PROJECT)
        assert (
            unknown["reason"]
            == "the schedule runs the job nightly, which the project does not have"
        )

    def test_an_older_schedule_is_a_pipeline(self, shop):
        schedules = (
            {
                "name": "shop-to-duckdb",
                "interval": "@hourly",
                "extractor": "tap-csv",
                "loader": "target-duckdb",
                "transform": "skip",
                "start_date": "2026-01-01",
            },
        )
        scan = read(shop, project(schedules=schedules))
        found = pipelines(scan)["schedule/shop-to-duckdb"]
        assert (found["subkind"], found["crons"]) == ("schedule", ["@hourly"])
        assert streams(scan, "schedule/shop-to-duckdb")["raw_orders"] == (ORDERS, "inferred")
        # Its extractor runs, so it is not D-af's
        assert "plugins" not in pipelines(scan)

    @pytest.mark.parametrize("transform", ["run", "only"])
    def test_its_transform_runs_the_legacy_transformer(self, shop, transform):
        schedules = ({**ELT, "transform": transform},)
        scan = read(shop, project(schedules=schedules))
        assert reasons(scan) == [
            (
                "other_operator",
                f"its transform is {transform}, which runs Meltano's legacy dbt transformer; what "
                "it runs is not read",
            )
        ]
        found = streams(scan, "schedule/elt")
        assert set(found) == (set() if transform == "only" else {"raw_orders", "raw_customers"})

    def test_an_older_schedule_of_a_plugin_the_project_has_not(self, shop):
        schedules = ({**ELT, "extractor": "tap-x"},)
        scan = read(shop, project(schedules=schedules))
        assert pipelines(scan)["schedule/elt"]["tasks"] == []
        assert reasons(scan) == [
            (
                "dependency",
                "the schedule names the extractor tap-x, which the project does not have",
            )
        ]


class TestCommands:
    """A dbt utility's command runs dbt with its args in its project_dir; any other plugin's is
    counted, not read."""

    def run(self, scan, key=BUILD):
        [found] = tasks(scan)[key]["runs"]
        return found

    def test_its_command_from_meltano_yml(self, shop):
        utility = dbt(build={"args": "build --select source:shop+", "description": "x"})
        scan = read(shop, project(utilities=(utility,), jobs=(job(BUILD),)))
        found = self.run(scan)
        assert (found["command"], found["dbt_command"], found["project_path"]) == (
            "dbt build --select source:shop+",
            "build",
            ".",
        )
        assert found["confidence"] == "inferred" and found["notes"] == []
        assert "model.impact_shop.stg_orders" in found["resolved_nodes"]

    def test_a_command_that_is_a_string(self, shop):
        scan = read(shop, project(utilities=(dbt(seed="seed"),), jobs=(job("dbt-duckdb:seed"),)))
        assert self.run(scan, "dbt-duckdb:seed")["resolved_nodes"] == [
            "seed.impact_shop.raw_customers",
            "seed.impact_shop.raw_orders",
        ]

    def test_from_its_lock_file(self, shop):
        path, text = lock(
            "utilities",
            "dbt-duckdb",
            "jwills",
            executable="dbt_invoker",
            commands={"run": {"args": "run --select orders"}},
        )
        scan = read(
            shop, {PROJECT: project(utilities=(dbt(),), jobs=(job("dbt-duckdb:run"),)), path: text}
        )
        found = self.run(scan, "dbt-duckdb:run")
        assert found["resolved_nodes"] == ["model.impact_shop.orders"]
        assert found["confidence"] == "inferred" and found["notes"] == []

    def test_from_the_hub(self, shop):
        assert hub.DBT_UTILITIES["dbt-duckdb"]["jwills"]["commands"]["build"] == "build"
        scan = read(shop, project(utilities=(dbt(),), jobs=(job(BUILD),)))
        found = self.run(scan)
        assert found["confidence"] == "heuristic"
        assert found["notes"] == [
            f"its build command is from the Meltano Hub's definition at {hub.HUB_COMMIT[:7]}, as "
            "the project has no lock file"
        ]

    def test_its_project_dir_from_the_hub(self, shop):
        """``$MELTANO_PROJECT_ROOT/transform``, which is not a dbt project here."""
        utility = {k: v for k, v in dbt(build="build").items() if k != "config"}
        scan = read(shop, project(utilities=(utility,), jobs=(job(BUILD),)))
        found = self.run(scan)
        assert found["status"] == "unknown" and found["categories"] == ["no_project"]
        assert found["confidence"] == "heuristic"
        assert found["notes"][-1] == (
            f"its project_dir is from the Meltano Hub's definition at {hub.HUB_COMMIT[:7]}, as the "
            "project has no lock file"
        )

    def test_its_default_project_dir(self, shop):
        """A utility of the project's own that runs dbt, with no project_dir."""
        utility = {
            "name": "transform",
            "namespace": "transform",
            "executable": "dbt",
            "commands": {"build": "build"},
        }
        scan = read(shop, project(utilities=(utility,), jobs=(job("transform:build"),)))
        found = self.run(scan, "transform:build")
        assert found["categories"] == ["no_project"] and found["confidence"] == "heuristic"
        assert found["notes"][-1] == (
            "its project_dir is not set, so it is the dbt utility's default, "
            "$MELTANO_PROJECT_ROOT/transform"
        )

    def test_another_dbt_project(self, shop):
        write(shop, {"other/dbt_project.yml": "name: other\nversion: '1'\nprofile: other\n"})
        utility = {
            **dbt(build="build"),
            "config": {"project_dir": "$MELTANO_PROJECT_ROOT/../other"},
        }
        scan = read(shop, project(utilities=(utility,), jobs=(job(BUILD),)))
        assert tasks(scan)[BUILD]["runs"] == []
        assert reasons(scan) == [
            (
                "remote_manifest",
                "the dbt project at other is another one, which its own server reads",
            )
        ]

    def test_its_project_dir_from_the_shell(self, shop):
        utility = {**dbt(build="build"), "config": {"project_dir": "$DBT_DIR"}}
        scan = read(shop, project(utilities=(utility,), jobs=(job(BUILD),)))
        assert reasons(scan) == [
            (
                "not_literal",
                "dbt-duckdb's project_dir is $DBT_DIR, which comes from the shell or .env and is "
                "not read",
            )
        ]

    @pytest.mark.parametrize(
        "commands, key, category, reason",
        [
            (
                {},
                "dbt-duckdb:nothing",
                "not_literal",
                "dbt-duckdb has no command nothing, so Meltano refuses it",
            ),
            (
                {"build": {"args": "build --select $MODELS"}},
                BUILD,
                "not_literal",
                "dbt-duckdb's command build has $MODELS, which comes from the shell or .env and "
                "is not read",
            ),
            (
                {"build": {"args": "build --select 'a"}},
                BUILD,
                "not_literal",
                "dbt-duckdb's command build cannot be split into words: No closing quotation",
            ),
            (
                {"build": {"description": "no args"}},
                BUILD,
                "not_literal",
                "dbt-duckdb's command build has no args that can be read",
            ),
        ],
    )
    def test_a_command_that_cannot_be_read(self, shop, commands, key, category, reason):
        utility = {**dbt(), "commands": commands} if commands else dbt()
        scan = read(shop, project(utilities=(utility,), jobs=(job(key),)))
        assert reasons(scan) == [(category, reason)]

    def test_a_command_of_meltano_dbt_ext(self, shop):
        """``describe`` runs the extension, not dbt."""
        command = {"args": "describe", "executable": "dbt_extension"}
        scan = read(
            shop, project(utilities=(dbt(describe=command),), jobs=(job("dbt-duckdb:describe"),))
        )
        found = tasks(scan)["dbt-duckdb:describe"]
        assert (
            found["runs"] == []
            and found["notes"][-1] == "its command describe runs dbt_extension, not dbt"
        )

    def test_the_utility_with_no_command(self, shop):
        scan = read(shop, project(utilities=(dbt(),), jobs=(job("dbt-duckdb"),)))
        found = tasks(scan)["dbt-duckdb"]
        assert found["runs"] == [] and found["notes"][-1] == (
            "runs dbt-duckdb with no command, which runs no dbt node"
        )

    def test_any_other_plugin_s_command_is_counted(self, shop):
        sqlfluff = {"name": "sqlfluff", "variant": "sqlfluff", "commands": {"lint": "lint"}}
        scan = read(
            shop,
            project(utilities=(sqlfluff,), jobs=(job("tap-csv target-duckdb", "sqlfluff:lint"),)),
        )
        found = tasks(scan)["sqlfluff:lint"]
        assert found["opaque"] is True and found["runs"] == [] and found["unknowns"] == []

    def test_a_dbt_transformer(self, shop):
        transformer = {"name": "dbt", "variant": "dbt-labs"}
        scan = read(shop, project(transformers=(transformer,), jobs=(job("dbt:run"),)))
        assert reasons(scan) == [
            (
                "other_operator",
                "dbt is a transformer, Meltano's legacy way of running dbt; what it runs is not "
                "read",
            )
        ]

    def test_a_custom_utility_that_runs_dbt(self, shop):
        utility = {
            "name": "transform",
            "namespace": "transform",
            "executable": "dbt",
            "commands": {"build": "build --project-dir .."},
        }
        scan = read(shop, project(utilities=(utility,), jobs=(job("transform:build"),)))
        [found] = tasks(scan)["transform:build"]["runs"]
        assert found["project_path"] == "." and found["dbt_command"] == "build"
