"""What a read of the Meltano projects adds to the impact shop's graph (task 11.5): ``loads`` to the
dbt sources a block's streams fill, by each loader's rule (D-ag), D-aa's confidence, D-ab's
wildcards, D-af's extractors that nothing runs, ``orchestrates`` from a dbt utility's command, and
an unknown for what cannot be read."""

from __future__ import annotations

import shutil

import pytest
from dlt_support import add_sources
from meltano_support import (
    DUCKDB,
    EL,
    HOME,
    JOB,
    LOADERS,
    PLUGINS,
    PROJECT,
    RAW_CUSTOMERS,
    RAW_ORDERS,
    READER,
    TAP,
    S,
    job,
    linked,
    loads,
    make_shop,
    notes,
    ours,
    out,
    project,
    unknowns,
    write,
)

from lineagepilot_core.graph.model import MELTANO, EdgeKind, MetadataGraph, NodeKind

EL_TASK = f"{JOB}.{EL}"
BUILD_TASK = f"{JOB}.dbt-duckdb:build"
DAILY = job("tap-csv target-duckdb")
SHOP = {RAW_ORDERS: "inferred", RAW_CUSTOMERS: "inferred"}


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


class TestTheShop:
    """The linking fixture: a job that loads the shop's raw tables into ``main_raw`` with
    MeltanoLabs' target-duckdb, then runs ``dbt build``, on a daily schedule."""

    def test_its_streams_load_the_sources(self, tmp_path):
        graph, _ = linked(make_shop(tmp_path / "shop", meltano=True))
        assert loads(graph, EL_TASK) == SHOP
        edge = out(graph, EL_TASK)[EdgeKind.LOADS, RAW_ORDERS]
        assert edge.transformation == "loads, with Meltano"
        location = edge.evidence[0].location
        assert (location.path, location.start_line) == (PROJECT, 26)

    def test_its_dbt_command_orchestrates(self, tmp_path):
        graph, _ = linked(make_shop(tmp_path / "shop", meltano=True))
        runs = {d for (kind, d) in out(graph, BUILD_TASK) if kind is EdgeKind.ORCHESTRATES}
        assert f"{S}.orders" in runs and len(runs) == 10  # its 8 models and 2 seeds
        order = out(graph, EL_TASK)[EdgeKind.TASK_DEPENDS_ON, BUILD_TASK]
        assert order.confidence.value == "declared"
        assert order.transformation == "runs after it in the job"

    def test_its_nodes(self, tmp_path):
        graph, _ = linked(make_shop(tmp_path / "shop", meltano=True))
        nodes = ours(graph)
        assert set(nodes) == {JOB, EL_TASK, BUILD_TASK}
        pipeline = nodes[JOB]
        assert (pipeline.kind, pipeline.subkind, pipeline.name) == (
            NodeKind.PIPELINE,
            "job",
            "daily",
        )
        assert pipeline.properties["cron"] == "@daily"
        assert pipeline.properties["environment"] == "dev"
        assert pipeline.properties["pipeline"] == "meltano/job/daily"
        assert pipeline.config_paths == [
            PROJECT,
            f"{HOME}/plugins/loaders/target-duckdb--meltanolabs.lock",
            f"{HOME}/plugins/utilities/dbt-duckdb--jwills.lock",
        ]
        task = nodes[EL_TASK]
        assert (task.kind, task.subkind, task.properties["pipeline"]) == (
            NodeKind.TASK,
            "extract_load",
            "meltano/job/daily",
        )
        assert nodes[BUILD_TASK].subkind == "command"
        summary = graph.readers[MELTANO]
        assert (summary.analysed, summary.pipelines, summary.tasks, summary.links) == (
            True,
            1,
            2,
            12,
        )
        assert (summary.unknowns, summary.unlinked, summary.opaque_tasks, summary.files) == (
            0,
            0,
            0,
            3,
        )
        assert summary.problems == ()

    def test_a_project_at_the_workspace_s_root(self, shop):
        write(shop, {"meltano.yml": project(jobs=(DAILY,))})
        graph, _ = linked(shop)
        assert loads(graph, f"meltano:./job/daily.{EL}") == SHOP


class TestEachLoader:
    """A fixture project for each loader's rule (D-ag), each loading the shop's raw tables."""

    def linked(self, shop, name):
        shutil.copytree(LOADERS / name, shop / HOME)
        return linked(shop)[0]

    def test_meltanolabs_target_snowflake(self, shop):
        """The SDK's schema from a database tap's name, or else ``schema``, upper-cased, in the
        ``database``: matched as the manifest's adapter folds names."""
        graph = self.linked(shop, "target-snowflake--meltanolabs")
        assert loads(graph, f"{JOB}.tap-postgres-to-target-snowflake") == {RAW_ORDERS: "inferred"}
        assert loads(graph, f"{JOB}.tap-csv-to-target-snowflake") == {RAW_CUSTOMERS: "inferred"}

    def test_z3z1ma_target_bigquery(self, shop):
        graph = self.linked(shop, "target-bigquery--z3z1ma")
        assert loads(graph, f"{JOB}.tap-csv-to-target-bigquery") == SHOP

    def test_transferwise_pipelinewise_target_snowflake(self, shop):
        graph = self.linked(shop, "target-snowflake--transferwise")
        assert loads(graph, f"{JOB}.tap-postgres-to-target-snowflake") == SHOP

    def test_meltanolabs_target_duckdb(self, shop):
        """Its lock file's default_target_schema is the extractor's load_schema."""
        graph = self.linked(shop, "target-duckdb--meltanolabs")
        assert loads(graph, EL_TASK) == SHOP
        assert graph.readers[MELTANO].files == 2


class TestConfidence:
    """D-aa: what meltano.yml or a lock file gives is ``inferred``; the Hub's or a default is
    ``heuristic``, and so is a table alone."""

    def test_the_hub_s_default_schema(self, shop):
        tap = {**TAP, "load_schema": "main_raw"}
        loader = {k: v for k, v in DUCKDB.items() if k != "config"}
        graph, _ = linked(shop, project(extractors=(tap,), loaders=(loader,), jobs=(DAILY,)))
        assert loads(graph, EL_TASK) == {RAW_ORDERS: "heuristic", RAW_CUSTOMERS: "heuristic"}
        notes = graph.nodes[EL_TASK].properties["notes"]
        assert any(n.startswith("its default_target_schema is from the Meltano Hub") for n in notes)

    def test_a_table_alone(self, shop):
        loader = {"name": "target-snowflake", "variant": "meltanolabs"}
        graph, _ = linked(shop, project(loaders=(loader,), jobs=(job("tap-csv target-snowflake"),)))
        assert loads(graph, f"{JOB}.tap-csv-to-target-snowflake") == {
            RAW_ORDERS: "heuristic",
            RAW_CUSTOMERS: "heuristic",
        }

    def test_another_database_matches_by_schema_and_table(self, shop):
        loader = {
            "name": "target-snowflake",
            "variant": "meltanolabs",
            "config": {"schema": "main_raw", "database": "warehouse"},
        }
        graph, _ = linked(shop, project(loaders=(loader,), jobs=(job("tap-csv target-snowflake"),)))
        assert loads(graph, f"{JOB}.tap-csv-to-target-snowflake") == {
            RAW_ORDERS: "heuristic",
            RAW_CUSTOMERS: "heuristic",
        }

    def test_an_extractor_nothing_runs(self, shop):
        """D-af: paired with the one loader, ``heuristic``."""
        graph, _ = linked(shop, project())
        task = f"{PLUGINS}.{EL}"
        assert loads(graph, task) == {RAW_ORDERS: "heuristic", RAW_CUSTOMERS: "heuristic"}
        assert graph.nodes[PLUGINS].subkind == "project"


class TestWildcards:
    """D-ab: every dbt source in the schema that no other stream of Meltano's names."""

    def test_every_source_in_the_schema(self, shop):
        tap = {**TAP, "select": ["*.*"]}
        graph, _ = linked(shop, project(extractors=(tap,), jobs=(DAILY,)))
        assert loads(graph, EL_TASK) == {RAW_ORDERS: "heuristic", RAW_CUSTOMERS: "heuristic"}
        edge = out(graph, EL_TASK)[EdgeKind.LOADS, RAW_ORDERS]
        assert edge.transformation == "loads a table the tap's catalog names, with Meltano"
        assert (
            "the extractor tap-csv selects *.*, so its streams are known only from the tap's "
            "catalog: it is taken to load every dbt source in main_raw that no other stream of "
            "Meltano's names"
        ) in graph.nodes[EL_TASK].properties["notes"]

    def test_less_what_it_excludes(self, shop):
        tap = {**TAP, "select": ["*.*", "!raw_customers.*"]}
        graph, _ = linked(shop, project(extractors=(tap,), jobs=(DAILY,)))
        assert loads(graph, EL_TASK) == {RAW_ORDERS: "heuristic"}

    def test_less_what_another_block_loads_by_name(self, shop):
        everything = {"name": "tap-all", "variant": "x", "select": ["*.*"]}
        orders = {**TAP, "select": ["raw_orders.*"]}
        jobs = (job("tap-csv target-duckdb", "tap-all target-duckdb"),)
        graph, _ = linked(shop, project(extractors=(orders, everything), jobs=jobs))
        assert loads(graph, EL_TASK) == {RAW_ORDERS: "inferred"}
        assert loads(graph, f"{JOB}.tap-all-to-target-duckdb") == {RAW_CUSTOMERS: "heuristic"}

    def test_less_what_an_extractor_no_job_runs_names(self, shop):
        """LP-8c3m: a table that another extractor's stream would have is not this block's, though
        no job runs that extractor and, with two loaders, which loads it is not known."""
        everything = {"name": "tap-all", "variant": "x", "select": ["*.*"]}
        customers = {**TAP, "select": ["raw_customers.*"]}
        other = {"name": "target-jsonl", "variant": "andyh1203"}
        graph, _ = linked(
            shop,
            project(
                extractors=(customers, everything),
                loaders=(DUCKDB, other),
                jobs=(job("tap-all target-duckdb"),),
            ),
        )
        assert loads(graph, f"{JOB}.tap-all-to-target-duckdb") == {RAW_ORDERS: "heuristic"}
        assert "that no other stream of Meltano's names" in " ".join(
            graph.nodes[f"{JOB}.tap-all-to-target-duckdb"].properties["notes"]
        )

    def test_a_schema_with_no_source_puts_nothing_in_the_graph(self, shop):
        tap = {**TAP, "select": ["*.*"]}
        loader = {**DUCKDB, "config": {"default_target_schema": "elsewhere"}}
        graph, _ = linked(shop, project(extractors=(tap,), loaders=(loader,), jobs=(DAILY,)))
        assert ours(graph) == {} and graph.readers[MELTANO].unlinked == 1


class TestStreamsTheConfigNames:
    """LP-8c3m: Widen's tap-rest-api-msdk sends one stream for each entry of its ``streams``
    setting, so a wildcard selects among those, and not every source in the loader's schema."""

    REST = {
        "name": "tap-rest-api-msdk",
        "variant": "widen",
        "pip_url": "tap-rest-api-msdk",
        "select": ["*.*"],
        "config": {"api_url": "https://example.com", "streams": [{"name": "raw_orders"}]},
    }
    TASK = f"{JOB}.tap-rest-api-msdk-to-target-duckdb"

    def link(self, shop, *extractors, block="tap-rest-api-msdk target-duckdb"):
        files = project(extractors=extractors, jobs=(job(block),))
        return linked(shop, files)

    def test_a_wildcard_selects_the_streams_its_config_names(self, shop):
        graph, scan = self.link(shop, self.REST)
        assert loads(graph, self.TASK) == {RAW_ORDERS: "inferred"}
        edge = out(graph, self.TASK)[EdgeKind.LOADS, RAW_ORDERS]
        assert edge.transformation == "loads, with Meltano"
        text = (shop / PROJECT).read_text(encoding="utf-8").splitlines()
        line = edge.evidence[0].location.start_line  # from 0
        assert text[line].strip() == "- name: raw_orders"
        assert "*.* selects it among the streams the extractor's config names" in notes(
            scan, task="tap-rest-api-msdk-to-target-duckdb"
        )

    def test_the_rules_pick_among_them(self, shop):
        config = {"streams": [{"name": "raw_orders"}, {"name": "raw_customers"}]}
        tap = {**self.REST, "select": ["*.*", "!raw_orders.*"], "config": config}
        graph, _ = self.link(shop, tap)
        assert loads(graph, self.TASK) == {RAW_CUSTOMERS: "inferred"}

    def test_a_plugin_that_inherits_from_it_has_its_own_streams(self, shop):
        """As in EJOOSTEROP/mimodast: each extractor inherits the tap, with streams of its own."""
        base = {k: v for k, v in self.REST.items() if k not in ("select", "config")}
        usgs = {
            "name": "stg_usgs",
            "inherit_from": "tap-rest-api-msdk",
            "config": {"streams": [{"name": "raw_orders"}]},
            "select": ["*.*"],
        }
        graph, _ = self.link(shop, base, usgs, block="stg_usgs target-duckdb")
        assert loads(graph, f"{JOB}.stg_usgs-to-target-duckdb") == {RAW_ORDERS: "inferred"}

    @pytest.mark.parametrize(
        "change",
        [
            {"variant": "other"},  # another variant's config is not read
            {"config": {"streams": [{"name": "$STREAM"}]}},  # a name from the shell
            {"config": {"streams": [{"path": "/orders"}]}},  # an entry with no name
            {"config": {"streams": "raw_orders"}},  # not a list
        ],
    )
    def test_otherwise_d_ab_applies(self, shop, change):
        graph, _ = self.link(shop, {**self.REST, **change})
        assert loads(graph, self.TASK) == {RAW_ORDERS: "heuristic", RAW_CUSTOMERS: "heuristic"}


class TestModels:
    def test_a_stream_into_a_model_s_table(self, shop):
        """D-u: no edge, and an unknown that names the model."""
        tap = {**TAP, "select": ["orders.*"]}
        loader = {**DUCKDB, "config": {"default_target_schema": "main"}}
        graph, _ = linked(shop, project(extractors=(tap,), loaders=(loader,), jobs=(DAILY,)))
        assert loads(graph, EL_TASK) == {}
        [(subject, why)] = unknowns(graph)
        assert subject == EL_TASK and f"{S}.orders" in why
        assert "so Meltano would write over it" in why

    def test_several_relations_end_with_the_name(self, shop):
        """D-m: a table alone that several relations' names end with."""
        add_sources(shop, "raw_orders", schema="other")
        loader = {"name": "target-snowflake", "variant": "meltanolabs"}
        tap = {**TAP, "select": ["raw_orders.*"]}
        graph, _ = linked(
            shop,
            project(extractors=(tap,), loaders=(loader,), jobs=(job("tap-csv target-snowflake"),)),
        )
        task = f"{JOB}.tap-csv-to-target-snowflake"
        assert loads(graph, task) == {}
        [(subject, why)] = unknowns(graph)
        assert subject == task and "is the end of 2 relations' names" in why


class TestUnknowns:
    def test_a_schema_from_the_shell_that_may_touch_dbt(self, shop):
        """The table alone is a source's, so the pipeline is in the graph, with its unknown."""
        loader = {**DUCKDB, "config": {"default_target_schema": "$SCHEMA"}}
        graph, _ = linked(shop, project(loaders=(loader,), jobs=(DAILY,)))
        assert loads(graph, EL_TASK) == {}
        [(subject, why)] = unknowns(graph)
        assert subject == EL_TASK and "default_target_schema is $SCHEMA" in why

    def test_one_that_touches_nothing_is_counted(self, shop):
        tap = {**TAP, "select": ["events.*"]}
        loader = {**DUCKDB, "config": {"default_target_schema": "$SCHEMA"}}
        graph, _ = linked(shop, project(extractors=(tap,), loaders=(loader,), jobs=(DAILY,)))
        summary = graph.readers[MELTANO]
        assert ours(graph) == {} and (summary.unlinked, summary.opaque_tasks) == (1, 1)

    def test_several_loaders_for_an_extractor_nothing_runs(self, shop):
        snowflake = {
            "name": "target-snowflake",
            "variant": "meltanolabs",
            "config": {"schema": "x"},
        }
        graph, _ = linked(shop, project(loaders=(DUCKDB, snowflake)))
        [(subject, why)] = unknowns(graph)
        assert subject == PLUGINS and "several loaders, target-duckdb, target-snowflake" in why

    def test_a_file_that_cannot_be_parsed(self, shop):
        graph, _ = linked(shop, "plugins: [\n", valid=False)
        [(subject, why)] = unknowns(graph)
        assert subject == f"meltano:{PROJECT}" and why.startswith(f"{PROJECT}:2: the YAML cannot")

    def test_another_plugin_s_command_is_counted(self, shop):
        sqlfluff = {"name": "sqlfluff", "variant": "sqlfluff", "commands": {"lint": "lint"}}
        daily = job("tap-csv target-duckdb", "sqlfluff:lint")
        graph, _ = linked(shop, project(utilities=(sqlfluff,), jobs=(daily,)))
        assert f"{JOB}.sqlfluff:lint" in ours(graph)
        assert graph.readers[MELTANO].opaque_tasks == 1


class TestAnnotations:
    def test_a_declared_task_is_linked(self, shop):
        lineage = (
            "pipelines:\n  - pipeline_id: meltano/job/daily\n    tool: meltano\n"
            f"    tasks:\n      - {{task_id: declared, produces: [{RAW_ORDERS}]}}\n"
        )
        graph, _ = linked(shop, project(jobs=(DAILY,)), annotations=lineage)
        assert loads(graph, f"{JOB}.declared") == {RAW_ORDERS: "declared"}
        assert loads(graph, EL_TASK) == SHOP

    def test_it_answers_an_unknown(self, shop):
        loader = {**DUCKDB, "config": {"default_target_schema": "$SCHEMA"}}
        lineage = (
            "pipelines:\n  - pipeline_id: meltano/job/daily\n    tool: meltano\n"
            f"    tasks:\n      - {{task_id: {EL}, produces: [{RAW_ORDERS}]}}\n"
        )
        graph, _ = linked(shop, project(loaders=(loader,), jobs=(DAILY,)), annotations=lineage)
        assert unknowns(graph) == []
        assert loads(graph, EL_TASK) == {RAW_ORDERS: "declared"}

    def test_an_acknowledgement(self, shop):
        loader = {**DUCKDB, "config": {"default_target_schema": "$SCHEMA"}}
        text = project(loaders=(loader,), jobs=(DAILY,))
        answer = f"acknowledged:\n  - {{dag_id: meltano/job/daily, task_id: {EL}}}\n"
        graph, _ = linked(shop, text, annotations=answer)
        assert unknowns(graph) == [] and EL_TASK in ours(graph)
        # One for another task answers nothing
        answer = "acknowledged:\n  - {dag_id: meltano/job/daily, task_id: other}\n"
        graph, _ = linked(shop, text, annotations=answer)
        assert [subject for subject, _ in unknowns(graph)] == [EL_TASK]


class TestTheGraph:
    def test_link_and_unlink(self, tmp_path):
        graph, scan = linked(make_shop(tmp_path / "shop", meltano=True))
        before = len(list(graph.edges))
        READER.link(graph, scan)
        assert len(list(graph.edges)) == before  # a second link replaces the first
        READER.unlink(graph)
        assert ours(graph) == {} and MELTANO not in graph.readers

    @pytest.mark.parametrize(
        "change",
        [
            {"names": ["a", "b", "c", "d"]},
            {"names": ["a"]},
            {"names": ["a", 1]},
            {"subkind": "dag"},
            {"file": None},
        ],
    )
    def test_a_pipeline_of_the_wrong_shape_is_left_out(self, tmp_path, change):
        graph, scan = linked(make_shop(tmp_path / "shop", meltano=True))
        scan["pipelines"][0].update(change)
        fresh = MetadataGraph()
        READER.link(fresh, scan)
        assert ours(fresh) == {} and fresh.readers[MELTANO].pipelines == 0

    def test_a_stream_of_the_wrong_shape_is_left_out(self, tmp_path):
        graph, scan = linked(make_shop(tmp_path / "shop", meltano=True))
        task = scan["pipelines"][0]["tasks"][0]
        task["streams"][0]["parts"] = ["a", "b", "c", "d"]
        task["streams"][1]["parts"] = [None, None]
        task["streams"].append(
            {"stream": "x", "parts": "main_raw.raw_orders", "file": PROJECT, "line": 1}
        )
        READER.link(graph, scan)
        assert loads(graph, EL_TASK) == {}
