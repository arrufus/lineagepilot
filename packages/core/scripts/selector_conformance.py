"""Check the selector engine against real ``dbt ls`` (task 5.1, design section 6.2).

dbt changed wildcard matching in 1.10, so the engine's semantics follow the manifest's dbt version,
and CI runs this with dbt on both sides of that change:

    uv run --with dbt-core==1.12.6 --with dbt-duckdb==1.11.1 python scripts/selector_conformance.py
    uv run --with dbt-core==1.9.10 --with dbt-duckdb==1.9.6 python scripts/selector_conformance.py

Each selection is asked for twice: for the models it picks, and, as a command that runs tests asks,
for the tests (LP-9329). Some are asked again with each ``--indirect-selection`` (LP-ishc), and
some in a project that marks a default selector (LP-66uw). YAML selectors that name others are
asked for as ``dbt run``, ``dbt test`` and ``dbt build`` each select them (LP-9xqb): dbt changed
those in 1.12, and what they pick depends on the resource types the command runs.

dbt runs only on tests/fixtures/airflow/dbt/shop, a project written for spike S3, in a temporary
copy, against an in-memory database. With ``--record FILE``, the answers are written to that file:
tests/fixtures/airflow/dbt/shop_dbt_ls*.json are what the offline tests read.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from lineagepilot_core.readers.common.dbt_commands import RUNS
from lineagepilot_core.readers.common.manifest import manifest_from_dict
from lineagepilot_core.readers.common.selector import EAGER, INDIRECT, TESTS, select

FIXTURES = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "airflow" / "dbt"
FIXTURE = FIXTURES / "shop"

# (label, select, exclude, YAML selector). A label starting UNSUPPORTED must answer unknown.
CASES: list[tuple[str, list[str], list[str], str | None]] = [
    ("bare name", ["stg_customers"], [], None),
    ("all parents", ["+customer_ltv"], [], None),
    ("all children", ["fct_orders+"], [], None),
    ("1 parent level", ["1+fct_orders"], [], None),
    ("1 child level", ["fct_orders+1"], [], None),
    ("n+ both sides", ["2+customer_ltv+1"], [], None),
    ("@ childrens parents", ["@stg_payments"], [], None),
    ("@ through relationships test", ["@fct_orders"], [], None),
    ("tag", ["tag:finance"], [], None),
    ("intersection", ["tag:staging,config.materialized:view"], [], None),
    ("union in one arg", ["tag:daily tag:core"], [], None),
    ("union across args", ["tag:daily", "tag:core"], [], None),
    ("path folder", ["path:models/staging"], [], None),
    ("path file", ["path:models/marts/finance/fct_orders.sql"], [], None),
    ("path glob", ["path:models/marts/*/dim_*.sql"], [], None),
    ("default path method", ["models/reporting"], [], None),
    ("default file method", ["fct_orders.sql"], [], None),
    ("file stem", ["file:py_scores"], [], None),
    ("fqn package path", ["fqn:shop.marts.finance"], [], None),
    ("unscoped folder fqn", ["marts"], [], None),
    ("full fqn", ["shop.staging.stg_orders"], [], None),
    ("wildcard contains", ["*orders*"], [], None),
    # Where dbt 1.10 changed: a bare wildcard also matches the leaf name, so this finds nothing
    # on dbt 1.9 and four models on 1.12
    ("wildcard prefix", ["stg_*"], [], None),
    ("config.materialized", ["config.materialized:incremental"], [], None),
    ("config + children", ["config.materialized:ephemeral+"], [], None),
    ("resource_type", ["resource_type:model"], [], None),
    ("source children", ["source:raw+"], [], None),
    ("source table children", ["source:raw.payments+"], [], None),
    ("source tag + depth", ["tag:raw_data+1"], [], None),
    ("versioned all", ["fct_revenue"], [], None),
    ("versioned dot", ["fct_revenue.v1"], [], None),
    ("versioned underscore", ["fct_revenue_v2"], [], None),
    ("package intersect tag", ["package:shop,tag:pii"], [], None),
    ("python model config tag", ["tag:ml"], [], None),
    ("tag wildcard", ["tag:fin*"], [], None),
    ("select + exclude", ["+rpt_weekly"], ["tag:staging"], None),
    (
        "path + two excludes",
        ["path:models"],
        ["tag:deprecated", "config.materialized:ephemeral"],
        None,
    ),
    ("everything", [], [], None),
    ("yaml selector union+exclude", [], [], "nightly"),
    ("yaml selector children", [], [], "finance_and_children"),
    ("yaml selector intersection", [], [], "core_not_python"),
    ("yaml selector parents depth", [], [], "upstream_of_ltv"),
    # Task 10.3 (S2): what the manifest answers for groups, access and versions
    ("group", ["group:finance"], [], None),
    ("group wildcard + children", ["group:fin*+"], [], None),
    ("access public", ["access:public"], [], None),
    ("access protected", ["access:protected"], [], None),
    ("access private", ["access:private"], [], None),
    ("access intersect group", ["access:public,group:finance"], [], None),
    ("version latest", ["version:latest"], [], None),
    ("version old", ["version:old"], [], None),
    ("version prerelease", ["version:prerelease"], [], None),
    ("version none + exclude group", ["version:none"], ["group:finance"], None),
    ("yaml selector group and access", [], [], "finance_group_public"),
    # LP-9329: the tests a selection picks, which dbt adds to each part before it combines them
    ("test_type generic", ["test_type:generic"], [], None),
    ("test_type schema, the older name", ["test_type:schema"], [], None),
    ("test_type singular", ["test_type:singular"], [], None),
    ("test_type data", ["test_type:data"], [], None),
    ("test_type unit", ["test_type:unit"], [], None),
    ("all but unit tests", [], ["test_type:unit"], None),
    ("a model's unit tests", ["fct_orders,test_type:unit"], [], None),
    ("a model without its data tests", ["fct_orders"], ["test_type:data"], None),
    ("a folder without its unit tests", ["marts"], ["test_type:unit"], None),
    ("parents of singular tests", ["1+test_type:singular"], [], None),
    ("a tag only tests have", ["tag:nightly_checks"], [], None),
    ("a singular test by name", ["assert_every_customer_has_ltv"], [], None),
    ("a singular test's folder", ["path:tests/finance"], [], None),
    ("an excluded model takes the tests it shares", ["dim_customers"], ["customer_ltv"], None),
    ("tests of a config", ["config.severity:warn"], [], None),
    ("yaml selector without unit tests", [], [], "finance_but_unit_tests"),
    ("UNSUPPORTED exposure method", ["+exposure:weekly_report"], [], None),
    ("UNSUPPORTED test_name method", ["1+test_name:relationships"], [], None),
    # LP-ishc: a YAML selector that says which tests come with each of its parts
    ("yaml selector, cautious", [], [], "cautious_orders"),
    ("yaml selector, cautious parts that share a test", [], [], "cautious_parts"),
    ("yaml selector, buildable and empty parts", [], [], "buildable_and_empty"),
    ("yaml selector, an exclusion without its tests", [], [], "finance_but_orders_alone"),
    ("yaml selector, a cautious one by name", [], [], "cautious_orders_and_products"),
]
# Asked with each of INDIRECT but the default (LP-ishc)
INDIRECT_CASES: list[tuple[str, list[str], list[str], str | None]] = [
    ("a model that shares a test", ["fct_orders"], [], None),
    ("a test whose parents two parts select", ["fct_orders", "dim_customers"], [], None),
    ("a test that only an intersection reaches", ["fct_orders,dim_customers"], [], None),
    (
        "an intersection that has a test's parents",
        ["tag:core,customer_ltv+ 1+customer_ltv"],
        [],
        None,
    ),
    ("parents above", ["customer_ltv"], [], None),
    ("a model and its parents", ["+fct_orders"], [], None),
    ("an exclusion that shares a test", ["tag:core"], ["customer_ltv"], None),
    ("an exclusion alone", [], ["dim_customers"], None),
    ("tests by their type", ["fct_orders,test_type:generic"], ["test_type:unit"], None),
    ("a source and what reads it", ["source:raw+1"], [], None),
    ("yaml selector that does not say", [], [], "finance_but_unit_tests"),
    ("yaml selector that says", [], [], "cautious_parts"),
]
# Asked where the named YAML selector is marked ``default: true`` (LP-66uw): what dbt runs with no
# selection, and only then
DEFAULT_CASES: list[tuple[str, list[str], list[str], str | None, str | None, str]] = [
    ("default selector", [], [], None, None, "nightly"),
    ("default selector, an exclusion alone", [], ["dim_customers"], None, None, "nightly"),
    ("default selector, a selection", ["stg_payments"], [], None, None, "nightly"),
    ("default selector, another by name", [], [], "core_not_python", None, "nightly"),
    ("default selector, cautious", [], [], None, "cautious", "nightly"),
    ("default selector, empty", [], [], None, "empty", "nightly"),
    ("default selector that says which tests", [], [], None, None, "cautious_parts"),
]
# Asked where ``selectors.yml`` has these too, once for each of COMMANDS (LP-9xqb). dbt before 1.12
# reads a selector only after the one it names, so each comes after the one it names
NAMING = """
  - name: just_ltv
    definition: {method: fqn, value: customer_ltv}
  - name: finance_below
    definition: {method: selector, value: finance_but_unit_tests, children: true}
  - name: ltv_one_up
    definition: {method: selector, value: just_ltv, parents: true, parents_depth: 1}
  - name: below_less_one
    definition: {value: finance_below, method: selector, exclude: ["fqn:fct_orders"]}
  - name: raw_sources
    definition: "source:raw"
  - name: raw_below
    definition: {method: selector, value: raw_sources, children: true, children_depth: 1}
  - name: orders_around
    definition: {value: cautious_orders, method: selector, childrens_parents: true}
  - name: named_with_its_exclude
    definition:
      union:
        - {method: selector, value: finance_but_orders_alone}
        - {method: fqn, value: stg_customers}
  - name: written_with_its_exclude
    definition:
      union:
        - {method: tag, value: finance, exclude: ["fqn:fct_orders"]}
        - {method: fqn, value: stg_customers}
"""
COMMANDS = ("run", "test", "build")
NAMING_CASES: list[tuple[str, list[str], list[str], str | None]] = [
    ("a named selector and its children", [], [], "finance_below"),
    ("a named selector and one level of parents", [], [], "ltv_one_up"),
    ("a named selector less a model", [], [], "below_less_one"),
    ("a named selector of sources and its children", [], [], "raw_below"),
    ("a named selector with @", [], [], "orders_around"),
    ("a named selector that excludes, in a union", [], [], "named_with_its_exclude"),
    ("a part of a union that excludes", [], [], "written_with_its_exclude"),
]
# dbt before 1.12 refuses these
SINCE_1_12: list[tuple[str, list[str], list[str], str | None]] = [
    ("selector: in --select", ["selector:just_ltv"], [], None),
    ("selector: with parents", ["1+selector:just_ltv"], [], None),
    ("selector: with a wildcard", ["selector:cautious_*"], [], None),
    ("selector: in an intersection", ["selector:finance_below,tag:core"], [], None),
    ("selector: in --exclude", [], ["selector:cautious_orders+1"], None),
    ("selector: of sources", ["selector:raw_sources+"], [], None),
]


def dbt(project: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "False",
        "DO_NOT_TRACK": "1",
        "DBT_USE_COLORS": "False",
    }
    executable = shutil.which("dbt", path=str(Path(sys.executable).parent))
    command = [executable or "dbt", "--quiet", "--no-use-colors", *args]
    command += ["--project-dir", str(project), "--profiles-dir", str(project)]
    return subprocess.run(
        command, capture_output=True, text=True, env=env, cwd=project, timeout=300
    )


def parsed(project: Path) -> dict:
    # A partial parse leaves the manifest's selectors as they were when only they changed
    done = dbt(project, "parse", "--no-partial-parse")
    if done.returncode != 0:
        raise SystemExit(done.stdout + done.stderr)
    return json.loads((project / "target" / "manifest.json").read_text(encoding="utf-8"))


def mark_default(project: Path, name: str) -> None:
    """``default: true`` on one selector of the fixture's ``selectors.yml``."""
    text = (FIXTURE / "selectors.yml").read_text(encoding="utf-8")
    entry = f"  - name: {name}\n"
    if text.count(entry) != 1:
        raise SystemExit(f"selectors.yml has no {name}")
    marked = text.replace(entry, f"{entry}    default: true\n")
    (project / "selectors.yml").write_text(marked, encoding="utf-8", newline="\n")


def answers(project: Path, default: str | None = None) -> list[dict]:
    asked = [(*case, None) for case in CASES]
    asked += [(f"{c[0]}, {i}", *c[1:], i) for i in INDIRECT if i != EAGER for c in INDIRECT_CASES]
    if default is not None:
        asked = [case[:5] for case in DEFAULT_CASES if case[5] == default]
    return [ask(project, *case, default=default) for case in asked]


def naming_answers(project: Path, version: str) -> list[dict]:
    asked = list(NAMING_CASES)
    if tuple(int(part) for part in version.split(".")[:2]) >= (1, 12):
        asked += SINCE_1_12
    return [
        ask(project, f"{c[0]}, {command}", *c[1:], None, command=command)
        for c in asked
        for command in COMMANDS
    ]


def ask(
    project: Path,
    label: str,
    chosen: list[str],
    excluded: list[str],
    selector: str | None,
    indirect: str | None,
    default: str | None = None,
    command: str | None = None,
) -> dict:
    # dbt ls picks what a command does when it is given the resource types the command runs. No
    # function is in the project, and dbt 1.9 does not know the type
    types = [t for t in RUNS[command] if t != "function"] if command else ["model", *TESTS]
    args = ["ls", "--output", "json", "--output-keys", "unique_id"]
    args += [a for kind in types for a in ("--resource-type", kind)]
    args += [*(["--select", *chosen] if chosen else [])]
    args += [*(["--exclude", *excluded] if excluded else [])]
    args += [*(["--selector", selector] if selector else [])]
    args += [*(["--indirect-selection", indirect] if indirect else [])]
    done = dbt(project, *args)
    lines = (line for line in done.stdout.splitlines() if line.strip().startswith("{"))
    ids = sorted(json.loads(line)["unique_id"] for line in lines)
    return {
        "label": label,
        "select": chosen,
        "exclude": excluded,
        "selector": selector,
        "indirect_selection": indirect,
        "default_selector": default,
        "command": command,
        "dbt_returncode": done.returncode,
        "dbt_ids": [i for i in ids if i.startswith("model.")],
        "dbt_test_ids": [i for i in ids if i.split(".")[0] in TESTS],
    }


def compare(manifest, recorded: list[dict]) -> list[str]:
    problems = []
    for case in recorded:
        asked = (case["select"], case["exclude"], case["selector"], ("model",))
        runs = RUNS[case["command"]] if case["command"] else None
        got = select(manifest, *asked, runs=runs)
        if case["label"].startswith("UNSUPPORTED"):
            if not got.unknown:
                problems.append(f"{case['label']}: the engine should say unknown")
        elif got.unknown:
            problems.append(f"{case['label']}: the engine said unknown: {got.reason}")
        else:
            kind = case["indirect_selection"] or EAGER
            ran = select(manifest, *asked, tests=True, indirect=kind, runs=runs)
            compared = [
                ("models", got.ids, case["dbt_ids"]),
                ("models, with tests", ran.ids, case["dbt_ids"]),
                ("tests", ran.tests, case["dbt_test_ids"]),
            ]
            if case["command"] in ("run", "test"):  # it runs one of the two
                compared = compared[:2] if case["command"] == "run" else compared[2:]
            for kind, engine, theirs in compared:
                if engine != set(theirs):
                    only = f"only dbt {sorted(set(theirs) - engine)}; "
                    only += f"only the engine {sorted(engine - set(theirs))}"
                    problems.append(f"{case['label']}: {kind}: {only}")
    return problems


def main() -> int:
    with tempfile.TemporaryDirectory() as work:
        project = Path(work) / "shop"
        shutil.copytree(FIXTURE, project, ignore=shutil.ignore_patterns("target", "logs"))
        raw = parsed(project)
        recorded = answers(project)
        problems = compare(manifest_from_dict(raw), recorded)
        for default in dict.fromkeys(case[5] for case in DEFAULT_CASES):
            mark_default(project, default)
            manifest = manifest_from_dict(parsed(project))
            found = answers(project, default)
            problems += compare(manifest, found)
            recorded += found
        version = raw["metadata"]["dbt_version"]
        text = (FIXTURE / "selectors.yml").read_text(encoding="utf-8") + NAMING
        (project / "selectors.yml").write_text(text, encoding="utf-8", newline="\n")
        naming = parsed(project)["selectors"]
        found = naming_answers(project, version)
        problems += compare(manifest_from_dict({**raw, "selectors": naming}), found)
        recorded += found
    agreed = len(recorded) - len({p.split(": ")[0] for p in problems})
    sys.stdout.write(f"dbt {version}: {agreed} of {len(recorded)} expressions agree\n")
    for problem in problems:
        sys.stdout.write(f"  {problem}\n")
    if "--record" in sys.argv:
        record = Path(sys.argv[sys.argv.index("--record") + 1])
        payload = {
            "dbt_version": version,
            "adapter_type": raw["metadata"].get("adapter_type"),
            "generated_at": raw["metadata"].get("generated_at"),
            # As this dbt writes them in the manifest, with those of the fixture
            "naming_selectors": naming,
            "cases": recorded,
        }
        record.write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8", newline="\n")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
