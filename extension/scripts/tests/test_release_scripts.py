"""The Phase 6 build scripts: the sample project, the third-party notices, the release check, and
the licence (tasks 6.1 and 6.2). Run with the other script tests:

    uv run --project ../packages/lsp --locked pytest --no-cov -p no:cacheprovider scripts/tests
"""

from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
REPO = ROOT.parent
sys.path.insert(0, str(ROOT / "scripts"))

import build_sample  # noqa: E402
import check_vsix  # noqa: E402
import release_check  # noqa: E402
import third_party_notices as notices  # noqa: E402

PACKAGE = json.loads((ROOT / "package.json").read_text(encoding="utf-8"))


# The licence (decision D-5)


def test_every_copy_of_the_licence_is_the_same_mit_licence():
    text = (REPO / "LICENSE").read_text(encoding="utf-8")
    assert text.startswith("MIT License\n")
    for copy in (ROOT / "LICENSE", REPO / "packages" / "core" / "LICENSE", REPO / "packages" / "lsp" / "LICENSE"):
        assert copy.read_text(encoding="utf-8") == text, copy
    assert PACKAGE["license"] == "MIT"
    assert "--skip-license" not in PACKAGE["scripts"]["package"]
    for package in ("core", "lsp"):
        pyproject = (REPO / "packages" / package / "pyproject.toml").read_text(encoding="utf-8")
        assert 'license = "MIT"' in pyproject, package


# The sample project (task 6.1)


def test_the_sample_is_the_fixture_without_its_tooling_plus_its_own_files():
    files = build_sample.planned()
    assert build_sample.problems(files) == []
    fixture = build_sample.FIXTURE
    assert files["target/manifest.json"] == (fixture / "target" / "manifest.json").read_bytes()
    assert files["models/marts/orders.sql"] == (fixture / "models" / "marts" / "orders.sql").read_bytes()
    assert "make_fixture.py" not in files and "PROVENANCE.json" not in files
    assert {"README.md", ".gitignore", build_sample.MARKER} <= set(files)
    assert json.loads(files[build_sample.MARKER])["sample"] == "impact-shop"
    # Every file the change edits is in the project, and its manifest goes in target/
    change = [p for p in files if p.startswith(build_sample.CHANGE + "/")]
    assert sorted(change) == [
        "changes/rename-order-total/models/marts/orders.sql",
        "changes/rename-order-total/models/marts/orders.yml",
        "changes/rename-order-total/target/manifest.json",
    ]
    ignored = files[".gitignore"].decode().split()
    assert {"target/", "changes/"} <= set(ignored)


def test_sample_problems_are_reported(tmp_path):
    files = build_sample.planned()
    del files["target/catalog.json"]
    files["changes/rename-order-total/models/marts/missing.sql"] = b"select 1"
    assert build_sample.problems(files) == [
        "missing: target/catalog.json",
        "the change edits models/marts/missing.sql, which is not in the sample",
    ]
    assert build_sample.problems({})[:2] == ["missing: dbt_project.yml", "missing: target/manifest.json"]
    with pytest.raises(SystemExit, match="the fixture has no"):
        build_sample.planned(fixture=tmp_path)


def test_writing_and_checking_the_sample(tmp_path):
    files = build_sample.planned()
    out = tmp_path / "sample"
    assert not build_sample.up_to_date(files, out)
    build_sample.write(files, out)
    assert build_sample.up_to_date(files, out)
    (out / "models" / "stray.sql").write_text("select 1")
    assert not build_sample.up_to_date(files, out)
    build_sample.write(files, out)  # starts again from nothing
    assert build_sample.up_to_date(files, out)
    (out / "README.md").write_text("changed")
    assert not build_sample.up_to_date(files, out)


def _git(cwd: Path, *args: str) -> None:
    env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
           "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
    subprocess.run(["git", *args], cwd=cwd, env=env, check=True, capture_output=True)


@pytest.mark.skipif(shutil.which("git") is None, reason="needs git")
def _review(root: Path) -> dict:
    from lineagepilot_core.cli import main

    out = io.StringIO()
    main(["review", "--project-dir", str(root), "--no-cache", "--json"], out=out)
    return json.loads(out.getvalue())


def test_the_samples_walkthrough_gives_the_review_its_readme_promises(tmp_path):
    """What a user of the sample does: commit it, apply the change, review. The README and the
    walkthrough say what this finds, so this checks they are right."""
    root = tmp_path / "lineagepilot-sample"
    build_sample.write(build_sample.planned(), root)
    _git(root, "init", "-q", "-b", "main")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "The sample as copied")
    # What LineagePilot: Apply the Sample Change copies
    change = root / build_sample.CHANGE
    for path in sorted(change.rglob("*")):
        if path.is_file():
            shutil.copyfile(path, root / path.relative_to(change))
    review = _review(root)
    # The CLI writes protocol 2's kinds: an Airflow task is a task, with its tool on the row. A
    # Dagster job and schedule are pipelines (task 8.9)
    assert review["summary"]["impacted"] == {
        "consumer": 14, "exposure": 1, "model": 4, "pipeline": 2, "task": 20,
    }
    tasks = [n["tool"] for n in review["impacted"] if n["kind"] == "task"]
    assert (tasks.count("airflow"), tasks.count("dagster")) == (4, 4)
    # The dbt that the dlt pipeline and the Meltano job run, and the OpenLineage job that reads the
    # mart (task 11.7)
    assert {n["id"] for n in review["impacted"] if n["tool"] in ("dlt", "meltano", "openlineage")} == {
        "dlt:shop.dbt:impact_shop", "meltano:meltano/job/daily.dbt-duckdb:build",
        "openlineage:finance/export_orders.export_orders",
    }
    # The Databricks bundle and the workflows (task 10.9), each with what its rows are in
    rows = {
        tool: sorted((n["pipeline"]["pipeline"], n["name"]) for n in review["impacted"] if n["tool"] == tool)
        for tool in ("databricks", "github_actions")
    }
    assert rows == {
        "databricks": [
            ("impact_shop/job/nightly", "build"), ("impact_shop/job/nightly", "customer_scores"),
            ("impact_shop/job/nightly", "revenue_report"),
            ("impact_shop/pipeline/landing", "best_customers"), ("impact_shop/pipeline/landing", "open_orders"),
            ("impact_shop/pipeline/landing", "support.open_orders_by_customer"),
        ],
        "github_actions": [("nightly.yml", "build"), ("nightly.yml", "customer_revenue"), ("nightly.yml", "report")],
    }
    [bundles] = [s["bundles"] for s in review["pipelines"] if s["tool"] == "databricks"]
    assert bundles == [{"name": "impact_shop", "target": "dev", "reason": None}]
    [checks] = [s["pullRequestOnly"] for s in review["pipelines"] if s["tool"] == "github_actions"]
    assert checks == {"runs": 1, "mayRun": 0}
    dagster = {n["subkind"] for n in review["impacted"] if n["tool"] == "dagster"}
    assert dagster == {"dbt_assets", "job", "schedule", "asset"}
    # The semantic layer on the mart: the metric that only counts orders is at model level
    semantic = {
        n["name"]: n["reach"]
        for n in review["impacted"]
        if n["kind"] == "consumer" and n["tool"] == "dbt_semantic"
    }
    assert semantic["revenue"] == "column" and semantic["order_count"] == "model"
    # What reads the mart from BI tools (task 9.9): the fields on the renamed column, by tool
    bi = [n["tool"] for n in review["impacted"] if n["kind"] == "consumer" and n["tool"] != "dbt_semantic"]
    assert (bi.count("looker"), bi.count("lightdash"), bi.count("powerbi")) == (2, 2, 4)
    page = next(n for n in review["impacted"] if n["id"] == "powerbi:page.Shop/a1b2c3d4e5f6a7b8c9d0")
    assert (page["name"], page["reach"]) == ("Revenue", "column")
    # The unparseable model, the loop, the Dagster asset that runs dbt, the workflow started by
    # hand, the Liquid view, the M query. What the Python notebook reads is read (LP-p38q)
    assert review["summary"]["unknowns"] == 6
    [orders] = review["changedNodes"]
    assert orders["columns"]["removed"] == ["order_total"] and orders["columns"]["added"] == ["total_usd"]
    assert {u["subject"] for u in review["unknowns"]} == {
        "airflow:backfill", "dagster:operations.snapshots", "model.impact_shop.broken_report",
        "looker:view.regional_orders", "powerbi:table.Shop/Targets",
        "github_actions:rebuild.yml.rebuild",
    }
    readme = (ROOT / "sample-extras" / "README.md").read_text(encoding="utf-8")
    assert "reaches four models, the dashboard, the metrics whose measures and filters read" in readme
    assert "`order_count` counts orders and reads no renamed column" in readme
    assert "the Liquid in the Looker view and the Power BI table whose name is built at run time" in readme
    assert "four Airflow tasks, and the Dagster definitions, job and schedule" in readme
    assert "the two Dagster assets that read them" in readme
    assert "the Dagster asset that runs dbt from Python, the workflow started by hand" in readme
    assert "the Power BI table whose name is built at run time are under **Unknowns**" in readme
    assert "the Lightdash chart, and the Power BI table's column and measure" in readme
    assert "three tasks of the Databricks job and three datasets of the pipeline" in readme
    assert "the three jobs of the workflow on a schedule" in readme
    assert "runs a Python notebook that reads a mart" in readme
    assert "the dbt run of the dlt pipeline and of the Meltano job, and the OpenLineage job" in readme

    # The last step: a change to the pipeline that loads a source
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "The rename")
    customers = root / "src" / "landing" / "customers.sql"
    customers.write_text(customers.read_text(encoding="utf-8") + "-- a comment\n", encoding="utf-8")
    review = _review(root)
    landing = "databricks:impact_shop/pipeline/landing"
    assert {n["id"] for n in review["changedNodes"]} == {f"{landing}.customer_files", f"{landing}.raw_customers"}
    reached = {n["id"] for n in review["impacted"]}
    assert {"source.impact_shop.shop.raw_customers", "model.impact_shop.stg_customers"} <= reached
    assert [n["id"] for n in review["upstream"]] == [f"{landing}.raw_customers"]
    assert "loads the source `raw_customers`" in readme and "to `stg_customers` and the models below it" in readme
    assert "lists the pipeline's streaming table under **Upstream**" in readme

    # And a change to the dlt pipeline, or to the Meltano project, that loads both sources (11.7)
    customers.write_text(customers.read_text(encoding="utf-8").replace("-- a comment\n", ""), encoding="utf-8")
    for path, loaders in (
        ("load/shop.py", ["dlt:shop.raw_customers", "dlt:shop.raw_orders"]),
        ("meltano/meltano.yml", ["meltano:meltano/job/daily.tap-csv-to-target-duckdb"]),
    ):
        changed = root / path
        before = changed.read_text(encoding="utf-8")
        changed.write_text(before + "# a comment\n", encoding="utf-8")
        review = _review(root)
        assert [n["id"] for n in review["upstream"]] == loaders
        reached = {n["id"] for n in review["impacted"]}
        assert {"model.impact_shop.stg_orders", "model.impact_shop.stg_customers", "model.impact_shop.orders"} <= reached
        changed.write_text(before, encoding="utf-8")
    assert "Add a comment to `load/shop.py`, the dlt pipeline, or to `meltano/meltano.yml`" in readme
    assert "with the dlt resources or the Meltano block under **Upstream**" in readme


# The third-party notices (task 6.2)


def _npm(root: Path, name: str, licence, files: dict[str, str]) -> None:
    directory = root / "node_modules" / name
    directory.mkdir(parents=True)
    (directory / "package.json").write_text(json.dumps({"name": name, "version": "1.0.0", "license": licence}))
    for filename, text in files.items():
        (directory / filename).write_text(text)
    (directory / "index.js").write_text("")


def _dist(libs: Path, name: str, metadata: str, licences: dict[str, str]) -> None:
    info = libs / f"{name}-1.0.dist-info"
    (info / "licenses").mkdir(parents=True)
    (info / "METADATA").write_text(f"Metadata-Version: 2.4\nName: {name}\nVersion: 1.0\n{metadata}")
    for filename, text in licences.items():
        (info / "licenses" / filename).write_text(text)


def test_npm_packages_are_found_from_what_the_bundles_read(tmp_path):
    _npm(tmp_path, "left", "MIT", {"LICENSE": "MIT text"})
    _npm(tmp_path, "@scope/right", {"type": "ISC"}, {"License.txt": "ISC text", "README.md": "not a licence"})
    _npm(tmp_path, "unused", "MIT", {"LICENSE": "x"})
    inputs = ["src/extension.ts", "node_modules/left/index.js", "node_modules/left/lib/a.js",
              "node_modules\\@scope\\right\\index.js"]
    packages = notices.npm_packages(inputs, root=tmp_path)
    assert [(p.name, p.licence, p.texts) for p in packages] == [
        ("@scope/right", "ISC", [("License.txt", "ISC text")]),
        ("left", "MIT", [("LICENSE", "MIT text")]),
    ]


def test_python_licences_from_expressions_licence_fields_and_classifiers(tmp_path):
    _dist(tmp_path, "expressed", "License-Expression: Apache-2.0\n", {"LICENSE.txt": "Apache"})
    _dist(tmp_path, "fielded", "License: MIT\n", {"LICENSE": "MIT"})
    _dist(tmp_path, "classified", "Classifier: License :: OSI Approved :: MIT License\n", {"LICENSE": "MIT"})
    _dist(tmp_path, "lineagepilot_core", "License-Expression: MIT\n", {"LICENSE": "ours"})
    packages = notices.python_packages(tmp_path)
    assert [(p.name, p.licence) for p in packages] == [("classified", "MIT"), ("expressed", "Apache-2.0"), ("fielded", "MIT")]
    assert packages[1].texts == [("LICENSE.txt", "Apache")]


def test_a_licence_off_the_list_or_without_its_text_fails():
    ok = notices.Package("npm", "a", "1", "MIT", [("LICENSE", "x")])
    copyleft = notices.Package("npm", "b", "1", "GPL-3.0", [("LICENSE", "x")])
    textless = notices.Package("PyPI", "c", "1", "MIT", [])
    assert notices.problems([ok]) == []
    found = notices.problems([copyleft, textless])
    assert "licence 'GPL-3.0' is not on the allowed list" in found[0]
    assert found[1] == "PyPI c 1: no licence file to include"


def test_the_notices_fence_every_text_safely():
    package = notices.Package("npm", "tricky", "1", "MIT", [("LICENSE", "has ``` in it")])
    text = notices.render([package], [])
    assert "````text\nhas ``` in it\n````" in text
    assert "| `tricky` | 1 | MIT |" in text


@pytest.mark.skipif(not (ROOT / "dist" / "bundled-inputs.json").exists() or not (ROOT / "bundled" / "libs").exists(),
                    reason="run node esbuild.mjs and scripts/bundle_libs.py first")
def test_every_package_that_ships_has_an_allowed_licence_and_its_text():
    inputs = json.loads((ROOT / "dist" / "bundled-inputs.json").read_text(encoding="utf-8"))
    npm, python = notices.npm_packages(inputs), notices.python_packages()
    assert notices.problems([*npm, *python]) == []
    assert {"react", "zod", "vscode-languageclient", "@xyflow/react"} <= {p.name for p in npm}
    assert {"pygls", "sqlglot", "PyYAML"} <= {p.name for p in python}


# The release check (task 6.2)

CHANGELOG = """# Changelog

## 0.2.0

- Second.

## 0.1.0 (beta)

- First.
- Still first.

## 0.0.1
"""


def test_a_matching_tag_passes_and_gives_its_notes():
    problems, facts = release_check.check("v0.1.0", {"version": "0.1.0"}, CHANGELOG)
    assert problems == []
    assert facts == {"version": "0.1.0", "notes": "- First.\n- Still first."}
    _, facts = release_check.check("v1.0.0", {"version": "1.0.0"}, "## 1.0.0\n\nDone.\n")
    assert facts["notes"] == "Done."


@pytest.mark.parametrize(
    "tag, version, changelog, expected",
    [
        ("v0.1.1", "0.1.0", CHANGELOG, "does not match package.json version 0.1.0"),
        ("0.1.0", "0.1.0", CHANGELOG, "is not v<major>.<minor>.<patch>"),
        ("v0.1.0-beta.1", "0.1.0", CHANGELOG, "is not v<major>.<minor>.<patch>"),
        ("v0.1", "0.1", CHANGELOG, "is not major.minor.patch"),
        ("v0.3.0", "0.3.0", CHANGELOG, "CHANGELOG.md has no section '## 0.3.0'"),
        ("v0.0.1", "0.0.1", CHANGELOG, "CHANGELOG.md has no section '## 0.0.1' with text"),
        ("v0.1.0", "0.1.0", "## 0.1.00\n\nx\n", "CHANGELOG.md has no section"),
    ],
)
def test_a_mismatch_fails(tag, version, changelog, expected):
    problems, _ = release_check.check(tag, {"version": version}, changelog)
    assert any(expected in p for p in problems), problems


def test_the_python_packages_must_say_the_version(tmp_path):
    """The CLI, the server and its snapshots report the bundled packages' version (LP-16z)."""
    for relative in release_check.PYTHON_PACKAGES:
        path = tmp_path / relative
        path.parent.mkdir(parents=True)
        path.write_text('"""Docs."""\n\n__version__ = "0.1.0"\n', encoding="utf-8")
    found = release_check.python_versions(tmp_path)
    assert set(found.values()) == {"0.1.0"}
    assert release_check.check("v0.1.0", {"version": "0.1.0"}, CHANGELOG, found)[0] == []
    (tmp_path / release_check.PYTHON_PACKAGES[1]).write_text('__version__ = "0.1.0.dev0"\n')
    (tmp_path / release_check.PYTHON_PACKAGES[0]).unlink()
    problems, _ = release_check.check(
        "v0.1.0", {"version": "0.1.0"}, CHANGELOG, release_check.python_versions(tmp_path)
    )
    assert problems == [
        "packages/core/src/lineagepilot_core/__init__.py says version None, not package.json's 0.1.0",
        "packages/lsp/src/lineagepilot_lsp/__init__.py says version '0.1.0.dev0', not package.json's "
        "0.1.0",
    ]


def test_the_real_package_and_changelog_agree(tmp_path, monkeypatch, capsys):
    version = PACKAGE["version"]
    notes, output = tmp_path / "notes.md", tmp_path / "output"
    monkeypatch.setattr(sys, "argv", ["release_check.py", "--tag", f"v{version}", "--notes-out", str(notes),
                                      "--github-output", str(output)])
    release_check.main()
    assert "release check passed" in capsys.readouterr().out
    assert notes.read_text(encoding="utf-8").strip()
    assert output.read_text(encoding="utf-8") == f"version={version}\n"
    monkeypatch.setattr(sys, "argv", ["release_check.py", "--tag", "v99.0.0"])
    with pytest.raises(SystemExit, match="release check failed"):
        release_check.main()


# The VSIX gate: what the walkthrough shows must ship


def test_every_walkthrough_page_is_required_in_the_vsix():
    media = check_vsix.walkthrough_media(PACKAGE)
    assert len(media) == len(PACKAGE["contributes"]["walkthroughs"][0]["steps"])
    for path in media:
        assert (ROOT / path.removeprefix("extension/")).is_file(), path
    assert check_vsix.walkthrough_media({}) == []
    assert check_vsix.walkthrough_media({"contributes": {"walkthroughs": [{"steps": [
        {"media": {"image": "./media/a.png", "altText": "a"}}, {"media": {"markdown": "media/b.md"}}]}]}}) == [
        "extension/media/a.png", "extension/media/b.md"]
