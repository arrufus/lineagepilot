"""Reading a Databricks bundle as the Databricks CLI 1.28.0 loads it with no ``-t`` (task 10.4):
discovery, includes, merging, the target (D-o), variables, what the reader cannot see, and the name
its resources' IDs start with (D-t)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from lineagepilot_core.readers.databricks.bundle import DEFAULT_TARGET, REFUSED, Bundle
from lineagepilot_core.readers.databricks.discovery import discover
from lineagepilot_core.readers.databricks.scan import read_bundles, scan_databricks
from lineagepilot_core.readers.databricks.values import plain


def write(root: Path, files: dict[str, str]) -> Path:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root


def bundles(root: Path, paths=(".",)) -> list[Bundle]:
    return read_bundles(os.path.realpath(root), paths).bundles


def one(root: Path, files: dict[str, str]) -> Bundle:
    write(root, files)
    (bundle,) = bundles(root)
    return bundle


def reasons(bundle: Bundle) -> list[tuple[str, str, int]]:
    return [(u["category"], u["reason"], u["line"]) for u in bundle.unknowns]


SHOP = """\
bundle:
  name: shop
include:
  - resources/*.yml
variables:
  catalog:
    default: main
"""


class TestDiscovery:
    def test_a_bundle_is_a_folder_with_a_root_file(self, tmp_path):
        write(
            tmp_path,
            {
                "databricks.yml": "bundle: {name: top}\n",
                "a/databricks.yaml": "bundle: {name: a}\n",
                "b/bundle.yml": "bundle: {name: b}\n",
                "c/bundle.yaml": "bundle: {name: c}\n",
                "d/other.yml": "bundle: {name: d}\n",
            },
        )
        found = discover(str(tmp_path), ["."])
        assert found.bundles == {
            ".": ["databricks.yml"],
            "a": ["a/databricks.yaml"],
            "b": ["b/bundle.yml"],
            "c": ["c/bundle.yaml"],
        }
        assert [b.name for b in bundles(tmp_path)] == ["top", "a", "b", "c"]

    def test_the_setting_chooses_the_folders(self, tmp_path):
        write(tmp_path, {"a/databricks.yml": "", "b/databricks.yml": ""})
        assert list(discover(str(tmp_path), ["b"]).bundles) == ["b"]
        assert list(discover(str(tmp_path), ["*"]).bundles) == ["a", "b"]

    def test_tools_state_and_hidden_folders_are_not_read(self, tmp_path):
        write(
            tmp_path,
            {
                ".databricks/bundle/dev/databricks.yml": "",
                ".hidden/databricks.yml": "",
                "node_modules/x/databricks.yml": "",
            },
        )
        assert discover(str(tmp_path), ["."]).bundles == {}

    def test_two_root_files_in_one_folder_are_refused(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yaml": "", "databricks.yml": "", "bundle.yml": ""})
        assert bundle.file == "databricks.yml"
        assert bundle.refused == [
            "its folder has more than one root file (databricks.yml, databricks.yaml, bundle.yml)"
        ]
        assert reasons(bundle)[0][0] == "syntax_error" and bundle.config is None


class TestIncludes:
    def test_as_the_cli_includes_them(self, tmp_path):
        bundle = one(
            tmp_path,
            {
                "databricks.yml": (
                    "bundle: {name: shop}\ninclude:\n  - resources/*.yml\n  - jobs/**/*.yml\n"
                    "  - resources/a.yml\n  - more.json\n"
                ),
                "resources/b.yml": "resources: {jobs: {b: {name: b}}}\n",
                "resources/a.yml": "resources: {jobs: {a: {name: a}}}\n",
                "resources/a-x.yml": "resources: {jobs: {ax: {name: ax}}}\n",
                "jobs/x/c.yml": "resources: {jobs: {c: {name: c}}}\n",
                "jobs/x/deep/d.yml": "resources: {jobs: {d: {name: d}}}\n",  # ** is one folder
                "more.json": '{"resources": {"pipelines": {"p": {"name": "p"}}}}',
            },
        )
        assert bundle.files == [
            "databricks.yml",
            "resources/a-x.yml",
            "resources/a.yml",
            "resources/b.yml",
            "jobs/x/c.yml",
            "more.json",
        ]
        assert sorted(plain(bundle.config.get("resources", "jobs"))) == ["a", "ax", "b", "c"]
        assert bundle.unknowns == [] and bundle.refused == []

    def test_a_root_file_is_never_included(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "include: ['*.yml']\n", "x.yml": "a: 1\n"})
        assert bundle.files == ["databricks.yml", "x.yml"]

    def test_an_include_in_an_included_file_is_not_followed(self, tmp_path):
        bundle = one(
            tmp_path,
            {
                "databricks.yml": "include: [a.yml]\n",
                "a.yml": "include: [b.yml]\nx: 1\n",
                "b.yml": "y: 2\n",
            },
        )
        assert bundle.files == ["databricks.yml", "a.yml"]
        assert "include" not in plain(bundle.config)
        assert bundle.problems == [
            "a.yml:1: an include: in an included file is not followed, as the Databricks CLI "
            "does not follow it"
        ]

    def test_an_include_may_climb_out_of_the_bundle_but_not_the_workspace(self, tmp_path):
        write(tmp_path, {"shared/s.yml": "resources: {jobs: {s: {}}}\n"})
        bundle = one(
            tmp_path / "x",
            {"databricks.yml": "include:\n  - ../shared/*.yml\n  - ../../outside.yml\n"},
        )
        # Read from the workspace above the bundle
        (bundle,) = [b for b in bundles(tmp_path) if b.folder == "x"]
        assert bundle.files == ["x/databricks.yml", "shared/s.yml"]
        assert reasons(bundle) == [
            (
                "not_literal",
                "the include ../../outside.yml names files outside the workspace, which are not "
                "read",
                3,
            )
        ]

    @pytest.mark.parametrize(
        ("include", "files", "why"),
        [
            ("/abs/*.yml", {}, "/abs/*.yml: includes must be relative paths"),
            ("none.yml", {}, "none.yml defined in 'include' section does not match any files"),
            ("*.txt", {"a.txt": "x"}, "a.txt: an included file must be YAML or JSON"),
            ("*.YML", {"a.YML": "x: 1"}, "a.YML: an included file must be YAML or JSON"),
            ("[.yml", {}, "the include [.yml is not a pattern: "),
        ],
    )
    def test_what_the_cli_refuses(self, tmp_path, include, files, why):
        bundle = one(
            tmp_path, {"databricks.yml": f"include:\n  - x.yml\n  - '{include}'\n", **files}
        )
        write(tmp_path, {"x.yml": "x: 1\n"})
        (bundle,) = bundles(tmp_path)
        assert bundle.refused and bundle.refused[0].startswith(why), bundle.refused
        (category, reason, line) = reasons(bundle)[0]
        assert (category, line) == ("syntax_error", 3) and reason.startswith(f"{REFUSED}: ")

    def test_a_glob_that_matches_nothing_is_not_refused(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "include: ['resources/*.yml']\n"})
        assert bundle.refused == [] and bundle.files == ["databricks.yml"]

    def test_one_resource_key_in_two_files_is_refused(self, tmp_path):
        bundle = one(
            tmp_path,
            {
                "databricks.yml": "include: [a.yml]\nresources:\n  jobs:\n    nightly: {}\n",
                "a.yml": "resources:\n  pipelines:\n    nightly: {}\n",
            },
        )
        assert bundle.refused == [
            "the resource nightly is defined in databricks.yml:4 and again here: one key may "
            "define one resource"
        ]
        assert reasons(bundle)[0][2] == 3 and bundle.unknowns[0]["file"] == "a.yml"

    def test_files_that_cannot_be_merged_are_refused(self, tmp_path):
        bundle = one(
            tmp_path,
            {"databricks.yml": "include: [a.yml]\nsync: {include: [x]}\n", "a.yml": "sync: [y]\n"},
        )
        assert bundle.refused == ["cannot merge a mapping with a list"]

    def test_maps_merge_and_lists_join_across_files(self, tmp_path):
        bundle = one(
            tmp_path,
            {
                "databricks.yml": SHOP + "sync:\n  include: [a]\n",
                "resources/x.yml": "bundle: {name: other}\nsync:\n  include: [b]\n",
            },
        )
        assert bundle.name == "other"  # the later file's, as the CLI merges it
        assert plain(bundle.config.get("sync")) == {"include": ["a", "b"]}


class TestTarget:
    def test_no_targets_is_the_default_target(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "bundle: {name: shop}\n"})
        assert (bundle.target, bundle.targets) == (DEFAULT_TARGET, [])
        assert plain(bundle.config.get("bundle")) == {
            "name": "shop",
            "target": "default",
            "environment": "default",
        }

    def test_one_target_is_read_whatever_it_says(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "targets:\n  prod:\n    default: false\n"})
        assert bundle.target == "prod" and bundle.no_target is None

    def test_of_several_the_one_marked_default(self, tmp_path):
        bundle = one(
            tmp_path,
            {"databricks.yml": "targets:\n  prod: {}\n  dev:\n    default: true\n  ci: {}\n"},
        )
        assert (bundle.target, bundle.targets) == ("dev", ["prod", "dev", "ci"])

    def test_environments_is_the_old_name_of_targets(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "environments:\n  dev: {}\n"})
        assert bundle.target == "dev" and bundle.refused == []

    def test_both_names_are_refused(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "environments:\n  a: {}\ntargets:\n  b: {}\n"})
        assert bundle.target == "b"
        assert bundle.refused == [
            "it has both environments: and targets:, and environments: is their old name"
        ]

    def test_none_of_several_marked(self, tmp_path):
        bundle = one(
            tmp_path,
            {
                "databricks.yml": SHOP
                + (
                    "  schema:\n    description: no default\n"
                    "resources:\n  jobs:\n    both: {}\n"
                    "targets:\n"
                    "  dev:\n    variables:\n      schema: dev\n      catalog: dev\n"
                    "    resources:\n      jobs:\n        both: {}\n        dev_only: {}\n"
                    "  prod:\n    variables:\n      schema: prod\n"
                )
            },
        )
        assert bundle.target is None
        assert bundle.no_target == "none of its targets (dev, prod) is marked default: true"
        assert bundle.only_in_targets == {
            "var.schema": ["dev", "prod"],
            "resources.jobs.dev_only": ["dev"],
        }
        # The top level alone: no target's values, and no target the CLI would set
        assert plain(bundle.config.get("variables", "catalog")) == {"default": "main"}
        assert bundle.config.get("bundle", "target") is None
        assert bundle.references().fill("${var.schema}").unfilled[0].reason == (
            "the variable has no default: it is given when the bundle is deployed"
        )

    def test_more_than_one_marked(self, tmp_path):
        bundle = one(
            tmp_path,
            {"databricks.yml": "targets:\n  a: {default: true}\n  b: {default: true}\n  c: {}\n"},
        )
        assert bundle.target is None
        assert bundle.no_target == "more than one of its targets is marked default: true (a, b)"


class TestTargetOverrides:
    def test_the_target_is_merged_over_the_rest(self, tmp_path):
        bundle = one(
            tmp_path,
            {
                "databricks.yml": SHOP
                + (
                    "workspace: {host: https://a}\n"
                    "run_as: {user_name: a}\n"
                    "permissions: [{level: CAN_VIEW, group_name: all}]\n"
                    "targets:\n"
                    "  dev:\n"
                    "    default: true\n"
                    "    mode: development\n"
                    "    compute_id: c1\n"
                    "    git: {branch: dev}\n"
                    "    workspace: {root_path: /x}\n"
                    "    run_as: {service_principal_name: sp}\n"
                    "    permissions: [{level: CAN_RUN, group_name: dev}]\n"
                    "    resources:\n      jobs:\n        nightly:\n          tags: {env: dev}\n"
                    "  prod: {}\n"
                ),
                "resources/jobs.yml": "resources:\n  jobs:\n    nightly:\n      name: n\n",
            },
        )
        config = plain(bundle.config)
        assert config["bundle"] == {
            "name": "shop",
            "mode": "development",
            "cluster_id": "c1",
            "git": {"branch": "dev"},
            "target": "dev",
            "environment": "dev",
        }
        assert config["workspace"] == {"host": "https://a", "root_path": "/x"}
        assert config["run_as"] == {"service_principal_name": "sp"}  # replaced, not merged
        assert [p["group_name"] for p in config["permissions"]] == ["all", "dev"]
        assert config["resources"]["jobs"]["nightly"] == {"name": "n", "tags": {"env": "dev"}}
        assert "targets" not in config
        nightly = bundle.config.get("resources", "jobs", "nightly")
        assert (nightly.file, nightly.line) == ("resources/jobs.yml", 3)  # where it is defined

    def test_a_targets_variable_gives_its_default_or_its_lookup(self, tmp_path):
        bundle = one(
            tmp_path,
            {
                "databricks.yml": (
                    "variables:\n"
                    "  catalog: {default: main}\n"
                    "  warehouse: {lookup: {warehouse: Shared}}\n"
                    "  cluster: {default: c}\n"
                    "  tags: {type: complex, default: {a: 1}}\n"
                    "  required:\n"
                    "targets:\n"
                    "  dev:\n"
                    "    variables:\n"
                    "      catalog: dev\n"
                    "      warehouse: {default: w}\n"
                    "      cluster: {lookup: {cluster: shared}, description: d}\n"
                    "      tags: {b: 2}\n"
                    "      required: r\n"
                ),
            },
        )
        variables = plain(bundle.config.get("variables"))
        assert variables == {
            "catalog": {"default": "dev"},
            "warehouse": {"default": "w"},  # the lookup is gone
            "cluster": {"lookup": {"cluster": "shared"}},  # and so is the default
            "tags": {"type": "complex", "default": {"b": 2}},
            "required": {"default": "r"},
        }
        references = bundle.references()
        assert references.fill("${var.catalog}.${var.warehouse}").value == "dev.w"
        assert references.fill("${var.tags.b}").value == 2
        assert (
            references.fill("${var.cluster}")
            .unfilled[0]
            .reason.startswith("the variable is looked up")
        )

    def test_a_variable_a_target_sets_must_be_defined(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "targets:\n  dev:\n    variables:\n      x: 1\n"})
        assert bundle.refused == ["variable x is not defined but is assigned a value"]
        assert reasons(bundle)[0][2] == 4

    def test_a_top_level_variable_that_is_not_a_mapping_is_ignored(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "variables:\n  x: 1\n  y: {default: 2}\n"})
        assert plain(bundle.config.get("variables")) == {"y": {"default": 2}}
        assert bundle.problems == [
            "databricks.yml:2: the variable x is not a mapping, so the Databricks CLI ignores it"
        ]

    def test_cannot_be_merged(self, tmp_path):
        bundle = one(
            tmp_path,
            {"databricks.yml": "sync: {include: [a]}\ntargets:\n  dev:\n    sync: [b]\n"},
        )
        assert bundle.refused == ["cannot merge a mapping with a list"]


class TestHidden:
    @pytest.mark.parametrize(
        ("text", "line"),
        [
            ("python:\n  resources: ['resources:load_resources']\n", 1),
            ("python:\n  venv_path: .venv\n", 1),
            ("experimental:\n  python:\n    mutators: ['m:f']\n", 2),
        ],
    )
    def test_resources_defined_in_python(self, tmp_path, text, line):
        bundle = one(tmp_path, {"databricks.yml": text})
        assert reasons(bundle) == [
            (
                "call_not_followed",
                "resources or mutators defined in Python (databricks-bundles) are not read: "
                "they are known only when the Databricks CLI runs them",
                line,
            )
        ]

    def test_an_empty_python_section_hides_nothing(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "python:\n  resources: []\n"})
        assert bundle.unknowns == []

    def test_a_preinit_script(self, tmp_path):
        bundle = one(
            tmp_path,
            {"databricks.yml": "experimental:\n  scripts:\n    preinit: ./make_config.sh\n"},
        )
        assert [(c, line) for c, _, line in reasons(bundle)] == [("call_not_followed", 3)]

    def test_pydabs_is_refused(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "experimental:\n  pydabs:\n    enabled: true\n"})
        assert bundle.refused == [
            "experimental.pydabs is no longer supported: python: takes its place"
        ]


class TestNames:
    def test_a_bundle_is_named_by_its_name(self, tmp_path):
        bundle = one(tmp_path, {"databricks.yml": "bundle: {name: shop}\n"})
        assert (bundle.name, bundle.id_name, bundle.named_by_folder) == ("shop", "shop", None)

    def test_or_else_by_its_folder(self, tmp_path):
        write(
            tmp_path,
            {
                "a/databricks.yml": "bundle: {name: same}\n",
                "b/databricks.yml": "bundle: {name: same}\n",
                "c/databricks.yml": "bundle: {name: 'shop_${bundle.target}'}\n",
                "d/databricks.yml": "workspace: {host: x}\n",
                "e/databricks.yml": "bundle: {name: own}\n",
            },
        )
        named = {b.folder: (b.name, b.id_name, b.named_by_folder) for b in bundles(tmp_path)}
        assert named == {
            "a": ("same", "a", "another bundle in the workspace is named same too"),
            "b": ("same", "b", "another bundle in the workspace is named same too"),
            "c": (None, "c", "its name is not written as it is"),
            "d": (None, "d", "it has no name"),
            "e": ("own", "own", None),
        }

    def test_a_target_may_name_it(self, tmp_path):
        bundle = one(
            tmp_path,
            {"databricks.yml": "bundle: {name: a}\ntargets:\n  dev:\n    bundle: {name: b}\n"},
        )
        assert bundle.name == "b"


class TestScan:
    def test_the_scan_as_json(self, tmp_path):
        write(
            tmp_path,
            {
                "shop/databricks.yml": SHOP + "targets:\n  dev: {default: true}\n  prod: {}\n",
                "shop/resources/jobs.yml": "resources: {jobs: {nightly: {name: n}}}\n",
                "shop/python.yml": "python: {resources: ['r:f']}\n",
            },
        )
        scan = scan_databricks(tmp_path, tmp_path)
        assert scan["tool"] == "databricks" and scan["paths"] == ["."]
        assert scan["files"] == {"bundles": ["shop/databricks.yml"]}
        assert sorted(scan["hashes"]) == ["shop/databricks.yml", "shop/resources/jobs.yml"]
        assert scan["bundles"] == [
            {
                "folder": "shop",
                "file": "shop/databricks.yml",
                "files": ["shop/databricks.yml", "shop/resources/jobs.yml"],
                "settings": [],  # jobs.yml defines its job alone (LP-07ti)
                "name": "shop",
                "id_name": "shop",
                "named_by_folder": None,
                "target": "dev",
                "targets": ["dev", "prod"],
                "no_target": None,
                "only_in_targets": {},
                "refused": [],
            }
        ]
        assert scan["unknowns"] == [] and scan["problems"] == []
        assert [job["key"] for job in scan["jobs"]] == ["nightly"]
        assert scan["annotations"] == {"file": None, "tasks": [], "acknowledged": []}
        assert str(tmp_path) not in repr(scan)
