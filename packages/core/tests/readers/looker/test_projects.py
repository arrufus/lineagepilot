"""LookML projects, their manifests and constants (task 9.2)."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.looker import lookml
from lineagepilot_core.readers.looker.lookml import MAX_VALUE
from lineagepilot_core.readers.looker.projects import Constants, Project, Unread, read_manifest

MANIFEST = """
project_name: "shop"

constant: schema { value: "analytics" }
constant: table { value: "@{schema}.orders" }
constant: quoted { value: "say \\"hi\\"" }
constant: open { value: "x" export: override_optional }
constant: must { value: "core" export: override_required }
constant: kept { value: "kept" export: none }

local_dependency: {
  project: "core"
  override_constant: open { value: "opened" }
}
remote_dependency: ga_block {
  url: "https://github.com/example/ga_block"
  ref: "v1.0"
  override_constant: connection { value: "ours" }
}
"""


def project(text: str, root: str = "") -> Project:
    found = Project(root, manifest=f"{root}/manifest.lkml" if root else "manifest.lkml")
    read_manifest(found, lookml.parse(text))
    return found


class TestManifest:
    def test_what_it_reads(self):
        shop = project(MANIFEST)
        assert shop.name == "shop"
        assert shop.constants["schema"].value == "analytics"
        assert shop.constants["quoted"].value == 'say "hi"'
        assert shop.constants["must"].export == "override_required"
        assert shop.constants["schema"].export == "none"
        assert shop.local["core"].overrides == {"open": "opened"} and not shop.local["core"].remote
        assert shop.remote["ga_block"].remote
        assert shop.remote["ga_block"].overrides == {"connection": "ours"}

    def test_what_it_does_not_use_is_left_alone(self):
        found = project(
            'project_name: "x"\nconstant: no_value { export: none }\nlocal_dependency: { }\n'
            "application: a { label: b }\nremote_dependency: { url: x }\n"
        )
        assert found.name == "x" and not found.constants and not found.local
        assert not found.remote


class TestConstants:
    def test_filled_in_from_its_own_project_with_the_constants_they_use(self):
        shop = project(MANIFEST)
        filled = Constants().fill("SELECT * FROM @{table} WHERE @{schema} ;", shop, shop)
        assert filled.text == "SELECT * FROM analytics.orders WHERE analytics ;"
        assert filled.unread == []

    @pytest.mark.parametrize(
        "text", ["@\\{schema}", "@{schema", "@ {schema}", "@{sch ema}", "no constant"]
    )
    def test_what_is_not_a_constant(self, text):
        shop = project(MANIFEST)
        assert Constants().fill(text, shop, shop).text == text

    def test_one_defined_nowhere_is_not_literal_where_it_is_used(self):
        shop = project(MANIFEST)
        filled = Constants().fill("a\nb @{nowhere}", shop, shop)
        [(where, unread)] = filled.unread
        assert where == 4 and unread.category is UnknownCategory.NOT_LITERAL
        assert "'nowhere' is not defined in its project's manifest.lkml" in unread.reason
        assert filled.text == "a\nb @{nowhere}"

    def test_a_project_without_a_manifest_has_none(self):
        bare = Project("")
        [(_, unread)] = Constants().fill("@{x}", bare, bare).unread
        assert "not defined in a manifest.lkml" in unread.reason

    def test_a_cycle_is_not_literal(self):
        cyclic = project('constant: a { value: "@{b}" }\nconstant: b { value: "x@{a}" }\n')
        value = Constants().value("a", cyclic, cyclic)
        assert isinstance(value, Unread) and value.category is UnknownCategory.NOT_LITERAL
        assert "uses itself" in value.reason

    def test_one_that_grows_past_the_cap_is_a_limit(self):
        # Each doubles the one before: 2**40 characters, if it were filled in
        text = 'constant: c0 { value: "xxxxxxxxxx" }\n' + "".join(
            f'constant: c{i} {{ value: "@{{c{i - 1}}}@{{c{i - 1}}}" }}\n' for i in range(1, 41)
        )
        bomb = project(text)
        value = Constants().value("c40", bomb, bomb)
        assert isinstance(value, Unread) and value.category is UnknownCategory.LIMIT
        filled = Constants().fill("@{c40}", bomb, bomb)
        assert filled.unread[0][1].category is UnknownCategory.LIMIT

    def test_a_value_that_grows_past_the_cap_with_its_constants_is_a_limit(self):
        big = project(f'constant: big {{ value: "{"x" * (MAX_VALUE // 2 + 1)}" }}\n')
        filled = Constants().fill("@{big} @{big}", big, big)
        assert filled.unread[-1][1].category is UnknownCategory.LIMIT
        assert filled.text == "@{big} @{big}"

    def test_where_each_place_was_written(self):
        shop = project(MANIFEST)
        filled = Constants().fill("ab @{table} cd", shop, shop)
        assert filled.text == "ab analytics.orders cd"
        assert filled.written(0) == 0 and filled.written(1) == 1
        assert filled.written(3) == 3 and filled.written(10) == 3  # inside the constant: its @{
        assert filled.written(filled.text.index("cd")) == "ab @{table} cd".index("cd")


class TestImportedProjects:
    """A constant is its own project's, and an importing project may set it."""

    @pytest.fixture
    def projects(self):
        shop = project(MANIFEST)
        core = project(
            'project_name: "core"\n'
            'constant: open { value: "x" export: override_optional }\n'
            'constant: must { value: "core" export: override_required }\n'
            'constant: kept { value: "kept" }\n'
            'constant: unset { value: "u" export: override_optional }\n',
            root="core",
        )
        return shop, core

    def test_an_override_is_used_where_export_allows(self, projects):
        shop, core = projects
        assert Constants().fill("@{open}", core, shop).text == "opened"
        assert Constants().fill("@{unset}", core, shop).text == "u"

    def test_one_that_cannot_be_overridden_keeps_its_value(self, projects):
        shop, core = projects
        core.constants["kept"] = core.constants["kept"]
        shop.local["core"].overrides["kept"] = "theirs"
        assert Constants().fill("@{kept}", core, shop).text == "kept"

    def test_a_required_override_that_is_not_set_is_not_literal(self, projects):
        shop, core = projects
        [(_, unread)] = Constants().fill("@{must}", core, shop).unread
        assert "must be set by the project that imports 'core'" in unread.reason

    def test_read_on_its_own_it_has_its_own_values(self, projects):
        _, core = projects
        assert Constants().fill("@{must}.@{open}", core, core).text == "core.x"

    def test_the_importing_project_s_constants_are_not_the_imported_files(self, projects):
        shop, core = projects
        assert Constants().fill("@{schema}", core, shop).unread
