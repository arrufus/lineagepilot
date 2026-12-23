"""Every Meltano project the tests read is one Meltano would load: each fixture's ``meltano.yml`` is
validated against Meltano 4.4.1's own schema, kept in the fixtures with its hash, and so is each one
a test writes (``meltano_support.write``)."""

from __future__ import annotations

import hashlib
import json

import pytest
from meltano_support import FIXTURES, SCHEMA, project, schema_errors, write
from support import IMPACT_SHOP, MELTANO_FOLDERS


def test_the_schema_is_the_one_the_design_pins():
    provenance = json.loads((SCHEMA.parent / "PROVENANCE.json").read_text(encoding="utf-8"))
    assert hashlib.sha256(SCHEMA.read_bytes()).hexdigest() == provenance["sha256"]
    assert provenance["version"] == "4.4.1" and "4.4.1" in provenance["source"]


def test_every_fixture_project_is_valid():
    files = sorted(FIXTURES.glob("**/meltano.yml"))
    assert [f.parent.name for f in files] == [
        "target-bigquery--z3z1ma",
        "target-duckdb--meltanolabs",
        "target-snowflake--meltanolabs",
        "target-snowflake--transferwise",
    ]
    # And the impact shop's own (task 11.7)
    shop = sorted(
        f for folder in MELTANO_FOLDERS for f in (IMPACT_SHOP / folder).glob("**/meltano.yml")
    )
    assert [f.relative_to(IMPACT_SHOP).as_posix() for f in shop] == ["meltano/meltano.yml"]
    files += shop
    assert [e for f in files for e in schema_errors(f.read_bytes(), f.name)] == []


def test_the_projects_the_tests_build_are_valid():
    assert schema_errors(project()) == []


@pytest.mark.parametrize(
    "text",
    [
        "version: 1\nplugins:\n  extractors:\n    - variant: meltanolabs\n",  # no name
        "version: 2\n",
        "version: 1\njobs:\n  - name: daily\n    tasks: 3\n",
        "version: 1\nnot_meltano: true\n",
    ],
)
def test_a_project_that_is_not_valid_is_told(text):
    assert schema_errors(text)


def test_a_test_cannot_write_one_unless_it_says_so(tmp_path):
    with pytest.raises(AssertionError):
        write(tmp_path, {"meltano.yml": "version: 2\n"})
    write(tmp_path, {"meltano.yml": "version: 2\n"}, valid=False)
    assert (tmp_path / "meltano.yml").read_text(encoding="utf-8") == "version: 2\n"
