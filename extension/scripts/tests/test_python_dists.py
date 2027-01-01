"""python_dists.py, which builds and checks what PyPI gets (D-15, LP-257.1.1). The checks run on
wheels and sdists made here, so the tests need no network; the core workflow's pypi-packages job
builds the real ones, installs them and runs the command. Run with the other script tests:

    uv run --project ../packages/lsp --locked pytest --no-cov -p no:cacheprovider scripts/tests
"""

from __future__ import annotations

import io
import json
import re
import sys
import tarfile
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
REPO = ROOT.parent
sys.path.insert(0, str(ROOT / "scripts"))

import python_dists as pd  # noqa: E402
import release_check  # noqa: E402

VERSION = "1.2.3"


def metadata(dist: str, version: str = VERSION, **changes: str | list[str] | None) -> str:
    fields: dict[str, str | list[str] | None] = {
        "Metadata-Version": "2.4", "Name": dist.replace("_", "-"), "Version": version,
        "License-Expression": "MIT", "License-File": "LICENSE", "Description-Content-Type": "text/markdown",
        "Requires-Dist": [f"lineagepilot-core=={version}"] if dist == "lineagepilot" else
                         ["sqlglot<31,>=30.23", "pyyaml>=6.0"],
    }
    fields.update(changes)
    lines = []
    for key, value in fields.items():
        for one in ([value] if isinstance(value, str) else value or []):
            lines.append(f"{key}: {one}")
    return "\n".join(lines) + "\n\n# readme\n"


def wheel(directory: Path, dist: str, version: str = VERSION, meta: str | None = None,
          extra: dict[str, str] | None = None, licence: bool = True, command: bool = True) -> Path:
    info = f"{dist}-{version}.dist-info"
    files = {f"{info}/METADATA": meta or metadata(dist, version), f"{info}/WHEEL": "Wheel-Version: 1.0\n"}
    if licence:
        files[f"{info}/licenses/LICENSE"] = "MIT License\n"
    if dist == "lineagepilot_core":
        files["lineagepilot_core/__init__.py"] = f'__version__ = "{version}"\n'
        if command:
            files[f"{info}/entry_points.txt"] = "[console_scripts]\nlineagepilot = lineagepilot_core.cli:main\n"
    files.update(extra or {})
    path = directory / f"{dist}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as archive:
        for name, text in files.items():
            archive.writestr(name, text)
    return path


def sdist(directory: Path, dist: str, version: str = VERSION, meta: str | None = None,
          extra: tuple[str, ...] = ()) -> Path:
    top = f"{dist}-{version}"
    names = ["PKG-INFO", "pyproject.toml", "LICENSE", ".gitignore"]
    names += ["PYPI.md", "src/lineagepilot_core/__init__.py"] if dist == "lineagepilot_core" else ["README.md"]
    path = directory / f"{top}.tar.gz"
    with tarfile.open(path, "w:gz") as archive:
        for name in [*names, *extra]:
            data = (meta or metadata(dist, version)).encode() if name == "PKG-INFO" else b"x\n"
            member = tarfile.TarInfo(f"{top}/{name}")
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return path


def release(directory: Path, version: str = VERSION) -> Path:
    for dist in pd.PACKAGES:
        wheel(directory, dist, version)
        sdist(directory, dist, version)
    return directory


def test_the_four_files_of_the_version_pass(tmp_path):
    assert pd.check(release(tmp_path), VERSION) == []
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(pd.expected_files(VERSION))
    # Built and published in this order: lineagepilot requires lineagepilot-core
    assert pd.expected_files(VERSION) == [
        "lineagepilot_core-1.2.3.tar.gz", "lineagepilot_core-1.2.3-py3-none-any.whl",
        "lineagepilot-1.2.3.tar.gz", "lineagepilot-1.2.3-py3-none-any.whl"]


def test_a_missing_file_another_version_and_a_stray_file_fail(tmp_path):
    release(tmp_path)
    (tmp_path / "lineagepilot_core-1.2.3-py3-none-any.whl").unlink()
    wheel(tmp_path, "lineagepilot", "1.2.2")
    assert pd.check(tmp_path, VERSION) == [
        "lineagepilot_core-1.2.3-py3-none-any.whl is missing",
        "lineagepilot-1.2.2-py3-none-any.whl is not one of the release's files",
    ]


@pytest.mark.parametrize("requires", [["lineagepilot-core>=1.2.3"], ["lineagepilot-core==1.2.2"], [],
                                      ["lineagepilot-core==1.2.3", "requests"]])
def test_lineagepilot_requires_lineagepilot_core_at_exactly_the_version(tmp_path, requires):
    release(tmp_path)
    wheel(tmp_path, "lineagepilot", meta=metadata("lineagepilot", **{"Requires-Dist": requires}))
    assert pd.check(tmp_path, VERSION) == [
        f"lineagepilot-1.2.3-py3-none-any.whl requires {requires}, not exactly lineagepilot-core==1.2.3"]


@pytest.mark.parametrize("field, value", [("Metadata-Version", "2.5"), ("Version", "1.2.4"),
                                          ("License-Expression", "Apache-2.0"), ("License-File", None),
                                          ("Description-Content-Type", "text/x-rst"),
                                          ("Name", "lineagepilot-cor")])
def test_each_field_of_the_metadata_is_checked(tmp_path, field, value):
    release(tmp_path)
    sdist(tmp_path, "lineagepilot_core", meta=metadata("lineagepilot_core", **{field: value}))
    wanted = {"Metadata-Version": "2.4", "Version": VERSION, "License-Expression": "MIT", "License-File": "LICENSE",
              "Description-Content-Type": "text/markdown", "Name": "lineagepilot-core"}[field]
    assert pd.check(tmp_path, VERSION) == [
        f"lineagepilot_core-1.2.3.tar.gz says {field} {value!r}, not {wanted!r}"]


def test_what_the_wheels_and_sdists_hold_is_checked(tmp_path):
    release(tmp_path)
    wheel(tmp_path, "lineagepilot_core", licence=False, command=False, extra={"tests/test_x.py": "x"})
    wheel(tmp_path, "lineagepilot", extra={"lineagepilot/__init__.py": ""})
    sdist(tmp_path, "lineagepilot_core", extra=("tests/test_x.py",))
    assert pd.check(tmp_path, VERSION) == [
        "lineagepilot_core-1.2.3.tar.gz holds what it should not: tests",
        "lineagepilot_core-1.2.3-py3-none-any.whl does not carry the licence's text",
        "lineagepilot_core-1.2.3-py3-none-any.whl does not install the lineagepilot command",
        "lineagepilot_core-1.2.3-py3-none-any.whl holds tests",
        "lineagepilot-1.2.3-py3-none-any.whl holds files of its own: lineagepilot/__init__.py",
    ]


def test_build_refuses_a_folder_that_exists(tmp_path):
    with pytest.raises(SystemExit, match="exists"):
        pd.build(tmp_path)


def test_main_says_what_is_wrong_and_exits_by_it(tmp_path, capsys):
    release(tmp_path)
    assert pd.main(["check", str(tmp_path), "--version", VERSION]) == 0
    assert "ready for PyPI" in capsys.readouterr().out
    assert pd.main(["check", str(tmp_path), "--version", "1.2.4"]) == 1
    assert "lineagepilot_core-1.2.4.tar.gz is missing" in capsys.readouterr().err


# The packages as this repository has them


def test_the_pypi_packages_are_set_up_as_the_check_expects():
    core = (REPO / "packages" / "core" / "pyproject.toml").read_text(encoding="utf-8")
    meta = (REPO / "packages" / "lineagepilot" / "pyproject.toml").read_text(encoding="utf-8")
    assert 'readme = "PYPI.md"' in core and (REPO / "packages" / "core" / "PYPI.md").is_file()
    assert 'name = "lineagepilot"' in meta and (REPO / "packages" / "lineagepilot" / "README.md").is_file()
    # Both targets of both packages write metadata 2.4
    for text in (core, meta):
        assert text.count(f'core-metadata-version = "{pd.METADATA_VERSION}"') == 2
    # The sdists hold what SDIST_TOP allows, and no tests
    assert 'include = ["/src", "/PYPI.md", "/LICENSE"]' in core
    assert 'include = ["/README.md", "/LICENSE"]' in meta
    licence = (REPO / "LICENSE").read_text(encoding="utf-8")
    assert (REPO / "packages" / "lineagepilot" / "LICENSE").read_text(encoding="utf-8") == licence


def test_the_lineagepilot_package_says_the_release_version():
    version = json.loads((ROOT / "package.json").read_text(encoding="utf-8"))["version"]
    assert set(release_check.pypi_versions().values()) == {version}


def test_release_check_fails_when_the_lineagepilot_package_is_another_version(tmp_path):
    path = tmp_path / release_check.PYPI_PACKAGE
    path.parent.mkdir(parents=True)
    path.write_text('version = "0.1.0"\ndependencies = ["lineagepilot-core==0.0.9"]\n', encoding="utf-8")
    found = release_check.pypi_versions(tmp_path)
    changelog = "## 0.1.0\n\nText.\n"
    problems, _ = release_check.check("v0.1.0", {"version": "0.1.0"}, changelog, found)
    assert problems == [
        "packages/lineagepilot/pyproject.toml's lineagepilot-core says version '0.0.9', not package.json's 0.1.0"]
    path.unlink()
    assert set(release_check.pypi_versions(tmp_path).values()) == {None}


def test_the_release_steps_bump_the_lineagepilot_package_too():
    # docs/release.md's bump command must change both lines release_check reads
    steps = (REPO / "docs" / "release.md").read_text(encoding="utf-8")
    assert "packages/lineagepilot/pyproject.toml" in steps
    for pattern in release_check.PYPI_VERSIONS.values():
        text = 'version = "0.7.0"\ndependencies = ["lineagepilot-core==0.7.0"]\n'
        assert pattern.search(text)
    assert re.search(r"lineagepilot-core==\$VERSION", steps)
