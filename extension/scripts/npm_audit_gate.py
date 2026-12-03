"""Gate the whole npm dependency tree by what each package is for (security audit H5).

Usage: npm audit --json --audit-level=none > work/npm-audit.json
       python scripts/npm_audit_gate.py work/npm-audit.json

`npm audit --omit=dev --audit-level=high` covers only what the VSIX ships. The tools that build,
check and publish the VSIX (vsce, ovsx, esbuild) are dev dependencies, so it skips them. This
reads npm's report for the whole tree and fails on any advisory at or above the level set for the
direct dependencies it reaches:

    shipped: package.json "dependencies"                      high
    the build and publish tools: @vscode/vsce, ovsx, esbuild  high
    the other dev dependencies: the test tools                critical

The release tools get the same bar as shipped code, because they make the file users install and
run with the publishing tokens. Moderate and low advisories are tracked, not gated: the minimatch
ReDoS that reaches vsce and ovsx needs a glob pattern from the repository itself. The test tools
fail only on critical: they never reach a user or a token, and their known high advisory
(serialize-javascript under mocha) needs attacker-chosen input to serialise, which a test run
does not have. Every advisory is printed, gated or not.

An advisory above its gate with no fix can be accepted in ACCEPTED: by its ID, in the packages
named, while it reaches only dev dependencies, never what ships, and only until its date, when it
fails again so that someone looks at it again. An accepted one is still printed, marked "acc".
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LEVELS = ["info", "low", "moderate", "high", "critical"]
RELEASE_TOOLS = {"@vscode/vsce", "ovsx", "esbuild"}
SHIPPED_LEVEL = "high"
RELEASE_TOOLS_LEVEL = "high"
OTHER_DEV_LEVEL = "critical"


@dataclass(frozen=True)
class Accepted:
    """An advisory accepted in the tools, with why, and until when."""

    packages: frozenset[str]
    until: date
    why: str


ACCEPTED = {
    # Added 3 December 2026. cross-spawn 7.0.6 can be made to run a command on Windows when it
    # spawns a batch file. It reaches only the test tools: c8, the coverage tool, through
    # foreground-child, spawns the test command this repository names, on Linux in CI. Nothing
    # of it ships.
    # 7.1.0 fixes it, but was published on 28 November 2026: the two-week rule allows it from
    # 12 December (LP-dsv). (The picomatch advisory accepted from 17 November is no longer
    # reported for picomatch 4.0.7, so its entry went: LP-zl7.)
    "GHSA-ghv9-86vm-4v8m": Accepted(
        packages=frozenset({"cross-spawn"}),
        until=date(2026, 12, 19),
        why="cross-spawn's command injection needs a batch file spawned on Windows; it reaches "
        "only the test tools, and the fix is not two weeks old until 12 December (LP-dsv)",
    ),
}


def reached(vulnerabilities: dict, name: str) -> set[str]:
    """The direct dependencies that `name` is part of, following npm's `effects` upwards."""
    seen, queue, direct = {name}, [name], set()
    while queue:
        node = vulnerabilities.get(queue.pop(), {})
        if node.get("isDirect"):
            direct.add(node["name"])
        for parent in node.get("effects", []):
            if parent not in seen:
                seen.add(parent)
                queue.append(parent)
    return direct


def lock_parents(lock: dict) -> dict[str, set[str]]:
    """From package-lock.json, what depends on each package, by name. The project itself is ""."""
    parents: dict[str, set[str]] = {}
    for path, entry in (lock.get("packages") or {}).items():
        owner = path.rsplit("node_modules/", 1)[-1] if path else ""
        for key in ("dependencies", "optionalDependencies", "peerDependencies", "devDependencies"):
            for dependency in entry.get(key) or {}:
                parents.setdefault(dependency, set()).add(owner)
    return parents


def reached_in_lock(parents: dict[str, set[str]], name: str) -> set[str]:
    """The direct dependencies that `name` is under, by the lockfile. For an advisory npm reports
    with no effects (a semver-compatible fix exists), where `reached` finds nothing. By name, so it
    can find more than npm installed, never fewer: a stricter gate, and no wrong acceptance."""
    seen, queue, direct = {name}, [name], set()
    while queue:
        node = queue.pop()
        for parent in parents.get(node, ()):
            if parent == "":
                direct.add(node)
            elif parent not in seen:
                seen.add(parent)
                queue.append(parent)
    return direct


def gate_for(direct: str, package: dict) -> str:
    if direct in package.get("dependencies", {}):
        return SHIPPED_LEVEL
    if direct in RELEASE_TOOLS:
        return RELEASE_TOOLS_LEVEL
    if direct in package.get("devDependencies", {}):
        return OTHER_DEV_LEVEL
    return SHIPPED_LEVEL  # not in package.json: treat it as shipped


def accepted(ident: str, name: str, direct: set[str], package: dict, today: date) -> bool:
    """Whether an advisory over its gate is accepted: see ACCEPTED."""
    found = ACCEPTED.get(ident)
    dev, shipped = package.get("devDependencies", {}), package.get("dependencies", {})
    return (
        found is not None
        and name in found.packages
        and today <= found.until
        and all(d in dev and d not in shipped for d in direct)
    )


def evaluate(
    report: dict, package: dict, today: date | None = None, lock: dict | None = None
) -> tuple[list[str], list[str]]:
    """(failures, every advisory as a line) for npm's JSON report, with package-lock.json to trace
    an advisory npm gives no effects for."""
    today = today or date.today()
    parents = lock_parents(lock) if lock else {}
    if "error" in report or not isinstance(report.get("vulnerabilities"), dict):
        detail = report.get("error", {}).get("summary") if isinstance(report.get("error"), dict) else None
        return [f"no audit report from npm{': ' + detail if detail else ''}"], []
    vulnerabilities = report["vulnerabilities"]
    failures, lines = [], []
    for name in sorted(vulnerabilities):
        for advisory in vulnerabilities[name].get("via", []):
            if not isinstance(advisory, dict):
                continue  # inherited from a dependency: that package's own entry reports it
            severity = advisory.get("severity", "critical")
            ident = str(advisory.get("url", "")).rsplit("/", 1)[-1] or str(advisory.get("source"))
            direct = reached(vulnerabilities, name) or reached_in_lock(parents, name) or {name}
            gate = min((gate_for(d, package) for d in direct), key=LEVELS.index)
            failed = LEVELS.index(severity) >= LEVELS.index(gate)
            mark = "FAIL" if failed else "ok  "
            if failed and accepted(ident, name, direct, package, today):
                failed, mark = False, "acc "
                gate += f", accepted until {ACCEPTED[ident].until.isoformat()}: {ACCEPTED[ident].why}"
            line = (f"{mark} {severity:8} {ident} in {name}, "
                    f"reaches {', '.join(sorted(direct))} (gate: {gate})")
            lines.append(line)
            if failed:
                failures.append(line)
    return failures, lines


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("report", type=Path, help="the output of npm audit --json --audit-level=none")
    parser.add_argument("--package", type=Path, default=ROOT / "package.json")
    args = parser.parse_args()
    try:
        report = json.loads(args.report.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        sys.exit(f"npm audit gate: cannot read {args.report}: {error}")
    package = json.loads(args.package.read_text(encoding="utf-8"))
    lock_path = args.package.with_name("package-lock.json")
    lock = json.loads(lock_path.read_text(encoding="utf-8")) if lock_path.is_file() else None
    failures, lines = evaluate(report, package, lock=lock)
    for line in lines:
        print(line)
    if failures:
        sys.exit("npm audit gate failed:\n  " + "\n  ".join(failures))
    print(f"npm audit gate passed: {len(lines)} advisories, none at or above its gate")


if __name__ == "__main__":
    main()
