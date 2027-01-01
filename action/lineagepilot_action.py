"""The LineagePilot GitHub Action: `lineagepilot review` on a pull request, as one comment and the
job summary (design.md section 15, D-15 to D-19; task 12.1).

action.yml runs this file with a Python that is not on the job's PATH, so the job's own Python is
untouched. It needs the standard library alone. It:

1. installs lineagepilot-core into a virtual environment in the runner's temporary folder, every
   package checked against its hash and none built from source: requirements.txt, then core.txt,
   which a release of the action writes;
2. fetches the base branch, and deepens a shallow checkout until HEAD and the base have a
   merge-base;
3. runs `lineagepilot review` against `origin/<base>`, with the manifest the workflow built. It
   never runs dbt (D-16), and it never imports or runs the repository's code;
4. writes the review to the job summary, and to the pull request as one comment, which it edits
   on each later push (D-17). The token of a pull request from a fork can only read, so there it
   writes the summary alone, and says why;
5. fails the job only for what fail-on names.

It refuses pull_request_target for a fork's pull request: that event gives a token that can write
while the review reads the fork's files.

Each input comes in the environment, as action.yml passes it: INPUT_<NAME>, upper case, with `_`
for `-`.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
import venv
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
# The comment's first line, so the next run finds it. The review escapes `<` in what it quotes
# from the repository, so no file can make another comment look like this one.
MARKER = "<!-- lineagepilot-review -->"
FAIL_ON = ("impact", "unknowns")
# No hook runs, wherever the repository's configuration puts them
GIT = ("git", "-c", "core.hooksPath=/dev/null")
FETCH = ("fetch", "--quiet", "--no-tags", "--no-recurse-submodules")
# How many more commits to fetch each time, before fetching the whole history
DEEPEN = (1, 10, 100, 1000)


class ActionError(Exception):
    """What stops the action, written to its log as an error."""


@dataclass(frozen=True)
class Inputs:
    project_dir: Path
    manifest: str
    baseline_manifest: str
    base: str
    comment: bool
    fail_on: frozenset[str]
    token: str
    api_url: str
    comment_author: str
    wheel: str
    repository: str
    pull_request: int | None

    @classmethod
    def read(cls, env: dict[str, str], event: dict) -> Inputs:
        def get(name: str, default: str = "") -> str:
            return env.get(f"INPUT_{name.upper().replace('-', '_')}", "").strip() or default

        pull = event.get("pull_request") or {}
        repository = event.get("repository") or {}
        base = (
            get("base") or (pull.get("base") or {}).get("ref") or repository.get("default_branch")
        )
        if not base:
            raise ActionError("no base branch: set the input base, or run on a pull request")
        fail_on = frozenset(
            part.strip() for part in get("fail-on", "never").split(",") if part.strip()
        )
        if fail_on != {"never"} and not fail_on <= set(FAIL_ON):
            raise ActionError(
                f"fail-on is never, or a list of {' and '.join(FAIL_ON)}, not {get('fail-on')!r}"
            )
        api_url = get("api-url", env.get("GITHUB_API_URL") or "https://api.github.com")
        comment = get("comment", "true").lower()
        if comment not in ("true", "false"):
            raise ActionError(f"comment is true or false, not {comment!r}")
        return cls(
            project_dir=Path(get("project-dir", ".")),
            manifest=get("manifest"),
            baseline_manifest=get("baseline-manifest"),
            base=base,
            comment=comment == "true",
            fail_on=fail_on - {"never"},
            token=get("github-token"),
            api_url=api_url.rstrip("/"),
            comment_author=get("comment-author", "github-actions[bot]"),
            wheel=get("lineagepilot-wheel"),
            repository=env.get("GITHUB_REPOSITORY", ""),
            pull_request=pull.get("number"),
        )


def from_fork(event: dict, repository: str) -> bool:
    """Whether the pull request's branch is in another repository: a fork's, or a deleted one's."""
    pull = event.get("pull_request")
    if not pull:
        return False
    return ((pull.get("head") or {}).get("repo") or {}).get("full_name") != repository


def without_inputs(env: dict[str, str]) -> dict[str, str]:
    """The environment for what this runs: never the token."""
    return {name: value for name, value in env.items() if not name.startswith("INPUT_")}


# lineagepilot-core


def venv_python(folder: Path) -> Path:
    return folder / ("Scripts/python.exe" if os.name == "nt" else "bin/python")


def install(folder: Path, env: dict[str, str], wheel: str = "") -> Path:
    """A virtual environment with lineagepilot-core and its dependencies: its Python."""
    core = HERE / "core.txt"
    if not wheel and not core.is_file():
        raise ActionError(
            "this copy of the action has no core.txt: use a release, arrufus/lineagepilot-action@v1"
        )
    venv.EnvBuilder(with_pip=True, clear=True, symlinks=os.name != "nt").create(folder)
    python = venv_python(folder)
    pip = (
        str(python),
        "-I",
        "-m",
        "pip",
        "--disable-pip-version-check",
        "--no-input",
        "install",
        "--quiet",
        "--no-deps",
        "--only-binary=:all:",
    )
    steps = [
        (*pip, "--require-hashes", "-r", str(HERE / "requirements.txt")),
        (*pip, wheel) if wheel else (*pip, "--require-hashes", "-r", str(core)),
    ]
    for step in steps:
        if subprocess.run(step, env=without_inputs(env), check=False).returncode != 0:
            raise ActionError("pip could not install lineagepilot-core: its log is above")
    return python


# The base


def git(top: Path, *args: str, check: bool = True) -> str:
    done = subprocess.run([*GIT, *args], cwd=top, capture_output=True, text=True, check=False)
    if check and done.returncode != 0:
        raise ActionError(f"git {args[0]} failed: {done.stderr.strip()[:500]}")
    return done.stdout.strip() if done.returncode == 0 else ""


def has_merge_base(top: Path, ref: str) -> bool:
    return bool(git(top, "merge-base", "HEAD", "--end-of-options", ref, check=False))


def shallow(top: Path) -> bool:
    return git(top, "rev-parse", "--is-shallow-repository") == "true"


def fetch_base(top: Path, base: str) -> str:
    """origin/<base>, fetched, with enough of both histories for its merge-base with HEAD.

    It is fetched even when a merge-base is there already: a runner of one's own keeps the
    checkout between jobs, and a stale origin/<base> would put the base's newer commits in the
    review."""
    ref = f"origin/{base}"
    spec = f"+refs/heads/{base}:refs/remotes/origin/{base}"
    try:
        if not shallow(top):
            git(top, *FETCH, "origin", spec)
        else:
            head = git(top, "rev-parse", "HEAD")
            git(top, *FETCH, "--depth=1", "origin", spec)
            for depth in DEEPEN:
                if has_merge_base(top, ref) or not shallow(top):
                    break
                git(top, *FETCH, f"--deepen={depth}", "origin", head, spec)
            if not has_merge_base(top, ref) and shallow(top):
                git(top, *FETCH, "--unshallow", "origin", head, spec)
    except ActionError as error:
        raise ActionError(
            f"could not fetch {base}: {error} (with actions/checkout's persist-credentials: "
            "false, git has no credentials to fetch with)"
        ) from None
    if not has_merge_base(top, ref):
        raise ActionError(
            f"{ref} has no merge-base with HEAD: is {base} the branch this one started from?"
        )
    return ref


# The review


def review(python: Path, inputs: Inputs, base: str, env: dict[str, str]) -> dict:
    command = [
        str(python),
        "-I",
        "-m",
        "lineagepilot_core.cli",
        "review",
        "--project-dir",
        str(inputs.project_dir),
        "--base",
        base,
        "--json",
        "--no-cache",
    ]
    if inputs.manifest:
        command += ["--manifest", inputs.manifest]
    if inputs.baseline_manifest:
        command += ["--baseline-manifest", inputs.baseline_manifest]
    done = subprocess.run(
        command, capture_output=True, encoding="utf-8", env=without_inputs(env), check=False
    )
    sys.stderr.write(done.stderr)
    if done.returncode != 0:
        raise ActionError(f"lineagepilot review failed: {done.stderr.strip()[-1000:]}")
    return json.loads(done.stdout)


# GitHub


@dataclass(frozen=True)
class GitHub:
    api_url: str
    repository: str
    token: str

    def call(self, method: str, url: str, body: dict | None = None) -> tuple[object, str]:
        """The response's JSON, and its Link header."""
        data = None if body is None else json.dumps(body).encode()
        headers = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self.token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "lineagepilot-action",
        }
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, method=method, headers=headers)
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 (api-url)
            return json.loads(response.read() or b"null"), response.headers.get("Link") or ""

    def comments(self, number: int) -> list[dict]:
        url = f"{self.api_url}/repos/{self.repository}/issues/{number}/comments?per_page=100"
        found: list[dict] = []
        while url:
            page, link = self.call("GET", url)
            found += page  # type: ignore[arg-type]
            url = next_page(link)
        return found

    def upsert(self, number: int, body: str, author: str) -> str:
        """Edit the comment the action left before, or leave one: its URL."""
        before = [
            c
            for c in self.comments(number)
            if (c.get("user") or {}).get("login") == author
            and (c.get("body") or "").startswith(MARKER)
        ]
        repo = f"{self.api_url}/repos/{self.repository}"
        if before:
            comment, _ = self.call(
                "PATCH", f"{repo}/issues/comments/{before[0]['id']}", {"body": body}
            )
        else:
            comment, _ = self.call("POST", f"{repo}/issues/{number}/comments", {"body": body})
        return comment["html_url"]  # type: ignore[index]


def next_page(link: str) -> str:
    for part in link.split(","):
        url, _, params = part.partition(";")
        if 'rel="next"' in params:
            return url.strip().removeprefix("<").removesuffix(">")
    return ""


def comment_body(markdown: str) -> str:
    return f"{MARKER}\n{markdown}"


def leave_comment(inputs: Inputs, fork: bool, markdown: str) -> tuple[str, str]:
    """The comment's URL, or why there is none."""
    if inputs.pull_request is None:
        return "", "This run is not for a pull request, so the review is here only."
    if not inputs.comment:
        return "", "The input comment is false, so the review is here only."
    if fork:
        return "", (
            "This pull request comes from a fork, whose token cannot comment, "
            "so the review is here only."
        )
    if not inputs.token:
        return "", "The input github-token is empty, so the review is here only."
    github = GitHub(inputs.api_url, inputs.repository, inputs.token)
    try:
        return github.upsert(inputs.pull_request, comment_body(markdown), inputs.comment_author), ""
    except urllib.error.HTTPError as error:
        if error.code == 403:
            return "", (
                "GitHub refused the comment (HTTP 403): give the job `pull-requests: write`. "
                "The review is here only."
            )
        return "", f"GitHub refused the comment (HTTP {error.code}), so the review is here only."
    except (urllib.error.URLError, OSError, ValueError) as error:
        return "", f"The comment could not be left ({error}), so the review is here only."


# The job


def append(path: str, text: str) -> None:
    if path:
        with open(path, "a", encoding="utf-8") as out:
            out.write(text)


def failures(summary: dict, fail_on: frozenset[str]) -> list[str]:
    found = []
    impacted = sum((summary.get("impacted") or {}).values())
    if "impact" in fail_on and impacted:
        found.append(
            f"the change affects {impacted} thing{'s' if impacted != 1 else ''} downstream"
        )
    unknowns = summary.get("unknowns") or 0
    if "unknowns" in fail_on and unknowns:
        found.append(f"the review lists {unknowns} unknown{'s' if unknowns != 1 else ''}")
    return found


def run(env: dict[str, str], python: Path | None = None) -> int:
    path = env.get("GITHUB_EVENT_PATH") or ""
    event = (
        json.loads(Path(path).read_text(encoding="utf-8")) if path and Path(path).is_file() else {}
    )
    inputs = Inputs.read(env, event)
    fork = from_fork(event, inputs.repository)
    if env.get("GITHUB_EVENT_NAME") == "pull_request_target" and fork:
        raise ActionError(
            "the action does not run on pull_request_target for a fork's pull request, whose "
            "files it would read with a token that can write: run it on pull_request"
        )
    temp = Path(env.get("RUNNER_TEMP") or ".")
    python = python or install(temp / "lineagepilot-venv", env, inputs.wheel)
    top = Path(git(inputs.project_dir, "rev-parse", "--show-toplevel"))
    result = review(python, inputs, fetch_base(top, inputs.base), env)
    markdown = result["markdown"]
    saved = temp / "lineagepilot-review.md"
    saved.write_text(markdown, encoding="utf-8")
    url, note = leave_comment(inputs, fork, markdown)
    append(env.get("GITHUB_STEP_SUMMARY") or "", markdown + (f"\n> {note}\n" if note else ""))
    summary = result.get("summary") or {}
    impacted = sum((summary.get("impacted") or {}).values())
    append(
        env.get("GITHUB_OUTPUT") or "",
        f"markdown-file={saved}\ncomment-url={url}\n"
        f"impacted={impacted}\nunknowns={summary.get('unknowns') or 0}\n",
    )
    print(f"The review is at {url}" if url else f"::notice title=LineagePilot::{note}")
    found = failures(summary, inputs.fail_on)
    for reason in found:
        print(f"::error title=LineagePilot::{reason}, and fail-on names it")
    return 1 if found else 0


def main() -> int:
    try:
        return run(dict(os.environ))
    except ActionError as error:
        print(f"::error title=LineagePilot::{error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
