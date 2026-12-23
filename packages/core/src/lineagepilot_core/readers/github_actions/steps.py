"""What a job's steps run, as records for the linker (task 10.8).

- **A ``run:``** that runs dbt goes through the shared pieces (``shell``, ``dbt_commands``),
  starting in its ``working-directory``, or that of ``defaults.run``, or the folder that holds
  ``.github``, where ``actions/checkout`` puts the repository. What ``env:`` sets is filled in
  first (``environment``), and the link is then ``heuristic``.
- **An expression** left in a part of the command that decides what it runs is an unknown: from a
  ``matrix`` a ``loop_or_factory``, as the job runs once for each of its values, and any other as
  Jinja is. In ``--target`` or ``--profiles-dir`` it decides nothing about the nodes: a note, and
  the link is ``heuristic``.
- **A local composite action** (``uses: ./...``) is followed one level: its steps are read as if
  they were the job's, and are the evidence of the job's links where they are written.
- **An action of a short, pinned list** (``KNOWN_ACTIONS``) is read from its inputs, as its own
  files show it runs them (LP-deda): ``mwhitaker/dbt-action`` runs ``dbt_command`` in
  ``dbt_project_folder``. Its link is ``inferred`` at best, as what the action does is not in the
  workflow.
- **Any other action** that runs dbt is ``call_not_followed``. Whether one does is told from its
  name, from the inputs it is given, and for a local one from its files.
- **A script of the workspace** that a step runs (``./x.sh``, ``bash x.sh``, ``source x.sh``)
  is read, one level (LP-669c), when the step names dbt or the script has a dbt command: its dbt
  commands are the step's, run where the step starts and with what ``env:`` sets, with a note
  naming the script. After a ``cd``, ``pushd`` or ``popd`` in the step to a path it writes out,
  the script is read where that moves to, and its dbt commands run there (LP-8jmx). It is not
  read after one to a place known only when the step runs, nor when it is outside the workspace,
  nor when its ``#!`` names a program that is not a POSIX shell; nor sourced beside the step's own
  dbt commands, whose variables it may change; nor one that it runs in turn.
- **Any other script**, Python code or a task runner that the step names with dbt is an unknown,
  never nothing: what it runs is not in the workflow. A script or a container in a job where
  nothing names dbt is only counted (``opaque``).

A step or a job whose ``if:`` is ``false`` never runs, so it is not read. Any other condition is
not worked out: a link through one says so in its notes.
"""

from __future__ import annotations

import contextlib
import posixpath
import re
import shlex
from collections.abc import Callable, Collection, Iterator
from dataclasses import dataclass, field, replace
from typing import Any

from lineagepilot_core.readers.common import dbt_coves
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.dbt_commands import (
    RESOURCE_TYPES_FOR_COMMAND,
    RETRY,
    Container,
    command_link,
    finish_link,
)
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import is_absolute, to_posix
from lineagepilot_core.readers.common.shell import (
    CONTAINER_COMMANDS,
    DBT_EXECUTABLES,
    DBT_MODULES,
    DBT_NAME,
    GITHUB_EXPRESSION,
    INDIRECT_SELECTION_VARIABLES,
    KNOWN_COMMANDS,
    PYTHON,
    RESOURCE_TYPE_VARIABLES,
    DbtInvocation,
    commands_in_shell,
    commands_with_directories,
    executed,
    find_dbt_in_shell,
    from_environment,
    shell_command_at,
    shell_file_at,
)
from lineagepilot_core.readers.common.values import weakest
from lineagepilot_core.readers.common.yaml_values import Value
from lineagepilot_core.readers.github_actions import coves
from lineagepilot_core.readers.github_actions.discovery import ACTION_FILES
from lineagepilot_core.readers.github_actions.documents import NOT_READ, Document, Documents
from lineagepilot_core.readers.github_actions.environment import (
    MAX_TEXT,
    WORKSPACE_VARIABLE,
    Environment,
    TooLong,
    names_set,
    unclosed,
)

TEMPLATES = (GITHUB_EXPRESSION,)
# Steps read in one scan, a called file's counted each time it is called: more than any real
# repository has, and a bound on what a few files that call each other can cost
MAX_STEPS = 20_000
_NOT_READ = re.compile(NOT_READ)
_EXPRESSION = re.compile(r"\$\{\{[\s\S]*?\}\}")
_MATRIX = re.compile(r"(?<![\w.-])(?:matrix|strategy)\s*[.\[]")
# What a shell that is not POSIX's is called: its commands are read as a POSIX shell's
_WINDOWS_SHELLS = frozenset({"pwsh", "powershell", "cmd"})
_POSIX_SHELLS = frozenset({"bash", "sh", "zsh", "dash", "ksh"})
_SCRIPT = re.compile(r"\.(?:sh|bash|zsh|ps1)$", re.I)
# A script's first line that runs it with a POSIX shell: #!/bin/bash, #!/usr/bin/env -S sh -e
_POSIX_SHEBANG = re.compile(
    r"^#!\s*(?:\S*/)?(?:env\s+(?:-\S+\s+)*)?(?:bash|sh|zsh|dash|ksh)(?:\s|$)"
)
# What moves a script's directory: after one, where a script it names is cannot be told
# A secret's name says what it is for, not what runs: ${{ secrets.DBT_TOKEN }} (LP-xc0w)
_SECRET = re.compile(r"\$\{\{\s*secrets\.[\w-]+\s*\}\}", re.I)
# nx's project:target, whose project is a folder's name: what runs is the target's (LP-xc0w)
_NX_TASK = re.compile(r"^[^\s:$]+:([^\s]+)$")
# dbt as a word of its own, as code that runs it has it: "dbt", ["dbt", ...], from dbt.cli, and
# not dbt_project.yml or dbt-core
_DBT_WORD = re.compile(r"(?<![\w.-])dbtf?(?![\w-])", re.I)
# What JavaScript runs a program with: actions/github-script's ``exec``, or Node's own
_JS_EXEC = re.compile(
    r"\b(?:exec|execSync|execFile|execFileSync|spawn|spawnSync|getExecOutput)\s*\("
)
# Programs whose job is to run what another file says
_RUNNERS = frozenset(
    "make just task npm npx yarn pnpm bun nx turbo tox nox invoke inv poe mage rake ant gradle "
    "gradlew mvn bazel earthly dagger act pytest".split()
)
# Programs that name a command without running it, as in ``echo dbt run failed``
_SAY = frozenset(
    "echo printf logger say cat grep egrep sed awk test [ [[ which type command alias export set "
    "git gh pip pip3 pipx conda mamba micromamba apt apt-get brew".split()
)
# Those of them that run one all the same: ``conda run -n dbt dbt build``
_RUN_TOO = frozenset({"conda", "mamba", "micromamba", "pipx"})
# Commands that take a command as one argument
_TAKE_TEXT = CONTAINER_COMMANDS | {
    "eval", "su", "sudo", "nix", "nix-shell", "timeout", "nohup", "xargs", "parallel", "retry",
    "script", "flock", "op", "doppler", "conda", "mamba", "micromamba", "bash", "sh", "zsh",
}  # fmt: skip
# Python's modules that are dbt itself, which is read, or that run none: ``python -m pip``
_SET_UP = DBT_MODULES | {"pip", "venv", "virtualenv", "ensurepip", "build", "twine"}
_RUN_IN_CONTAINER = frozenset({"run", "exec", "up", "start"})
# A program whose name says it is for dbt, as ``dbt-coves`` and ``dbt-osmosis`` are: one the
# reader does not know may run dbt, and is an unknown that names it (LP-9mhm)
_DBT_TOOL = re.compile(r"dbt-[a-z0-9][a-z0-9_.-]*")
# An action's inputs that hold a command: ``command:``, ``run:``, ``script:``, ``args:``
_COMMAND_INPUT = re.compile(r"command|cmd|run|script|args|entrypoint|exec", re.I)
_INSTALLS = re.compile(r"^(?:setup|install)[-_]", re.I)
# Where a Docker action's container has the repository, GITHUB_WORKSPACE
CONTAINER_WORKSPACE = "/github/workspace"
# What a shell reads in a command, and splitting it into words does not
_SHELL_SYNTAX = re.compile(r"[;&|<>()`'\"\\$#\n]")
# That folder, as a word or a flag's value starts with it
_IN_CONTAINER = re.compile(rf"(?<![^\s=]){re.escape(CONTAINER_WORKSPACE)}(?=/|\s|$)")


@dataclass(frozen=True)
class KnownAction:
    """An action that runs one dbt command it is given, in a folder it is given, relative to the
    repository. Each is given with what its defaults are."""

    command: str
    command_default: str
    folder: str
    folder_default: str


# The actions read from their inputs, by ``owner/repository`` in lower case, at any version.
# ``mwhitaker/dbt-action`` is a Docker action. Its entrypoint does
# ``cd ${INPUT_DBT_PROJECT_FOLDER}`` and runs ``$1``, the command, unquoted: split into words,
# with no shell syntax read. Its ``action.yml`` and ``entrypoint.sh`` do so from v0.1.9 to v1.7.3
# and at master (551e391)
KNOWN_ACTIONS = {
    "mwhitaker/dbt-action": KnownAction(
        "dbt_command", "dbt run --profiles-dir .", "dbt_project_folder", "."
    ),
}
_FALSE = re.compile(r"^\s*(?:\$\{\{\s*false\s*\}\}|false)\s*$")


@dataclass(frozen=True)
class Scope:
    """Where a step runs: what ``env:`` sets there, ``defaults.run``, the folder that holds
    ``.github``, and how many calls have been followed to it."""

    root: str  # relative to the workspace
    env: Environment = field(default_factory=Environment)
    directory: Value | None = None
    shell: Value | None = None
    followed: int = 0
    # Whether the job runs in a ``container:``, where the workspace is /__w/<name>/<name>
    container: bool = False

    def within(self, owner: Value) -> Scope:
        """Inside a workflow's or a job's ``env:`` and ``defaults.run``."""
        run = owner.get("defaults", "run")
        container = owner.get("container")
        return replace(
            self,
            env=self.env.within(owner.get("env")),
            directory=(run.get("working-directory") if run else None) or self.directory,
            shell=(run.get("shell") if run else None) or self.shell,
            container=self.container or (container is not None and bool(container.value)),
        )


@dataclass(frozen=True)
class _Place:
    """The directory a script starts in, as a path on this machine; or why it is not known.
    ``from_env`` says ``env:`` gave a part of it."""

    path: str | None
    unknown: tuple[UnknownCategory, str] | None = None
    from_env: bool = False


class Job:
    """A job's record, as its steps are read into it."""

    def __init__(self, key: str, value: Value) -> None:
        self.record: dict[str, Any] = {
            "key": key,
            "file": value.file,
            "line": value.line,
            "needs": [],
            "dbt": False,
            "runs": [],
            "code": None,  # the first file it calls that runs dbt: a change there is one to it
            "opaque": False,
            "notes": [],
            "unknowns": [],
        }
        self._seen: set[tuple[Any, ...]] = set()
        # The dbt projects its commands have run nodes of so far (``command_link``)
        self.ran: set[str] = set()

    def unknown(self, category: UnknownCategory, reason: str, file: str, line: int) -> None:
        unknown = {"category": category.value, "reason": reason, "file": file, "line": line}
        # What a called file says is said once, however many of the job's steps call it
        if (key := tuple(unknown.values())) not in self._seen:
            self._seen.add(key)
            self.record["unknowns"].append(unknown)
        self.record["dbt"] = True

    def link(self, link: dict[str, Any]) -> None:
        if not link.get("other_project"):  # else its own server reads it
            self.record["runs"].append(link)
            self.record["dbt"] = True

    def opaque(self) -> None:
        self.record["opaque"] = True

    def note(self, note: str) -> None:
        if note not in self.record["notes"]:
            self.record["notes"].append(note)

    @property
    def found(self) -> int:
        """How much it has to do with dbt so far, to tell whether a call added to it."""
        return len(self.record["runs"]) + len(self.record["unknowns"])

    def calls(self, file: str, before: int) -> None:
        if self.record["code"] is None and self.found > before:
            self.record["code"] = file


def never_runs(owner: Value) -> bool:
    """Whether its ``if:`` is ``false``, as people turn off a job or a step."""
    condition = owner.get("if")
    if condition is None:
        return False
    return condition.value is False or bool(condition.text and _FALSE.match(condition.text))


class Steps:
    """Reads steps into jobs."""

    def __init__(self, space: str, index: ProjectIndex, documents: Documents) -> None:
        self.space = space
        self.index = index
        self.documents = documents
        self.read = 0

    def steps(self, job: Job, steps: Value | None, scope: Scope) -> None:
        """Every step of a job, or of an action or a workflow it calls, in order."""
        scope = replace(scope, env=scope.env.placed(self._top(scope), scope.container))
        written: set[str] = set()  # what the steps so far wrote to GITHUB_ENV
        for step in _each(steps):
            if never_runs(step):
                continue
            self.read += 1
            if self.read > MAX_STEPS:
                job.unknown(
                    UnknownCategory.LIMIT,
                    f"the workflows have over {MAX_STEPS} steps, and this one and those after it "
                    "were not read",
                    step.file,
                    step.line,
                )
                return
            env = scope.env.without(written).within(step.get("env"))
            run, uses = step.get("run"), step.get("uses")
            if run is not None and run.text is not None:
                self._run(job, step, run.text, replace(scope, env=env))
                if "GITHUB_ENV" in run.text:
                    written |= names_set(run.text)
            elif uses is not None and uses.text is not None:
                self._uses(job, step, uses.text.strip(), replace(scope, env=env))

    # A step that runs commands

    def _run(self, job: Job, step: Value, written: str, scope: Scope) -> None:
        at = (step.file, step.line)
        try:
            text = self._filled(written, scope.env)
        except TooLong:
            if DBT_NAME.search(written):
                why = f"the step's script is over {MAX_TEXT // 1024} KB, and was not read"
                job.unknown(UnknownCategory.LIMIT, why, *at)
            return
        if text is None:
            if DBT_NAME.search(written):
                why = "an expression in the step's script is opened and never closed"
                job.unknown(UnknownCategory.NOT_LITERAL, why, *at)
            return
        if not DBT_NAME.search(_SECRET.sub(" ", text)):
            if (
                _NOT_READ.search(text)
                and not self._compose(job, step, text, scope)
                and not self._scripts(job, step, text, written, scope)
            ):
                job.opaque()
            return
        shell = self._shell(step.get("shell") or scope.shell)
        if shell == "python":
            job.unknown(UnknownCategory.PYTHON_DBT, "the step is Python code that names dbt", *at)
            return
        if shell not in _POSIX_SHELLS | _WINDOWS_SHELLS:
            why = f"the step names dbt, and its shell, {shell[:80]}, is not one the reader knows"
            job.unknown(UnknownCategory.OTHER_OPERATOR, why, *at)
            return
        place = self._directory(step.get("working-directory") or scope.directory, scope)
        directory = place.path
        script = executed(text)
        # What the script reads of env: in a form not filled in above, as ``${X:-default}``
        found, error = _dbt_commands(script, directory, scope.env.literals(), self._coves(scope))
        if error:
            job.unknown(UnknownCategory.NOT_LITERAL, error, *at)
            return
        plain = self._as_written(scope.env.script(written, env=False), text, directory)
        self._links(job, step, found, scope, place, shell, plain)
        written = scope.env.script(written, env=False)
        follow = self._follower(job, step, script, written, scope, place, shell, bool(found))
        for category, reason in _not_read(
            script, about_dbt=not found, code=self._code(directory), follow=follow
        ):
            job.unknown(category, reason, *at)

    def _links(
        self,
        job: Job,
        step: Value,
        found: list[DbtInvocation],
        scope: Scope,
        place: _Place,
        shell: str,
        plain: list[DbtInvocation] | None,
        more: tuple[str, ...] = (),
        runner: Collection[str] = (),
        from_env: bool = False,
    ) -> None:
        """A link for each of a step's dbt commands. ``plain`` is what they are as written, to
        tell which ones ``env:`` changed, ``more`` notes each link takes, ``runner`` the
        variables read that the runner sets, not ``env:``, and ``from_env`` says ``env:`` named
        the script they are in."""
        at = (step.file, step.line)
        for n, invocation in enumerate(found):
            link = self._link(invocation, at, scope, place.unknown, job.ran)
            notes, sure = list(more), True
            if (
                place.from_env
                or from_env
                or set(invocation.environment_read) - set(runner)
                or (
                    plain is not None
                    and (
                        len(plain) != len(found)
                        or (plain[n].raw, plain[n].cwd) != (invocation.raw, invocation.cwd)
                    )
                )
            ):
                notes.append("read with what env: sets in the file")
                sure = False
            if invocation.guessed:
                sure = False
            if shell in _WINDOWS_SHELLS:
                notes.append(f"a {shell} script, read as a POSIX shell's")
                sure = False
            if not sure:
                link["confidence"] = weakest(link["confidence"], "heuristic")
            link["notes"] = [*self._conditions(step), *notes, *link["notes"]]
            job.link(link)

    def _scripts(self, job: Job, step: Value, text: str, written: str, scope: Scope) -> bool:
        """Whether a script of the workspace that a step which does not name dbt runs has a dbt
        command: the script is then read as the step's would be (LP-669c). One that only names
        dbt, in a comment, a message or a file it runs, is left to be counted, with whatever else
        the step runs: which of its commands run is not known."""
        shell = self._shell(step.get("shell") or scope.shell)
        if shell not in _POSIX_SHELLS | _WINDOWS_SHELLS:
            return False
        place = self._directory(step.get("working-directory") or scope.directory, scope)
        script = executed(text)
        written = scope.env.script(written, env=False)
        follow = self._follower(
            job, step, script, written, scope, place, shell, False, runs_dbt_only=True
        )
        said = False
        for words, moved in commands_with_directories(script, TEMPLATES):
            run = _script_run(words)
            read = follow(*run, moved) if run is not None else None
            if read is None:
                continue
            for category, reason in read:
                job.unknown(category, reason, step.file, step.line)
            said = True
        return said

    def _follower(
        self,
        job: Job,
        step: Value,
        script: str,
        written: str,
        scope: Scope,
        place: _Place,
        shell: str,
        runs_dbt: bool,
        runs_dbt_only: bool = False,
    ) -> Callable[[str, str, str | None], list[tuple[UnknownCategory, str]] | None]:
        """How a script of the workspace that the step runs is read, one level (LP-669c): given
        its name as the step writes it, and how the step runs it (``run`` by its name, ``shell``
        as a shell's file, or ``source``), its dbt commands become the step's links, and what is
        said of the rest is returned; None when it is not read. The third argument is where the
        step's ``cd``, ``pushd`` and ``popd`` have moved by then, relative to where it starts; the
        script is read there, and not read when that is None, not known (LP-8jmx). ``runs_dbt``
        says the step's own commands run dbt: a script it sources may change what they do, and is
        not read. With ``runs_dbt_only``, a script is read only when a dbt command is read in it.
        ``script`` is the step's script as it runs, and ``written`` with nothing of ``env:``'s
        filled in: a script it names only with what ``env:`` sets is read with a note that says
        so."""
        directory = place.path
        space = to_posix(self.space)
        named = {
            word for words in commands_in_shell(executed(written), TEMPLATES) for word in words
        }

        def follow(
            name: str, how: str, moved: str | None
        ) -> list[tuple[UnknownCategory, str]] | None:
            if directory is None or moved is None or "$" in name or "{{" in name:
                return None
            if how == "source" and runs_dbt:
                return None
            # Where the step's cd, pushd and popd have moved it by then (LP-8jmx)
            here = posixpath.normpath(posixpath.join(directory, moved))
            path = posixpath.normpath(posixpath.join(here, name))
            relative = posixpath.relpath(path, space)
            if relative == ".." or relative.startswith("../"):
                return None
            data = self.documents.code(relative)
            if data is None or len(data) > MAX_TEXT:
                return None
            text = data.decode("utf-8", errors="replace")
            if how == "run" and text.startswith("#!") and not _POSIX_SHEBANG.match(text):
                return None
            body = executed(text)
            if runs_dbt_only and not DBT_NAME.search(_SECRET.sub(" ", body)):
                return None
            env = self._script_env(scope)
            found, error = _dbt_commands(body, here, env, self._coves(scope))
            if runs_dbt_only and not found:
                return None
            if error:
                return [(UnknownCategory.NOT_LITERAL, f"in the script {relative}: {error}")]
            runner = () if WORKSPACE_VARIABLE in scope.env.literals() else (WORKSPACE_VARIABLE,)
            note = (f"run by {relative}",)
            from_env = name not in named
            self._links(job, step, found, scope, place, shell, None, note, runner, from_env)
            inside = _not_read(body, about_dbt=not found, depth=1, code=self._code(here))
            return [(category, f"in the script {relative}: {why}") for category, why in inside]

        return follow

    def _script_env(self, scope: Scope) -> dict[str, str]:
        """What a script of the workspace reads of the variables: what ``env:`` sets, and
        ``GITHUB_WORKSPACE``, which the runner sets where ``env:`` does not."""
        env = scope.env.literals()
        try:
            set_here = scope.env.get(WORKSPACE_VARIABLE) is not None
        except TooLong:
            set_here = True
        if not set_here and scope.env.known(WORKSPACE_VARIABLE):
            env[WORKSPACE_VARIABLE] = self._top(scope)
        return env

    def _coves(self, scope: Scope) -> dbt_coves.SettingsReader:
        """What a step's command of dbt-coves reads besides its words: its config file, and what
        ``env:`` sets where the step runs (LP-9mhm)."""
        only = self.index.only_project()
        beside = self.index.relative(only) if only is not None else None

        def read(task: str, config_path: str | None, cwd: str | None) -> dbt_coves.Settings:
            return coves.settings(
                task, config_path, cwd, scope.env, self.space, self.documents, beside
            )

        return read

    def _compose(self, job: Job, step: Value, text: str, scope: Scope) -> bool:
        """Whether a ``docker compose`` command of a step that does not name dbt starts services
        that may run it, as its compose file says: each is then an unknown (LP-xc0w)."""
        directory = self._directory(step.get("working-directory") or scope.directory, scope).path
        if directory is None:
            return False
        said = False
        for words in commands_in_shell(executed(text), TEMPLATES):
            call = _compose_call(words)
            if call is None:
                continue
            files, services = call
            for written in files or _COMPOSE_FILES:
                relative = posixpath.relpath(
                    posixpath.normpath(posixpath.join(directory, written)), to_posix(self.space)
                )
                if relative == ".." or relative.startswith("../"):
                    continue
                document = self.documents.read(relative)
                if document.missing:
                    continue
                found = _dbt_services(document.value, services)
                if found:
                    shown = ", ".join(f"{name} ({why})" for name, why in found[:3])
                    more = f", and {len(found) - 3} more" if len(found) > 3 else ""
                    why = (
                        f"the step starts services of {relative} that may run dbt: {shown}{more}; "
                        "what they run is not read"
                    )
                    job.unknown(UnknownCategory.OTHER_OPERATOR, why, step.file, step.line)
                    said = True
                if not files:
                    break  # docker compose reads the first of its own names that there is
        return said

    def _code(self, directory: str | None) -> Callable[[str], bytes | None]:
        """What a file a step's command names is, from the step's directory: None when it is not
        a file in the workspace."""
        space = to_posix(self.space)

        def code(written: str) -> bytes | None:
            if directory is None or "$" in written:
                return None
            path = posixpath.normpath(posixpath.join(directory, written))
            relative = posixpath.relpath(path, space)
            if relative == ".." or relative.startswith("../"):
                return None
            return self.documents.code(relative)

        return code

    @staticmethod
    def _filled(text: str, env: Environment) -> str | None:
        """A script with what ``env:`` sets filled in; None when GitHub would refuse it."""
        if unclosed(text):
            return None
        filled = env.script(text)
        return None if unclosed(filled) else filled

    @staticmethod
    def _as_written(written: str, text: str, directory: str | None) -> list[DbtInvocation] | None:
        """The script's dbt commands with nothing of ``env:``'s filled in, only where the
        repository is checked out, to tell which ones ``env:`` changed; None when it changed
        nothing."""
        if text == written:
            return None
        return _dbt_commands(executed(written), directory)[0]

    @staticmethod
    def _conditions(step: Value) -> list[str]:
        condition = step.get("if")
        if condition is None or condition.text is None:
            return []
        return [f"only if {' '.join(condition.text.split())[:200]}"]

    @staticmethod
    def _shell(value: Value | None) -> str:
        """The program of a ``shell:``, such as ``bash`` for ``bash -el {0}``. Without one the
        runner uses bash, or PowerShell on Windows, which is not told from ``runs-on``."""
        text = value.text if value is not None else None
        words = text.split() if text else []
        if not words:
            return "bash"
        name = posixpath.basename(words[0].replace("\\", "/")).lower().removesuffix(".exe")
        return "python" if PYTHON.fullmatch(name) else name

    def _top(self, scope: Scope) -> str:
        """The folder that holds ``.github``, where ``actions/checkout`` puts the repository."""
        return posixpath.normpath(to_posix(posixpath.join(to_posix(self.space), scope.root)))

    def _directory(self, value: Value | None, scope: Scope) -> _Place:
        """Where a step's script starts."""
        top = self._top(scope)
        written = value.text if value is not None else None
        if not written:
            return _Place(top)
        try:
            text = scope.env.expressions(written)
            from_env = scope.env.expressions(written, place=False) != written
        except TooLong:
            text, from_env = written, False
        if "${{" in text:
            reason = f"GitHub Actions expression in working-directory: {text[:200]}"
            return _Place(None, (_category(UnknownCategory.JINJA, reason), reason))
        path = text if is_absolute(text) else posixpath.normpath(posixpath.join(top, text))
        return _Place(posixpath.normpath(path), from_env=from_env)

    def _link(
        self,
        invocation: DbtInvocation,
        at: tuple[str, int],
        scope: Scope,
        directory: tuple[UnknownCategory, str] | None,
        ran: set[str],
    ) -> dict[str, Any]:
        """What one dbt command runs. ``directory`` is why its step's directory is not known, and
        ``ran`` is what the job's commands have run so far (``command_link``)."""
        notes: list[str] = []
        confidence = self._tests_from_env(invocation, scope, notes)
        confidence = weakest(confidence, self._types_from_env(invocation, scope, notes))
        if invocation.set_aside("the workflow runs"):
            confidence = "heuristic"
        for key, reason in invocation.unknown_fields.items():
            invocation.categories[key] = _category(
                invocation.categories.get(key, UnknownCategory.NOT_LITERAL), reason
            )
        if invocation.project_dir is None and "project_dir" not in invocation.unknown_fields:
            confidence = weakest(confidence, self._project_from_env(invocation, scope, notes))
        nowhere = directory is not None and invocation.cwd is None and not invocation.remote
        if (
            nowhere
            and invocation.project_dir is None
            and "project_dir" not in invocation.unknown_fields
        ):
            category, reason = directory
            if self.index.only_project() is None:
                invocation.unknown("working_directory", category, reason)
            else:
                notes.append(reason)
        command = invocation.command
        link = command_link(
            invocation,
            self.index,
            file=at[0],
            line=at[1],
            text=invocation.raw,
            container=Container() if invocation.remote else None,
            ran=ran,
        )
        if command not in (*RESOURCE_TYPES_FOR_COMMAND, RETRY) and "dbt_command" not in (
            invocation.unknown_fields
        ):
            # ``dbt deps`` runs no node, whatever its project and arguments are
            link["unknown_reasons"], link["categories"], link["resolved_nodes"] = [], [], []
            link.pop("category", None)
            link.pop("reason", None)
            finish_link(link)
        link["confidence"] = weakest(link["confidence"], confidence)
        link["notes"] = list(dict.fromkeys([*notes, *link["notes"]]))
        return link

    @staticmethod
    def _project_from_env(invocation: DbtInvocation, scope: Scope, notes: list[str]) -> str:
        """``DBT_PROJECT_DIR``, which dbt reads when it has no ``--project-dir``."""
        if invocation.remote:
            return "declared"
        try:
            value = scope.env.get("DBT_PROJECT_DIR")
        except TooLong:
            value = None
        if not value:
            return "declared"
        if "${{" in value:
            reason = f"GitHub Actions expression in DBT_PROJECT_DIR: {value[:200]}"
            invocation.unknown("project_dir", _category(UnknownCategory.JINJA, reason), reason)
            return "declared"
        invocation.project_dir = value
        notes.append("project dir from env DBT_PROJECT_DIR")
        return "heuristic"

    @staticmethod
    def _tests_from_env(invocation: DbtInvocation, scope: Scope, notes: list[str]) -> str:
        """``DBT_INDIRECT_SELECTION``, which dbt reads when it has no ``--indirect-selection``."""
        if invocation.remote or not invocation.asks_for_tests():
            return "declared"
        env = {}
        for name in INDIRECT_SELECTION_VARIABLES:
            with contextlib.suppress(TooLong):
                env[name] = scope.env.get(name) or ""
        from_environment(invocation, env, TEMPLATES)
        if invocation.asks_for_tests():  # none of them is set
            return "declared"
        notes.append("indirect selection from env")
        return "heuristic"

    @staticmethod
    def _types_from_env(invocation: DbtInvocation, scope: Scope, notes: list[str]) -> str:
        """``DBT_RESOURCE_TYPES`` and ``DBT_EXCLUDE_RESOURCE_TYPES``, which dbt reads when it has
        no ``--resource-type`` or ``--exclude-resource-type`` (LP-tsrw)."""
        confidence = "declared"
        for name, key in RESOURCE_TYPE_VARIABLES.items():
            if invocation.remote or not invocation.asks_for_types(key):
                continue
            value = ""
            with contextlib.suppress(TooLong):
                value = scope.env.get(name) or ""
            from_environment(invocation, {name: value}, TEMPLATES)
            if not invocation.asks_for_types(key):
                notes.append(f"resource types from env {name}")
                confidence = "heuristic"
        return confidence

    # A step that uses an action

    def _uses(self, job: Job, step: Value, uses: str, scope: Scope) -> None:
        if not uses.startswith("./"):
            name = uses.partition("@")[0].rstrip("/")
            known = KNOWN_ACTIONS.get(name.lower())
            if known is not None:
                self._known(job, step, name, known, scope)
            elif calls_dbt(uses, step.get("with")):
                why = f"the action {uses[:200]} runs dbt, and only a local action is followed"
                job.unknown(UnknownCategory.NOT_FOLLOWED, why, step.file, step.line)
            return
        before = job.found
        file, document = self._action(local_path(scope.root, uses))
        given = step.get("with")
        why = None
        if document is None:
            if calls_dbt(uses, given):
                why = f"the action {uses[:200]} is not in the workspace"
        elif document.problem is not None:
            if document.names_dbt or calls_dbt(uses, given):
                category, reason, line = document.problem
                job.unknown(category, reason, file or step.file, line)
        elif _using(document) == "composite" and not scope.followed:
            assert document.value is not None  # it says what it uses
            inside = Scope(root=scope.root, env=scope.env, followed=1, container=scope.container)
            self.steps(job, document.value.get("runs", "steps"), inside)
            if job.found == before and (
                calls_dbt("", given) or _defaults_to_dbt(document.value.get("inputs"))
            ):
                why = f"the action {uses[:200]} is given a dbt command, and does not say how it "
                why += "runs it"
        elif document.names_dbt or calls_dbt(uses, given):
            if scope.followed:
                why = f"the action {uses[:200]} is used by what the job calls, and calls are "
                why += "followed one level"
            elif _using(document) in (None, "composite"):
                why = f"the action {uses[:200]} names dbt, and no dbt command could be read in it"
            else:
                why = f"the action {uses[:200]} names dbt, and is not a composite action, whose "
                why += "steps could be read"
        if why is not None:
            job.unknown(UnknownCategory.NOT_FOLLOWED, why, step.file, step.line)
        if file is not None and not scope.followed:
            job.calls(file, before)

    def _known(self, job: Job, step: Value, name: str, action: KnownAction, scope: Scope) -> None:
        """A step that uses an action of ``KNOWN_ACTIONS``: the dbt command its inputs give."""
        at = (step.file, step.line)
        given = step.get("with")
        values = []
        for key, default in (
            (action.command, action.command_default),
            (action.folder, action.folder_default),
        ):
            value = _input(given, key)
            text = default if value is None else value.text
            if text is None or not text.strip():
                why = f"the action {name[:200]} is given {key}, which is not text, or is empty"
                job.unknown(UnknownCategory.NOT_LITERAL, why, *at)
                return
            try:
                text = scope.env.expressions(text)
            except TooLong:
                why = f"the action {name[:200]}'s {key} is over {MAX_TEXT // 1024} KB, and was "
                why += "not read"
                job.unknown(UnknownCategory.LIMIT, why, *at)
                return
            if unclosed(text):
                why = f"an expression in the action {name[:200]}'s {key} is opened and never closed"
                job.unknown(UnknownCategory.NOT_LITERAL, why, *at)
                return
            values.append(text.strip())
        command, folder = values
        if _SHELL_SYNTAX.search(_EXPRESSION.sub("", command)):
            why = (
                f"the action {name[:200]} splits {action.command} into one command's words, "
                "with no shell, and this one has a shell's syntax: "
                f"{' '.join(command.split())[:120]}"
            )
            job.unknown(UnknownCategory.NOT_LITERAL, why, *at)
            return
        place = self._folder(folder, action, scope)
        # Its words hold no quote, so the shell parser cannot fail on them. A path in the container
        # where it has the repository, as in ``--project-dir /github/workspace/dbt``, is the
        # repository's
        top = self._top(scope)
        here = _IN_CONTAINER.sub(lambda _: shlex.quote(top), command)
        found = _dbt_commands(here, place.path)[0]
        if not found:
            if DBT_NAME.search(command):
                why = f"the action {name[:200]} runs {command[:120]}, which is no dbt command"
                job.unknown(UnknownCategory.NOT_FOLLOWED, why, *at)
            else:
                job.opaque()
            return
        note = f"run by the action {name[:200]}, which runs its {action.command} in its "
        note += action.folder
        for invocation in found:
            link = self._link(invocation, at, scope, place.unknown, job.ran)
            link["confidence"] = weakest(link["confidence"], "inferred")
            link["notes"] = [*self._conditions(step), note, *link["notes"]]
            job.link(link)

    def _folder(self, folder: str, action: KnownAction, scope: Scope) -> _Place:
        """Where a known action runs its command: a folder relative to the repository, or in
        the container where it has the repository."""
        top = self._top(scope)
        if "${{" in folder:
            reason = f"GitHub Actions expression in {action.folder}: {folder[:200]}"
            return _Place(None, (_category(UnknownCategory.JINJA, reason), reason))
        if folder == CONTAINER_WORKSPACE or folder.startswith(f"{CONTAINER_WORKSPACE}/"):
            folder = folder[len(CONTAINER_WORKSPACE) :].strip("/") or "."
        elif folder.startswith("/"):
            reason = (
                f"{action.folder} {folder[:200]} is in the action's container, not the repository"
            )
            return _Place(None, (UnknownCategory.NOT_LITERAL, reason))
        return _Place(posixpath.normpath(posixpath.join(top, folder)))

    def _action(self, folder: str | None) -> tuple[str | None, Document | None]:
        """The file of the action in a folder of the workspace, as GitHub looks for it."""
        for name in ACTION_FILES if folder is not None else ():
            file = posixpath.normpath(posixpath.join(folder, name))
            document = self.documents.read(file)
            if not document.missing:
                return file, document
        return None, None


def _input(given: Value | None, key: str) -> Value | None:
    """An input in a step's ``with:``, whose names GitHub reads in any case."""
    for name, value in (given.mapping if given is not None else {}).items():
        if name.lower() == key:
            return value
    return None


def _using(document: Document) -> str | None:
    """What an action is: ``composite``, ``docker`` or ``node24``."""
    using = document.value.get("runs", "using") if document.value is not None else None
    return using.text if using is not None else None


def _defaults_to_dbt(inputs: Value | None) -> bool:
    """Whether one of an action's inputs is a dbt command when nothing is given for it."""
    defaults = {
        name: default
        for name, value in (inputs.mapping if inputs is not None else {}).items()
        if (default := value.get("default")) is not None
    }
    return calls_dbt("", Value(defaults, "", 1))


def calls_dbt(uses: str, given: Value | None) -> bool:
    """Whether what is called runs dbt, from what the call says: its name, unless that says it
    only installs dbt, or a command among its inputs. Not its owner's name: of ``dbt-labs``'s
    actions, some run dbt and some do not."""
    name = uses.partition("@")[0].rstrip("/")
    if name.lower() == "actions/github-script":
        # Its script is JavaScript, which runs a program only by calling one (LP-xc0w)
        script = given.mapping.get("script") if given is not None else None
        text = script.text if script is not None else None
        return bool(text and _JS_EXEC.search(text) and _DBT_WORD.search(text))
    if name.startswith("docker://"):
        name = posixpath.basename(name)
    elif not name.startswith("./"):
        name = name.partition("/")[2]
    if DBT_NAME.search(name) and not _INSTALLS.match(posixpath.basename(name)):
        return True
    for key, value in (given.mapping if given is not None else {}).items():
        text = value.text
        if text and _COMMAND_INPUT.search(key) and DBT_NAME.search(text) and len(text) <= MAX_TEXT:
            if unclosed(text):
                continue
            found, error = find_dbt_in_shell(executed(text), None, TEMPLATES)
            if error or any(i.command in KNOWN_COMMANDS or i.unknown_fields for i in found):
                return True
            if _not_read(executed(text)):
                return True
    return False


def local_path(root: str, uses: str) -> str | None:
    """A ``./`` path from the folder that holds ``.github``, relative to the workspace; None for
    one that leaves that folder, which is the repository."""
    path = posixpath.normpath(uses)
    if path == ".." or path.startswith(("../", "/")):
        return None
    return posixpath.normpath(posixpath.join(root, path))


def _each(steps: Value | None) -> Iterator[Value]:
    """A list's steps, with those a ``parallel:`` runs together in its place."""
    stack = list(reversed(steps.items)) if steps is not None else []
    while stack:
        step = stack.pop()
        together = step.get("parallel") if isinstance(step.value, dict) else None
        if together is not None:
            if not never_runs(step):
                stack.extend(reversed(together.items))
        elif isinstance(step.value, dict):
            yield step


def _category(category: UnknownCategory, reason: str) -> UnknownCategory:
    """The category of a reason that shows an expression: a ``matrix``'s is a loop's."""
    expressions = _EXPRESSION.findall(reason)
    if any(_MATRIX.search(e) for e in expressions):
        return UnknownCategory.LOOP_OR_FACTORY
    return UnknownCategory.JINJA if expressions else category


def _dbt_commands(
    script: str,
    directory: str | None,
    env: dict[str, str] | None = None,
    settings: dbt_coves.SettingsReader | None = None,
) -> tuple[list[DbtInvocation], str | None]:
    """A script's dbt commands, with ``env`` the values ``env:`` sets that are known, and
    ``settings`` what a command of dbt-coves reads. ``docker push acme/dbt`` is not one: the word
    is an image's name, and what follows it is no command of dbt's."""
    found, error = find_dbt_in_shell(script, directory, TEMPLATES, env=env, coves=settings)
    return [
        i
        for i in found
        if not i.remote or i.command in KNOWN_COMMANDS or "dbt_command" in i.unknown_fields
    ], error


def _script_run(words: list[str]) -> tuple[str, str] | None:
    """The POSIX shell script a command runs, and how: ``run`` by its name, ``shell`` as a
    shell's file (``bash x.sh``), or ``source``; None for any other command (LP-669c)."""
    first = posixpath.basename(words[0]).lower()
    if "/" in words[0] and (_SCRIPT.search(first) or DBT_NAME.search(first)):
        # ./run.sh, ./bin/run-dbt; a name with no folder is looked for on the PATH
        file, how = words[0], "run"
    elif first in {"source", "."} and len(words) > 1:
        file, how = words[1], "source"
    elif first in _POSIX_SHELLS:
        at = shell_file_at(words)
        if at is None:
            return None
        file, how = words[at], "shell"
    else:
        return None
    if file.lower().endswith(".ps1") or not (_SCRIPT.search(file) or "/" in file):
        return None
    return file, how


def _not_read(
    script: str,
    about_dbt: bool = True,
    depth: int = 0,
    code: Callable[[str], bytes | None] | None = None,
    follow: Callable[[str, str, str | None], list[tuple[UnknownCategory, str]] | None]
    | None = None,
) -> list[tuple[UnknownCategory, str]]:
    """The commands of a script that run dbt, or may, in a way no dbt command could be read from:
    each with its category and why. ``about_dbt`` says the step names dbt, and no dbt command was
    read in it: a file it runs may then run dbt whatever its name, as in ``cd dbt && ./run.sh``.
    Beside a command that was read, only one that names dbt may. ``code`` gives a file of the
    workspace that a command names, to tell whether it may run dbt, and ``follow`` reads a script
    it runs, when it can, saying what is not read in it."""
    found: list[tuple[UnknownCategory, str]] = []
    for words, moved in commands_with_directories(script, TEMPLATES):
        first = posixpath.basename(words[0]).lower()
        line = " ".join(" ".join(words).split())
        shown = line[:120]
        names_dbt = DBT_NAME.search(" ".join(_naming(words))) is not None
        if first in DBT_EXECUTABLES or first == dbt_coves.PROGRAM:
            continue  # read as dbt commands, as dbt-coves's are (LP-9mhm)
        script_file = next((w for w in words[:3] if _SCRIPT.search(w)), None)
        if script_file is None and "/" in words[0] and DBT_NAME.search(first):
            script_file = words[0]  # ./bin/run-dbt
        if script_file and (words[0] == script_file or first in _POSIX_SHELLS | {"source", "."}):
            if names_dbt or about_dbt:
                run = _script_run(words)
                read = follow(*run, moved) if follow is not None and run is not None else None
                if read is not None:
                    found += read
                    continue
                found.append(
                    (
                        UnknownCategory.SHELL_SCRIPT,
                        f"the step runs a script; its contents are not analysed: {shown}",
                    )
                )
            continue
        if PYTHON.fullmatch(first):
            module = words[2] if words[1:2] == ["-m"] and len(words) > 2 else None
            runs_a_file = about_dbt and any(w.endswith(".py") for w in words[1:])
            if (
                module not in _SET_UP
                and (names_dbt or runs_a_file)
                and not _python_runs_no_dbt(words, code)
            ):
                reason = f"the step runs Python, whose code is not analysed: {shown}"
                found.append((UnknownCategory.PYTHON_DBT, reason))
            continue
        if not names_dbt:
            continue
        script = shell_command_at(words) if first in _POSIX_SHELLS else None
        if script is not None:
            if depth < 3:
                found += _not_read(words[script], about_dbt, depth + 1, code)
            continue
        if words[0].startswith("$"):
            reason = f"the command is known only when the workflow runs: {shown}"
            found.append((_category(UnknownCategory.NOT_LITERAL, reason), reason))
            continue
        if _DBT_TOOL.fullmatch(first):
            reason = (
                f"the step runs {first}, a program the reader does not know, whose name says it "
                f"is for dbt; what it runs is not read: {shown}"
            )
            found.append((UnknownCategory.OTHER_OPERATOR, reason))
            continue
        if _run_elsewhere(first, words):
            found.append(
                (
                    UnknownCategory.OTHER_OPERATOR,
                    "the step names dbt, and no dbt command could be read in it; it may be in the "
                    f"image, or in a form the reader does not know: {shown}",
                )
            )
    return list(dict.fromkeys(found))


# What docker compose reads when it is given no file, the first that there is
_COMPOSE_FILES = ("compose.yaml", "compose.yml", "docker-compose.yaml", "docker-compose.yml")
# Its commands that start a service's container, and the options that take a value
_COMPOSE_STARTS = frozenset({"up", "run", "start", "restart", "create"})
_COMPOSE_VALUES = frozenset(
    "-f --file -p --project-name --profile --env-file --project-directory --ansi --parallel "
    "--progress --scale -t --timeout --exit-code-from --pull --attach --no-attach "
    "--wait-timeout -e --env -u --user -w --workdir --name --entrypoint -v --volume -l "
    "--label --cap-add --cap-drop".split()
)


def _compose_call(words: list[str]) -> tuple[list[str], set[str]] | None:
    """The compose files a ``docker compose`` command that starts services names, and the
    services it names, none for all of them; None for any other command."""
    first = posixpath.basename(words[0]).lower()
    if first == "docker" and words[1:2] == ["compose"]:
        rest = words[2:]
    elif first == "docker-compose":
        rest = words[1:]
    else:
        return None
    files: list[str] = []
    services: set[str] = set()
    command = None
    i = 0
    while i < len(rest):
        word = rest[i]
        if word.startswith("-"):
            flag, _, value = word.partition("=")
            if flag in _COMPOSE_VALUES and not value:
                value = rest[i + 1] if i + 1 < len(rest) else ""
                i += 1
            if command is None and flag in ("-f", "--file") and value:
                files.append(value)
        elif command is None:
            command = word
        else:
            services.add(word)
            if command == "run":
                break  # what follows is the command it runs in the service
        i += 1
    return (files, services) if command in _COMPOSE_STARTS else None


def _dbt_services(compose: Value | None, wanted: set[str]) -> list[tuple[str, str]]:
    """The services of a compose file that may run dbt, of ``wanted`` or else all, each with why:
    its command or entrypoint names dbt, or its environment sets a variable dbt reads."""
    services = compose.get("services") if compose is not None else None
    found: list[tuple[str, str]] = []
    for name, service in (services.mapping if services is not None else {}).items():
        if wanted and name not in wanted:
            continue
        for key in ("command", "entrypoint"):
            given = service.get(key)
            said = given.text if given is not None else None
            if given is not None and said is None:
                said = " ".join(item.text for item in given.items if item.text)
            if said and DBT_NAME.search(said):
                found.append((name, f"its {key} names dbt"))
                break
        else:
            environment = service.get("environment")
            names = list(environment.mapping) if environment is not None else []
            if environment is not None and not names:
                names = [item.text.partition("=")[0] for item in environment.items if item.text]
            dbt = next((n for n in names if n.upper().startswith("DBT_")), None)
            if dbt is not None:
                found.append((name, f"its environment sets {dbt}"))
    return found


def _naming(words: list[str]) -> list[str]:
    """The words of a command that may say it runs dbt (LP-xc0w): not a secret's name, and of
    nx's ``project:target``, the target alone, as the project is a folder's name."""
    nx = any(posixpath.basename(word).lower() == "nx" for word in words[:2])
    named = [_SECRET.sub(" ", word) for word in words]
    return [_NX_TASK.sub(r"\1", word) for word in named] if nx else named


def _python_runs_no_dbt(words: list[str], code: Callable[[str], bytes | None] | None) -> bool:
    """Whether Python runs a file of the workspace whose code does not name dbt as a word of its
    own, and is given nothing that does (LP-xc0w). A file's name alone, such as
    ``test_dbt_vars.py``, says nothing of what it runs; a file not in the workspace may."""
    file = next((w for w in words[1:] if w.endswith(".py") and not w.startswith("-")), None)
    if file is None or code is None:
        return False
    data = code(file)
    if data is None:
        return False
    given = [w for w in words[1:] if w != file]
    text = data.decode("utf-8", errors="replace")
    return not _DBT_WORD.search(text) and not any(_DBT_WORD.search(w) for w in given)


def _run_elsewhere(first: str, words: list[str]) -> bool:
    """Whether a command that names dbt hands it to something else to run."""
    if first in _RUNNERS:
        return True
    if first in CONTAINER_COMMANDS:
        if any(
            posixpath.basename(word) in DBT_EXECUTABLES
            and (after in KNOWN_COMMANDS or after.startswith("$"))
            for word, after in zip(words[1:], words[2:], strict=False)
        ):
            return False  # ``docker run image dbt run`` is read as a dbt command
        return first == "ssh" or bool(_RUN_IN_CONTAINER.intersection(words[1:4]))
    runs = any(
        posixpath.basename(word) in DBT_EXECUTABLES and after in KNOWN_COMMANDS
        for word, after in zip(words[1:], words[2:], strict=False)
    )
    if runs:
        return first not in _SAY or (first in _RUN_TOO and "run" in words)
    if first not in _TAKE_TEXT:
        return False
    texts = [w for w in words[1:] if " " in w and DBT_NAME.search(w)]
    return any(
        i.command in KNOWN_COMMANDS for w in texts for i in find_dbt_in_shell(w, None, TEMPLATES)[0]
    )
