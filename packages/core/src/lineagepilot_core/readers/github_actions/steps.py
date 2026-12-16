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
  they were the job's, and are the evidence of the job's links where they are written. Any other
  action that runs dbt is ``call_not_followed``. Whether one does is told from its name, from the
  inputs it is given, and for a local one from its files.
- **A script**, Python code or a task runner that the step names with dbt is an unknown, never
  nothing: what it runs is not in the workflow. A script or a container in a job where nothing
  names dbt is only counted (``opaque``).

A step or a job whose ``if:`` is ``false`` never runs, so it is not read. Any other condition is
not worked out: a link through one says so in its notes.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.dbt_commands import (
    RESOURCE_TYPES_FOR_COMMAND,
    Container,
    command_link,
    finish_link,
)
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import is_absolute, to_posix
from lineagepilot_core.readers.common.shell import (
    CONTAINER_COMMANDS,
    DBT_EXECUTABLES,
    DBT_NAME,
    GITHUB_EXPRESSION,
    KNOWN_COMMANDS,
    DbtInvocation,
    commands_in_shell,
    executed,
    find_dbt_in_shell,
)
from lineagepilot_core.readers.common.values import weakest
from lineagepilot_core.readers.common.yaml_values import Value
from lineagepilot_core.readers.github_actions.discovery import ACTION_FILES
from lineagepilot_core.readers.github_actions.documents import NOT_READ, Document, Documents
from lineagepilot_core.readers.github_actions.environment import (
    MAX_TEXT,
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
_PYTHON = re.compile(r"python[\d.]*")
_SCRIPT = re.compile(r"\.(?:sh|bash|zsh|ps1)$", re.I)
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
_SET_UP = frozenset({"dbt", "pip", "venv", "virtualenv", "ensurepip", "build", "twine"})
_RUN_IN_CONTAINER = frozenset({"run", "exec", "up", "start"})
# An action's inputs that hold a command: ``command:``, ``run:``, ``script:``, ``args:``
_COMMAND_INPUT = re.compile(r"command|cmd|run|script|args|entrypoint|exec", re.I)
_INSTALLS = re.compile(r"^(?:setup|install)[-_]", re.I)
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

    def within(self, owner: Value) -> Scope:
        """Inside a workflow's or a job's ``env:`` and ``defaults.run``."""
        run = owner.get("defaults", "run")
        return replace(
            self,
            env=self.env.within(owner.get("env")),
            directory=(run.get("working-directory") if run else None) or self.directory,
            shell=(run.get("shell") if run else None) or self.shell,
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
        if not DBT_NAME.search(text):
            if _NOT_READ.search(text):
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
        directory, unknown = place.path, place.unknown
        script = executed(text)
        found, error = _dbt_commands(script, directory)
        if error:
            job.unknown(UnknownCategory.NOT_LITERAL, error, *at)
            return
        plain = self._as_written(written, text, directory)
        for n, invocation in enumerate(found):
            link = self._link(invocation, at, scope, unknown)
            notes, sure = [], True
            if place.from_env or (
                plain is not None
                and (
                    len(plain) != len(found)
                    or (plain[n].raw, plain[n].cwd) != (invocation.raw, invocation.cwd)
                )
            ):
                notes.append("read with what env: sets in the file")
                sure = False
            if shell in _WINDOWS_SHELLS:
                notes.append(f"a {shell} script, read as a POSIX shell's")
                sure = False
            if not sure:
                link["confidence"] = weakest(link["confidence"], "heuristic")
            link["notes"] = [*self._conditions(step), *notes, *link["notes"]]
            job.link(link)
        for category, reason in _not_read(script, about_dbt=not found):
            job.unknown(category, reason, *at)

    @staticmethod
    def _filled(text: str, env: Environment) -> str | None:
        """A script with what ``env:`` sets filled in; None when GitHub would refuse it."""
        if unclosed(text):
            return None
        filled = env.script(text)
        return None if unclosed(filled) else filled

    @staticmethod
    def _as_written(written: str, text: str, directory: str | None) -> list[DbtInvocation] | None:
        """The script's dbt commands with nothing filled in, to tell which ones ``env:`` changed;
        None when it changed nothing."""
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
        return "python" if _PYTHON.fullmatch(name) else name

    def _directory(self, value: Value | None, scope: Scope) -> _Place:
        """Where a step's script starts."""
        top = to_posix(posixpath.join(to_posix(self.space), scope.root))
        written = value.text if value is not None else None
        if not written:
            return _Place(posixpath.normpath(top))
        try:
            text = scope.env.expressions(written)
        except TooLong:
            text = written
        if "${{" in text:
            reason = f"GitHub Actions expression in working-directory: {text[:200]}"
            return _Place(None, (_category(UnknownCategory.JINJA, reason), reason))
        path = text if is_absolute(text) else posixpath.normpath(posixpath.join(top, text))
        return _Place(path, from_env=text != written)

    def _link(
        self,
        invocation: DbtInvocation,
        at: tuple[str, int],
        scope: Scope,
        directory: tuple[UnknownCategory, str] | None,
    ) -> dict[str, Any]:
        """What one dbt command runs. ``directory`` is why its step's directory is not known."""
        notes, confidence = [], "declared"
        for key, flag in (("target", "--target"), ("profiles_dir", "--profiles-dir")):
            # Neither decides which nodes run: they are the manifest's, whatever the target
            if invocation.unknown_fields.pop(key, None) is not None:
                notes.append(f"{flag} is known only when the workflow runs")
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
        )
        if command not in RESOURCE_TYPES_FOR_COMMAND and "dbt_command" not in (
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

    # A step that uses an action

    def _uses(self, job: Job, step: Value, uses: str, scope: Scope) -> None:
        if not uses.startswith("./"):
            if calls_dbt(uses, step.get("with")):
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
            inside = Scope(root=scope.root, env=scope.env, followed=1)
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

    def _action(self, folder: str | None) -> tuple[str | None, Document | None]:
        """The file of the action in a folder of the workspace, as GitHub looks for it."""
        for name in ACTION_FILES if folder is not None else ():
            file = posixpath.normpath(posixpath.join(folder, name))
            document = self.documents.read(file)
            if not document.missing:
                return file, document
        return None, None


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


def _dbt_commands(script: str, directory: str | None) -> tuple[list[DbtInvocation], str | None]:
    """A script's dbt commands. ``docker push acme/dbt`` is not one: the word is an image's name,
    and what follows it is no command of dbt's."""
    found, error = find_dbt_in_shell(script, directory, TEMPLATES)
    return [
        i
        for i in found
        if not i.remote or i.command in KNOWN_COMMANDS or "dbt_command" in i.unknown_fields
    ], error


def _not_read(
    script: str, about_dbt: bool = True, depth: int = 0
) -> list[tuple[UnknownCategory, str]]:
    """The commands of a script that run dbt, or may, in a way no dbt command could be read from:
    each with its category and why. ``about_dbt`` says the step names dbt, and no dbt command was
    read in it: a file it runs may then run dbt whatever its name, as in ``cd dbt && ./run.sh``.
    Beside a command that was read, only one that names dbt may."""
    found: list[tuple[UnknownCategory, str]] = []
    for words in commands_in_shell(script, TEMPLATES):
        first = posixpath.basename(words[0]).lower()
        line = " ".join(" ".join(words).split())
        shown = line[:120]
        names_dbt = DBT_NAME.search(line) is not None
        if first in DBT_EXECUTABLES:
            continue
        script_file = next((w for w in words[:3] if _SCRIPT.search(w)), None)
        if script_file is None and "/" in words[0] and DBT_NAME.search(first):
            script_file = words[0]  # ./bin/run-dbt
        if script_file and (words[0] == script_file or first in _POSIX_SHELLS | {"source", "."}):
            if names_dbt or about_dbt:
                found.append(
                    (
                        UnknownCategory.SHELL_SCRIPT,
                        f"the step runs a script; its contents are not analysed: {shown}",
                    )
                )
            continue
        if _PYTHON.fullmatch(first):
            module = words[2] if words[1:2] == ["-m"] and len(words) > 2 else None
            runs_a_file = about_dbt and any(w.endswith(".py") for w in words[1:])
            if module not in _SET_UP and (names_dbt or runs_a_file):
                reason = f"the step runs Python, whose code is not analysed: {shown}"
                found.append((UnknownCategory.PYTHON_DBT, reason))
            continue
        if not names_dbt:
            continue
        if first in _POSIX_SHELLS and len(words) >= 3 and words[1] in ("-c", "-lc", "-ec"):
            if depth < 3:
                found += _not_read(words[2], about_dbt, depth + 1)
            continue
        if words[0].startswith("$"):
            reason = f"the command is known only when the workflow runs: {shown}"
            found.append((_category(UnknownCategory.NOT_LITERAL, reason), reason))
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
