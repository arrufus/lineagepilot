"""What a step's command of dbt-coves reads besides its words (LP-9mhm): its config file, from the
workspace, and the variables ``env:`` sets (``readers.common.dbt_coves``).

The config is ``.dbt_coves/config.yml`` (or ``.yaml``) in ``DATACOVES__DBT_HOME``, or where the
step runs when ``env:`` does not set it, or the file ``--config-path`` names. When where it is
cannot be told, as when ``DATACOVES__DBT_HOME`` holds an expression, and the workspace has one dbt
project, it is looked for beside that project, as Datacoves sets the variable to the project's
directory: the link is then ``heuristic``. A config that is not there is dbt-coves's defaults, as
it is to dbt-coves. dbt-coves fills in a value's ``{{ env_var() }}`` when it runs, so such a value
is not known.
"""

from __future__ import annotations

import os
import posixpath
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common import dbt_coves
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import is_absolute, resolve_inside, to_posix
from lineagepilot_core.readers.github_actions.documents import Documents
from lineagepilot_core.readers.github_actions.environment import Environment, TooLong

HOME = "DATACOVES__DBT_HOME"
# What pydantic, which dbt-coves checks its config with, takes as a bool
_TRUE = frozenset({"true", "1", "yes", "on", "t", "y"})
_FALSE = frozenset({"false", "0", "no", "off", "f", "n"})
# A config's values, not counting aliases twice: a few hundred
_MAX_VALUES = 20_000


class _Unknown(Exception):
    """Why a setting is not known."""

    def __init__(self, category: UnknownCategory, why: str) -> None:
        super().__init__(why)
        self.category, self.why = category, why


def settings(
    task: str,
    config_path: str | None,
    cwd: str | None,
    env: Environment,
    space: str,
    documents: Documents,
    only_project: str | None,
) -> dbt_coves.Settings:
    """What ``dbt-coves <task>`` reads besides its words, run in ``cwd`` (None: not known) in the
    workspace ``space``, where ``env:`` sets ``env``. ``only_project`` is the workspace's dbt
    project, relative to it, when it has one alone."""
    space = to_posix(space)
    notes: list[str] = []
    whys: list[tuple[UnknownCategory, str]] = []
    read: list[str] = []  # the variables whose values were read
    sure = True
    try:
        files = _config_files(config_path, cwd, env, space, read)
    except _Unknown as unknown:
        if config_path is not None or only_project is None:
            files = None
            whys.append((unknown.category, f"where its config is: {unknown.why}"))
        else:
            files = [
                posixpath.normpath(posixpath.join(only_project, f)) for f in dbt_coves.CONFIG_FILES
            ]
            notes.append(
                f"where {dbt_coves.PROGRAM} finds its config is not known ({unknown.why}): it is "
                f"read beside the only dbt project, {only_project}"
            )
            sure = False
    config: dict[str, Any] | None = None
    if files is not None:
        try:
            config, file = _config(files, documents)
            if file is not None:
                notes.append(f"{dbt_coves.PROGRAM}'s settings are read from {file}")
        except _Unknown as unknown:
            whys.append((unknown.category, unknown.why))
    found: dict[str, Any] = {}
    if task == "dbt":
        found["project_dir"] = _project_dir(_section(config, "dbt", whys), env, whys, read)
    else:
        blue_green = _section(config, "blue_green", whys)
        found["selector"] = _setting(blue_green, "dbt_selector", "", str, whys)
        found["defer"] = _setting(blue_green, "defer", False, bool, whys)
        found["full_refresh"] = _setting(blue_green, "full_refresh", False, bool, whys)
        try:
            found["manifest_found"] = _variable(env, dbt_coves.MANIFEST_FOUND, read) == "true"
        except _Unknown as unknown:
            found["manifest_found"] = None
            whys.append((unknown.category, unknown.why))
    return dbt_coves.Settings(
        **found,
        notes=tuple(notes),
        why=(whys[0][0], "; ".join(why for _, why in whys)) if whys else None,
        environment=tuple(dict.fromkeys(read)),
        sure=sure,
    )


def _config_files(
    config_path: str | None, cwd: str | None, env: Environment, space: str, read: list[str]
) -> list[str]:
    """The files, relative to the workspace, that dbt-coves takes its config from, the first that
    there is."""
    if config_path is not None:
        if "$" in config_path:
            raise _Unknown(UnknownCategory.NOT_LITERAL, f"--config-path is {config_path}")
        return [_inside(config_path, cwd, space)]
    home = _variable(env, HOME, read)
    return [_inside(posixpath.join(home or ".", f), cwd, space) for f in dbt_coves.CONFIG_FILES]


def _inside(path: str, cwd: str | None, space: str) -> str:
    """``path``, from ``cwd``, relative to the workspace."""
    if "$" in path or (cwd is not None and "$" in cwd):
        raise _Unknown(UnknownCategory.NOT_LITERAL, f"{path} names a variable, not read")
    if not is_absolute(path):
        if cwd is None:
            raise _Unknown(UnknownCategory.NOT_LITERAL, "the step's working directory is not known")
        path = posixpath.join(cwd, path)
    relative = posixpath.relpath(posixpath.normpath(path), space)
    if relative == ".." or relative.startswith("../"):
        raise _Unknown(UnknownCategory.NOT_LITERAL, f"{path} is outside the repository")
    return relative


def _variable(env: Environment, name: str, read: list[str]) -> str | None:
    """What ``env:`` sets ``name`` to; None when it does not set it. A name whose value is read
    is added to ``read``."""
    if not env.known(name):
        raise _Unknown(UnknownCategory.NOT_LITERAL, f"{name} is set by an earlier step")
    try:
        value = env.get(name)
    except TooLong:
        raise _Unknown(UnknownCategory.LIMIT, f"{name} is too long to read") from None
    if value is not None and "${{" in value:
        raise _Unknown(UnknownCategory.NOT_LITERAL, f"{name} is {value[:200]}")
    if value is not None:
        read.append(name)
    return value


def _config(files: list[str], documents: Documents) -> tuple[dict[str, Any], str | None]:
    """The config, as dbt-coves loads it, from the first of ``files`` that there is, and that
    file; ``{}`` and None when there is none."""
    for file in files:
        data = documents.code(file)
        if data is None:
            named = os.path.join(documents.space, *file.split("/"))
            # A link out is not looked at: on Windows a link to a share connects to it (12.3)
            if resolve_inside(named, documents.space) is None or os.path.lexists(named):
                raise _Unknown(UnknownCategory.NOT_FOLLOWED, f"{file} could not be read")
            continue
        try:
            loaded = safe_yaml.load(data, _MAX_VALUES)
        except (safe_yaml.YAMLTooLarge, safe_yaml.YAMLTooDeep) as error:
            raise _Unknown(UnknownCategory.LIMIT, f"{file}: {error}") from None
        except yaml.YAMLError as error:
            raise _Unknown(UnknownCategory.SYNTAX_ERROR, f"{file} is not YAML: {error}") from None
        if not isinstance(loaded, dict):
            raise _Unknown(UnknownCategory.SYNTAX_ERROR, f"{file} holds no settings")
        return loaded, file
    return {}, None


def _section(
    config: dict[str, Any] | None, name: str, whys: list[tuple[UnknownCategory, str]]
) -> dict[str, Any] | None:
    """A section of the config; None when it is not known."""
    if config is None:
        return None
    section = config.get(name)
    if section is None:
        return {}
    if not isinstance(section, dict):
        whys.append((UnknownCategory.SYNTAX_ERROR, f"its config's {name} holds no settings"))
        return None
    return section


def _setting(
    section: dict[str, Any] | None,
    key: str,
    default: Any,
    kind: type,
    whys: list[tuple[UnknownCategory, str]],
) -> Any:
    """A setting of a section, as dbt-coves takes it; None when it is not known."""
    if section is None:
        return None
    value = section.get(key, default)
    if value is None:
        return default
    if isinstance(value, str) and "{{" in value:
        whys.append(
            (
                UnknownCategory.NOT_LITERAL,
                f"its config's {key} is {value[:200]}, which {dbt_coves.PROGRAM} fills in when it "
                "runs",
            )
        )
        return None
    if kind is bool:
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in _TRUE or text in _FALSE:
            return text in _TRUE
    elif isinstance(value, str):
        return value
    whys.append((UnknownCategory.SYNTAX_ERROR, f"its config's {key} is {str(value)[:200]}"))
    return None


def _project_dir(
    section: dict[str, Any] | None,
    env: Environment,
    whys: list[tuple[UnknownCategory, str]],
    read: list[str],
) -> str | None:
    """Where ``dbt-coves dbt`` runs dbt with no ``--project-dir``: "" when nothing sets it."""
    written = _setting(section, "project_dir", "", str, whys)
    if written is None or written:
        return written
    for name in dbt_coves.PROJECT_VARIABLES:
        try:
            value = _variable(env, name, read)
        except _Unknown as unknown:
            whys.append((unknown.category, unknown.why))
            return None
        if value is not None:
            return value
    return ""
