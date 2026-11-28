"""Lookup tables read from a bundled example file and the user's file of the same name.

The user file lives in ``<config dir>/tables/`` (``CLICKHOUSE_TOOL_TABLES_DIR`` overrides it).
Its keys add to or replace the bundled keys, per section.
"""

from __future__ import annotations

import os
import sys
import tomllib
import unicodedata
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Any

from clickhouse_tool.core import config
from clickhouse_tool.core.errors import ConfigError

TABLES_ENV = "CLICKHOUSE_TOOL_TABLES_DIR"
DATA_PACKAGE = "clickhouse_tool.formatters"
IP_FILE, VP_FILE, PORT_FILE, ACCOUNT_FILE = (
    "ip_aliases.toml",
    "vantage_points.toml",
    "port_emoji.toml",
    "account_names.toml",
)
TABLE_FILES = (IP_FILE, VP_FILE, PORT_FILE, ACCOUNT_FILE)
NAMES_SECTION = "names"
# Sections whose values are emoji; None is the top level of the file.
_EMOJI_SECTIONS: dict[str, tuple[str | None, ...]] = {
    IP_FILE: ("hosts", "cidrs", "networks", "prefixes"),
    VP_FILE: (None,),
    PORT_FILE: (None,),
    ACCOUNT_FILE: (),
}
_NAMED_FILES = (VP_FILE, IP_FILE, PORT_FILE)
_VARIATION_SELECTOR = "️"


def tables_dir() -> Path:
    """The directory of the user's table files."""
    override = os.environ.get(TABLES_ENV)
    return Path(override) if override else config.USER_CONFIG_PATH.parent / "tables"


def read_bundled(filename: str, what: str, *, warn: bool = True) -> dict[str, Any]:
    """The packaged file; empty, with one warning unless ``warn`` is off, if unreadable."""
    try:
        text = resources.files(DATA_PACKAGE).joinpath(filename).read_text(encoding="utf-8")
        return tomllib.loads(text)
    except (OSError, tomllib.TOMLDecodeError) as error:
        if warn:
            print(f"warning: {what} not loaded: {error}", file=sys.stderr)
        return {}


def read_user(filename: str) -> dict[str, Any] | None:
    """The user's file, ``None`` if absent; a ``ConfigError`` naming the file if malformed."""
    path = tables_dir() / filename
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except (OSError, UnicodeDecodeError) as error:
        raise ConfigError(f"{path}: cannot read table file: {error}") from error
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(f"{path}: invalid TOML: {error}") from error
    _check_user_file(path, filename, data)
    return data


def _emoji_problem(value: object) -> str | None:
    if not isinstance(value, str):
        return "must be a string"
    base = value.rstrip("0123456789")  # an emoji may carry a trailing number
    if not base:
        return "has no emoji"
    if _VARIATION_SELECTOR in base:
        return "has a variation selector"
    if len(base) > 2 or any(unicodedata.east_asian_width(char) != "W" for char in base):
        return "must be one or two emoji, each one code point and 2 cells wide"
    return None


def _check_user_file(path: Path, filename: str, data: dict[str, Any]) -> None:
    for section in _EMOJI_SECTIONS.get(filename, ()):
        table = data if section is None else data.get(section)
        if not isinstance(table, dict):
            continue
        for key, value in table.items():
            if isinstance(value, dict):
                continue
            if (problem := _emoji_problem(value)) is not None:
                where = key if section is None else f"[{section}] {key}"
                raise ConfigError(f"{path}: {where}: value {problem}")
    names = data.get(NAMES_SECTION)
    if isinstance(names, dict):
        for key, name in names.items():
            problem = _emoji_problem(key) or (
                None if isinstance(name, str) else "name must be a string"
            )
            if problem is not None:
                raise ConfigError(f"{path}: [{NAMES_SECTION}] {key}: {problem}")


def _check_names_across_files() -> None:
    """One name per emoji over the user's files."""
    seen: dict[str, tuple[str, str]] = {}
    for filename in _NAMED_FILES:
        names = (read_user(filename) or {}).get(NAMES_SECTION)
        if not isinstance(names, dict):
            continue
        for emoji, name in names.items():
            first_file, first_name = seen.setdefault(emoji, (filename, name))
            if first_name != name:
                raise ConfigError(
                    f"{tables_dir() / filename}: [{NAMES_SECTION}] {emoji}: named {name!r} "
                    f"but {first_file} names it {first_name!r}"
                )


def merge(bundled: dict[str, Any], user: dict[str, Any] | None) -> dict[str, Any]:
    """The bundled tables with the user's keys added or replaced, per section."""
    merged = dict(bundled)
    for key, value in (user or {}).items():
        base = merged.get(key)
        merged[key] = (
            {**base, **value} if isinstance(base, dict) and isinstance(value, dict) else value
        )
    return merged


def read_merged(filename: str, what: str, *, warn: bool = True) -> dict[str, Any]:
    """The bundled file overlaid with the user's file of the same name."""
    if filename in _NAMED_FILES:
        _check_names_across_files()
    return merge(read_bundled(filename, what, warn=warn), read_user(filename))


@dataclass(frozen=True)
class TableSource:
    """One table file as found on disk: its path and entry count, or ``None`` if absent."""

    filename: str
    bundled_path: str
    bundled_entries: int
    user_path: Path
    user_entries: int | None


def _entries(data: dict[str, Any]) -> int:
    return sum(
        len(value) if isinstance(value, dict) else 1
        for key, value in data.items()
        if key != NAMES_SECTION
    )


def sources() -> list[TableSource]:
    """Where each table file was read from; raises ``ConfigError`` for a bad user file."""
    found = []
    for filename in TABLE_FILES:
        user = read_user(filename)
        found.append(
            TableSource(
                filename,
                str(resources.files(DATA_PACKAGE).joinpath(filename)),
                _entries(read_bundled(filename, filename, warn=False)),
                tables_dir() / filename,
                None if user is None else _entries(user),
            )
        )
    return found
