"""The dim source line on stderr, and the shared ``--header`` and ``--since`` options."""

from __future__ import annotations

import os
import sys

import typer

from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.formatters.cells import dim

HEADER_OPT = typer.Option(
    None,
    "--header/--no-header",
    help="Print a source line on stderr: profile, store, table, time column and window "
    "(default: on for a terminal)",
)
SINCE_HELP = "Same as -t/--time-range"
MAX_CELLS = 159
RAW_TZ = "UTC"


def resolve_window(time_range: str | None, since: str | None) -> str | None:
    """The one window the user gave through ``-t`` or ``--since``; both is a usage error."""
    if time_range is not None and since is not None:
        raise typer.BadParameter("give -t/--time-range or --since, not both")
    return since if since is not None else time_range


def zone_label(tz: str, *, utc: bool, configured: str) -> str:
    """The display zone as shown in the header: ``UTC``, ``local <zone>`` or the zone name."""
    if tz == "UTC":
        return "UTC"
    return f"local {tz}" if configured == "local" and not utc else tz


def table_label(profile: ResolvedProfile, qualified: str) -> str:
    """A qualified table name without the store's own database prefix."""
    prefix = f"{profile.database}."
    return qualified.removeprefix(prefix)


def _profile_label(profile: ResolvedProfile) -> str:
    name = profile.active_profile or "default"
    if profile.store_label:
        return f"{name} ({profile.store_label})"
    return name


def header_line(
    profile: ResolvedProfile,
    *,
    table: str | None = None,
    time_column: str | None = None,
    zone: str | None = None,
    window: str | None = None,
) -> str:
    """One line naming profile, store, table, time column with zone, and window."""
    parts = [
        f"profile={_profile_label(profile)}",
        f"store={profile.host}/{profile.database}",
    ]
    if table:
        parts.append(f"table={table}")
    if time_column:
        parts.append(f"time={time_column} ({zone})" if zone else f"time={time_column}")
    if window:
        parts.append(f"window={window}")
    line = "  ".join(parts)
    return line if len(line) <= MAX_CELLS else line[: MAX_CELLS - 1] + "…"


def show_header(
    profile: ResolvedProfile,
    flag: bool | None,
    *,
    table: str | None = None,
    time_column: str | None = None,
    zone: str | None = None,
    window: str | None = None,
) -> None:
    """Print the header line to stderr when ``flag`` is on, or unset with stdout on a terminal."""
    if flag is False or (flag is None and not sys.stdout.isatty()):
        return
    line = header_line(profile, table=table, time_column=time_column, zone=zone, window=window)
    styled = sys.stderr.isatty() and not os.environ.get("NO_COLOR")
    print(dim(line, bool(styled)), file=sys.stderr, flush=True)
