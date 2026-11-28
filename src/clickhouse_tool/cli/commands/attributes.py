"""The `facets` verb: the attribute keys of one log service and what values they take."""

from __future__ import annotations

import sys
from typing import Any

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.sources import build_rowset, closest_names
from clickhouse_tool.cli.header import (
    HEADER_OPT,
    RAW_TZ,
    SINCE_HELP,
    resolve_window,
    show_header,
    table_label,
)
from clickhouse_tool.core.logging import setup_logging
from clickhouse_tool.core.models import RowSet
from clickhouse_tool.formatters import get_formatter
from clickhouse_tool.formatters.cells import ELLIPSIS
from clickhouse_tool.query.attributes import (
    DEFAULT_SAMPLE,
    build_attribute_facets,
    build_service_names,
)

_DEFAULT_WINDOW = "1h"
_VALUE_WIDTH = 40
# Formats a program reads: the no-data message goes to stderr so stdout stays parseable.
_DATA_FORMATS = ("json", "ndjson")
_COLUMNS = ("scope", "key", "distinct", "rows", "top")


def _value(text: object) -> str:
    """One value on a single line, cut to 40 characters."""
    shown = " ".join(str(text).split())
    return shown if len(shown) <= _VALUE_WIDTH else shown[: _VALUE_WIDTH - 1] + ELLIPSIS


def facet_rows(rows: RowSet) -> RowSet:
    """Turn ``(scope, key, distinct, rows, [(count, value), ...])`` into display rows."""
    shown: list[tuple[Any, ...]] = []
    for scope, key, distinct, count, top in rows.rows:
        values = ", ".join(f"{_value(value)} ({n})" for n, value in top)
        shown.append((scope, key, distinct, count, values))
    return build_rowset(_COLUMNS, shown)


def facets(
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    service: str = typer.Option(
        ..., "--service", help="Log service name (required); * wildcard, comma list"
    ),
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help=f"Window, e.g. 15m, 6h (default: {_DEFAULT_WINDOW})"
    ),
    since: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    sample: int = typer.Option(
        DEFAULT_SAMPLE,
        "--sample",
        min=1,
        help=f"Rows read from the window (default: {DEFAULT_SAMPLE})",
    ),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """The attribute keys of a log service: distinct values, rows and the top values.

    Lists LogAttributes (scope log) and ResourceAttributes (scope resource) keys, most
    common first. Counts come from the first --sample rows of the window, not all of them.
    The top column shows the 5 most frequent values with their row counts.
    With no rows for the service, prints the closest service names.
    """
    setup_logging(verbose)
    window = resolve_window(time_range, since) or _DEFAULT_WINDOW
    resolved = wiring.load_profile(profile)
    table = wiring.resolve_logs_table(resolved)
    show_header(
        resolved,
        header,
        table=table_label(resolved, table),
        time_column="Timestamp",
        zone=RAW_TZ,
        window=f"-{window}..now",
    )
    format_name = output_format or resolved.default_format
    formatter = get_formatter(format_name)
    client = wiring.open_client(resolved)
    try:
        found = client.execute(build_attribute_facets(service, window, table, sample))
        if not found.rows:
            text = f"no data for service '{service}' in the last {window}"
            print(text, file=sys.stderr if format_name in _DATA_FORMATS else sys.stdout)
            names = [str(r[0]) for r in client.execute(build_service_names(window, table)).rows]
            close = closest_names(service, names)
            for line in formatter.format(build_rowset(("closest",), [(n,) for n in close])):
                print(line)
            return
        for line in formatter.format(facet_rows(found)):
            print(line)
    finally:
        client.close()
