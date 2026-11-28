"""The `gaps` verb: silent periods of a metric series or of a host's logs."""

from __future__ import annotations

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.sources import build_rowset
from clickhouse_tool.cli.header import (
    HEADER_OPT,
    RAW_TZ,
    SINCE_HELP,
    resolve_window,
    show_header,
    table_label,
)
from clickhouse_tool.cli.runner import run_statement
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.humanize import format_duration
from clickhouse_tool.core.logging import setup_logging
from clickhouse_tool.core.models import RowSet
from clickhouse_tool.core.schema import INSERTED_AT, probe_columns
from clickhouse_tool.formatters import get_formatter
from clickhouse_tool.query.health import GAPS_SORT, build_gaps
from clickhouse_tool.query.intents import GapQuery, LogSource, MetricSource

_KINDS = ("gauge", "sum", "all", "logs")
_DEFAULT_WINDOW = "24h"
_COLUMNS = ("host", "service", "metric", "start", "end", "duration", "flag")


def annotate_gaps(rows: RowSet) -> RowSet:
    """Replace the gap length in seconds (last column) with its text, and drop the raw number."""
    out = [(*row[:5], format_duration(row[6]), row[5]) for row in rows.rows]
    return build_rowset(_COLUMNS, out)


def gaps(
    metric: str | None = typer.Option(
        None,
        "--metric",
        help="Metric name, or a dotted stem for every child (not with --kind logs)",
    ),
    host: str | None = typer.Option(None, "--host", "-h", help="Only this host name"),
    min_gap: str = typer.Option("5m", "--min", help="Shortest silence to list, e.g. 90s, 5m"),
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    kind: str = typer.Option(
        "all", "--kind", help="Gauge, sum or all metric tables, or logs for log silence"
    ),
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help=f"Window, e.g. 6h, 7d (default: {_DEFAULT_WINDOW})"
    ),
    since: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    limit: int = typer.Option(50, "-n", "--limit", help="Maximum gaps returned"),
    sort: str = typer.Option(
        "length", "--sort", help=f"Order by {', '.join(GAPS_SORT)} (length: longest first)"
    ),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """List silent periods per series: start, end and length, with the window edges.

    A gap is a stretch with no sample of at least --min. Flag `ongoing` marks a series silent
    until now; `window start` marks one silent from the start of the window.
    """
    setup_logging(verbose)
    if kind not in _KINDS:
        raise ConfigError(f"unknown --kind '{kind}'; accepted: {', '.join(_KINDS)}")
    window = resolve_window(time_range, since) or _DEFAULT_WINDOW
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    logs: LogSource | None = None
    metrics: tuple[MetricSource, ...] = ()
    if kind == "logs":
        table = wiring.resolve_logs_table(resolved)
        columns = probe_columns(client, table)
        logs = LogSource(table, "HostName" in columns, INSERTED_AT in columns)
        tables = [table]
    else:
        metrics = wiring.resolve_metric_sources(resolved, client, kind)
        tables = [source.table for source in metrics]
    query = GapQuery(metric, host, window, min_gap, kind == "logs", limit, sort)
    statement = build_gaps(query, logs, metrics)
    show_header(
        resolved,
        header,
        table="+".join(table_label(resolved, name) for name in tables),
        time_column="Timestamp" if kind == "logs" else "TimeUnix",
        zone=RAW_TZ,
        window=f"-{window}..now",
    )
    formatter = get_formatter(output_format or resolved.default_format)
    run_statement(client, statement, formatter, row_transform=annotate_gaps)
