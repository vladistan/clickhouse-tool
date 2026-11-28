"""The `sources` and `seen` verbs: is a host, service or exporter still shipping."""

from __future__ import annotations

import difflib
import re
import sys
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Any

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.header import (
    HEADER_OPT,
    RAW_TZ,
    SINCE_HELP,
    resolve_window,
    show_header,
    table_label,
)
from clickhouse_tool.cli.runner import run_statement
from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.humanize import format_duration, format_relative_time
from clickhouse_tool.core.logging import setup_logging
from clickhouse_tool.core.models import ColumnMeta, RowSet
from clickhouse_tool.core.schema import INSERTED_AT, probe_columns
from clickhouse_tool.formatters import Formatter, get_formatter
from clickhouse_tool.query.health import (
    SOURCES_BY,
    SOURCES_SORT,
    build_host_names,
    build_seen_flows,
    build_seen_logs,
    build_seen_metric_meta,
    build_seen_metrics,
    build_seen_names,
    build_sources,
    build_sources_history,
)
from clickhouse_tool.query.intents import LogSource, MetricSource, SourcesQuery
from clickhouse_tool.query.timerange import window_seconds

_KINDS = ("logs", "metrics", "flows")
_DEFAULT_WINDOW = "1h"
_DEFAULT_SEEN_WINDOW = "24h"
_DEFAULT_STALE = "5m"
DEFAULT_LOOKBACK = "7d"
# The shortest age that counts as a gap for a source with a known interval.
_GAP_FLOOR_S = 60
_GAP_FACTOR = 3
_TOP_METRICS = 10
_CLOSEST = 5
_IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")
# logs InsertedAt, metrics TimeUnix, flows loaded_at
_TIME_COLUMN = "arrival"
# Formats a program reads: the no-data message goes to stderr so stdout stays parseable.
_DATA_FORMATS = ("json", "ndjson")
_WINDOWS_NOTE = "note: Windows hosts report under the OS hostname, not the DNS name."
Row = tuple[Any, ...]
_SEEN_COLUMNS = ("stream", "kind", "name", "rows", "first_seen", "last_seen", "age")


def build_rowset(names: Sequence[str], rows: Iterable[Row]) -> RowSet:
    """A RowSet with untyped columns, for results assembled in Python."""
    body = tuple(rows)
    columns = tuple(ColumnMeta(name=name, ch_type="") for name in names)
    return RowSet(columns=columns, rows=body, row_count=len(body))


def is_gap(age_s: float, interval_s: float | None, stale_s: float) -> bool:
    """A source is silent past 3x its own interval (at least 1m), or past ``stale_s`` when it has none."""
    if interval_s is None:
        return age_s > stale_s
    return age_s > max(_GAP_FACTOR * interval_s, _GAP_FLOOR_S)


def is_silent(age_s: float, median_gap_s: float | None, stale_s: float) -> bool:
    """Silent past ``stale_s`` and past 3x the source's median gap between arrival batches."""
    median = 0.0 if median_gap_s is None or median_gap_s != median_gap_s else median_gap_s
    return age_s > max(stale_s, _GAP_FACTOR * median)


def effective_lookback(lookback: str, window: str) -> str | None:
    """The history span to read: ``lookback`` when longer than ``window``, else ``window``; None for 0."""
    if window_seconds(lookback) == 0:
        return None
    return lookback if window_seconds(lookback) > window_seconds(window) else window


def _interval(first: datetime, last: datetime, active_s: int) -> float | None:
    """Mean seconds between the seconds that carried data; None when only one did."""
    if active_s < 2:
        return None
    return (last - first).total_seconds() / (active_s - 1)


def annotate_sources(
    rows: RowSet,
    window_s: int,
    stale_s: int,
    history: Sequence[Row] = (),
    *,
    sort: str = "age",
    limit: int | None = None,
) -> RowSet:
    """Turn the grouped counts into the shown columns: rate per minute, age text and gap flag.

    ``history`` rows are ``(kind, source, last_seen, age_s, median_gap_s)``: the cadence, and
    sources silent for the whole window (0 rows).
    """
    cadence = {(row[0], row[1] or ""): row for row in history}
    out: list[tuple[float, Row]] = []
    present: set[tuple[str, str]] = set()
    for kind, source, count, first, last, active_s, age_s in rows.rows:
        present.add((kind, source or ""))
        known = cadence.get((kind, source or ""))
        if known is not None and known[4] is not None:
            silent = is_silent(age_s, known[4], stale_s)
        else:
            silent = is_gap(age_s, _interval(first, last, active_s), stale_s)
        per_min = round(count / (window_s / 60), 2)
        shown = (kind, source or "-", count, first, last, per_min, format_duration(age_s))
        out.append((age_s, (*shown, "GAP" if silent else "")))
    for key, (kind, source, last, age_s, median) in cadence.items():
        if key not in present and is_silent(age_s, median, stale_s):
            out.append(
                (age_s, (kind, source or "-", 0, None, last, 0.0, format_duration(age_s), "GAP"))
            )
    if len(out) > len(present):
        out.sort(key=lambda item: _sort_key(sort, item))
    names = ("kind", "source", "rows", "first_seen", "last_seen", "per_min", "age", "gap")
    return build_rowset(names, [row for _, row in out[:limit]])


def _sort_key(sort: str, item: tuple[float, Row]) -> tuple[Any, ...]:
    age_s, row = item
    if sort == "rows":
        return (-row[2], row[0], row[1])
    if sort == "name":
        return (row[1], row[0])
    return (-age_s, row[0], row[1])


def _log_source(client: ChClient, resolved: ResolvedProfile) -> LogSource | None:
    table = wiring.resolve_logs_table(resolved)
    columns = probe_columns(client, table)
    if not columns:
        return None
    return LogSource(table, "HostName" in columns, INSERTED_AT in columns)


def _flow_table(client: ChClient, resolved: ResolvedProfile) -> str | None:
    table = wiring.resolve_flow_table(resolved)
    return table if probe_columns(client, table) else None


def _kinds(kind: str) -> tuple[str, ...]:
    if kind == "all":
        return _KINDS
    if kind not in _KINDS:
        raise ConfigError(f"unknown --kind '{kind}'; accepted: {', '.join((*_KINDS, 'all'))}")
    return (kind,)


def sources(
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    by: str = typer.Option(
        "host",
        "--by",
        help=f"Group by {', '.join(SOURCES_BY)} (default: host; logs group by host and service, "
        "flows by exporter)",
    ),
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help=f"Window, e.g. 15m, 6h (default: {_DEFAULT_WINDOW})"
    ),
    since: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    kind: str = typer.Option("all", "--kind", help="Stores to read: logs, metrics, flows or all"),
    contains: str | None = typer.Option(
        None, "--filter", help="Keep sources whose name contains this text, any case"
    ),
    limit: int = typer.Option(50, "-n", "--limit", help="Maximum sources returned"),
    sort: str = typer.Option(
        "age", "--sort", help=f"Order by {', '.join(SOURCES_SORT)} (age: oldest last_seen first)"
    ),
    stale: str = typer.Option(
        _DEFAULT_STALE,
        "--stale",
        help="Gap limit: an exporter is flagged GAP when its age exceeds the larger of this and "
        "3x its median gap between arrival batches over --lookback; others use their interval",
    ),
    lookback: str = typer.Option(
        DEFAULT_LOOKBACK,
        "--lookback",
        help="History to read for each source's cadence and for sources silent in the whole "
        "window, which are listed with 0 rows; 0d turns it off",
    ),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """One row per source in the window: rows, first and last seen, rate, age and a gap flag.

    Reads logs, metrics and flows in one query. Last seen is the arrival time where the store
    has one (logs InsertedAt, flows loaded_at), so a moved stream still shows as active.
    Flow exporters get a median gap between distinct arrival seconds from --lookback: GAP means
    age above max(--stale, 3 x that median), so hourly batches are not flagged after minutes.
    Logs and metrics keep their in-window interval. Sources seen in the lookback but not in the
    window show with 0 rows.
    """
    setup_logging(verbose)
    window = resolve_window(time_range, since) or _DEFAULT_WINDOW
    stale_s = window_seconds(stale)
    kinds = _kinds(kind)
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    logs = _log_source(client, resolved) if "logs" in kinds else None
    metrics = wiring.resolve_metric_sources(resolved, client, "all") if "metrics" in kinds else ()
    flow_table = _flow_table(client, resolved) if "flows" in kinds else None
    query = SourcesQuery(window, by, kinds, contains, limit, sort)
    statement = build_sources(query, logs, metrics, flow_table)
    tables = [
        t for t in (logs.table if logs else None, *(m.table for m in metrics), flow_table) if t
    ]
    show_header(
        resolved,
        header,
        table="+".join(table_label(resolved, name) for name in tables),
        time_column=_TIME_COLUMN,
        zone=RAW_TZ,
        window=f"-{window}..now",
    )
    formatter = get_formatter(output_format or resolved.default_format)
    window_s = window_seconds(window)
    span = effective_lookback(lookback, window)
    history = (
        tuple(
            row
            for statement in build_sources_history(query, logs, metrics, flow_table, span)
            for row in client.execute(statement).rows
        )
        if span
        else ()
    )
    run_statement(
        client,
        statement,
        formatter,
        row_transform=lambda rows: annotate_sources(
            rows, window_s, stale_s, history, sort=sort, limit=limit
        ),
    )


_Tally = tuple[int, datetime, datetime]


def _addresses(*texts: object) -> tuple[str, ...]:
    """The distinct IPv4 addresses found in the given texts, in order."""
    found: dict[str, None] = {}
    for text in texts:
        for match in _IPV4.findall(str(text)):
            found.setdefault(match)
    return tuple(found)


def _merge(items: Iterable[tuple[str, int, datetime, datetime]]) -> dict[str, _Tally]:
    """Rows summed, first seen earliest and last seen latest, per key."""
    merged: dict[str, _Tally] = {}
    for key, count, first, last in items:
        if key in merged:
            have, earliest, latest = merged[key]
            merged[key] = (have + count, min(earliest, first), max(latest, last))
        else:
            merged[key] = (count, first, last)
    return merged


def _row(stream: str, kind: str, name: str, tally: _Tally) -> Row:
    count, first, last = tally
    return (stream, kind, name or "-", count, first, last, format_relative_time(last))


def _group_rows(stream: str, label: str, rows: Sequence[Row]) -> list[Row]:
    """Host total, then service and collector version, from ``(service, version, rows, first, last)``."""
    out: list[Row] = []
    total = _merge(("", r[2], r[3], r[4]) for r in rows)
    if "" in total:
        out.append(_row(stream, "host", label, total[""]))
    for kind, at in (("service", 0), ("collector", 1)):
        grouped = _merge((str(r[at]), r[2], r[3], r[4]) for r in rows)
        out.extend(_row(stream, kind, name, tally) for name, tally in sorted(grouped.items()))
    return out


def seen_rows(
    names: Sequence[str],
    logs: Sequence[Row],
    metric_meta: Sequence[Row],
    metric_names: Sequence[Row],
    flows: Sequence[Row],
) -> list[Row]:
    """The `seen` table: matched names, then logs, metrics and flows facts for them."""
    label = ", ".join(names)
    out: list[Row] = [("match", "host", name, None, None, None, None) for name in names]
    out += _group_rows("logs", label, logs)
    out += _group_rows("metrics", label, metric_meta)
    if metric_names:
        out.append(("metrics", "distinct_metrics", "-", len(metric_names), None, None, None))
    for name, count, first, last in metric_names[:_TOP_METRICS]:
        out.append(_row("metrics", "metric", str(name), (int(str(count)), first, last)))
    for exporter, count, first, last in flows:
        out.append(_row("flows", "exporter", str(exporter), (int(str(count)), first, last)))
    return out


def closest_names(term: str, names: Iterable[str], count: int = _CLOSEST) -> list[str]:
    """The ``count`` names most like ``term``, comparing the whole name and its first label."""
    wanted = term.lower()

    def score(name: str) -> float:
        lowered = name.lower()
        return max(
            difflib.SequenceMatcher(None, wanted, lowered).ratio(),
            difflib.SequenceMatcher(None, wanted, lowered.split(".")[0]).ratio(),
        )

    return sorted(set(names), key=lambda name: (-score(name), name))[:count]


def _no_data(
    client: ChClient,
    host: str,
    window: str,
    logs: LogSource,
    metric: MetricSource | None,
    formatter: Formatter,
    output_format: str,
) -> None:
    """Say nothing matched, with the closest host names in the window."""
    text = f"no data for '{host}' in the last {window}\n{_WINDOWS_NOTE}"
    print(text, file=sys.stderr if output_format in _DATA_FORMATS else sys.stdout)
    names = [str(row[0]) for row in client.execute(build_host_names(window, logs, metric)).rows]
    close = closest_names(host, names)
    for line in formatter.format(build_rowset(("closest",), [(name,) for name in close])):
        print(line)


def seen(
    host: str = typer.Argument(
        ...,
        help="Host name, display name, instance id or EC2 Name tag, any case; a short "
        "name matches its dotted form",
    ),
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help=f"Window, e.g. 6h, 7d (default: {_DEFAULT_SEEN_WINDOW})"
    ),
    since: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Is this host reporting: first and last sample in logs and metrics, top metrics, services.

    Also lists the collector versions, and flows when the host address is a flow exporter.
    With no match, prints the five closest host names.
    """
    setup_logging(verbose)
    window = resolve_window(time_range, since) or _DEFAULT_SEEN_WINDOW
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    try:
        logs = _log_source(client, resolved)
        if logs is None:
            raise ConfigError("this profile has no logs table")
        metrics = wiring.resolve_metric_sources(resolved, client, "all")
        metric = metrics[0] if metrics else None
        flow_table = _flow_table(client, resolved)
        tables = [logs.table, *(m.table for m in metrics), *([flow_table] if flow_table else [])]
        show_header(
            resolved,
            header,
            table="+".join(table_label(resolved, name) for name in tables),
            time_column="event",
            zone=RAW_TZ,
            window=f"-{window}..now",
        )
        format_name = output_format or resolved.default_format
        formatter = get_formatter(format_name)
        found = client.execute(build_seen_names(host, window, logs, metric)).rows
        if not found:
            _no_data(client, host, window, logs, metric, formatter, format_name)
            return
        names = tuple(str(row[0]) for row in found)
        log_rows = client.execute(build_seen_logs(names, window, logs)).rows
        meta_rows: tuple[Row, ...] = ()
        metric_rows: tuple[Row, ...] = ()
        if metrics:
            meta_rows = client.execute(build_seen_metric_meta(names, window, metrics)).rows
            metric_rows = client.execute(build_seen_metrics(names, window, metrics)).rows
        addresses = _addresses(host, *(row[1] for row in found))
        flow_rows: tuple[Row, ...] = ()
        if flow_table is not None and addresses:
            flow_rows = client.execute(build_seen_flows(addresses, window, flow_table)).rows
        table = build_rowset(
            _SEEN_COLUMNS, seen_rows(names, log_rows, meta_rows, metric_rows, flow_rows)
        )
        for line in formatter.format(table):
            print(line)
    finally:
        client.close()
