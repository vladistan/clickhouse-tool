"""The `metrics` verb group: names, summary stats, raw values, and histograms."""

from __future__ import annotations

import shutil
import sys

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.facets import _humanize_last_seen
from clickhouse_tool.cli.header import (
    HEADER_OPT,
    RAW_TZ,
    SINCE_HELP,
    resolve_window,
    show_header,
    table_label,
)
from clickhouse_tool.cli.replay import check_reconnect_cap
from clickhouse_tool.cli.runner import run_latest_follow, run_metric_follow, run_statement
from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.client.resilient import RECONNECT_CAP_S
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.logging import setup_logging
from clickhouse_tool.formatters import Formatter, get_formatter
from clickhouse_tool.formatters.metricline import MetricLineFormatter
from clickhouse_tool.query.builder import (
    build_initial_cursor,
    build_latest_metric_cursor,
    build_metric_histogram,
    build_metric_latest,
    build_metric_names,
    build_metric_rate_coverage,
    build_metric_status,
    build_metric_values,
    build_metric_values_rate,
)
from clickhouse_tool.query.intents import MetricQuery, MetricSource, RateQuery, SeriesQuery
from clickhouse_tool.query.series import build_metric_rate, build_metric_series
from clickhouse_tool.query.timerange import default_bucket_size, default_time_precision

app = typer.Typer(
    help="Metric names, summary stats, raw values, latest per series, histograms, attribute "
    "values (series) and counter rates (gauge and sum tables)."
)


@app.callback(invoke_without_command=True)
def _default_to_names(ctx: typer.Context) -> None:
    """Bare `metrics` behaves as `metrics names` with every default."""
    if ctx.invoked_subcommand is None:
        _names_impl(
            profile=None,
            kind="all",
            time_range=None,
            limit=200,
            unbounded=False,
            output_format=None,
            verbose=False,
            header=None,
        )


_DEFAULT_MAX_PER_POLL = 200
_DEFAULT_LATEST_INTERVAL = 10.0
_DEFAULT_LATEST_WINDOW = "15m"
_DEFAULT_SERIES_WINDOW = "1h"
_DEFAULT_RATE_WINDOW = "15m"
_NAME_ARG = typer.Argument(..., help="Exact metric name, or a dotted stem matching every child")
_HOST_OPT = typer.Option(
    None, "--host", "-h", help="Filter by host name; a short name matches any domain"
)
_SERVICE_OPT = typer.Option(None, "--service", help="Filter by service name")
_TIME_RANGE_OPT = typer.Option(
    None, "-t", "--time-range", help="Time window, e.g. 15m, 2h, 1d (default: 2h)"
)
_SINCE_OPT = typer.Option(None, "--since", help=SINCE_HELP)
_DECIMALS_OPT = typer.Option(
    2, "--decimals", help="Decimal places for humanized numbers in table output"
)
_TS_DECIMALS_OPT = typer.Option(
    None,
    "--ts-decimals",
    help="Fractional-second digits for timestamps in table output "
    "(default: auto -- seconds under 3h, minutes for longer windows)",
)
_ALL_KIND_OPT = typer.Option("all", "--kind", help="Metric tables to read: gauge, sum or all")
_GAUGE_KIND_OPT = typer.Option(
    "gauge",
    "--kind",
    help="Metric tables to read: gauge, sum or all (default: gauge; raw sum counters "
    "are cumulative, so their stats mislead)",
)
_ATTRS_OPT = typer.Option(
    None,
    "--attrs/--no-attrs",
    help="Table: show the attributes column (default: on for a terminal, off when piped)",
)
_RATE_OPT = typer.Option(
    False,
    "--rate",
    help="Per-second rate of monotonic sum counters (unit becomes <unit>/s); gauges and "
    "other sums are skipped. A counter reset counts the new value from 0.",
)
_SPLIT_BY_OPT = typer.Option(
    None, "--split-by", help="Break results out by host, service, or host,service"
)


def _parse_split_by(split_by: str | None) -> tuple[str, ...]:
    return tuple(field.strip() for field in split_by.split(",")) if split_by else ()


def _resolve_ts_display(ts_decimals: int | None, window: str) -> tuple[int, str]:
    """An explicit ``--ts-decimals`` always implies second-level display."""
    if ts_decimals is not None:
        return ts_decimals, "s"
    return 0, default_time_precision(window)


def _header(
    resolved: ResolvedProfile,
    flag: bool | None,
    sources: tuple[MetricSource, ...],
    window: str,
    *,
    follow: bool = False,
) -> None:
    show_header(
        resolved,
        flag,
        table="+".join(table_label(resolved, source.table) for source in sources),
        time_column="TimeUnix",
        zone=RAW_TZ,
        window="now..follow" if follow else f"-{window}..now",
    )


def _query(name: str, host: str | None, service: str | None, window: str) -> MetricQuery:
    return MetricQuery(name=name, host=host, service=service, time_range=window)


def _names_impl(
    *,
    profile: str | None,
    kind: str,
    time_range: str | None,
    limit: int,
    unbounded: bool,
    output_format: str | None,
    verbose: bool,
    header: bool | None,
) -> None:
    setup_logging(verbose)
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    sources = wiring.resolve_metric_sources(resolved, client, kind)
    window = time_range if time_range is not None else resolved.default_window
    _header(resolved, header, sources, window)
    statement = build_metric_names(sources, window, limit, unbounded)
    formatter = get_formatter(output_format or resolved.default_format)
    run_statement(client, statement, formatter, row_transform=_humanize_last_seen)


@app.command("names")
def names(
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    kind: str = _ALL_KIND_OPT,
    time_range: str | None = _TIME_RANGE_OPT,
    since: str | None = _SINCE_OPT,
    limit: int = typer.Option(200, "-n", "--limit", help="Maximum number of metric names returned"),
    unbounded: bool = typer.Option(False, "--unbounded", help="Return every metric name, no cap"),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """List metrics with unit, kind, datapoint count, series count and last-seen time."""
    _names_impl(
        profile=profile,
        kind=kind,
        time_range=resolve_window(time_range, since),
        limit=limit,
        unbounded=unbounded,
        output_format=output_format,
        verbose=verbose,
        header=header,
    )


@app.command("status")
def status(
    name: str = _NAME_ARG,
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    kind: str = _GAUGE_KIND_OPT,
    host: str | None = _HOST_OPT,
    service: str | None = _SERVICE_OPT,
    time_range: str | None = _TIME_RANGE_OPT,
    since: str | None = _SINCE_OPT,
    split_by: str | None = _SPLIT_BY_OPT,
    decimals: int = _DECIMALS_OPT,
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Min/max/avg/stddev for a metric (or every metric under a dotted stem)."""
    setup_logging(verbose)
    time_range = resolve_window(time_range, since)
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    sources = wiring.resolve_metric_sources(resolved, client, kind)
    window = time_range if time_range is not None else resolved.default_window
    _header(resolved, header, sources, window)
    statement = build_metric_status(
        _query(name, host, service, window), sources, _parse_split_by(split_by)
    )
    formatter = get_formatter(output_format or resolved.default_format, decimals=decimals)
    run_statement(client, statement, formatter)


def _check_rate_coverage(
    client: ChClient, query: MetricQuery, sources: tuple[MetricSource, ...]
) -> None:
    """Note on stderr how many series have no rate; fail when none has one."""
    rated, skipped = client.execute(build_metric_rate_coverage(query, sources)).rows[0]
    if not rated:
        client.close()
        raise ConfigError(
            f"--rate: no monotonic sum series match (skipped {skipped} gauge or other series)"
        )
    if skipped:
        print(
            f"--rate: skipped {skipped} series without a rate (gauge or non-monotonic)",
            file=sys.stderr,
        )


def _line_formatter(
    resolved: ResolvedProfile,
    window: str,
    *,
    output_format: str | None,
    decimals: int,
    ts_decimals: int | None,
    follow: bool = False,
    rate: bool = False,
) -> Formatter:
    resolved_ts_decimals, ts_precision = _resolve_ts_display(ts_decimals, window)
    format_name = output_format or resolved.default_format
    if format_name != "table":
        return get_formatter(format_name)
    terminal = sys.stdout.isatty()
    return MetricLineFormatter(
        follow=follow,
        decimals=decimals,
        ts_decimals=resolved_ts_decimals,
        ts_precision=ts_precision,
        widths=resolved.layout.widths,
        terminal_width=shutil.get_terminal_size(fallback=(200, 24)).columns if terminal else None,
        rate=rate,
    )


def _show_attrs(resolved: ResolvedProfile, output_format: str | None, attrs: bool | None) -> bool:
    if (output_format or resolved.default_format) != "table":
        return True
    return sys.stdout.isatty() if attrs is None else attrs


@app.command("values")
def values(
    name: str | None = typer.Argument(
        None,
        help="Exact metric name, or a dotted stem matching every child "
        "(required unless --follow; with --follow, omit it to follow every metric)",
    ),
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    kind: str = _ALL_KIND_OPT,
    host: str | None = _HOST_OPT,
    service: str | None = _SERVICE_OPT,
    time_range: str | None = _TIME_RANGE_OPT,
    since: str | None = _SINCE_OPT,
    follow: bool = typer.Option(
        False,
        "--follow",
        help="Poll continuously for new datapoints, oldest first (Ctrl-C to stop). "
        "Without NAME it follows every metric and shows only the newest --max-per-poll rows per poll",
    ),
    max_per_poll: int | None = typer.Option(
        None,
        "--max-per-poll",
        min=1,
        help="With --follow and no NAME: rows shown per poll (default 200); "
        "a line counts the rows not shown",
    ),
    limit: int | None = typer.Option(None, "-n", "--limit", help="Maximum datapoints returned"),
    rate: bool = _RATE_OPT,
    attrs: bool | None = _ATTRS_OPT,
    decimals: int = _DECIMALS_OPT,
    ts_decimals: int | None = _TS_DECIMALS_OPT,
    reconnect_cap: float = typer.Option(
        RECONNECT_CAP_S,
        "--reconnect-cap",
        help="With --follow: seconds of connection failure to retry before giving up; "
        "0 fails at the first error",
    ),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Raw datapoints for a metric (or every metric under a dotted stem)."""
    setup_logging(verbose)
    time_range = resolve_window(time_range, since)
    if name is None and not follow:
        raise typer.BadParameter("NAME is required unless --follow is given") from None
    if max_per_poll is not None and (name is not None or not follow):
        raise typer.BadParameter("--max-per-poll applies only to --follow without NAME") from None
    if follow and limit is not None:
        raise typer.BadParameter("--follow does not support --limit") from None
    if follow and rate:
        raise typer.BadParameter("--follow does not support --rate") from None
    check_reconnect_cap(reconnect_cap)
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved, reconnect_cap=reconnect_cap if follow else None)
    sources = wiring.resolve_metric_sources(resolved, client, kind)
    window = time_range if time_range is not None else resolved.default_window
    _header(resolved, header, sources, window, follow=follow)
    query = _query(name or "", host, service, window)
    show_attrs = _show_attrs(resolved, output_format, attrs)
    formatter = _line_formatter(
        resolved,
        window,
        output_format=output_format,
        decimals=decimals,
        ts_decimals=ts_decimals,
        follow=follow,
        rate=rate,
    )
    if follow:
        latest = client.execute(build_latest_metric_cursor(query, sources))
        since = (
            latest.rows[0][0]
            if latest.rows
            else client.execute(build_initial_cursor(window)).rows[0][0]
        )
        run_metric_follow(
            client,
            query=query,
            sources=sources,
            formatter=formatter,
            since=since,
            attrs=show_attrs,
            max_per_poll=(max_per_poll or _DEFAULT_MAX_PER_POLL) if name is None else None,
        )
        return
    if rate:
        _check_rate_coverage(client, query, sources)
        statement = build_metric_values_rate(query, sources, limit=limit, attrs=show_attrs)
    else:
        statement = build_metric_values(query, sources, limit=limit, attrs=show_attrs)
    run_statement(client, statement, formatter)


@app.command("latest")
def latest(
    name: str | None = typer.Argument(
        None, help="Exact metric name, or a dotted stem matching every child (default: all)"
    ),
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    kind: str = _ALL_KIND_OPT,
    host: str | None = _HOST_OPT,
    service: str | None = _SERVICE_OPT,
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help="Time window, e.g. 15m, 2h (default: 15m)"
    ),
    since: str | None = _SINCE_OPT,
    limit: int = typer.Option(
        200,
        "-n",
        "--limit",
        help="Maximum series returned, ordered by metric, host, service, attrs",
    ),
    follow: bool = typer.Option(
        False,
        "--follow",
        help="Redraw the table every --interval seconds (Ctrl-C to stop)",
    ),
    interval: float | None = typer.Option(
        None, "--interval", help="Seconds between --follow redraws (default 10)"
    ),
    rate: bool = _RATE_OPT,
    attrs: bool | None = _ATTRS_OPT,
    decimals: int = _DECIMALS_OPT,
    ts_decimals: int | None = _TS_DECIMALS_OPT,
    reconnect_cap: float = typer.Option(
        RECONNECT_CAP_S,
        "--reconnect-cap",
        help="With --follow: seconds of connection failure to retry before giving up; "
        "0 fails at the first error",
    ),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Newest value (or rate) of each series in the window, one row per series."""
    setup_logging(verbose)
    time_range = resolve_window(time_range, since) or _DEFAULT_LATEST_WINDOW
    if interval is not None and not follow:
        raise typer.BadParameter("--interval applies only with --follow") from None
    if interval is not None and interval <= 0:
        raise ConfigError("--interval must be a positive number of seconds")
    check_reconnect_cap(reconnect_cap)
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved, reconnect_cap=reconnect_cap if follow else None)
    sources = wiring.resolve_metric_sources(resolved, client, kind)
    _header(resolved, header, sources, time_range)
    query = _query(name or "", host, service, time_range)
    formatter = _line_formatter(
        resolved,
        time_range,
        output_format=output_format,
        decimals=decimals,
        ts_decimals=ts_decimals,
        rate=rate,
    )
    if rate:
        _check_rate_coverage(client, query, sources)
    statement = build_metric_latest(
        query, sources, limit, attrs=_show_attrs(resolved, output_format, attrs), rate=rate
    )
    if follow:
        run_latest_follow(
            client,
            statement=statement,
            formatter=formatter,
            window=time_range,
            interval=interval or _DEFAULT_LATEST_INTERVAL,
            table=(output_format or resolved.default_format) == "table",
        )
        return
    run_statement(client, statement, formatter)


@app.command("histogram")
def histogram(
    name: str = _NAME_ARG,
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    kind: str = _GAUGE_KIND_OPT,
    host: str | None = _HOST_OPT,
    service: str | None = _SERVICE_OPT,
    time_range: str | None = _TIME_RANGE_OPT,
    since: str | None = _SINCE_OPT,
    bucket: str | None = typer.Option(
        None, "--bucket", help="Bucket width, e.g. 5m, 1h (default: sized to the time window)"
    ),
    split_by: str | None = _SPLIT_BY_OPT,
    decimals: int = _DECIMALS_OPT,
    ts_decimals: int | None = _TS_DECIMALS_OPT,
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Time-bucketed min/max/avg/count for a metric (or every metric under a dotted stem)."""
    setup_logging(verbose)
    time_range = resolve_window(time_range, since)
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    sources = wiring.resolve_metric_sources(resolved, client, kind)
    window = time_range if time_range is not None else resolved.default_window
    _header(resolved, header, sources, window)
    bucket_size = bucket if bucket is not None else default_bucket_size(window)
    statement = build_metric_histogram(
        _query(name, host, service, window), sources, bucket_size, _parse_split_by(split_by)
    )
    resolved_ts_decimals, ts_precision = _resolve_ts_display(ts_decimals, window)
    formatter = get_formatter(
        output_format or resolved.default_format,
        decimals=decimals,
        ts_decimals=resolved_ts_decimals,
        ts_precision=ts_precision,
    )
    run_statement(client, statement, formatter)


@app.command("series")
def series(
    name: str | None = typer.Argument(None, help="Exact metric name (or give --like)"),
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    like: str | None = typer.Option(None, "--like", help="Metric name pattern, % is a wildcard"),
    by: str | None = typer.Option(
        None,
        "--by",
        help="Attribute key (Attributes, then ResourceAttributes) or HostName, ServiceName, "
        "ScopeName: list its values with series count and last sample",
    ),
    keys: bool = typer.Option(
        False, "--keys", help="List the Attributes keys with distinct value and series counts"
    ),
    per_host: bool = typer.Option(
        False, "--per-host", help="With --by: one row per host and value"
    ),
    kind: str = _ALL_KIND_OPT,
    host: str | None = _HOST_OPT,
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help="Time window, e.g. 15m, 2h, 1d (default: 1h)"
    ),
    since: str | None = _SINCE_OPT,
    limit: int | None = typer.Option(
        None, "-n", "--limit", help="Maximum rows returned (default 100; --keys: top 30)"
    ),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Attribute values of one metric: how many series carry each and when each was last seen.

    A series is one metric, host, service and attribute set. The command skips samples
    that lack the attribute. Example: metrics series zfs.dataset.used --by dataset --per-host
    """
    setup_logging(verbose)
    window = resolve_window(time_range, since) or _DEFAULT_SERIES_WINDOW
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    sources = wiring.resolve_metric_sources(resolved, client, kind)
    _header(resolved, header, sources, window)
    query = SeriesQuery(name, like, by, keys, per_host, host, window, limit or 100)
    formatter = get_formatter(output_format or resolved.default_format)
    run_statement(client, build_metric_series(query, sources), formatter)


@app.command("rate")
def rate(
    name: str = typer.Argument(..., help="Exact name of a monotonic sum counter"),
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    per: str | None = typer.Option(
        None, "--per", help="Second counter: show delta(NAME) / delta(PER) instead of the rate"
    ),
    by: str = typer.Option(
        "attrs",
        "--by",
        help="Group by host, attrs (host and every attribute), or an attribute key such as "
        "device (host and that key; other attributes are summed)",
    ),
    host: str | None = _HOST_OPT,
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help="Time window, e.g. 5m, 1h (default: 15m)"
    ),
    since: str | None = _SINCE_OPT,
    limit: int = typer.Option(100, "-n", "--limit", help="Maximum groups returned"),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Delta and rate of a counter over the window, or the ratio of two counters' deltas.

    Each series steps sample to sample. A step down is a counter reset: the command drops that
    interval and its seconds. delta is the sum of kept steps; rate = delta / kept seconds, per
    second. With --per, ratio = delta(NAME) / delta(PER) over the same groups, blank when
    delta(PER) is 0. Example: metrics rate system.disk.operation_time --per
    system.disk.operations --by device (seconds per operation).
    """
    setup_logging(verbose)
    window = resolve_window(time_range, since) or _DEFAULT_RATE_WINDOW
    resolved = wiring.load_profile(profile)
    client = wiring.open_client(resolved)
    sources = wiring.resolve_metric_sources(resolved, client, "sum")
    _header(resolved, header, sources, window)
    query = RateQuery(name, per, host, window, by, limit)
    formatter = get_formatter(output_format or resolved.default_format)
    run_statement(client, build_metric_rate(query, sources), formatter)
