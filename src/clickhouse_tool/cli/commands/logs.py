"""The baseline verb for querying raw log rows. The only verb that may stream."""

from __future__ import annotations

import shutil
import sys

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.header import (
    HEADER_OPT,
    RAW_TZ,
    SINCE_HELP,
    resolve_window,
    show_header,
    table_label,
    zone_label,
)
from clickhouse_tool.cli.player import (
    DEFAULT_BUFFER_S,
    DEFAULT_SLICE_S,
    run_replay,
)
from clickhouse_tool.cli.replay import (
    DEFAULT_BUFFER_ROWS,
    LogsReplay,
    ReplayClock,
    Slowdown,
    announce_replay,
    check_buffer,
    check_buffer_rows,
    check_fetch_slice,
    check_max_lag,
    check_reconnect_cap,
    parse_slowdown,
)
from clickhouse_tool.cli.runner import run_follow, run_statement
from clickhouse_tool.core.client.resilient import RECONNECT_CAP_S
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.logging import setup_logging
from clickhouse_tool.core.models import RowSet
from clickhouse_tool.core.schema import INSERTED_AT, NAMESPACE, probe_columns
from clickhouse_tool.core.timezone import resolve_display_timezone
from clickhouse_tool.formatters import Formatter, get_formatter
from clickhouse_tool.formatters.logline import LayoutOptions, LogLineFormatter
from clickhouse_tool.query.builder import (
    build_arrival_start_cursor,
    build_count,
    build_flow_clock,
    build_initial_cursor,
    build_latest_cursor,
    build_logs,
)
from clickhouse_tool.query.columns import apply_lag_column, layout_hidden_columns
from clickhouse_tool.query.intents import CountIntent, Filters, LogsIntent
from clickhouse_tool.query.timerange import parse_time_range, window_seconds

_DEFAULT_DELAY = "4h"
_DEFAULT_INTERVAL = 10.0
# Slow motion needs recorded rows, so --slowdown alone starts this far back.
DEFAULT_SLOWDOWN_BACK = "5m"


def logs(
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    host: str | None = typer.Option(
        None, "--host", "-h", help="Filter by host name; a short name matches any domain"
    ),
    service: list[str] | None = typer.Option(
        None, "--service", help="Filter by service name; repeatable, comma list, * wildcard"
    ),
    source: list[str] | None = typer.Option(
        None,
        "--source",
        help="Filter by the source column (namespace, docker container, Windows channel, "
        "log source); repeatable, comma list, * wildcard",
    ),
    namespace: list[str] | None = typer.Option(
        None, "--namespace", help="Filter by namespace; repeatable, comma list, * wildcard"
    ),
    container: str | None = typer.Option(None, "--container", help="Filter by container name"),
    level: str | None = typer.Option(
        None, "--level", "--severity", "-l", help="Minimum severity: trace..fatal or 1-24"
    ),
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help="Time window, e.g. 15m, 2h, 1d (default: 2h)"
    ),
    since_window: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    search: str | None = typer.Option(None, "--search", "-s", help="Full-text search term"),
    sort: str | None = typer.Option(None, "--sort", help="Sort order, e.g. @timestamp:desc"),
    full: bool = typer.Option(False, "--full", help="Select every column, nested output"),
    raw: bool = typer.Option(False, "--raw", help="Alias for --full"),
    count: bool = typer.Option(False, "--count", help="Return a row count instead of rows"),
    follow: bool = typer.Option(
        False, "--follow", help="Poll continuously for new rows as they arrive (Ctrl-C to stop)"
    ),
    by_event_time: bool = typer.Option(
        False,
        "--by-event-time",
        help="With --follow or --replay: order by event time instead of arrival",
    ),
    replay: bool = typer.Option(
        False,
        "--replay",
        help="Replay the stream --delay behind real time (implies --follow)",
    ),
    delay: str | None = typer.Option(
        None,
        "--delay",
        help="With --replay or --slowdown: how far back to start, e.g. 30m, 4h; "
        f"-t does the same (default: {_DEFAULT_DELAY}, with --slowdown alone {DEFAULT_SLOWDOWN_BACK}; "
        "with --replay the profile key log_delay overrides it)",
    ),
    slowdown: str | None = typer.Option(
        None,
        "--slowdown",
        help="N or 1/N (N >= 1) plays at 1/N speed and falls behind real time; aR (R > 0, e.g. a5) "
        "prints rows in order, at most R a second, --delay or more behind real time; alone it implies --replay; "
        "with --replay the profile key log_slowdown sets the default",
    ),
    utc: bool = typer.Option(False, "--utc", help="Show timestamps in UTC instead of local time"),
    interval: float | None = typer.Option(
        None,
        "--interval",
        help="Seconds between --follow polls; with --replay the fetch window, 5 or more "
        f"(default {_DEFAULT_INTERVAL:g}; with --replay the profile key log_interval overrides it)",
    ),
    fetch_slice: int | None = typer.Option(
        None,
        "--fetch-slice",
        help="With --replay: longest span of one fetch in seconds, 1 or more, never above --interval "
        f"(default {DEFAULT_SLICE_S}; profile key log_fetch_slice)",
    ),
    buffer: float | None = typer.Option(
        None,
        "--buffer",
        help="With --replay: seconds fetched ahead of the display, 5 or more; with --slowdown aR "
        "ahead of now minus --delay, up to a quarter of --buffer-rows "
        f"(default {DEFAULT_BUFFER_S:g}; profile key log_buffer)",
    ),
    buffer_rows: int | None = typer.Option(
        None,
        "--buffer-rows",
        help=f"With --slowdown aR: buffer capacity in rows, 100 or more (default {DEFAULT_BUFFER_ROWS}; "
        "profile key log_buffer_rows). At 75% the oldest half drops",
    ),
    max_lag: float | None = typer.Option(
        None,
        "--max-lag",
        help="With --replay: lag in seconds behind now minus --delay; off by default, 0 is off "
        "(profile key log_max_lag). aR drops the oldest half of the buffer; "
        "other speeds jump to current data",
    ),
    reconnect_cap: float = typer.Option(
        RECONNECT_CAP_S,
        "--reconnect-cap",
        help="With --follow or --replay: seconds of connection failure to retry before giving up; "
        "0 fails at the first error",
    ),
    wrap: bool = typer.Option(False, "--wrap", help="Table on a terminal: wrap long messages"),
    no_glyphs: bool = typer.Option(
        False, "--no-glyphs", help="Table on a terminal: words, not glyphs"
    ),
    full_timestamps: bool = typer.Option(
        False, "--full-timestamps", help="Table on a terminal: always show the date"
    ),
    include_future: bool = typer.Option(
        False, "--include-future", help="Also show rows stamped later than now()"
    ),
    limit: int | None = typer.Option(None, "-n", "--limit", help="Maximum rows returned"),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Query raw log rows."""
    setup_logging(verbose)
    time_range = resolve_window(time_range, since_window)
    replaying = replay or slowdown is not None
    factor = parse_slowdown(slowdown) if slowdown is not None else Slowdown()
    if delay is not None and not replaying:
        raise ConfigError("--delay needs --replay or --slowdown")
    if replaying and limit is not None:
        raise ConfigError("--replay and --slowdown do not support -n")
    if replaying and delay is not None and time_range is not None:
        raise ConfigError("-t and --delay both set the start; give only one")
    resolved = wiring.load_profile(profile)
    if replay and slowdown is None and resolved.log_slowdown is not None:
        factor = parse_slowdown(resolved.log_slowdown)
    if replay:
        if fetch_slice is None:
            fetch_slice = resolved.log_fetch_slice
        if buffer is None:
            buffer = resolved.log_buffer
        if buffer_rows is None:
            buffer_rows = resolved.log_buffer_rows
        if max_lag is None:
            max_lag = resolved.log_max_lag
    if interval is None:
        interval = (resolved.log_interval if replay else None) or _DEFAULT_INTERVAL
    if replaying:
        default_back = (resolved.log_delay or _DEFAULT_DELAY) if replay else DEFAULT_SLOWDOWN_BACK
        delay = delay or time_range or default_back
        if parse_time_range(delay)[0] == 0:
            raise ConfigError("--delay must be greater than zero")
    follow = follow or replaying
    if follow and count:
        raise ConfigError("--follow does not support --count")
    if follow and sort is not None:
        raise ConfigError("--follow always orders oldest-first and does not support --sort")
    check_fetch_slice(fetch_slice)
    check_buffer(buffer)
    check_max_lag(max_lag)
    check_buffer_rows(buffer_rows)
    check_reconnect_cap(reconnect_cap)
    if interval <= 0:
        raise ConfigError("--interval must be a positive number of seconds")
    table = wiring.resolve_logs_table(resolved)
    client = wiring.open_client(resolved, reconnect_cap=reconnect_cap if follow else None)
    window = time_range if time_range is not None else resolved.default_window
    table_columns = probe_columns(client, table)
    filters = Filters(
        host=host,
        service=",".join(service) if service else None,
        source=",".join(source) if source else None,
        namespace=",".join(namespace) if namespace else None,
        has_namespace=NAMESPACE in table_columns,
        container=container,
        level=level,
        time_range=window,
        search=search,
        include_future=include_future,
    )
    tz = resolve_display_timezone(utc=utc, configured=resolved.default_timezone)
    has_inserted_at = INSERTED_AT in table_columns
    arrival_basis = follow and has_inserted_at and not by_event_time
    if replaying and delay is not None:
        shown = f"-{delay}..replay"
    else:
        shown = "now..follow" if follow else f"-{window}..now"
    show_header(
        resolved,
        header,
        table=table_label(resolved, table),
        time_column=INSERTED_AT if arrival_basis else "Timestamp",
        zone=RAW_TZ
        if full or raw
        else zone_label(tz, utc=utc, configured=resolved.default_timezone),
        window=shown,
    )
    format_name = output_format or resolved.default_format
    line_layout = format_name == "table" and not (full or raw or count)
    hidden = layout_hidden_columns(NAMESPACE in table_columns) if line_layout else ()
    intent = LogsIntent(
        filters=filters, full=full, raw=raw, sort=sort, limit=limit, tz=tz, hidden=hidden
    )
    formatter: Formatter
    terminal = sys.stdout.isatty()
    if line_layout:
        formatter = LogLineFormatter(
            LayoutOptions(
                terminal=terminal,
                follow=follow,
                tz=tz,
                widths=resolved.layout.widths,
                terminal_width=shutil.get_terminal_size(fallback=(200, 24)).columns,
                glyphs=not no_glyphs,
                wrap=wrap,
                full_timestamps=full_timestamps,
                short_time_tolerance_s=resolved.short_time_tolerance_s,
            )
        )
    else:
        formatter = get_formatter(format_name, follow=follow)

    def flag_lag(rows: RowSet) -> RowSet:
        return apply_lag_column(rows, resolved.late_after_s, resolved.future_after_s)

    if replaying and delay is not None:
        arrival = has_inserted_at and not by_event_time
        if not has_inserted_at and not by_event_time:
            typer.echo(
                f"note: {table} has no {INSERTED_AT} column; replaying by event time, "
                "late rows may be skipped",
                err=True,
            )
        server_epoch = int(client.execute(build_flow_clock()).rows[0][0])
        clock = ReplayClock(server_epoch, window_seconds(delay))
        basis = "arrival time" if arrival else "event time"
        announce_replay(f"logs by {basis}", tz, delay, clock.start, factor)
        run_replay(
            client,
            source=LogsReplay(intent, table, arrival=arrival, has_inserted_at=has_inserted_at),
            formatter=formatter,
            clock=clock,
            slowdown=factor,
            interval=interval,
            tz=tz,
            table=format_name == "table",
            row_transform=flag_lag,
            slice_s=fetch_slice or DEFAULT_SLICE_S,
            buffer_rows=buffer_rows or DEFAULT_BUFFER_ROWS,
            buffer_s=buffer or DEFAULT_BUFFER_S,
            max_lag=max_lag,
            reconnect_cap=reconnect_cap,
        )
        return
    if follow:
        arrival = has_inserted_at and not by_event_time
        if arrival:
            start = client.execute(build_arrival_start_cursor()).rows[0]
            since: str | tuple[str, str] = (str(start[0]), str(start[1]))
        else:
            if not by_event_time:
                typer.echo(
                    f"note: {table} has no {INSERTED_AT} column; following by event time, "
                    "late rows may be skipped",
                    err=True,
                )
            latest = client.execute(build_latest_cursor(intent, table))
            since = (
                str(latest.rows[0][0])
                if latest.rows
                else str(client.execute(build_initial_cursor(window)).rows[0][0])
            )
        run_follow(
            client,
            intent=intent,
            table=table,
            formatter=formatter,
            since=since,
            poll_interval=interval,
            arrival=arrival,
            has_inserted_at=has_inserted_at,
            row_transform=flag_lag,
            pace=terminal and isinstance(formatter, LogLineFormatter),
        )
        return
    if count:
        run_statement(
            client, build_count(CountIntent.from_logs_intent(intent), table), formatter, table=table
        )
        return
    statement = build_logs(intent, table, has_inserted_at)
    run_statement(client, statement, formatter, table=table, row_transform=flag_lag)
