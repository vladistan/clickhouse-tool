"""The `flows` verb and `flows exporters`: network flows and exporter health."""

from __future__ import annotations

import sys
import time
from collections.abc import Sequence
from dataclasses import replace
from typing import Any

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.sources import (
    DEFAULT_LOOKBACK,
    build_rowset,
    effective_lookback,
    is_silent,
)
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
    skip_marker,
)
from clickhouse_tool.cli.replay import (
    DEFAULT_BUFFER_ROWS,
    FlowReplay,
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
from clickhouse_tool.core.humanize import format_duration
from clickhouse_tool.core.logging import setup_logging
from clickhouse_tool.core.models import RowSet
from clickhouse_tool.core.schema import probe_column_names
from clickhouse_tool.core.timezone import resolve_display_timezone
from clickhouse_tool.formatters import Formatter, get_formatter
from clickhouse_tool.formatters.flowline import (
    FlowLayout,
    FlowLineFormatter,
    LegendTicker,
    legend_names,
    vantage_points,
)
from clickhouse_tool.formatters.flowpair import (
    DEFAULT_HOLD_S,
    DEFAULT_PAIR_WINDOW_S,
    DEFAULT_REMEMBER_S,
    PairedLineFormatter,
    PairingFlowFormatter,
)
from clickhouse_tool.query.builder import (
    build_flow_clock,
    build_flow_start_cursor,
    build_flows,
    build_flows_since,
)
from clickhouse_tool.query.health import build_flow_exporters, build_flow_history
from clickhouse_tool.query.intents import FlowQuery
from clickhouse_tool.query.timerange import parse_time_range, window_seconds

_DEFAULT_WINDOW = "15m"
_DEFAULT_DELAY = "4h"
_DEFAULT_INTERVAL = 10.0
# Flow start times have 1 s resolution, so a smaller pair window never matches the next second.
MIN_FOLLOW_WINDOW_S = 1.0
_EXPORTER_WINDOW = "1h"
_DEFAULT_STALE = "5m"
# An exporter whose median ingest lag is above this many seconds is flagged.
_LAG_LIMIT_S = 600

app = typer.Typer(help="Network flows, newest first; `flows exporters` shows exporter health.")


def _multi(values: list[str] | None, fold: str | None = None) -> str | None:
    """A repeatable option as one comma list; ``fold`` is ``upper`` or ``lower`` to fix its case."""
    if not values:
        return None
    text = ",".join(values)
    return getattr(text, fold)() if fold else text


def _announce_replay(
    tz: str, delay: str, start_epoch: int, slowdown: Slowdown = Slowdown()
) -> None:
    announce_replay("flows by flow time", tz, delay, start_epoch, slowdown)


@app.callback(invoke_without_command=True)
def flows(
    ctx: typer.Context,
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    src: list[str] | None = typer.Option(
        None, "--src", help="Source address or CIDR prefix; repeatable, comma list, * wildcard"
    ),
    dst: list[str] | None = typer.Option(
        None, "--dst", help="Destination address or CIDR prefix; repeatable, comma list"
    ),
    port: list[str] | None = typer.Option(
        None, "--port", help="Source or destination port; repeatable, comma list"
    ),
    proto: list[str] | None = typer.Option(
        None, "--proto", help="Protocol name (tcp, udp, icmp, ...) or number; repeatable"
    ),
    exporter: list[str] | None = typer.Option(
        None, "--exporter", help="Sampler address; repeatable, comma list, * wildcard"
    ),
    action: list[str] | None = typer.Option(
        None, "--action", help="ACCEPT or REJECT (AWS); repeatable, comma list"
    ),
    cloud: list[str] | None = typer.Option(
        None, "--cloud", help="onprem, aws or gcp; repeatable, comma list"
    ),
    account: list[str] | None = typer.Option(
        None, "--account", help="Cloud account id; repeatable, comma list, * wildcard"
    ),
    direction: list[str] | None = typer.Option(
        None, "--direction", help="both, ingress or egress; repeatable, comma list"
    ),
    min_bytes: int | None = typer.Option(
        None, "--min-bytes", min=0, help="Minimum bytes, after the sampling rate"
    ),
    all_status: bool = typer.Option(
        False, "--all-status", help="Also show NODATA and SKIPDATA rows, which have no addresses"
    ),
    time_range: str | None = typer.Option(
        None,
        "-t",
        "--time",
        "--time-range",
        help=f"Window of rows loaded in the last N, e.g. 15m, 2h (default: {_DEFAULT_WINDOW})",
    ),
    since: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    full: bool = typer.Option(False, "--full", help="Table: do not truncate addresses"),
    pair: bool = typer.Option(
        True,
        "--pair/--no-pair",
        help="Table: merge a flow and its reverse into one line (default: on)",
    ),
    collapse: bool = typer.Option(
        True,
        "--collapse/--no-collapse",
        help="Table: sum repeated rows of one 5-tuple seen within the pair window into one line "
        "(default: on)",
    ),
    pair_window: float | None = typer.Option(
        None,
        "--pair-window",
        min=0,
        help="Table: largest start-time distance in seconds (fractions allowed) of a flow "
        "and its reverse or repeat (default: 1/4 of --interval, at least 1, with --follow and "
        f"--replay; one-shot queries: {DEFAULT_PAIR_WINDOW_S:g})",
    ),
    pair_hold: float | None = typer.Option(
        None,
        "--pair-hold",
        min=0,
        help="With --follow: seconds a flow waits for its reverse before it prints alone; "
        "every line is delayed by it (default: "
        f"{DEFAULT_HOLD_S:g})",
    ),
    follow: bool = typer.Option(
        False, "--follow", help="Poll continuously for newly loaded flows (Ctrl-C to stop)"
    ),
    replay: bool = typer.Option(
        False,
        "--replay",
        help="Replay flows by flow time, --delay behind real time (implies --follow)",
    ),
    delay: str | None = typer.Option(
        None,
        "--delay",
        help="With --replay: how far back to play, e.g. 45m, 4h "
        f"(default {_DEFAULT_DELAY}; the profile key flow_delay overrides it)",
    ),
    slowdown: str | None = typer.Option(
        None,
        "--slowdown",
        help="With --replay: N or 1/N (N >= 1) plays at 1/N speed and falls behind real time; "
        "aR (R > 0, e.g. a5) prints rows in order, at most R a second, --delay or more behind real time; "
        "the profile key flow_slowdown sets the default",
    ),
    interval: float | None = typer.Option(
        None,
        "--interval",
        help="Seconds between --follow polls; with --replay the fetch window, 5 or more "
        f"(default {_DEFAULT_INTERVAL:g}; the profile key flow_interval overrides it)",
    ),
    fetch_slice: int | None = typer.Option(
        None,
        "--fetch-slice",
        help="With --replay: longest span of one fetch in seconds, 1 or more, never above --interval "
        f"(default {DEFAULT_SLICE_S}; profile key flow_fetch_slice)",
    ),
    buffer: float | None = typer.Option(
        None,
        "--buffer",
        help="With --replay: seconds fetched ahead of the display, 5 or more; with --slowdown aR "
        "ahead of now minus --delay, up to a quarter of --buffer-rows "
        f"(default {DEFAULT_BUFFER_S:g}; profile key flow_buffer)",
    ),
    buffer_rows: int | None = typer.Option(
        None,
        "--buffer-rows",
        help=f"With --slowdown aR: buffer capacity in rows, 100 or more (default {DEFAULT_BUFFER_ROWS}; "
        "profile key flow_buffer_rows). At 75% the oldest half drops",
    ),
    max_lag: float | None = typer.Option(
        None,
        "--max-lag",
        help="With --replay: lag in seconds behind now minus --delay; off by default, 0 is off "
        "(profile key flow_max_lag). aR drops the oldest half of the buffer; "
        "other speeds jump to current data",
    ),
    reconnect_cap: float = typer.Option(
        RECONNECT_CAP_S,
        "--reconnect-cap",
        help="With --follow or --replay: seconds of connection failure to retry before giving up; "
        "0 fails at the first error",
    ),
    limit: int | None = typer.Option(None, "-n", "--limit", help="Maximum rows returned"),
    output_format: str | None = typer.Option(
        None, "-f", "--format", help="Output format (default: table)"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Show network flows, newest first."""
    if ctx.invoked_subcommand is not None:
        return
    setup_logging(verbose)
    time_range = resolve_window(time_range, since)
    if interval is not None and interval <= 0:
        raise ConfigError("--interval must be a positive number of seconds")
    check_fetch_slice(fetch_slice)
    check_buffer(buffer)
    check_max_lag(max_lag)
    check_buffer_rows(buffer_rows)
    check_reconnect_cap(reconnect_cap)
    if pair_hold is not None and not follow:
        raise ConfigError("--pair-hold needs --follow")
    if delay is not None and not replay:
        raise ConfigError("--delay needs --replay")
    if slowdown is not None and not replay:
        raise ConfigError("--slowdown needs --replay")
    factor = parse_slowdown(slowdown) if slowdown is not None else Slowdown()
    if replay and limit is not None:
        raise ConfigError("--replay does not support -n")
    if follow and limit is not None:
        raise ConfigError("--follow does not support -n")
    if delay is not None and parse_time_range(delay)[0] == 0:
        raise ConfigError("--delay must be greater than zero")
    follow = follow or replay
    resolved = wiring.load_profile(profile)
    if interval is None:
        interval = resolved.flow_interval or _DEFAULT_INTERVAL
    if replay and slowdown is None and resolved.flow_slowdown is not None:
        factor = parse_slowdown(resolved.flow_slowdown)
    if replay:
        if fetch_slice is None:
            fetch_slice = resolved.flow_fetch_slice
        if buffer is None:
            buffer = resolved.flow_buffer
        if buffer_rows is None:
            buffer_rows = resolved.flow_buffer_rows
        if max_lag is None:
            max_lag = resolved.flow_max_lag
    if replay and delay is None:
        delay = resolved.flow_delay or _DEFAULT_DELAY
    table = wiring.resolve_flow_table(resolved)
    format_name = output_format or "table"
    line_layout = format_name == "table"
    window = time_range if time_range is not None else _DEFAULT_WINDOW
    query = FlowQuery(
        time_range=window,
        src=_multi(src),
        dst=_multi(dst),
        port=_multi(port),
        proto=_multi(proto),
        exporter=_multi(exporter),
        action=_multi(action, "upper"),
        cloud=_multi(cloud, "lower"),
        account=_multi(account),
        direction=_multi(direction, "lower"),
        min_bytes=min_bytes,
        all_status=all_status,
        line=line_layout,
        limit=limit,
        tz=resolve_display_timezone(utc=False, configured=resolved.default_timezone),
    )
    if replay and delay is not None:
        shown = f"-{delay}..replay"
    else:
        shown = "now..follow" if follow else f"-{window}..now"
    show_header(
        resolved,
        header,
        table=table_label(resolved, table),
        time_column="start_time",
        zone=zone_label(query.tz, utc=False, configured=resolved.default_timezone)
        if line_layout
        else RAW_TZ,
        window=shown,
    )
    formatter: Formatter
    line_formatter: FlowLineFormatter | None = None
    if line_layout:
        line_formatter = FlowLineFormatter(
            FlowLayout(
                terminal=sys.stdout.isatty(),
                tz=query.tz,
                full=full,
                short_time_tolerance_s=resolved.short_time_tolerance_s,
            )
        )
        formatter = line_formatter
        if pair or collapse:
            if pair_window is None:
                pair_window = (
                    max(interval / 4, MIN_FOLLOW_WINDOW_S) if follow else DEFAULT_PAIR_WINDOW_S
                )
            if replay:
                formatter = PairedLineFormatter(line_formatter)
            else:
                formatter = PairingFlowFormatter(
                    line_formatter,
                    window_s=pair_window,
                    descending=not follow,
                    hold_s=(DEFAULT_HOLD_S if pair_hold is None else pair_hold) if follow else None,
                    remember_s=DEFAULT_REMEMBER_S if follow else 0.0,
                    collapse=collapse,
                    pair=pair,
                )
        else:
            pair_window = None
    else:
        formatter = get_formatter(format_name, follow=follow)
        pair_window = None
    client = wiring.open_client(resolved, reconnect_cap=reconnect_cap if follow else None)
    clock: ReplayClock | None = None
    if replay and delay is not None:
        server_epoch = int(client.execute(build_flow_clock()).rows[0][0])
        clock = ReplayClock(server_epoch, window_seconds(delay))
        _announce_replay(query.tz, delay, clock.start, factor)
    legend = None
    if line_formatter is not None:
        print(line_formatter.header(), flush=True)
        if follow and sys.stdout.isatty():
            legend = LegendTicker(line_formatter, skip_marker(True), time.monotonic).tick
    if clock is not None:
        run_replay(
            client,
            source=FlowReplay(query, table),
            formatter=formatter,
            clock=clock,
            slowdown=factor,
            interval=interval,
            tz=query.tz,
            table=line_layout,
            legend=legend,
            pair_window=pair_window,
            pair=pair,
            collapse=collapse,
            slice_s=fetch_slice or DEFAULT_SLICE_S,
            buffer_rows=buffer_rows or DEFAULT_BUFFER_ROWS,
            buffer_s=buffer or DEFAULT_BUFFER_S,
            max_lag=max_lag,
            reconnect_cap=reconnect_cap,
        )
        return
    if follow:
        start = client.execute(build_flow_start_cursor()).rows[0]
        run_follow(
            client,
            formatter=formatter,
            since=tuple(str(c) for c in start),
            poll_interval=interval,
            build_poll=lambda at: build_flows_since(query, table, (at[0], at[1], at[2])),
            legend=legend,
        )
        return
    if formatter.streaming:
        query = replace(query, columns=probe_column_names(client, table))
    run_statement(client, build_flows(query, table), formatter)


def _vantage(exporter: str) -> str:
    """The exporter's emoji and legend name from ``vantage_points.toml``; ``-`` when unlisted."""
    emoji = vantage_points().get(exporter, "")
    name = legend_names().get(emoji.rstrip("0123456789"), "")
    return f"{emoji} {name}".strip() or "-"


def annotate_exporters(
    rows: RowSet, window_s: int, stale_s: int, history: Sequence[tuple[Any, ...]] = ()
) -> RowSet:
    """Add vantage, rate, age text and a silent or lag flag to each exporter row.

    ``history`` rows are ``(kind, exporter, last_seen, age_s, median_gap_s)``: the cadence, and
    exporters silent for the whole window (0 rows).
    """
    cadence = {row[1]: row for row in history}
    out = []
    for exporter, count, arrived, started, age_s, lag_p50, lag_min in rows.rows:
        median = cadence[exporter][4] if exporter in cadence else None
        silent = is_silent(age_s, median, stale_s)
        flag = "silent" if silent else "lag" if lag_p50 > _LAG_LIMIT_S else ""
        out.append(
            (
                exporter,
                _vantage(exporter),
                count,
                round(count / (window_s / 60), 2),
                arrived,
                started,
                format_duration(age_s),
                format_duration(lag_p50),
                format_duration(lag_min),
                flag,
            )
        )
    listed = {row[0] for row in out}
    added = False
    for _, exporter, last, age_s, median in history:
        if exporter not in listed and is_silent(age_s, median, stale_s):
            vantage = _vantage(exporter)
            added = True
            out.append(
                (exporter, vantage, 0, 0.0, last, None, format_duration(age_s), "", "", "silent")
            )
    names = (
        "exporter",
        "vantage",
        "rows",
        "per_min",
        "last_arrival",
        "last_start",
        "age",
        "lag_p50",
        "lag_min",
        "gap",
    )
    return build_rowset(names, sorted(out, key=lambda row: row[0]) if added else out)


@app.command("exporters")
def exporters(
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    time_range: str | None = typer.Option(
        None,
        "-t",
        "--time-range",
        help=f"Window of rows loaded in the last N (default: {_EXPORTER_WINDOW})",
    ),
    since: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    stale: str = typer.Option(
        _DEFAULT_STALE,
        "--stale",
        help="Flag an exporter silent when its age exceeds the larger of this and 3x its "
        "median gap between arrival batches over --lookback",
    ),
    lookback: str = typer.Option(
        DEFAULT_LOOKBACK,
        "--lookback",
        help="History to read for each exporter's cadence and for exporters silent in the "
        "whole window, which are listed with 0 rows; 0d turns it off",
    ),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """Per exporter: last arrival, ingest lag, rows a minute and a gap flag.

    Freshness is the arrival time (loaded_at), not the flow start. Lag is arrival minus end_time;
    a lag above 10 minutes sets the flag. A second query over --lookback gets each exporter's median
    gap between distinct arrival seconds: silent means age above max(--stale, 3 x that median),
    so an hourly batch source gets no flag after minutes. An exporter seen in the lookback but
    not in the window shows 0 rows.
    """
    setup_logging(verbose)
    window = resolve_window(time_range, since) or _EXPORTER_WINDOW
    stale_s = window_seconds(stale)
    resolved = wiring.load_profile(profile)
    table = wiring.resolve_flow_table(resolved)
    show_header(
        resolved,
        header,
        table=table_label(resolved, table),
        time_column="loaded_at",
        zone=RAW_TZ,
        window=f"-{window}..now",
    )
    window_s = window_seconds(window)
    formatter = get_formatter(output_format or resolved.default_format)
    client = wiring.open_client(resolved)
    span = effective_lookback(lookback, window)
    history = client.execute(build_flow_history(table, span)).rows if span else ()
    run_statement(
        client,
        build_flow_exporters(table, window),
        formatter,
        row_transform=lambda rows: annotate_exporters(rows, window_s, stale_s, history),
    )
