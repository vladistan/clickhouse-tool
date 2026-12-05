"""Replay inputs: the slowdown setting, the delayed clock and the window queries of each verb."""

from __future__ import annotations

import math
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import SqlStatement
from clickhouse_tool.formatters.cells import dim
from clickhouse_tool.query.builder import (
    ARRIVAL_CURSOR_COLUMN,
    CURSOR_COLUMN,
    build_flows_late_count,
    build_flows_window,
    build_logs_late_count,
    build_logs_window,
)
from clickhouse_tool.query.intents import FlowQuery, LogsIntent

# Default capacity in rows of an adaptive replay's buffer, and the smallest one accepted.
DEFAULT_BUFFER_ROWS = 100_000
MIN_BUFFER_ROWS = 100
# Seconds between checks for rows that arrived after their playback time.
LATE_CHECK_S = 60.0


@dataclass(frozen=True)
class Slowdown:
    """How fast a replay plays: ``fixed`` at 1/``value`` speed, or ``adaptive`` at up to ``value`` rows a second."""

    adaptive: bool = False
    value: float = 1.0

    @property
    def active(self) -> bool:
        """Whether playback can fall behind the delayed clock."""
        return self.adaptive or self.value > 1


def parse_slowdown(text: str) -> Slowdown:
    """Read ``N`` or ``1/N`` (N of 1 or more) as a fixed slowdown, or ``aR`` (R above 0) as an adaptive one."""
    if text[:1] in ("a", "A"):
        try:
            rate = float(text[1:])
        except ValueError:
            rate = math.nan
        if not math.isfinite(rate) or rate <= 0:
            raise ConfigError(f"--slowdown aR needs a rate above 0, got {text!r}")
        return Slowdown(adaptive=True, value=rate)
    head, slash, tail = text.partition("/")
    try:
        if slash and head.strip() != "1":
            raise ValueError(text)
        value = float(tail if slash else head)
    except ValueError:
        raise ConfigError(f"--slowdown must be N, 1/N or aR, got {text!r}") from None
    if not math.isfinite(value) or value < 1:
        raise ConfigError(f"--slowdown must be 1 or more, got {text!r}")
    return Slowdown(value=value)


def announce_replay(
    what: str, tz: str, delay: str, start_epoch: int, slowdown: Slowdown = Slowdown()
) -> None:
    """Tell on a terminal's stderr where the replay of ``what`` starts, in the display timezone."""
    if not sys.stderr.isatty():
        return
    start = datetime.fromtimestamp(start_epoch, ZoneInfo(tz))
    speed = ""
    if slowdown.adaptive:
        speed = f"at up to {slowdown.value:g} rows/s, "
    elif slowdown.value > 1:
        speed = f"at 1/{slowdown.value:g} speed, "
    text = f"replaying {what} from {start:%Y-%m-%d %H:%M:%S}, delay {delay}, {speed}Ctrl-C to stop"
    print(dim(text, not os.environ.get("NO_COLOR")), file=sys.stderr, flush=True)


class ReplayClock:
    """The server clock as of launch, advanced by real time, and the delayed start of the replay."""

    def __init__(
        self, server_epoch: int, delay_s: int, wall: Callable[[], float] = time.time
    ) -> None:
        self.delay_s = delay_s
        self.start = server_epoch - delay_s
        self._server_epoch = server_epoch
        self._wall = wall
        self._launched = wall()

    def server_now(self) -> float:
        """The server's current epoch seconds."""
        return self._server_epoch + (self._wall() - self._launched)


class Replay:
    """Builds the window queries of one verb and watches for rows that arrive after their window."""

    stamp_column = CURSOR_COLUMN

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._checked_at = clock()

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        """The statement for rows stamped in ``[start, end)``, resuming after cursor ``after``."""
        raise NotImplementedError

    def _late_statement(self, window_start: int) -> SqlStatement | None:
        """The count of rows that arrived after their playback time, or ``None`` if not tracked."""
        return None

    def check_late(self, client: ChClient, window_start: int) -> None:
        """Once a minute, tell on stderr how many rows loaded just now belong to fetched windows."""
        if self._clock() - self._checked_at < LATE_CHECK_S:
            return
        self._checked_at = self._clock()
        statement = self._late_statement(window_start)
        if statement is None:
            return
        late = client.execute(statement)
        count = int(late.rows[0][0]) if late.rows else 0
        if count:
            text = f"*** {count} rows arrived after their playback time and were skipped ***"
            styled = sys.stderr.isatty() and not os.environ.get("NO_COLOR")
            print(dim(text, bool(styled)), file=sys.stderr, flush=True)


class FlowReplay(Replay):
    """Replay of flows by ``start_time``."""

    def __init__(
        self, query: FlowQuery, table: str, clock: Callable[[], float] = time.monotonic
    ) -> None:
        super().__init__(clock)
        self._query = query
        self._table = table

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return build_flows_window(self._query, self._table, (start, end), after)

    def _late_statement(self, window_start: int) -> SqlStatement:
        return build_flows_late_count(self._query, self._table, window_start)


class LogsReplay(Replay):
    """Replay of log rows by arrival time (``InsertedAt``), or by event time (``Timestamp``).

    Arrival order is the insert order, so no row can arrive late and only event time checks.
    """

    def __init__(
        self,
        intent: LogsIntent,
        table: str,
        *,
        arrival: bool,
        has_inserted_at: bool,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        super().__init__(clock)
        self._intent = intent
        self._table = table
        self._arrival = arrival
        self._has_inserted_at = has_inserted_at
        self.stamp_column = ARRIVAL_CURSOR_COLUMN if arrival else CURSOR_COLUMN

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return build_logs_window(
            self._intent,
            self._table,
            (start, end),
            after,
            arrival=self._arrival,
            has_inserted_at=self._has_inserted_at,
        )

    def _late_statement(self, window_start: int) -> SqlStatement | None:
        if self._arrival or not self._has_inserted_at:
            return None
        return build_logs_late_count(self._intent, self._table, window_start)


def check_fetch_slice(seconds: int | None) -> None:
    """Accept no value or 1 second and more."""
    if seconds is not None and seconds < 1:
        raise ConfigError("--fetch-slice must be 1 or more seconds")


def check_buffer(seconds: float | None) -> None:
    """Accept no value or a look-ahead of 5 seconds or more."""
    if seconds is not None and seconds < 5:
        raise ConfigError("--buffer must be 5 or more seconds")


def check_buffer_rows(rows: int | None) -> None:
    """Accept no value or ``MIN_BUFFER_ROWS`` rows and more."""
    if rows is not None and rows < MIN_BUFFER_ROWS:
        raise ConfigError(f"--buffer-rows must be {MIN_BUFFER_ROWS} or more rows")


def check_reconnect_cap(seconds: float) -> None:
    """Accept 0 (fail at the first connection error) or any positive number of seconds."""
    if seconds < 0:
        raise ConfigError("--reconnect-cap must be 0 or more seconds")


def check_max_lag(seconds: float | None) -> None:
    """Accept no value, 0 (off) or 5 seconds and more."""
    if seconds is not None and seconds != 0 and seconds < 5:
        raise ConfigError("--max-lag must be 0 or 5 or more seconds")
