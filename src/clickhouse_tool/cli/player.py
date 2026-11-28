"""Replay playback: a fetcher thread fills a bounded buffer, the main thread plays it at its pace."""

from __future__ import annotations

import contextlib
import contextvars
import math
import os
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from clickhouse_tool.cli.replay import Replay, ReplayClock, Slowdown
from clickhouse_tool.cli.runner import (
    _announce_interrupt,
    _emit_batch,
    _event_seconds,
    _flush_pending,
    _idle_pending,
    _split_cursor,
)
from clickhouse_tool.core import tracing
from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.client.resilient import ReconnectGaveUp, cap_text, short_reason
from clickhouse_tool.core.errors import ConnectionFailed
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters import Formatter
from clickhouse_tool.formatters.cells import dim
from clickhouse_tool.formatters.flowpair import RECORDS, FlowPairer
from clickhouse_tool.query.builder import ARRIVAL_SETTLE_S, FOLLOW_BATCH_LIMIT

# Hard memory cap in rows: a fixed slowdown stops fetching at it, an adaptive one purges due rows.
BUFFER_CAP = 200_000
# A purge drops due rows, oldest first, until this many rows remain.
PURGE_KEEP = 1000
# Default real seconds one skip note of an adaptive player covers.
DEFAULT_SKIP_NOTE_S = 15.0
# A fetch window is never narrower than this many seconds of replay time.
MIN_WINDOW_S = 5
# Default seconds of display time the fetcher keeps buffered ahead of the playing position.
DEFAULT_BUFFER_S = 300.0
# The fetcher runs while less than this many seconds are buffered ahead ...
LOOKAHEAD_TARGET_S = DEFAULT_BUFFER_S
# ... and backs off at the target plus 20%, until the buffer drains below the target.
LOOKAHEAD_MAX_S = DEFAULT_BUFFER_S * 1.2
# The default longest span one fetch covers, in replay seconds.
DEFAULT_SLICE_S = 5
# Real seconds of buffered play after which a skipped-rows or stutter report is sent.
PLAY_REPORT_S = 60.0
# A line printed later than this after its deadline counts as a stutter.
STUTTER_LATE_S = 1.0
# Real seconds without a printed line after which a stall event is sent.
STALL_S = 2.0
# Idle seconds with future rows buffered that make a report a stutter.
IDLE_STUTTER_S = 2.0
# The most gaps one report keeps.
MAX_GAPS = 50_000
# Real seconds between lag lines.
LAG_LINE_S = 300.0
# A fetch that starts this many seconds after its window was ready is tagged late.
LATE_FETCH_S = 1.0
# A burst of arrivals spreads over at most this many seconds of replay time.
MAX_SPREAD_S = 30.0
# Default replay lag in seconds past which an adaptive replay jumps to current data.
DEFAULT_MAX_LAG_S = 120.0
# A fetch query that runs longer than this many seconds counts as failed.
QUERY_TIMEOUT_S = 90.0
# Retry delays after a failed fetch double from 1 s up to this many seconds.
RETRY_MAX_S = 30.0
# The longest single sleep or wait, so Ctrl-C and the lag line stay prompt.
SLICE_S = 0.25


@dataclass(eq=False)
class Item:
    """One buffered row: its replay time, its columns and the notes to print before it.

    ``back`` is the reverse flow of a merged pair; the pair counts as one row.
    """

    stamp: float
    columns: tuple[ColumnMeta, ...]
    row: tuple[object, ...]
    notes: list[str] = field(default_factory=list)
    back: tuple[object, ...] | None = None


def _clock_text(epoch: float, tz: str) -> str:
    return f"{datetime.fromtimestamp(epoch, ZoneInfo(tz)):%H:%M:%S}"


def _span_text(seconds: float) -> str:
    """Whole minutes as ``38m``, or ``1h05m`` from an hour up; under a minute in seconds."""
    whole = int(max(seconds, 0))
    if whole < 60:
        return f"{whole}s"
    if whole < 3600:
        return f"{whole // 60}m"
    return f"{whole // 3600}h{whole % 3600 // 60:02d}m"


def _note(text: str, *, tty_only: bool = False) -> None:
    """Print a dim status line on stderr; with ``tty_only`` only to a terminal."""
    tty = sys.stderr.isatty()
    if tty or not tty_only:
        print(dim(text, tty and not os.environ.get("NO_COLOR")), file=sys.stderr, flush=True)


def skip_marker(table: bool) -> Callable[[str], None]:
    """Print a skip line in the stream for a table on a terminal, else on stderr to keep data clean."""

    def mark(text: str) -> None:
        if table and sys.stdout.isatty():
            print(dim(text, not os.environ.get("NO_COLOR")), flush=True)
        else:
            print(text, file=sys.stderr, flush=True)

    return mark


class Buffer:
    """Rows waiting to play; at ``BUFFER_CAP`` rows it blocks the fetcher or purges.

    A purge drops due rows, oldest first, down to ``PURGE_KEEP`` rows and notes it on the first kept row.
    """

    def __init__(self, *, purge: bool, tz: str) -> None:
        self.purges = purge
        self._tz = tz
        self._items: deque[Item] = deque()
        self._cond = threading.Condition()
        self.skipped = 0
        self.purge_count = 0
        self.idle_ticks = 0
        self.covered = 0.0
        self.position: float | None = None
        self.playing: float | None = None
        self.lock_wait = 0.0
        self.backpressure = 0.0
        self.fetcher_state = "start"
        self.fetched_rows = 0
        self.cap_hit = False

    @contextlib.contextmanager
    def _held(self) -> Iterator[None]:
        """Take the lock for the player, adding the time spent waiting for it to ``lock_wait``."""
        began = time.perf_counter()
        with self._cond:
            self.lock_wait += time.perf_counter() - began
            yield

    @property
    def tz(self) -> str:
        return self._tz

    def __len__(self) -> int:
        return len(self._items)

    def add(self, items: list[Item]) -> list[Item]:
        """Append ``items``; return those a full non-purging buffer could not take."""
        event: dict[str, object] | None = None
        with self._cond:
            rest: list[Item] = []
            if self.purges:
                self._items.extend(items)
                if len(self._items) > BUFFER_CAP:
                    event = self._drop_oldest()
            else:
                room = BUFFER_CAP - len(self._items)
                self._items.extend(items[:room])
                rest = items[room:]
            self._cond.notify_all()
        if event is not None:
            tracing.mark("cli.purge", **event)
        return rest

    def _due_count(self, playing: float | None) -> int:
        if playing is None:
            return 0
        count = 0
        for item in self._items:
            if item.stamp > playing:
                break
            count += 1
        return count

    def future_rows(self, playing: float | None) -> int:
        """Rows that are not yet due at ``playing``."""
        with self._cond:
            return len(self._items) - self._due_count(playing)

    def due_rows(self, playing: float | None) -> int:
        with self._held():
            return self._due_count(playing)

    def _drop_oldest(self) -> dict[str, object] | None:
        """Drop due rows down to ``PURGE_KEEP``; return the data of the ``cli.purge`` event."""
        began = time.perf_counter()
        before = len(self._items)
        count = min(self._due_count(self.playing), before - PURGE_KEEP)
        if count <= 0:
            return None
        dropped = [self._items.popleft() for _ in range(count)]
        first, last = dropped[0].stamp, dropped[-1].stamp
        self.skipped += len(dropped)
        self.purge_count += 1
        text = (
            f"[{len(dropped)} rows skipped, "
            f"{_clock_text(first, self._tz)} to {_clock_text(last, self._tz)}]"
        )
        self._items[0].notes = [*(n for item in dropped for n in item.notes), text]
        return {
            "wall_epoch": round(time.time(), 3),
            "wall_ms": round((time.perf_counter() - began) * 1000, 3),
            "rows_dropped": len(dropped),
            "depth_before": before,
            "depth_after": len(self._items),
            "data_from": _clock_text(first, self._tz),
            "data_to": _clock_text(last, self._tz),
        }

    def pop(self) -> Item | None:
        """Take the oldest row, or ``None`` when empty."""
        with self._held():
            return self._items.popleft() if self._items else None

    def take_due(self, playing: float, limit: int) -> tuple[list[Item], list[Item], float | None]:
        """Pop the rows due at ``playing``; return the oldest ``limit``, the rest dropped and the next stamp.

        Due rows beyond ``limit`` are dropped, and a skip note rides on the first shown row.
        With ``limit`` of 0 nothing is popped.
        """
        with self._held():
            shown: list[Item] = []
            dropped: list[Item] = []
            while limit > 0 and self._items and self._items[0].stamp <= playing + 1e-9:
                (shown if len(shown) < limit else dropped).append(self._items.popleft())
            if dropped:
                self.skipped += len(dropped)
                shown[0].notes.extend(n for item in dropped for n in item.notes)
            return shown, dropped, self._items[0].stamp if self._items else None

    def drop_before(self, stamp: float) -> tuple[int, float, float]:
        """Drop every row older than ``stamp``; return the count and the first and last dropped stamp."""
        with self._held():
            dropped = 0
            first = last = stamp
            while self._items and self._items[0].stamp < stamp:
                item = self._items.popleft()
                if dropped == 0:
                    first = item.stamp
                last = item.stamp
                dropped += 1
            self.skipped += dropped
            return dropped, first, last

    def peek_stamp(self) -> float | None:
        with self._held():
            return self._items[0].stamp if self._items else None

    def wait_for_rows(self, timeout: float) -> None:
        """Sleep until a row arrives or ``timeout`` passes."""
        with self._cond:
            self._cond.wait_for(lambda: bool(self._items), timeout)

    def wake(self) -> None:
        with self._cond:
            self._cond.notify_all()


def _sample_order(count: int) -> list[int]:
    """Positions ``0..count-1`` ordered so that every prefix covers the run evenly (bit reversal)."""
    bits = max((count - 1).bit_length(), 1)
    return sorted(range(count), key=lambda k: int(format(k, f"0{bits}b")[::-1], 2))


def _spread(
    items: list[Item],
    *,
    until: float | None = None,
    rate: float | None = None,
    sample: bool = False,
) -> list[Item]:
    """Give the ``m`` rows of each replay second the times ``s + k/m``.

    With ``rate``, a burst spreads over ``m / rate`` seconds, up to the next stamp (``until`` for the last).
    With ``sample``, the burst order puts an even sample of rows first.
    """
    start = 0
    while start < len(items):
        end = start
        while end < len(items) and items[end].stamp == items[start].stamp:
            end += 1
        second, count = items[start].stamp, end - start
        span = 1.0
        if rate is not None:
            edge = items[end].stamp if end < len(items) else until
            if edge is not None:
                span = max(1.0, min(edge - second, count / rate, MAX_SPREAD_S))
        if sample and count > 2:
            items[start:end] = [items[start + k] for k in _sample_order(count)]
        for k in range(count):
            items[start + k].stamp = second + k * span / count
        start = end
    return items


def _row(item: Item, values: dict[str, object] | None) -> tuple[object, ...]:
    """The item's columns read from merged ``values``, then the number of records merged."""
    values = values or {}
    names = [c.name for c in item.columns[:-1]]
    return (*(values.get(n) for n in names), values.get(RECORDS, 1))


class Fetcher:
    """Walks the replay timeline in windows and queues each row; one ``step`` runs one query.

    A fixed slowdown pauses at a full buffer. A ``pairer`` queues a flow and its reverse as one row.
    """

    def __init__(
        self,
        client: ChClient,
        source: Replay,
        buffer: Buffer,
        *,
        clock: ReplayClock,
        window_s: float,
        row_transform: Callable[[RowSet], RowSet] | None = None,
        pairer: FlowPairer | None = None,
        slice_s: float | None = None,
        pace: float = 1.0,
        buffer_s: float | None = None,
        rate: float | None = None,
        max_lag: float = 0.0,
        query_timeout: float | None = None,
        reconnect_cap: float | None = None,
    ) -> None:
        self._reconnect_cap = reconnect_cap
        self._rate = rate
        self._max_lag = max_lag
        self._query_timeout = query_timeout
        self._failures = 0
        self._outage_from: float | None = None
        self._last_ok = clock.server_now()
        self.outage_s = 0.0
        self._target = LOOKAHEAD_TARGET_S if buffer_s is None else buffer_s
        self._ceiling = LOOKAHEAD_MAX_S if buffer_s is None else buffer_s * 1.2
        self._pairer = pairer
        self._client = client
        self._source = source
        self._buffer = buffer
        self._clock = clock
        span = max(int(window_s), MIN_WINDOW_S)
        self._slice = span if slice_s is None else min(max(int(slice_s), 1), span)
        self._length = self._slice
        self._pace = pace
        self._transform = row_transform
        self._start = clock.start
        self._end = self._start + self._length
        self._after: tuple[str, ...] | None = None
        self._carry: list[Item] = []
        self._pending: list[Item] = []
        self._tail: list[Item] = []
        self._paused = False
        self._backoff = False
        self.error: BaseException | None = None
        buffer.covered = float(self._start)

    def step(self) -> float:
        """Do the next piece of work; return the seconds to wait before the next call."""
        buffer = self._buffer
        if self._pending:
            self._pending = buffer.add(self._pending)
            if self._pending:
                return self._blocked("pending")
        if not buffer.purges:
            size = len(buffer)
            if size >= BUFFER_CAP:
                self._paused = True
                buffer.cap_hit = True
            elif size <= BUFFER_CAP // 2:
                self._paused = False
            if self._paused:
                return self._blocked("paused")
        now = self._clock.server_now()
        self._jump(now)
        ready = now - ARRIVAL_SETTLE_S
        if self._end > ready:
            buffer.fetcher_state = "waiting_window"
            return min(max(self._end - ready, 0.05), 1.0)
        if self._backed_off():
            return self._blocked("backed_off")
        buffer.fetcher_state = "fetching"
        trace = tracing.begin("cli.fetch", "clickhouse-tool fetch", window_s=self._length)
        try:
            with trace.bind():
                late = ready - self._end
                trace.tag("late_poll", late > LATE_FETCH_S)
                trace.data("late_s", round(late, 3))
                skipped, purges = self._buffer.skipped, self._buffer.purge_count
                try:
                    with tracing.span("cli.query"):
                        rows = self._query(self._source.window(self._start, self._end, self._after))
                        self._source.check_late(self._client, self._start)
                except (ConnectionFailed, TimeoutError, OSError) as exc:
                    return self._failed(trace, exc, now)
                outage = self._recovered(now)
                if outage:
                    trace.data("outage_s", round(outage, 3))
                start = self._start
                if self._split(rows):
                    trace.tag("slice_split", True)
                    trace.data("slice_split", True)
                    trace.data("rows_fetched", rows.row_count)
                    return 0.0
                kept = self._take(rows)
                self._trace_fetch(trace, rows.row_count, kept, start, skipped, purges, now)
        except BaseException:
            trace.fail()
            raise
        finally:
            trace.finish()
        return 0.0

    def _query(self, statement: SqlStatement) -> RowSet:
        """Run one query; past ``query_timeout`` close the connection and raise ``TimeoutError``."""
        if self._query_timeout is None:
            return self._client.execute(statement)
        box: dict[str, RowSet | BaseException] = {}

        def work() -> None:
            try:
                box["result"] = self._client.execute(statement)
            except BaseException as exc:
                box["result"] = exc

        runner = threading.Thread(target=contextvars.copy_context().run, args=(work,), daemon=True)
        runner.start()
        runner.join(self._query_timeout)
        if runner.is_alive():
            with contextlib.suppress(Exception):
                self._client.close()
            raise TimeoutError(f"query ran over {self._query_timeout:g} s")
        result = box["result"]
        if isinstance(result, BaseException):
            raise result
        return result

    def _failed(self, trace: tracing.Trace, exc: BaseException, now: float) -> float:
        """Count a failed fetch and return the backoff before the retry: 1 s doubling up to 30 s."""
        if self._outage_from is None:
            self._outage_from = now
            if self._reconnect_cap != 0:
                cap = (
                    "" if self._reconnect_cap is None else f" (cap {cap_text(self._reconnect_cap)})"
                )
                _note(f"fetch failed: {short_reason(exc)}, retrying{cap}")
        cap_s = self._reconnect_cap
        if cap_s is not None and now - self._outage_from >= cap_s:
            trace.fail()
            raise ReconnectGaveUp(f"gave up reconnecting after {cap_text(cap_s)}") from exc
        self._failures += 1
        trace.fail()
        self._buffer.fetcher_state = "retrying"
        return min(2.0 ** (self._failures - 1), RETRY_MAX_S)

    def _recovered(self, now: float) -> float:
        """Clear the failure state after a good fetch; return the seconds the outage lasted."""
        outage = 0.0 if self._outage_from is None else now - self._outage_from
        self._failures = 0
        self._outage_from = None
        self._last_ok = now
        self.outage_s = outage
        return outage

    def _jump(self, now: float) -> None:
        """Skip the window that fell over ``max_lag`` behind the delayed clock.

        The cursor moves to the current replay time and stale queued rows go.
        """
        if not self._max_lag:
            return
        target = math.floor(now - self._clock.delay_s)
        if target - self._start <= self._max_lag:
            return
        outage = now - self._last_ok
        text = (
            f"[fetch resumed after {_span_text(outage)} outage, window "
            f"{_clock_text(self._start, self._buffer.tz)} to {_clock_text(target, self._buffer.tz)} not fetched]"
        )
        _note(text)
        tracing.mark("cli.fetch_gap", outage_s=round(outage, 3), note=text)
        self._start = target
        self._length = self._slice
        self._end = target + self._length
        self._after = None
        self._carry = []
        self._tail = []
        self._pending = []
        self._buffer.covered = float(target)
        self._last_ok = now

    def _blocked(self, state: str) -> float:
        """Record that backpressure holds the fetcher; return the wait."""
        self._buffer.fetcher_state = state
        self._buffer.backpressure += SLICE_S
        return SLICE_S

    def _depth_s(self) -> float:
        """Seconds of display time the buffer holds beyond the player's position."""
        playing = self._buffer.playing
        behind = self._buffer.covered - (self._clock.start if playing is None else playing)
        return max(behind, 0.0) * self._pace

    def _backed_off(self) -> bool:
        """Whether the look-ahead is full: stops at target plus 20%, resumes below target.

        An adaptive buffer also stops when future rows fill the room ``BUFFER_CAP`` leaves
        (records ``cap_hit``) and resumes at half of it.
        """
        buffer = self._buffer
        if len(buffer) == 0:
            self._backoff = False
            return False
        depth = self._depth_s()
        full = depth >= self._ceiling
        low = depth < self._target
        if buffer.purges:
            future = buffer.future_rows(buffer.playing)
            budget = BUFFER_CAP - (len(buffer) - future)
            if future >= budget:
                full = True
                buffer.cap_hit = True
            low = low and future * 2 < budget
        if full:
            self._backoff = True
        elif low:
            self._backoff = False
        return self._backoff

    def _split(self, rows: RowSet) -> bool:
        """Halve the window and drop ``rows`` when they hit the row cap; a 1 s window pages by cursor."""
        if rows.row_count < FOLLOW_BATCH_LIMIT or self._length <= 1 or self._after is not None:
            return False
        self._length = (self._length + 1) // 2
        self._end = self._start + self._length
        return True

    def _trace_fetch(
        self,
        trace: tracing.Trace,
        fetched: int,
        kept: int,
        start: int,
        skipped: int,
        purges: int,
        now: float,
    ) -> None:
        buffer = self._buffer
        trace.data("rows_fetched", fetched)
        trace.data("rows_after_pair", kept)
        trace.data("cursor_epoch", start)
        trace.data("buffer_depth", len(buffer))
        trace.data("rows_skipped", buffer.skipped - skipped)
        trace.data("purges", buffer.purge_count - purges)
        trace.data("idle_ticks", buffer.idle_ticks)
        if self._pairer is not None:
            trace.data("pair_queue", self._pairer.waiting)
        if buffer.position is not None:
            trace.data("lag_s", round(now - buffer.position, 3))
        if buffer.skipped > skipped:
            trace.tag("skipped", True)

    def _take(self, rows: RowSet) -> int:
        """Queue ``rows``; return how many items they became after pairing."""
        full = rows.row_count >= FOLLOW_BATCH_LIMIT
        self._buffer.fetched_rows += rows.row_count
        queue = self._carry
        cursor: tuple[str, ...] = ()
        if rows.row_count:
            cursor, visible = _split_cursor(rows)
            seconds = _event_seconds(rows, self._source.stamp_column)
            if self._transform is not None:
                visible = self._transform(visible)
            queue = queue + [
                Item(
                    float(math.floor(seconds[i])) if seconds else float(self._start),
                    visible.columns,
                    row,
                )
                for i, row in enumerate(visible.rows)
            ]
        self._carry = []
        if full:
            tail = len(queue)
            while tail > 0 and queue[tail - 1].stamp == queue[-1].stamp:
                tail -= 1
            self._carry = queue[tail:]
            queue = queue[:tail]
            self._after = cursor
        else:
            self._buffer.covered = float(self._end)
            self._start = self._end
            self._length = self._slice
            self._end = self._start + self._length
            self._after = None
        if self._pairer is not None:
            queue = self._pair(queue, None if full else float(self._start))
        if self._rate is not None and self._pairer is None:
            queue = self._smooth(queue, None if full else float(self._start))
        else:
            queue = _spread(queue)
        self._pending += queue
        self._pending = self._buffer.add(self._pending)
        return len(queue)

    def _smooth(self, queue: list[Item], until: float | None) -> list[Item]:
        """Spread bursts over the quiet seconds after them; the newest burst waits for its end.

        ``until`` is the time up to which every row is in, or ``None`` after a full page.
        """
        rate = self._rate or 1.0
        queue = self._tail + queue
        self._tail = []
        if not queue:
            return []
        cut = len(queue)
        while cut > 0 and queue[cut - 1].stamp == queue[-1].stamp:
            cut -= 1
        body, tail = queue[:cut], queue[cut:]
        _spread(body, until=tail[0].stamp, rate=rate, sample=True)
        if until is not None and until - tail[0].stamp >= min(len(tail) / rate, MAX_SPREAD_S):
            _spread(tail, until=until, rate=rate, sample=True)
            return body + tail
        self._tail = tail
        return body

    def _pair(self, queue: list[Item], settled: float | None) -> list[Item]:
        """Merge each flow with its reverse; ``settled`` is the time up to which every row is in."""
        if self._pairer is None:
            return queue
        with tracing.span("cli.pair", rows_in=len(queue)) as trace:
            merged = self._merge(self._pairer, queue, settled)
            trace.data("rows_out", len(merged))
        return merged

    def _merge(self, pairer: FlowPairer, queue: list[Item], settled: float | None) -> list[Item]:
        for item in queue:
            values = dict(zip((c.name for c in item.columns), item.row, strict=True))
            pairer.add(values, item, start=item.stamp)
        if settled is not None:
            pairer.advance(settled)
        merged = []
        for pairing in pairer.drain():
            front, back = pairing.tag, pairing.back_tag
            if isinstance(front, Item):
                if pairer.collapses:
                    front.columns = (*front.columns, ColumnMeta(name=RECORDS, ch_type=""))
                    front.row = _row(front, pairing.values)
                if isinstance(back, Item):
                    front.back = _row(front, pairing.back) if pairer.collapses else back.row
                merged.append(front)
        return merged


class PlayStats:
    """Print timing of one minute of playback, sent as a ``cli.play`` transaction when Sentry is on.

    A line is late by its print time minus its deadline. ``period`` is the target seconds between lines.
    """

    def __init__(
        self,
        *,
        enabled: bool,
        now: Callable[[], float] = time.monotonic,
        period: float | None = None,
    ) -> None:
        self.enabled = enabled
        self._now = now
        self._period = period
        self._due = now() + PLAY_REPORT_S
        self._skipped = 0
        self._tick: float | None = None
        self._totals = (0.0, 0.0)
        self._base = (0.0, 0.0)
        self._rows = (0, now())
        self._fetched = 0
        self.cap_hit = False
        self._reset()

    def _reset(self) -> None:
        self.lines = 0
        self.starved = 0
        self.max_late = 0.0
        self.gaps: list[float] = []
        self.depth_min: int | None = None
        self.depth_max = 0
        self.due_max = 0
        self.future_max_s = 0.0
        self.ahead_min: float | None = None
        self.idle_future = 0
        self.idle_future_s = 0.0
        self.wait_s = 0.0
        self.slip_max = 0.0
        self.write_max = 0.0
        self.flush_max = 0.0
        self.gap_max = 0.0
        self.gap_at = ""
        self._last: float | None = None

    def printed(self, at: float, count: int, late: float) -> None:
        """Record ``count`` lines printed together at ``at``, the worst ``late`` seconds past due."""
        if not self.enabled:
            return
        if self._last is not None and len(self.gaps) < MAX_GAPS:
            self.gaps.append(at - self._last)
            if at - self._last > self.gap_max:
                self.gap_max = at - self._last
                self.gap_at = f"{datetime.now(UTC):%H:%M:%S}"
        self._last = at
        self.lines += count
        self.max_late = max(self.max_late, late)

    def sample(
        self,
        depth: int,
        starved: bool,
        *,
        due: int = 0,
        future_s: float = 0.0,
        idle_future: bool = False,
    ) -> None:
        """Record one loop tick: buffer depth, starvation, due rows, buffered future seconds.

        ``idle_future`` marks a tick with no print and no due row while future rows wait. It counts
        only in a paced replay, once the last line is over 1 s old.
        """
        if not self.enabled:
            return
        now = self._now()
        elapsed = 0.0 if self._tick is None else now - self._tick
        self._tick = now
        self.due_max = max(self.due_max, due)
        self.future_max_s = max(self.future_max_s, future_s)
        self.ahead_min = future_s if self.ahead_min is None else min(self.ahead_min, future_s)
        stale = self._last is None or now - self._last > STUTTER_LATE_S
        if idle_future and self._period is not None and stale:
            self.idle_future += 1
            self.idle_future_s += elapsed
        self.depth_min = depth if self.depth_min is None else min(self.depth_min, depth)
        self.depth_max = max(self.depth_max, depth)
        self.starved += starved

    def timed(self, *, slip: float = 0.0, write: float = 0.0, flush: float = 0.0) -> None:
        """Record one tick's wake-up overrun and its write and flush times; the minute keeps the maxima."""
        if self.enabled:
            self.slip_max = max(self.slip_max, slip)
            self.write_max = max(self.write_max, write)
            self.flush_max = max(self.flush_max, flush)

    def observe(self, lock_wait: float, backpressure: float) -> None:
        """Take the buffer's running totals of lock wait and fetcher backpressure."""
        self._totals = (lock_wait, backpressure)

    def fetch_state(self, fetched_rows: int, cap_hit: bool) -> None:
        """Take the fetcher's running row total and whether the row cap stopped it."""
        self._fetched = fetched_rows
        self.cap_hit = self.cap_hit or cap_hit

    def waited(self, seconds: float) -> None:
        """Record ``seconds`` the print loop spent blocked on the buffer lock or on rows the fetcher owes."""
        if self.enabled:
            self.wait_s += seconds

    def summary(self) -> dict[str, float | int | str]:
        gaps = sorted(self.gaps)
        p95 = gaps[min(int(len(gaps) * 0.95), len(gaps) - 1)] if gaps else 0.0
        rows, since = self._rows
        span = self._now() - since
        return {
            "lines_printed": self.lines,
            "max_gap_ms": round(max(gaps, default=0.0) * 1000),
            "p95_gap_ms": round(p95 * 1000),
            "max_late_ms": round(self.max_late * 1000),
            "starved_ticks": self.starved,
            "buffer_min": self.depth_min or 0,
            "buffer_max": self.depth_max,
            "due_backlog_max": self.due_max,
            "future_depth_max_s": round(self.future_max_s, 1),
            "buffer_ahead_s_min": round(self.ahead_min or 0.0, 1),
            "fetch_rows_per_s": round((self._fetched - rows) / span, 1) if span > 0 else 0.0,
            "buffer_cap_hit": self.cap_hit,
            "idle_with_future_ticks": self.idle_future,
            "player_wait_ms": round(self.wait_s * 1000),
            "wait_on_lock_ms": round((self._totals[0] - self._base[0]) * 1000),
            "backpressure_wait_ms": round((self._totals[1] - self._base[1]) * 1000),
            "deadline_slip_ms": round(self.slip_max * 1000),
            "write_ms": round(self.write_max * 1000, 1),
            "flush_ms": round(self.flush_max * 1000, 1),
            "max_gap_at": self.gap_at,
        }

    def stutter(self) -> bool:
        """Whether a line printed over 3 periods (1 s at most) late, or the player idled over 2 s with rows ahead."""
        limit = STUTTER_LATE_S if self._period is None else min(3 * self._period, STUTTER_LATE_S)
        return self.max_late > limit or self.idle_future_s > IDLE_STUTTER_S

    def report(self, skipped: int, *, force: bool = False) -> None:
        """Send the minute so far when it is over, or at once with ``force``, then start a new one."""
        if not self.enabled or (not force and self._now() < self._due):
            return
        self._due = self._now() + PLAY_REPORT_S
        if self.lines or self.starved:
            trace = tracing.begin("cli.play", "clickhouse-tool play")
            for key, value in self.summary().items():
                trace.data(key, value)
            trace.data("rows_skipped", skipped - self._skipped)
            trace.tag("stutter", self.stutter())
            trace.finish()
        self._skipped = skipped
        self._base = self._totals
        self._rows = (self._fetched, self._now())
        self.cap_hit = False
        self._reset()


class Player:
    """Release buffered rows on a schedule; ``now`` and ``sleep`` supply time.

    A fixed slowdown ``N`` stretches each replay second to ``N`` seconds. An adaptive one
    follows real time and shows up to ``R`` due rows a second; a note sums skips.
    """

    def __init__(
        self,
        buffer: Buffer,
        formatter: Formatter,
        *,
        slowdown: Slowdown,
        clock: ReplayClock,
        tz: str,
        marker: Callable[[str], None],
        now: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        idle: Callable[[float], None] | None = None,
        legend: Callable[[], None] | None = None,
        stats: PlayStats | None = None,
        skip_every: float = DEFAULT_SKIP_NOTE_S,
        max_lag: float = 0.0,
    ) -> None:
        self._skip_every = skip_every
        self._max_lag = max_lag
        self._resets = 0
        period = 1 / slowdown.value if slowdown.adaptive else None
        self.stats = stats or PlayStats(enabled=tracing.is_active(), now=now, period=period)
        self._legend = legend
        self._buffer = buffer
        self._formatter = formatter
        self._slowdown = slowdown
        self._clock = clock
        self._tz = tz
        self._marker = marker
        self._now = now
        self._sleep = sleep
        self._idle = idle or sleep
        self._held: Item | None = None
        self._release = 0.0
        self._origin: tuple[float, float] | None = None
        self._position: float | None = None
        self._stalled = False
        self._next_lag = now() + LAG_LINE_S
        self._credit = 1.0
        self._stall: dict[str, object] | None = None
        self._last_print = now()
        self._drained = False
        self._credit_at = 0.0
        self._skip: tuple[int, float, float, float] | None = None

    def _pace(self) -> float:
        return 1.0 if self._slowdown.adaptive else self._slowdown.value

    def _schedule(self, item: Item) -> None:
        if self._origin is None:
            self._origin = (item.stamp, self._now())
            self._release = self._origin[1]
            return
        base, began = self._origin
        due = began + (item.stamp - base) * self._pace()
        self._release = due

    def step(self) -> float | None:
        """Show the rows now due in one write; return the seconds to the next, or ``None`` if empty."""
        self._maybe_reset()
        if self._slowdown.adaptive:
            return self._step_adaptive()
        lines: list[str] = []
        late = 0.0
        try:
            while True:
                if self._held is None:
                    self._held = self._buffer.pop()
                    if self._held is None:
                        return None
                    self._schedule(self._held)
                now = self._now()
                wait = self._release - now
                if wait > 0:
                    return wait
                late = max(late, -wait)
                self._show(self._held, lines)
                self._held = None
        finally:
            if lines:
                _emit_batch(lines)
                self.stats.printed(self._now(), len(lines), late)

    def _step_adaptive(self) -> float | None:
        now = self._now()
        rate = self._slowdown.value
        if self._origin is None or self._drained:
            first = self._buffer.peek_stamp()
            if first is None:
                return None
            self._origin = (first, now)
            self._credit_at = now
            self._drained = False
        self._credit = min(self._credit + (now - self._credit_at) * rate, max(rate, 1.0))
        self._credit_at = now
        playing = self._playing() or 0.0
        shown, dropped, upcoming = self._buffer.take_due(playing, int(self._credit + 1e-9))
        if dropped:
            self._skipped_rows(dropped, now)
        if shown:
            self._credit -= len(shown)
            base, began = self._origin
            late = max(0.0, now - (began + shown[0].stamp - base))
            lines: list[str] = []
            for item in shown:
                self._show(item, lines, now)
            wrote = self._now()
            _emit_batch(lines)
            self.stats.timed(write=self._now() - wrote)
            self.stats.printed(self._now(), len(lines), late)
        if not shown:
            self._skip_note(now)
        if upcoming is None:
            self._skip_note(now, force=True)
            self._drained = self._starved()
            return None
        wait = max(upcoming - playing, (1.0 - self._credit) / rate, 0.001)
        if self._skip_every and wait >= self._skip_every:
            self._skip_note(now, force=True)
        return wait

    def _maybe_reset(self) -> None:
        """Jump to current data once the playback lags the delayed clock by over ``max_lag`` seconds.

        Needs fetched data newer than the playing position. Rows older than the jump are dropped.
        """
        playing = self._playing()
        if not self._max_lag or playing is None:
            return
        target = self._clock.server_now() - self._clock.delay_s
        covered = self._buffer.covered
        if target - playing <= self._max_lag or covered <= playing:
            return
        jump = min(target, covered)
        now = self._now()
        self._skip_note(now, force=True)
        dropped, _, _ = self._buffer.drop_before(jump)
        if self._held is not None and self._held.stamp < jump:
            self._held = None
            self._buffer.skipped += 1
            dropped += 1
        self._origin = (jump, now)
        self._credit = 1.0
        self._credit_at = now
        self._drained = False
        self._resets += 1
        text = (
            f"[replay reset: jumped {_span_text(jump - playing)} of backlog "
            f"({_clock_text(playing, self._tz)} to {_clock_text(jump, self._tz)}), "
            f"{dropped} rows dropped]"
        )
        self._marker(text)
        tracing.mark(
            "cli.reset",
            lag_before_s=round(target - playing, 3),
            dropped_rows=dropped,
            jump_from=_clock_text(playing, self._tz),
            jump_to=_clock_text(jump, self._tz),
            note=text,
        )

    def _skipped_rows(self, dropped: list[Item], now: float) -> None:
        """Fold ``dropped`` into the pending skip note; nothing is kept when notes are off."""
        if not self._skip_every:
            return
        count, first, _, began = self._skip or (0, dropped[0].stamp, 0.0, now)
        self._skip = (count + len(dropped), first, dropped[-1].stamp, began)

    def _skip_note(self, now: float, *, force: bool = False) -> None:
        """Print the pending skip note once its window has elapsed, or at once with ``force``."""
        if self._skip is None or not (force or now - self._skip[3] >= self._skip_every):
            return
        count, first, last, _ = self._skip
        text = (
            f"[{count} rows skipped, {_clock_text(first, self._tz)} to {_clock_text(last, self._tz)}, "
            f"in the last {self._skip_every:g} s]"
        )
        self._skip = None
        self._marker(text)
        tracing.mark("cli.skip", note=text)

    def flush_skip(self) -> None:
        """Print the pending skip note, at the end of a replay."""
        self._skip_note(self._now(), force=True)

    def _show(self, item: Item, lines: list[str], now: float | None = None) -> None:
        if now is not None and self._skip is not None and now - self._skip[3] >= self._skip_every:
            if lines:
                _emit_batch(lines)
                lines.clear()
            self._skip_note(now)
        if item.notes:
            if lines:
                _emit_batch(lines)
                lines.clear()
            for text in item.notes:
                self._marker(text)
                tracing.mark("cli.skip", note=text)
        self._buffer.position = item.stamp
        rows = (item.row,) if item.back is None else (item.row, item.back)
        chunk = RowSet(columns=item.columns, rows=rows, row_count=len(rows))
        lines.extend(self._formatter.format(chunk))
        self._position = item.stamp
        self._stalled = False

    def _playing(self) -> float | None:
        """Replay time at this moment, had the clock run at the pace of the schedule."""
        if self._origin is None:
            return None
        base, began = self._origin
        return base + (self._now() - began) / self._pace()

    def _starved(self) -> bool:
        """Whether the buffer is empty although the fetched data reaches the playing time."""
        playing = self._playing()
        return playing is not None and self._buffer.covered <= playing

    def _sample(self, wait: float | None, starved: bool, printed: bool) -> None:
        playing = self._buffer.playing
        due = self._buffer.due_rows(playing) if self.stats.enabled else 0
        future = len(self._buffer) - due
        ahead = 0.0 if playing is None else max(self._buffer.covered - playing, 0.0) * self._pace()
        quiet = wait is not None and due == 0 and future > 0 and not printed
        self.stats.sample(len(self._buffer), starved, due=due, future_s=ahead, idle_future=quiet)

    def _stall_note(self) -> None:
        """Tell once per stall that the player waits on the fetcher, not on a quiet stretch of data."""
        playing = self._playing()
        if playing is not None and not self._stalled and self._buffer.covered <= playing:
            self._stalled = True
            _note("buffer empty, waiting for data")

    def _lag_note(self) -> None:
        if self._now() < self._next_lag:
            return
        self._next_lag += LAG_LINE_S
        if self._position is None or not self._slowdown.active:
            return
        behind = self._clock.server_now() - self._position
        slip = max(behind - self._clock.delay_s, 0)
        _note(
            f"replay lag +{_span_text(slip)} (playing {_clock_text(self._position, self._tz)}, "
            f"{_span_text(behind)} behind now, started {_span_text(self._clock.delay_s)} behind"
            f"{self._reset_text()})",
            tty_only=True,
        )

    def _reset_text(self) -> str:
        if not self._resets:
            return ""
        return f", {self._resets} reset{'s' if self._resets > 1 else ''}"

    def run(self, poll: Callable[[], None]) -> None:
        """Play until ``poll`` raises; it runs once per loop."""
        planned = 0.0
        while True:
            poll()
            began = self._now()
            before = self.stats.lines
            wait = self.step()
            self._buffer.playing = self._playing()
            starved = wait is None and self._starved()
            printed = self.stats.lines > before
            self._sample(wait, starved, printed)
            self._watch_stall(began, wait, printed)
            self.stats.observe(self._buffer.lock_wait, self._buffer.backpressure)
            self.stats.fetch_state(self._buffer.fetched_rows, self._buffer.cap_hit)
            self._buffer.cap_hit = False
            self.stats.report(self._buffer.skipped)
            flushing = self._now()
            _idle_pending(self._formatter)
            self.stats.timed(
                slip=max(began - planned, 0.0) if planned else 0.0, flush=self._now() - flushing
            )
            self._lag_note()
            if self._legend is not None:
                self._legend()
            if wait is None:
                self._buffer.idle_ticks += 1
                self._stall_note()
                waiting = self._now()
                self._idle(SLICE_S)
                if starved:
                    self.stats.waited(self._now() - waiting)
                planned = 0.0
            else:
                planned = self._now() + min(wait, SLICE_S)
                self._sleep(min(wait, SLICE_S))

    def _watch_stall(self, now: float, wait: float | None, printed: bool) -> None:
        """Send ``cli.stall`` when an adaptive replay printed nothing for over ``STALL_S`` seconds."""
        if not self.stats.enabled or not self._slowdown.adaptive:
            return
        if printed:
            if self._stall is not None:
                tracing.mark(
                    "cli.stall",
                    **self._stall,
                    stall_end=round(time.time(), 3),
                    stall_s=round(now - self._last_print, 3),
                )
                self._stall = None
            self._last_print = now
            return
        if self._stall is None and now - self._last_print > STALL_S:
            buffer = self._buffer
            playing = self._playing()
            nxt = buffer.peek_stamp()
            self._stall = {
                "stall_start": round(time.time() - (now - self._last_print), 3),
                "buffer_depth": len(buffer),
                "next_row_ts": nxt,
                "playing_ts": playing,
                "now_ts": round(self._clock.server_now(), 3),
                "fetcher_state": buffer.fetcher_state,
                "purge_pending": self._skip is not None,
                "deadline_in_s": None if wait is None else round(wait, 3),
                "due_rows": buffer.due_rows(playing),
            }


def run_replay(
    client: ChClient,
    *,
    source: Replay,
    formatter: Formatter,
    clock: ReplayClock,
    slowdown: Slowdown,
    interval: float,
    tz: str,
    table: bool,
    row_transform: Callable[[RowSet], RowSet] | None = None,
    legend: Callable[[], None] | None = None,
    pair_window: float | None = None,
    pair: bool = True,
    collapse: bool = False,
    slice_s: float | None = DEFAULT_SLICE_S,
    skip_note_every: float = DEFAULT_SKIP_NOTE_S,
    buffer_s: float | None = None,
    max_lag: float | None = None,
    query_timeout: float | None = QUERY_TIMEOUT_S,
    reconnect_cap: float | None = None,
) -> None:
    """Fetch the replay on a daemon thread and play it here until interrupted.

    ``max_lag`` is the lag that triggers a jump to current data; unset, it is
    ``DEFAULT_MAX_LAG_S`` if adaptive, else off. 0 is off.
    """
    buffer = Buffer(purge=slowdown.adaptive, tz=tz)
    lag = max_lag if max_lag is not None else (DEFAULT_MAX_LAG_S if slowdown.adaptive else 0.0)
    fetcher = Fetcher(
        client,
        source,
        buffer,
        clock=clock,
        window_s=interval,
        row_transform=row_transform,
        pairer=None
        if pair_window is None
        else FlowPairer(window_s=pair_window, pair=pair, collapse=collapse),
        slice_s=slice_s,
        pace=1.0 if slowdown.adaptive else slowdown.value,
        buffer_s=buffer_s,
        rate=slowdown.value if slowdown.adaptive else None,
        max_lag=lag,
        query_timeout=query_timeout,
        reconnect_cap=reconnect_cap,
    )
    player = Player(
        buffer,
        formatter,
        slowdown=slowdown,
        clock=clock,
        tz=tz,
        marker=skip_marker(table),
        idle=buffer.wait_for_rows,
        legend=legend,
        skip_every=skip_note_every,
        max_lag=lag,
    )
    stop = threading.Event()

    def work() -> None:
        try:
            while not stop.is_set():
                delay = fetcher.step()
                if delay > 0:
                    stop.wait(delay)
        except BaseException as exc:
            fetcher.error = exc
            buffer.wake()

    def poll() -> None:
        if fetcher.error is not None:
            raise fetcher.error

    tracing.finish_command()
    threading.Thread(target=work, daemon=True).start()
    try:
        player.run(poll)
    except KeyboardInterrupt:
        _flush_pending(formatter)
        _announce_interrupt()
        raise
    finally:
        stop.set()
        player.flush_skip()
        player.stats.report(buffer.skipped, force=True)
        client.close()
        if buffer.skipped:
            print(f"replay skipped {buffer.skipped} rows in total", file=sys.stderr, flush=True)
