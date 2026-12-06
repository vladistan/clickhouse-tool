"""The one shared execute step used by every data verb.

Verb modules stay glue: no SQL text, no retry logic, no error tables.
"""

from __future__ import annotations

import math
import os
import sys
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import CancelledError, Future
from concurrent.futures import wait as wait_for
from datetime import UTC, datetime

from clickhouse_tool.core import tracing
from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.errors import ClickhouseToolError, QueryTimeout, UnsupportedFilterError
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement, TimeSlice
from clickhouse_tool.formatters import Formatter
from clickhouse_tool.formatters.base import PendingLines
from clickhouse_tool.formatters.cells import DIM_OFF, DIM_ON, dim
from clickhouse_tool.formatters.json import JsonFormatter
from clickhouse_tool.formatters.toon import ToonFormatter
from clickhouse_tool.query.builder import (
    CURSOR_COLUMN,
    FOLLOW_BATCH_LIMIT,
    METRIC_COUNT_CAP,
    METRIC_CURSOR_COLUMN,
    build_container_preflight,
    build_logs_since,
    build_logs_since_arrival,
    build_metric_count_since,
    build_metric_values_since,
)
from clickhouse_tool.query.intents import LogsIntent, MetricQuery, MetricSource

# A sub-slot is never shorter than 0.1s.
MAX_SLOTS_PER_SECOND = 10

# A follow poll query slower than this prints a marker line before its rows.
SLOW_QUERY_S = 10.0
# While a poll runs, held lines are checked this often (seconds).
IDLE_TICK_S = 0.25


def run_statement(
    client: ChClient,
    statement: SqlStatement,
    formatter: Formatter,
    *,
    table: str | None = None,
    row_transform: Callable[[RowSet], RowSet] | None = None,
) -> None:
    """Run the preflight decision if asked for, then render ``statement`` to stdout.

    ``row_transform`` rewrites the buffered result before formatting,
    never the streaming path. Closes ``client`` on every exit path.
    """
    try:
        if statement.meta.get("container_preflight_required"):
            _run_container_preflight(client, statement, table)
        if formatter.streaming:
            blocks = _stream_blocks(client, statement)
            if row_transform is not None:
                blocks = map(row_transform, blocks)
            for line in formatter.format_stream(blocks):
                print(line)
        else:
            rows = client.execute(statement)
            if row_transform is not None:
                rows = row_transform(rows)
            _print_result(formatter, rows)
    finally:
        client.close()


def _print_result(formatter: Formatter, rows: RowSet) -> None:
    """Print one buffered result; an empty table also gets ``no rows`` on stderr."""
    for line in formatter.format(rows):
        print(line)
    _flush_pending(formatter)
    if not rows.rows and not isinstance(formatter, JsonFormatter | ToonFormatter):
        sys.stdout.flush()
        print("no rows", file=sys.stderr)


# The newest slice of a sliced search; a window no longer than this needs one query.
FIRST_SLICE_S = 3600
# Slices start on multiples of this, and none is asked to be shorter.
MIN_SLICE_S = 300
# A slice aims to run this long at most, and under a quarter of the query timeout.
SLICE_TARGET_S = 15.0
# The most a slice widens over the one before it.
SLICE_GROWTH = 4.0
# A search running this long reports its progress on a terminal.
PROGRESS_AFTER_S = 3.0


class _NewestFirst:
    """Reads a window one slice at a time, newest first, until ``limit`` rows are in.

    A slice widens or narrows toward ``target`` seconds. One that hits the server time limit is halved.
    """

    def __init__(
        self,
        client: ChClient,
        build: Callable[[TimeSlice], SqlStatement],
        formatter: Formatter,
        limit: int,
        target: float,
        clock: Callable[[], float],
    ) -> None:
        self._client = client
        self._build = build
        self._formatter = formatter
        self._limit = limit
        self._target = target
        self._clock = clock
        self._columns: tuple[ColumnMeta, ...] = ()
        self.rows: list[tuple[object, ...]] = []
        # Every row from this epoch second to now is in ``rows``.
        self.searched_to: int | None = None

    def result(self) -> RowSet:
        return RowSet(columns=self._columns, rows=tuple(self.rows), row_count=len(self.rows))

    def run(self, now: int, oldest: int) -> None:
        began = self._clock()
        end, span = now, FIRST_SLICE_S
        ceiling: int | None = None
        while True:
            start = _slice_start(end, span, oldest)
            piece = TimeSlice(start, end, end == now, self._limit - len(self.rows))
            asked = self._clock()
            try:
                found = self._client.execute(self._build(piece))
            except QueryTimeout:
                span = max((end - start) // 2, MIN_SLICE_S)
                if _slice_start(end, span, oldest) == start:
                    raise
                ceiling = span
                _note_progress("query hit the time limit, retrying with a shorter slice")
                continue
            took = self._clock() - asked
            self._take(found, start)
            if len(self.rows) >= self._limit or start <= oldest:
                return
            if took < self._target / SLICE_GROWTH:
                ceiling = None
            span = _next_span(end - start, took, self._target)
            if ceiling is not None:
                span = min(span, ceiling)
            end = start
            if self._clock() - began >= PROGRESS_AFTER_S:
                _note_progress(
                    f"searched back to {_utc_text(start)}: {len(self.rows)} of {self._limit} rows, "
                    "Ctrl-C stops and keeps them"
                )

    def _take(self, found: RowSet, start: int) -> None:
        self._columns = found.columns
        self.rows.extend(found.rows)
        self.searched_to = start
        if self._formatter.streaming and found.rows:
            _emit_batch(self._formatter.format(found))


def _slice_start(end: int, span: int, oldest: int) -> int:
    """The start of a slice of at least ``span`` seconds before ``end``, within the window."""
    return max((end - span) // MIN_SLICE_S * MIN_SLICE_S, oldest)


def _next_span(span: int, took: float, target: float) -> int:
    """Scale ``span`` toward a query of ``target`` seconds, by 1/4 to 4 times."""
    factor = min(max(target / max(took, 0.001), 1 / SLICE_GROWTH), SLICE_GROWTH)
    return max(int(span * factor), MIN_SLICE_S)


def _utc_text(epoch: int) -> str:
    return f"{datetime.fromtimestamp(epoch, UTC):%Y-%m-%d %H:%M:%S} UTC"


def _note_progress(text: str) -> None:
    """Print a dim status line on stderr, for a terminal only."""
    if sys.stderr.isatty():
        styled = not os.environ.get("NO_COLOR")
        print(dim(text, styled), file=sys.stderr, flush=True)


def _keep_partial(search: _NewestFirst, formatter: Formatter) -> None:
    """Print the rows of an unfinished search and say on stderr how far back it is complete."""
    if search.rows and not formatter.streaming:
        _print_result(formatter, search.result())
    sys.stdout.flush()
    reached = "no slice finished"
    if search.searched_to is not None:
        reached = f"{len(search.rows)} rows, complete back to {_utc_text(search.searched_to)}"
    print(f"incomplete result: {reached}", file=sys.stderr, flush=True)


def run_newest_first(
    client: ChClient,
    *,
    bounds: SqlStatement,
    build: Callable[[TimeSlice], SqlStatement],
    formatter: Formatter,
    limit: int,
    query_timeout: float,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Render the newest ``limit`` rows of a long window, read in slices, one query at a time.

    ``bounds`` returns the window's end and start. Ctrl-C or an error keeps the rows found.
    """
    target = SLICE_TARGET_S
    if query_timeout > 0:
        target = min(target, query_timeout / SLICE_GROWTH)
    search = _NewestFirst(client, build, formatter, limit, target, clock)
    try:
        now, oldest = (int(str(value)) for value in client.execute(bounds).rows[0])
        search.run(now, oldest)
    except KeyboardInterrupt:
        _announce_interrupt()
        _keep_partial(search, formatter)
        raise
    except ClickhouseToolError:
        if search.searched_to is not None:
            _keep_partial(search, formatter)
        raise
    else:
        if not formatter.streaming:
            _print_result(formatter, search.result())
    finally:
        client.close()


def _flush_pending(formatter: Formatter) -> None:
    """Print the lines a formatter still holds back; most hold none."""
    if isinstance(formatter, PendingLines):
        _emit_batch(formatter.flush())


def _idle_pending(formatter: Formatter) -> None:
    """Print the held lines that waited long enough."""
    if isinstance(formatter, PendingLines):
        _emit_batch(formatter.idle())


def _run_container_preflight(client: ChClient, statement: SqlStatement, table: str | None) -> None:
    container = statement.params.get("container")
    if container is None or table is None:
        return
    preflight = build_container_preflight(str(container), table)
    result = client.execute(preflight)
    key_exists = bool(result.rows[0][0]) if result.rows else False
    if not key_exists:
        raise UnsupportedFilterError(f"container key '{container}' not found in the last 24h")


def _stream_blocks(client: ChClient, statement: SqlStatement) -> Iterator[RowSet]:
    """Wrap each streamed row in its own one-row RowSet.

    Names come from ``statement.meta["column_names"]`` when known
    statically, else from the client's result metadata; positional
    placeholders are the last resort.
    """
    column_names = statement.meta.get("column_names")
    for row in client.stream(statement):
        if column_names is None:
            column_names = getattr(client, "stream_columns", None)
        names = (
            column_names if column_names is not None else tuple(f"col{i}" for i in range(len(row)))
        )
        columns = tuple(ColumnMeta(name=name, ch_type="") for name in names)
        yield RowSet(columns=columns, rows=(row,), row_count=1)


def _log_poller(
    intent: LogsIntent | None, table: str, arrival: bool, has_inserted_at: bool | None
) -> Callable[[tuple[str, ...]], SqlStatement]:
    if intent is None:
        raise TypeError("run_follow needs an intent or a build_poll")

    def build(at: tuple[str, ...]) -> SqlStatement:
        if arrival:
            return build_logs_since_arrival(intent, table, (at[0], at[1]))
        return build_logs_since(intent, table, at[0], has_inserted_at)

    return build


# A poll that starts this many seconds after its schedule is tagged late.
LATE_POLL_S = 1.0

Polled = tuple[RowSet, float, float, tracing.Trace]


def _trace_cursor(trace: tracing.Trace, cursor: tuple[str, ...]) -> None:
    """Record the cursor's time as epoch seconds; text that is no time is left out."""
    try:
        trace.data("cursor_epoch", _stamp_seconds(cursor[0]))
    except (ValueError, IndexError):
        return


def run_follow(
    client: ChClient,
    *,
    intent: LogsIntent | None = None,
    table: str = "",
    formatter: Formatter,
    since: str | tuple[str, ...],
    poll_interval: float = 2.0,
    arrival: bool = False,
    has_inserted_at: bool | None = None,
    row_transform: Callable[[RowSet], RowSet] | None = None,
    pace: bool = False,
    sleep: Callable[[float], None] | None = None,
    clock: Callable[[], float] | None = None,
    build_poll: Callable[[tuple[str, ...]], SqlStatement] | None = None,
    legend: Callable[[], None] | None = None,
) -> None:
    """Poll for rows after ``since`` and print each batch until interrupted.

    ``build_poll`` maps a cursor to a statement. ``pace`` spreads a batch over the interval.
    Every poll ends with a ``legend`` call.
    """
    replay_sleep = sleep or time.sleep
    clock = clock or time.monotonic
    stop = threading.Event()
    wait: Callable[[float], object] = sleep or stop.wait
    cursor: tuple[str, ...] = (since,) if isinstance(since, str) else since

    build = build_poll or _log_poller(intent, table, arrival, has_inserted_at)

    def fetch(statement: SqlStatement, start_at: float) -> Polled:
        """Worker: wait until ``start_at``, run the query, return it with its start and duration."""
        trace = tracing.begin("cli.poll", "clickhouse-tool poll", poll_interval_s=poll_interval)
        try:
            with trace.bind():
                if start_at > clock():
                    with tracing.span("cli.sleep"):
                        wait(start_at - clock())
                if stop.is_set():
                    trace.drop()
                    raise CancelledError
                began = clock()
                if start_at:
                    late = began - start_at
                    trace.data("late_s", round(late, 3))
                    trace.tag("late_poll", late > LATE_POLL_S)
                with tracing.span("cli.query"):
                    rows = client.execute(statement)
                took = clock() - began
        except BaseException:
            trace.fail()
            trace.finish()
            raise
        return rows, began, took, trace

    def submit(statement: SqlStatement, start_at: float) -> Future[Polled]:
        """Run ``fetch`` on a daemon thread, so an interrupted exit never waits for the query."""
        future: Future[Polled] = Future()

        def work() -> None:
            try:
                future.set_result(fetch(statement, start_at))
            except BaseException as exc:
                future.set_exception(exc)

        threading.Thread(target=work, daemon=True).start()
        return future

    tracing.finish_command()
    try:
        statement = build(cursor)
        if statement.meta.get("container_preflight_required"):
            _run_container_preflight(client, statement, table)
        future = submit(statement, 0.0)
        previous: float | None = None
        printed_at: float | None = None
        while True:
            ticks = 0
            while not wait_for([future], timeout=IDLE_TICK_S)[0]:
                ticks += 1
                _idle_pending(formatter)
            rows, began, took, trace = future.result()
            try:
                with trace.bind():
                    trace.data("rows_fetched", rows.row_count)
                    trace.data("idle_ticks", ticks)
                    trace.data("query_s", round(took, 3))
                    if previous is not None:
                        trace.data("since_last_poll_s", round(began - previous, 3))
                    previous = began
                    if legend is not None:
                        legend()
                    if rows.row_count:
                        cursor, visible = _split_cursor(rows)
                        _trace_cursor(trace, cursor)
                    stamps = None
                    if rows.row_count and pace and not _is_full_batch(rows):
                        stamps = _event_seconds(rows)
                    start_at = 0.0 if _is_full_batch(rows) else began + poll_interval
                    future = submit(build(cursor), start_at)
                    _report_slow_query(took)
                    if rows.row_count:
                        if row_transform is not None:
                            visible = row_transform(visible)
                        with tracing.span("cli.render") as render:
                            if stamps is None:
                                lines = list(formatter.format(visible))
                                render.data("lines", len(lines))
                                trace.data("rows_printed", len(lines))
                                _emit_batch(lines)
                            else:
                                _emit_paced(formatter, visible, stamps, poll_interval, replay_sleep)
                        shown = clock()
                        if printed_at is not None:
                            trace.data("print_gap_s", round(shown - printed_at, 3))
                        printed_at = shown
                    _idle_pending(formatter)
                    waiting = getattr(formatter, "waiting", None)
                    if waiting is not None:
                        trace.data("pair_queue", waiting)
            except BaseException:
                trace.fail()
                raise
            finally:
                trace.finish()
    except KeyboardInterrupt:
        _flush_pending(formatter)
        _announce_interrupt()
        raise
    finally:
        stop.set()
        client.close()


def _print_marker(text: str) -> None:
    """Print a status line: on stdout for a terminal, else stderr to keep piped data clean."""
    stream = sys.stdout if sys.stdout.isatty() else sys.stderr
    print(text, file=stream, flush=True)


def _announce_interrupt() -> None:
    """Acknowledge Ctrl-C on stderr at once; dim on a terminal unless ``NO_COLOR`` is set."""
    text = "\n^C received, exiting..."
    if sys.stderr.isatty() and not os.environ.get("NO_COLOR"):
        text = f"{DIM_ON}{text}{DIM_OFF}"
    print(text, file=sys.stderr, flush=True)


def _report_slow_query(took: float) -> None:
    """Mark a slow poll query with :func:`_print_marker`."""
    if took > SLOW_QUERY_S:
        _print_marker(f"***** query slow: {round(took)}s *****")


def pace_schedule(
    stamps: Sequence[float],
    interval: float,
    max_slots: int = MAX_SLOTS_PER_SECOND,
) -> list[tuple[float, list[int]]]:
    """Plan a replay of rows by event time ``stamps``, as ``(delay, row indexes)``.

    Rows group by whole second; one or two print at its start, more split up.
    Nothing prints after ``interval``.
    """
    if not stamps:
        return []
    base = math.floor(stamps[0])
    last_second = max(math.ceil(interval) - 1, 0)
    buckets: dict[int, list[int]] = {}
    offset = 0
    for i, stamp in enumerate(stamps):
        offset = max(offset, min(max(math.floor(stamp) - base, 0), last_second))
        buckets.setdefault(offset, []).append(i)
    plan: list[tuple[float, list[int]]] = []
    previous = 0.0
    for second, indexes in buckets.items():
        slots = len(indexes) if len(indexes) <= 2 else min(len(indexes), max_slots)
        if len(indexes) <= 2:
            groups = [indexes]
        else:
            size, extra = divmod(len(indexes), slots)
            bounds = [k * size + min(k, extra) for k in range(slots + 1)]
            groups = [indexes[bounds[k] : bounds[k + 1]] for k in range(slots)]
        for k, group in enumerate(groups):
            at = min(second + k / slots, interval)
            plan.append((round(at - previous, 6), group))
            previous = at
    return plan


def _event_seconds(rows: RowSet, column: str = CURSOR_COLUMN) -> list[float] | None:
    """Epoch seconds of each row's time, read off the cursor ``column``."""
    idx = next((i for i, col in enumerate(rows.columns) if col.name == column), None)
    if idx is None:
        return None
    try:
        return [_stamp_seconds(str(row[idx])) for row in rows.rows]
    except ValueError:
        return None


def _stamp_seconds(text: str) -> float:
    """Epoch seconds of a cursor value: plain digits are epoch seconds, else UTC text."""
    if text.isdigit():
        return float(text)
    return datetime.fromisoformat(text[:26]).replace(tzinfo=UTC).timestamp()


def _emit_paced(
    formatter: Formatter,
    rows: RowSet,
    stamps: Sequence[float],
    interval: float,
    sleep: Callable[[float], None],
) -> float:
    """Print ``rows`` on the :func:`pace_schedule` timetable; return the seconds waited."""
    elapsed = 0.0
    for delay, indexes in pace_schedule(stamps, interval):
        if delay > 0:
            sleep(delay)
            elapsed += delay
        chunk = RowSet(
            columns=rows.columns,
            rows=tuple(rows.rows[i] for i in indexes),
            row_count=len(indexes),
        )
        _emit_batch(formatter.format(chunk))
    return elapsed


def _split_cursor(rows: RowSet) -> tuple[tuple[str, ...], RowSet]:
    """Read every ``__cursor*`` column off the last row, then drop those columns."""
    idx = [i for i, col in enumerate(rows.columns) if col.name.startswith("__cursor")]
    # arrival cursor is (InsertedAt, Timestamp); the builders project them in that order
    cursor = tuple(str(rows.rows[-1][i]) for i in idx)
    keep = [i for i in range(len(rows.columns)) if i not in idx]
    visible = RowSet(
        columns=tuple(rows.columns[i] for i in keep),
        rows=tuple(tuple(row[i] for i in keep) for row in rows.rows),
        row_count=rows.row_count,
    )
    return cursor, visible


def _emit_batch(lines: Iterable[str]) -> None:
    """Print one poll's lines and flush, so a pipe reader sees them now."""
    for line in lines:
        print(line)
    sys.stdout.flush()


def _is_full_batch(rows: RowSet) -> bool:
    return rows.row_count >= FOLLOW_BATCH_LIMIT


def _sleep_when_caught_up(
    rows: RowSet, poll_interval: float, sleep: Callable[[float], None] | None = None
) -> None:
    """A full batch means more rows are waiting: poll again at once."""
    if not _is_full_batch(rows):
        (sleep or time.sleep)(poll_interval)


def _advance_cursor(rows: RowSet, cursor_column: str = CURSOR_COLUMN) -> tuple[str, RowSet]:
    """Read the full-precision cursor off the last row, then strip that column."""
    idx = next(i for i, col in enumerate(rows.columns) if col.name == cursor_column)
    cursor = str(rows.rows[-1][idx])
    visible_columns = tuple(col for col in rows.columns if col.name != cursor_column)
    visible_rows = tuple(row[:idx] + row[idx + 1 :] for row in rows.rows)
    return cursor, RowSet(columns=visible_columns, rows=visible_rows, row_count=rows.row_count)


def run_metric_follow(
    client: ChClient,
    *,
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    formatter: Formatter,
    since: str,
    attrs: bool = True,
    poll_interval: float = 2.0,
    max_per_poll: int | None = None,
    sleep: Callable[[float], None] | None = None,
) -> None:
    """Poll for new metric datapoints after ``since``, oldest first. See :func:`run_follow`.

    ``max_per_poll`` shows only each poll's newest rows, notes the skipped count and jumps the cursor to the newest.
    """
    tracing.finish_command()
    try:
        cursor = since
        while True:
            statement = build_metric_values_since(query, sources, cursor, attrs, max_per_poll)
            rows = client.execute(statement)
            if max_per_poll is None:
                if rows.row_count:
                    cursor, visible = _advance_cursor(rows, METRIC_CURSOR_COLUMN)
                    _emit_batch(formatter.format(visible))
                _sleep_when_caught_up(rows, poll_interval, sleep)
                continue
            if rows.row_count:
                oldest_first = RowSet(
                    columns=rows.columns, rows=rows.rows[::-1], row_count=rows.row_count
                )
                before = cursor
                cursor, visible = _advance_cursor(oldest_first, METRIC_CURSOR_COLUMN)
                _emit_batch(formatter.format(visible))
                if rows.row_count >= max_per_poll:
                    _note_skipped_rows(client, query, sources, before, rows.row_count)
            (sleep or time.sleep)(poll_interval)
    except KeyboardInterrupt:
        _announce_interrupt()
        raise
    finally:
        client.close()


def _note_skipped_rows(
    client: ChClient,
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    since: str,
    shown: int,
) -> None:
    """Print how many rows after ``since`` were not shown; the count stops at the cap."""
    total = client.execute(build_metric_count_since(query, sources, since)).rows[0][0]
    if total <= shown:
        return
    more = f"{METRIC_COUNT_CAP}+" if total > METRIC_COUNT_CAP else str(total - shown)
    text = f"… {more} more rows not shown (narrow with --host/--service/--kind or a metric name)"
    _print_marker(f"{DIM_ON}{text}{DIM_OFF}" if sys.stdout.isatty() else text)


def _clear_screen() -> None:
    sys.stdout.write("\x1b[2J\x1b[H")


def run_latest_follow(
    client: ChClient,
    *,
    statement: SqlStatement,
    formatter: Formatter,
    window: str,
    interval: float,
    table: bool = True,
    tty: bool | None = None,
    sleep: Callable[[float], None] | None = None,
    clock: Callable[[], float] | None = None,
    clear: Callable[[], None] | None = None,
) -> None:
    """Re-run ``statement`` every ``interval`` seconds and redraw it until interrupted.

    A table gets an ``updated`` header; a terminal clears first, a pipe gets blank-line-separated blocks.
    """
    pause = sleep or time.sleep
    now = clock or time.monotonic
    on_tty = sys.stdout.isatty() if tty is None else tty
    first = True
    tracing.finish_command()
    try:
        while True:
            began = now()
            rows = client.execute(statement)
            took = now() - began
            if table and on_tty:
                (clear or _clear_screen)()
            elif table and not first:
                print()
            first = False
            if table:
                stamp = datetime.now(UTC).strftime("%H:%M:%S")
                print(f"updated {stamp} UTC, {rows.row_count} series, window {window}")
            _emit_batch(formatter.format(rows))
            _report_slow_query(took)
            pause(max(0.0, interval - took))
    except KeyboardInterrupt:
        _announce_interrupt()
        raise
    finally:
        client.close()
