"""Tests for the shared execute step: preflight decision, dispatch, cleanup."""

from __future__ import annotations

import os
import select
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import ClassVar

import pytest

from clickhouse_tool.cli.runner import pace_schedule, run_follow, run_statement
from clickhouse_tool.core.errors import UnsupportedFilterError
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters import get_formatter
from clickhouse_tool.query.builder import (
    ARRIVAL_CURSOR_COLUMN,
    CURSOR_COLUMN,
    FOLLOW_BATCH_LIMIT,
    build_container_preflight,
)
from clickhouse_tool.query.intents import Filters, LogsIntent

pytestmark = pytest.mark.unit


def make_rowset(columns: list[str], rows: list[tuple[object, ...]]) -> RowSet:
    return RowSet(
        columns=tuple(ColumnMeta(name=c, ch_type="String") for c in columns),
        rows=tuple(rows),
        row_count=len(rows),
    )


def empty_rowset() -> RowSet:
    return RowSet(columns=(), rows=(), row_count=0)


class FakeChClient:
    """A minimal in-memory ChClient double, local to these tests."""

    def __init__(
        self, responses: dict[str, RowSet] | None = None, raises: Exception | None = None
    ) -> None:
        self._responses = responses or {}
        self._raises = raises
        self.closed = False

    def ping(self) -> None:  # pragma: no cover
        pass

    def execute(self, statement: SqlStatement) -> RowSet:
        if self._raises is not None:
            raise self._raises
        return self._responses.get(statement.sql, empty_rowset())

    def stream(self, statement: SqlStatement) -> Iterator[tuple[object, ...]]:
        if self._raises is not None:
            raise self._raises
        rowset = self._responses.get(statement.sql, empty_rowset())
        yield from rowset.rows

    def close(self) -> None:
        self.closed = True


class _BufferedFormatter:
    streaming: ClassVar[bool] = False

    def __init__(self) -> None:
        self.seen: RowSet | None = None

    def format(self, rows: RowSet) -> Iterator[str]:
        self.seen = rows
        yield "rendered"

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:  # pragma: no cover
        raise AssertionError("buffered formatter must not stream")


class _StreamingFormatter:
    streaming: ClassVar[bool] = True

    def __init__(self) -> None:
        self.blocks: list[RowSet] = []

    def format(self, rows: RowSet) -> Iterator[str]:  # pragma: no cover
        raise AssertionError("streaming formatter must not buffer")

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:
        for block in blocks:
            self.blocks.append(block)
            yield "line"


def _statement_without_preflight() -> SqlStatement:
    return SqlStatement(sql="SELECT 1", params={})


def test_statement_without_preflight_flag_runs_straight_through() -> None:
    client = FakeChClient(responses={"SELECT 1": make_rowset(["a"], [(1,)])})
    formatter = _BufferedFormatter()
    run_statement(client, _statement_without_preflight(), formatter)
    assert formatter.seen is not None
    assert client.closed is True


def test_preflight_missing_container_key_raises_unsupported_filter() -> None:
    table = "otel.otel_logs"
    preflight = build_container_preflight("nginx", table)
    client = FakeChClient(
        responses={preflight.sql: make_rowset(["key_exists", "last_seen"], [(False, None)])}
    )
    statement = SqlStatement(
        sql="SELECT * FROM otel.otel_logs",
        params={"container": "nginx"},
        meta={"container_preflight_required": True},
    )
    formatter = _BufferedFormatter()
    with pytest.raises(UnsupportedFilterError):
        run_statement(client, statement, formatter, table=table)
    assert client.closed is True


def test_preflight_existing_key_proceeds_to_main_query() -> None:
    table = "otel.otel_logs"
    preflight = build_container_preflight("nginx", table)
    main_sql = "SELECT * FROM otel.otel_logs"
    client = FakeChClient(
        responses={
            preflight.sql: make_rowset(["key_exists", "last_seen"], [(True, "2026-01-01")]),
            main_sql: make_rowset(["a"], [(1,)]),
        }
    )
    statement = SqlStatement(
        sql=main_sql, params={"container": "nginx"}, meta={"container_preflight_required": True}
    )
    formatter = _BufferedFormatter()
    run_statement(client, statement, formatter, table=table)
    assert formatter.seen is not None
    assert formatter.seen.rows == ((1,),)


def test_streaming_formatter_drives_the_streaming_client_path() -> None:
    class _StreamOnlyClient(FakeChClient):
        def execute(self, statement: SqlStatement) -> RowSet:  # pragma: no cover
            raise AssertionError("streaming path must not call execute")

    client = _StreamOnlyClient(responses={"SELECT 1": make_rowset(["a", "b"], [(1, 2), (3, 4)])})
    formatter = _StreamingFormatter()
    statement = SqlStatement(sql="SELECT 1", params={}, meta={"column_names": ("a", "b")})
    run_statement(client, statement, formatter)
    assert [block.rows for block in formatter.blocks] == [((1, 2),), ((3, 4),)]
    assert [c.name for c in formatter.blocks[0].columns] == ["a", "b"]


def test_buffered_formatter_drives_the_single_shot_path() -> None:
    class _ExecuteOnlyClient(FakeChClient):
        def stream(
            self, statement: SqlStatement
        ) -> Iterator[tuple[object, ...]]:  # pragma: no cover
            raise AssertionError("buffered path must not call stream")

    client = _ExecuteOnlyClient(responses={"SELECT 1": make_rowset(["a"], [(1,)])})
    formatter = _BufferedFormatter()
    run_statement(client, _statement_without_preflight(), formatter)
    assert formatter.seen is not None


def test_connection_closes_on_success() -> None:
    client = FakeChClient(responses={"SELECT 1": empty_rowset()})
    run_statement(client, _statement_without_preflight(), _BufferedFormatter())
    assert client.closed is True


def test_connection_closes_on_failure() -> None:
    client = FakeChClient(raises=RuntimeError("boom"))
    with pytest.raises(RuntimeError):
        run_statement(client, _statement_without_preflight(), _BufferedFormatter())
    assert client.closed is True


def _no_sleep(_seconds: float) -> None:
    pass


class _StopFollow(Exception):
    """Ends the infinite poll loop in tests without a real sleep/cluster."""


class _UnusedClientMethods:
    """The ChClient members that follow-mode never calls; they fill out the protocol."""

    def ping(self) -> None:  # pragma: no cover
        raise AssertionError("follow mode must not ping")

    def stream(self, statement: SqlStatement) -> Iterator[tuple[object, ...]]:  # pragma: no cover
        raise AssertionError("follow mode must not stream")


class _SequencedClient(_UnusedClientMethods):
    """A ChClient double that returns one canned RowSet per call, then stops the loop."""

    def __init__(self, responses: list[RowSet]) -> None:
        self._responses = list(responses)
        self.calls = 0
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.calls += 1
        if not self._responses:
            raise _StopFollow
        return self._responses.pop(0)

    def close(self) -> None:
        self.closed = True


def test_run_follow_strips_the_hidden_cursor_column_from_narrow_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    batch = make_rowset(
        ["ts", "host", CURSOR_COLUMN],
        [("2026-01-01 00:00:00", "h1", "2026-01-01 00:00:00.123456")],
    )
    client = _SequencedClient([batch])
    formatter = _BufferedFormatter()
    intent = LogsIntent(filters=Filters())

    with pytest.raises(_StopFollow):
        run_follow(
            client,
            intent=intent,
            table="otel.otel_logs",
            formatter=formatter,
            since="2025-01-01 00:00:00",
            sleep=_no_sleep,
        )

    assert formatter.seen is not None
    assert [c.name for c in formatter.seen.columns] == ["ts", "host"]
    assert formatter.seen.rows == (("2026-01-01 00:00:00", "h1"),)
    assert client.closed is True


def test_run_follow_advances_the_cursor_from_the_last_row(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    seen_since: list[object] = []
    original_execute = _SequencedClient.execute

    def _tracking_execute(self: _SequencedClient, statement: SqlStatement) -> RowSet:
        seen_since.append(statement.params["since"])
        return original_execute(self, statement)

    monkeypatch.setattr(_SequencedClient, "execute", _tracking_execute)
    batch = make_rowset(
        ["ts", CURSOR_COLUMN],
        [("a", "cursor-1"), ("b", "cursor-2")],
    )
    client = _SequencedClient([batch])
    formatter = _BufferedFormatter()
    intent = LogsIntent(filters=Filters())

    with pytest.raises(_StopFollow):
        run_follow(
            client,
            intent=intent,
            table="otel.otel_logs",
            formatter=formatter,
            since="start",
            sleep=_no_sleep,
        )

    assert seen_since == ["start", "cursor-2"]


def test_run_follow_wide_projection_also_strips_the_hidden_cursor_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Timestamp through Python's datetime loses precision, so --full
    needs the same string cursor as narrow mode, not its own column."""
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    batch = make_rowset(
        ["Timestamp", "Body", CURSOR_COLUMN],
        [("2026-01-01 00:00:00.5", "hello", "2026-01-01 00:00:00.500000001")],
    )
    client = _SequencedClient([batch])
    formatter = _BufferedFormatter()
    intent = LogsIntent(filters=Filters(), full=True)

    with pytest.raises(_StopFollow):
        run_follow(
            client,
            intent=intent,
            table="otel.otel_logs",
            formatter=formatter,
            since="start",
            sleep=_no_sleep,
        )

    assert formatter.seen is not None
    assert [c.name for c in formatter.seen.columns] == ["Timestamp", "Body"]


def test_run_follow_skips_formatting_on_an_empty_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    client = _SequencedClient([empty_rowset()])
    formatter = _BufferedFormatter()
    intent = LogsIntent(filters=Filters())

    with pytest.raises(_StopFollow):
        run_follow(
            client,
            intent=intent,
            table="otel.otel_logs",
            formatter=formatter,
            since="start",
            sleep=_no_sleep,
        )

    assert formatter.seen is None


def test_run_follow_runs_container_preflight_once_before_the_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    table = "otel.otel_logs"
    preflight = build_container_preflight("nginx", table)
    client = FakeChClient(
        responses={preflight.sql: make_rowset(["key_exists", "last_seen"], [(False, None)])}
    )
    intent = LogsIntent(filters=Filters(container="nginx"))

    with pytest.raises(UnsupportedFilterError):
        run_follow(
            client, intent=intent, table=table, formatter=_BufferedFormatter(), since="start"
        )


def test_run_follow_flushes_stdout_after_each_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    flushes: list[int] = []

    class _Stdout:
        def write(self, _text: str) -> int:
            return 0

        def flush(self) -> None:
            flushes.append(1)

    monkeypatch.setattr(sys, "stdout", _Stdout())
    batch = make_rowset(["ts", CURSOR_COLUMN], [("a", "c1")])
    client = _SequencedClient([batch, batch])

    with pytest.raises(_StopFollow):
        run_follow(
            client,
            intent=LogsIntent(),
            table="otel.otel_logs",
            formatter=_BufferedFormatter(),
            since="s",
            sleep=_no_sleep,
        )

    assert len(flushes) == 2


def test_run_follow_catches_up_without_sleeping_after_a_full_batch() -> None:
    full = make_rowset(
        ["ts", CURSOR_COLUMN], [(f"r{i}", f"c{i}") for i in range(FOLLOW_BATCH_LIMIT)]
    )
    short = make_rowset(["ts", CURSOR_COLUMN], [("x", "cx")])
    fake = _FakeTime()
    client = _TimedClient(fake, [full, short])

    with pytest.raises(_StopFollow):
        _follow(client, fake, poll_interval=0.5)

    assert client.starts == [0.0, 0.0, 0.5]
    assert fake.sleeps == [0.5]


_FOLLOW_SCRIPT = """
import sys
from clickhouse_tool.cli import main
from clickhouse_tool.cli.commands import logs as logs_module
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.models import ColumnMeta, RowSet
from clickhouse_tool.query.builder import CURSOR_COLUMN


class EndlessClient:
    def __init__(self):
        self.polls = 0

    def execute(self, statement):
        self.polls += 1
        columns = (ColumnMeta(name="ts", ch_type=""), ColumnMeta(name=CURSOR_COLUMN, ch_type=""))
        rows = tuple((f"row-{self.polls}-{i}", f"cursor-{self.polls}-{i}") for i in range(3))
        return RowSet(columns=columns, rows=rows, row_count=3)

    def close(self):
        pass


logs_module.wiring.load_profile = lambda *_a, **_k: ResolvedProfile()
logs_module.wiring.open_client = lambda _p, **_k: EndlessClient()
logs_module.wiring.resolve_logs_table = lambda _p: "t"
logs_module.probe_columns = lambda _c, _t: frozenset()
sys.argv = ["clickhouse-tool", "logs", "--follow", "-f", "ndjson", "--interval", "INTERVAL"]
main.run()
"""


def _follow_script(tmp_path: Path, interval: str) -> Path:
    script = tmp_path / "follow.py"
    script.write_text(_FOLLOW_SCRIPT.replace("INTERVAL", interval))
    return script


def test_follow_output_reaches_a_pipe_before_the_next_poll(tmp_path: Path) -> None:
    script = _follow_script(tmp_path, "600")
    proc = subprocess.Popen(  # noqa: S603
        [sys.executable, str(script)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=_sentry_off(),
    )
    try:
        assert proc.stdout is not None
        ready, _, _ = select.select([proc.stdout], [], [], 30)
        assert ready, "first batch did not reach the pipe; stdout is block-buffered"
        assert proc.stdout.readline().startswith(b"{")
    finally:
        proc.kill()
        proc.wait()


def test_follow_piped_into_head_exits_cleanly(tmp_path: Path) -> None:
    script = _follow_script(tmp_path, "0.05")
    result = subprocess.run(  # noqa: S603
        ["/bin/sh", "-c", f'"{sys.executable}" "{script}" | head -5'],
        capture_output=True,
        text=True,
        timeout=60,
        env=_sentry_off(),
        check=False,
    )

    assert result.returncode == 0
    assert len(result.stdout.splitlines()) == 5
    assert "Traceback" not in result.stderr
    assert "BrokenPipe" not in result.stderr


def _sentry_off() -> dict[str, str]:
    return {**os.environ, "CLICKHOUSE_TOOL_SENTRY_DSN": ""}


def test_run_follow_arrival_mode_uses_the_tuple_cursor_and_strips_both_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    seen: list[tuple[object, object]] = []
    original_execute = _SequencedClient.execute

    def _tracking_execute(self: _SequencedClient, statement: SqlStatement) -> RowSet:
        seen.append((statement.params.get("since_ins"), statement.params.get("since_ts")))
        return original_execute(self, statement)

    monkeypatch.setattr(_SequencedClient, "execute", _tracking_execute)
    batch = make_rowset(
        ["ts", "msg", ARRIVAL_CURSOR_COLUMN, CURSOR_COLUMN],
        [
            ("a", "m1", "2026-11-06 21:00:01", "2026-11-06 20:59:40.5"),
            ("b", "m2", "2026-11-06 21:00:01", "2026-11-06 20:59:41.5"),
        ],
    )
    client = _SequencedClient([batch])
    formatter = _BufferedFormatter()

    with pytest.raises(_StopFollow):
        run_follow(
            client,
            intent=LogsIntent(),
            table="otel.otel_logs",
            formatter=formatter,
            since=("2026-11-06 20:59:58", "1970-01-01 00:00:00.000000000"),
            arrival=True,
            sleep=_no_sleep,
        )

    assert seen == [
        ("2026-11-06 20:59:58", "1970-01-01 00:00:00.000000000"),
        ("2026-11-06 21:00:01", "2026-11-06 20:59:41.5"),
    ]
    assert formatter.seen is not None
    assert [c.name for c in formatter.seen.columns] == ["ts", "msg"]


def test_run_follow_applies_the_row_transform_before_formatting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    batch = make_rowset(["msg", CURSOR_COLUMN], [("x", "c1")])
    client = _SequencedClient([batch])
    formatter = _BufferedFormatter()

    def upper(rows: RowSet) -> RowSet:
        return RowSet(
            columns=rows.columns,
            rows=tuple((r[0].upper(),) for r in rows.rows),
            row_count=rows.row_count,
        )

    with pytest.raises(_StopFollow):
        run_follow(
            client,
            intent=LogsIntent(),
            table="t",
            formatter=formatter,
            since="s",
            row_transform=upper,
            sleep=_no_sleep,
        )

    assert formatter.seen is not None
    assert formatter.seen.rows == (("X",),)


def _plan(stamps: list[float], interval: float = 10.0) -> list[tuple[float, list[int]]]:
    return pace_schedule(stamps, interval)


def test_pace_schedule_prints_a_single_row_at_once() -> None:
    assert _plan([100.2]) == [(0.0, [0])]


def test_pace_schedule_prints_up_to_two_rows_of_a_second_together() -> None:
    assert _plan([100.1, 100.9]) == [(0.0, [0, 1])]


def test_pace_schedule_gives_three_rows_in_a_second_a_third_of_a_second_each() -> None:
    assert _plan([100.0, 100.1, 100.2]) == [(0.0, [0]), (0.333333, [1]), (0.333333, [2])]


def test_pace_schedule_caps_a_busy_second_at_ten_even_slots() -> None:
    plan = _plan([100.0 + i / 100 for i in range(25)])
    assert [delay for delay, _ in plan] == [0.0] + [0.1] * 9
    assert [len(group) for _, group in plan] == [3, 3, 3, 3, 3, 2, 2, 2, 2, 2]
    assert [i for _, group in plan for i in group] == list(range(25))


def test_pace_schedule_spends_a_second_on_each_empty_second() -> None:
    plan = _plan([100.5, 103.5, 103.6])
    assert plan == [(0.0, [0]), (3.0, [1, 2])]


def test_pace_schedule_keeps_row_order_when_stamps_run_backwards() -> None:
    plan = _plan([100.0, 102.0, 101.0])
    assert [i for _, group in plan for i in group] == [0, 1, 2]


def test_pace_schedule_never_runs_past_the_interval() -> None:
    plan = _plan([100.0, 150.0, 150.1, 150.2], interval=5.0)
    assert sum(delay for delay, _ in plan) <= 5.0
    plan = _plan([100.0, 100.1, 100.2], interval=0.5)
    assert sum(delay for delay, _ in plan) <= 0.5


def test_pace_schedule_of_no_rows_is_empty() -> None:
    assert _plan([]) == []


class _RecordingFormatter:
    streaming = False

    def __init__(self) -> None:
        self.chunks: list[tuple[object, ...]] = []

    def format(self, rows: RowSet) -> list[str]:
        self.chunks.append(tuple(row[0] for row in rows.rows))
        return ["x"]


def test_run_follow_paces_a_poll_over_the_interval_with_the_injected_sleep() -> None:
    batch = make_rowset(
        ["msg", CURSOR_COLUMN],
        [
            ("a", "2026-01-01 00:00:00.100000000"),
            ("b", "2026-01-01 00:00:02.100000000"),
            ("c", "2026-01-01 00:00:02.200000000"),
            ("d", "2026-01-01 00:00:02.300000000"),
        ],
    )
    replay: list[float] = []

    def fake_sleep(seconds: float) -> None:
        if threading.current_thread() is threading.main_thread():
            replay.append(seconds)

    formatter = _RecordingFormatter()
    with pytest.raises(_StopFollow):
        run_follow(
            _SequencedClient([batch]),
            intent=LogsIntent(filters=Filters()),
            table="otel.otel_logs",
            formatter=formatter,  # type: ignore[arg-type]
            since="start",
            poll_interval=10.0,
            pace=True,
            sleep=fake_sleep,
        )

    assert formatter.chunks == [("a",), ("b",), ("c",), ("d",)]
    assert replay == [2.0, 0.333333, 0.333333]


def test_run_follow_prints_a_poll_at_once_when_pacing_is_off() -> None:
    batch = make_rowset(
        ["msg", CURSOR_COLUMN],
        [("a", "2026-01-01 00:00:00.1"), ("b", "2026-01-01 00:00:05.1")],
    )
    fake = _FakeTime()
    formatter = _RecordingFormatter()

    with pytest.raises(_StopFollow):
        _follow(_TimedClient(fake, [batch]), fake, formatter=formatter)

    assert formatter.chunks == [("a", "b")]
    assert fake.sleeps == [10.0]


def test_run_follow_does_not_pace_unparseable_cursors(monkeypatch: pytest.MonkeyPatch) -> None:
    batch = make_rowset(["msg", CURSOR_COLUMN], [("a", "cursor-1")])
    formatter = _RecordingFormatter()

    def fake_sleep(_seconds: float) -> None:
        raise _StopFollow

    with pytest.raises(_StopFollow):
        run_follow(
            _SequencedClient([batch]),
            intent=LogsIntent(filters=Filters()),
            table="otel.otel_logs",
            formatter=formatter,  # type: ignore[arg-type]
            since="start",
            pace=True,
            sleep=fake_sleep,
        )

    assert formatter.chunks == [("a",)]


class _FakeTime:
    """A clock that only moves when ``sleep`` or a timed query advances it."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _TimedClient:
    """Serves canned batches, each taking its ``durations`` entry on the fake clock."""

    def __init__(
        self, fake: _FakeTime, responses: list[RowSet], durations: list[float] | None = None
    ) -> None:
        self._fake = fake
        self._responses = list(responses)
        self._durations = list(durations or [])
        self.starts: list[float] = []
        self.statements: list[SqlStatement] = []
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.starts.append(self._fake.now)
        self.statements.append(statement)
        if not self._responses:
            raise _StopFollow
        self._fake.now += self._durations.pop(0) if self._durations else 0.0
        return self._responses.pop(0)

    def close(self) -> None:
        self.closed = True


def _follow(client: object, fake: _FakeTime, **kwargs: object) -> None:
    options: dict[str, object] = {
        "intent": LogsIntent(filters=Filters()),
        "table": "otel.otel_logs",
        "formatter": _RecordingFormatter(),
        "since": "start",
        "poll_interval": 10.0,
        "sleep": fake.sleep,
        "clock": fake.clock,
    }
    run_follow(client, **{**options, **kwargs})  # type: ignore[arg-type]


def test_run_follow_starts_the_next_query_while_the_batch_is_still_replaying() -> None:
    batch = make_rowset(
        ["msg", CURSOR_COLUMN],
        [("a", "2026-01-01 00:00:00.1"), ("b", "2026-01-01 00:00:02.1")],
    )
    second_started = threading.Event()
    seen_during_replay: list[bool] = []

    class _Client(_SequencedClient):
        def execute(self, statement: SqlStatement) -> RowSet:
            if self.calls == 1:
                second_started.set()
            return super().execute(statement)

    def sleep(_seconds: float) -> None:
        if threading.current_thread() is threading.main_thread():
            seen_during_replay.append(second_started.wait(5))

    with pytest.raises(_StopFollow):
        run_follow(
            _Client([batch]),
            intent=LogsIntent(filters=Filters()),
            table="otel.otel_logs",
            formatter=_RecordingFormatter(),  # type: ignore[arg-type]
            since="start",
            pace=True,
            sleep=sleep,
        )

    assert seen_during_replay == [True]


def test_run_follow_builds_each_query_from_the_batch_fetched_and_prints_in_order() -> None:
    first = make_rowset(["msg", CURSOR_COLUMN], [("a", "c1"), ("b", "c2")])
    second = make_rowset(["msg", CURSOR_COLUMN], [("c", "c3")])
    fake = _FakeTime()
    client = _TimedClient(fake, [first, second])
    formatter = _RecordingFormatter()

    with pytest.raises(_StopFollow):
        _follow(client, fake, formatter=formatter)

    assert [st.params["since"] for st in client.statements] == ["start", "c2", "c3"]
    assert formatter.chunks == [("a", "b"), ("c",)]


def test_run_follow_measures_the_interval_from_the_start_of_each_query() -> None:
    batch = make_rowset(["msg", CURSOR_COLUMN], [("a", "c1")])
    fake = _FakeTime()
    client = _TimedClient(fake, [batch, batch], durations=[3.0, 4.0])

    with pytest.raises(_StopFollow):
        _follow(client, fake)

    assert client.starts == [0.0, 10.0, 20.0]
    assert fake.sleeps == [7.0, 6.0]


def test_run_follow_starts_at_once_when_the_query_outlasts_the_interval(
    capsys: pytest.CaptureFixture[str],
) -> None:
    batch = make_rowset(["msg", CURSOR_COLUMN], [("a", "c1")])
    fake = _FakeTime()
    client = _TimedClient(fake, [batch], durations=[14.0])

    with pytest.raises(_StopFollow):
        _follow(client, fake)

    assert fake.sleeps == []
    assert client.starts == [0.0, 14.0]


def _slow_poll(capsys: pytest.CaptureFixture[str], *, took: float, tty: bool) -> tuple[str, str]:
    batch = make_rowset(["msg", CURSOR_COLUMN], [("a", "c1"), ("b", "c2")])
    fake = _FakeTime()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sys.stdout, "isatty", lambda: tty)
        with pytest.raises(_StopFollow):
            _follow(_TimedClient(fake, [batch], durations=[took]), fake)
    captured = capsys.readouterr()
    return captured.out, captured.err


def test_slow_query_marker_goes_to_stdout_once_before_the_rows_on_a_terminal(
    capsys: pytest.CaptureFixture[str],
) -> None:
    out, err = _slow_poll(capsys, took=14.2, tty=True)
    assert out == "***** query slow: 14s *****\nx\n"
    assert err == ""


def test_slow_query_marker_goes_to_stderr_when_piped(capsys: pytest.CaptureFixture[str]) -> None:
    out, err = _slow_poll(capsys, took=14.2, tty=False)
    assert out == "x\n"
    assert err == "***** query slow: 14s *****\n"


def test_no_slow_query_marker_for_a_fast_query(capsys: pytest.CaptureFixture[str]) -> None:
    out, err = _slow_poll(capsys, took=10.0, tty=True)
    assert "slow" not in out + err


class _Boom:
    streaming: ClassVar[bool] = False

    def __init__(self, error: BaseException) -> None:
        self._error = error

    def format(self, rows: RowSet) -> Iterator[str]:
        raise self._error

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:  # pragma: no cover
        raise AssertionError("buffered formatter must not stream")


@pytest.mark.parametrize("error", [KeyboardInterrupt(), BrokenPipeError()])
def test_run_follow_stops_cleanly_and_releases_the_waiting_worker(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    before = set(threading.enumerate())
    batch = make_rowset(["msg", CURSOR_COLUMN], [("a", "c1")])
    client = _SequencedClient([batch, batch])

    started = time.monotonic()
    with pytest.raises(type(error)):
        run_follow(
            client,
            intent=LogsIntent(filters=Filters()),
            table="otel.otel_logs",
            formatter=_Boom(error),
            since="start",
            poll_interval=60.0,
        )

    deadline = time.monotonic() + 5
    while set(threading.enumerate()) - before and time.monotonic() < deadline:
        time.sleep(0.01)
    assert not set(threading.enumerate()) - before
    assert time.monotonic() - started < 5
    assert client.calls == 1
    assert client.closed is True


def test_run_follow_ctrl_c_prints_one_stderr_line_and_nothing_on_stdout(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    batch = make_rowset(["msg", CURSOR_COLUMN], [("a", "c1")])
    client = _SequencedClient([batch, batch])

    with pytest.raises(KeyboardInterrupt):
        run_follow(
            client,
            intent=LogsIntent(filters=Filters()),
            table="otel.otel_logs",
            formatter=_Boom(KeyboardInterrupt()),
            since="start",
            poll_interval=60.0,
        )

    captured = capsys.readouterr()
    assert captured.err == "\n^C received, exiting...\n"
    assert captured.out == ""
    assert client.closed


class _BlockingClient(_UnusedClientMethods):
    """The first query returns a batch; the second blocks until released or closed."""

    def __init__(self, *, fail_on_close: bool) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.worker: threading.Thread | None = None
        self.closed = False
        self.worker_error: BaseException | None = None
        self._fail_on_close = fail_on_close
        self._calls = 0

    def execute(self, statement: SqlStatement) -> RowSet:
        self._calls += 1
        if self._calls == 1:
            return make_rowset(["msg", CURSOR_COLUMN], [("a", "c1")])
        self.worker = threading.current_thread()
        self.entered.set()
        try:
            self.release.wait(30)
            if self.closed and self._fail_on_close:
                raise OSError("socket closed")
        except BaseException as exc:
            self.worker_error = exc
            raise
        return empty_rowset()

    def close(self) -> None:
        self.closed = True
        if self._fail_on_close:
            self.release.set()


class _InterruptingFormatter:
    streaming: ClassVar[bool] = False

    def __init__(self, client: _BlockingClient) -> None:
        self._client = client

    def format(self, rows: RowSet) -> Iterator[str]:
        assert self._client.entered.wait(5)
        raise KeyboardInterrupt

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:  # pragma: no cover
        raise AssertionError("buffered formatter must not stream")


def _interrupt_while_query_blocks(client: _BlockingClient) -> float:
    started = time.monotonic()
    with pytest.raises(KeyboardInterrupt):
        run_follow(
            client,
            intent=LogsIntent(filters=Filters()),
            table="otel.otel_logs",
            formatter=_InterruptingFormatter(client),
            since="start",
            poll_interval=0.0,
        )
    return time.monotonic() - started


def test_run_follow_returns_at_once_while_a_query_is_still_blocked() -> None:
    client = _BlockingClient(fail_on_close=False)
    try:
        elapsed = _interrupt_while_query_blocks(client)

        assert elapsed < 1
        assert client.closed is True
        assert client.worker is not None
        assert client.worker.daemon is True
        assert client.worker.is_alive()
    finally:
        client.release.set()


def test_run_follow_swallows_the_worker_error_caused_by_closing_the_client(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    reported: list[object] = []
    monkeypatch.setattr(threading, "excepthook", reported.append)
    client = _BlockingClient(fail_on_close=True)

    _interrupt_while_query_blocks(client)
    assert client.worker is not None
    client.worker.join(5)

    assert not client.worker.is_alive()
    assert isinstance(client.worker_error, OSError)
    assert reported == []
    assert capfd.readouterr().err == "\n^C received, exiting...\n"


class _NamedStreamClient(FakeChClient):
    """Streams fixed rows and reports result-metadata names, as the real clients do."""

    def __init__(self, names: tuple[str, ...], rows: list[tuple[object, ...]]) -> None:
        super().__init__()
        self.stream_columns: tuple[str, ...] | None = None
        self._names = names
        self._rows = rows

    def execute(self, statement: SqlStatement) -> RowSet:
        return make_rowset(list(self._names), self._rows)

    def stream(self, statement: SqlStatement) -> Iterator[tuple[object, ...]]:
        self.stream_columns = self._names
        yield from self._rows


@pytest.mark.parametrize("fmt", ["table", "json", "ndjson", "toon"])
@pytest.mark.parametrize(
    ("names", "rows"),
    [
        (("n", "u"), [(1, 1)]),
        (("n", "s"), [(1, "x"), (2, "y"), (3, "z")]),
        (("a",), []),
        (("a", "a"), [(1, 2)]),
    ],
    ids=["aliases", "many-rows", "empty", "same-name"],
)
def test_run_statement_names_columns_in_every_format(
    fmt: str,
    names: tuple[str, ...],
    rows: list[tuple[object, ...]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    from clickhouse_tool.formatters import get_formatter

    run_statement(_NamedStreamClient(names, rows), SqlStatement(sql="SELECT 1"), get_formatter(fmt))
    out = capsys.readouterr().out
    assert "col0" not in out
    if rows and fmt != "table":
        assert f'"{names[0]}"' in out or f"{{{','.join(names)}}}" in out


def test_ndjson_keeps_aliases_for_a_raw_query(capsys: pytest.CaptureFixture[str]) -> None:
    from clickhouse_tool.formatters import get_formatter

    client = _NamedStreamClient(("n", "u"), [(1, 1)])
    run_statement(client, SqlStatement(sql="SELECT 1"), get_formatter("ndjson"))
    assert capsys.readouterr().out.strip() == '{"n": 1, "u": 1}'


def test_static_column_names_win_over_result_metadata(capsys: pytest.CaptureFixture[str]) -> None:
    from clickhouse_tool.formatters import get_formatter

    client = _NamedStreamClient(("raw",), [(1,)])
    statement = SqlStatement(sql="SELECT 1", meta={"column_names": ("shown",)})
    run_statement(client, statement, get_formatter("ndjson"))
    assert capsys.readouterr().out.strip() == '{"shown": 1}'


@pytest.mark.parametrize("name", ["table", "json", "toon"])
def test_empty_result_note_goes_to_stderr(name: str, capsys: pytest.CaptureFixture[str]) -> None:
    empty = make_rowset(["m"], [])
    expected = "\n".join(get_formatter(name).format(empty))
    client = FakeChClient({"SELECT 1": empty})

    run_statement(client, SqlStatement("SELECT 1"), get_formatter(name))

    out, err = capsys.readouterr()
    assert err == "no rows\n"
    assert out == (expected + "\n" if expected else "")
