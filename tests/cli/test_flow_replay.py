"""Tests for the flow replay windows, fetched by the replay fetcher with a fake clock."""

from __future__ import annotations

from datetime import UTC, datetime
from itertools import pairwise

import pytest

import clickhouse_tool.cli.player as player_module
import clickhouse_tool.query.builder as builder_module
from clickhouse_tool.cli.player import Buffer, Fetcher
from clickhouse_tool.cli.replay import LATE_CHECK_S, FlowReplay, ReplayClock
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.query.intents import FlowQuery

pytestmark = pytest.mark.unit

_NOW = 1_800_000_000
_COLUMNS = ("ts", "srcaddr", "__cursor_ts", "__cursor_src", "__cursor_dst", "__cursor_sport", "__cursor_dport", "__cursor_tie")  # fmt: skip
_FORMAT = "%Y-%m-%d %H:%M:%S"


class _Stop(Exception):
    pass


class _Time:
    def __init__(self) -> None:
        self.elapsed = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.elapsed

    def wall(self) -> float:
        return _NOW + self.elapsed

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.elapsed += seconds


def _stamp(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, UTC).strftime(_FORMAT)


class _Table:
    """Flow rows by start epoch; answers a window statement like the database would."""

    def __init__(self, fake: _Time, starts: list[int], polls: int) -> None:
        self._fake = fake
        self._rows = sorted(
            (start, f"203.0.113.{i}", "203.0.113.101", 1, 2, i) for i, start in enumerate(starts)
        )
        self._polls = polls
        self.statements: list[SqlStatement] = []
        self.clock_at: list[float] = []
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.statements.append(statement)
        self.clock_at.append(self._fake.wall())
        if len(self.statements) > self._polls:
            raise _Stop
        params = statement.params
        keep = [
            row
            for row in self._rows
            if params["win_start"] <= row[0] < params["win_end"]
            and (
                "after0" not in params
                or (_stamp(row[0]), row[1], row[2], str(row[3]), str(row[4]), str(row[5]))
                > tuple(params[f"after{i}"] for i in range(6))
            )
        ][: params["limit"]]
        columns = tuple(ColumnMeta(name=name, ch_type="") for name in _COLUMNS)
        rows = tuple(
            (_stamp(r[0]), r[1], _stamp(r[0]), r[1], r[2], str(r[3]), str(r[4]), str(r[5]))
            for r in keep
        )
        return RowSet(columns=columns, rows=rows, row_count=len(rows))

    def close(self) -> None:
        self.closed = True


class _Recorder:
    streaming = False

    def __init__(self) -> None:
        self.seen: list[list[tuple[object, ...]]] = []

    def format(self, rows: RowSet) -> list[str]:
        self.seen.append(list(rows.rows))
        return []

    def format_stream(self, blocks: object) -> list[str]:  # pragma: no cover
        return []


@pytest.fixture(autouse=True)
def _unlimited_lookahead(monkeypatch: pytest.MonkeyPatch) -> None:
    """No player drains the buffer here, so the look-ahead must not stop the fetcher."""
    monkeypatch.setattr(player_module, "LOOKAHEAD_TARGET_S", 1e9)
    monkeypatch.setattr(player_module, "LOOKAHEAD_MAX_S", 1e9)


def _fetch(table: _Table, fake: _Time, delay_s: int = 14400, interval: float = 10.0) -> Buffer:
    """Run the fetcher until the fake clock reaches 60 seconds; return the buffer it filled."""
    buffer = Buffer(purge=False, tz="UTC")
    fetcher = Fetcher(
        table,  # type: ignore[arg-type]
        FlowReplay(FlowQuery(), "flowlogs.flow_log", clock=fake.clock),
        buffer,
        clock=ReplayClock(_NOW, delay_s, wall=fake.wall),
        window_s=interval,
    )
    with pytest.raises(_Stop):
        while True:
            if fetcher.step() > 0:
                fake.sleep(1.0)
    return buffer


def _played(buffer: Buffer, column: int = 1) -> list[str]:
    items = []
    while (item := buffer.pop()) is not None:
        items.append(str(item.row[column]))
    return items


class _Minute(_Table):
    """A table that stops the fetch once a simulated minute has passed."""

    def execute(self, statement: SqlStatement) -> RowSet:
        if "count()" in statement.sql:
            return RowSet(columns=(), rows=((0,),), row_count=1)
        if self._fake.elapsed > 60:
            raise _Stop
        return super().execute(statement)


def test_windows_start_at_the_delayed_clock_tile_and_stay_five_seconds_wide_at_least() -> None:
    fake = _Time()
    table = _Minute(fake, [], polls=10**6)

    _fetch(table, fake, interval=1.0)

    bounds = [(s.params["win_start"], s.params["win_end"]) for s in table.statements]
    start = _NOW - 14400
    assert bounds[0] == (start, start + 5)
    assert all(b[0] == a[1] and b[1] - b[0] == 5 for a, b in pairwise(bounds))


def test_the_delay_sets_the_window_start() -> None:
    fake = _Time()
    table = _Minute(fake, [], polls=10**6)

    _fetch(table, fake, delay_s=1800, interval=20.0)

    assert table.statements[0].params["win_start"] == _NOW - 1800
    assert table.statements[0].params["win_end"] == _NOW - 1800 + 20


def test_replay_never_fetches_beyond_recorded_data_and_loses_none() -> None:
    fake = _Time()
    starts = [_NOW - 14400 + offset for offset in (-5, 0, 1, 7, 8, 9, 15, 17, 18, 29, 30, 45)]
    table = _Minute(fake, starts, polls=10**6)

    buffer = _fetch(table, fake)

    assert all(
        s.params["win_end"] <= at - 2
        for s, at in zip(table.statements, table.clock_at, strict=True)
    )
    played = _played(buffer, 0)
    last = table.statements[-1].params["win_end"] if table.statements else 0
    assert len(played) == len([s for s in starts if _NOW - 14400 <= s < last])
    assert played == sorted(played)


def test_a_full_page_halves_its_window_then_pages_by_cursor_at_one_second(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for module in (builder_module, player_module):
        monkeypatch.setattr(module, "FOLLOW_BATCH_LIMIT", 3)
    fake = _Time()
    start = _NOW - 14400
    table = _Minute(fake, [start + 1] * 7, polls=10**6)

    buffer = _fetch(table, fake)

    spans = [s.params["win_end"] - s.params["win_start"] for s in table.statements[:5]]
    assert spans == [10, 5, 3, 2, 1]
    assert any("after0" in s.params for s in table.statements)
    assert sorted(_played(buffer)) == [f"203.0.113.{i}" for i in range(7)]


def test_rows_of_one_flow_second_are_spread_over_that_second() -> None:
    fake = _Time()
    start = _NOW - 14400
    table = _Minute(fake, [start + 2] * 4, polls=10**6)

    buffer = _fetch(table, fake)

    stamps = []
    while (item := buffer.pop()) is not None:
        stamps.append(item.stamp - start)
    assert stamps == [2.0, 2.25, 2.5, 2.75]


class _CountClient:
    def __init__(self, count: int) -> None:
        self.count = count
        self.calls = 0

    def execute(self, statement: SqlStatement) -> RowSet:
        self.calls += 1
        assert "count()" in statement.sql
        return RowSet(columns=(), rows=((self.count,),), row_count=1)


def _replay(fake: _Time) -> FlowReplay:
    return FlowReplay(FlowQuery(), "t", clock=fake.clock)


def test_late_rows_are_reported_on_stderr_once_a_minute(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _Time()
    replay = _replay(fake)
    client = _CountClient(3)

    replay.check_late(client, _NOW)  # type: ignore[arg-type]
    assert client.calls == 0
    fake.elapsed = LATE_CHECK_S
    replay.check_late(client, _NOW)  # type: ignore[arg-type]
    replay.check_late(client, _NOW)  # type: ignore[arg-type]

    captured = capsys.readouterr()
    assert client.calls == 1
    assert captured.err == "*** 3 rows arrived after their playback time and were skipped ***\n"
    assert captured.out == ""


def test_nothing_is_printed_when_no_late_rows_arrived(capsys: pytest.CaptureFixture[str]) -> None:
    fake = _Time()
    replay = _replay(fake)
    fake.elapsed = LATE_CHECK_S

    replay.check_late(_CountClient(0), _NOW)  # type: ignore[arg-type]

    captured = capsys.readouterr()
    assert (captured.out, captured.err) == ("", "")
