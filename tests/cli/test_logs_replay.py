"""Tests for the logs replay windows, fetched by the replay fetcher with a fake clock."""

from __future__ import annotations

from datetime import UTC, datetime
from itertools import pairwise

import pytest

import clickhouse_tool.cli.player as player_module
from clickhouse_tool.cli.player import Buffer, Fetcher
from clickhouse_tool.cli.replay import LATE_CHECK_S, LogsReplay, ReplayClock
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.query.intents import LogsIntent

pytestmark = pytest.mark.unit

_NOW = 1_800_000_000
_START = _NOW - 3600
_COLUMNS = ("msg", "__cursor_ins", "__cursor_ts")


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


def _stamp(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, UTC).strftime("%Y-%m-%d %H:%M:%S")


class _Table:
    """Log rows as (insert epoch, event epoch); answers a window statement like the database."""

    def __init__(self, fake: _Time, rows: list[tuple[int, int]], stop_after: float = 60) -> None:
        self._fake = fake
        self._stop_after = stop_after
        self._rows = sorted(
            (ins, f"{_stamp(ts)}.{i:09d}", f"m{i}", ts) for i, (ins, ts) in enumerate(rows)
        )
        self.statements: list[SqlStatement] = []
        self.clock_at: list[float] = []

    def execute(self, statement: SqlStatement) -> RowSet:
        if self._fake.elapsed > self._stop_after:
            raise _Stop
        if "count()" in statement.sql:
            return RowSet(columns=(), rows=((0,),), row_count=1)
        self.statements.append(statement)
        self.clock_at.append(self._fake.wall())
        params = statement.params
        arrival = "InsertedAt >=" in statement.sql
        lo, hi = params["win_start"], params["win_end"]
        keep = [
            row
            for row in self._rows
            if lo <= (row[0] if arrival else row[3]) < hi
            and (
                "after_ts" not in params
                or (
                    (_stamp(row[0]), row[1]) > (params["after_ins"], params["after_ts"])
                    if arrival
                    else row[1] > params["after_ts"]
                )
            )
        ]
        if arrival:
            keep.sort(key=lambda row: (row[0], row[1]))
        else:
            keep.sort(key=lambda row: row[1])
        keep = keep[: params["limit"]]
        columns = tuple(ColumnMeta(name=name, ch_type="") for name in _COLUMNS)
        rows = tuple((r[2], _stamp(r[0]), r[1]) for r in keep)
        return RowSet(columns=columns, rows=rows, row_count=len(rows))

    def close(self) -> None:
        pass


class _Recorder:
    streaming = False

    def __init__(self) -> None:
        self.seen: list[list[tuple[object, ...]]] = []

    def format(self, rows: RowSet) -> list[str]:
        self.seen.append(list(rows.rows))
        return []

    def format_stream(self, blocks: object) -> list[str]:  # pragma: no cover
        return []

    def played(self) -> list[str]:
        return [str(row[0]) for batch in self.seen for row in batch]


@pytest.fixture(autouse=True)
def _unlimited_lookahead(monkeypatch: pytest.MonkeyPatch) -> None:
    """No player drains the buffer here, so the look-ahead must not stop the fetcher."""
    monkeypatch.setattr(player_module, "LOOKAHEAD_TARGET_S", 1e9)
    monkeypatch.setattr(player_module, "LOOKAHEAD_MAX_S", 1e9)


def _replay(fake: _Time, arrival: bool = True) -> LogsReplay:
    return LogsReplay(
        LogsIntent(), "otel.otel_logs", arrival=arrival, has_inserted_at=True, clock=fake.clock
    )


def _fetch(table: _Table, fake: _Time, arrival: bool = True, interval: float = 1.0) -> Buffer:
    """Run the fetcher until the table stops it; return the buffer it filled."""
    buffer = Buffer(purge=False, tz="UTC")
    fetcher = Fetcher(
        table,  # type: ignore[arg-type]
        _replay(fake, arrival),
        buffer,
        clock=ReplayClock(_NOW, 3600, wall=fake.wall),
        window_s=interval,
    )
    with pytest.raises(_Stop):
        while True:
            if fetcher.step() > 0:
                fake.sleep(1.0)
    return buffer


def _played(buffer: Buffer) -> list[str]:
    names = []
    while (item := buffer.pop()) is not None:
        names.append(str(item.row[0]))
    return names


@pytest.mark.parametrize("arrival", [True, False])
def test_windows_tile_stay_within_recorded_data_and_fetch_every_row_once(arrival: bool) -> None:
    fake = _Time()
    table = _Table(fake, [(_START + i, _START + i) for i in range(120)])

    buffer = _fetch(table, fake, arrival=arrival)

    bounds = [(s.params["win_start"], s.params["win_end"]) for s in table.statements]
    played = _played(buffer)
    assert bounds[0] == (_START, _START + 5)
    assert all(a[1] == b[0] for a, b in pairwise(bounds))
    assert all(
        end <= at - _NOW + _NOW - 2 for (_, end), at in zip(bounds, table.clock_at, strict=True)
    )
    assert len(played) == len(set(played)) == 120


def test_arrival_basis_fetches_a_late_inserted_row_and_event_basis_does_not() -> None:
    rows = [(_START + 5, _START - 600), (_START + 6, _START + 6)]
    for arrival, expected in ((True, ["m0", "m1"]), (False, ["m1"])):
        fake = _Time()
        buffer = _fetch(_Table(fake, rows, stop_after=20), fake, arrival=arrival)
        assert sorted(_played(buffer)) == expected


def test_a_full_page_halves_its_window_then_resumes_after_its_last_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(player_module, "BUFFER_CAP", 10_000)
    fake = _Time()
    table = _Table(fake, [(_START, _START)] * 5001, stop_after=40)

    buffer = _fetch(table, fake, interval=10.0)

    spans = [s.params["win_end"] - s.params["win_start"] for s in table.statements[:5]]
    assert spans == [10, 5, 3, 2, 1]
    (resumed, *_) = [s for s in table.statements if "after_ins" in s.params]
    assert resumed.params["win_end"] - resumed.params["win_start"] == 1
    assert resumed.params["after_ins"] == _stamp(_START)
    assert len(_played(buffer)) == 5001


def test_the_window_stamp_column_follows_the_basis() -> None:
    fake = _Time()

    assert _replay(fake, True).stamp_column == "__cursor_ins"
    assert _replay(fake, False).stamp_column == "__cursor_ts"


class _CountClient:
    def __init__(self, count: int) -> None:
        self.count = count
        self.calls = 0

    def execute(self, statement: SqlStatement) -> RowSet:
        self.calls += 1
        assert "count()" in statement.sql
        return RowSet(columns=(), rows=((self.count,),), row_count=1)


def test_the_late_note_is_printed_in_event_time_mode_only(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _Time()
    event, arrival = _CountClient(3), _CountClient(3)
    by_event, by_arrival = _replay(fake, arrival=False), _replay(fake, arrival=True)
    fake.elapsed = LATE_CHECK_S

    by_event.check_late(event, _START)  # type: ignore[arg-type]
    first = capsys.readouterr()
    by_arrival.check_late(arrival, _START)  # type: ignore[arg-type]
    second = capsys.readouterr()

    assert first.err == "*** 3 rows arrived after their playback time and were skipped ***\n"
    assert (arrival.calls, second.err, first.out + second.out) == (0, "", "")
