"""Tests for the replay buffer, fetcher and player, driven with a fake clock and no sleeping."""

from __future__ import annotations

import _thread
import threading
import time
from datetime import UTC, datetime
from itertools import pairwise

import pytest

import clickhouse_tool.cli.player as player_module
from clickhouse_tool.cli.player import (
    LAG_LINE_S,
    Buffer,
    Fetcher,
    Item,
    Player,
    _spread,
    run_replay,
    skip_marker,
)
from clickhouse_tool.cli.replay import (
    Replay,
    ReplayClock,
    Slowdown,
    check_max_lag,
)
from clickhouse_tool.core.errors import ConfigError, ConnectionFailed
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement

pytestmark = pytest.mark.unit

_NOW = 1_800_000_000
_CAP = 3000


@pytest.fixture(autouse=True)
def _small_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(player_module, "BUFFER_CAP", _CAP)


_COLS = (ColumnMeta(name="msg", ch_type=""),)
_FIXED = {1: Slowdown(), 4: Slowdown(value=4.0), 16: Slowdown(value=16.0)}


class _Stop(Exception):
    pass


class _Time:
    def __init__(self) -> None:
        self.elapsed = 0.0

    def now(self) -> float:
        return self.elapsed

    def wall(self) -> float:
        return _NOW + self.elapsed

    def sleep(self, seconds: float) -> None:
        self.elapsed += seconds


class _Recorder:
    """Formatter that notes each row with the fake time it was shown at."""

    streaming = False

    def __init__(self, fake: _Time | None = None) -> None:
        self.fake = fake
        self.shown: list[tuple[float, str]] = []

    def format(self, rows: RowSet) -> list[str]:
        at = self.fake.elapsed if self.fake else 0.0
        self.shown.extend((at, str(row[0])) for row in rows.rows)
        return []

    def format_stream(self, blocks: object) -> list[str]:  # pragma: no cover
        return []

    @property
    def times(self) -> list[float]:
        return [at for at, _ in self.shown]


class _Tty:
    def __init__(self, tty: bool = True) -> None:
        self.tty = tty
        self.text = ""

    def isatty(self) -> bool:
        return self.tty

    def write(self, text: str) -> int:
        self.text += text
        return len(text)

    def flush(self) -> None:
        pass


def _items(per_second: dict[int, int], base: int = 0) -> list[Item]:
    """Rows named ``m<n>``: ``per_second[s]`` of them in replay second ``base + s``."""
    items = [
        Item(float(base + second), _COLS, (f"m{n}",))
        for n, second in enumerate(s for s, count in per_second.items() for _ in range(count))
    ]
    return _spread(items)


def _player(
    buffer: Buffer,
    fake: _Time,
    slowdown: Slowdown,
    recorder: _Recorder | None = None,
    delay_s: int = 1500,
    marker: list[str] | None = None,
    max_lag: float = 0.0,
) -> Player:
    return Player(
        buffer,
        recorder or _Recorder(fake),  # type: ignore[arg-type]
        slowdown=slowdown,
        clock=ReplayClock(_NOW, delay_s, wall=fake.wall),
        tz="UTC",
        marker=(marker if marker is not None else []).append,
        now=fake.now,
        sleep=fake.sleep,
        max_lag=max_lag,
    )


def _play_all(player: Player, fake: _Time) -> None:
    while (wait := player.step()) is not None:
        fake.elapsed += wait


def _buffer(items: list[Item], purge: bool = False) -> Buffer:
    buffer = Buffer(purge=purge, tz="UTC")
    buffer.add(items)
    return buffer


# -- release schedule ------------------------------------------------------------------------


@pytest.mark.parametrize("factor", [1, 4, 16])
def test_fixed_rows_play_n_real_seconds_per_replay_second(factor: int) -> None:
    fake = _Time()
    recorder = _Recorder(fake)
    player = _player(_buffer(_items({0: 2, 1: 1, 3: 1}, base=_NOW)), fake, _FIXED[factor], recorder)

    _play_all(player, fake)

    assert recorder.times == [0.0, 0.5 * factor, 1.0 * factor, 3.0 * factor]


def test_rows_of_one_second_share_that_second_evenly() -> None:
    fake = _Time()
    recorder = _Recorder(fake)

    _play_all(_player(_buffer(_items({0: 4})), fake, _FIXED[4], recorder), fake)

    assert recorder.times == [0.0, 1.0, 2.0, 3.0]
    assert [item.stamp for item in _items({7: 4})] == [7.0, 7.25, 7.5, 7.75]


def test_the_first_row_plays_at_once_even_when_it_is_late_in_the_window() -> None:
    fake = _Time()
    recorder = _Recorder(fake)

    _play_all(_player(_buffer(_items({3: 1, 4: 1})), fake, _FIXED[16], recorder), fake)

    assert recorder.times == [0.0, 16.0]


def test_adaptive_prints_every_row_of_a_dense_second_in_order_at_r_rows_a_second() -> None:
    fake = _Time()
    recorder = _Recorder(fake)
    buffer = _buffer(_items({0: 200}), purge=True)

    _play_all(_player(buffer, fake, Slowdown(adaptive=True, value=5.0), recorder), fake)

    assert [msg for _, msg in recorder.shown] == [f"m{n}" for n in range(200)]
    assert [b - a for a, b in pairwise(recorder.times)] == pytest.approx([0.2] * 199, abs=1e-5)
    assert buffer.skipped == 0


def test_adaptive_never_prints_a_row_before_the_delayed_clock_reaches_it() -> None:
    fake = _Time()
    recorder = _Recorder(fake)
    buffer = _buffer(_items({4: 1}, base=_NOW - 60))
    player = _player(buffer, fake, Slowdown(adaptive=True, value=5.0), recorder, delay_s=60)

    _play_all(player, fake)

    assert recorder.times == pytest.approx([4.0])


def test_adaptive_never_shows_a_sparse_row_later_than_its_time() -> None:
    fake = _Time()
    recorder = _Recorder(fake)

    _play_all(
        _player(
            _buffer(_items({0: 3, 5: 1, 10: 1}, base=_NOW - 1500)),
            fake,
            Slowdown(adaptive=True, value=5.0),
            recorder,
        ),
        fake,
    )

    assert recorder.times == pytest.approx([0.0, 1 / 3, 2 / 3, 5.0, 10.0])


# -- overflow --------------------------------------------------------------------------------


def _numbered(count: int, first: int = 0) -> list[Item]:
    return [Item(float(first + i), _COLS, (f"m{first + i}",)) for i in range(count)]


def _small(capacity: int = 1000) -> Buffer:
    return Buffer(purge=True, tz="UTC", capacity=capacity)


def test_a_buffer_at_three_quarters_drops_its_oldest_half_with_one_marker() -> None:
    buffer = _small()

    buffer.add(_numbered(749))
    assert (len(buffer), buffer.skipped, buffer.notes) == (749, 0, [])
    buffer.add(_numbered(1, 749))

    assert (len(buffer), buffer.skipped) == (375, 375)
    assert buffer.notes == ["[375 rows skipped, 00:00:00 to 00:06:14: buffer 75% full]"]
    assert buffer.pop().row == ("m375",)  # type: ignore[union-attr]


def test_one_oversized_add_halves_until_below_the_mark_with_one_marker() -> None:
    buffer = _small()

    buffer.add(_numbered(5000))

    assert len(buffer) < 750
    assert len(buffer) + buffer.skipped == 5000
    assert len(buffer.notes) == 1


def test_every_drop_has_its_own_marker() -> None:
    buffer = _small()
    buffer.add(_numbered(750))
    buffer.add(_numbered(375, 750))

    assert len(buffer.notes) == 2


def test_a_fixed_buffer_takes_rows_up_to_the_cap_and_hands_back_the_rest() -> None:
    buffer = Buffer(purge=False, tz="UTC")

    rest = buffer.add(_numbered(_CAP + 5))

    assert (len(buffer), len(rest), buffer.skipped) == (_CAP, 5, 0)


def test_the_player_prints_the_marker_before_the_first_kept_row() -> None:
    fake = _Time()
    order: list[str] = []

    class Ordered(_Recorder):
        def format(self, rows: RowSet) -> list[str]:
            order.append(str(rows.rows[0][0]))
            return []

    buffer = _small()
    buffer.add(_numbered(750))
    player = _player(buffer, fake, Slowdown(adaptive=True, value=5.0), Ordered(fake), marker=order)
    player.step()

    assert order[0].startswith("[375 rows skipped")
    assert order[1] == "m375"


def test_flush_prints_a_pending_marker() -> None:
    marks: list[str] = []
    buffer = _small()
    buffer.add(_numbered(750))
    player = _player(buffer, _Time(), Slowdown(adaptive=True, value=5.0), marker=marks)

    player.flush_skip()

    assert len(marks) == 1
    assert len(buffer) == 375


def test_a_table_on_a_terminal_gets_the_skip_line_in_the_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out, err = _Tty(), _Tty()
    monkeypatch.setattr("sys.stdout", out)
    monkeypatch.setattr("sys.stderr", err)
    monkeypatch.setenv("NO_COLOR", "1")

    skip_marker(True)("[3 rows skipped, 10:00:00 to 10:00:02]")

    assert out.text == "[3 rows skipped, 10:00:00 to 10:00:02]\n"
    assert err.text == ""


def test_dim_marks_the_skip_line_on_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    out = _Tty()
    monkeypatch.setattr("sys.stdout", out)
    monkeypatch.delenv("NO_COLOR", raising=False)

    skip_marker(True)("[3 rows skipped, 10:00:00 to 10:00:02]")

    assert out.text.startswith("\x1b[2m")


@pytest.mark.parametrize(("table", "tty"), [(False, True), (False, False), (True, False)])
def test_other_outputs_get_the_skip_line_on_stderr_only(
    monkeypatch: pytest.MonkeyPatch, table: bool, tty: bool
) -> None:
    out, err = _Tty(tty), _Tty(tty)
    monkeypatch.setattr("sys.stdout", out)
    monkeypatch.setattr("sys.stderr", err)

    skip_marker(table)("[3 rows skipped, 10:00:00 to 10:00:02]")

    assert out.text == ""
    assert err.text == "[3 rows skipped, 10:00:00 to 10:00:02]\n"


# -- buffer-empty notice and lag line --------------------------------------------------------


def _run_until(player: Player, fake: _Time, seconds: float) -> None:
    def poll() -> None:
        if fake.elapsed >= seconds:
            raise _Stop

    with pytest.raises(_Stop):
        player.run(poll)


def test_an_empty_buffer_is_noted_once_per_stall(capsys: pytest.CaptureFixture[str]) -> None:
    fake = _Time()
    buffer = _buffer(_items({0: 1}, base=100))
    buffer.covered = 100.0
    player = _player(buffer, fake, Slowdown())

    _run_until(player, fake, 10)
    assert capsys.readouterr().err == "buffer empty, waiting for data\n"

    buffer.add(_items({20: 1}, base=100))
    _run_until(player, fake, 40)
    assert capsys.readouterr().err == "buffer empty, waiting for data\n"


def test_a_quiet_stretch_of_fetched_data_is_not_a_stall(capsys: pytest.CaptureFixture[str]) -> None:
    fake = _Time()
    buffer = _buffer(_items({0: 1}, base=100))
    buffer.covered = 1000.0

    _run_until(_player(buffer, fake, Slowdown()), fake, 10)

    assert capsys.readouterr().err == ""


def _lag_lines(slowdown: Slowdown, tty: bool, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    err = _Tty(tty)
    monkeypatch.setattr("sys.stderr", err)
    monkeypatch.setenv("NO_COLOR", "1")
    fake = _Time()
    start = _NOW - 1500
    buffer = _buffer(_items(dict.fromkeys(range(700), 1), base=start))
    buffer.covered = float(start + 10_000)
    _run_until(_player(buffer, fake, slowdown, delay_s=1500), fake, LAG_LINE_S * 2 + 1)
    return err.text.splitlines()


def _clock(offset: int) -> str:
    return f"{datetime.fromtimestamp(_NOW - 1500 + offset, UTC):%H:%M:%S}"


def test_the_lag_line_comes_every_five_real_minutes_with_the_slip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lines = _lag_lines(Slowdown(value=4.0), True, monkeypatch)

    assert lines == [
        f"replay lag +3m (playing {_clock(75)}, 28m behind now, started 25m behind)",
        f"replay lag +7m (playing {_clock(150)}, 32m behind now, started 25m behind)",
    ]


def test_an_adaptive_replay_that_keeps_up_reports_no_slip(monkeypatch: pytest.MonkeyPatch) -> None:
    lines = _lag_lines(Slowdown(adaptive=True, value=50.0), True, monkeypatch)

    assert [line.split(" (")[0] for line in lines] == ["replay lag +0s", "replay lag +0s"]


def test_no_lag_line_without_a_slowdown_or_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _lag_lines(Slowdown(), True, monkeypatch) == []
    assert _lag_lines(Slowdown(value=4.0), False, monkeypatch) == []


def test_durations_read_as_minutes_then_hours_and_minutes() -> None:
    texts = [player_module._span_text(s) for s in (30, 2280, 3900, 7260)]

    assert texts == ["30s", "38m", "1h05m", "2h01m"]


# -- fetcher and player together -------------------------------------------------------------


class _Source(Replay):
    stamp_column = "__cursor_ts"

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return SqlStatement(sql="w", params={"lo": start, "hi": end, "after": after})


class _Client:
    """Serves ``rate`` rows per replay second, paged like the database."""

    def __init__(self, rate: int) -> None:
        self.rate = rate
        self.served = 0
        self.resumed = 0
        self.closed = False
        self.windows: list[tuple[int, int]] = []

    def execute(self, statement: SqlStatement) -> RowSet:
        lo, hi, after = (statement.params[k] for k in ("lo", "hi", "after"))
        first = lo * self.rate if after is None else int(after[1]) + 1
        # Read from the module dict: the test patches this name, and it is not an export.
        batch_limit = int(vars(player_module)["FOLLOW_BATCH_LIMIT"])
        last = min(hi * self.rate, first + batch_limit)
        if after is None:
            self.windows.append((lo, hi))
        else:
            self.resumed += 1
        columns = tuple(
            ColumnMeta(name=n, ch_type="") for n in ("msg", "__cursor_ts", "__cursor_n")
        )
        rows = tuple(
            (f"m{n}", f"{datetime.fromtimestamp(n // self.rate, UTC):%Y-%m-%d %H:%M:%S}", str(n))
            for n in range(first, last)
        )
        self.served += len(rows)
        return RowSet(columns=columns, rows=rows, row_count=len(rows))

    def close(self) -> None:
        self.closed = True


def _simulate(
    rate: int,
    slowdown: Slowdown,
    seconds: float,
    delay_s: int = 1800,
    interval: float = 10.0,
    slice_s: float = 2.0,
    capacity: int = 100_000,
) -> tuple[_Client, Buffer, Fetcher, Player, _Recorder, int]:
    fake = _Time()
    client = _Client(rate)
    clock = ReplayClock(_NOW, delay_s, wall=fake.wall)
    buffer = Buffer(purge=slowdown.adaptive, tz="UTC", capacity=capacity)
    pace = 1.0 if slowdown.adaptive else slowdown.value
    fetcher = Fetcher(
        client,
        _Source(fake.now),
        buffer,
        clock=clock,
        window_s=interval,
        slice_s=slice_s,
        pace=pace,
    )  # type: ignore[arg-type]
    recorder = _Recorder(fake)
    player = Player(
        buffer,
        recorder,  # type: ignore[arg-type]
        slowdown=slowdown,
        clock=clock,
        tz="UTC",
        marker=list[str]().append,
        now=fake.now,
        sleep=fake.sleep,
    )
    peak = 0
    while fake.elapsed < seconds:
        for _ in range(1000):
            if fetcher.step() > 0:
                break
        player.step()
        peak = max(peak, len(buffer))
        fake.elapsed += 0.1
    return client, buffer, fetcher, player, recorder, peak


def _no_lookahead_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(player_module, "LOOKAHEAD_TARGET_S", 1e9)
    monkeypatch.setattr(player_module, "LOOKAHEAD_MAX_S", 1e9)


def _consecutive(names: list[str]) -> bool:
    first = int(names[0][1:])
    return names == [f"m{first + n}" for n in range(len(names))]


def _unplayed(fetcher: Fetcher, buffer: Buffer, player: Player) -> int:
    return len(buffer) + len(fetcher._pending) + len(fetcher._carry) + (player._held is not None)


def test_fixed_backpressure_stops_at_the_cap_and_loses_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _no_lookahead_limit(monkeypatch)
    client, buffer, fetcher, player, recorder, peak = _simulate(100, _FIXED[16], 300)

    assert peak == _CAP
    assert buffer.skipped == 0
    assert len(recorder.shown) + _unplayed(fetcher, buffer, player) == client.served
    assert len(recorder.shown) > 1000


def test_fixed_backpressure_resumes_once_the_player_has_drained_the_buffer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _no_lookahead_limit(monkeypatch)
    client, *_, recorder, _peak = _simulate(100, _FIXED[16], 600)

    assert client.served > _CAP + 2000
    assert _consecutive([name for _, name in recorder.shown])


def test_adaptive_keeps_fetching_and_accounts_for_every_row() -> None:
    client, buffer, fetcher, player, recorder, peak = _simulate(
        1000, Slowdown(adaptive=True, value=5.0), 60, capacity=30_000
    )

    assert peak < 22_500
    assert buffer.skipped > 0
    assert (
        len(recorder.shown) + buffer.skipped + _unplayed(fetcher, buffer, player) == client.served
    )
    assert len(recorder.shown) == pytest.approx(5 * 60, abs=5)
    assert fetcher._start >= _NOW - 1800 + 59


def test_adaptive_under_the_rate_loses_nothing_and_stays_in_order() -> None:
    _c, buffer, _f, _p, recorder, _ = _simulate(3, Slowdown(adaptive=True, value=5.0), 120)

    assert buffer.skipped == 0
    assert _consecutive([name for _, name in recorder.shown])
    assert len(recorder.shown) >= 3 * 115


def test_windows_tile_and_are_never_narrower_than_five_seconds() -> None:
    client, *_ = _simulate(3, Slowdown(), 120, interval=1.0, slice_s=9.0)

    start = _NOW - 1800
    assert client.windows[0] == (start, start + 5)
    assert all(
        b[0] == a[1] and b[1] - b[0] == 5
        for a, b in zip(client.windows, client.windows[1:], strict=False)
    )


def test_the_first_row_shows_at_the_first_query_even_at_sixteenfold_slowdown() -> None:
    *_, recorder, _ = _simulate(5, _FIXED[16], 1)

    assert recorder.times[0] == 0.0


def test_a_full_page_resumes_inside_its_window_and_loses_or_repeats_no_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(player_module, "FOLLOW_BATCH_LIMIT", 25)

    client, _b, _f, _p, recorder, _ = _simulate(
        30, Slowdown(adaptive=True, value=1000.0), 30, interval=10.0, slice_s=10.0
    )

    names = [name for _, name in recorder.shown]
    assert _consecutive(names)
    assert len(names) > 100
    assert client.resumed > 0


# -- real threads ----------------------------------------------------------------------------


class _Boom(Exception):
    pass


class _Limited(_Recorder):
    def __init__(self, limit: int, error: BaseException) -> None:
        super().__init__()
        self.limit = limit
        self.error = error

    def format(self, rows: RowSet) -> list[str]:
        super().format(rows)
        if len(self.shown) >= self.limit:
            raise self.error
        return []


def test_threaded_backpressure_holds_the_cap_and_loses_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _no_lookahead_limit(monkeypatch)
    monkeypatch.setattr(player_module, "BUFFER_CAP", 20)
    sizes: list[int] = []
    add = Buffer.add

    def watched(self: Buffer, items: list[Item]) -> list[Item]:
        rest = add(self, items)
        sizes.append(len(self))
        return rest

    monkeypatch.setattr(Buffer, "add", watched)
    client = _Client(200)
    recorder = _Limited(60, _Stop())

    with pytest.raises(_Stop):
        run_replay(
            client,  # type: ignore[arg-type]
            source=_Source(),
            formatter=recorder,  # type: ignore[arg-type]
            clock=ReplayClock(_NOW, 1800),
            slowdown=Slowdown(value=1.0),
            interval=5.0,
            tz="UTC",
            table=False,
        )

    assert max(sizes) == 20
    assert len(recorder.shown) == 60
    assert _consecutive([name for _, name in recorder.shown])
    assert client.closed


def test_ctrl_c_prints_the_notice_first_closes_the_client_and_leaves_no_noise(
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = _Client(50)
    recorder = _Limited(3, KeyboardInterrupt())

    with pytest.raises(KeyboardInterrupt):
        run_replay(
            client,  # type: ignore[arg-type]
            source=_Source(),
            formatter=recorder,  # type: ignore[arg-type]
            clock=ReplayClock(_NOW, 1800),
            slowdown=Slowdown(value=4.0),
            interval=5.0,
            tz="UTC",
            table=False,
        )

    assert capsys.readouterr().err == "\n^C received, exiting...\n"
    assert client.closed


class _Blocked:
    """A client whose query hangs until ``close``, like a dead connection."""

    def __init__(self) -> None:
        self.release = threading.Event()
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.release.wait(10)
        raise _Boom

    def close(self) -> None:
        self.closed = True
        self.release.set()


def test_ctrl_c_is_prompt_while_a_query_is_blocked(capsys: pytest.CaptureFixture[str]) -> None:
    client = _Blocked()
    timer = threading.Timer(0.2, _thread.interrupt_main)
    timer.start()
    began = time.monotonic()

    with pytest.raises(KeyboardInterrupt):
        run_replay(
            client,  # type: ignore[arg-type]
            source=_Source(),
            formatter=_Recorder(),  # type: ignore[arg-type]
            clock=ReplayClock(_NOW, 1800),
            slowdown=Slowdown(),
            interval=5.0,
            tz="UTC",
            table=False,
        )

    timer.cancel()
    assert time.monotonic() - began < 2
    assert client.closed
    assert capsys.readouterr().err.startswith("\n^C received, exiting...")


def test_a_failed_query_reaches_the_main_thread() -> None:
    client = _Blocked()
    client.release.set()

    with pytest.raises(_Boom):
        run_replay(
            client,  # type: ignore[arg-type]
            source=_Source(),
            formatter=_Recorder(),  # type: ignore[arg-type]
            clock=ReplayClock(_NOW, 1800),
            slowdown=Slowdown(),
            interval=5.0,
            tz="UTC",
            table=False,
        )

    assert client.closed


def test_the_total_of_skipped_rows_goes_to_stderr_at_exit(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = _Client(100)
    recorder = _Limited(5, _Stop())

    with pytest.raises(_Stop):
        run_replay(
            client,  # type: ignore[arg-type]
            source=_Source(),
            formatter=recorder,  # type: ignore[arg-type]
            clock=ReplayClock(_NOW, 1800),
            slowdown=Slowdown(adaptive=True, value=20.0),
            buffer_rows=100,
            interval=5.0,
            tz="UTC",
            table=False,
        )

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "rows skipped, " in captured.err
    assert captured.err.rstrip().splitlines()[-1].startswith("replay skipped ")
    assert captured.err.rstrip().splitlines()[-1].endswith(" rows in total")


def test_no_total_is_printed_when_nothing_was_skipped(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(_Stop):
        run_replay(
            _Client(5),  # type: ignore[arg-type]
            source=_Source(),
            formatter=_Limited(3, _Stop()),  # type: ignore[arg-type]
            clock=ReplayClock(_NOW, 1800),
            slowdown=Slowdown(),
            interval=5.0,
            tz="UTC",
            table=False,
        )

    assert "replay skipped" not in capsys.readouterr().err


# -- bursty arrivals (logs by InsertedAt) -----------------------------------------------------


class _BurstClient:
    """Logs by arrival: ``burst`` rows every ``period`` seconds, oldest event time first."""

    def __init__(self, burst: int, period: int) -> None:
        self.burst, self.period = burst, period

    def execute(self, statement: SqlStatement) -> RowSet:
        lo, hi = statement.params["lo"], statement.params["hi"]
        columns = tuple(ColumnMeta(name=n, ch_type="") for n in ("msg", "__cursor_ts"))
        rows = tuple(
            (f"{s}:{k}", str(s))
            for s in range(lo, hi)
            if s % self.period == 2
            for k in range(self.burst)
        )
        return RowSet(columns=columns, rows=rows, row_count=len(rows))

    def close(self) -> None:
        pass


def test_bursty_logs_print_every_row_in_order_without_a_gap() -> None:
    fake = _Time()
    clock = ReplayClock(_NOW, 60, wall=fake.wall)
    slowdown = Slowdown(adaptive=True, value=5.0)
    buffer = Buffer(purge=True, tz="UTC")
    fetcher = Fetcher(
        _BurstClient(40, 10),  # type: ignore[arg-type]
        _Source(fake.now),
        buffer,
        clock=clock,
        window_s=10.0,
        slice_s=5.0,
    )
    recorder = _Recorder(fake)
    player = _player(buffer, fake, slowdown, recorder, delay_s=60)
    while fake.elapsed < 120:
        for _ in range(1000):
            if fetcher.step() > 0:
                break
        player.step()
        fake.elapsed += 0.1

    names = [msg for _, msg in recorder.shown]
    assert names[:80] == [f"{s}:{k}" for s in (_NOW - 58, _NOW - 48) for k in range(40)]
    assert max(b - a for a, b in pairwise(recorder.times)) < 2.5
    assert buffer.skipped == 0


# -- reset after an outage ---------------------------------------------------------------------


def _outage_run(
    slowdown: Slowdown, max_lag: float, delay_s: int = 60
) -> tuple[_Time, Buffer, _Recorder, list[str], Fetcher]:
    """Play 100 s, freeze the fetcher for 2 h while the player keeps ticking, then resume."""
    fake, notes = _Time(), []
    clock = ReplayClock(_NOW, delay_s, wall=fake.wall)
    buffer = Buffer(purge=slowdown.adaptive, tz="UTC")
    fetcher = Fetcher(
        _Client(50),  # type: ignore[arg-type]
        _Source(fake.now),
        buffer,
        clock=clock,
        window_s=10.0,
        slice_s=5.0,
        pace=1.0 if slowdown.adaptive else slowdown.value,
        max_lag=0.0 if slowdown.adaptive else max_lag,
    )
    recorder = _Recorder(fake)
    player = _player(
        buffer, fake, slowdown, recorder, delay_s=delay_s, marker=notes, max_lag=max_lag
    )

    def run(seconds: float, *, fetching: bool) -> None:
        end = fake.elapsed + seconds
        while fake.elapsed < end:
            for _ in range(1000):
                if not fetching or fetcher.step() > 0:
                    break
            player.step()
            fake.elapsed += 0.1

    run(100, fetching=True)
    run(7200, fetching=False)
    buffer.covered = float(_NOW)  # data fetched before the freeze stays behind the playing time
    recorder.shown.clear()
    run(20, fetching=True)
    return fake, buffer, recorder, notes, fetcher


def test_an_adaptive_replay_reads_an_outage_window_instead_of_jumping(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake, buffer, recorder, notes, fetcher = _outage_run(Slowdown(adaptive=True, value=5.0), 120)

    assert "not fetched" not in capsys.readouterr().err
    assert fetcher._start >= _NOW + fake.elapsed - 70
    assert recorder.shown
    assert buffer.skipped > 0
    assert notes and all("rows skipped" in note for note in notes)


def test_max_lag_halves_an_old_backlog_in_one_block() -> None:
    marks: list[str] = []
    stale = _items({0: 600}, base=_NOW - 7200)
    current = _items(dict.fromkeys(range(10), 1), base=_NOW - 70)
    buffer = _buffer([*stale, *current], purge=True)
    player = _player(
        buffer,
        _Time(),
        Slowdown(adaptive=True, value=5.0),
        delay_s=60,
        marker=marks,
        max_lag=120,
    )

    player.step()
    player.step()

    assert len(marks) == 1
    assert marks[0].startswith("[600 rows skipped") or marks[0].endswith("over --max-lag]")
    assert buffer.peek_stamp() >= _NOW - 180  # type: ignore[operator]


def test_max_lag_drops_half_and_leaves_rows_within_the_limit() -> None:
    buffer = _buffer(_items(dict.fromkeys(range(100), 1)), purge=True)

    buffer.expire(10.0)

    assert (len(buffer), buffer.skipped) == (50, 50)
    buffer.expire(10.0)
    assert (len(buffer), len(buffer.notes)) == (50, 1)


def test_a_replay_with_max_lag_off_keeps_playing_the_old_rows() -> None:
    fake, notes = _Time(), []
    stale = _items(dict.fromkeys(range(0, 300), 20), base=_NOW - 7200)
    buffer = _buffer(stale, purge=True)
    player = _player(
        buffer, fake, Slowdown(adaptive=True, value=5.0), delay_s=60, marker=notes, max_lag=0.0
    )
    for _ in range(50):
        player.step()
        fake.elapsed += 0.1

    assert notes == []
    assert buffer.skipped == 0


def test_a_fixed_slowdown_keeps_every_row_without_max_lag() -> None:
    _fake, buffer, _recorder, notes, fetcher = _outage_run(Slowdown(value=4.0), 0)

    assert not any("replay reset" in n for n in notes)
    assert buffer.skipped == 0
    assert fetcher.outage_s == 0.0


class _Flaky:
    """A client whose first ``failures`` queries raise, then serves rows."""

    def __init__(self, failures: int, exc: Exception) -> None:
        self.failures, self.exc = failures, exc
        self.inner = _Client(10)
        self.calls = 0

    def execute(self, statement: SqlStatement) -> RowSet:
        self.calls += 1
        if self.calls <= self.failures:
            raise self.exc
        return self.inner.execute(statement)

    def close(self) -> None:
        pass


def test_a_failed_fetch_backs_off_and_recovers_by_itself(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _Time()
    buffer = Buffer(purge=True, tz="UTC")
    client = _Flaky(3, ConnectionFailed("ping: timed out"))
    fetcher = Fetcher(
        client,  # type: ignore[arg-type]
        _Source(fake.now),
        buffer,
        clock=ReplayClock(_NOW, 1800, wall=fake.wall),
        window_s=10.0,
        slice_s=5.0,
    )
    waits = [fetcher.step() for _ in range(3)]
    fetcher.step()

    assert waits == [1.0, 2.0, 4.0]
    assert len(buffer) > 0
    assert capsys.readouterr().err.count("fetch failed: ping: timed out, retrying") == 1


def test_a_query_that_hangs_is_cut_off_and_counted_as_failed() -> None:
    fake = _Time()
    release = threading.Event()

    class Hung:
        closed = False

        def execute(self, statement: SqlStatement) -> RowSet:
            release.wait(5)
            return _Client(1).execute(statement)

        def close(self) -> None:
            self.closed = True

    client = Hung()
    fetcher = Fetcher(
        client,  # type: ignore[arg-type]
        _Source(fake.now),
        Buffer(purge=True, tz="UTC"),
        clock=ReplayClock(_NOW, 1800, wall=fake.wall),
        window_s=10.0,
        query_timeout=0.05,
    )

    assert fetcher.step() == 1.0
    assert client.closed
    release.set()


def test_a_fatal_query_error_still_reaches_the_main_thread() -> None:
    fake = _Time()
    fetcher = Fetcher(
        _Flaky(1, ValueError("bad sql")),  # type: ignore[arg-type]
        _Source(fake.now),
        Buffer(purge=True, tz="UTC"),
        clock=ReplayClock(_NOW, 1800, wall=fake.wall),
        window_s=10.0,
        query_timeout=5.0,
    )

    with pytest.raises(ValueError, match="bad sql"):
        fetcher.step()


def test_max_lag_below_five_seconds_is_rejected() -> None:
    check_max_lag(None)
    check_max_lag(0)
    check_max_lag(5)
    with pytest.raises(ConfigError):
        check_max_lag(2)
