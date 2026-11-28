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
    PURGE_KEEP,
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
    check_skip_note_every,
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
    skip_every: float = 15.0,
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
        skip_every=skip_every,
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


def test_adaptive_never_shows_more_than_r_rows_a_second_and_skips_the_rest_of_a_dense_second() -> (
    None
):
    fake = _Time()
    recorder = _Recorder(fake)

    _play_all(
        _player(_buffer(_items({0: 200})), fake, Slowdown(adaptive=True, value=5.0), recorder), fake
    )

    gaps = [b - a for a, b in zip(recorder.times, recorder.times[1:], strict=False)]
    assert min(gaps) >= 0.2 - 1e-9
    assert recorder.times[-1] <= 1.0
    assert len(recorder.times) <= 6


def test_adaptive_never_shows_a_sparse_row_later_than_its_time() -> None:
    fake = _Time()
    recorder = _Recorder(fake)

    _play_all(
        _player(
            _buffer(_items({0: 3, 5: 1, 10: 1})),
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


def test_a_purge_drops_the_oldest_due_rows_down_to_a_thousand_and_notes_the_span() -> None:
    buffer = Buffer(purge=True, tz="UTC")
    buffer.playing = 1e9

    buffer.add(_numbered(_CAP))
    assert (len(buffer), buffer.skipped) == (_CAP, 0)
    buffer.add(_numbered(100, _CAP))

    assert (len(buffer), buffer.skipped) == (PURGE_KEEP, 2100)
    head = buffer.pop()
    assert head is not None
    assert head.notes == ["[2100 rows skipped, 00:00:00 to 00:34:59]"]
    assert head.row == ("m2100",)


def test_a_second_purge_before_the_note_is_shown_keeps_both_notes() -> None:
    buffer = Buffer(purge=True, tz="UTC")
    buffer.playing = 1e9
    buffer.add(_numbered(_CAP + 1))
    buffer.add(_numbered(2500, _CAP + 1))

    head = buffer.pop()
    assert head is not None
    assert len(head.notes) == 2
    assert buffer.skipped == 2001 + 2500


def test_a_fixed_buffer_takes_rows_up_to_the_cap_and_hands_back_the_rest() -> None:
    buffer = Buffer(purge=False, tz="UTC")

    rest = buffer.add(_numbered(_CAP + 5))

    assert (len(buffer), len(rest), buffer.skipped) == (_CAP, 5, 0)


def test_the_player_prints_a_purge_note_before_the_row_it_precedes() -> None:
    fake = _Time()
    marks: list[str] = []
    buffer = Buffer(purge=True, tz="UTC")
    buffer.playing = 1e9
    buffer.add([Item(0.0, _COLS, (f"m{n}",)) for n in range(_CAP + 1)])
    recorder = _Recorder(fake)

    player = _player(buffer, fake, Slowdown(adaptive=True, value=1000.0), recorder, marker=marks)
    player.step()

    assert "[2001 rows skipped, 00:00:00 to 00:00:00]" in marks
    assert recorder.shown[0][1] == "m2001"


def test_a_purge_never_drops_a_row_that_is_not_yet_due() -> None:
    buffer = Buffer(purge=True, tz="UTC")
    buffer.playing = 1000.0

    buffer.add(_numbered(_CAP + 500))

    stamps = []
    while (item := buffer.pop()) is not None:
        stamps.append(item.stamp)
    assert len(stamps) == _CAP + 500 - 1001
    assert min(stamps) == 1001.0
    assert stamps[-1] == _CAP + 499.0


def test_a_purge_with_nothing_due_keeps_every_row() -> None:
    buffer = Buffer(purge=True, tz="UTC")

    buffer.add(_numbered(_CAP + 500))

    assert (len(buffer), buffer.skipped) == (_CAP + 500, 0)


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
) -> tuple[_Client, Buffer, Fetcher, Player, _Recorder, int]:
    fake = _Time()
    client = _Client(rate)
    clock = ReplayClock(_NOW, delay_s, wall=fake.wall)
    buffer = Buffer(purge=slowdown.adaptive, tz="UTC")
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


def test_adaptive_keeps_fetching_and_purges_instead_of_pausing() -> None:
    client, buffer, fetcher, player, recorder, peak = _simulate(
        1000, Slowdown(adaptive=True, value=5.0), 60
    )

    assert peak <= _CAP + 5 * 1000
    assert buffer.skipped > 0
    assert (
        len(recorder.shown) + buffer.skipped + _unplayed(fetcher, buffer, player) == client.served
    )
    assert len(recorder.shown) <= 5 * 60 + 1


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
    """A client whose query hangs until the client is closed, like a dead connection."""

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
    monkeypatch.setattr(player_module, "BUFFER_CAP", 30)
    monkeypatch.setattr(player_module, "PURGE_KEEP", 10)
    monkeypatch.setattr(player_module, "LOOKAHEAD_TARGET_S", 1.0)
    monkeypatch.setattr(player_module, "LOOKAHEAD_MAX_S", 2.0)
    client = _Client(100)
    recorder = _Limited(5, _Stop())

    with pytest.raises(_Stop):
        run_replay(
            client,  # type: ignore[arg-type]
            source=_Source(),
            formatter=recorder,  # type: ignore[arg-type]
            clock=ReplayClock(_NOW, 1800),
            slowdown=Slowdown(adaptive=True, value=20.0),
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


# -- aggregated skip notes -------------------------------------------------------------------


def _dense_run(skip_every: float, seconds: int) -> tuple[list[str], Buffer]:
    fake, notes = _Time(), []
    buffer = _buffer(_items(dict.fromkeys(range(seconds), 200)), purge=True)
    player = _player(
        buffer, fake, Slowdown(adaptive=True, value=5.0), marker=notes, skip_every=skip_every
    )
    _play_all(player, fake)
    player.flush_skip()
    return notes, buffer


def _noted(notes: list[str]) -> int:
    return sum(int(n.split(" rows")[0].lstrip("[")) for n in notes)


def test_many_skips_inside_the_window_make_one_note_with_the_summed_count() -> None:
    notes, buffer = _dense_run(15.0, 10)

    assert len(notes) == 1
    assert _noted(notes) == buffer.skipped > 1000
    assert notes[0].startswith(f"[{buffer.skipped} rows skipped, 00:00:00 to 00:00:")
    assert notes[0].endswith(", in the last 15 s]")


def test_a_long_run_notes_once_per_window_and_every_skip_is_counted() -> None:
    notes, buffer = _dense_run(15.0, 50)

    assert 3 <= len(notes) <= 4
    assert _noted(notes) == buffer.skipped


def test_skip_note_every_zero_prints_no_inline_note() -> None:
    notes, buffer = _dense_run(0.0, 20)

    assert notes == []
    assert buffer.skipped > 0


@pytest.mark.parametrize("seconds", [0.5, -1.0])
def test_a_skip_note_window_under_one_second_is_rejected(seconds: float) -> None:
    with pytest.raises(ConfigError, match="--skip-note-every"):
        check_skip_note_every(seconds)


@pytest.mark.parametrize("seconds", [0.0, 1.0, 15.0])
def test_a_skip_note_window_of_zero_or_one_second_and_more_is_accepted(seconds: float) -> None:
    check_skip_note_every(seconds)


# -- bursty arrivals (logs by InsertedAt) -----------------------------------------------------


def test_a_burst_spreads_over_the_quiet_gap_that_a_capped_rate_needs() -> None:
    items = [Item(float(s), _COLS, (f"m{n}",)) for n, s in enumerate([0] * 30 + [10])]

    _spread(items, rate=5.0)

    assert items[0].stamp == 0.0
    assert items[29].stamp == pytest.approx(29 * 6 / 30)
    assert items[30].stamp == 10.0


def test_a_burst_never_spreads_past_the_next_stamp_or_the_window_end() -> None:
    items = [Item(float(s), _COLS, (f"m{n}",)) for n, s in enumerate([0] * 100 + [3] * 100)]

    _spread(items, rate=5.0, until=8.0)

    assert max(i.stamp for i in items[:100]) < 3.0
    assert max(i.stamp for i in items[100:]) < 8.0


def test_a_sparse_row_keeps_its_second_under_a_rate() -> None:
    items = [Item(0.0, _COLS, ("a",)), Item(10.0, _COLS, ("b",))]

    _spread(items, rate=5.0, until=20.0)

    assert [i.stamp for i in items] == [0.0, 10.0]


def test_sampling_puts_rows_from_across_the_burst_first() -> None:
    items = [Item(0.0, _COLS, (f"m{n}",)) for n in range(64)]

    _spread(items, sample=True)

    first = [int(i.row[0][1:]) for i in items[:4]]  # type: ignore[index]
    assert first == [0, 32, 16, 48]
    assert sorted(int(i.row[0][1:]) for i in items) == list(range(64))  # type: ignore[index]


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


def test_bursty_logs_at_a_cap_print_steadily_and_sample_each_burst() -> None:
    fake = _Time()
    clock = ReplayClock(_NOW, 60, wall=fake.wall)
    slowdown = Slowdown(adaptive=True, value=5.0)
    buffer = Buffer(purge=True, tz="UTC")
    fetcher = Fetcher(
        _BurstClient(1500, 10),  # type: ignore[arg-type]
        _Source(fake.now),
        buffer,
        clock=clock,
        window_s=10.0,
        slice_s=5.0,
        rate=slowdown.value,
    )
    recorder = _Recorder(fake)
    player = _player(buffer, fake, slowdown, recorder, delay_s=60)
    while fake.elapsed < 120:
        for _ in range(1000):
            if fetcher.step() > 0:
                break
        player.step()
        fake.elapsed += 0.1

    times = [at for at, _ in recorder.shown]
    gaps = [b - a for a, b in pairwise(times)]
    assert len(times) > 550
    assert max(gaps) < 1.5
    indexes = {int(msg.split(":")[1]) for _, msg in recorder.shown}
    assert max(indexes) > 1000
    assert buffer.skipped > 0


def test_the_newest_burst_waits_for_the_next_slice_before_it_is_queued() -> None:
    fake = _Time()
    buffer = Buffer(purge=True, tz="UTC")
    fetcher = Fetcher(
        _BurstClient(100, 10),  # type: ignore[arg-type]
        _Source(fake.now),
        buffer,
        clock=ReplayClock(_NOW, 60, wall=fake.wall),
        window_s=10.0,
        slice_s=5.0,
        rate=5.0,
    )
    fake.elapsed = 10.0
    fetcher.step()

    assert len(buffer) == 0
    assert len(fetcher._tail) == 100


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
        rate=slowdown.value if slowdown.adaptive else None,
        max_lag=max_lag,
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


def test_an_adaptive_replay_after_a_two_hour_outage_resets_and_shows_current_rows(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake, _buffer, recorder, notes, _fetcher = _outage_run(Slowdown(adaptive=True, value=5.0), 120)

    err = capsys.readouterr().err
    assert err.count("[fetch resumed after 2h") == 1
    assert "not fetched]" in err
    current = _NOW + fake.elapsed - 60
    shown = [int(msg[1:]) // 50 for _, msg in recorder.shown]
    assert min(shown) > current - 120
    first = recorder.shown[0][0]
    window = [at for at, _ in recorder.shown if at < first + 10]
    assert len(window) >= 40
    assert [n for n in notes if "replay reset" in n] == []


def test_stale_rows_behind_the_clock_trigger_one_reset_note_and_the_rest_flows() -> None:
    fake, notes = _Time(), []
    slowdown = Slowdown(adaptive=True, value=5.0)
    stale = _items(dict.fromkeys(range(0, 300), 20), base=_NOW - 7200)
    current = _items(dict.fromkeys(range(0, 60), 20), base=_NOW - 60 + 5)
    for item in current:
        item.row = (f"c{item.row[0]}",)
    buffer = _buffer([*stale, *current], purge=True)
    buffer.covered = float(_NOW)
    recorder = _Recorder(fake)
    player = _player(buffer, fake, slowdown, recorder, delay_s=60, marker=notes, max_lag=120)
    player.step()
    fake.elapsed += 1
    while fake.elapsed < 20:
        player.step()
        fake.elapsed += 0.1

    resets = [n for n in notes if n.startswith("[replay reset: jumped 1h59m")]
    assert len(resets) == 1
    assert resets[0].endswith("5999 rows dropped]")
    assert len(recorder.shown) >= 80
    assert all(msg.startswith("cm") for _, msg in recorder.shown[1:])


def test_a_replay_with_max_lag_off_keeps_playing_the_old_rows() -> None:
    fake, notes = _Time(), []
    stale = _items(dict.fromkeys(range(0, 300), 20), base=_NOW - 7200)
    buffer = _buffer(stale, purge=True)
    buffer.covered = float(_NOW)
    player = _player(
        buffer, fake, Slowdown(adaptive=True, value=5.0), delay_s=60, marker=notes, max_lag=0.0
    )
    for _ in range(50):
        player.step()
        fake.elapsed += 0.1

    assert not any("replay reset" in n for n in notes)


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
