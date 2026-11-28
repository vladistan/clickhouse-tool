"""Slices, look-ahead, deadline pacing and play statistics of the replay path."""

from __future__ import annotations

import itertools

import pytest

import clickhouse_tool.cli.player as player_module
from clickhouse_tool.cli.player import Buffer, Fetcher, Item, Player, PlayStats
from clickhouse_tool.cli.replay import Replay, ReplayClock, Slowdown, check_buffer
from clickhouse_tool.core import tracing
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters.flowpair import FlowPairer

from .test_flow_pairing import _BASE, _Flows, _tcp

pytestmark = pytest.mark.unit

_COLS = (ColumnMeta(name="msg", ch_type=""),)
_CURSOR = ("msg", "__cursor_ts", "__cursor_n")


class _Time:
    def __init__(self) -> None:
        self.elapsed = 0.0

    def now(self) -> float:
        return self.elapsed

    def wall(self) -> float:
        return _BASE + 1800 + self.elapsed

    def sleep(self, seconds: float) -> None:
        self.elapsed += seconds


class _Source(Replay):
    stamp_column = "__cursor_ts"

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return SqlStatement(sql="w", params={"lo": start, "hi": end, "after": after})


class _Rows:
    """``rate`` rows per replay second, paged like the database."""

    def __init__(self, rate: int) -> None:
        self.rate = rate
        self.windows: list[tuple[int, int]] = []

    def execute(self, statement: SqlStatement) -> RowSet:
        lo, hi, after = (statement.params[k] for k in ("lo", "hi", "after"))
        first = lo * self.rate if after is None else int(after[1]) + 1
        last = min(hi * self.rate, first + int(vars(player_module)["FOLLOW_BATCH_LIMIT"]))
        self.windows.append((lo, hi))
        rows = tuple((f"m{n}", str(n // self.rate), str(n)) for n in range(first, last))
        columns = tuple(ColumnMeta(name=n, ch_type="") for n in _CURSOR)
        return RowSet(columns=columns, rows=rows, row_count=len(rows))

    def close(self) -> None:
        pass


def _fetcher(client: object, fake: _Time, buffer: Buffer, **options: object) -> Fetcher:
    clock = ReplayClock(_BASE + 1800, 1800, wall=fake.wall)
    return Fetcher(client, _Source(fake.now), buffer, clock=clock, window_s=60, **options)  # type: ignore[arg-type]


def _drain(buffer: Buffer) -> list[str]:
    names = []
    while (item := buffer.pop()) is not None:
        names.append(str(item.row[0]))
    return names


@pytest.fixture
def unlimited(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(player_module, "LOOKAHEAD_TARGET_S", 1e9)
    monkeypatch.setattr(player_module, "LOOKAHEAD_MAX_S", 1e9)


# -- slices ----------------------------------------------------------------------------------


@pytest.mark.usefixtures("unlimited")
def test_slices_tile_the_window_and_every_row_arrives_once() -> None:
    fake, client, buffer = _Time(), _Rows(3), Buffer(purge=False, tz="UTC")
    fetcher = _fetcher(client, fake, buffer, slice_s=5)

    for _ in range(6):
        assert fetcher.step() == 0.0

    start = _BASE
    assert client.windows == [(start + 5 * i, start + 5 * i + 5) for i in range(6)]
    assert _drain(buffer) == [f"m{n}" for n in range(start * 3, (start + 30) * 3)]


def test_a_slice_is_never_wider_than_the_interval_nor_narrower_than_a_second() -> None:
    fake, buffer = _Time(), Buffer(purge=False, tz="UTC")
    clock = ReplayClock(_BASE + 1800, 1800, wall=fake.wall)

    wide = Fetcher(_Rows(1), _Source(), buffer, clock=clock, window_s=10, slice_s=50)  # type: ignore[arg-type]
    thin = Fetcher(_Rows(1), _Source(), buffer, clock=clock, window_s=10, slice_s=0.2)  # type: ignore[arg-type]

    assert (wide._end - wide._start, thin._end - thin._start) == (10, 1)


def test_a_slice_over_the_row_cap_is_halved_refetched_and_loses_no_row(
    monkeypatch: pytest.MonkeyPatch, unlimited: None
) -> None:
    monkeypatch.setattr(player_module, "FOLLOW_BATCH_LIMIT", 40)
    fake, client, buffer = _Time(), _Rows(10), Buffer(purge=False, tz="UTC")
    fetcher = _fetcher(client, fake, buffer, slice_s=10)

    for _ in range(8):
        fetcher.step()

    spans = [hi - lo for lo, hi in client.windows[:4]]
    assert spans[:3] == [10, 5, 3]
    names = _drain(buffer)
    assert names == [f"m{n}" for n in range(_BASE * 10, _BASE * 10 + len(names))]
    assert len(names) >= 60


def test_a_split_is_tagged_on_the_fetch_span(
    monkeypatch: pytest.MonkeyPatch, unlimited: None
) -> None:
    monkeypatch.setattr(player_module, "FOLLOW_BATCH_LIMIT", 40)
    tags: list[tuple[str, object]] = []

    class _T(tracing.Trace):
        def tag(self, key: str, value: object) -> None:
            tags.append((key, value))

    monkeypatch.setattr(tracing, "begin", lambda *a, **k: _T(None))
    fake, buffer = _Time(), Buffer(purge=False, tz="UTC")
    _fetcher(_Rows(10), fake, buffer, slice_s=10).step()

    assert ("slice_split", True) in tags


@pytest.mark.usefixtures("unlimited")
def test_a_pair_spanning_a_slice_boundary_still_merges() -> None:
    def rows(second: int) -> list[tuple[object, ...]]:
        return {4: [_tcp(4, 1, False)], 5: [_tcp(5, 1, True)]}.get(second, [])

    fake, buffer = _Time(), Buffer(purge=False, tz="UTC")
    clock = ReplayClock(_BASE + 1800, 1800, wall=fake.wall)

    fetcher = Fetcher(
        _Flows(rows),  # type: ignore[arg-type]
        _Source(fake.now),
        buffer,
        clock=clock,
        window_s=60,
        slice_s=5,
        pairer=FlowPairer(window_s=2.0),
    )
    for _ in range(4):
        fetcher.step()

    items = []
    while (item := buffer.pop()) is not None:
        items.append(item)
    assert len(items) == 1
    assert items[0].back is not None


# -- look-ahead ------------------------------------------------------------------------------


def _loaded(pace: float, covered: float, playing: float | None, rows: int = 1) -> Fetcher:
    fake, buffer = _Time(), Buffer(purge=False, tz="UTC")
    fetcher = _fetcher(_Rows(1), fake, buffer, pace=pace, buffer_s=50.0)
    buffer.add([Item(float(n), _COLS, (f"m{n}",)) for n in range(rows)])
    buffer.covered = float(_BASE) + covered
    buffer.playing = None if playing is None else float(_BASE) + playing
    return fetcher


def test_look_ahead_backs_off_at_the_target_plus_20_percent_and_resumes_below_it() -> None:
    fetcher = _loaded(1.0, covered=59, playing=0)
    assert fetcher._backed_off() is False

    fetcher._buffer.covered = float(_BASE) + 60
    assert fetcher._backed_off() is True

    fetcher._buffer.covered = float(_BASE) + 55
    assert fetcher._backed_off() is True

    fetcher._buffer.covered = float(_BASE) + 49
    assert fetcher._backed_off() is False


def test_look_ahead_counts_display_seconds_so_a_slowdown_shortens_it() -> None:
    assert _loaded(1.0, covered=20, playing=0)._backed_off() is False
    assert _loaded(4.0, covered=20, playing=0)._backed_off() is True


def test_an_empty_buffer_always_fetches() -> None:
    fetcher = _loaded(1.0, covered=500, playing=0, rows=0)

    assert fetcher._backed_off() is False


def test_the_fetcher_idles_while_backed_off_and_runs_again_after_a_drain() -> None:
    fetcher = _loaded(1.0, covered=80, playing=0)

    assert fetcher.step() == player_module.SLICE_S
    assert fetcher._client.windows == []  # type: ignore[attr-defined]

    fetcher._buffer.playing = float(_BASE) + 70
    fetcher.step()
    assert fetcher._client.windows != []  # type: ignore[attr-defined]


# -- deadline pacing -------------------------------------------------------------------------


def _player(
    buffer: Buffer, fake: _Time, slowdown: Slowdown, stats: PlayStats | None = None
) -> Player:
    return Player(
        buffer,
        _Shown(fake),  # type: ignore[arg-type]
        slowdown=slowdown,
        clock=ReplayClock(_BASE + 1800, 1800, wall=fake.wall),
        tz="UTC",
        marker=list[str]().append,
        now=fake.now,
        sleep=fake.sleep,
        stats=stats,
    )


class _Shown:
    streaming = False

    def __init__(self, fake: _Time) -> None:
        self.fake = fake
        self.shown: list[tuple[float, str]] = []

    def format(self, rows: RowSet) -> list[str]:
        self.shown.append((self.fake.elapsed, str(rows.rows[0][0])))
        return [str(rows.rows[0][0])]


def _rated(count: int) -> Buffer:
    buffer = Buffer(purge=True, tz="UTC")
    buffer.add([Item(float(n // 5), _COLS, (f"m{n}",)) for n in range(count)])
    return buffer


def test_a_late_tick_prints_the_oldest_due_rows_together_and_skips_the_rest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writes: list[list[str]] = []
    monkeypatch.setattr(player_module, "_emit_batch", lambda lines: writes.append(list(lines)))
    fake, buffer = _Time(), _rated(20)
    player = _player(buffer, fake, Slowdown(adaptive=True, value=5.0))
    player.step()
    assert len(writes) == 1

    assert buffer.skipped == 4  # m1..m4 were due with m0 and over its credit

    fake.elapsed = 1.0  # a stall of 0.8 s: the 5 rows of second 1 print in one write
    player.step()
    assert writes[-1] == ["m5", "m6", "m7", "m8", "m9"]

    fake.elapsed = 2.0
    player.step()
    assert [t for t, _ in player._formatter.shown][-1] == 2.0  # type: ignore[attr-defined]


def test_fixed_rows_keep_their_deadlines_after_a_stall() -> None:
    fake = _Time()
    buffer = Buffer(purge=False, tz="UTC")
    buffer.add([Item(float(n), _COLS, (f"m{n}",)) for n in range(6)])
    player = _player(buffer, fake, Slowdown(value=2.0))
    player.step()
    fake.elapsed = 7.0
    while (wait := player.step()) is not None:
        fake.elapsed += wait

    shown = [t for t, _ in player._formatter.shown]  # type: ignore[attr-defined]
    assert shown == [0.0, 7.0, 7.0, 7.0, 8.0, 10.0]


# -- statistics ------------------------------------------------------------------------------


def test_starved_ticks_count_an_empty_buffer_with_data_due() -> None:
    fake = _Time()
    stats = PlayStats(enabled=True, now=fake.now)
    buffer = _rated(1)
    player = _player(buffer, fake, Slowdown(adaptive=True, value=5.0), stats)
    player.step()

    fake.elapsed = 2.0
    buffer.covered = 0.0
    assert player._starved() is True
    buffer.covered = 100.0
    assert player._starved() is False

    stats.sample(0, True)
    stats.sample(7, False)
    assert stats.summary()["starved_ticks"] == 1
    assert (stats.summary()["buffer_min"], stats.summary()["buffer_max"]) == (0, 7)


def test_gaps_and_stutter_follow_the_target_period() -> None:
    stats = PlayStats(enabled=True, period=0.2)
    for at, late in ((0.0, 0.0), (0.2, 0.0), (0.4, 0.0), (1.4, 0.5)):
        stats.printed(at, 1, late)

    summary = stats.summary()
    assert (summary["lines_printed"], summary["max_gap_ms"]) == (4, 1000)
    assert summary["p95_gap_ms"] == 1000
    assert stats.stutter() is False

    stats.printed(2.4, 1, 0.7)
    assert stats.stutter() is True


def test_a_fixed_pace_needs_a_second_of_lateness_to_stutter() -> None:
    stats = PlayStats(enabled=True)
    stats.printed(0.0, 1, 0.9)
    assert stats.stutter() is False
    stats.printed(1.0, 1, 1.1)
    assert stats.stutter() is True


def test_disabled_stats_record_nothing() -> None:
    stats = PlayStats(enabled=False)
    stats.printed(0.0, 3, 5.0)
    stats.sample(5, True)

    assert stats.summary()["lines_printed"] == 0
    assert stats.summary()["starved_ticks"] == 0


def test_a_report_is_sent_once_a_minute_with_the_stutter_tag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[dict[str, object]] = []
    tagged: list[tuple[str, object]] = []

    class _T(tracing.Trace):
        def data(self, key: str, value: object) -> None:
            sent.append({key: value})

        def tag(self, key: str, value: object) -> None:
            tagged.append((key, value))

    ops: list[str] = []

    def begin(op: str, name: str, **data: object) -> tracing.Trace:
        ops.append(op)
        return _T(None)

    monkeypatch.setattr(tracing, "begin", begin)
    fake = _Time()
    stats = PlayStats(enabled=True, now=fake.now, period=0.2)
    stats.printed(0.0, 2, 2.0)
    stats.sample(3, True)

    stats.report(0)
    assert ops == []

    fake.elapsed = 61.0
    stats.report(4)
    assert ops == ["cli.play"]
    assert ("stutter", True) in tagged
    assert {"rows_skipped": 4} in sent
    assert {"lines_printed": 2} in sent

    stats.report(4, force=True)
    assert ops == ["cli.play"]


# -- adaptive playback under a high data rate ------------------------------------------------


def _run_adaptive(
    rate: int, seconds: float, speed: float = 5.0, blocked: tuple[float, float] = (0.0, 0.0)
) -> tuple[_Shown, Buffer, PlayStats, int]:
    """Drive fetcher and player on one fake clock the way the threads do, ticks of at most 0.25 s."""
    fake, buffer = _Time(), Buffer(purge=True, tz="UTC")
    stats = PlayStats(enabled=True, now=fake.now, period=1 / speed)
    slowdown = Slowdown(adaptive=True, value=speed)
    fetcher = _fetcher(_Rows(rate), fake, buffer, slice_s=5, pace=1.0)
    player = _player(buffer, fake, slowdown, stats)
    peak = 0
    while fake.elapsed < seconds:
        while not blocked[0] <= fake.elapsed < blocked[1] and fetcher.step() == 0.0:
            pass
        wait = player.step()
        buffer.playing = player._playing()
        playing = buffer.playing
        future = buffer.future_rows(playing)
        stats.sample(len(buffer), False, due=len(buffer) - future)
        fake.elapsed += min(wait if wait is not None else 0.25, 0.25)
        peak = max(peak, future)
    return player._formatter, buffer, stats, peak  # type: ignore[attr-defined,return-value]


def test_a_high_rate_adaptive_run_prints_r_rows_every_second_without_a_long_gap() -> None:
    shown, buffer, stats, _ = _run_adaptive(100, 130.0)

    times = [t for t, _ in shown.shown]
    first = times[0]
    steady = [t for t in times if t >= first]
    gaps = [b - a for a, b in itertools.pairwise(steady)]
    assert max(gaps) <= 1.5 * 0.2 + 0.25
    window = [t for t in times if first + 20 <= t < first + 120]
    assert 4.5 * 100 <= len(window) <= 5.5 * 100
    assert buffer.skipped > 0
    assert stats.summary()["idle_with_future_ticks"] == 0


def test_a_high_rate_look_ahead_stays_inside_the_row_cap() -> None:
    *_, peak = _run_adaptive(100, 130.0)

    assert peak <= player_module.BUFFER_CAP


def test_the_future_budget_shrinks_with_the_due_backlog() -> None:
    fake, buffer = _Time(), Buffer(purge=True, tz="UTC")
    fetcher = _fetcher(_Rows(1), fake, buffer, pace=1.0)
    buffer.playing = 100.0
    buffer.add([Item(float(n), _COLS, (f"m{n}",)) for n in range(2900)])
    buffer.covered = float(_BASE) + 5

    assert buffer.due_rows(100.0) == 101
    assert buffer.future_rows(100.0) == 2799
    assert fetcher._backed_off() is True


def test_a_low_rate_adaptive_run_prints_every_row_on_time() -> None:
    shown, buffer, *_ = _run_adaptive(2, 40.0)

    names = [name for _, name in shown.shown]
    assert buffer.skipped == 0
    assert names == [f"m{int(names[0][1:]) + n}" for n in range(len(names))]


def test_idle_with_future_rows_for_over_two_seconds_marks_a_stutter() -> None:
    fake = _Time()
    stats = PlayStats(enabled=True, now=fake.now, period=0.2)
    for _ in range(12):
        fake.elapsed += 0.25
        stats.sample(10, False, due=0, future_s=5.0, idle_future=True)

    assert stats.summary()["idle_with_future_ticks"] > 0
    assert stats.summary()["future_depth_max_s"] == 5.0
    assert stats.stutter() is True


def test_a_fixed_pace_never_counts_idle_ticks() -> None:
    fake = _Time()
    stats = PlayStats(enabled=True, now=fake.now)
    for _ in range(20):
        fake.elapsed += 0.25
        stats.sample(10, False, idle_future=True)

    assert stats.summary()["idle_with_future_ticks"] == 0


def test_a_blocked_fetcher_does_not_stop_the_display_while_rows_are_buffered() -> None:
    shown, buffer, stats, _ = _run_adaptive(4, 60.0, blocked=(15.0, 45.0))

    times = [t for t, _ in shown.shown]
    gaps = [b - a for a, b in itertools.pairwise(times) if a >= 15.0 and b <= 45.0]
    assert gaps
    assert max(gaps) <= 1.0
    assert buffer.skipped == 0
    assert stats.summary()["idle_with_future_ticks"] == 0


def test_a_fetcher_slower_than_playback_leaves_a_pause_but_no_skip_burst() -> None:
    shown, buffer, _stats, _ = _run_adaptive(4, 200.0, blocked=(15.0, 150.0))

    names = [name for _, name in shown.shown]
    assert buffer.skipped == 0
    assert names == [f"m{int(names[0][1:]) + n}" for n in range(len(names))]
    assert len(names) > 100


def test_the_buffer_counts_the_time_the_player_waits_for_its_lock() -> None:
    buffer = Buffer(purge=True, tz="UTC")
    buffer.add([Item(0.0, _COLS, ("m",))])

    buffer.take_due(1.0, 1)

    assert buffer.lock_wait >= 0.0


def test_wait_time_is_summed_into_player_wait_ms() -> None:
    stats = PlayStats(enabled=True, now=_Time().now)

    stats.waited(0.25)
    stats.waited(0.5)

    assert stats.summary()["player_wait_ms"] == 750


def _capture_marks(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, object]]]:
    marks: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(tracing, "mark", lambda op, **data: marks.append((op, data)))
    return marks


def test_a_stall_over_two_seconds_is_sent_when_printing_resumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marks = _capture_marks(monkeypatch)
    fake = _Time()
    stats = PlayStats(enabled=True, now=fake.now, period=0.2)
    player = _player(_rated(5), fake, Slowdown(adaptive=True, value=5.0), stats)

    player._watch_stall(1.0, 0.5, False)
    assert marks == []
    player._watch_stall(2.5, 0.5, False)
    player._watch_stall(4.0, 0.5, True)

    assert [op for op, _ in marks] == ["cli.stall"]
    data = marks[0][1]
    assert data["fetcher_state"] == "start"
    assert data["stall_s"] == 4.0
    assert {"stall_start", "stall_end", "buffer_depth", "next_row_ts", "purge_pending"} <= set(data)


def test_a_short_gap_sends_no_stall() -> None:
    fake = _Time()
    player = _player(
        _rated(5), fake, Slowdown(adaptive=True, value=5.0), PlayStats(enabled=True, now=fake.now)
    )

    player._watch_stall(1.0, 0.5, False)
    player._watch_stall(1.5, 0.5, True)

    assert player._stall is None


def test_a_purge_sends_its_event_outside_the_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    marks = _capture_marks(monkeypatch)
    buffer = Buffer(purge=True, tz="UTC")
    buffer.playing = 1e9

    buffer.add([Item(float(n), _COLS, (f"m{n}",)) for n in range(player_module.BUFFER_CAP + 1)])

    assert [op for op, _ in marks] == ["cli.purge"]
    data = marks[0][1]
    assert data["rows_dropped"] == player_module.BUFFER_CAP + 1 - player_module.PURGE_KEEP
    assert data["depth_before"] == player_module.BUFFER_CAP + 1
    assert data["depth_after"] == player_module.PURGE_KEEP


def test_backpressure_and_play_minute_fields_are_reported() -> None:
    fake = _Time()
    buffer = Buffer(purge=True, tz="UTC")
    stats = PlayStats(enabled=True, now=fake.now, period=0.2)
    fetcher = _fetcher(_Rows(1), fake, buffer)
    fetcher._blocked("backed_off")
    stats.observe(0.004, buffer.backpressure)
    stats.timed(slip=0.3, write=0.02, flush=0.01)

    summary = stats.summary()
    assert summary["backpressure_wait_ms"] == 250
    assert summary["wait_on_lock_ms"] == 4
    assert (summary["deadline_slip_ms"], summary["write_ms"], summary["flush_ms"]) == (
        300,
        20.0,
        10.0,
    )
    assert buffer.fetcher_state == "backed_off"


# -- five-minute look-ahead ------------------------------------------------------------------


def test_the_buffer_fills_300_s_ahead_at_100_rows_a_second_without_a_purge() -> None:
    *_, peak = _run_adaptive(100, 60.0)

    assert 0.95 * 300 * 100 <= peak <= 1.2 * 300 * 100 + 5 * 100


def test_the_first_line_prints_while_the_buffer_is_far_from_full() -> None:
    fake, buffer = _Time(), Buffer(purge=True, tz="UTC")
    fetcher = _fetcher(_Rows(100), fake, buffer, slice_s=5, pace=1.0)
    player = _player(buffer, fake, Slowdown(adaptive=True, value=5.0))

    fetcher.step()
    player.step()

    assert player._formatter.shown  # type: ignore[attr-defined]
    assert buffer.covered - float(_BASE + 1800 - 1800) < 300


def test_the_row_cap_cuts_the_look_ahead_short_and_is_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(player_module, "BUFFER_CAP", 2000)

    *_, peak = _run_adaptive(100, 60.0)

    assert peak <= 2000 + 5 * 100
    assert peak >= 2000 - 5 * 100


def test_the_cap_hit_and_the_fetch_figures_reach_the_report() -> None:
    fake = _Time()
    stats = PlayStats(enabled=True, now=fake.now)
    stats.sample(5, False, future_s=120.0)
    stats.sample(5, False, future_s=90.0)
    stats.fetch_state(6000, True)
    fake.elapsed = 60.0

    summary = stats.summary()

    assert summary["buffer_ahead_s_min"] == 90.0
    assert summary["fetch_rows_per_s"] == 100.0
    assert summary["buffer_cap_hit"] is True


@pytest.mark.parametrize("seconds", [0.0, 5.0, 300.0])
def test_a_buffer_of_5_seconds_or_more_is_accepted(seconds: float) -> None:
    if seconds < 5:
        with pytest.raises(ConfigError, match="--buffer"):
            check_buffer(seconds)
    else:
        check_buffer(seconds)
