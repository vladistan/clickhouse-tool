"""Pairing in the plain, follow and replay paths, and the flows options that control it."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime

import pytest
from typer.testing import CliRunner

import clickhouse_tool.cli.commands.flows as flows_module
from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.main import app
from clickhouse_tool.cli.player import Buffer, Fetcher, Item, Player, run_replay
from clickhouse_tool.cli.replay import Replay, ReplayClock, Slowdown
from clickhouse_tool.cli.runner import run_follow, run_statement
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters.flowline import FlowLayout, FlowLineFormatter
from clickhouse_tool.formatters.flowpair import (
    FlowPairer,
    PairedLineFormatter,
    PairingFlowFormatter,
)

pytestmark = pytest.mark.unit

runner = CliRunner()
_NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
_NAMES = (
    "ts", "srcaddr", "srcport", "dstaddr", "dstport", "protocol", "tcp_flags", "exporter",
    "flow_direction", "adjusted_bytes", "adjusted_packets",
)  # fmt: skip
_CURSOR = ("__cursor_ts", "__cursor_ins", "__cursor_start", "__cursor_tie")


def _flow(clock: str, src: str, dst: str, flags: int, packets: int) -> tuple[object, ...]:
    ports = {"203.0.113.5": 63986, "203.0.113.9": 443}
    return (
        f"2026-01-01 {clock}", src, ports.get(src, 1), dst, ports.get(dst, 1), 6, flags,
        "203.0.113.99", "both", 100, packets,
    )  # fmt: skip


_REQUEST = _flow("11:59:00", "203.0.113.5", "203.0.113.9", 6, 2)
_REPLY = _flow("11:59:01", "203.0.113.9", "203.0.113.5", 18, 1)


def _set(
    rows: list[tuple[object, ...]], *, cursor: bool = False, zone_s: int | None = None
) -> RowSet:
    """Rows with their cursor columns; with ``zone_s`` each cursor stamp is the row's real start epoch."""
    names = [*_NAMES, *(_CURSOR if cursor else ())]

    def extra(row: tuple[object, ...]) -> tuple[str, ...]:
        if not cursor:
            return ()
        if zone_s is None:
            return ("1767268740", "1767268740", "1767268740", "7")
        stamp = str(
            int(datetime.fromisoformat(str(row[0])).replace(tzinfo=UTC).timestamp()) - zone_s
        )
        return (stamp, stamp, stamp, "7")

    return RowSet(
        columns=tuple(ColumnMeta(name=n, ch_type="") for n in names),
        rows=tuple((*row, *extra(row)) for row in rows),
        row_count=len(rows),
    )


def _pairing(**kwargs: object) -> PairingFlowFormatter:
    inner = FlowLineFormatter(FlowLayout(terminal=False, tz="UTC", clock=lambda: _NOW))
    return PairingFlowFormatter(inner, **kwargs)  # type: ignore[arg-type]


class _Client:
    def __init__(self, *results: RowSet | BaseException) -> None:
        self._results = list(results)
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        result = self._results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    def close(self) -> None:
        self.closed = True


def _printed(capsys: pytest.CaptureFixture[str]) -> list[str]:
    return capsys.readouterr().out.splitlines()


def test_a_plain_run_prints_a_merged_pair_and_then_the_lone_flows(
    capsys: pytest.CaptureFixture[str],
) -> None:
    lone = _flow("11:50:00", "203.0.113.7", "203.0.113.8", 16, 4)
    client = _Client(_set([_REPLY, _REQUEST, lone]))

    run_statement(
        client,  # type: ignore[arg-type]
        SqlStatement(sql="SELECT 1"),
        _pairing(descending=True),
    )

    lines = _printed(capsys)
    assert len(lines) == 2
    assert "⛔/🤝" in lines[0]
    assert "203.0.113.7" in lines[1]
    assert client.closed


def test_follow_prints_a_pair_split_over_two_polls_once(
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = _Client(
        _set([_REQUEST], cursor=True), _set([_REPLY], cursor=True), KeyboardInterrupt()
    )

    with pytest.raises(KeyboardInterrupt):
        run_follow(
            client,  # type: ignore[arg-type]
            formatter=_pairing(),
            since=("0", "0", "0"),
            poll_interval=0.0,
            sleep=lambda _s: None,
            build_poll=lambda _at: SqlStatement(sql="SELECT 1"),
        )

    lines = _printed(capsys)
    assert len(lines) == 1
    assert "2/1" in lines[0]


def test_follow_ctrl_c_prints_the_flows_still_waiting(capsys: pytest.CaptureFixture[str]) -> None:
    client = _Client(_set([_REQUEST], cursor=True), KeyboardInterrupt())

    with pytest.raises(KeyboardInterrupt):
        run_follow(
            client,  # type: ignore[arg-type]
            formatter=_pairing(),
            since=("0", "0", "0"),
            poll_interval=0.0,
            sleep=lambda _s: None,
            build_poll=lambda _at: SqlStatement(sql="SELECT 1"),
        )

    captured = capsys.readouterr()
    assert len(captured.out.splitlines()) == 1
    assert "^C received" in captured.err


def test_follow_prints_a_lone_flow_once_it_waited_its_hold_time(
    capsys: pytest.CaptureFixture[str],
) -> None:
    wall = [0.0]
    formatter = _pairing(hold_s=10.0, clock=lambda: wall[0])
    client = _Client(_set([_REQUEST], cursor=True), _set([], cursor=True), KeyboardInterrupt())
    ticks = iter([0.0, 20.0])

    def after_first(_at: tuple[str, ...]) -> SqlStatement:
        wall[0] = next(ticks, 20.0)
        return SqlStatement(sql="SELECT 1")

    with pytest.raises(KeyboardInterrupt):
        run_follow(
            client,  # type: ignore[arg-type]
            formatter=formatter,
            since=("0", "0", "0"),
            poll_interval=0.0,
            sleep=lambda _s: None,
            build_poll=after_first,
        )

    assert len(_printed(capsys)) == 1


def test_follow_releases_a_held_line_by_age_while_the_next_poll_is_still_running() -> None:
    wall = [0.0]
    formatter = _pairing(hold_s=10.0, clock=lambda: wall[0])
    released: list[str] = []
    real_idle = formatter.idle

    def idle() -> Iterator[str]:
        lines = list(real_idle())
        released.extend(lines)
        return iter(lines)

    formatter.idle = idle  # type: ignore[method-assign]

    class Slow(_Client):
        def execute(self, statement: SqlStatement) -> RowSet:
            if len(self._results) == 1:
                deadline = time.monotonic() + 5
                while not formatter._pairer._slots and time.monotonic() < deadline:
                    time.sleep(0.01)
                wall[0] = 20.0
                while not released and time.monotonic() < deadline:
                    time.sleep(0.05)
            return super().execute(statement)

    client = Slow(_set([_REQUEST], cursor=True), KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt):
        run_follow(
            client,  # type: ignore[arg-type]
            formatter=formatter,
            since=("0", "0", "0"),
            poll_interval=0.0,
            sleep=lambda _s: None,
            build_poll=lambda _at: SqlStatement(sql="SELECT 1"),
        )

    assert len(released) == 1


def _items(*rows: tuple[object, ...]) -> list[Item]:
    columns = _set([]).columns
    return [Item(float(i), columns, row) for i, row in enumerate(rows)]


def test_the_replay_player_merges_rows_it_shows_one_at_a_time(
    capsys: pytest.CaptureFixture[str],
) -> None:
    buffer = Buffer(purge=False, tz="UTC")
    clock_s = [0.0]
    other = _flow("11:59:05", "203.0.113.7", "203.0.113.8", 16, 4)
    buffer.add(_items(_REQUEST, other, _REPLY))
    player = Player(
        buffer,
        _pairing(),
        slowdown=Slowdown(),
        clock=ReplayClock(1_800_000_000, 60),
        tz="UTC",
        marker=lambda _t: None,
        now=lambda: clock_s[0],
        sleep=lambda _s: None,
    )

    while (wait := player.step()) is not None:
        clock_s[0] += wait
    player._formatter.flush()  # type: ignore[attr-defined]

    lines = _printed(capsys)
    assert len(lines) == 1
    assert "⛔/🤝" in lines[0]


class _Stopped(Exception):
    pass


def test_the_replay_player_prints_waiting_flows_when_the_wall_clock_passes_the_hold(
    capsys: pytest.CaptureFixture[str],
) -> None:
    wall = [0.0]
    buffer = Buffer(purge=False, tz="UTC")
    buffer.add(_items(_REQUEST))
    calls = [0]

    def poll() -> None:
        calls[0] += 1
        wall[0] = 100.0 * calls[0]
        if calls[0] > 2:
            raise _Stopped

    player = Player(
        buffer,
        _pairing(hold_s=50.0, clock=lambda: wall[0]),
        slowdown=Slowdown(),
        clock=ReplayClock(1_800_000_000, 60),
        tz="UTC",
        marker=lambda _t: None,
        now=lambda: 1e9,
        sleep=lambda _s: None,
        idle=lambda _s: None,
    )

    with pytest.raises(_Stopped):
        player.run(poll)

    assert len(_printed(capsys)) == 1


class _Window(Replay):
    stamp_column = "__cursor_ts"

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return SqlStatement(sql="SELECT 1")


class _Noting(PairingFlowFormatter):
    """Signals when it has been given a row."""

    shown = threading.Event()

    def format(self, rows: RowSet) -> Iterator[str]:
        lines = super().format(rows)
        self.shown.set()
        return lines


class _AfterShown(_Client):
    def execute(self, statement: SqlStatement) -> RowSet:
        if not self._results or isinstance(self._results[0], BaseException):
            _Noting.shown.wait(5)
        return super().execute(statement)


def test_replay_ctrl_c_prints_the_flows_still_waiting(capsys: pytest.CaptureFixture[str]) -> None:
    client = _AfterShown(_set([_REQUEST], cursor=True), KeyboardInterrupt())
    began = time.time()
    inner = FlowLineFormatter(FlowLayout(terminal=False, tz="UTC", clock=lambda: _NOW))

    with pytest.raises(KeyboardInterrupt):
        run_replay(
            client,  # type: ignore[arg-type]
            source=_Window(),
            formatter=_Noting(inner),
            clock=ReplayClock(int(began), 1800),
            slowdown=Slowdown(),
            interval=5.0,
            tz="UTC",
            table=True,
        )

    captured = capsys.readouterr()
    assert len(captured.out.splitlines()) == 1
    assert "^C received" in captured.err


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    seen: dict[str, object] = {}
    monkeypatch.setattr(wiring, "load_profile", lambda _n, **_k: ResolvedProfile())

    class _Start:
        def execute(self, statement: SqlStatement) -> RowSet:
            return RowSet(columns=(), rows=(("1800000000", "0", "0"),), row_count=1)

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _Start())
    monkeypatch.setattr(flows_module, "run_statement", lambda _c, _s, f: seen.update(formatter=f))
    monkeypatch.setattr(flows_module, "run_follow", lambda _c, **kw: seen.update(**kw))
    monkeypatch.setattr(flows_module, "run_replay", lambda _c, **kw: seen.update(**kw))
    return seen


def test_pairing_is_on_by_default_with_a_sixty_second_window(
    captured: dict[str, object],
) -> None:
    runner.invoke(app, ["flows"])

    formatter = captured["formatter"]
    assert isinstance(formatter, PairingFlowFormatter)
    assert formatter._window == 60
    assert formatter._descending is True


def test_pair_window_sets_the_window_in_seconds(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--pair-window", "12.5"])

    assert captured["formatter"]._window == 12.5  # type: ignore[attr-defined]


def test_follow_window_is_a_quarter_of_the_interval_but_at_least_one_second(
    captured: dict[str, object],
) -> None:
    runner.invoke(app, ["flows", "--follow", "--interval", "3"])

    formatter = captured["formatter"]
    assert isinstance(formatter, PairingFlowFormatter)
    assert formatter._window == 1.0
    runner.invoke(app, ["flows", "--follow", "--interval", "8"])
    assert captured["formatter"]._window == 2.0  # type: ignore[attr-defined]


def test_follow_hold_defaults_to_fifteen_seconds_and_remembers_sixty(
    captured: dict[str, object],
) -> None:
    runner.invoke(app, ["flows", "--follow", "--interval", "3"])

    formatter = captured["formatter"]
    assert isinstance(formatter, PairingFlowFormatter)
    assert formatter._hold == 15.0
    assert formatter._pairer._remember == 60.0


def test_pair_hold_sets_the_hold_and_needs_follow(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--follow", "--pair-hold", "7"])
    assert captured["formatter"]._hold == 7  # type: ignore[attr-defined]

    result = runner.invoke(app, ["flows", "--pair-hold", "7"])
    assert result.exit_code != 0
    result = runner.invoke(app, ["flows", "--replay", "--delay", "1h", "--pair-hold", "7"])
    assert result.exit_code != 0


def test_one_shot_remembers_nothing(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows"])

    assert captured["formatter"]._pairer._remember == 0  # type: ignore[attr-defined]


def test_follow_window_uses_the_profile_interval(
    captured: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        wiring, "load_profile", lambda _n, **_k: ResolvedProfile(flow_interval=10.0)
    )
    runner.invoke(app, ["flows", "--follow"])

    assert captured["formatter"]._window == 2.5  # type: ignore[attr-defined]
    assert captured["formatter"]._hold == 15.0  # type: ignore[attr-defined]


def test_replay_window_defaults_to_a_quarter_of_the_interval(
    captured: dict[str, object],
) -> None:
    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "--interval", "10"])

    assert isinstance(captured["formatter"], PairedLineFormatter)
    assert captured["pair_window"] == 2.5
    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "--interval", "2"])
    assert captured["pair_window"] == 1.0


def test_replay_window_follows_the_profile_interval(
    captured: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        wiring, "load_profile", lambda _n, **_k: ResolvedProfile(flow_interval=20.0)
    )
    runner.invoke(app, ["flows", "--replay", "--delay", "1h"])

    assert captured["pair_window"] == 5.0


def test_explicit_pair_window_wins_in_replay(captured: dict[str, object]) -> None:
    runner.invoke(
        app, ["flows", "--replay", "--delay", "1h", "--interval", "10", "--pair-window", "7"]
    )

    assert captured["pair_window"] == 7


def test_explicit_pair_window_beats_the_interval(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--follow", "--interval", "3", "--pair-window", "0.2"])

    assert captured["formatter"]._window == 0.2  # type: ignore[attr-defined]


def test_no_pair_leaves_the_line_formatter(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--no-pair", "--no-collapse"])

    assert isinstance(captured["formatter"], FlowLineFormatter)


@pytest.mark.parametrize("fmt", ["json", "ndjson", "toon"])
def test_other_formats_are_never_merged(captured: dict[str, object], fmt: str) -> None:
    runner.invoke(app, ["flows", "-f", fmt])

    assert not isinstance(
        captured["formatter"], (PairingFlowFormatter, PairedLineFormatter, FlowLineFormatter)
    )


def test_follow_delays_every_line_by_the_hold(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--follow", "--interval", "7", "--pair-window", "20"])

    formatter = captured["formatter"]
    assert isinstance(formatter, PairingFlowFormatter)
    assert formatter._hold == 15.0
    assert formatter._window == 20
    assert formatter._descending is False


def test_a_slowed_replay_pairs_before_the_buffer_with_the_unstretched_window(
    captured: dict[str, object],
) -> None:
    args = ["flows", "--replay", "--delay", "1h", "--slowdown", "4", "--pair-window", "30"]
    runner.invoke(app, args)

    assert isinstance(captured["formatter"], PairedLineFormatter)
    assert captured["pair_window"] == 30


def test_replay_no_pair_passes_no_window(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "--no-pair", "--no-collapse"])

    assert isinstance(captured["formatter"], FlowLineFormatter)
    assert captured["pair_window"] is None


def test_collapse_is_on_by_default_and_works_without_pairing(
    captured: dict[str, object],
) -> None:
    runner.invoke(app, ["flows", "--no-pair"])
    formatter = captured["formatter"]
    assert isinstance(formatter, PairingFlowFormatter)
    assert formatter._pairer.collapses
    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "--no-pair"])
    assert captured["collapse"] is True
    assert captured["pair"] is False
    assert captured["pair_window"] is not None


def test_no_collapse_turns_it_off(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--no-collapse"])
    formatter = captured["formatter"]
    assert isinstance(formatter, PairingFlowFormatter)
    assert not formatter._pairer.collapses
    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "--no-collapse"])
    assert captured["collapse"] is False


@pytest.mark.parametrize("fmt", ["json", "ndjson", "toon"])
def test_collapse_never_touches_other_formats(captured: dict[str, object], fmt: str) -> None:
    runner.invoke(app, ["flows", "-f", fmt])
    assert not isinstance(captured["formatter"], PairingFlowFormatter)
    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "-f", fmt])
    assert captured["pair_window"] is None


def test_replay_in_json_passes_no_window(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "-f", "json"])

    assert captured["pair_window"] is None


def test_a_negative_pair_window_is_a_usage_error() -> None:
    result = runner.invoke(app, ["flows", "--pair-window", "-1"])

    assert result.exit_code != 0


def test_help_shows_the_pair_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLUMNS", "200")
    result = runner.invoke(app, ["flows", "--help"])

    assert "(default: on)" in result.output
    assert "(default: 1/4 of --interval" in result.output


# -- pairing before the replay buffer ---------------------------------------------------------

_BASE = 1_800_000_000


def _tcp(second: int, client: int, reverse: bool) -> tuple[object, ...]:
    """A flow of conversation ``client`` at ``_BASE + second``; ``reverse`` is the server's side."""
    clock = f"{datetime.fromtimestamp(_BASE + second, UTC):%Y-%m-%d %H:%M:%S}"
    src, sport, dst, dport = ("203.0.113.2", 443, "203.0.113.1", 1000 + client)
    if not reverse:
        src, sport, dst, dport = dst, dport, src, sport
    return (clock, src, sport, dst, dport, 6, 2, "203.0.113.99", "both", 100, 1)


class _Flows:
    """Serves ``rows(second)`` for each second of the window asked for."""

    def __init__(self, rows: Callable[[int], list[tuple[object, ...]]], zone_s: int = 0) -> None:
        self._rows = rows
        self._zone_s = zone_s
        self.queries = 0

    def execute(self, statement: SqlStatement) -> RowSet:
        self.queries += 1
        lo, hi = statement.params["lo"], statement.params["hi"]
        rows = [r for s in range(lo - _BASE, hi - _BASE) for r in self._rows(s)]
        return _set(rows, cursor=True, zone_s=self._zone_s)

    def close(self) -> None:
        pass


class _Source(Replay):
    stamp_column = "__cursor_ts"

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return SqlStatement(sql="w", params={"lo": start, "hi": end})


class _Wall:
    def __init__(self) -> None:
        self.elapsed = 0.0

    def now(self) -> float:
        return self.elapsed

    def wall(self) -> float:
        return _BASE + 1800 + self.elapsed

    def sleep(self, seconds: float) -> None:
        self.elapsed += seconds


def _rig(
    rows: Callable[[int], list[tuple[object, ...]]],
    slowdown: Slowdown,
    pair_window: float,
    zone_s: int = 0,
) -> tuple[_Wall, _Flows, Buffer, Fetcher, Player, list[int], list[str]]:
    wall = _Wall()
    client = _Flows(rows, zone_s)
    clock = ReplayClock(_BASE + 1800, 1800, wall=wall.wall)
    buffer = Buffer(purge=slowdown.adaptive, tz="UTC")
    fetcher = Fetcher(
        client,  # type: ignore[arg-type]
        _Source(wall.now),
        buffer,
        clock=clock,
        window_s=5,
        pairer=FlowPairer(window_s=pair_window),
    )
    sizes: list[int] = []
    notes: list[str] = []

    class _Sizes(PairedLineFormatter):
        def format(self, rows: RowSet) -> Iterator[str]:
            sizes.append(len(rows.rows))
            return iter(())

    inner = FlowLineFormatter(FlowLayout(terminal=False, tz="UTC", clock=lambda: _NOW))
    player = Player(
        buffer,
        _Sizes(inner),
        slowdown=slowdown,
        clock=clock,
        tz="UTC",
        marker=notes.append,
        now=wall.now,
        sleep=wall.sleep,
    )
    return wall, client, buffer, fetcher, player, sizes, notes


def test_adaptive_replay_pairs_before_the_purge_and_counts_conversations() -> None:
    per_second = 300

    def rows(second: int) -> list[tuple[object, ...]]:
        return [
            _tcp(second, second * per_second + n, reverse)
            for n in range(per_second)
            for reverse in (False, True)
        ]

    wall, client, buffer, fetcher, player, sizes, notes = _rig(
        rows, Slowdown(adaptive=True, value=1.0), 1.0
    )
    while wall.elapsed < 60:
        for _ in range(100):
            if fetcher.step() > 0:
                break
        player.step()
        wall.elapsed += 0.1

    conversations = client.queries * 5 * per_second
    left = len(buffer) + len(fetcher._pending) + len(fetcher._carry) + (player._held is not None)
    skipped_in_notes = sum(int(n.split()[0].lstrip("[")) for n in notes)
    assert sizes
    assert set(sizes) == {2}
    assert len(sizes) <= 61
    assert buffer.skipped > 0
    player.flush_skip()
    skipped_in_notes = sum(int(n.split()[0].lstrip("[")) for n in notes)
    assert skipped_in_notes == buffer.skipped
    assert len(sizes) + buffer.skipped + left == conversations


def test_adaptive_replay_pairs_across_a_slice_boundary_with_ts_in_a_zone_behind_utc() -> None:
    def local(row: tuple[object, ...]) -> tuple[object, ...]:
        shifted = datetime.fromisoformat(str(row[0])).replace(tzinfo=UTC).timestamp() - 5 * 3600
        return (f"{datetime.fromtimestamp(shifted, UTC):%Y-%m-%d %H:%M:%S}", *row[1:])

    def rows(second: int) -> list[tuple[object, ...]]:
        return [local(_tcp(second, n, second == 5)) for n in range(1) if second in (4, 5)]

    wall, _, _, fetcher, player, sizes, _ = _rig(
        rows, Slowdown(adaptive=True, value=5.0), 60.0, zone_s=-5 * 3600
    )
    while wall.elapsed < 30:
        fetcher.step()
        player.step()
        wall.elapsed += 0.1

    assert sizes == [2]


def test_a_flow_whose_reverse_is_in_the_next_window_still_pairs() -> None:
    def rows(second: int) -> list[tuple[object, ...]]:
        return [_tcp(4, 1, False)] if second == 4 else [_tcp(5, 1, True)] if second == 5 else []

    _, _, buffer, fetcher, *_ = _rig(rows, Slowdown(), 2.0)

    fetcher.step()
    assert len(buffer) == 0
    fetcher.step()
    assert len(buffer) == 1
    assert buffer.pop().back is not None  # type: ignore[union-attr]


def test_a_flow_without_a_reverse_leaves_alone_once_its_window_has_passed() -> None:
    def rows(second: int) -> list[tuple[object, ...]]:
        return [_tcp(1, 1, False)] if second == 1 else []

    _, _, buffer, fetcher, *_ = _rig(rows, Slowdown(), 2.0)

    fetcher.step()

    assert len(buffer) == 1
    assert buffer.pop().back is None  # type: ignore[union-attr]


# -- collapse before the replay buffer --------------------------------------------------------


def _rig_collapse(
    rows: Callable[[int], list[tuple[object, ...]]], slowdown: Slowdown, *, pair: bool = True
) -> tuple[_Flows, Buffer, Fetcher]:
    wall = _Wall()
    client = _Flows(rows)
    clock = ReplayClock(_BASE + 1800, 1800, wall=wall.wall)
    buffer = Buffer(purge=slowdown.adaptive, tz="UTC")
    fetcher = Fetcher(
        client,  # type: ignore[arg-type]
        _Source(wall.now),
        buffer,
        clock=clock,
        window_s=5,
        pairer=FlowPairer(window_s=2.0, collapse=True, pair=pair),
    )
    return client, buffer, fetcher


def test_repeats_across_fetch_batches_become_one_row_with_summed_totals() -> None:
    def rows(second: int) -> list[tuple[object, ...]]:
        return [_tcp(second, 1, False)] if second in (3, 4, 5, 6) else []

    _, buffer, fetcher = _rig_collapse(rows, Slowdown())
    fetcher.step()
    fetcher.step()

    assert len(buffer) == 1
    item = buffer.pop()
    assert item is not None
    names = [c.name for c in item.columns]
    assert item.row[names.index("adjusted_packets")] == 4
    assert item.row[names.index("adjusted_bytes")] == 400
    assert item.row[names.index("records")] == 4


def test_collapsed_sides_then_pair_as_one_row() -> None:
    def rows(second: int) -> list[tuple[object, ...]]:
        return [_tcp(second, 1, False), _tcp(second, 1, True)] if second in (1, 2) else []

    _, buffer, fetcher = _rig_collapse(rows, Slowdown())
    fetcher.step()

    assert len(buffer) == 1
    item = buffer.pop()
    assert item is not None and item.back is not None
    names = [c.name for c in item.columns]
    assert item.row[names.index("adjusted_packets")] == 2
    assert item.back[names.index("adjusted_packets")] == 2
    assert item.back[names.index("records")] == 2


def test_without_collapse_each_repeat_stays_a_row() -> None:
    def rows(second: int) -> list[tuple[object, ...]]:
        return [_tcp(second, 1, False)] if second in (1, 2) else []

    wall = _Wall()
    buffer = Buffer(purge=False, tz="UTC")
    fetcher = Fetcher(
        _Flows(rows),  # type: ignore[arg-type]
        _Source(wall.now),
        buffer,
        clock=ReplayClock(_BASE + 1800, 1800, wall=wall.wall),
        window_s=5,
        pairer=FlowPairer(window_s=2.0),
    )
    fetcher.step()

    assert len(buffer) == 2
    assert "records" not in [c.name for c in buffer.pop().columns]  # type: ignore[union-attr]


def test_adaptive_buffer_counts_one_row_per_collapsed_conversation() -> None:
    def rows(second: int) -> list[tuple[object, ...]]:
        if second >= 5:
            return []
        return [_tcp(second, n, reverse) for n in range(200) for reverse in (False, True)]

    _, buffer, fetcher = _rig_collapse(rows, Slowdown(adaptive=True, value=1.0))
    fetcher.step()

    assert len(buffer) == 200
    assert buffer.skipped == 0
    item = buffer.pop()
    assert item is not None and item.back is not None
    assert item.row[[c.name for c in item.columns].index("records")] == 5


# -- pairs across fetch slices ----------------------------------------------------------------


def _paired_rows(
    rows: Callable[[int], list[tuple[object, ...]]], slice_s: int, window: float, until: int = 120
) -> list[tuple[str, bool]]:
    """Fetch the replay in slices of ``slice_s`` and return each item's flow time and whether it merged."""
    wall = _Wall()
    clock = ReplayClock(_BASE + 1800, 1800, wall=wall.wall)
    buffer = Buffer(purge=False, tz="UTC")
    fetcher = Fetcher(
        _Flows(rows),  # type: ignore[arg-type]
        _Source(wall.now),
        buffer,
        clock=clock,
        window_s=60,
        slice_s=slice_s,
        pairer=FlowPairer(window_s=window),
    )
    while buffer.covered < _BASE + until:
        wall.elapsed += fetcher.step()
    out = []
    while (item := buffer.pop()) is not None:
        out.append((str(item.row[0]), item.back is not None))
    return out


def _offset_pairs(delay: int, count: int = 38) -> Callable[[int], list[tuple[object, ...]]]:
    """Conversation ``n`` starts at second ``n * 3 + 1``; its reverse starts ``delay`` seconds later."""

    def rows(second: int) -> list[tuple[object, ...]]:
        out: list[tuple[object, ...]] = []
        for n in range(count):
            if second == n * 3 + 1:
                out.append(_tcp(second, n, False))
            if second == n * 3 + 1 + delay:
                out.append(_tcp(second, n, True))
        return out

    return rows


@pytest.mark.parametrize("slice_s", [1, 5, 60])
@pytest.mark.parametrize("delay", [0, 1, 2])
def test_a_pair_merges_at_any_slice_when_its_sides_are_within_the_window(
    slice_s: int, delay: int
) -> None:
    merged = _paired_rows(_offset_pairs(delay), slice_s, window=2.0)

    assert len(merged) == 38
    assert all(pair for _, pair in merged)


@pytest.mark.parametrize("delay", [0, 1, 2])
def test_slice_5_and_slice_60_print_identical_merged_output(delay: int) -> None:
    rows = _offset_pairs(delay)

    assert _paired_rows(rows, 5, window=2.0) == _paired_rows(rows, 60, window=2.0)
    assert _paired_rows(rows, 1, window=2.0) == _paired_rows(rows, 60, window=2.0)


def test_merged_rows_stay_in_flow_time_order_across_slices() -> None:
    times = [t for t, _ in _paired_rows(_offset_pairs(1), 5, window=2.0)]

    assert times == sorted(times)
