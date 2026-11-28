"""Tests for the random legend of ``flows -f table`` and the ``[names]`` sections."""

from __future__ import annotations

import random
import shutil
from datetime import UTC, datetime
from importlib import resources
from pathlib import Path
from typing import cast

import pytest
from rich.cells import cell_len

import clickhouse_tool.cli.player as player_module
from clickhouse_tool.cli.player import Buffer, Item, Player
from clickhouse_tool.cli.replay import ReplayClock, Slowdown
from clickhouse_tool.cli.runner import run_follow
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters import flowline
from clickhouse_tool.formatters.flowline import (
    FlowLayout,
    FlowLineFormatter,
    LegendTicker,
    _fit,
    endpoint_cell,
    ip_aliases,
    legend_layout,
    legend_names,
    port_emoji,
    vantage_points,
)
from clickhouse_tool.query.builder import CURSOR_COLUMN

pytestmark = pytest.mark.unit

_NOW = 1_800_000_000
_START = datetime(2026, 1, 1, tzinfo=UTC)
_COLS = (ColumnMeta(name="ts", ch_type=""),)


class _Time:
    def __init__(self) -> None:
        self.now = 0.0

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def _formatter() -> FlowLineFormatter:
    return FlowLineFormatter(FlowLayout(terminal=False, tz="UTC", clock=lambda: _START))


def _show(formatter: FlowLineFormatter, *rows: dict[str, object]) -> None:
    """Format rows given as column dicts; without any, one row that carries only a time."""
    data = rows or ({},)
    names = ["ts", *sorted({key for row in data for key in row})]
    columns = tuple(ColumnMeta(name=name, ch_type="") for name in names)
    values = tuple(
        tuple("2026-01-01 00:00:00" if name == "ts" else row.get(name) for name in names)
        for row in data
    )
    rowset = RowSet(columns=columns, rows=values, row_count=len(values))
    assert len(list(formatter.format(rowset))) == len(values)


@pytest.fixture(autouse=True)
def _fresh_tables() -> None:
    legend_names.cache_clear()


def _pairs() -> list[str]:
    return [f"{symbol}={name}" for symbol, name in legend_names().items()]


def _shown(printed: list[str]) -> list[str]:
    """The ``symbol=name`` pairs of the printed legend lines."""
    return [pair for line in printed for pair in line.partition(": ")[2].split("  ")]


def _symbols(printed: list[str]) -> set[str]:
    return {pair.partition("=")[0] for pair in _shown(printed)}


def test_legend_layout_holds_at_most_eight_pairs_per_line_and_starts_with_legend() -> None:
    lines = legend_layout([(str(number), "x") for number in range(19)])

    assert [len(line.partition(": ")[2].split("  ")) for line in lines] == [8, 8, 3]
    assert all(line.startswith("legend: ") for line in lines)


def test_legend_starts_with_the_builtin_glyphs_in_a_fixed_order() -> None:
    assert _pairs()[:13] == [
        "⇄=tcp", "⇢=udp", "◉=icmp6", "⊚=icmp", ".=<1K", "▂=<10K", "▅=<1M", "█=1M+",
        "⚪=accept", "🚫=reject", "⇣=in", "⇡=out", "🔌=interface",
    ]  # fmt: skip


def test_legend_follows_with_vantage_address_then_port_names_once_per_emoji() -> None:
    pairs = _pairs()
    symbols = [pair.partition("=")[0] for pair in pairs]

    assert len(symbols) == len(set(symbols))
    assert symbols.index("🌐") < symbols.index("🍏") < symbols.index("📃")
    assert symbols.index("🔗") < symbols.index("🏢") < symbols.index("📇")
    assert "🌐=firewall" in pairs
    assert "🔗=switch" in pairs
    assert "🍏=workstation" in pairs
    assert "📃🔒=https" in pairs
    assert "📃=http" in pairs
    assert "🐘=postgres" in pairs


def test_numbered_families_are_listed_once() -> None:
    pairs = _pairs()
    for base, name in {"🔗": "switch", "🍏": "workstation", "🏠": "lan"}.items():
        assert [p for p in pairs if p.startswith(base + "=")] == [f"{base}={name}"]


def test_every_table_emoji_has_a_name() -> None:
    named = {pair.partition("=")[0] for pair in _pairs()}
    used = set(port_emoji().values()) | set(vantage_points().values())
    hosts, _, prefixes, _ = ip_aliases()
    used |= set(hosts.values()) | set(prefixes.values())
    used |= {"🐙", "🏠"}

    assert {value.rstrip("0123456789") for value in used} <= named


_VENDOR_NAMES = {"🎨": "google", "🟠": "cloudflare", "🐙": "github"}


def _read_names(name: str) -> dict[str, str]:
    import tomllib

    text = resources.files("clickhouse_tool.formatters").joinpath(name).read_text(encoding="utf-8")
    return cast("dict[str, str]", tomllib.loads(text).get("names", {}))


def test_vendor_emoji_are_named_once_in_the_legend_and_are_two_cells() -> None:
    pairs = _pairs()

    for emoji, name in _VENDOR_NAMES.items():
        assert [p for p in pairs if p.startswith(f"{emoji}=")] == [f"{emoji}={name}"]
        assert cell_len(emoji) == 2
        assert "️" not in emoji


def test_an_emoji_is_named_in_one_file_only_unless_the_name_is_the_same() -> None:
    seen: dict[str, str] = {}
    for name in ("vantage_points.toml", "ip_aliases.toml", "port_emoji.toml"):
        for emoji, label in _read_names(name).items():
            assert seen.setdefault(emoji, label) == label, emoji


def test_names_section_does_not_leak_into_the_existing_loaders() -> None:
    assert "names" not in port_emoji()
    assert "names" not in vantage_points()
    assert port_emoji()["5432"] == "🐘"
    assert vantage_points()["192.0.2.1"] == "🌐"
    assert vantage_points()["192.0.2.2"] == "🔗2"
    assert "names" not in ip_aliases()[0]


def test_files_without_names_give_a_builtin_only_legend(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "port_emoji.toml").write_text("443 = = x", encoding="utf-8")
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)

    assert len(_pairs()) == 13
    assert capsys.readouterr().err == ""


def test_malformed_port_file_still_warns_once_through_its_own_loader(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "port_emoji.toml").write_text("443 = = x", encoding="utf-8")
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    port_emoji.cache_clear()
    legend_names()

    assert port_emoji() == {}
    assert capsys.readouterr().err.count("warning: port emoji not loaded") == 1
    port_emoji.cache_clear()


def test_fit_cuts_to_the_width_with_an_ellipsis_and_counts_wide_emoji() -> None:
    assert _fit("short", 20) == "short"
    cut = _fit("a=🌐 b=🌐 c=🌐 d=🌐", 9)
    assert cut.endswith("…")
    assert cell_len(cut) <= 9
    assert _fit("abcdef", 6) == "abcdef"
    assert _fit("abcdefg", 6) == "abcde…"


# -- timing ----------------------------------------------------------------------------------

_TCP, _UDP = 6, 17
_PLAIN = "203.0.113.9"
# Symbols of _CLOUD_ROW and _SAMPLER_ROW as they print.
_CLOUD_ROW: dict[str, object] = {
    "protocol": _TCP, "adjusted_bytes": 500, "srcaddr": "192.0.2.10", "srcport": 50000,
    "dstaddr": _PLAIN, "dstport": 5432, "cloud": "aws", "account_id": "123456789012",
    "action": "ACCEPT", "flow_direction": "ingress", "interface_id": "eni-0abc1234",
}  # fmt: skip
_CLOUD_SYMBOLS = {"⇄", ".", "🍏", "🐘", "⚪", "⇣", "🔌"}
_SAMPLER_ROW: dict[str, object] = {
    "protocol": _UDP, "adjusted_bytes": 5000, "srcaddr": "192.0.2.77", "srcport": 40000,
    "dstaddr": _PLAIN, "dstport": 53, "exporter": "192.0.2.2",
}  # fmt: skip
_SAMPLER_SYMBOLS = {"⇢", "▂", "🏠", "📇", "🔗"}


class _Printed(list[str]):
    """Legend lines; the flags line goes to ``flags`` so ``==`` sees the sampled lines only."""

    def __init__(self) -> None:
        super().__init__()
        self.flags: list[str] = []

    def add(self, line: str) -> None:
        (self.flags if line.startswith("flags:") else self).append(line)


class _Size:
    def __init__(self, columns: int) -> None:
        self.columns = columns


def _ticker(
    monkeypatch: pytest.MonkeyPatch,
    fake: _Time,
    formatter: FlowLineFormatter,
    seed: int = 0,
) -> tuple[LegendTicker, _Printed]:
    monkeypatch.setattr(shutil, "get_terminal_size", lambda fallback: _Size(500))
    printed = _Printed()
    rng = random.Random(seed)  # noqa: S311
    return LegendTicker(formatter, printed.add, fake.clock, rng), printed


def test_only_the_symbols_shown_since_the_start_are_in_the_legend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    _show(formatter, _CLOUD_ROW)

    fake.now = 59
    ticker.tick()
    assert printed == []
    fake.now = 60
    ticker.tick()

    assert _symbols(printed) == _CLOUD_SYMBOLS
    assert not _symbols(printed) & _SAMPLER_SYMBOLS
    assert {"⇄=tcp", ".=<1K", "⚪=accept", "⇣=in", "🔌=interface", "🐘=postgres"} <= set(
        _shown(printed)
    )
    assert len(printed) == 1


def test_a_plain_address_a_plain_port_and_unknown_values_add_no_symbol() -> None:
    formatter = _formatter()
    row = {"srcaddr": _PLAIN, "dstaddr": "2001:db8::1", "dstport": 44444, "protocol": 99}
    _show(formatter, row, {"srcaddr": None, "account_id": "abc", "cloud": "aws"})

    assert formatter.symbols == set()


def test_thirty_symbols_print_two_lines_of_eight_with_sixteen_distinct_pairs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    rows = [{"dstaddr": _PLAIN, "dstport": int(port)} for port in port_emoji()]
    _show(formatter, *rows)
    assert len(formatter.symbols) > 30

    fake.now = 60
    ticker.tick()

    assert len(printed) == 2
    assert all(len(line.partition(": ")[2].split("  ")) == 8 for line in printed)
    assert all(line.startswith("legend: ") for line in printed)
    assert len(_shown(printed)) == 16
    assert len(_symbols(printed)) == 16
    assert _symbols(printed) <= set(port_emoji().values())


def test_fewer_than_nine_symbols_print_one_line(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    _show(formatter, _CLOUD_ROW, {"protocol": _UDP})

    fake.now = 60
    ticker.tick()

    assert len(printed) == 1
    assert len(_shown(printed)) == 8


def test_the_symbols_reset_after_a_legend_and_an_empty_interval_prints_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    _show(formatter, _CLOUD_ROW)
    fake.now = 60
    ticker.tick()
    assert formatter.symbols == set()
    printed.clear()

    _show(formatter, _SAMPLER_ROW)
    fake.now = 120
    ticker.tick()
    assert _symbols(printed) == _SAMPLER_SYMBOLS
    printed.clear()

    fake.now = 180
    ticker.tick()
    assert printed == []


def test_a_numbered_family_counts_once_by_its_base_emoji(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    _show(
        formatter,
        {"exporter": "192.0.2.2"},
        {"exporter": "192.0.2.241"},
        {"srcaddr": "192.0.2.2"},
    )

    fake.now = 60
    ticker.tick()

    assert _shown(printed) == ["🔗=switch"]


def test_names_come_from_the_names_sections_and_a_missing_name_is_a_question_mark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    _show(formatter, {"dstaddr": _PLAIN, "dstport": 443}, {"exporter": "192.0.2.1"})
    formatter.symbols.add("🦄")

    fake.now = 60
    ticker.tick()

    assert set(_shown(printed)) == {"📃🔒=https", "🌐=firewall", "🦄=?"}


def test_builtin_glyphs_have_their_own_names(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    sizes: list[dict[str, object]] = [{"adjusted_bytes": n} for n in (1, 5_000, 50_000, 5_000_000)]
    protocols: list[dict[str, object]] = [{"protocol": n} for n in (6, 17, 1, 58)]
    _show(formatter, *sizes, *protocols)

    fake.now = 60
    ticker.tick()

    assert set(_shown(printed)) == {
        "⇄=tcp", "⇢=udp", "◉=icmp6", "⊚=icmp", ".=<1K", "▂=<10K", "▅=<1M", "█=1M+",
    }  # fmt: skip


def test_a_seeded_generator_gives_a_reproducible_pick(monkeypatch: pytest.MonkeyPatch) -> None:
    def run(seed: int) -> list[str]:
        fake, formatter = _Time(), _formatter()
        ticker, printed = _ticker(monkeypatch, fake, formatter, seed)
        _show(formatter, *({"dstaddr": _PLAIN, "dstport": int(p)} for p in port_emoji()))
        fake.now = 60
        ticker.tick()
        return printed

    assert run(7) == run(7)
    assert run(7) != run(8)


def test_a_late_tick_does_not_shift_the_next_one(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    _show(formatter, _CLOUD_ROW)
    fake.now = 70
    ticker.tick()
    _show(formatter, _CLOUD_ROW)
    fake.now = 119
    ticker.tick()
    assert len(printed) == 1
    fake.now = 120
    ticker.tick()
    assert len(printed) == 2


def test_the_line_is_cut_to_the_terminal_width(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    monkeypatch.setattr(shutil, "get_terminal_size", lambda fallback: _Size(40))
    _show(formatter, _CLOUD_ROW)
    fake.now = 60
    ticker.tick()

    assert cell_len(printed[0]) <= 40
    assert printed[0].endswith("…")
    assert printed[0].startswith("legend: ")


def test_the_interval_constant_is_read_when_the_ticker_starts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, formatter = _Time(), _formatter()
    monkeypatch.setattr(flowline, "LEGEND_INTERVAL_S", 20)
    printed = _Printed()
    ticker = LegendTicker(formatter, printed.add, fake.clock)
    _show(formatter, _CLOUD_ROW)
    fake.now = 20
    ticker.tick()

    assert len(printed) == 1
    assert flowline.LEGEND_INTERVAL_S == 20


def test_the_default_interval_is_one_minute() -> None:
    assert flowline.LEGEND_INTERVAL_S == 60


def test_endpoint_cell_collects_nothing_without_a_set() -> None:
    assert endpoint_cell("192.0.2.10", 5432, 24) == "🍏" + " " * 20 + "🐘"


# -- the two loops ---------------------------------------------------------------------------


class _Client:
    def __init__(self, fake: _Time, batches: int) -> None:
        self._fake = fake
        self._left = batches
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        if not self._left:
            raise KeyboardInterrupt
        self._left -= 1
        columns = tuple(ColumnMeta(name=n, ch_type="") for n in ("ts", "protocol", CURSOR_COLUMN))
        return RowSet(columns=columns, rows=(("2026-01-01 00:00:00", 6, "c"),), row_count=1)

    def close(self) -> None:
        self.closed = True


def test_follow_prints_the_legend_every_interval_on_the_injected_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)

    with pytest.raises(KeyboardInterrupt):
        run_follow(
            _Client(fake, 8),  # type: ignore[arg-type]
            intent=None,
            formatter=formatter,
            since="start",
            poll_interval=20.0,
            sleep=fake.sleep,
            clock=fake.clock,
            build_poll=lambda at: SqlStatement(sql="select 1", params={}, meta={}),
            legend=ticker.tick,
        )

    assert printed == ["legend: ⇄=tcp"] * 2


_PLAY_COLS = (ColumnMeta(name="ts", ch_type=""), ColumnMeta(name="protocol", ch_type=""))


def _play(
    items: list[Item], seconds: float, monkeypatch: pytest.MonkeyPatch, slowdown: Slowdown
) -> list[str]:
    fake, formatter = _Time(), _formatter()
    buffer = Buffer(purge=False, tz="UTC")
    buffer.add(items)
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    monkeypatch.setattr(player_module, "_note", lambda *args, **kwargs: None)
    player = Player(
        buffer,
        formatter,
        slowdown=slowdown,
        clock=ReplayClock(_NOW, 1500, wall=lambda: _NOW + fake.now),
        tz="UTC",
        marker=printed.append,
        now=fake.clock,
        sleep=fake.sleep,
        idle=fake.sleep,
        legend=ticker.tick,
    )

    class _End(Exception):
        pass

    def poll() -> None:
        if fake.now >= seconds:
            raise _End

    with pytest.raises(_End):
        player.run(poll)
    return [line for line in printed if line.startswith("legend:")]


def _items() -> list[Item]:
    return [Item(float(_NOW + second), _PLAY_COLS, ("x", 6)) for second in range(0, 400, 10)]


def test_replay_prints_the_legend_every_interval_while_rows_play(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    printed = _play(_items(), 400.0, monkeypatch, Slowdown())

    assert printed == ["legend: ⇄=tcp"] * int(400 // flowline.LEGEND_INTERVAL_S)


def test_replay_with_a_slowdown_still_prints_at_each_real_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    printed = _play(_items(), 400.0, monkeypatch, Slowdown(value=4.0))

    assert printed == ["legend: ⇄=tcp"] * int(400 // flowline.LEGEND_INTERVAL_S)


def test_replay_prints_nothing_when_no_rows_play(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _play([], 500.0, monkeypatch, Slowdown()) == []


def test_the_data_files_ship_with_their_names_sections() -> None:
    folder = resources.files("clickhouse_tool.formatters")
    for name in ("port_emoji.toml", "ip_aliases.toml", "vantage_points.toml"):
        assert "[names]" in folder.joinpath(name).read_text(encoding="utf-8")


def test_a_legend_adds_a_flags_line_after_the_sampled_lines_up_to_three_lines(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake, formatter = _Time(), _formatter()
    lines: list[str] = []
    monkeypatch.setattr(shutil, "get_terminal_size", lambda fallback: _Size(500))
    ticker = LegendTicker(formatter, lines.append, fake.clock, random.Random(0))  # noqa: S311
    for port in range(20):
        formatter.symbols.add(f"{chr(0x1F600 + port)}")
    fake.now = 60
    ticker.tick()

    assert len(lines) == 3
    assert lines[0].startswith("legend: ") and lines[1].startswith("legend: ")
    assert lines[2] == flowline.FLAG_LEGEND


def test_the_flags_line_names_the_four_symbols_and_the_six_letters() -> None:
    text = flowline.FLAG_LEGEND

    assert text.startswith("flags: ")
    for emoji, combo in zip("🌱⛔🤝🏁", ("S", "SR", "SA", "SAFP"), strict=True):
        assert f"{emoji}={combo} " in text
    for pair in ("S=SYN", "A=ACK", "F=FIN", "R=RST", "P=PSH", "U=URG"):
        assert pair in text


def test_the_flags_line_is_cut_to_the_terminal_width(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    monkeypatch.setattr(shutil, "get_terminal_size", lambda fallback: _Size(40))
    _show(formatter, _CLOUD_ROW)
    fake.now = 60
    ticker.tick()
    (line,) = printed.flags

    assert cell_len(line) <= 40 and line.endswith("…")


def test_no_symbols_shown_prints_no_flags_line(monkeypatch: pytest.MonkeyPatch) -> None:
    fake, formatter = _Time(), _formatter()
    ticker, printed = _ticker(monkeypatch, fake, formatter)
    fake.now = 60
    ticker.tick()

    assert printed == [] and printed.flags == []
