"""Tests for merging a flow and its reverse into one table line."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from rich.cells import cell_len

from clickhouse_tool.core.models import ColumnMeta, RowSet
from clickhouse_tool.formatters.base import PendingLines
from clickhouse_tool.formatters.flowline import FlowLayout, FlowLineFormatter
from clickhouse_tool.formatters.flowpair import PairedLineFormatter, PairingFlowFormatter

pytestmark = pytest.mark.unit

_NAMES = (
    "ts",
    "srcaddr",
    "srcport",
    "dstaddr",
    "dstport",
    "protocol",
    "tcp_flags",
    "exporter",
    "flow_direction",
    "adjusted_bytes",
    "adjusted_packets",
)
_NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
_SYN, _SYNACK, _SYNRST = 2 | 4, 2 | 16, 2 | 4


def _row(clock: str = "11:59:00", **overrides: object) -> tuple[object, ...]:
    base: dict[str, object] = {
        "ts": f"2026-01-01 {clock}",
        "srcaddr": "203.0.113.5",
        "srcport": 63986,
        "dstaddr": "203.0.113.9",
        "dstport": 443,
        "protocol": 6,
        "tcp_flags": _SYNRST,
        "exporter": "203.0.113.99",
        "flow_direction": "both",
        "adjusted_bytes": 120,
        "adjusted_packets": 2,
    }
    base.update(overrides)
    return tuple(base[name] for name in _NAMES)


def _reverse(clock: str = "11:59:01", **overrides: object) -> tuple[object, ...]:
    swapped: dict[str, object] = {
        "srcaddr": "203.0.113.9",
        "srcport": 443,
        "dstaddr": "203.0.113.5",
        "dstport": 63986,
        "tcp_flags": _SYNACK,
        "adjusted_bytes": 60_000,
        "adjusted_packets": 1,
    }
    swapped.update(overrides)
    return _row(clock, **swapped)


def _rows(*rows: tuple[object, ...]) -> RowSet:
    columns = tuple(ColumnMeta(name=name, ch_type="") for name in _NAMES)
    return RowSet(columns=columns, rows=rows, row_count=len(rows))


class _Wall:
    def __init__(self) -> None:
        self.at = 0.0

    def __call__(self) -> float:
        return self.at


def _pairing(wall: _Wall | None = None, **kwargs: object) -> PairingFlowFormatter:
    inner = FlowLineFormatter(FlowLayout(terminal=False, tz="UTC", clock=lambda: _NOW))
    return PairingFlowFormatter(inner, clock=wall or _Wall(), **kwargs)  # type: ignore[arg-type]


def _all(formatter: PairingFlowFormatter, *rows: tuple[object, ...]) -> list[str]:
    return [*formatter.format(_rows(*rows)), *formatter.flush()]


def test_a_flow_and_its_reverse_print_as_one_line_with_both_directions() -> None:
    (line,) = _all(_pairing(), _row(), _reverse())

    assert line.index("⇄", 30) == 36
    assert "2/1" in line
    assert "⛔/🤝" in line
    assert "203.0.113.5:63986" in line
    assert "203.0.113.9" in line


def test_the_size_glyphs_show_out_then_back_and_the_columns_stay_aligned() -> None:
    (merged,) = _all(_pairing(), _row(), _reverse())
    (alone,) = _all(_pairing(), _row())

    assert ".▅" in merged
    assert merged.index(".▅") == alone.index(".  ")
    assert merged.index("⛔/🤝") == alone.index("⛔")


def test_the_earlier_flow_gives_the_endpoints_time_and_tail_even_if_seen_second() -> None:
    reply_first = _reverse("11:59:01", flow_direction="ingress", exporter="")
    request = _row("11:59:00", flow_direction="egress", exporter="")

    (line,) = _all(_pairing(), reply_first, request)

    assert line.startswith("11:59:00")
    assert line.index("203.0.113.5:63986") < line.index("203.0.113.9")
    assert "⛔/🤝" in line
    assert "⇡" in line
    assert "⇣" not in line


def test_a_lone_flow_waits_then_prints_alone_on_flush() -> None:
    formatter = _pairing()

    assert list(formatter.format(_rows(_row()))) == []
    (line,) = formatter.flush()

    assert "->" in line
    assert "/" not in line[60:]


def test_a_reverse_beyond_the_window_does_not_pair_and_the_first_ages_out() -> None:
    formatter = _pairing(window_s=60)

    first = list(formatter.format(_rows(_row("11:59:00"))))
    second = list(formatter.format(_rows(_reverse("12:00:30"))))
    rest = list(formatter.flush())

    assert first == []
    assert len(second) == 1
    assert "->" in second[0]
    assert len(rest) == 1
    assert "🤝" in rest[0]


def test_pair_window_is_a_start_time_distance_in_seconds() -> None:
    near = _all(_pairing(window_s=5), _row("11:59:00"), _reverse("11:59:05"))
    far = _all(_pairing(window_s=5), _row("11:59:00"), _reverse("11:59:06"))

    assert len(near) == 1
    assert len(far) == 2


def test_lines_keep_the_order_their_first_flow_arrived_in() -> None:
    formatter = _pairing()
    other = _row("11:59:02", srcaddr="203.0.113.7", dstaddr="203.0.113.8", tcp_flags=16)

    held = list(formatter.format(_rows(_row(), other)))
    out = [*held, *formatter.format(_rows(_reverse())), *formatter.flush()]

    assert held == []
    assert len(out) == 2
    assert "⛔/🤝" in out[0]
    assert "203.0.113.7" in out[1]


def test_every_row_prints_exactly_once_over_a_mixed_batch() -> None:
    rows: list[tuple[object, ...]] = []
    for n in range(30):
        host = f"10.1.0.{n}"
        rows.append(_row(f"11:58:{n:02d}", srcaddr=host))
        if n % 2:
            rows.append(_reverse(f"11:58:{n:02d}", dstaddr=host))
    lines = _all(_pairing(), *rows)

    assert len(lines) == 30
    assert sum("/" in line[68:90] for line in lines) == 15


def test_newest_first_input_pairs_and_ages_out_by_a_falling_start_time() -> None:
    formatter = _pairing(window_s=60, descending=True)
    rows = (
        _reverse("12:00:00"),
        _row("11:59:59"),
        _row("11:55:00", srcaddr="203.0.113.7", dstaddr="203.0.113.8"),
    )

    lines = list(formatter.format(_rows(*rows)))

    assert len(lines) == 1
    assert "⛔/🤝" in lines[0]
    assert len(list(formatter.flush())) == 1


def test_a_second_copy_of_the_same_direction_does_not_pair_with_the_first() -> None:
    lines = _all(_pairing(), _row("11:59:00"), _row("11:59:01"))

    assert len(lines) == 2


def test_two_requests_pair_each_with_its_own_reply_in_turn() -> None:
    lines = _all(
        _pairing(), _row("11:59:00"), _row("11:59:01"), _reverse("11:59:02"), _reverse("11:59:03")
    )

    assert len(lines) == 2
    assert all("⛔/🤝" in line for line in lines)


def test_icmp_echo_and_reply_pair_though_their_type_codes_differ() -> None:
    echo = _row(protocol=1, tcp_flags=0, srcport=8, dstport=0)
    reply = _reverse(protocol=1, tcp_flags=0, srcport=0, dstport=0)

    (line,) = _all(_pairing(), echo, reply)

    assert line[36] == "⇄"
    assert "2/1" in line


def test_udp_pair_shows_no_flags() -> None:
    (line,) = _all(_pairing(), _row(protocol=17, tcp_flags=0), _reverse(protocol=17, tcp_flags=0))

    assert "2/1" in line
    assert "-/-" not in line


def test_flows_without_addresses_or_a_parsable_time_print_in_place() -> None:
    formatter = _pairing()
    blank = _row(srcaddr="", dstaddr="")
    odd = _row("not-a-time")

    out = [*formatter.format(_rows(blank, odd))]

    assert len(out) == 2


def test_idle_prints_a_flow_alone_once_it_waited_the_hold_time_in_wall_seconds() -> None:
    wall = _Wall()
    formatter = _pairing(wall, hold_s=30.0)
    list(formatter.format(_rows(_row())))

    wall.at = 29.0
    assert list(formatter.idle()) == []
    wall.at = 31.0
    (line,) = formatter.idle()

    assert "->" in line
    assert list(formatter.flush()) == []


def test_pairing_formatter_offers_the_pending_protocol() -> None:
    assert isinstance(_pairing(), PendingLines)


def test_header_and_symbols_come_from_the_line_formatter() -> None:
    formatter = _pairing()

    assert formatter.header().startswith("TIME")
    assert formatter.symbols is formatter._inner.symbols


def test_an_empty_rowset_gives_no_lines() -> None:
    formatter = _pairing()

    assert list(formatter.format(RowSet(columns=(), rows=(), row_count=0))) == []


def test_format_stream_formats_each_block() -> None:
    formatter = _pairing()

    out = list(formatter.format_stream(iter([_rows(_row()), _rows(_reverse())])))

    assert len(out) == 1


def test_a_stream_of_unpaired_flows_leaves_steadily_one_hold_after_it_arrived() -> None:
    wall = _Wall()
    formatter = _pairing(wall, hold_s=10.0)
    printed_at: list[float] = []
    for second in range(40):
        wall.at = float(second)
        row = _row(f"11:59:{second:02d}", srcaddr=f"198.51.100.{second}", srcport=1000 + second)
        lines = [*formatter.format(_rows(row)), *formatter.idle()]
        printed_at.extend([wall.at] * len(lines))

    assert printed_at == [float(second) for second in range(10, 40)]


def test_a_reverse_inside_the_window_merges_while_others_keep_flowing() -> None:
    wall = _Wall()
    formatter = _pairing(wall, hold_s=10.0)
    list(formatter.format(_rows(_row("11:59:00"))))
    wall.at = 1.0
    list(formatter.format(_rows(_row("11:59:01", srcaddr="203.0.113.101"))))
    wall.at = 5.0
    list(formatter.format(_rows(_reverse("11:59:05"))))

    wall.at = 10.0
    (first,) = formatter.idle()
    wall.at = 11.0
    (second,) = formatter.idle()

    assert "⇄" in first
    assert "203.0.113.101" in second and "->" in second


def test_a_reverse_after_the_hold_prints_alone() -> None:
    wall = _Wall()
    formatter = _pairing(wall, hold_s=10.0)
    list(formatter.format(_rows(_row())))
    wall.at = 11.0
    (alone,) = formatter.idle()
    assert "->" in alone
    wall.at = 12.0
    assert [*formatter.format(_rows(_reverse()))] == []
    assert len([*formatter.flush()]) == 1


def test_packets_and_flags_columns_keep_their_offsets_on_every_line() -> None:
    flags = 2 | 16 | 1
    single = _all(_pairing(), _row(adjusted_packets=1200, tcp_flags=flags))[0]
    (pair,) = _all(
        _pairing(),
        _row(adjusted_packets=1200, tcp_flags=flags),
        _reverse(adjusted_packets=3400, tcp_flags=flags | 4),
    )
    header = _pairing().header()

    assert "1.2k/3.4k" in pair and "SAFR/SAF" not in pair and "SAF/SAFR" in pair
    assert cell_len(single[: single.index("SAF")]) == cell_len(pair[: pair.index("SAF/SAFR")])
    assert cell_len(pair[: pair.index("SAF/SAFR")]) == cell_len(header[: header.index("FLAGS")])


@pytest.mark.parametrize(
    ("out", "back", "shown"),
    [
        (2, 18, "🌱/🤝"),
        (27, 22, "🏁/SAR"),
        (22, 27, "SAR/🏁"),
        (19, 3, "SAF/SF"),
        (6, 6, "⛔"),
        (27, 27, "🏁"),
    ],
)
def test_pairs_mix_emoji_and_letters_and_keep_the_columns(out: int, back: int, shown: str) -> None:
    header = _pairing().header()
    (pair,) = _all(_pairing(), _row(tcp_flags=out), _reverse(tcp_flags=back))

    assert shown in pair
    assert cell_len(pair[: pair.index(shown)]) == cell_len(header[: header.index("FLAGS")])
    assert cell_len(pair[: pair.index("1399")]) == cell_len(header[: header.index("VP")])


def test_equal_flags_print_once_and_differing_flags_print_both() -> None:
    (same,) = _all(_pairing(), _row(tcp_flags=18), _reverse(tcp_flags=18))
    (differ,) = _all(_pairing(), _row(tcp_flags=18), _reverse(tcp_flags=20))

    assert "🤝/🤝" not in same and "🤝" in same
    assert "🤝/AR" in differ


def test_a_chunk_of_two_rows_prints_as_one_pair_and_one_row_alone() -> None:
    inner = FlowLineFormatter(FlowLayout(terminal=False, tz="UTC", clock=lambda: _NOW))
    formatter = PairedLineFormatter(inner)
    (pair,) = formatter.format(_rows(_row(), _reverse()))
    (alone,) = formatter.format(_rows(_row()))

    assert "2/1" in pair
    assert "2/1" not in alone
    assert list(formatter.format(_rows())) == []
    assert formatter.header() == inner.header()
    assert formatter.symbols == inner.symbols
    assert list(formatter.format_stream(iter([_rows(_row(), _reverse())]))) == [pair]


def test_repeats_of_one_tuple_collapse_into_one_summed_line() -> None:
    first = _row("11:59:00", tcp_flags=2, adjusted_packets=2, adjusted_bytes=120)
    second = _row("11:59:01", tcp_flags=16, adjusted_packets=3, adjusted_bytes=300)
    (line,) = _all(_pairing(collapse=True), first, second)

    assert "11:59:00" in line
    assert "🤝" in line
    assert " 5 " in line


def test_collapse_sums_bytes_and_keeps_the_earliest_time_and_the_count() -> None:
    from clickhouse_tool.formatters.flowpair import RECORDS, FlowPairer

    pairer = FlowPairer(window_s=5, collapse=True)
    for clock, packets in (("11:59:02", 1), ("11:59:00", 2), ("11:59:01", 4)):
        values = dict(zip(_NAMES, _row(clock, adjusted_packets=packets), strict=True))
        pairer.add(values)
    (line,) = pairer.flush()

    assert line.values["adjusted_packets"] == 7
    assert line.values["adjusted_bytes"] == 360
    assert line.values["ts"] == "2026-01-01 11:59:00"
    assert line.values[RECORDS] == 3


def test_collapse_then_pair_keeps_each_sides_totals() -> None:
    (line,) = _all(
        _pairing(collapse=True),
        _row("11:59:00", adjusted_packets=2),
        _row("11:59:01", adjusted_packets=3),
        _reverse("11:59:01", adjusted_packets=1),
        _reverse("11:59:02", adjusted_packets=2),
    )

    assert "5/3" in line


def test_repeats_farther_apart_than_the_window_stay_separate() -> None:
    lines = _all(_pairing(window_s=1.0, collapse=True), _row("11:59:00"), _row("11:59:10"))

    assert len(lines) == 2


def test_without_collapse_repeats_print_separately() -> None:
    assert len(_all(_pairing(), _row("11:59:00"), _row("11:59:01"))) == 2


def test_collapse_without_pairing_leaves_reverse_flows_apart() -> None:
    lines = _all(_pairing(collapse=True, pair=False), _row(), _reverse())

    assert len(lines) == 2
    assert all("⇄" not in line[30:40] for line in lines)


def test_a_flow_to_itself_collapses_too() -> None:
    same = {"dstaddr": "203.0.113.5", "dstport": 63986}
    (line,) = _all(_pairing(collapse=True), _row("11:59:00", **same), _row("11:59:01", **same))

    assert " 4 " in line


def test_collapse_in_follow_mode_works_within_the_wall_time_hold() -> None:
    wall = _Wall()
    formatter = _pairing(wall, collapse=True, hold_s=5.0, window_s=5.0)
    assert list(formatter.format(_rows(_row("11:59:00")))) == []
    wall.at = 2.0
    assert list(formatter.format(_rows(_row("11:59:01")))) == []
    wall.at = 6.0
    (line,) = formatter.idle()

    assert " 4 " in line


def _follow(wall: _Wall, **kwargs: object) -> PairingFlowFormatter:
    options: dict[str, object] = {"hold_s": 15.0, "window_s": 1.0, "collapse": True}
    return _pairing(wall, **{**options, **kwargs})


def test_the_hold_is_wall_age_so_a_reverse_many_polls_later_still_merges() -> None:
    wall = _Wall()
    formatter = _follow(wall)
    list(formatter.format(_rows(_row())))
    for at in (3.0, 6.0, 9.0, 12.0):
        wall.at = at
        assert list(formatter.idle()) == []
    wall.at = 14.0
    assert list(formatter.format(_rows(_reverse()))) == []
    wall.at = 15.5
    (line,) = formatter.idle()

    assert "2/1" in line


def test_lines_leave_at_a_constant_age_not_at_the_next_poll() -> None:
    wall = _Wall()
    formatter = _follow(wall)
    list(formatter.format(_rows(_row())))
    wall.at = 7.0
    list(formatter.format(_rows(_row(srcport=1))))

    wall.at = 15.1
    assert len(list(formatter.idle())) == 1
    wall.at = 22.1
    assert len(list(formatter.idle())) == 1


def test_a_one_second_window_pairs_flows_that_start_one_second_apart() -> None:
    (line,) = _all(_pairing(window_s=1.0), _row("11:59:00"), _reverse("11:59:01"))

    assert "2/1" in line
    assert len(_all(_pairing(window_s=0.75), _row("11:59:00"), _reverse("11:59:01"))) == 2


def _printed_alone(wall: _Wall, *rows: tuple[object, ...]) -> PairingFlowFormatter:
    formatter = _follow(wall, remember_s=60.0)
    list(formatter.format(_rows(*rows)))
    wall.at += 16.0
    assert len(list(formatter.idle())) == len(rows)
    return formatter


def test_a_late_reverse_prints_a_pair_line_with_the_printed_first_side() -> None:
    wall = _Wall()
    formatter = _printed_alone(wall, _row())
    list(formatter.format(_rows(_reverse())))
    wall.at += 16.0
    (line,) = formatter.idle()

    assert "2/1" in line


def test_a_late_reverse_is_not_matched_twice() -> None:
    wall = _Wall()
    formatter = _printed_alone(wall, _row())
    list(formatter.format(_rows(_reverse(), _reverse())))
    wall.at += 16.0
    lines = list(formatter.idle())

    assert len(lines) == 1


def test_an_exporter_repeat_of_a_printed_flow_prints_a_marked_short_line() -> None:
    wall = _Wall()
    formatter = _printed_alone(wall, _row())
    list(formatter.format(_rows(_row())))
    wall.at += 16.0
    (line,) = formatter.idle()
    (plain,) = _all(_pairing(), _row())

    assert "🔁" in line and "->" not in line
    assert "->" in plain
    assert cell_len(line) == cell_len(plain)


def test_repeats_of_both_sides_of_a_printed_pair_pair_again_without_the_mark() -> None:
    wall = _Wall()
    formatter = _follow(wall, remember_s=60.0)
    list(formatter.format(_rows(_row(), _reverse())))
    wall.at += 16.0
    assert len(list(formatter.idle())) == 1
    list(formatter.format(_rows(_row(), _reverse())))
    wall.at += 16.0
    (line,) = formatter.idle()

    assert "2/1" in line and "🔁" not in line


def test_printed_flows_are_forgotten_after_the_remember_time() -> None:
    wall = _Wall()
    formatter = _printed_alone(wall, _row())
    wall.at += 61.0
    list(formatter.format(_rows(_row())))
    wall.at += 16.0
    (line,) = formatter.idle()

    assert "🔁" not in line
    assert len(formatter._pairer._printed) == 1


def test_memory_is_pruned_by_age_and_stays_empty_when_off() -> None:
    wall = _Wall()
    formatter = _printed_alone(wall, _row(), _row(srcport=1), _row(srcport=2))
    pairer = formatter._pairer
    assert len(pairer._printed) == 3
    wall.at += 100.0
    list(formatter.idle())
    assert not pairer._printed and not pairer._memory
    off = _follow(_Wall())
    list(off.format(_rows(_row())))
    list(off.flush())
    assert not off._pairer._printed


def test_without_collapse_a_repeat_is_not_marked_and_without_pair_nothing_pairs_late() -> None:
    wall = _Wall()
    formatter = _follow(wall, remember_s=60.0, collapse=False)
    list(formatter.format(_rows(_row())))
    wall.at += 16.0
    list(formatter.idle())
    list(formatter.format(_rows(_row())))
    wall.at += 16.0
    (line,) = formatter.idle()
    assert "🔁" not in line

    wall = _Wall()
    solo = _follow(wall, remember_s=60.0, pair=False)
    list(solo.format(_rows(_row())))
    wall.at += 16.0
    list(solo.idle())
    list(solo.format(_rows(_reverse())))
    wall.at += 16.0
    (line,) = solo.idle()
    assert "->" in line and "/" not in line
