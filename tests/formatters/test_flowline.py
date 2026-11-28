"""Tests for the fixed-width flow line layout."""

from __future__ import annotations

import ipaddress
import random
import unicodedata
from datetime import UTC, datetime
from importlib import resources
from pathlib import Path

import pytest
from rich.cells import cell_len

from clickhouse_tool.core.models import ColumnMeta, RowSet
from clickhouse_tool.formatters import flowline, get_formatter
from clickhouse_tool.formatters.cells import pad, visible_len
from clickhouse_tool.formatters.flowline import (
    ACTION_GLYPHS,
    DIRECTION_GLYPHS,
    INTERFACE_GLYPH,
    PROTOCOL_GLYPHS,
    SIZE_CLASSES,
    UNKNOWN_PROTOCOL,
    VP_WIDTH,
    FlowLayout,
    FlowLineFormatter,
    account_names,
    alias_address,
    endpoint_cell,
    flags_cell,
    interface_cell,
    ip_aliases,
    legend_names,
    packet_cell,
    port_emoji,
    protocol_glyph,
    size_glyph,
    vantage_cell,
    vantage_points,
)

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
    "input_interface",
    "output_interface",
    "cloud",
    "account_id",
    "action",
    "flow_direction",
    "interface_id",
    "vpc_id",
    "adjusted_bytes",
    "adjusted_packets",
)
_NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def _row(**overrides: object) -> tuple[object, ...]:
    base: dict[str, object] = {
        "ts": "2026-01-01 11:59:58",
        "srcaddr": "203.0.113.5",
        "srcport": 51234,
        "dstaddr": "203.0.113.8",
        "dstport": 8444,
        "protocol": 6,
        "tcp_flags": 19,
        "exporter": "10.0.0.1",
        "input_interface": "2",
        "output_interface": "1",
        "cloud": "onprem",
        "account_id": "",
        "action": "",
        "flow_direction": "both",
        "interface_id": "",
        "vpc_id": "",
        "adjusted_bytes": 4100,
        "adjusted_packets": 12,
    }
    base.update(overrides)
    return tuple(base[name] for name in _NAMES)


def _rows(*rows: tuple[object, ...]) -> RowSet:
    return RowSet(
        columns=tuple(ColumnMeta(name=name, ch_type="") for name in _NAMES),
        rows=rows,
        row_count=len(rows),
    )


def _formatter(*, terminal: bool = False, full: bool = False) -> FlowLineFormatter:
    return FlowLineFormatter(FlowLayout(terminal=terminal, tz="UTC", full=full, clock=lambda: _NOW))


def _lines(*rows: tuple[object, ...], **kwargs: bool) -> list[str]:
    return list(_formatter(**kwargs).format(_rows(*rows)))


def test_ipv4_endpoint_is_addr_colon_port() -> None:
    assert endpoint_cell("203.0.113.5", 51234, 24) == "203.0.113.5:51234"


def test_ipv6_endpoint_is_bracketed() -> None:
    assert endpoint_cell("2001:db8::1", 8444, 24) == "[2001:db8::1]:8444"


def test_long_ipv6_is_cut_in_the_middle_and_keeps_the_port() -> None:
    cell = endpoint_cell("2001:0db8:2b58:6800:0:a1e2:87a9:bea9", 60564, 24)

    assert len(cell) == 24
    assert cell.startswith("[2001:")
    assert ".." in cell
    assert cell.endswith("a9:bea9]:60564")


def test_full_does_not_truncate() -> None:
    address = "2001:0db8:2b58:6800:0:a1e2:87a9:bea9"

    assert endpoint_cell(address, 1, 24, full=True) == f"[{address}]:1"


_LONG_V6 = "2001:0db8:2b58:6800:0:a1e2:87a9:bea9"


def _edge(left: str, emoji: str, width: int = 24) -> str:
    return left + " " * (width - cell_len(left) - cell_len(emoji)) + emoji


def test_port_emoji_lookup_hit_and_miss() -> None:
    table = port_emoji()

    assert table["443"] == "📃🔒"
    assert table["80"] == "📃"
    assert table["53"] == "📇"
    assert "51234" not in table


def test_port_emoji_table_is_all_two_cell_emoji() -> None:
    for emoji in port_emoji().values():
        assert cell_len(emoji) in {2, 4}
        assert all(unicodedata.east_asian_width(char) == "W" for char in emoji)


_LAB_PORTS = {
    "5228": "🔔", "5223": "🔔", "1883": "💡", "8883": "💡", "6666": "💡", "6667": "💡",
    "5353": "🔍", "546": "🎫", "547": "🎫", "4500": "🔐", "3478": "📞", "17500": "🔄",
    "514": "📜", "2055": "🌊", "161": "📊", "137": "📁", "138": "📁", "139": "📁",
    "33434": "🧭", "32412": "🎬", "32414": "🎬",
}  # fmt: skip


_SERVICE_PORTS = {
    "5432": "🐘", "27017": "🍃", "6379": "⚡", "5672": "🐇", "2181": "🦓", "4222": "📨",
    "9090": "📈", "9093": "📟", "13133": "💓", "10250": "🚢", "10251": "🚢", "8080": "📃",
    "8000": "📃", "3000": "📃", "8443": "📃🔒",
}  # fmt: skip


def test_service_ports_resolve_to_their_emoji_and_the_rest_stay_numbers() -> None:
    table = port_emoji()

    assert {port: table.get(port) for port in _SERVICE_PORTS} == _SERVICE_PORTS
    assert "8445" not in table
    assert "9001" not in table
    assert endpoint_cell("203.0.113.200", 5432, 24) == _edge("203.0.113.200", "🐘")
    assert endpoint_cell("203.0.113.200", 8445, 24) == "203.0.113.200:8445"


def test_service_port_emoji_have_no_variation_selector() -> None:
    for emoji in _SERVICE_PORTS.values():
        assert "\ufe0f" not in emoji
        assert cell_len(emoji) in {2, 4}


def test_lab_ports_resolve_to_their_emoji() -> None:
    table = port_emoji()

    assert {port: table.get(port) for port in _LAB_PORTS} == _LAB_PORTS


def test_emoji_port_replaces_the_number_on_ipv4_and_ipv6() -> None:
    assert endpoint_cell("203.0.113.110", 443, 24) == _edge("203.0.113.110", "📃🔒")
    assert endpoint_cell("203.0.113.110", 80, 24) == _edge("203.0.113.110", "📃")
    assert endpoint_cell("2001:db8::1", 53, 24) == _edge("2001:db8::1", "📇")
    assert endpoint_cell("203.0.113.200", 51234, 24) == "203.0.113.200:51234"


def test_emoji_port_leaves_more_room_for_a_long_address() -> None:
    emoji = endpoint_cell(_LONG_V6, 53, 24)
    number = endpoint_cell(_LONG_V6, 60564, 24)

    assert emoji == "2001:0db8:..87a9:bea9 📇"
    assert cell_len(emoji) == 24
    assert cell_len(number) == 24
    assert len(emoji.removesuffix(" 📇")) == 21
    assert len(number.removeprefix("[").removesuffix("]:60564")) == 16


def test_two_emoji_port_keeps_both_glyphs_and_exactly_24_cells() -> None:
    v4 = endpoint_cell("203.0.113.110", 443, 24)
    v6 = endpoint_cell(_LONG_V6, 443, 24)

    assert v4 == "203.0.113.110       📃🔒"
    assert cell_len(v4) == 24
    assert cell_len(v6) == 24
    assert v6 == "2001:0db8..7a9:bea9 📃🔒"
    assert "[" not in v6


_EDGE_HOSTS = [
    ("203.0.113.110", "203.0.113.110"),
    ("192.0.2.10", "🍏"),
    ("192.0.2.191", "🏠191"),
    ("198.51.100.9", "🏢9"),
    ("1.1.1.1", "🟠"),
    ("8.8.8.8", "🎨"),
    ("192.0.2.1", "🌐"),
]
_EDGE_PORTS = [(53, "📇"), (443, "📃🔒"), (4318, "📡"), (5432, "🐘")]


@pytest.mark.parametrize(("address", "shown"), _EDGE_HOSTS)
@pytest.mark.parametrize(("port", "emoji"), _EDGE_PORTS)
def test_emoji_port_sits_flush_right_with_the_address_flush_left(
    address: str, shown: str, port: int, emoji: str
) -> None:
    ip_aliases.cache_clear()
    cell = endpoint_cell(address, port, 24)

    assert cell == _edge(shown, emoji)
    assert cell.startswith(shown + " ")
    assert cell.endswith(" " + emoji)
    assert ":" not in cell
    assert cell_len(cell) == 24


def test_numeric_port_keeps_addr_colon_port_form() -> None:
    ip_aliases.cache_clear()

    assert endpoint_cell("192.0.2.191", 41561, 24) == "🏠191:41561"
    assert cell_len(pad(endpoint_cell("192.0.2.191", 41561, 24), 24)) == 24
    assert endpoint_cell("198.51.100.9", 41561, 24) == "🏢9:41561"


def test_ipv6_has_no_brackets_with_an_emoji_port_and_keeps_them_with_a_number() -> None:
    ip_aliases.cache_clear()

    assert endpoint_cell("2001:db8::1", 443, 24) == "2001:db8::1" + " " * 9 + "📃🔒"
    assert endpoint_cell("2001:db8::1", 8444, 24) == "[2001:db8::1]:8444"
    long = endpoint_cell(_LONG_V6, 5432, 24)
    assert cell_len(long) == 24
    assert ".." in long
    assert long.endswith(" 🐘")
    assert "[" not in long
    assert cell_len(endpoint_cell(_LONG_V6, 60564, 24)) == 24


def test_emoji_port_cell_still_records_both_symbols() -> None:
    ip_aliases.cache_clear()
    seen: set[str] = set()
    endpoint_cell("192.0.2.191", 443, 24, seen=seen)
    endpoint_cell("198.51.100.9", 53, 24, seen=seen)

    assert seen == {"🏠", "📃🔒", "🏢", "📇"}


def test_full_keeps_a_space_before_the_emoji_port() -> None:
    assert endpoint_cell(_LONG_V6, 53, 24, full=True) == f"{_LONG_V6} 📇"
    assert endpoint_cell("203.0.113.110", 53, 24, full=True) == _edge("203.0.113.110", "📇")


def test_emoji_port_cells_are_equal_width_in_a_mixed_block() -> None:
    ip_aliases.cache_clear()
    addresses = ("192.0.2.10", "192.0.2.191", "203.0.113.110", "1.1.1.1", _LONG_V6)
    ports = (53, 443, 5432, 41561, 8444)
    lines = _lines(
        *[
            _row(srcaddr=a, srcport=p, dstaddr=b, dstport=q)
            for a in addresses
            for b in addresses
            for p in ports
            for q in reversed(ports)
        ]
    )

    assert {cell_len(line[: line.index("->")]) for line in lines} == {36}
    assert {cell_len(line[: line.index("⇄")]) for line in lines} == {66}


_NUMBERED_HOSTS = {"192.0.2.1": "🌐", "192.0.2.2": "🔗2", "192.0.2.3": "🔗3", "192.0.2.10": "🍏"}


@pytest.mark.parametrize(("address", "emoji"), list(_NUMBERED_HOSTS.items()))
def test_listed_host_renders_as_emoji_with_its_last_digit(address: str, emoji: str) -> None:
    ip_aliases.cache_clear()

    assert alias_address(address) == emoji
    assert endpoint_cell(address, 53, 24) == _edge(emoji, "📇")
    assert endpoint_cell(address, 49153, 24) == f"{emoji}:49153"
    for port in (0, 53, 443, 49153):
        assert cell_len(pad(endpoint_cell(address, port, 24), 24)) == 24


_VENDOR_ADDRESSES = [
    ("1.1.1.1", "🟠"),
    ("8.8.8.8", "🎨"),
    ("140.82.112.4", "🐙"),
    ("198.18.0.5", "🌍"),
    ("2001:db8:200::5", "🌍"),
]


@pytest.mark.parametrize(("address", "emoji"), _VENDOR_ADDRESSES)
def test_vendor_range_replaces_the_whole_address_and_keeps_24_cells(
    address: str, emoji: str
) -> None:
    ip_aliases.cache_clear()
    assert alias_address(address) == emoji
    assert cell_len(emoji) == 2
    assert "️" not in emoji
    assert endpoint_cell(address, 53, 24) == _edge(emoji, "📇")
    assert endpoint_cell(address, 49153, 24) == f"{emoji}:49153"
    for port in (0, 53, 443, 49153):
        assert cell_len(pad(endpoint_cell(address, port, 24), 24)) == 24


def test_limited_broadcast_renders_as_megaphone_and_is_named() -> None:
    ip_aliases.cache_clear()

    assert alias_address("255.255.255.255") == "📣"
    assert endpoint_cell("255.255.255.255", 67, 24) == _edge("📣", "🎫")
    legend_names.cache_clear()
    assert legend_names()["📣"] == "broadcast"


def test_ipv4_multicast_renders_as_busts_and_is_named() -> None:
    ip_aliases.cache_clear()

    assert alias_address("224.0.0.251") == "👥"
    assert alias_address("239.255.255.250") == "👥"
    legend_names.cache_clear()
    assert legend_names()["👥"] == "multicast"


def test_unlisted_neighbours_of_the_vendor_ranges_stay_plain() -> None:
    ip_aliases.cache_clear()

    assert alias_address("140.82.128.1") == "140.82.128.1"
    assert alias_address("8.8.9.1") == "8.8.9.1"
    assert alias_address("1.1.1.2") == "1.1.1.2"
    assert alias_address("203.0.113.9") == "203.0.113.9"


def test_sql_server_and_clickhouse_native_ports_render_as_emoji() -> None:
    assert port_emoji()["1433"] == "🧮"
    assert port_emoji()["9000"] == "🟨"
    assert endpoint_cell("203.0.113.200", 1433, 24) == _edge("203.0.113.200", "🧮")
    assert endpoint_cell("203.0.113.200", 9000, 24) == _edge("203.0.113.200", "🟨")
    for port in (1433, 9000):
        assert cell_len(pad(endpoint_cell("203.0.113.200", port, 24), 24)) == 24


def test_switch_renders_the_same_as_source_cell_and_vp_cell() -> None:
    ip_aliases.cache_clear()
    vantage_points.cache_clear()

    assert alias_address("192.0.2.2") == "🔗2"
    assert vantage_cell("192.0.2.2") == "🔗2 "
    assert cell_len(vantage_cell("192.0.2.2")) == VP_WIDTH
    for last in "23":
        assert vantage_points()[f"192.0.2.{last}"] == f"🔗{last}"
        assert alias_address(f"192.0.2.{last}") == f"🔗{last}"


def test_table_values_are_a_two_cell_emoji_and_optional_ascii_digits() -> None:
    hosts, _, prefixes, kept = ip_aliases()
    values = {
        *vantage_points().values(),
        *hosts.values(),
        *prefixes.values(),
        *port_emoji().values(),
    }
    values |= {emoji for _, emoji in kept}
    for value in values:
        base = value.rstrip("0123456789")
        assert base
        assert "\ufe0f" not in base
        assert cell_len(base) in {2, 4}
        assert cell_len(value) - cell_len(base) == len(value) - len(base)


def test_full_keeps_the_whole_address_with_an_emoji_port() -> None:
    assert endpoint_cell(_LONG_V6, 443, 24, full=True) == f"{_LONG_V6} 📃🔒"


def test_missing_address_and_missing_port() -> None:
    assert endpoint_cell("", 80, 24) == "-"
    assert endpoint_cell(None, 80, 24) == "-"
    assert endpoint_cell("203.0.113.200", 0, 24) == "203.0.113.200"
    assert endpoint_cell("2001:db8::1", None, 24) == "2001:db8::1"


@pytest.mark.parametrize(
    ("number", "glyph"),
    [(6, "⇄"), (17, "⇢"), (1, "⊚"), (58, "◉"), (47, "?"), (50, "?"), (89, "?")],
)
def test_protocol_glyphs(number: int, glyph: str) -> None:
    assert protocol_glyph(number) == glyph


def test_protocol_glyphs_are_one_narrow_cell() -> None:
    for glyph in (*PROTOCOL_GLYPHS.values(), UNKNOWN_PROTOCOL):
        assert len(glyph) == 1
        assert visible_len(glyph) == 1
        assert unicodedata.east_asian_width(glyph) in {"N", "Na"}


def test_missing_protocol_is_blank() -> None:
    assert protocol_glyph(None) == ""


@pytest.mark.parametrize(
    ("size", "glyph"),
    [
        (0, "."),
        (999, "."),
        (1000, "▂"),
        (9999, "▂"),
        (10_000, "▅"),
        (999_999, "▅"),
        (1_000_000, "█"),
        (5 * 10**12, "█"),
        (1800, "▂"),
    ],
)
def test_size_glyph_follows_the_decimal_classes(size: int, glyph: str) -> None:
    assert size_glyph(size) == glyph


def test_missing_size_is_a_dash() -> None:
    assert size_glyph(None) == "-"
    assert _lines(_row(adjusted_bytes=None))[0][69] == "-"


def test_size_cell_is_one_cell_for_every_glyph() -> None:
    for size in (None, 5, 5000, 50_000, 5_000_000):
        line = _lines(_row(adjusted_bytes=size))[0]
        assert cell_len(line[69]) == 1
        assert line[70:72] == "  "
    assert [cell_len(glyph) for _, glyph in SIZE_CLASSES] == [1, 1, 1, 1]


def test_size_class_is_styled_on_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    small, mid, big = (
        _lines(_row(adjusted_bytes=n), terminal=True)[0] for n in (10, 5000, 2_000_000)
    )

    assert "\x1b[2m.\x1b[22m" in small
    assert "\x1b[2m▂" not in mid
    assert "\x1b[1m█\x1b[22m" in big


@pytest.mark.parametrize(
    ("packets", "text"),
    [
        (0, "0"),
        (999, "999"),
        (1000, "1.0k"),
        (1234, "1.2k"),
        (9949, "9.9k"),
        (9960, "10k"),
        (10000, "10k"),
        (18640, "19k"),
        (120000, "120k"),
        (999400, "999k"),
        (999600, "1.0M"),
        (1234567, "1.2M"),
        (2_500_000_000, "2.5G"),
        (None, "-"),
    ],
)
def test_packets_round_like_bytes(packets: object, text: str) -> None:
    assert packet_cell(packets) == text


def test_packets_cell_is_right_aligned_in_seven_cells() -> None:
    line = _lines(_row(adjusted_packets=18640))[0]

    assert "    19k " in line
    assert all(len(packet_cell(n)) <= 7 for n in (1, 1234, 999400, 5_000_000_000))


def test_flags_are_compact_letters_for_tcp_only() -> None:
    assert flags_cell(19, 6) == "SAF"
    assert flags_cell(22, 6) == "SAR"
    assert flags_cell(63, 6) == "SAFRPU"
    assert flags_cell(0, 6) == ""
    assert flags_cell(18, 17) == ""
    assert flags_cell(None, 6) == ""


def test_line_columns_have_the_fixed_widths() -> None:
    (line,) = _lines(_row())

    assert line[:8] == "11:59:58"
    assert line[10:34] == "203.0.113.5:51234".ljust(24)
    assert line[36:38] == "->"
    assert line[40:64] == "203.0.113.8:8444".ljust(24)
    assert line[66] == "⇄"
    assert line[69] == "▂"
    assert line[73:82] == "       12"
    assert line[84:93] == "SAF      "
    assert line[95:] == "0001 2→1"
    assert {line[i : i + 2] for i in (8, 34, 38, 64, 67, 71, 82, 93)} == {"  "}


def test_columns_line_up_across_rows_of_different_shape() -> None:
    long_v6 = _row(srcaddr="2001:0db8:2b58:6800:0:a1e2:87a9:bea9", adjusted_bytes=80)
    missing = _row(srcaddr="", dstaddr="", protocol=17, tcp_flags=0, adjusted_packets=15000)

    lines = _lines(_row(), long_v6, missing)

    assert {line.index("->") for line in lines} == {36}
    assert {line[66] for line in lines} == {"⇄", "⇢"}
    assert {visible_len(line[:93]) for line in lines} == {93}
    assert lines[2][10:34].strip() == "-"
    assert lines[2][40:64].strip() == "-"
    assert lines[2][73:82] == "      15k"


def test_every_row_shape_has_its_columns_in_the_same_cells() -> None:
    shapes = [
        _row(),
        _row(srcaddr="2001:db8::1", dstaddr="2001:0db8:2b58:6800:0:a1e2:87a9:bea9", protocol=17),
        _row(srcaddr="", dstaddr=None, protocol=1, adjusted_bytes=120_000, tcp_flags=0),
        _row(protocol=58, adjusted_bytes=None, adjusted_packets=None),
        _row(protocol=89, adjusted_bytes=999_600, tcp_flags=None),
        _row(protocol=None, adjusted_bytes=18_000_000),
    ]

    lines = _lines(*shapes)

    assert {line.index("->") for line in lines} == {36}
    assert {visible_len(line[:93]) for line in lines} == {93}
    assert {line[67:69] for line in lines} == {"  "}
    assert [line[66] for line in lines] == ["⇄", "⇢", "⊚", "◉", "?", "-"]
    assert [line[69] for line in lines] == ["▂", "▂", "▅", "-", "▅", "█"]


def test_icmp_shows_no_port() -> None:
    (line,) = _lines(_row(protocol=58, srcport=0, dstport=34816, tcp_flags=0))

    assert "203.0.113.8:34816" not in line
    assert line[40:64].rstrip() == "203.0.113.8"


def _cloud(**overrides: object) -> tuple[object, ...]:
    return _row(**{"exporter": "", "cloud": "aws", "account_id": "111122223333", **overrides})


def _cells(line: str, start: int, width: int) -> str:
    """The characters of ``line`` inside cells ``start`` to ``start + width``."""
    out, position = "", 0
    for char in line:
        size = cell_len(char)
        if start <= position and position + size <= start + width:
            out += char
        position += size
    return out


def test_cloud_row_shows_cloud_account_name_action_direction_and_interface() -> None:
    (line,) = _lines(
        _cloud(action="REJECT", flow_direction="ingress", interface_id="eni-0627977e6816e861f")
    )

    assert line[95:] == "aws  apps          🚫  ⇣   🔌861f"


def test_account_name_hit_miss_and_gcp_project() -> None:
    hit, miss, gcp = _lines(
        _cloud(),
        _cloud(account_id="999900001111"),
        _row(exporter="", cloud="gcp", account_id="kube-v0"),
    )

    assert hit[100:112] == "apps".ljust(12)
    assert miss[100:112] == "999900001111"
    assert gcp[100:112] == "kube-v0".ljust(12)
    assert account_names()["777788889999"] == "sandbox"
    assert all(len(name) <= 12 for name in account_names().values())


@pytest.mark.parametrize(
    ("direction", "glyph"), [("ingress", "⇣"), ("egress", "⇡"), ("both", "-"), ("", "-")]
)
def test_direction_glyphs(direction: str, glyph: str) -> None:
    (line,) = _lines(_cloud(flow_direction=direction))

    assert _cells(line, 118, 2).strip() == glyph


@pytest.mark.parametrize(
    ("action", "glyph"), [("ACCEPT", "⚪"), ("REJECT", "🚫"), ("", "-"), ("SKIP", "-")]
)
def test_action_glyphs(action: str, glyph: str) -> None:
    (line,) = _lines(_cloud(action=action))

    assert _cells(line, 114, 2).strip() == glyph


def test_glyphs_are_two_cells_without_a_variation_selector() -> None:
    glyphs = [*ACTION_GLYPHS.values(), INTERFACE_GLYPH]

    assert {cell_len(glyph) for glyph in glyphs} == {2}
    assert {cell_len(glyph) for glyph in DIRECTION_GLYPHS.values()} == {1}
    assert not any("️" in glyph for glyph in glyphs)


def test_interface_shows_the_last_four_of_an_eni_and_other_ids_as_is() -> None:
    assert interface_cell("eni-0627977e6816e861f") == "🔌861f"
    assert interface_cell("kube") == "kube"
    assert interface_cell("") == "-"
    assert interface_cell(None) == "-"


def test_cloud_row_falls_back_to_the_vpc_and_marks_missing_values() -> None:
    (with_vpc,) = _lines(_row(exporter="", cloud="gcp", vpc_id="kube", action=""))
    (bare,) = _lines(_row(exporter="", cloud="", flow_direction="", vpc_id=""))

    assert with_vpc[95:] == "gcp  -             -   -   kube"
    assert bare[95:] == "-    -             -   -   -"


def test_mixed_lab_and_cloud_rows_align_before_and_inside_the_tail() -> None:
    lines = _lines(
        _row(),
        _cloud(action="ACCEPT", flow_direction="egress", interface_id="eni-0627977e6816e861f"),
        _row(
            exporter="", cloud="gcp", account_id="kube-v0", flow_direction="ingress", vpc_id="kube"
        ),
        _cloud(account_id="999", action="REJECT", flow_direction="", interface_id=""),
    )
    cloud = lines[1:]

    assert {cell_len(line[:95]) for line in [*lines, _formatter().header()]} == {95}
    assert {line[95:98].strip() for line in cloud} == {"aws", "gcp"}
    assert {cell_len(line[:114]) for line in cloud} == {114}
    assert {cell_len(line.rpartition("  ")[0]) for line in cloud} == {120}
    assert [_cells(line, 114, 2).strip() for line in cloud] == ["⚪", "-", "🚫"]
    assert [_cells(line, 118, 2).strip() for line in cloud] == ["⇡", "⇣", "-"]


def test_lab_row_marks_missing_interfaces() -> None:
    (line,) = _lines(_row(input_interface="", output_interface=None))

    assert line[95:] == "0001 -→-"


def test_time_is_short_for_today_and_whole_for_an_old_row() -> None:
    today, old = _lines(_row(), _row(ts="2025-06-01 08:00:00"))

    assert today[:8] == "11:59:58"
    assert old.startswith("2025-06-01 08:00:00")


def test_color_is_used_only_on_a_terminal_and_not_with_no_color(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    plain = _lines(_row(), terminal=False)[0]
    colored = _lines(_row(), terminal=True)[0]
    monkeypatch.setenv("NO_COLOR", "1")
    no_color = _lines(_row(), terminal=True)[0]

    assert "\x1b[" not in plain
    assert "\x1b[36m⇄" in colored
    assert "\x1b[2m0001" in colored
    assert "\x1b[36m" not in no_color
    assert "\x1b[2m" not in no_color


def test_action_glyph_is_not_dimmed_on_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    reject, accept = _lines(_cloud(action="REJECT"), _cloud(action="ACCEPT"), terminal=True)

    assert "\x1b[22m🚫" in reject
    assert "\x1b[22m⚪" in accept


def test_missing_account_names_file_shows_raw_ids_and_one_warning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    account_names.cache_clear()

    (line,) = _lines(_cloud())

    assert "111122223333" in line
    assert capsys.readouterr().err.count("warning: account names not loaded") == 1
    account_names.cache_clear()


def test_malformed_account_names_file_shows_raw_ids_and_one_warning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "account_names.toml").write_text("[accounts] = = x", encoding="utf-8")
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    account_names.cache_clear()

    (line,) = _lines(_cloud())

    assert "111122223333" in line
    assert capsys.readouterr().err.count("warning: account names not loaded") == 1
    account_names.cache_clear()


def test_account_names_file_loads_through_importlib_resources() -> None:
    account_names.cache_clear()

    assert account_names()["111122223333"] == "apps"
    assert resources.files("clickhouse_tool.formatters").joinpath("account_names.toml").is_file()


def test_json_and_toon_keep_the_raw_account_id() -> None:
    rows = _rows(_cloud(action="ACCEPT", flow_direction="ingress", interface_id="eni-1234abcd"))
    for name in ("json", "toon"):
        out = "".join(get_formatter(name, follow=False).format(rows))

        assert "111122223333" in out
        assert "eni-1234abcd" in out
        assert "apps" not in out
        assert "⇣" not in out


def test_header_names_the_columns_over_their_widths() -> None:
    header = _formatter().header()

    assert header.startswith("TIME      SRC")
    assert header[34:40] == "      "
    assert header[40:43] == "DST"
    assert header[66] == "P"
    assert header[69] == "S"
    assert header[73:82] == "     PKTS"
    assert header[84:89] == "FLAGS"
    assert header[95:] == "VP   IF / CLOUD"


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    entries = {"192.0.2.1": "🌐", "192.0.2.2": "🔗", "203.0.113.99": "🌐🔗🌐"}
    monkeypatch.setattr(flowline, "vantage_points", lambda: entries)
    return entries


def test_missing_port_emoji_file_gives_numbers_and_one_warning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    port_emoji.cache_clear()

    assert endpoint_cell("203.0.113.200", 443, 24) == "203.0.113.200:443"
    assert endpoint_cell("203.0.113.200", 53, 24) == "203.0.113.200:53"
    assert capsys.readouterr().err.count("warning: port emoji not loaded") == 1
    port_emoji.cache_clear()


def test_malformed_port_emoji_file_gives_numbers_and_one_warning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "port_emoji.toml").write_text("443 = = x", encoding="utf-8")
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    port_emoji.cache_clear()

    assert endpoint_cell("203.0.113.200", 443, 24) == "203.0.113.200:443"
    assert capsys.readouterr().err.count("warning: port emoji not loaded") == 1
    port_emoji.cache_clear()


def test_port_emoji_file_loads_through_importlib_resources() -> None:
    port_emoji.cache_clear()

    assert port_emoji()["22"] == "👤"
    assert resources.files("clickhouse_tool.formatters").joinpath("port_emoji.toml").is_file()


def test_mixed_emoji_numeric_ipv4_ipv6_rows_have_the_same_cell_width() -> None:
    ports = (443, 53, 60564, 8444, 3389)
    addresses = ("203.0.113.110", "2001:db8::1", _LONG_V6, "203.0.113.1")
    shapes = [
        _row(srcaddr=a, srcport=p, dstaddr=b, dstport=q)
        for a in addresses
        for b in addresses
        for p, q in zip(ports, reversed(ports), strict=True)
    ]
    lines = _lines(*shapes)

    assert {cell_len(line[: line.index("->")]) for line in lines} == {36}
    assert {cell_len(line[: line.index("⇄")]) for line in lines} == {66}


def test_vantage_hit_shows_the_emoji_padded_to_four_cells(table: dict[str, str]) -> None:
    assert vantage_cell("192.0.2.1") == "🌐  "
    assert cell_len(vantage_cell("192.0.2.1")) == VP_WIDTH


def test_vantage_miss_shows_the_last_four_digits(table: dict[str, str]) -> None:
    assert vantage_cell("192.0.2.240") == "2240"
    assert vantage_cell("2001:db8::abcd:12") == "cd12"


def test_vantage_short_and_empty_exporter(table: dict[str, str]) -> None:
    assert vantage_cell("1.2") == "12  "
    assert vantage_cell("") == "-   "
    assert vantage_cell(None) == "-   "


def test_vantage_over_wide_entry_is_cut_without_splitting_a_glyph(table: dict[str, str]) -> None:
    assert vantage_cell("203.0.113.99") == "🌐🔗"


def test_rows_with_emoji_fallback_and_no_exporter_stay_aligned(table: dict[str, str]) -> None:
    lines = _lines(
        _row(exporter="192.0.2.1", input_interface="1", output_interface="2"),
        _row(exporter="192.0.2.240", input_interface="1", output_interface="2"),
        _row(exporter="", cloud="", flow_direction="", vpc_id=""),
        _row(exporter="192.0.2.2", input_interface="1", output_interface="2"),
    )
    header = _formatter().header()

    assert {cell_len(line[:95]) for line in [*lines, header]} == {95}
    assert [line[95:] for line in lines[:2]] == ["🌐   1→2", "2240 1→2"]
    assert lines[3][95:] == "🔗   1→2"


def test_missing_data_file_gives_the_fallback_and_one_warning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    vantage_points.cache_clear()

    assert [vantage_cell("192.0.2.1"), vantage_cell("192.0.2.2")] == ["2021", "2022"]
    assert capsys.readouterr().err.count("warning: vantage points not loaded") == 1
    vantage_points.cache_clear()


def test_malformed_data_file_gives_the_fallback_and_one_warning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "vantage_points.toml").write_text("not = = toml", encoding="utf-8")
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    vantage_points.cache_clear()

    assert vantage_cell("192.0.2.1") == "2021"
    assert vantage_cell("192.0.2.2") == "2022"
    assert capsys.readouterr().err.count("warning: vantage points not loaded") == 1
    vantage_points.cache_clear()


def test_data_file_loads_through_importlib_resources() -> None:
    vantage_points.cache_clear()

    assert vantage_points()["192.0.2.1"] == "🌐"
    assert vantage_points()["192.0.2.2"] == "🔗2"
    assert resources.files("clickhouse_tool.formatters").joinpath("vantage_points.toml").is_file()


def test_json_and_toon_keep_the_raw_exporter(table: dict[str, str]) -> None:
    rows = _rows(_row(exporter="192.0.2.1"))
    for name in ("json", "toon"):
        out = "".join(get_formatter(name, follow=False).format(rows))

        assert "192.0.2.1" in out
        assert "🌐" not in out


def test_empty_result_prints_nothing_and_stream_matches_format() -> None:
    formatter = _formatter()
    empty = RowSet(columns=(), rows=(), row_count=0)

    assert list(formatter.format(empty)) == []
    assert list(formatter.format_stream(iter([_rows(_row()), _rows(_row())]))) == _lines(
        _row(), _row()
    )


def _aliases(
    monkeypatch: pytest.MonkeyPatch,
    hosts: dict[str, str],
    prefixes: dict[str, str],
    cidrs: dict[str, str] | None = None,
    networks: dict[str, str] | None = None,
) -> None:
    def parse(table: dict[str, str] | None) -> tuple[tuple[object, str], ...]:
        return tuple(
            sorted(
                ((ipaddress.ip_network(k), v) for k, v in (table or {}).items()),
                key=lambda item: item[0].prefixlen,
                reverse=True,
            )
        )

    monkeypatch.setattr(
        flowline, "ip_aliases", lambda: (hosts, parse(cidrs), prefixes, parse(networks))
    )


def test_emoji_widths_are_two_cells() -> None:
    assert cell_len("🐙") == 2
    assert cell_len("🍏") == 2
    assert cell_len("🏠") == 2
    assert cell_len("🌐") == 2


def test_firewall_host_alias_beats_the_house_prefix_and_keeps_24_cells() -> None:
    ip_aliases.cache_clear()
    addresses = ("192.0.2.1", "192.0.2.237", "192.0.2.236")

    assert [alias_address(a) for a in addresses] == ["🌐", "🏠237", "🏠236"]
    assert {
        cell_len(pad(endpoint_cell(a, p, 24), 24)) for a in addresses for p in (53, 443, 5)
    } == {24}


def test_shipped_table_has_the_seed_entries() -> None:
    ip_aliases.cache_clear()

    hosts, networks, prefixes, kept = ip_aliases()
    assert hosts["192.0.2.10"] == "🍏"
    assert hosts["192.0.2.1"] == "🌐"
    cidrs = {(str(n), e) for n, e in networks}
    assert ("140.82.112.0/20", "🐙") in cidrs
    assert {("2001:db8:100::/48", "🏢"), ("fe80::/10", "🏠")} <= {(str(n), e) for n, e in kept}
    assert prefixes == {"192.0.2": "🏠"}
    assert endpoint_cell("192.0.2.1", 53, 24) == _edge("🌐", "📇")
    assert endpoint_cell("192.0.2.237", 53, 24) == _edge("🏠237", "📇")
    assert endpoint_cell("140.82.112.4", 22, 24) == _edge("🐙", "👤")
    assert endpoint_cell("192.0.2.10", 443, 24) == _edge("🍏", "📃🔒")
    assert endpoint_cell("192.0.2.236", 53, 24) == _edge("🏠236", "📇")
    assert endpoint_cell("192.0.2.236", 49153, 24) == "🏠236:49153"
    assert endpoint_cell("192.0.20.1", 80, 24) == _edge("192.0.20.1", "📃")


def test_host_hit_replaces_the_whole_address(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {"10.0.0.5": "🍏"}, {})

    assert alias_address("10.0.0.5") == "🍏"
    assert alias_address("10.0.0.50") == "10.0.0.50"


def test_prefix_hit_keeps_the_remainder_and_respects_the_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _aliases(monkeypatch, {}, {"192.0.2": "🏠"})

    assert alias_address("192.0.2.141") == "🏠141"
    assert alias_address("192.0.20.1") == "192.0.20.1"
    assert alias_address("192.0.2") == "192.0.2"


def test_longest_prefix_and_host_beat_shorter_matches(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {"10.1.2.3": "🍏"}, {"10": "🌍", "10.1": "🏠", "10.1.2": "🏢"})

    assert alias_address("10.1.2.9") == "🏢9"
    assert alias_address("10.1.9.9") == "🏠9.9"
    assert alias_address("10.9.9.9") == "🌍9.9.9"
    assert alias_address("10.1.2.3") == "🍏"


def test_ipv6_prefix_alias_and_brackets_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {"2001:db8::1": "🍏"}, {"2001:db8": "🏠"})

    assert endpoint_cell("2001:db8::7", 443, 24) == _edge("🏠::7", "📃🔒")
    assert endpoint_cell("2001:db8:1::7", 53, 24) == _edge("🏠:1::7", "📇")
    assert endpoint_cell("2001:db8::1", 53, 24) == _edge("🍏", "📇")
    assert endpoint_cell("2001:db80::1", 53, 24) == _edge("2001:db80::1", "📇")
    assert endpoint_cell("2001:db8::7", 0, 24) == "🏠::7"


def test_aliased_cells_are_24_cells_in_a_mixed_block(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {"192.0.2.39": "🍏"}, {"192.0.2": "🏠", "2001:0db8": "🏠"})
    addresses = ("192.0.2.39", "192.0.2.141", "203.0.113.110", _LONG_V6, "2001:0db8:2b58::1")
    ports = ((443, 53), (53, 60564), (60564, 8444), (8444, 443))
    lines = _lines(
        *[
            _row(srcaddr=a, srcport=p, dstaddr=b, dstport=q)
            for a in addresses
            for b in addresses
            for p, q in ports
        ]
    )

    assert {cell_len(line[: line.index("->")]) for line in lines} == {36}
    assert {cell_len(line[: line.index("⇄")]) for line in lines} == {66}
    assert {cell_len(pad(endpoint_cell(a, p, 24), 24)) for a in addresses for p, _ in ports} == {24}
    assert lines[0][10:].startswith(_edge("🍏", "📃🔒") + "  ->")
    assert lines[2][10:].startswith("🍏:60564" + " " * 16 + "  ->")


def test_a_long_aliased_address_is_cut_by_cells(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {}, {"2001:0db8": "🏠"})
    cell = endpoint_cell(_LONG_V6, 443, 24)

    assert 23 <= cell_len(cell) <= 24
    assert cell.startswith("🏠:2b58")
    assert cell.endswith(" 📃🔒")
    assert endpoint_cell(_LONG_V6, 443, 24, full=True) == f"🏠{_LONG_V6[9:]} 📃🔒"


@pytest.mark.parametrize("content", [None, "hosts = = x"])
def test_missing_or_malformed_alias_file_warns_once_and_keeps_the_address(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    content: str | None,
) -> None:
    if content is not None:
        (tmp_path / "ip_aliases.toml").write_text(content, encoding="utf-8")
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    ip_aliases.cache_clear()

    assert endpoint_cell("192.0.2.39", 443, 24) == _edge("192.0.2.39", "📃🔒")
    assert endpoint_cell("192.0.2.141", 53, 24) == _edge("192.0.2.141", "📇")
    assert capsys.readouterr().err.count("warning: ip aliases not loaded") == 1
    ip_aliases.cache_clear()


def test_alias_file_loads_through_importlib_resources() -> None:
    ip_aliases.cache_clear()
    hosts, _, prefixes, _ = ip_aliases()

    assert hosts["192.0.2.10"] == "🍏"
    assert prefixes["192.0.2"] == "🏠"
    assert resources.files("clickhouse_tool.formatters").joinpath("ip_aliases.toml").is_file()


def test_json_and_toon_keep_real_addresses() -> None:
    rows = _rows(_row(srcaddr="192.0.2.39", dstaddr="192.0.2.141"))
    for name in ("json", "toon"):
        out = "".join(get_formatter(name, follow=False).format(rows))

        assert "192.0.2.39" in out
        assert "192.0.2.141" in out
        assert "🍏" not in out
        assert "🏠" not in out


def test_cidr_replaces_the_whole_address_inside_the_network_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _aliases(monkeypatch, {}, {}, {"140.82.112.0/20": "🐙"})

    assert alias_address("140.82.112.4") == "🐙"
    assert alias_address("140.82.127.255") == "🐙"
    assert alias_address("140.82.128.0") == "140.82.128.0"
    assert alias_address("140.82.111.255") == "140.82.111.255"
    assert endpoint_cell("140.82.112.4", 443, 24) == _edge("🐙", "📃🔒")


def test_most_specific_cidr_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {}, {}, {"10.0.0.0/8": "🌍", "10.1.0.0/16": "🏢"})

    assert alias_address("10.1.2.3") == "🏢"
    assert alias_address("10.2.2.3") == "🌍"


def test_host_beats_cidr_and_cidr_beats_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {"10.1.2.3": "🍏"}, {"10.1": "🏠"}, {"10.1.0.0/16": "🐙"})

    assert alias_address("10.1.2.3") == "🍏"
    assert alias_address("10.1.2.4") == "🐙"
    assert alias_address("10.2.2.4") == "10.2.2.4"


_HOME_NET = {"2001:0db8:2b58:6700::/56": "🏠"}
_HOME_V6 = "2001:0db8:2b58:6700:0:5555:6666:77aa"


def test_ipv6_network_shows_the_emoji_and_the_last_four_hex_digits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _aliases(monkeypatch, {}, {}, networks=_HOME_NET)

    assert alias_address(_HOME_V6) == "🏠:77aa"
    assert alias_address("2001:0db8:2b58:6701::5") == "🏠:0005"
    assert alias_address("2001:0db8:2b58:67ff::abcd") == "🏠:abcd"
    assert alias_address("2001:0db8:2b58:6800::1") == "2001:0db8:2b58:6800::1"
    assert endpoint_cell(_HOME_V6, 0, 24) == "🏠:77aa"
    assert endpoint_cell(_HOME_V6, 443, 24) == _edge("🏠:77aa", "📃🔒")
    assert endpoint_cell(_HOME_V6, 49153, 24) == "[🏠:77aa]:49153"


def test_link_local_network_alias_keeps_own_hosts_and_ignores_the_zone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    own = {"fe80::11:22:33:44": "🍏", "fe80::aa:55:bb:66": "🍏"}
    _aliases(monkeypatch, own, {}, networks={"fe80::/10": "🏠"})

    assert alias_address("fe80::1a2b:3cff:fe4d:9817") == "🏠:9817"
    assert alias_address("fe80::1a2b:3cff:fe4d:9817%en0") == "🏠:9817"
    assert endpoint_cell("fe80::1a2b:3cff:fe4d:9817", 443, 24) == _edge("🏠:9817", "📃🔒")
    assert alias_address("fe80::11:22:33:44") == "🍏"
    assert alias_address("fe80::aa:55:bb:66%en2") == "🍏"
    assert alias_address("fec0::1") == "fec0::1"


def test_shipped_aliases_cover_the_gateway_and_link_local() -> None:
    ip_aliases.cache_clear()

    assert alias_address("192.0.2.1") == "🌐"
    assert endpoint_cell("192.0.2.1", 22, 24) == _edge("🌐", "👤")
    assert alias_address("fe80::1a2b:3cff:fe4d:9817%en0") == "🏠:9817"


def test_network_ipv4_drops_leading_zero_octets(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {}, {}, networks={"10.0.0.0/16": "🏠"})

    assert alias_address("10.0.2.3") == "🏠2.3"
    assert alias_address("10.0.0.0") == "🏠0"
    assert alias_address("10.1.2.3") == "10.1.2.3"


def test_network_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(
        monkeypatch,
        {_HOME_V6: "🍏"},
        {"2001:0db8": "🌍"},
        {"2001:0db8:2b58:6700::/56": "🐙"},
        {"2001:0db8:2b58:6700::/56": "🏠", "2001:0db8:2b58:6700::/64": "🏢"},
    )
    assert alias_address(_HOME_V6) == "🍏"
    assert alias_address("2001:0db8:2b58:6700::7") == "🏢:0007"
    assert alias_address("2001:0db8:2b58:6701::7") == "🐙"

    _aliases(
        monkeypatch,
        {},
        {"2001:0db8": "🌍"},
        networks={"2001:0db8:2b58:6700::/56": "🏠", "2001:0db8:2b58:6700::/64": "🏢"},
    )
    assert alias_address(_HOME_V6) == "🏢:77aa"
    assert alias_address("2001:0db8:2b58:6701::7") == "🏠:0007"
    assert alias_address("2001:0db8:2b58:6800::7") == "🌍:2b58:6800::7"


def test_network_cells_are_24_cells_in_a_mixed_block(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {}, {}, networks=_HOME_NET)
    addresses = (_HOME_V6, "2001:0db8:2b58:6701::5", "2001:0db8:2b58:6800::1", "203.0.113.110")
    ports = (443, 53, 49153, 60564, 8444)
    lines = _lines(
        *[
            _row(srcaddr=a, srcport=p, dstaddr=b, dstport=q)
            for a in addresses
            for b in addresses
            for p, q in zip(ports, reversed(ports), strict=True)
        ]
    )

    assert {cell_len(line[: line.index("->")]) for line in lines} == {36}
    assert {cell_len(pad(endpoint_cell(a, p, 24), 24)) for a in addresses for p in ports} == {24}


def test_host_match_ignores_how_the_address_is_spelled(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {"2001:0db8:2b58:6700:0:a1e2:87a9:bea9": "🍏", "fe80::1": "🍏"}, {})

    assert alias_address("2001:0db8:2b58:6700::a1e2:87a9:bea9") == "🍏"
    assert alias_address("2001:0db8:2B58:6700:0000:A1E2:87A9:BEA9") == "🍏"
    assert alias_address("fe80:0:0:0:0:0:0:1") == "🍏"
    assert alias_address("fe80::2") == "fe80::2"


def test_shipped_workstation_shows_the_emoji_wherever_it_is_spelled() -> None:
    ip_aliases.cache_clear()
    workstation = ("192.0.2.10", "2001:db8::10", "2001:0db8:0:0:0:0:0:10")

    assert {alias_address(a) for a in workstation} == {"🍏"}
    assert endpoint_cell("192.0.2.10", 443, 24) == _edge("🍏", "📃🔒")
    assert endpoint_cell("192.0.2.191", 443, 24) == _edge("🏠191", "📃🔒")
    assert endpoint_cell("2001:db8:100::77aa", 443, 24) == _edge("🏢:77aa", "📃🔒")


def test_invalid_network_entry_warns_once_and_the_rest_still_works(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "ip_aliases.toml").write_text(
        '[networks]\n"bad/56" = "💥"\n"10.0.0.0/16" = "🏠"\n', encoding="utf-8"
    )
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    ip_aliases.cache_clear()

    assert alias_address("10.0.2.3") == "🏠2.3"
    assert capsys.readouterr().err.count("warning: ip aliases network ignored") == 1
    ip_aliases.cache_clear()


def test_ipv6_cidr(monkeypatch: pytest.MonkeyPatch) -> None:
    _aliases(monkeypatch, {}, {}, {"2001:db8::/32": "🐙"})

    assert alias_address("2001:db8:1::7") == "🐙"
    assert alias_address("2001:db9::7") == "2001:db9::7"
    assert endpoint_cell("2001:db8::7", 53, 24) == _edge("🐙", "📇")


@pytest.mark.parametrize("text", ["not-an-ip", "1.2.3", "[::1]", " "])
def test_unparsable_address_text_stays_plain(monkeypatch: pytest.MonkeyPatch, text: str) -> None:
    _aliases(monkeypatch, {}, {}, {"0.0.0.0/0": "🐙"})

    assert alias_address(text) == text


def test_invalid_cidr_entry_warns_once_and_the_rest_still_works(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "ip_aliases.toml").write_text(
        '[cidrs]\n"300.1.1.0/24" = "💥"\n"140.82.112.0/20" = "🐙"\n', encoding="utf-8"
    )
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    ip_aliases.cache_clear()

    assert alias_address("140.82.112.4") == "🐙"
    assert alias_address("300.1.1.1") == "300.1.1.1"
    assert capsys.readouterr().err.count("warning: ip aliases cidr ignored") == 1
    ip_aliases.cache_clear()


_NETWORK_CASES = [
    ("198.51.100.9", "🏢9"),  # network keeps the host part
    ("198.51.100.200", "🏢200"),
    ("10.1.2.3", "10.1.2.3"),  # unlisted private address stays plain
    ("2001:db8:100::7", "🏢:0007"),
    ("198.18.0.5", "🌍"),  # cidr replaces the whole address
    ("192.0.2.150", "🏠150"),  # string prefix still applies
]
_HOST_CASES = [
    ("192.0.2.1", "🌐"),  # exact host beats the prefix
    ("192.0.2.2", "🔗2"),
    ("192.0.2.10", "🍏"),
    ("1.1.1.1", "🟠"),
]


@pytest.mark.parametrize(("address", "shown"), _NETWORK_CASES + _HOST_CASES)
def test_shipped_networks_and_hosts_render_and_keep_24_cells(address: str, shown: str) -> None:
    ip_aliases.cache_clear()

    assert alias_address(address) == shown
    assert {cell_len(pad(endpoint_cell(address, p, 24), 24)) for p in (0, 53, 443, 49153)} == {24}


def test_every_shipped_address_emoji_is_a_two_cell_glyph_with_a_name() -> None:
    ip_aliases.cache_clear()
    hosts, cidrs, prefixes, kept = ip_aliases()
    used = set(hosts.values()) | set(prefixes.values())
    used |= {e for _, e in cidrs} | {e for _, e in kept}
    names = flowline._load_table("ip_aliases.toml", "names", "names")

    assert len(used) > 8
    bases = {e.rstrip("0123456789") for e in used}
    assert all(cell_len(e) in (2, 4) and "️" not in e for e in bases)
    assert bases <= set(names) | set(flowline._load_table("port_emoji.toml", "names", "names"))


_OWNER_CASES = [
    ("1.0.0.1", "🟠"),
    ("8.8.4.4", "🎨"),
    ("140.82.112.9", "🐙"),
    ("198.19.0.1", "🌍"),
    ("2001:db8:200::9", "🌍"),
]


@pytest.mark.parametrize(("address", "emoji"), _OWNER_CASES)
def test_registered_owner_blocks_show_the_owner_emoji(address: str, emoji: str) -> None:
    ip_aliases.cache_clear()

    assert alias_address(address) == emoji
    assert endpoint_cell(address, 443, 24) == _edge(emoji, "📃🔒")
    assert {cell_len(pad(endpoint_cell(address, p, 24), 24)) for p in (0, 53, 443, 49153)} == {24}


def test_documentation_and_neighbour_addresses_stay_unmapped() -> None:
    ip_aliases.cache_clear()
    plain = (
        "203.0.113.8",
        "2001:db8::1",
        "8.8.9.1",
        "16.255.255.255",
        "35.152.0.1",
    )

    assert all(alias_address(a) == a for a in plain)


def _reference(text: str) -> str:
    """The linear lookup: hosts, then the longest matching network, then string prefixes."""
    hosts, cidrs, prefixes, kept = ip_aliases()
    bare = text.partition("%")[0]
    if bare in hosts:
        return hosts[bare]
    try:
        parsed = ipaddress.ip_address(bare)
    except ValueError:
        parsed = None
    if parsed is not None:
        for key, emoji in hosts.items():
            try:
                same = ipaddress.ip_address(key).compressed == parsed.compressed
            except ValueError:
                same = False
            if same:
                return emoji
        found = [(n, e, False) for n, e in cidrs if parsed in n]
        found += [(n, e, True) for n, e in kept if parsed in n]
        if found:
            network, emoji, keep = max(found, key=lambda item: item[0].prefixlen)
            if not keep:
                return emoji
            if parsed.version == 6:
                return f"{emoji}:{int(parsed) & 0xFFFF:04x}"
            octets = str(type(parsed)(int(parsed) & int(network.hostmask))).split(".")
            while len(octets) > 1 and octets[0] == "0":
                octets.pop(0)
            return f"{emoji}{'.'.join(octets)}"
    for prefix in sorted(prefixes, key=len, reverse=True):
        if text.startswith(prefix) and text[len(prefix) : len(prefix) + 1] in {".", ":"}:
            return prefixes[prefix] + text[len(prefix) :].removeprefix(".")
    return text


def test_indexed_lookup_matches_the_linear_reference() -> None:
    ip_aliases.cache_clear()
    hosts, cidrs, _, kept = ip_aliases()
    rng = random.Random(7)  # noqa: S311
    samples = [str(ipaddress.IPv4Address(rng.getrandbits(32))) for _ in range(2500)]
    samples += [str(ipaddress.IPv6Address(rng.getrandbits(128))) for _ in range(1000)]
    networks = [n for n, _ in (*cidrs, *kept)]
    for network in networks:
        low, high = int(network.network_address), int(network.broadcast_address)
        top = (1 << (32 if network.version == 4 else 128)) - 1
        make = ipaddress.IPv4Address if network.version == 4 else ipaddress.IPv6Address
        for number in (low - 1, low, high, high + 1, rng.randint(low, high)):
            if 0 <= number <= top:
                samples.append(str(make(number)))
    samples += [*hosts, "fe80::1%en0", "::ffff:17.1.1.1", "192.0.2.141", "not-an-ip", ""]

    assert len(networks) > 5
    assert all(alias_address(a) == _reference(a) for a in samples)


@pytest.mark.parametrize(
    ("flags", "shown"),
    [(2, "🌱"), (6, "⛔"), (18, "🤝"), (27, "🏁"), (3, "SF"), (22, "SAR"), (63, "SAFRPU")],
)
def test_an_exact_flag_set_is_one_emoji_and_any_other_set_keeps_its_letters(
    flags: int, shown: str
) -> None:
    assert flags_cell(flags, 6) == shown
    assert flags_cell(flags, 17) == ""


def test_flag_emoji_are_single_code_points_two_cells_wide_and_unique() -> None:
    emoji = list(flowline.FLAG_EMOJI.values())
    assert len(set(emoji)) == 4
    for symbol in emoji:
        assert len(symbol) == 1 and cell_len(symbol) == 2
    others = set(flowline.port_emoji().values()) | set(flowline.vantage_points().values())
    hosts, cidrs, prefixes, kept = flowline.ip_aliases()
    others |= set(hosts.values()) | set(prefixes.values())
    others |= {e for _, e in cidrs} | {e for _, e in kept}
    others |= set(flowline.PROTOCOL_GLYPHS.values()) | set(flowline.ACTION_GLYPHS.values())
    others |= set(flowline.DIRECTION_GLYPHS.values()) | {flowline.INTERFACE_GLYPH}
    assert not set(emoji) & others


def test_flag_emoji_lines_keep_the_columns_of_letter_lines() -> None:
    header = _formatter().header()
    lines = _lines(*(_row(tcp_flags=flags) for flags in (2, 6, 18, 27, 22)))
    for line in lines:
        assert cell_len(line[: line.index("0001")]) == cell_len(header[: header.index("VP")])
