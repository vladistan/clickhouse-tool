"""One fixed-width line per network flow, for ``flows -f table``.

Every column but the last has a fixed width and the numbers align right.
The size is one bar glyph, or two for a merged pair.
:meth:`FlowLineFormatter.header` gives the header.
"""

from __future__ import annotations

import ipaddress
import math
import os
import random
import re
import shutil
import sys
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from typing import ClassVar

from rich.cells import cell_len

from clickhouse_tool.core.models import RowSet
from clickhouse_tool.formatters.cells import ELLIPSIS, bold, cut, dim, pad, time_cell, visible_len
from clickhouse_tool.formatters.logline import _now
from clickhouse_tool.formatters.tables import ACCOUNT_FILE, IP_FILE, PORT_FILE, VP_FILE, read_merged
from clickhouse_tool.query.predicates import PROTOCOLS

# (upper bound in bytes, glyph); classes follow the lab flow-size histogram: 77% of flows are
# under 1 KB, the flows of 1 MB and up carry 87% of the bytes.
SIZE_CLASSES = ((1_000, "."), (10_000, "▂"), (1_000_000, "▅"), (math.inf, "█"))
# One glyph per protocol: narrow (East Asian Width N), never an emoji, so each is 1 cell wide.
PROTOCOL_GLYPHS = {
    PROTOCOLS["tcp"]: "⇄",
    PROTOCOLS["udp"]: "⇢",
    PROTOCOLS["icmp"]: "⊚",
    PROTOCOLS["icmp6"]: "◉",
}
UNKNOWN_PROTOCOL = "?"
TIME_WIDTH, ENDPOINT_WIDTH, ARROW, PROTO_WIDTH = 8, 24, "->", 1
SIZE_WIDTH, PACKETS_WIDTH, FLAGS_WIDTH = 2, 9, 9
PAIRED_ARROW = "⇄"
# Takes the arrow cell of a lone line that repeats a flow printed earlier.
REPEAT_MARK = "🔁"
GAP = "  "
VP_WIDTH = 4
_VP_FILE, _PORT_FILE, _IP_FILE, _ACCOUNT_FILE = VP_FILE, PORT_FILE, IP_FILE, ACCOUNT_FILE
_TCP = PROTOCOLS["tcp"]
# ICMP "ports" hold the message type and code, and GRE and ESP have none.
_PORTLESS = frozenset(PROTOCOLS[name] for name in ("icmp", "icmp6", "gre", "esp"))
# (bit, letter) in display order: SYN ACK FIN RST PSH URG
_TCP_FLAGS = ((2, "S"), (16, "A"), (1, "F"), (4, "R"), (8, "P"), (32, "U"))
# Whole flag sets shown as one emoji (each 2 cells wide, one meaning, used nowhere else).
FLAG_EMOJI = {2: "🌱", 6: "⛔", 18: "🤝", 27: "🏁"}  # S, SR, SA, SAFP
FLAG_LEGEND = (
    "flags: 🌱=S probe  ⛔=SR refused  🤝=SA accepted  🏁=SAFP whole session  "
    "🔁=repeat of a printed flow  S=SYN A=ACK F=FIN R=RST P=PSH U=URG"
)
_Network = ipaddress.IPv4Network | ipaddress.IPv6Network
_CYAN, _YELLOW, _COLOR_OFF = "\x1b[36m", "\x1b[33m", "\x1b[39m"
_PROTOCOL_COLORS = {PROTOCOLS["tcp"]: _CYAN, PROTOCOLS["udp"]: _YELLOW}
# Cloud tail glyphs, each 2 cells wide (default emoji presentation, no variation selector).
DIRECTION_GLYPHS = {"ingress": "⇣", "egress": "⇡"}
ACTION_GLYPHS = {"ACCEPT": "⚪", "REJECT": "🚫"}  # quiet accept, loud reject
INTERFACE_GLYPH = "🔌"  # before the last 4 characters of an eni- interface id
CLOUD_WIDTH, ACCOUNT_WIDTH, GLYPH_WIDTH, ENI_PREFIX, ENI_TAIL = 3, 12, 2, "eni-", 4
# Real seconds between legends in a streaming table (once a minute).
LEGEND_INTERVAL_S = 60
LEGEND_PAIRS_PER_LINE = 8
LEGEND_MAX_LINES = 2  # sampled symbol lines; the flags line comes after them
LEGEND_FALLBACK_WIDTH = 100
_BUILTIN_LEGEND = (
    ("⇄", "tcp"), ("⇢", "udp"), ("◉", "icmp6"), ("⊚", "icmp"),
    (".", "<1K"), ("▂", "<10K"), ("▅", "<1M"), ("█", "1M+"),
    ("⚪", "accept"), ("🚫", "reject"), ("⇣", "in"), ("⇡", "out"), ("🔌", "interface"),
)  # fmt: skip


@dataclass(frozen=True, slots=True)
class FlowLayout:
    """Everything the flow line renderer needs besides the rows."""

    terminal: bool
    tz: str
    full: bool = False
    short_time_tolerance_s: int = 28800
    clock: Callable[[], datetime] | None = None


def endpoint_cell(
    address: object,
    port: object,
    width: int,
    *,
    full: bool = False,
    seen: set[str] | None = None,
) -> str:
    """``addr:port``, or ``[addr]:port`` for IPv6; a long address is cut in the middle.

    A port emoji sits at the right edge, no colon, no brackets. No address gives ``-``;
    a zero or missing port shows no port. ``seen`` gets every emoji shown.
    """
    if not address:
        return "-"
    text = alias_address(str(address))
    number = int(port) if port else 0  # type: ignore[call-overload]
    port_shown = port_emoji().get(str(number), number)
    if seen is not None:
        if text != str(address):
            note_symbol(seen, re.split(r"[.:]", text, maxsplit=1)[0])
        if number and port_shown != number:
            note_symbol(seen, str(port_shown))
    if number and port_shown != number:
        emoji_width = cell_len(str(port_shown))
        if not full and cell_len(text) > width - emoji_width - 1:
            text = _middle_cut(text, width - emoji_width - 1)
        return f"{text}{' ' * max(1, width - cell_len(text) - emoji_width)}{port_shown}"
    bracket = ":" in text and number > 0
    opener, tail = (
        ("[" if bracket else ""),
        (f"{']' if bracket else ''}:{port_shown}" if number else ""),
    )
    room = width - len(opener) - cell_len(tail)
    if not full and cell_len(text) > room:
        text = _middle_cut(text, room)
    return f"{opener}{text}{tail}"


def _middle_cut(text: str, room: int) -> str:
    """Head, ``..``, tail of ``text`` within ``room`` cells, split by whole characters."""
    head_room = (room - 1) // 2
    tail_room = room - head_room - len(ELLIPSIS)
    if tail_room <= 0:
        return cut(text, room)
    head = ""
    for char in text:
        if cell_len(head + char) > head_room:
            break
        head += char
    tail = ""
    for char in reversed(text):
        if cell_len(char + tail) > tail_room:
            break
        tail = char + tail
    return f"{head}{ELLIPSIS}{tail}"


def alias_address(text: str) -> str:
    """Exact host, else most specific network, else longest string prefix, as emoji.

    A ``[cidrs]`` network replaces the whole address, a ``[networks]`` one only its network
    bits; ``[cidrs]`` wins a tie. Matching ignores a ``%zone`` suffix.
    """
    index = _alias_index()
    bare = text.partition("%")[0]
    if bare in index.hosts:
        return index.hosts[bare]
    parsed = _parse_address(bare)
    if parsed is not None:
        version, number, compressed = parsed
        if compressed in index.canonical_hosts:
            return index.canonical_hosts[compressed]
        for length, masks, mask in index.levels[version]:
            hit = masks.get(number & mask)
            if hit is not None:
                emoji, keep = hit
                return _keep_host(number, version, length, emoji) if keep else emoji
    for prefix in index.prefixes:
        if text.startswith(prefix) and text[len(prefix) : len(prefix) + 1] in {".", ":"}:
            return index.prefix_emoji[prefix] + text[len(prefix) :].removeprefix(".")
    return text


@dataclass(frozen=True)
class _AliasIndex:
    """Lookup tables built from ``ip_aliases()``: source tables, then per-length masked-network dicts."""

    source: tuple[object, ...]
    hosts: dict[str, str]
    canonical_hosts: dict[str, str]
    prefixes: tuple[str, ...]
    prefix_emoji: dict[str, str]
    levels: dict[int, tuple[tuple[int, dict[int, tuple[str, bool]], int], ...]]


_index_cache: list[_AliasIndex] = []


def _alias_index() -> _AliasIndex:
    """The index of the current ``ip_aliases()`` tables, rebuilt only when they change."""
    tables = ip_aliases()
    if _index_cache and all(a is b for a, b in zip(_index_cache[0].source, tables, strict=True)):
        return _index_cache[0]
    hosts, cidrs, prefixes, kept = tables
    canonical: dict[str, str] = {}
    for key, emoji in hosts.items():
        if (name := _canonical(key)) is not None:
            canonical.setdefault(name, emoji)
    grouped: dict[int, dict[int, dict[int, tuple[str, bool]]]] = {4: {}, 6: {}}
    for entries, keep in ((kept, True), (cidrs, False)):  # [cidrs] last: it wins a tie
        for network, emoji in entries:
            level = grouped[network.version].setdefault(network.prefixlen, {})
            level[int(network.network_address)] = (emoji, keep)
    levels = {
        version: tuple(
            (length, grouped[version][length], int(_mask(version, length)))
            for length in sorted(grouped[version], reverse=True)
        )
        for version in grouped
    }
    index = _AliasIndex(
        tables, hosts, canonical, tuple(sorted(prefixes, key=len, reverse=True)), prefixes, levels
    )
    _index_cache[:] = [index]
    return index


def _mask(version: int, length: int) -> int:
    """The network mask of a prefix length as an integer."""
    bits = 32 if version == 4 else 128
    return ((1 << length) - 1) << (bits - length)


@lru_cache(maxsize=4096)
def _parse_address(text: str) -> tuple[int, int, str] | None:
    """Version, integer value and compressed spelling of an address; ``None`` if not one."""
    try:
        parsed = ipaddress.ip_address(text)
    except ValueError:
        return None
    return parsed.version, int(parsed), parsed.compressed


@lru_cache(maxsize=256)
def _canonical(text: str) -> str | None:
    """The compressed canonical spelling of an address, ``None`` if ``text`` is not one."""
    try:
        return ipaddress.ip_address(text).compressed
    except ValueError:
        return None


def _keep_host(number: int, version: int, length: int, emoji: str) -> str:
    """``emoji`` in place of the network bits: IPv6 keeps the last 4 hex digits, IPv4 the host octets."""
    if version == 6:
        return f"{emoji}:{number & 0xFFFF:04x}"
    host = number & ((1 << (32 - length)) - 1)
    octets = [str(host >> shift & 255) for shift in (24, 16, 8, 0)]
    while len(octets) > 1 and octets[0] == "0":
        octets.pop(0)
    return f"{emoji}{'.'.join(octets)}"


def protocol_glyph(number: object) -> str:
    """The glyph of a known protocol, ``?`` for any other number, blank for none."""
    if number is None:
        return ""
    return PROTOCOL_GLYPHS.get(int(number), UNKNOWN_PROTOCOL)  # type: ignore[call-overload]


def size_glyph(value: object) -> str:
    """The glyph of the size class of ``value`` bytes, ``-`` when missing."""
    if value is None:
        return "-"
    size = float(value)  # type: ignore[arg-type]
    return next(glyph for bound, glyph in SIZE_CLASSES if size < bound)


def packet_cell(value: object) -> str:
    """Packet count: plain below 1000, then k, M, G with one decimal only under 10."""
    if value is None:
        return "-"
    scaled = float(value)  # type: ignore[arg-type]
    if scaled < 999.5:
        return str(int(scaled + 0.5))
    for suffix in "kMG":
        scaled /= 1000
        tenths = int(scaled * 10 + 0.5)
        if tenths < 100:
            return f"{tenths / 10:.1f}{suffix}"
        if tenths < 9995 or suffix == "G":
            return f"{int(scaled + 0.5)}{suffix}"
    return ""  # pragma: no cover


def flags_cell(flags: object, protocol: object) -> str:
    """TCP flag letters in ``S A F R P U`` order, or one ``FLAG_EMOJI`` for an exact set.

    Blank for other protocols or no flags.
    """
    if not flags or protocol != _TCP:
        return ""
    if int(flags) in FLAG_EMOJI:  # type: ignore[call-overload]
        return FLAG_EMOJI[int(flags)]  # type: ignore[call-overload]
    return "".join(letter for bit, letter in _TCP_FLAGS if int(flags) & bit)  # type: ignore[call-overload]


def _load_table(
    filename: str, what: str, section: str | None = None, *, warn: bool = True
) -> dict[str, str]:
    """Key to value from a bundled TOML file, overlaid with the user's file, or one of its tables.

    Without a ``section`` only the top-level strings count, which excludes a ``[names]`` table.
    """
    data = read_merged(filename, what, warn=warn)
    if section is not None:
        data = table if isinstance(table := data.get(section), dict) else {}
    return {str(key): str(value) for key, value in data.items() if not isinstance(value, dict)}


@lru_cache(maxsize=1)
def account_names() -> dict[str, str]:
    """Cloud account id to short name, read once from the ``[accounts]`` table of ``account_names.toml``."""
    return _load_table(_ACCOUNT_FILE, "account names", "accounts")


@lru_cache(maxsize=1)
def vantage_points() -> dict[str, str]:
    """Exporter address to emoji, read once from ``vantage_points.toml``."""
    return _load_table(_VP_FILE, "vantage points")


@lru_cache(maxsize=1)
def port_emoji() -> dict[str, str]:
    """Port number to emoji, read once from ``port_emoji.toml``."""
    return _load_table(_PORT_FILE, "port emoji")


@lru_cache(maxsize=1)
def ip_aliases() -> tuple[
    dict[str, str],
    tuple[tuple[_Network, str], ...],
    dict[str, str],
    tuple[tuple[_Network, str], ...],
]:
    """Hosts, cidrs, prefixes and host-keeping networks to emoji, read once from ``ip_aliases.toml``."""
    data = read_merged(_IP_FILE, "ip aliases")
    section = {
        name: {str(k): str(v) for k, v in table.items()}
        for name in ("hosts", "cidrs", "prefixes", "networks")
        if isinstance(table := data.get(name), dict)
    }

    def parse(name: str) -> tuple[tuple[_Network, str], ...]:
        parsed: list[tuple[_Network, str]] = []
        for text, emoji in section.get(name, {}).items():
            try:
                parsed.append((ipaddress.ip_network(text), emoji))
            except ValueError as error:
                print(
                    f"warning: ip aliases {name.removesuffix('s')} ignored: {error}",
                    file=sys.stderr,
                )
        parsed.sort(key=lambda item: item[0].prefixlen, reverse=True)
        return tuple(parsed)

    return section.get("hosts", {}), parse("cidrs"), section.get("prefixes", {}), parse("networks")


def note_symbol(seen: set[str], text: str) -> None:
    """Add ``text`` to ``seen`` without trailing digits; plain ASCII is no symbol."""
    base = text.rstrip("0123456789")
    if base and not base.isascii():
        seen.add(base)


@lru_cache(maxsize=1)
def legend_names() -> dict[str, str]:
    """Symbol to name: the built-in glyphs, then the ``[names]`` of the vantage, address and port files."""
    names = dict(_BUILTIN_LEGEND)
    for filename in (_VP_FILE, _IP_FILE, _PORT_FILE):
        for emoji, name in _load_table(filename, "legend names", "names", warn=False).items():
            names.setdefault(emoji, name)
    return names


def legend_layout(pairs: Sequence[tuple[str, str]]) -> list[str]:
    """``legend:`` lines of up to 8 ``symbol=name`` pairs each."""
    step = LEGEND_PAIRS_PER_LINE
    items = [f"{symbol}={name}" for symbol, name in pairs]
    return [
        "legend: " + "  ".join(items[start : start + step]) for start in range(0, len(items), step)
    ]


def _fit(text: str, width: int) -> str:
    """``text`` within ``width`` cells, ending in ``…`` when cut."""
    if cell_len(text) <= width:
        return text
    kept = ""
    for char in text:
        if cell_len(kept + char) > width - 1:
            break
        kept += char
    return kept + "…"


class LegendTicker:
    """Every ``LEGEND_INTERVAL_S`` of ``now`` time, prints a random sample of the symbols shown since.

    Up to three lines: two of 8 sampled pairs, then the flags line. Nothing prints when no
    symbol was shown.
    """

    def __init__(
        self,
        formatter: FlowLineFormatter,
        marker: Callable[[str], None],
        now: Callable[[], float],
        rng: random.Random | None = None,
    ) -> None:
        self._formatter = formatter
        self._marker = marker
        self._now = now
        self._rng = rng or random.Random()  # noqa: S311
        self._interval = LEGEND_INTERVAL_S
        self._due = now() + self._interval

    def tick(self) -> None:
        """Print the legend when an interval has passed, then forget the symbols shown."""
        now = self._now()
        if now < self._due:
            return
        while self._due <= now:
            self._due += self._interval
        seen = self._formatter.symbols
        if not seen:
            return
        names = legend_names()
        limit = LEGEND_PAIRS_PER_LINE * LEGEND_MAX_LINES
        picked = self._rng.sample(sorted(seen), min(limit, len(seen)))
        seen.clear()
        width = shutil.get_terminal_size((LEGEND_FALLBACK_WIDTH, 24)).columns
        for line in legend_layout([(symbol, names.get(symbol, "?")) for symbol in picked]):
            self._marker(_fit(line, width))
        self._marker(_fit(FLAG_LEGEND, width))


def vantage_cell(exporter: object) -> str:
    """The exporter's emoji, else the last 4 digits of its address, else ``-``; exactly 4 cells wide."""
    address = str(exporter or "")
    shown = vantage_points().get(address) or address.replace(".", "").replace(":", "")[-VP_WIDTH:]
    kept = ""
    for char in shown or "-":
        if cell_len(kept + char) > VP_WIDTH:
            break
        kept += char
    return pad(kept, VP_WIDTH)


def interface_cell(interface: object) -> str:
    """``🔌`` and the last 4 characters of an ``eni-`` id; any other id as is, ``-`` when empty."""
    text = str(interface or "-")
    return f"{INTERFACE_GLYPH}{text[-ENI_TAIL:]}" if text.startswith(ENI_PREFIX) else text


def _right(text: str, width: int) -> str:
    return " " * max(0, width - visible_len(text)) + text


class FlowLineFormatter:
    """Renders each row of the ``flows`` line projection as one aligned line."""

    streaming: ClassVar[bool] = False

    def __init__(self, layout: FlowLayout) -> None:
        self._o = layout
        self._color = layout.terminal and not os.environ.get("NO_COLOR")
        self.symbols: set[str] = set()

    def header(self) -> str:
        """The column titles, aligned with the lines."""
        cells = (
            pad("TIME", TIME_WIDTH),
            pad("SRC", ENDPOINT_WIDTH),
            " " * len(ARROW),
            pad("DST", ENDPOINT_WIDTH),
            pad("P", PROTO_WIDTH),
            pad("S", SIZE_WIDTH),
            _right("PKTS", PACKETS_WIDTH),
            pad("FLAGS", FLAGS_WIDTH),
            f"{pad('VP', VP_WIDTH)} IF / CLOUD",
        )
        return GAP.join(cells)

    def format(self, rows: RowSet) -> Iterator[str]:
        names = [column.name for column in rows.columns]
        if not names:
            return
        now = _now(self._o.tz, self._o.clock)
        for row in rows.rows:
            yield self._line(dict(zip(names, row, strict=True)), now)

    def render(
        self,
        values: dict[str, object],
        back: dict[str, object] | None = None,
        *,
        repeat: bool = False,
    ) -> str:
        """One line for a flow, or for a flow merged with its reverse ``back``.

        ``repeat`` shows ``REPEAT_MARK`` in place of the arrow.
        """
        return self._line(values, _now(self._o.tz, self._o.clock), back, repeat)

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:
        for block in blocks:
            yield from self.format(block)

    def _line(
        self,
        values: dict[str, object],
        now: datetime,
        back: dict[str, object] | None = None,
        repeat: bool = False,
    ) -> str:
        o = self._o
        protocol = values.get("protocol")
        packets = values.get("adjusted_packets")
        when = time_cell(
            str(values.get("ts", "")),
            today=now.date(),
            short=True,
            now=now,
            tolerance_s=o.short_time_tolerance_s,
        )
        cells = (
            pad(when or "-", TIME_WIDTH),
            pad(self._endpoint(values, "src"), ENDPOINT_WIDTH),
            pad(REPEAT_MARK if repeat else PAIRED_ARROW, len(ARROW))
            if back is not None or repeat
            else ARROW,
            pad(self._endpoint(values, "dst"), ENDPOINT_WIDTH),
            pad(self._protocol(protocol), PROTO_WIDTH),
            self._sizes(values, back),
            self._packets_cell(packets, back),
            pad(self._flags(values, back), FLAGS_WIDTH),
            self._tail(values),
        )
        return GAP.join(cells).rstrip()

    def _sizes(self, values: dict[str, object], back: dict[str, object] | None) -> str:
        shown = self._size(values.get("adjusted_bytes"))
        if back is not None:
            shown += self._size(back.get("adjusted_bytes"))
        return pad(shown, SIZE_WIDTH)

    @staticmethod
    def _packets_cell(packets: object, back: dict[str, object] | None) -> str:
        """Right-aligned packets; ``out/back`` for a pair."""
        if back is None:
            return _right(packet_cell(packets), PACKETS_WIDTH)
        both = f"{packet_cell(packets)}/{packet_cell(back.get('adjusted_packets'))}"
        return _right(both, PACKETS_WIDTH)

    @staticmethod
    def _flags(values: dict[str, object], back: dict[str, object] | None) -> str:
        """TCP flags; a pair adds ``/back`` only when the back side differs."""
        protocol = values.get("protocol")
        out = flags_cell(values.get("tcp_flags"), protocol)
        if back is None:
            return out
        there = flags_cell(back.get("tcp_flags"), protocol)
        if out == there:
            return out
        return f"{out or '-'}/{there or '-'}"

    def _endpoint(self, values: dict[str, object], side: str) -> str:
        port = None if values.get("protocol") in _PORTLESS else values.get(f"{side}port")
        return endpoint_cell(
            values.get(f"{side}addr"), port, ENDPOINT_WIDTH, full=self._o.full, seen=self.symbols
        )

    def _paint(self, text: str, code: str | None) -> str:
        return f"{code}{text}{_COLOR_OFF}" if code and self._color else text

    def _size(self, value: object) -> str:
        glyph = size_glyph(value)
        if glyph != "-":
            self.symbols.add(glyph)
        if glyph == SIZE_CLASSES[0][1]:
            return dim(glyph, self._color)
        return bold(glyph, self._color) if glyph == SIZE_CLASSES[-1][1] else glyph

    def _protocol(self, number: object) -> str:
        glyph = protocol_glyph(number)
        if glyph in PROTOCOL_GLYPHS.values():
            self.symbols.add(glyph)
        color = _PROTOCOL_COLORS.get(int(number)) if glyph else None  # type: ignore[call-overload]
        return self._paint(glyph or "-", color)

    def _tail(self, values: dict[str, object]) -> str:
        """Vantage point and interfaces for a sampler row, else cloud, account, action and interface."""

        def field(key: str) -> str:
            return str(values.get(key) or "-")

        if values.get("exporter"):
            note_symbol(self.symbols, vantage_points().get(str(values["exporter"]), ""))
            interfaces = f"{field('input_interface')}→{field('output_interface')}"
            return dim(f"{vantage_cell(values['exporter'])} {interfaces}", self._color)
        account = field("account_id")
        head = (
            pad(cut(field("cloud"), CLOUD_WIDTH), CLOUD_WIDTH),
            pad(cut(account_names().get(account, account), ACCOUNT_WIDTH), ACCOUNT_WIDTH),
        )
        glyphs = (
            pad(ACTION_GLYPHS.get(field("action"), "-"), GLYPH_WIDTH),
            pad(DIRECTION_GLYPHS.get(field("flow_direction"), "-"), GLYPH_WIDTH),
        )
        where = interface_cell(values.get("interface_id") or values.get("vpc_id"))
        self.symbols.update(
            glyph
            for glyph in (
                ACTION_GLYPHS.get(field("action")),
                DIRECTION_GLYPHS.get(field("flow_direction")),
                INTERFACE_GLYPH if where.startswith(INTERFACE_GLYPH) else None,
            )
            if glyph
        )
        return (
            dim(GAP.join(head) + GAP, self._color)
            + GAP.join(glyphs)
            + GAP
            + dim(where, self._color)
        )
