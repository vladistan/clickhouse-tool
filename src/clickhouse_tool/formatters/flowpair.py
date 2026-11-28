"""Merges a flow and its reverse into one ``flows`` table line.

:class:`FlowPairer` matches rows; two formatters print the result, one matching live and one
printing pairs matched upstream.
"""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import ClassVar

from clickhouse_tool.core import tracing
from clickhouse_tool.core.models import RowSet
from clickhouse_tool.formatters.flowline import _PORTLESS, FlowLineFormatter

DEFAULT_PAIR_WINDOW_S = 60.0
# Follow mode: wall seconds a flow waits for its reverse, and how long printed flows are kept.
DEFAULT_HOLD_S = 15.0
DEFAULT_REMEMBER_S = 60.0
# Printed flows kept at most, whatever their age.
MAX_REMEMBERED = 20000

_Key = tuple[object, object, int, object, int]
_SUMMED = ("adjusted_packets", "adjusted_bytes")
# Values key holding the number of records merged into a side.
RECORDS = "records"


@dataclass(eq=False)
class _Side:
    """One direction of a line: its values, start-time range, tag and merged record count."""

    values: dict[str, object]
    start: float
    key: _Key
    tag: object
    last: float = 0.0
    records: int = 1

    def __post_init__(self) -> None:
        self.last = self.start

    def absorb(self, values: dict[str, object], start: float) -> None:
        """Add a repeat of this side: sum packets and bytes, OR the flags, widen the start range."""
        if self.records == 1:
            self.values = dict(self.values)
        for name in _SUMMED:
            self.values[name] = _plus(self.values.get(name), values.get(name))
        flags = _plus(self.values.get("tcp_flags"), None, values.get("tcp_flags"), op="or")
        if flags is not None:
            self.values["tcp_flags"] = flags
        if start < self.start:
            self.start = start
            self.values["ts"] = values["ts"]
        self.last = max(self.last, start)
        self.records += 1
        self.values[RECORDS] = self.records


@dataclass(eq=False)
class _Slot:
    """One output line: a flow, its reverse once found, and whether it may print."""

    front: _Side | None
    since: float
    values: dict[str, object]
    tag: object = None
    back: _Side | None = None
    ready: bool = False
    repeat: bool = False


@dataclass(eq=False)
class _Printed:
    """A line already printed, kept so a late reverse or an exporter repeat can find it."""

    front: _Side
    back: _Side | None
    at: float
    gone: bool = False


@dataclass(eq=False)
class Pairing:
    """One output line: the flow, its reverse if any, and the tags each came with.

    ``repeat`` marks a lone line that repeats a flow printed earlier.
    """

    values: dict[str, object]
    back: dict[str, object] | None
    tag: object
    back_tag: object
    repeat: bool = False


def _plus(left: object, right: object, extra: object = None, *, op: str = "add") -> object:
    """Sum, or bitwise OR with ``op="or"``, of the numbers that are not ``None``."""
    parts = [x for x in (left, right, extra) if x is not None]
    if not parts:
        return None
    if op == "or":
        flags = 0
        for part in parts:
            flags |= int(part)  # type: ignore[call-overload]
        return flags
    return sum(parts)  # type: ignore[arg-type]


def _start_epoch(values: dict[str, object]) -> float | None:
    try:
        return datetime.fromisoformat(str(values["ts"])).replace(tzinfo=UTC).timestamp()
    except (KeyError, ValueError):
        return None


def _keys(values: dict[str, object]) -> tuple[_Key, _Key] | None:
    """The flow's key and its reverse's key; ``None`` when the flow has no endpoints."""
    protocol, src, dst = values.get("protocol"), values.get("srcaddr"), values.get("dstaddr")
    if protocol is None or not src or not dst:
        return None
    portless = protocol in _PORTLESS
    sport = 0 if portless else int(values.get("srcport") or 0)  # type: ignore[call-overload]
    dport = 0 if portless else int(values.get("dstport") or 0)  # type: ignore[call-overload]
    return (protocol, src, sport, dst, dport), (protocol, dst, dport, src, sport)


class FlowPairer:
    """Holds flows, sums repeats of a 5-tuple, pairs each with its reverse.

    Repeats and pairs lie within ``window_s`` of start time; ``hold_s`` delays by wall time.
    ``remember_s`` keeps printed flows for late reverses and repeats.
    """

    def __init__(
        self,
        *,
        window_s: float = DEFAULT_PAIR_WINDOW_S,
        descending: bool = False,
        hold_s: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        collapse: bool = False,
        pair: bool = True,
        remember_s: float = 0.0,
    ) -> None:
        self._window = window_s
        self._descending = descending
        self._hold = hold_s
        self._clock = clock
        self._collapse = collapse
        self._pair = pair
        self._remember = remember_s
        self._printed: deque[_Printed] = deque()
        self._memory: dict[_Key, list[_Printed]] = {}
        self._slots: deque[_Slot] = deque()
        self._pending: deque[_Slot] = deque()
        self._waiting: dict[_Key, list[_Slot]] = {}
        self._open: dict[_Key, list[_Slot]] = {}
        self._mark: float | None = None

    @property
    def waiting(self) -> int:
        """Flows held for a reverse."""
        return len(self._pending)

    @property
    def collapses(self) -> bool:
        return self._collapse

    def add(
        self, values: dict[str, object], tag: object = None, *, start: float | None = None
    ) -> None:
        """Take one flow; it joins a held repeat, merges with a waiting reverse or waits.

        ``start`` is the flow's epoch start time; it defaults to the ``ts`` text read as UTC.
        """
        if start is None:
            start = _start_epoch(values)
        keys = _keys(values) if start is not None else None
        if keys is None or start is None:
            self._slots.append(_Slot(None, self._clock(), values, tag, ready=True))
            return
        key, reverse = keys
        if self._collapse and self._repeat(key, values, start):
            self.advance(start)
            return
        side = _Side(values, start, key, tag)
        slot = _Slot(side, self._clock(), values, tag)
        pairable = self._pair and key != reverse
        mate = self._take_mate(reverse, start) if pairable else None
        if mate is not None and mate.front is not None:
            self._index(mate, side)
            if start < mate.front.start:
                mate.front, side = side, mate.front
            mate.back, mate.ready = side, True
            self.advance(start)
            return
        if self._remember:
            self._prune()
            slot.repeat = self._collapse and self._printed_near(key, start) is not None
            if pairable and not slot.repeat and self._pair_late(reverse, side, start):
                return
        self._slots.append(slot)
        self._index(slot, side)
        if pairable:
            self._pending.append(slot)
            self._waiting.setdefault(key, []).append(slot)
        else:
            slot.ready = True
        self.advance(start)

    def _printed_near(self, key: _Key, start: float) -> _Printed | None:
        """A printed flow of the same 5-tuple within the window of ``start``."""
        for entry in self._memory.get(key, ()):
            for side in (entry.front, entry.back):
                if side is not None and side.key == key and abs(side.last - start) <= self._window:
                    return entry
        return None

    def _pair_late(self, reverse: _Key, side: _Side, start: float) -> bool:
        """Pair ``side`` with a flow printed alone earlier; ``False`` when there is none."""
        for entry in self._memory.get(reverse, ()):
            front = entry.front
            if (
                entry.back is None
                and front.key == reverse
                and abs(front.last - start) <= self._window
            ):
                self._forget(entry)
                slot = _Slot(front, self._clock(), front.values, front.tag, back=side, ready=True)
                self._slots.append(slot)
                self._index(slot, front)
                self._index(slot, side)
                self.advance(start)
                return True
        return False

    def _remember_line(self, slot: _Slot) -> None:
        if not self._remember or slot.front is None:
            return
        entry = _Printed(slot.front, slot.back, self._clock())
        self._printed.append(entry)
        for side in (slot.front, slot.back):
            if side is not None:
                self._memory.setdefault(side.key, []).append(entry)

    def _forget(self, entry: _Printed) -> None:
        if entry.gone:
            return
        entry.gone = True
        for side in (entry.front, entry.back):
            if side is not None and side.key in self._memory:
                held = self._memory[side.key]
                if entry in held:
                    held.remove(entry)
                if not held:
                    del self._memory[side.key]

    def _prune(self) -> None:
        """Forget printed flows older than ``remember_s``, and the oldest beyond the cap."""
        limit = self._clock() - self._remember
        while self._printed and (
            self._printed[0].at < limit or len(self._printed) > MAX_REMEMBERED
        ):
            self._forget(self._printed.popleft())

    def _index(self, slot: _Slot, side: _Side) -> None:
        if self._collapse:
            self._open.setdefault(side.key, []).append(slot)

    def _repeat(self, key: _Key, values: dict[str, object], start: float) -> bool:
        """Fold the flow into a held side of the same 5-tuple; ``False`` when none is near."""
        for slot in self._open.get(key, ()):
            for side in (slot.front, slot.back):
                if side is not None and side.key == key and abs(side.last - start) <= self._window:
                    side.absorb(values, start)
                    return True
        return False

    def idle(self) -> list[Pairing]:
        """The lines of flows that waited ``hold_s`` seconds of wall time, and what they release."""
        if self._hold is None:
            return self.drain()
        limit = self._clock() - self._hold
        while self._pending and self._pending[0].since <= limit:
            self._release(self._pending.popleft())
        return self.drain()

    def flush(self) -> list[Pairing]:
        """Every waiting flow alone."""
        while self._pending:
            self._release(self._pending.popleft())
        return self.drain(force=True)

    def _take_mate(self, reverse: _Key, start: float) -> _Slot | None:
        waiting = self._waiting.get(reverse)
        if not waiting:
            return None
        for index, slot in enumerate(waiting):
            if slot.front is not None and abs(slot.front.last - start) <= self._window:
                del waiting[index]
                if not waiting:
                    del self._waiting[reverse]
                return slot
        return None

    def advance(self, start: float) -> None:
        """Move the start-time mark and release the flows that fell out of its window.

        A caller that has seen every flow up to a start time can pass that time, with no row.
        """
        if self._hold is not None:
            return
        newer = self._mark is None or (
            start < self._mark if self._descending else start > self._mark
        )
        if newer:
            self._mark = start
        mark = self._mark
        while self._pending and mark is not None:
            head = self._pending[0]
            head_start = head.front.last if head.front is not None else None
            behind = (
                head_start is None
                or (head_start - mark if self._descending else mark - head_start) > self._window
            )
            if not (head.ready or behind):
                break
            self._release(self._pending.popleft())

    def _release(self, slot: _Slot) -> None:
        """Let a waiting flow print; a pair is already ready and not in the lookup."""
        if slot.ready:
            return
        slot.ready = True
        key = slot.front.key if slot.front is not None else None
        waiting = self._waiting.get(key) if key else None
        if waiting and slot in waiting:
            waiting.remove(slot)
            if not waiting and key is not None:
                del self._waiting[key]

    def drain(self, *, force: bool = False) -> list[Pairing]:
        """The lines that may print now, oldest first."""
        out = []
        if self._remember:
            self._prune()
        limit = None if force or self._hold is None else self._clock() - self._hold
        while self._slots and self._slots[0].ready:
            if limit is not None and self._slots[0].since > limit:
                break
            slot = self._slots.popleft()
            for side in (slot.front, slot.back):
                if side is not None and self._collapse:
                    held = self._open.get(side.key, [])
                    if slot in held:
                        held.remove(slot)
                    if not held:
                        self._open.pop(side.key, None)
            if slot.front is None:
                out.append(Pairing(slot.values, None, slot.tag, None))
                continue
            self._remember_line(slot)
            back = slot.back
            out.append(
                Pairing(
                    slot.front.values,
                    back.values if back else None,
                    slot.front.tag,
                    back.tag if back else None,
                    slot.repeat and back is None,
                )
            )
        return out


class PairingFlowFormatter:
    """Wraps :class:`FlowLineFormatter`; a flow and its reverse print as one line, repeats summed.

    The arguments are those of :class:`FlowPairer`.
    """

    streaming: ClassVar[bool] = False

    def __init__(
        self,
        inner: FlowLineFormatter,
        *,
        window_s: float = DEFAULT_PAIR_WINDOW_S,
        descending: bool = False,
        hold_s: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        collapse: bool = False,
        pair: bool = True,
        remember_s: float = 0.0,
    ) -> None:
        self._inner = inner
        self._window = window_s
        self._descending = descending
        self._hold = hold_s
        self._pairer = FlowPairer(
            window_s=window_s,
            descending=descending,
            hold_s=hold_s,
            clock=clock,
            collapse=collapse,
            pair=pair,
            remember_s=remember_s,
        )

    @property
    def symbols(self) -> set[str]:
        return self._inner.symbols

    def header(self) -> str:
        return self._inner.header()

    def format(self, rows: RowSet) -> Iterator[str]:
        names = [column.name for column in rows.columns]
        with tracing.span("cli.pair", rows_in=rows.row_count) as pair:
            if names:
                for row in rows.rows:
                    self._pairer.add(dict(zip(names, row, strict=True)))
            pairings = self._pairer.drain()
            pair.data("rows_out", len(pairings))
            pair.data("held", self._pairer.waiting)
        return iter(self._lines(pairings))

    @property
    def waiting(self) -> int:
        """Flows held for a reverse."""
        return self._pairer.waiting

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:
        for block in blocks:
            yield from self.format(block)

    def idle(self) -> Iterator[str]:
        """Print the flows that waited ``hold_s`` seconds of wall time, and what they release."""
        return iter(self._lines(self._pairer.idle()))

    def flush(self) -> Iterator[str]:
        """Print every waiting flow alone."""
        return iter(self._lines(self._pairer.flush()))

    def _lines(self, pairings: list[Pairing]) -> list[str]:
        return [self._inner.render(p.values, p.back, repeat=p.repeat) for p in pairings]


class PairedLineFormatter:
    """Wraps :class:`FlowLineFormatter` for rows paired upstream.

    A chunk of one row is a flow; a chunk of two rows is a flow and its reverse.
    """

    streaming: ClassVar[bool] = False

    def __init__(self, inner: FlowLineFormatter) -> None:
        self._inner = inner

    @property
    def symbols(self) -> set[str]:
        return self._inner.symbols

    def header(self) -> str:
        return self._inner.header()

    def format(self, rows: RowSet) -> Iterator[str]:
        names = [column.name for column in rows.columns]
        if not names or not rows.rows:
            return iter(())
        first, *rest = (dict(zip(names, row, strict=True)) for row in rows.rows)
        return iter([self._inner.render(first, rest[0] if rest else None)])

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:
        for block in blocks:
            yield from self.format(block)
