"""One line per metric datapoint, for ``metrics values`` and ``metrics latest`` with ``-f table``.

Fixed widths for every column but the last, ``attrs``, which takes the
remaining terminal width. A header prints unless following.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime
from typing import ClassVar

from clickhouse_tool.core.config import LayoutWidths
from clickhouse_tool.core.humanize import humanize_number
from clickhouse_tool.core.models import RowSet
from clickhouse_tool.formatters.cells import cut, host_cell, pad, service_cell, shorten, visible_len
from clickhouse_tool.formatters.table import _render_timestamp

METRIC_WIDTH, KIND_WIDTH, UNIT_WIDTH, VALUE_WIDTH, ATTR_VALUE_WIDTH = 36, 5, 8, 10, 24
_MIN_ATTRS_ROOM = 8
_HEADS = ("ts", "host", "service", "metric", "kind", "unit")


def attrs_cell(attrs: object) -> str:
    """Attributes as sorted ``key=value`` pairs, each value cut to :data:`ATTR_VALUE_WIDTH`."""
    if not isinstance(attrs, dict):
        return ""
    return " ".join(f"{key}={cut(str(attrs[key]), ATTR_VALUE_WIDTH)}" for key in sorted(attrs))


class MetricLineFormatter:
    """Renders ``metrics values`` and ``metrics latest`` rows as aligned lines."""

    streaming: ClassVar[bool] = False

    def __init__(
        self,
        *,
        follow: bool = False,
        decimals: int = 2,
        ts_decimals: int = 0,
        ts_precision: str = "s",
        widths: LayoutWidths | None = None,
        terminal_width: int | None = None,
        rate: bool = False,
    ) -> None:
        self._follow = follow
        self._decimals = decimals
        self._ts_decimals = ts_decimals
        self._ts_precision = ts_precision
        self._widths = widths or LayoutWidths()
        self._terminal_width = terminal_width
        self._value_head = "rate" if rate else "value"
        self._ts_width = len(_render_timestamp(datetime(2000, 1, 1), ts_decimals, ts_precision))

    def format(self, rows: RowSet) -> Iterator[str]:
        names = [column.name for column in rows.columns]
        if not names:
            return
        has_attrs = "attrs" in names
        if not self._follow:
            yield self._line((*_HEADS, self._value_head), "attrs" if has_attrs else "")
        for row in rows.rows:
            values = dict(zip(names, row, strict=True))
            yield self._line(
                self._cells(values), attrs_cell(values.get("attrs")) if has_attrs else ""
            )

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:
        for block in blocks:
            yield from self.format(block)

    def _cells(self, values: dict[str, object]) -> tuple[str, ...]:
        ts = values.get("ts")
        ts_text = (
            _render_timestamp(ts, self._ts_decimals, self._ts_precision)
            if isinstance(ts, datetime)
            else str(ts)
        )
        value = values.get("value")
        value_text = (
            humanize_number(value, decimals=self._decimals)
            if isinstance(value, (int, float))
            else str(value)
        )
        return (
            ts_text,
            host_cell(str(values.get("host", "")), self._widths.host),
            service_cell(str(values.get("service", "")), self._widths.service),
            shorten(str(values.get("metric", "")), METRIC_WIDTH, head=4),
            str(values.get("kind", "")),
            cut(str(values.get("unit", "")), UNIT_WIDTH),
            value_text,
        )

    def _line(self, cells: tuple[str, ...], attrs: str) -> str:
        sizes = (
            self._ts_width,
            self._widths.host,
            self._widths.service,
            METRIC_WIDTH,
            KIND_WIDTH,
            UNIT_WIDTH,
            VALUE_WIDTH,
        )
        prefix = " ".join(pad(cell or "-", size) for cell, size in zip(cells, sizes, strict=True))
        if not attrs:
            return prefix.rstrip()
        if self._terminal_width is not None:
            room = max(self._terminal_width - visible_len(prefix) - 1, _MIN_ATTRS_ROOM)
            attrs = cut(attrs, room)
        return f"{prefix} {attrs}"
