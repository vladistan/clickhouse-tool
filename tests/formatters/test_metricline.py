"""Tests for the one-line metric datapoint layout."""

from __future__ import annotations

from datetime import datetime

import pytest

from clickhouse_tool.core.models import ColumnMeta, RowSet
from clickhouse_tool.formatters.cells import visible_len
from clickhouse_tool.formatters.metricline import MetricLineFormatter, attrs_cell

pytestmark = pytest.mark.unit

_COLUMNS = ("ts", "host", "service", "metric", "kind", "unit", "value", "attrs")


def _rows(*rows: tuple[object, ...], columns: tuple[str, ...] = _COLUMNS) -> RowSet:
    return RowSet(
        columns=tuple(ColumnMeta(name=c, ch_type="") for c in columns),
        rows=rows,
        row_count=len(rows),
    )


_ROW = (
    datetime(2026, 1, 1, 12, 0, 5),
    "fw7.example.net",
    "otelcol.service",
    "system.cpu.time",
    "sum",
    "s",
    12.5,
    {"state": "idle", "cpu": "cpu0"},
)


def test_attrs_cell_sorts_keys_and_cuts_each_value() -> None:
    cell = attrs_cell({"b": "x" * 40, "a": "1"})

    assert cell == f"a=1 b={'x' * 22}.."


def test_attrs_cell_is_blank_for_a_missing_map() -> None:
    assert attrs_cell(None) == ""


def test_line_has_every_column_with_attributes_last() -> None:
    lines = list(MetricLineFormatter().format(_rows(_ROW)))

    header, line = lines
    assert header.split()[:7] == ["ts", "host", "service", "metric", "kind", "unit", "value"]
    assert header.rstrip().endswith("attrs")
    assert line.startswith("2026-01-01 12:00:05 fw7 ")
    assert "otelcol " in line
    assert "system.cpu.time" in line
    assert line.endswith("cpu=cpu0 state=idle")


def test_follow_mode_prints_no_header() -> None:
    lines = list(MetricLineFormatter(follow=True).format(_rows(_ROW)))

    assert len(lines) == 1


def test_without_attrs_column_the_line_ends_at_the_value() -> None:
    columns = _COLUMNS[:-1]
    lines = list(MetricLineFormatter().format(_rows(_ROW[:-1], columns=columns)))

    assert "cpu=" not in lines[1]
    assert lines[1].endswith("12.5")


def test_attributes_fill_only_the_remaining_terminal_width() -> None:
    row = (*_ROW[:-1], {f"key{i}": "value" for i in range(20)})

    line = list(MetricLineFormatter(terminal_width=160).format(_rows(row)))[1]

    assert visible_len(line) <= 160
    assert line.endswith("..")


def test_long_metric_name_keeps_its_tail() -> None:
    row = (*_ROW[:3], "k8s.node.filesystem.capacity.bytes.total.used", *_ROW[4:])

    line = list(MetricLineFormatter().format(_rows(row)))[1]

    assert "k8s." in line
    assert "total.used" in line


def test_empty_host_and_unit_render_as_dash() -> None:
    row: tuple[object, ...] = (_ROW[0], "", _ROW[2], _ROW[3], _ROW[4], "", _ROW[6], {})

    line = list(MetricLineFormatter().format(_rows(row)))[1]

    assert line.split()[2:4] == ["-", "otelcol"]
    assert " - " in line


def test_empty_rowset_with_no_columns_prints_nothing() -> None:
    assert list(MetricLineFormatter().format(RowSet(columns=(), rows=(), row_count=0))) == []


def test_stream_formats_each_block() -> None:
    lines = list(MetricLineFormatter(follow=True).format_stream(iter([_rows(_ROW), _rows(_ROW)])))

    assert len(lines) == 2


def test_rate_mode_heads_the_last_column_rate() -> None:
    header = next(iter(MetricLineFormatter(rate=True).format(_rows(_ROW))))

    assert header.split()[6] == "rate"


def test_default_mode_heads_the_last_column_value() -> None:
    header = next(iter(MetricLineFormatter().format(_rows(_ROW))))

    assert header.split()[6] == "value"
