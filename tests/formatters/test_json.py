"""Tests for the JSON formatter."""

import datetime
import json
from collections.abc import Callable

import pytest

from clickhouse_tool.core.models import ColumnMeta, RowSet
from clickhouse_tool.formatters.json import JsonFormatter, unique_names

pytestmark = pytest.mark.unit

_MakeRowset = Callable[[list[str], list[tuple[object, ...]]], RowSet]


def test_zero_row_result_emits_empty_array(empty_rowset: RowSet) -> None:
    formatter = JsonFormatter()
    (line,) = formatter.format(empty_rowset)
    assert json.loads(line) == []


def test_nested_map_column_serializes_as_object_with_keys_preserved(
    make_rowset: _MakeRowset,
) -> None:
    rows = make_rowset(
        ["resource"],
        [({"service.name": "api", 'has"quote': "v"},)],
    )
    formatter = JsonFormatter()
    (line,) = formatter.format(rows)
    decoded = json.loads(line)
    assert decoded == [{"resource": {"service.name": "api", 'has"quote': "v"}}]


def test_body_value_is_never_truncated(make_rowset: _MakeRowset) -> None:
    huge = "x" * 10_000
    rows = make_rowset(["Body"], [(huge,)])
    formatter = JsonFormatter()
    (line,) = formatter.format(rows)
    assert json.loads(line) == [{"Body": huge}]


def test_null_value_serializes_as_json_null(make_rowset: _MakeRowset) -> None:
    rows = make_rowset(["v"], [(None,)])
    formatter = JsonFormatter()
    (line,) = formatter.format(rows)
    assert json.loads(line) == [{"v": None}]


def test_datetime_value_serializes_via_isoformat(make_rowset: _MakeRowset) -> None:
    ts = datetime.datetime(2026, 1, 2, 3, 4, 5)
    rows = make_rowset(["ts"], [(ts,)])
    formatter = JsonFormatter()
    (line,) = formatter.format(rows)
    assert json.loads(line) == [{"ts": "2026-01-02 03:04:05"}]


def test_list_valued_column_serializes_as_json_array(make_rowset: _MakeRowset) -> None:
    rows = make_rowset(["tags"], [(["a", "b"],)])
    formatter = JsonFormatter()
    (line,) = formatter.format(rows)
    assert json.loads(line) == [{"tags": ["a", "b"]}]


def test_streaming_flag_is_false() -> None:
    assert JsonFormatter.streaming is False


def test_format_stream_delegates_to_format_per_block(make_rowset: _MakeRowset) -> None:
    formatter = JsonFormatter()
    block = make_rowset(["n"], [("only",)])
    lines = list(formatter.format_stream(iter([block])))
    assert json.loads(lines[0]) == [{"n": "only"}]


def test_date_decimal_uuid_and_ip_values_serialise_as_strings() -> None:
    from datetime import date
    from decimal import Decimal
    from ipaddress import ip_address
    from uuid import UUID

    from clickhouse_tool.formatters.json import json_value

    assert json_value(date(2026, 11, 6)) == "2026-11-06"
    assert json_value(Decimal("1.50")) == "1.50"
    assert (
        json_value(UUID("12345678-1234-5678-1234-567812345678"))
        == "12345678-1234-5678-1234-567812345678"
    )
    assert json_value(ip_address("203.0.113.1")) == "203.0.113.1"


def test_a_repeated_column_name_keeps_every_column() -> None:
    columns = tuple(ColumnMeta(name=n, ch_type="") for n in ("a", "a"))
    rows = RowSet(columns=columns, rows=((1, 2),), row_count=1)

    assert json.loads(next(JsonFormatter().format(rows))) == [{"a": 1, "a_2": 2}]
    assert unique_names(["x", "x", "x_2", "x"]) == ["x", "x_3", "x_2", "x_4"]
