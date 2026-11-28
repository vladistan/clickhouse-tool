"""Tests for the SQL of the logs replay window and its late-row count."""

from __future__ import annotations

import pytest

from clickhouse_tool.query.builder import (
    ARRIVAL_CURSOR_COLUMN,
    CURSOR_COLUMN,
    build_logs_late_count,
    build_logs_window,
)
from clickhouse_tool.query.columns import LAG_COLUMN
from clickhouse_tool.query.intents import Filters, LogsIntent

pytestmark = pytest.mark.unit

_TABLE = "otel.otel_logs"
_WINDOW = (1_800_000_000, 1_800_000_010)


def test_arrival_window_is_half_open_over_inserted_at_in_arrival_order() -> None:
    statement = build_logs_window(
        LogsIntent(filters=Filters(host="h1")), _TABLE, _WINDOW, arrival=True
    )

    assert "InsertedAt >= toDateTime(%(win_start)s) AND InsertedAt < toDateTime(%(win_end)s)" in (
        statement.sql
    )
    assert statement.sql.endswith("ORDER BY InsertedAt ASC, Timestamp ASC LIMIT %(limit)s")
    assert (statement.params["win_start"], statement.params["win_end"]) == _WINDOW
    assert "now()" not in statement.sql
    assert statement.meta["column_names"][-3:] == (LAG_COLUMN, ARRIVAL_CURSOR_COLUMN, CURSOR_COLUMN)
    assert "h1" not in statement.sql


def test_arrival_window_prunes_partitions_from_the_shifted_window_start() -> None:
    statement = build_logs_window(LogsIntent(), _TABLE, _WINDOW, arrival=True)

    assert "toDate(Timestamp) >= toDate(toDateTime(%(win_start)s)) - 1" in statement.sql
    assert "today()" not in statement.sql


def test_arrival_window_pages_after_the_tuple_cursor() -> None:
    statement = build_logs_window(
        LogsIntent(),
        _TABLE,
        _WINDOW,
        ("1800000003", "1800000001500000000"),
        arrival=True,
    )

    assert (
        "(InsertedAt, Timestamp) > "
        "(toDateTime(toUInt32(%(after_ins)s)), fromUnixTimestamp64Nano(toInt64(%(after_ts)s)))"
        in statement.sql
    )
    assert statement.params["after_ins"] == "1800000003"
    assert statement.params["after_ts"] == "1800000001500000000"


def test_event_window_is_half_open_over_timestamp_in_event_order() -> None:
    statement = build_logs_window(
        LogsIntent(), _TABLE, _WINDOW, arrival=False, has_inserted_at=True
    )

    assert "Timestamp >= toDateTime(%(win_start)s) AND Timestamp < toDateTime(%(win_end)s)" in (
        statement.sql
    )
    assert "InsertedAt >=" not in statement.sql
    assert statement.sql.endswith("ORDER BY Timestamp ASC LIMIT %(limit)s")
    assert statement.meta["column_names"][-2:] == (LAG_COLUMN, CURSOR_COLUMN)


def test_event_window_pages_after_the_last_timestamp() -> None:
    statement = build_logs_window(
        LogsIntent(), _TABLE, _WINDOW, ("2027-01-15 08:00:01.5",), arrival=False
    )

    assert "Timestamp > toDateTime64(%(after_ts)s, 9)" in statement.sql
    assert statement.params["after_ts"] == "2027-01-15 08:00:01.5"
    assert LAG_COLUMN not in statement.sql


def test_a_window_never_carries_the_time_range() -> None:
    statement = build_logs_window(
        LogsIntent(filters=Filters(time_range="15m")), _TABLE, _WINDOW, arrival=True
    )

    assert "tr_count" not in statement.sql


def test_the_late_count_looks_at_recent_inserts_behind_the_window() -> None:
    statement = build_logs_late_count(
        LogsIntent(filters=Filters(service="web")), _TABLE, _WINDOW[0]
    )

    assert statement.sql.startswith("SELECT count() FROM otel.otel_logs WHERE ")
    assert "InsertedAt >= now() - INTERVAL 70 SECOND" in statement.sql
    assert "Timestamp < toDateTime(%(win_start)s)" in statement.sql
    assert statement.params["win_start"] == _WINDOW[0]
