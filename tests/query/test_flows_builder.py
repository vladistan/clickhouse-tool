"""Tests for the flow predicates and the flow statement builders."""

from __future__ import annotations

import re

import pytest

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.query.builder import (
    FLOW_LATE_ARRIVAL,
    FLOW_REPLAY_CURSOR_COLUMNS,
    FOLLOW_BATCH_LIMIT,
    build_flow_clock,
    build_flow_start_cursor,
    build_flows,
    build_flows_late_count,
    build_flows_since,
    build_flows_window,
)
from clickhouse_tool.query.intents import FlowQuery
from clickhouse_tool.query.predicates import (
    address_predicate,
    port_predicate,
    protocol_predicate,
)

pytestmark = pytest.mark.unit

_TABLE = "flowlogs.flow_log"


def test_address_without_a_slash_is_an_exact_match() -> None:
    predicate = address_predicate("203.0.113.1", "src", "srcaddr")

    assert predicate.sql == "srcaddr = %(src)s"
    assert predicate.params == {"src": "203.0.113.1"}


def test_address_wildcard_is_a_like_pattern() -> None:
    predicate = address_predicate("10.0.*", "src", "srcaddr")

    assert predicate.sql == "srcaddr LIKE %(src)s"
    assert predicate.params == {"src": "10.0.%"}


def test_address_list_without_a_slash_uses_has() -> None:
    predicate = address_predicate("203.0.113.1,203.0.113.2", "dst", "dstaddr")

    assert predicate.sql == "has(%(dst)s, dstaddr)"


def test_cidr_turns_every_value_into_a_range_test_that_skips_bad_addresses() -> None:
    predicate = address_predicate("10.0.0.0/8, 2001:db8::1", "src", "srcaddr")

    assert "isIPAddressInRange(srcaddr, r)" in predicate.sql
    assert "isIPv4String(srcaddr) + isIPv6String(srcaddr) > 0" in predicate.sql
    assert predicate.params == {"src": ["10.0.0.0/8", "2001:db8::1/128"]}


@pytest.mark.parametrize("value", ["10.0.0.0/33", "nope/8", "10.0.*/8"])
def test_cidr_rejects_a_bad_prefix_or_a_wildcard(value: str) -> None:
    with pytest.raises(ConfigError):
        address_predicate(value, "src", "srcaddr")


def test_port_matches_either_side_with_integers() -> None:
    predicate = port_predicate("443, 8443")

    assert predicate.sql == "hasAny([srcport, dstport], %(port)s)"
    assert predicate.params == {"port": [443, 8443]}


@pytest.mark.parametrize("value", ["http", "70000", "-1", ","])
def test_port_rejects_a_value_that_is_not_a_port(value: str) -> None:
    with pytest.raises(ConfigError):
        port_predicate(value)


def test_protocol_accepts_names_and_numbers() -> None:
    assert protocol_predicate("TCP").params == {"proto": 6}
    assert protocol_predicate("tcp").sql == "protocol = %(proto)s"
    multi = protocol_predicate("udp,icmp6,89")
    assert multi.sql == "has(%(proto)s, protocol)"
    assert multi.params == {"proto": [17, 58, 89]}


@pytest.mark.parametrize("value", ["tcpx", "256"])
def test_protocol_rejects_an_unknown_value(value: str) -> None:
    with pytest.raises(ConfigError):
        protocol_predicate(value)


def test_flows_window_filters_on_arrival_and_bounds_start_time() -> None:
    statement = build_flows(FlowQuery(time_range="15m"), _TABLE)

    assert f"FROM {_TABLE} WHERE" in statement.sql
    assert "loaded_at >= now() - INTERVAL %(tr_count)s MINUTE" in statement.sql
    assert (
        f"start_time >= now() - INTERVAL %(tr_count)s MINUTE - INTERVAL {FLOW_LATE_ARRIVAL}"
        in statement.sql
    )
    assert statement.params["tr_count"] == 15


def test_flows_default_to_twenty_rows_newest_first() -> None:
    statement = build_flows(FlowQuery(), _TABLE)

    assert statement.params["limit"] == 20
    assert "ORDER BY start_time DESC, end_time DESC, srcaddr, dstaddr, srcport, dstport" in (
        statement.sql
    )
    assert statement.sql.endswith("LIMIT %(limit)s")


def test_flow_line_time_is_the_start_time() -> None:
    sql = build_flows(FlowQuery(line=True), _TABLE).sql

    assert "formatDateTime(start_time, " in sql
    assert "end_time, '%Y" not in sql


def test_flows_limit_overrides_the_default() -> None:
    assert build_flows(FlowQuery(limit=5), _TABLE).params["limit"] == 5


def test_flows_hide_empty_status_rows_unless_asked() -> None:
    hidden = build_flows(FlowQuery(), _TABLE).sql
    shown = build_flows(FlowQuery(all_status=True), _TABLE).sql

    assert "log_status NOT IN ('NODATA', 'SKIPDATA')" in hidden
    assert "log_status" not in shown


def test_flows_bind_every_filter() -> None:
    statement = build_flows(
        FlowQuery(
            src="10.0.0.0/8",
            dst="203.0.113.254",
            port="443",
            proto="tcp",
            exporter="fw1",
            action="REJECT",
            cloud="aws",
            account="123",
            direction="ingress",
            min_bytes=1000,
        ),
        _TABLE,
    )

    assert statement.params["src"] == ["10.0.0.0/8"]
    assert statement.params["dst"] == "203.0.113.254"
    assert statement.params["port"] == [443]
    assert statement.params["proto"] == 6
    assert statement.params["exporter"] == "fw1"
    assert statement.params["action"] == "REJECT"
    assert statement.params["cloud"] == "aws"
    assert statement.params["account"] == "123"
    assert statement.params["direction"] == "ingress"
    assert statement.params["min_bytes"] == 1000
    assert "exporter = %(exporter)s" in statement.sql
    assert "account_id = %(account)s" in statement.sql
    assert "flow_direction = %(direction)s" in statement.sql
    assert "if(sampling_rate > 1, bytes * sampling_rate, bytes) >= %(min_bytes)s" in statement.sql
    assert " OR " not in statement.sql


def test_flows_line_projection_adjusts_bytes_and_packets_by_the_sampling_rate() -> None:
    statement = build_flows(FlowQuery(tz="UTC"), _TABLE)

    assert "if(sampling_rate > 1, bytes * sampling_rate, bytes) AS adjusted_bytes" in statement.sql
    assert "if(sampling_rate > 1, packets * sampling_rate, packets) AS adjusted_packets" in (
        statement.sql
    )
    assert statement.params["tz"] == "UTC"
    assert statement.meta["column_names"][0] == "ts"
    assert statement.meta["column_names"][-1] == "adjusted_packets"


def test_flows_raw_projection_keeps_every_column_and_adds_adjusted_bytes() -> None:
    statement = build_flows(FlowQuery(line=False), _TABLE)

    assert statement.sql.startswith("SELECT *, if(sampling_rate > 1, bytes * sampling_rate, bytes)")
    assert "AS adjusted_bytes FROM" in statement.sql
    assert "tz" not in statement.params
    assert statement.meta == {"nested_output": True}


def test_flows_raw_projection_can_name_its_columns() -> None:
    statement = build_flows(FlowQuery(line=False, columns=("srcaddr", "bytes")), _TABLE)

    assert statement.sql.startswith("SELECT `srcaddr`, `bytes`, if(sampling_rate")
    assert statement.meta["column_names"] == ("srcaddr", "bytes", "adjusted_bytes")


def test_flows_raw_projection_refuses_a_backtick_in_a_column_name() -> None:
    with pytest.raises(ConfigError, match="backtick"):
        build_flows(FlowQuery(line=False, columns=("a`b",)), _TABLE)


_SINCE = ("a", "b", "0")


def test_follow_raw_projection_puts_the_cursor_columns_after_the_names() -> None:
    query = FlowQuery(line=False, columns=("srcaddr",))

    names = build_flows_since(query, _TABLE, _SINCE).meta["column_names"]

    assert names == (
        "srcaddr",
        "adjusted_bytes",
        "__cursor_ins",
        "__cursor_start",
        "__cursor_tie",
    )


def test_follow_polls_rows_after_the_cursor_oldest_first() -> None:
    statement = build_flows_since(FlowQuery(), _TABLE, ("1767225605", "1767225603", "77"))

    assert "(loaded_at, start_time, cityHash64(" in statement.sql
    assert (
        "> (toDateTime(toUInt32(%(since_ins)s)), toDateTime(toUInt32(%(since_start)s)), "
        "toUInt64(%(since_tie)s))"
    ) in statement.sql
    assert statement.params["since_ins"] == "1767225605"
    assert statement.params["since_start"] == "1767225603"
    assert statement.params["since_tie"] == "77"
    assert "ORDER BY loaded_at ASC, start_time ASC, cityHash64(" in statement.sql
    assert statement.params["limit"] == FOLLOW_BATCH_LIMIT


def test_follow_orders_and_compares_the_same_three_expressions() -> None:
    sql = build_flows_since(FlowQuery(), _TABLE, _SINCE).sql
    tie = re.search(r"cityHash64\([^)]*\)", sql)
    assert tie is not None

    keys = f"loaded_at, start_time, {tie.group(0)}"
    assert f"({keys}) > (" in sql
    assert f"ORDER BY loaded_at ASC, start_time ASC, {tie.group(0)} ASC LIMIT" in sql


def test_follow_waits_for_a_settled_second_and_bounds_start_time() -> None:
    sql = build_flows_since(FlowQuery(), _TABLE, _SINCE).sql

    assert "loaded_at < now() - INTERVAL 2 SECOND" in sql
    assert f"start_time >= now() - INTERVAL {FLOW_LATE_ARRIVAL}" in sql


def test_follow_projects_the_three_cursor_columns_last() -> None:
    statement = build_flows_since(FlowQuery(), _TABLE, _SINCE)

    assert statement.meta["column_names"][-3:] == (
        "__cursor_ins",
        "__cursor_start",
        "__cursor_tie",
    )
    assert "toString(toUnixTimestamp(start_time)) AS __cursor_start" in statement.sql
    assert "toString(toUnixTimestamp(loaded_at)) AS __cursor_ins" in statement.sql


def test_follow_keeps_the_filters() -> None:
    statement = build_flows_since(FlowQuery(port="22", action="REJECT"), _TABLE, _SINCE)

    assert statement.params["port"] == [22]
    assert statement.params["action"] == "REJECT"


def test_flow_start_cursor_is_the_settled_second_with_a_zero_tie() -> None:
    sql = build_flow_start_cursor().sql

    assert "toUnixTimestamp(now() - INTERVAL 2 SECOND)" in sql
    assert "'0' AS start, '0' AS tie" in sql


def test_replay_window_is_half_open_on_start_time_with_no_loaded_at_bound() -> None:
    statement = build_flows_window(FlowQuery(), _TABLE, (1000, 1010))

    assert "start_time >= toDateTime(%(win_start)s) AND start_time < toDateTime(%(win_end)s)" in (
        statement.sql
    )
    assert "loaded_at" not in statement.sql
    assert (statement.params["win_start"], statement.params["win_end"]) == (1000, 1010)
    assert statement.params["limit"] == FOLLOW_BATCH_LIMIT
    assert "ORDER BY start_time, srcaddr, dstaddr, srcport, dstport, cityHash64(" in statement.sql
    assert "> (" not in statement.sql


def test_replay_window_projects_the_page_cursor_last_and_keeps_the_filters() -> None:
    statement = build_flows_window(FlowQuery(port="22", action="REJECT"), _TABLE, (1, 2))

    assert statement.meta["column_names"][-6:] == FLOW_REPLAY_CURSOR_COLUMNS
    assert "toString(start_time) AS __cursor_ts" in statement.sql
    assert statement.params["port"] == [22]
    assert statement.params["action"] == "REJECT"


def test_replay_page_resumes_after_the_last_row_inside_the_same_window() -> None:
    after = ("2026-01-01 00:00:05", "203.0.113.1", "203.0.113.2", "1", "443", "99")
    statement = build_flows_window(FlowQuery(), _TABLE, (1000, 1010), after)

    assert "(start_time, srcaddr, dstaddr, srcport, dstport, cityHash64(" in statement.sql
    assert "> (toDateTime(%(after0)s), toString(%(after1)s)" in statement.sql
    assert statement.params["after0"] == "2026-01-01 00:00:05"
    assert statement.params["after5"] == "99"
    assert (statement.params["win_start"], statement.params["win_end"]) == (1000, 1010)


def test_flow_clock_reads_the_server_epoch() -> None:
    assert "toUnixTimestamp(now())" in build_flow_clock().sql


def test_late_count_is_bounded_by_arrival_and_by_played_start_times() -> None:
    statement = build_flows_late_count(FlowQuery(port="22"), _TABLE, 5000)

    assert statement.sql.startswith("SELECT count() FROM")
    assert "loaded_at >= now() - INTERVAL 70 SECOND" in statement.sql
    assert "start_time < toDateTime(%(win_start)s)" in statement.sql
    assert "start_time >= toDateTime(%(win_start)s) - INTERVAL 2 HOUR" in statement.sql
    assert statement.params["win_start"] == 5000
    assert statement.params["port"] == [22]
