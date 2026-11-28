"""Tests for the source-health statement builders."""

from __future__ import annotations

import pytest

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.query.health import (
    build_flow_exporters,
    build_flow_history,
    build_gaps,
    build_host_names,
    build_seen_flows,
    build_seen_logs,
    build_seen_metric_meta,
    build_seen_metrics,
    build_seen_names,
    build_sources,
    build_sources_history,
    flow_window,
)
from clickhouse_tool.query.intents import GapQuery, LogSource, MetricSource, SourcesQuery

pytestmark = pytest.mark.unit

_LOGS = LogSource("otel.otel_logs")
_GAUGE = MetricSource("gauge", "otel.otel_metrics_gauge")
_SUM = MetricSource("sum", "otel.otel_metrics_sum", has_host=False)
_FLOWS = "flowlogs.flow_log"


def test_sources_reads_the_three_stores_in_one_grouped_statement() -> None:
    statement = build_sources(SourcesQuery(), _LOGS, (_GAUGE, _SUM), _FLOWS)
    sql = statement.sql
    assert sql.count("UNION ALL") == 3
    assert "InsertedAt AS seen FROM otel.otel_logs" in sql
    assert "toDateTime(TimeUnix) AS seen FROM otel.otel_metrics_gauge" in sql
    assert "loaded_at AS seen FROM flowlogs.flow_log" in sql
    assert "GROUP BY kind, source ORDER BY age_s DESC, kind, source LIMIT %(limit)s" in sql
    assert statement.params["limit"] == 50
    assert statement.params["fw_count"] == 1


def test_sources_logs_name_joins_host_and_service() -> None:
    sql = build_sources(SourcesQuery(kinds=("logs",)), _LOGS, (), None).sql
    assert "concat(if(notEmpty(HostName), HostName, ResourceAttributes['host.name'])" in sql
    assert "UNION" not in sql


def test_sources_without_inserted_at_or_host_column() -> None:
    logs = LogSource("otel.otel_logs", has_host=False, has_inserted_at=False)
    sql = build_sources(SourcesQuery(kinds=("logs",)), logs, (), None).sql
    assert "toDateTime(Timestamp) AS seen" in sql
    assert "HostName" not in sql


@pytest.mark.parametrize(
    ("by", "present", "absent"),
    [
        ("service", "ServiceName AS source", "flow_log"),
        ("scope", "concat(ScopeName, ' ', ScopeVersion) AS source", "flow_log"),
        ("exporter", "flow_log", "otel_logs"),
    ],
)
def test_sources_by_picks_the_stores_that_have_that_key(by: str, present: str, absent: str) -> None:
    sql = build_sources(SourcesQuery(by=by), _LOGS, (_GAUGE,), _FLOWS).sql
    assert present in sql
    assert absent not in sql


def test_sources_filter_and_sort() -> None:
    query = SourcesQuery(contains="otel", sort="rows")
    statement = build_sources(query, _LOGS, (), None)
    assert "positionCaseInsensitive(source, %(contains)s) > 0" in statement.sql
    assert statement.params["contains"] == "otel"
    assert "ORDER BY rows DESC" in statement.sql
    assert "ORDER BY source, kind" in build_sources(SourcesQuery(sort="name"), _LOGS, (), None).sql


@pytest.mark.parametrize(
    "query",
    [
        SourcesQuery(by="nope"),
        SourcesQuery(sort="nope"),
        SourcesQuery(by="service", kinds=("flows",)),
        SourcesQuery(by="exporter", kinds=("logs",)),
    ],
)
def test_sources_rejects_bad_options(query: SourcesQuery) -> None:
    with pytest.raises(ConfigError):
        build_sources(query, _LOGS, (_GAUGE,), _FLOWS)


def test_flow_window_bounds_arrival_and_start() -> None:
    predicate = flow_window("2h")
    assert "loaded_at >= now() - INTERVAL %(fw_count)s HOUR" in predicate.sql
    assert "start_time >= now() - INTERVAL %(fw_count)s HOUR - INTERVAL 3 HOUR" in predicate.sql
    assert predicate.params == {"fw_count": 2}


def test_seen_names_matches_a_dotted_name_and_every_alias_case_blind() -> None:
    statement = build_seen_names("APP-Hub", "24h", _LOGS, _GAUGE)
    assert statement.params["seen"] == "app-hub"
    assert "startsWith(n, concat(%(seen)s, '.'))" in statement.sql
    for key in ("host.id", "cloud.instance.id", "ec2.tag.Name", "aws.ec2.name"):
        assert f"ResourceAttributes['{key}']" in statement.sql
    assert statement.sql.count("FROM") == 5
    assert (statement.params["lw_count"], statement.params["la_count"]) == (24, 1)


def test_seen_names_alias_window_never_exceeds_the_window() -> None:
    statement = build_seen_names("x", "15m", _LOGS, None)
    assert statement.params["la_count"] == 15
    assert "otel_metrics" not in statement.sql


def test_seen_names_uses_the_attribute_when_there_is_no_host_column() -> None:
    statement = build_seen_names("x", "1h", _LOGS, _SUM)
    assert "lower(HostName)" in statement.sql
    metric_part = statement.sql.split("otel_metrics_sum", 1)[1]
    assert "lower(ResourceAttributes['host.name'])" in metric_part


def test_seen_statements_bind_the_names() -> None:
    names = ("app-hub",)
    assert build_seen_logs(names, "24h", _LOGS).params["names"] == ["app-hub"]
    metrics = build_seen_metrics(names, "24h", (_GAUGE, _SUM))
    assert metrics.sql.count("UNION ALL") == 1
    assert "has(%(names)s, HostName)" in metrics.sql
    assert "has(%(names)s, ResourceAttributes['host.name'])" in metrics.sql
    meta = build_seen_metric_meta(names, "24h", (_GAUGE,))
    assert "ScopeVersion AS version" in meta.sql
    flows = build_seen_flows(("192.0.2.1",), "24h", _FLOWS)
    assert flows.params["addresses"] == ["192.0.2.1"]
    assert "has(%(addresses)s, exporter)" in flows.sql


def test_host_names_statement_stops_after_three_seconds() -> None:
    statement = build_host_names("24h", _LOGS, _GAUGE)
    assert statement.settings == {"max_execution_time": 3, "timeout_overflow_mode": "break"}
    assert "SELECT DISTINCT name" in statement.sql


def test_gaps_metric_series_use_neighbour_timestamps_and_both_window_edges() -> None:
    query = GapQuery(metric="system.cpu.utilization", host="app-hub", min_gap="5m")
    statement = build_gaps(query, None, (_GAUGE,))
    sql = statement.sql
    assert "lagInFrame(t, 1, toDateTime(0)) OVER w" in sql
    assert "leadInFrame(t, 1, toDateTime(0)) OVER w" in sql
    assert "'window start'" in sql
    assert "'ongoing'" in sql
    assert "ORDER BY secs DESC, gap_start LIMIT %(limit)s" in sql
    assert statement.params["min_s"] == 300
    assert statement.params["name"] == "system.cpu.utilization"
    assert statement.params["host"] == "app-hub"


def test_gaps_for_logs_and_time_order() -> None:
    query = GapQuery(host="app-hub", logs=True, sort="time", window="6h", min_gap="90s")
    statement = build_gaps(query, _LOGS, ())
    assert "'logs' AS metric" in statement.sql
    assert "FROM otel.otel_logs" in statement.sql
    assert "ORDER BY gap_start, host, metric" in statement.sql
    assert statement.params["min_s"] == 90


@pytest.mark.parametrize(
    ("query", "logs"),
    [
        (GapQuery(), None),
        (GapQuery(metric="m", sort="nope"), None),
        (GapQuery(logs=True), None),
    ],
)
def test_gaps_rejects_bad_requests(query: GapQuery, logs: LogSource | None) -> None:
    with pytest.raises(ConfigError):
        build_gaps(query, logs, (_GAUGE,))


def test_flow_exporters_measures_lag_from_arrival_not_start() -> None:
    statement = build_flow_exporters(_FLOWS, "1h")
    assert "dateDiff('second', end_time, loaded_at)" in statement.sql
    assert "if(notEmpty(exporter), exporter, cloud) AS exporter" in statement.sql
    assert "max(loaded_at) AS last_arrival" in statement.sql
    assert "loaded_at >= now() - INTERVAL %(fw_count)s HOUR" in statement.sql


def test_flow_history_groups_arrival_seconds_and_takes_their_median_gap() -> None:
    statement = build_flow_history(_FLOWS, "7d")
    assert "GROUP BY kind, source, seen" in statement.sql
    assert "quantileIf(0.5)(gap, gap > 0)" in statement.sql
    assert "PARTITION BY kind, source ORDER BY seen" in statement.sql
    assert statement.params["fw_count"] == 7
    assert "DAY" in statement.sql


def test_sources_history_splits_flows_from_the_cheaper_logs_and_metrics_read() -> None:
    flows, others = build_sources_history(
        SourcesQuery(contains="gc"), _LOGS, (_GAUGE,), _FLOWS, "7d"
    )
    assert "quantileIf" in flows.sql
    assert "quantileIf" not in others.sql
    assert "CAST(NULL AS Nullable(Float64)) AS median_gap_s" in others.sql
    assert "SELECT 'logs' AS kind, if(notEmpty(ServiceName), concat(HostName" in others.sql
    assert "HostName AS source" in others.sql
    assert others.params["lw_count"] == 7
    assert others.params["contains"] == "gc"


def test_sources_history_for_one_store_returns_one_statement() -> None:
    only = build_sources_history(SourcesQuery(kinds=("flows",)), None, (), _FLOWS, "7d")
    assert len(only) == 1
    by_service = build_sources_history(
        SourcesQuery(by="service", kinds=("metrics",)), None, (_SUM,), None, "2d"
    )
    assert "ServiceName AS source" in by_service[0].sql
