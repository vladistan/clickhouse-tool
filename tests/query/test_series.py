"""Tests for the `metrics series` and `metrics rate` statement builders."""

from __future__ import annotations

import pytest

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.query.intents import MetricSource, RateQuery, SeriesQuery
from clickhouse_tool.query.series import build_metric_rate, build_metric_series

pytestmark = pytest.mark.unit

_GAUGE = MetricSource("gauge", "otel.otel_metrics_gauge")
_SUM = MetricSource("sum", "otel.otel_metrics_sum")


def test_series_by_attribute_reads_attributes_then_resource_attributes() -> None:
    statement = build_metric_series(
        SeriesQuery(name="zfs.dataset.used", by="dataset", per_host=True, host="host12"),
        (_GAUGE, _SUM),
    )
    sql = statement.sql
    assert sql.count("UNION ALL") == 1
    assert (
        "if(mapContains(Attributes, %(by)s), Attributes[%(by)s], ResourceAttributes[%(by)s])" in sql
    )
    assert "MetricName = %(name)s" in sql
    assert "GROUP BY host, value ORDER BY host, series DESC, value LIMIT %(limit)s" in sql
    assert statement.params["by"] == "dataset"
    assert statement.params["host"] == "host12"
    assert statement.params["limit"] == 100


def test_series_without_per_host_groups_by_value_only() -> None:
    sql = build_metric_series(SeriesQuery(name="m", by="dataset"), (_GAUGE,)).sql
    assert "SELECT value, uniqExact(sid) AS series, max(ts) AS last_seen" in sql
    assert "GROUP BY value ORDER BY series DESC, value" in sql


@pytest.mark.parametrize(
    ("by", "expected"),
    [
        ("HostName", "if(notEmpty(HostName), HostName, ResourceAttributes['host.name'])"),
        (
            "ServiceName",
            "if(notEmpty(ServiceName), ServiceName, ResourceAttributes['service.name'])",
        ),
        ("ScopeName", "ScopeName"),
    ],
)
def test_series_by_a_column_name_uses_the_column(by: str, expected: str) -> None:
    sql = build_metric_series(SeriesQuery(name="m", by=by), (_GAUGE,)).sql
    assert f"{expected} AS value" in sql
    assert "mapContains" not in sql


def test_series_like_pattern_binds_as_a_parameter() -> None:
    statement = build_metric_series(SeriesQuery(like="zfs.%", by="dataset"), (_GAUGE,))
    assert "MetricName LIKE %(like)s" in statement.sql
    assert statement.params["like"] == "zfs.%"


def test_series_keys_lists_attribute_keys_capped_at_thirty() -> None:
    statement = build_metric_series(SeriesQuery(name="m", keys=True, limit=100), (_GAUGE,))
    assert "ARRAY JOIN mapKeys(Attributes) AS k, mapValues(Attributes) AS v" in statement.sql
    assert "uniqExact(v) AS distinct_values" in statement.sql
    assert statement.params["limit"] == 30
    small = build_metric_series(SeriesQuery(name="m", keys=True, limit=5), (_GAUGE,))
    assert small.params["limit"] == 5


@pytest.mark.parametrize(
    "query",
    [
        SeriesQuery(by="x"),
        SeriesQuery(name="m", like="m%", by="x"),
        SeriesQuery(name="m"),
        SeriesQuery(name="m", by="x", keys=True),
    ],
)
def test_series_rejects_missing_or_conflicting_choices(query: SeriesQuery) -> None:
    with pytest.raises(ConfigError):
        build_metric_series(query, (_GAUGE,))


def test_rate_steps_each_series_and_drops_a_counter_reset() -> None:
    statement = build_metric_rate(RateQuery(name="system.disk.operations"), (_GAUGE, _SUM))
    sql = statement.sql
    assert "FROM otel.otel_metrics_sum" in sql
    assert "otel_metrics_gauge" not in sql
    assert "value >= prev_value" in sql
    assert ", 0) AS dv" in sql
    assert "if(seconds > 0, delta / seconds, NULL) AS rate" in sql
    assert "HAVING countIf(w = 0) > 0" in sql
    assert "GROUP BY host, attrs" in sql
    assert (statement.params["rb_count"], statement.params["rw_count"]) == (30, 15)
    assert statement.params["m0"] == "system.disk.operations"


def test_rate_per_counter_divides_deltas_and_leaves_zero_blank() -> None:
    statement = build_metric_rate(
        RateQuery(name="a", per="b", by="device", host="h1", window="1h"), (_SUM,)
    )
    sql = statement.sql
    assert (
        "sumIf(dv, w = 1) AS delta_per, if(delta_per > 0, delta / delta_per, NULL) AS ratio" in sql
    )
    assert "attrs[%(by)s] AS `device`" in sql
    assert "GROUP BY host, `device`" in sql
    assert statement.params["m1"] == "b"
    assert statement.params["by"] == "device"
    assert statement.params["host"] == "h1"
    assert statement.params["rb_count"] == 2


def test_rate_by_host_groups_by_host_only() -> None:
    sql = build_metric_rate(RateQuery(name="a", by="host"), (_SUM,)).sql
    assert "GROUP BY host HAVING" in sql


def test_rate_rejects_a_key_that_cannot_be_an_alias_and_a_missing_sum_table() -> None:
    with pytest.raises(ConfigError, match="plain attribute key"):
        build_metric_rate(RateQuery(name="a", by="x`; DROP"), (_SUM,))
    with pytest.raises(ConfigError, match="sum table"):
        build_metric_rate(RateQuery(name="a"), (_GAUGE,))
