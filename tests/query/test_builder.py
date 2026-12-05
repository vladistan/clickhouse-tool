"""Tests for statement builders: intent in, SqlStatement out."""

from typing import Any, cast

import pytest

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.query.builder import (
    CURSOR_COLUMN,
    METRIC_COUNT_CAP,
    build_container_preflight,
    build_count,
    build_facet,
    build_initial_cursor,
    build_latest_cursor,
    build_latest_metric_cursor,
    build_lift,
    build_list,
    build_logs,
    build_logs_since,
    build_metric_count_since,
    build_metric_histogram,
    build_metric_latest,
    build_metric_names,
    build_metric_rate_coverage,
    build_metric_status,
    build_metric_values,
    build_metric_values_rate,
    build_metric_values_since,
    build_metrics_facet,
    build_tables_list,
)
from clickhouse_tool.query.intents import (
    CountIntent,
    FacetIntent,
    Filters,
    LiftIntent,
    ListIntent,
    LogsIntent,
    MetricQuery,
    MetricSource,
)
from clickhouse_tool.query.tables import SYSTEM_TABLES

pytestmark = pytest.mark.unit

_TABLE = "otel.otel_logs"


def test_logs_intent_produces_statement_with_no_user_values_in_sql() -> None:
    filters = Filters(
        host="web1",
        service="api",
        namespace="prod",
        search="refused",
        level="warn",
        time_range="15m",
    )
    intent = LogsIntent(filters=filters)

    statement = build_logs(intent, _TABLE)

    for value in statement.params.values():
        if isinstance(value, str):
            assert value not in statement.sql
    assert "web1" in statement.params.values()
    assert "api" in statement.params.values()


def test_logs_default_page_is_twenty_rows() -> None:
    intent = LogsIntent(filters=Filters(host="web1"))

    statement = build_logs(intent, _TABLE)

    assert statement.params["limit"] == 20


def test_logs_explicit_size_overrides_the_default() -> None:
    intent = LogsIntent(filters=Filters(host="web1"), limit=500)

    statement = build_logs(intent, _TABLE)

    assert statement.params["limit"] == 500


def test_logs_since_orders_ascending_and_binds_the_cursor() -> None:
    intent = LogsIntent(filters=Filters(host="web1", time_range="15m"))

    statement = build_logs_since(intent, _TABLE, since="2026-01-01 00:00:00")

    assert "ORDER BY Timestamp ASC" in statement.sql
    assert "Timestamp > %(since)s" in statement.sql
    assert statement.params["since"] == "2026-01-01 00:00:00"
    # the window filter is replaced by the since-cursor, not layered on top
    assert "INTERVAL" not in statement.sql


def test_logs_since_carries_a_full_precision_hidden_cursor_column_for_narrow_projections() -> None:
    intent = LogsIntent(filters=Filters())

    statement = build_logs_since(intent, _TABLE, since="2026-01-01 00:00:00")

    assert f"toString(Timestamp) AS {CURSOR_COLUMN}" in statement.sql
    assert statement.meta["column_names"][-1] == CURSOR_COLUMN


def test_logs_since_wide_projection_also_carries_the_hidden_cursor_column() -> None:
    """DateTime64(9) through Python's datetime loses precision, so
    --full needs the string cursor too, not its own Timestamp column."""
    intent = LogsIntent(filters=Filters(), full=True)

    statement = build_logs_since(intent, _TABLE, since="2026-01-01 00:00:00")

    assert f"toString(Timestamp) AS {CURSOR_COLUMN}" in statement.sql
    assert statement.meta["nested_output"] is True


def test_initial_cursor_is_a_full_precision_server_side_probe() -> None:
    statement = build_initial_cursor("15m")

    assert statement.sql == "SELECT toString(now() - INTERVAL %(n)s MINUTE) AS cursor"
    assert statement.params == {"n": 15}


def test_latest_cursor_ignores_time_range_and_orders_by_timestamp_desc() -> None:
    intent = LogsIntent(filters=Filters(host="fw7", time_range="15m"))

    statement = build_latest_cursor(intent, _TABLE)

    assert "toString(Timestamp) AS cursor" in statement.sql
    assert "ORDER BY Timestamp DESC LIMIT 1" in statement.sql
    assert "fw7" in statement.params.values()
    assert "n" not in statement.params


def test_facet_intent_limit_default_is_two_hundred_by_deliberate_user_decision() -> None:
    """FacetIntent.limit stays 200: a distribution summary, not a page
    of rows. Do not unify it with the logs default of 20."""
    intent = FacetIntent(facet_field="host")

    assert intent.limit == 200


def test_count_intent_has_no_order_by_and_no_limit() -> None:
    logs_intent = LogsIntent(filters=Filters(host="web1"))
    count_intent = CountIntent.from_logs_intent(logs_intent)

    statement = build_count(count_intent, _TABLE)

    assert "ORDER BY" not in statement.sql
    assert "LIMIT" not in statement.sql
    assert "count()" in statement.sql


def test_count_intent_is_built_not_rewritten_from_logs_sql() -> None:
    logs_intent = LogsIntent(filters=Filters(host="web1"), sort="ts:desc", limit=10)
    count_intent = CountIntent.from_logs_intent(logs_intent)

    logs_statement = build_logs(logs_intent, _TABLE)
    count_statement = build_count(count_intent, _TABLE)

    assert count_statement.sql != logs_statement.sql
    assert "SELECT count()" in count_statement.sql


def test_facet_intent_produces_grouped_shape_with_default_cap() -> None:
    intent = FacetIntent(facet_field="host", filters=Filters(service="api"))

    statement = build_facet(intent, _TABLE)

    assert "GROUP BY HostName" in statement.sql
    assert "max(Timestamp) AS last_seen" in statement.sql
    assert statement.params["limit"] == 200


def test_facet_intent_honours_a_limit_override() -> None:
    intent = FacetIntent(facet_field="service", limit=50)

    statement = build_facet(intent, _TABLE)

    assert statement.params["limit"] == 50


def test_facet_intent_honours_unbounded() -> None:
    intent = FacetIntent(facet_field="host", unbounded=True)

    statement = build_facet(intent, _TABLE)

    assert "LIMIT" not in statement.sql
    assert "limit" not in statement.params


def test_facet_intent_rejects_unknown_field() -> None:
    intent = FacetIntent(facet_field="pod")
    with pytest.raises(ConfigError):
        build_facet(intent, _TABLE)


_METRICS_TABLE = "otel.otel_metrics_gauge"


def test_metrics_facet_groups_by_host_and_filters_on_time_unix() -> None:
    intent = FacetIntent(facet_field="host", filters=Filters(time_range="1h"))

    statement = build_metrics_facet(intent, _METRICS_TABLE)

    assert "GROUP BY HostName" in statement.sql
    assert "TimeUnix" in statement.sql
    assert "Timestamp" not in statement.sql
    assert "max(TimeUnix) AS last_seen" in statement.sql
    assert statement.params["limit"] == 200


def test_metrics_facet_groups_by_service() -> None:
    intent = FacetIntent(facet_field="service")

    statement = build_metrics_facet(intent, _METRICS_TABLE)

    assert "GROUP BY ServiceName" in statement.sql


def test_metrics_facet_honours_unbounded() -> None:
    intent = FacetIntent(facet_field="host", unbounded=True)

    statement = build_metrics_facet(intent, _METRICS_TABLE)

    assert "LIMIT" not in statement.sql


def test_metrics_facet_rejects_unknown_field() -> None:
    intent = FacetIntent(facet_field="pod")
    with pytest.raises(ConfigError):
        build_metrics_facet(intent, _METRICS_TABLE)


@pytest.mark.parametrize("field_name", ["namespace", "container", "level", "search"])
def test_metrics_facet_rejects_log_only_filters(field_name: str) -> None:
    # The field name is parametrized, so the keyword set is not known statically.
    log_only = cast("dict[str, Any]", {field_name: "x"})
    intent = FacetIntent(facet_field="host", filters=Filters(**log_only))
    with pytest.raises(ConfigError):
        build_metrics_facet(intent, _METRICS_TABLE)


def test_metrics_facet_groups_by_metric_name() -> None:
    intent = FacetIntent(facet_field="metric")

    statement = build_metrics_facet(intent, _METRICS_TABLE)

    assert "GROUP BY MetricName" in statement.sql
    assert "SELECT MetricName AS metric" in statement.sql


_GAUGE = MetricSource("gauge", "otel.otel_metrics_gauge")
_SUM = MetricSource("sum", "otel.otel_metrics_sum")
_SUM_NO_HOST = MetricSource("sum", "default.otel_metrics_sum", has_host=False)
_BOTH = (_GAUGE, _SUM)
_HOST_COALESCE = "if(notEmpty(HostName), HostName, ResourceAttributes['host.name'])"


def test_metric_names_unions_both_tables_with_unit_kind_and_series() -> None:
    statement = build_metric_names(_BOTH, "10m", 5, unbounded=False)

    assert statement.sql.count("UNION ALL") == 1
    assert "FROM otel.otel_metrics_gauge" in statement.sql
    assert "FROM otel.otel_metrics_sum" in statement.sql
    assert "'gauge' AS kind" in statement.sql
    assert "'sum' AS kind" in statement.sql
    assert "MetricUnit AS unit" in statement.sql
    assert "uniqExact(sid) AS series" in statement.sql
    assert "cityHash64(" in statement.sql
    assert "GROUP BY metric, unit, kind" in statement.sql
    assert statement.params["limit"] == 5


def test_metric_names_single_table_and_unbounded() -> None:
    statement = build_metric_names((_SUM,), "10m", 5, unbounded=True)

    assert "UNION ALL" not in statement.sql
    assert "otel_metrics_gauge" not in statement.sql
    assert "LIMIT" not in statement.sql


def test_metric_status_groups_by_name_with_summary_stats() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")

    statement = build_metric_status(query, (_GAUGE,))

    assert "startsWith(MetricName, %(name)s)" in statement.sql
    assert "stddevPop(value) AS stddev" in statement.sql
    assert "GROUP BY metric ORDER BY metric" in statement.sql
    assert "UNION ALL" not in statement.sql
    assert statement.params["name"] == "k8s.node.memory"


def test_metric_status_adds_a_kind_column_over_both_tables() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")

    statement = build_metric_status(query, _BOTH)

    assert "SELECT metric, kind, count()" in statement.sql
    assert "UNION ALL" in statement.sql
    assert "GROUP BY metric, kind" in statement.sql


def test_metric_status_splits_by_host_and_service_when_asked() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")

    statement = build_metric_status(query, (_GAUGE,), split_by=("host", "service"))

    assert "SELECT metric, host, service, count()" in statement.sql
    assert "GROUP BY metric, host, service" in statement.sql
    assert "ORDER BY metric, host, service" in statement.sql
    assert f"{_HOST_COALESCE} AS host" in statement.sql


def test_metric_status_rejects_an_unknown_split_by_field() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")
    with pytest.raises(ConfigError):
        build_metric_status(query, (_GAUGE,), split_by=("pod",))


def test_metric_source_rejects_an_unknown_kind() -> None:
    query = MetricQuery(name="k8s.node.memory")
    with pytest.raises(ConfigError):
        build_metric_values(query, (MetricSource("histogram", "otel.t"),))


def test_metric_values_orders_oldest_first_with_a_default_limit() -> None:
    query = MetricQuery(name="k8s.node.filesystem.capacity", host="fw7")

    statement = build_metric_values(query, (_GAUGE,))

    assert "ORDER BY ts ASC LIMIT %(limit)s" in statement.sql
    assert f"splitByChar('.', {_HOST_COALESCE})[1] = %(host)s" in statement.sql
    assert statement.params["host"] == "fw7"
    assert statement.params["limit"] == 1000


def test_metric_values_projects_kind_unit_and_attributes() -> None:
    statement = build_metric_values(MetricQuery(name="m"), (_GAUGE,))

    assert (
        "'gauge' AS kind, MetricUnit AS unit, Value AS value, Attributes AS attrs" in statement.sql
    )
    assert (
        "if(notEmpty(ServiceName), ServiceName, ResourceAttributes['service.name']) AS service"
        in statement.sql
    )


def test_metric_values_without_attrs_drops_the_attributes_column() -> None:
    statement = build_metric_values(MetricQuery(name="m"), (_GAUGE,), attrs=False)

    assert "Attributes AS attrs" not in statement.sql


def test_metric_values_unions_gauge_and_sum_under_one_order_and_limit() -> None:
    statement = build_metric_values(MetricQuery(name="m", time_range="2m"), _BOTH, limit=5)

    assert statement.sql.count("SELECT") == 3
    assert statement.sql.count("UNION ALL") == 1
    assert statement.sql.startswith("SELECT * FROM (SELECT")
    assert statement.sql.endswith(") ORDER BY ts ASC LIMIT %(limit)s")
    assert "'sum' AS kind" in statement.sql
    assert statement.params["limit"] == 5


def test_metric_values_host_falls_back_to_the_resource_attribute_without_a_host_column() -> None:
    query = MetricQuery(name="m", host="fw7")

    statement = build_metric_values(query, (_SUM_NO_HOST,))

    assert "HostName" not in statement.sql
    assert "ResourceAttributes['host.name'] AS host" in statement.sql
    assert "splitByChar('.', ResourceAttributes['host.name'])[1] = %(host)s" in statement.sql


def test_metric_values_mixed_tables_use_each_tables_own_host_expression() -> None:
    statement = build_metric_values(MetricQuery(name="m"), (_GAUGE, _SUM_NO_HOST))

    assert _HOST_COALESCE in statement.sql
    assert "ResourceAttributes['host.name'] AS host" in statement.sql


def test_metric_values_service_filter_uses_the_fallback_expression() -> None:
    statement = build_metric_values(MetricQuery(name="m", service="otelcol"), (_GAUGE,))

    assert (
        "if(notEmpty(ServiceName), ServiceName, ResourceAttributes['service.name']) = %(service)s"
        in statement.sql
    )


def test_metric_values_honours_an_explicit_limit() -> None:
    query = MetricQuery(name="k8s.node.filesystem.capacity")

    statement = build_metric_values(query, (_GAUGE,), limit=5)

    assert statement.params["limit"] == 5


def test_metric_values_since_binds_a_full_precision_string_cursor() -> None:
    query = MetricQuery(name="k8s.node.memory")

    statement = build_metric_values_since(query, (_GAUGE,), since="2026-01-01 00:00:00.123456789")

    assert "TimeUnix > %(since)s" in statement.sql
    assert "toString(TimeUnix) AS __cursor_ts" in statement.sql
    assert statement.params["since"] == "2026-01-01 00:00:00.123456789"
    assert "n" not in statement.params  # time_range dropped in the since variant


def test_metric_values_since_applies_the_shared_cursor_to_both_tables() -> None:
    statement = build_metric_values_since(MetricQuery(name="m"), _BOTH, since="2026-01-01 00:00:00")

    assert statement.sql.count("TimeUnix > %(since)s") == 2
    assert statement.sql.count("UNION ALL") == 1
    assert statement.sql.startswith("SELECT * FROM (SELECT")
    assert statement.sql.endswith(") ORDER BY ts ASC LIMIT %(limit)s")
    assert statement.params["since"] == "2026-01-01 00:00:00"


def test_latest_metric_cursor_ignores_time_range_and_orders_desc() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="15m")

    statement = build_latest_metric_cursor(query, (_GAUGE,))

    assert "ORDER BY m DESC LIMIT 1" in statement.sql
    assert "tr_count" not in statement.params


def test_latest_metric_cursor_takes_the_oldest_of_each_tables_newest_row() -> None:
    statement = build_latest_metric_cursor(MetricQuery(name="m"), _BOTH)

    assert statement.sql.count("ORDER BY m DESC LIMIT 1") == 2
    assert "UNION ALL" in statement.sql
    assert statement.sql.endswith("ORDER BY m ASC LIMIT 1")


def test_metric_histogram_buckets_by_the_given_width() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")

    statement = build_metric_histogram(query, (_GAUGE,), "5m")

    assert "toStartOfInterval(ts, INTERVAL %(bucket_n)s MINUTE)" in statement.sql
    assert statement.params["bucket_n"] == 5
    assert "GROUP BY metric, bucket" in statement.sql


def test_metric_histogram_adds_kind_over_both_tables() -> None:
    statement = build_metric_histogram(MetricQuery(name="m", time_range="1h"), _BOTH, "5m")

    assert "SELECT metric, kind, " in statement.sql
    assert "GROUP BY metric, kind, bucket" in statement.sql


def test_metric_histogram_splits_by_host_and_service_when_asked() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")

    statement = build_metric_histogram(query, (_GAUGE,), "5m", split_by=("host", "service"))

    assert "SELECT metric, host, service, " in statement.sql
    assert "GROUP BY metric, host, service, bucket" in statement.sql
    assert "ORDER BY metric, host, service, bucket" in statement.sql


def test_metric_histogram_splits_by_a_single_field() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")

    statement = build_metric_histogram(query, (_GAUGE,), "5m", split_by=("service",))

    assert "SELECT metric, service, " in statement.sql
    assert "GROUP BY metric, service, bucket" in statement.sql


def test_metric_histogram_rejects_an_unknown_split_by_field() -> None:
    query = MetricQuery(name="k8s.node.memory", time_range="1h")
    with pytest.raises(ConfigError):
        build_metric_histogram(query, (_GAUGE,), "5m", split_by=("pod",))


def test_container_preflight_is_fixed_24h_lookback_with_existence_and_last_seen() -> None:
    statement = build_container_preflight("nginx", _TABLE)

    assert "24 HOUR" in statement.sql
    assert "key_exists" in statement.sql
    assert "last_seen" in statement.sql
    assert "nginx" in statement.params.values()


def test_full_and_raw_produce_full_projection_and_mark_nested_output() -> None:
    full_statement = build_logs(LogsIntent(full=True), _TABLE)
    raw_statement = build_logs(LogsIntent(raw=True), _TABLE)

    assert "SELECT *" in full_statement.sql
    assert full_statement.meta["nested_output"] is True
    assert "SELECT *" in raw_statement.sql
    assert raw_statement.meta["nested_output"] is True


def test_default_projection_uses_default_columns() -> None:
    statement = build_logs(LogsIntent(), _TABLE)
    assert "AS ts" in statement.sql
    assert "AS msg" in statement.sql
    assert statement.meta["column_names"] == ("ts", "level", "host", "service", "msg")


def test_container_filter_signals_preflight_required() -> None:
    intent = LogsIntent(filters=Filters(container="nginx"))
    statement = build_logs(intent, _TABLE)
    assert statement.meta["container_preflight_required"] is True


def test_list_intent_uses_allow_listed_table() -> None:
    statement = build_list(ListIntent(table="system.parts", limit=10))
    assert "FROM system.parts" in statement.sql
    assert statement.params["limit"] == 10


def test_list_intent_with_no_limit_omits_limit_clause() -> None:
    statement = build_list(ListIntent(table="system.parts"))
    assert "LIMIT" not in statement.sql
    assert "limit" not in statement.params


def test_list_intent_rejects_non_allow_listed_table() -> None:
    with pytest.raises(ConfigError):
        build_list(ListIntent(table="system.users"))


def test_lift_intent_queries_column_metadata_with_bound_table_name() -> None:
    statement = build_lift(LiftIntent(table="otel.logs"))
    assert "system.columns" in statement.sql
    assert statement.params["database"] == "otel"
    assert statement.params["table"] == "logs"
    assert "otel.logs" not in statement.sql


def test_tables_list_binds_the_database_and_names_every_system_table() -> None:
    statement = build_tables_list("otel")
    assert statement.params["database"] == "otel"
    assert "%(database)s" in statement.sql
    for table in SYSTEM_TABLES:
        assert table.partition(".")[2] in statement.sql


def test_logs_binds_the_intent_timezone_for_narrow_projection() -> None:
    intent = LogsIntent(filters=Filters(host="web1"), tz="America/New_York")
    statement = build_logs(intent, _TABLE)
    assert statement.params["tz"] == "America/New_York"
    assert "%(tz)s" in statement.sql


def test_logs_wide_projection_has_no_timezone_param() -> None:
    """--full/--raw select * directly; the ts alias (and its tz arg) never appears."""
    intent = LogsIntent(filters=Filters(), full=True, tz="America/New_York")
    statement = build_logs(intent, _TABLE)
    assert "tz" not in statement.params


def test_logs_since_binds_the_intent_timezone_for_narrow_projection() -> None:
    intent = LogsIntent(filters=Filters(), tz="Europe/Berlin")
    statement = build_logs_since(intent, _TABLE, since="2026-01-01 00:00:00")
    assert statement.params["tz"] == "Europe/Berlin"


def test_metric_latest_keeps_one_row_per_series_hash() -> None:
    statement = build_metric_latest(MetricQuery(name="m", time_range="5m"), _BOTH, 10)

    assert "ORDER BY ts DESC LIMIT 1 BY sid" in statement.sql
    assert "cityHash64(" in statement.sql
    assert "toString(mapSort(Attributes)), toString(mapSort(ResourceAttributes))) AS sid" in (
        statement.sql
    )
    assert statement.sql.endswith("ORDER BY metric, host, service, toString(attrs) LIMIT %(limit)s")
    assert statement.params["limit"] == 10
    assert "tr_count" in statement.params


def test_series_hash_covers_resource_attributes_in_every_builder() -> None:
    query = MetricQuery(name="m", time_range="5m")
    statements = (
        build_metric_latest(query, (_SUM,), 5),
        build_metric_latest(query, (_SUM,), 5, rate=True),
        build_metric_values_rate(query, (_SUM,)),
        build_metric_rate_coverage(query, (_SUM,)),
        build_metric_names((_SUM,), "5m", 5, False),
    )

    for statement in statements:
        assert "toString(mapSort(ResourceAttributes)))" in statement.sql


@pytest.mark.parametrize(
    ("sources", "kinds"), [((_GAUGE,), ["gauge"]), ((_SUM,), ["sum"]), (_BOTH, ["gauge", "sum"])]
)
def test_metric_latest_reads_the_tables_the_kind_selects(
    sources: tuple[MetricSource, ...], kinds: list[str]
) -> None:
    sql = build_metric_latest(MetricQuery(name="m", time_range="5m"), sources, 5).sql

    assert [kind in sql for kind in ("otel_metrics_gauge", "otel_metrics_sum")] == [
        "gauge" in kinds,
        "sum" in kinds,
    ]


def test_metric_latest_without_attrs_hides_the_column_but_still_orders_by_it() -> None:
    sql = build_metric_latest(MetricQuery(name="m", time_range="5m"), (_GAUGE,), 5, attrs=False).sql

    assert sql.startswith("SELECT ts, host, service, metric, kind, unit, value FROM")
    assert "toString(attrs)" in sql


def test_metric_latest_host_falls_back_without_a_host_column() -> None:
    sql = build_metric_latest(MetricQuery(name="m", time_range="5m"), (_SUM_NO_HOST,), 5).sql

    assert "HostName" not in sql
    assert "cityHash64(ResourceAttributes['host.name']," in sql


def test_metric_latest_rate_reads_only_eligible_sums_over_twice_the_window() -> None:
    statement = build_metric_latest(MetricQuery(name="m", time_range="5m"), _BOTH, 5, rate=True)

    assert "otel_metrics_gauge" not in statement.sql
    assert "IsMonotonic AND AggregationTemporality IN (1, 2)" in statement.sql
    assert statement.params["rb_count"] == 10
    assert statement.params["tr_count"] == 5
    assert "LIMIT 1 BY sid" in statement.sql


def test_metric_rate_expression_covers_cumulative_reset_delta_and_no_previous_sample() -> None:
    sql = build_metric_values_rate(MetricQuery(name="m", time_range="5m"), (_SUM,)).sql

    assert "temporality = 2 AND toUnixTimestamp64Nano(prev_ts) > 0" in sql
    assert "if(value >= prev_value, value - prev_value, value)" in sql
    assert "temporality = 1 AND" in sql
    assert "toUnixTimestamp64Nano(start_ts)" in sql
    assert ", NULL) AS rate" in sql
    assert "WHERE rate IS NOT NULL" in sql
    assert "lagInFrame(Value) OVER (PARTITION BY cityHash64(" in sql
    assert "concat(if(unit = '', '1', unit), '/s') AS unit" in sql


def test_metric_values_rate_orders_oldest_first_with_a_default_limit() -> None:
    statement = build_metric_values_rate(MetricQuery(name="m", time_range="3m"), (_SUM,))

    assert statement.sql.endswith("ORDER BY ts ASC LIMIT %(limit)s")
    assert statement.params["limit"] == 1000


def test_metric_rate_needs_a_sum_table() -> None:
    with pytest.raises(ConfigError):
        build_metric_values_rate(MetricQuery(name="m", time_range="3m"), (_GAUGE,))


def test_metric_rate_coverage_marks_gauges_as_not_rated() -> None:
    sql = build_metric_rate_coverage(MetricQuery(name="m", time_range="5m"), _BOTH).sql

    assert "0 AS eligible" in sql
    assert "(IsMonotonic AND AggregationTemporality IN (1, 2)) AS eligible" in sql
    assert "uniqExactIf(sid, NOT eligible) AS skipped" in sql


def test_metric_values_since_without_a_name_keeps_the_newest_rows_first() -> None:
    statement = build_metric_values_since(
        MetricQuery(name="", host="k8s-4"), _BOTH, since="2026-01-01 00:00:00", max_rows=20
    )

    assert statement.sql.endswith(") ORDER BY ts DESC LIMIT %(limit)s")
    assert statement.sql.count("startsWith(MetricName, %(name)s)") == 2
    assert "ResourceAttributes['host.name']" in statement.sql
    assert statement.params["name"] == ""
    assert statement.params["limit"] == 20


def test_metric_count_since_scans_at_most_one_row_past_the_cap() -> None:
    statement = build_metric_count_since(MetricQuery(name=""), _BOTH, since="2026-01-01 00:00:00")

    assert statement.sql.startswith("SELECT count() FROM (SELECT n FROM (SELECT 1 AS n FROM")
    assert statement.sql.count("TimeUnix > %(since)s") == 2
    assert statement.params["cap"] == METRIC_COUNT_CAP + 1
