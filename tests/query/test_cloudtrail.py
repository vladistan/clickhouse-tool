"""Tests for the CloudTrail statement builder."""

from __future__ import annotations

import pytest

from clickhouse_tool.core.models import TimeSlice
from clickhouse_tool.query.cloudtrail import (
    CLOUDTRAIL_COLUMNS,
    build_cloudtrail,
    build_cloudtrail_bounds,
)
from clickhouse_tool.query.intents import CloudtrailQuery

pytestmark = pytest.mark.unit

_TABLE = "otel.otel_logs"


def test_the_log_source_filter_comes_first_then_the_time_window() -> None:
    statement = build_cloudtrail(CloudtrailQuery(), _TABLE)
    where = statement.sql.split(" WHERE ", 1)[1]
    assert where.startswith(
        "LogAttributes['log.source'] IN ('cloudtrail', 'aws.cloudtrail') AND Timestamp >= now()"
    )
    assert statement.sql.endswith(
        "ORDER BY toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC LIMIT %(limit)s"
    )
    assert statement.params == {"limit": 100, "tr_count": 24}


def test_the_columns_are_the_documented_ones_in_utc() -> None:
    sql = build_cloudtrail(CloudtrailQuery(), _TABLE).sql
    for name in CLOUDTRAIL_COLUMNS:
        assert f" AS {name}" in sql
    assert "'%Y-%m-%d %H:%i:%S', 'UTC') AS time" in sql
    assert "splitByChar('/'" in sql


def test_each_filter_binds_its_value() -> None:
    statement = build_cloudtrail(
        CloudtrailQuery(
            instance="i-0abc", principal="Admin", method="RunInstances", service="ec2", errors=True
        ),
        _TABLE,
    )
    assert statement.params["instance"] == "i-0abc"
    assert statement.params["principal"] == "Admin"
    assert statement.params["method"] == "RunInstances"
    assert statement.params["service"] == "ec2"
    assert "= %(method)s" in statement.sql
    assert "notEmpty(LogAttributes['aws.error.code'])" in statement.sql
    assert "'.amazonaws.com'" in statement.sql
    assert " OR " not in statement.sql


def test_instance_searches_resources_parameters_response_and_principal_arn() -> None:
    sql = build_cloudtrail(CloudtrailQuery(instance="i-0abc"), _TABLE).sql
    assert (
        "positionCaseInsensitive(concat(LogAttributes['aws.resources'], '\\n', "
        "LogAttributes['aws.request.parameters'], '\\n', "
        "LogAttributes['aws.response.elements'], '\\n', "
        "LogAttributes['aws.principal.arn']), %(instance)s) > 0"
    ) in sql
    assert " OR " not in sql


def test_principal_searches_the_arn_and_the_user_name() -> None:
    statement = build_cloudtrail(CloudtrailQuery(principal="deploy"), _TABLE)
    assert (
        "positionCaseInsensitive(concat(LogAttributes['aws.principal.arn'], '\\n', "
        "LogAttributes['user.name']), %(principal)s) > 0"
    ) in statement.sql
    assert statement.params["principal"] == "deploy"
    assert " OR " not in statement.sql


def test_the_principal_column_falls_back_to_the_service_then_the_user_name() -> None:
    sql = build_cloudtrail(CloudtrailQuery(), _TABLE).sql
    assert (
        "notEmpty(LogAttributes['aws.user_identity.invoked_by']), "
        "LogAttributes['aws.user_identity.invoked_by'], LogAttributes['user.name']) AS principal"
    ) in sql


def test_a_percent_method_is_a_case_insensitive_pattern() -> None:
    statement = build_cloudtrail(CloudtrailQuery(method="Describe%"), _TABLE)
    assert "ILIKE %(method)s" in statement.sql


def test_a_slice_replaces_the_window_with_half_open_epoch_bounds() -> None:
    statement = build_cloudtrail(
        CloudtrailQuery(errors=True, window="7d"), _TABLE, TimeSlice(600, 900, False, 7)
    )
    assert (
        "Timestamp >= toDateTime(%(win_start)s) "
        "AND toDate(Timestamp) >= toDate(toDateTime(%(win_start)s)) "
        "AND Timestamp < toDateTime(%(win_end)s) AND notEmpty"
    ) in statement.sql
    assert "now()" not in statement.sql
    assert statement.params == {"limit": 7, "win_start": 600, "win_end": 900}


def test_the_newest_slice_includes_its_end() -> None:
    sql = build_cloudtrail(CloudtrailQuery(), _TABLE, TimeSlice(600, 900, True, 5)).sql
    assert "Timestamp <= toDateTime(%(win_end)s)" in sql


def test_the_bounds_come_from_the_server_clock_and_calendar() -> None:
    statement = build_cloudtrail_bounds("2M")
    assert statement.sql == (
        "SELECT toUnixTimestamp(now()), toUnixTimestamp(now() - INTERVAL %(tr_count)s MONTH)"
    )
    assert statement.params == {"tr_count": 2}
