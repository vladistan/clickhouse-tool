"""Tests for the CloudTrail statement builder."""

from __future__ import annotations

import pytest

from clickhouse_tool.query.cloudtrail import CLOUDTRAIL_COLUMNS, build_cloudtrail
from clickhouse_tool.query.intents import CloudtrailQuery

pytestmark = pytest.mark.unit

_TABLE = "otel.otel_logs"


def test_the_log_source_filter_comes_first_then_the_time_window() -> None:
    statement = build_cloudtrail(CloudtrailQuery(), _TABLE)
    where = statement.sql.split(" WHERE ", 1)[1]
    assert where.startswith(
        "LogAttributes['log.source'] IN ('cloudtrail', 'aws.cloudtrail') AND Timestamp >= now()"
    )
    assert statement.sql.endswith("ORDER BY Timestamp DESC LIMIT %(limit)s")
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
    assert "positionCaseInsensitive(concat(LogAttributes['aws.resources']" in statement.sql
    assert "'.amazonaws.com'" in statement.sql


def test_a_percent_method_is_a_case_insensitive_pattern() -> None:
    statement = build_cloudtrail(CloudtrailQuery(method="Describe%"), _TABLE)
    assert "ILIKE %(method)s" in statement.sql
