"""Builders for the `facets` verb: attribute keys of one log service, with their values."""

from __future__ import annotations

from clickhouse_tool.core.models import SqlStatement
from clickhouse_tool.query.predicates import Predicate, service_predicate, time_predicate

DEFAULT_SAMPLE = 20000
TOP_VALUES = 5
# Attribute map column and the scope name shown for it.
SCOPES = (("LogAttributes", "log"), ("ResourceAttributes", "resource"))
_SERVICE_NAME_CAP = 5000


def _sample_where(service: str, window: str) -> tuple[str, dict[str, object]]:
    predicates: list[Predicate] = [time_predicate(window, "fw"), service_predicate(service)]
    params: dict[str, object] = {}
    for predicate in predicates:
        params.update(predicate.params)
    return " AND ".join(p.sql for p in predicates), params


def build_attribute_facets(service: str, window: str, table: str, sample: int) -> SqlStatement:
    """Per attribute key: distinct values, rows carrying it and the top values with row counts.

    The statistics cover the first ``sample`` rows of the window, read by a LIMIT subquery.
    """
    where, params = _sample_where(service, window)
    params["sample"] = sample
    params["top"] = TOP_VALUES
    pairs = ", ".join(
        f"arrayMap(kv -> ('{scope}', kv.1, kv.2), CAST({column}, 'Array(Tuple(String, String))'))"
        for column, scope in SCOPES
    )
    sql = (
        f"WITH sample AS (SELECT {', '.join(column for column, _ in SCOPES)} FROM {table} "  # noqa: S608
        f"WHERE {where} LIMIT %(sample)s) "
        "SELECT scope, key, count() AS distinct_values, sum(n) AS rows, "
        "arraySlice(arrayReverseSort(groupArray((n, value))), 1, %(top)s) AS top_values "
        "FROM (SELECT t.1 AS scope, t.2 AS key, t.3 AS value, count() AS n FROM sample "
        f"ARRAY JOIN arrayConcat({pairs}) AS t GROUP BY scope, key, value) "
        "GROUP BY scope, key ORDER BY scope, rows DESC, key"
    )
    return SqlStatement(sql=sql, params=params)


def build_service_names(window: str, table: str) -> SqlStatement:
    """The service names with rows in the window, for the closest-name hint."""
    predicate = time_predicate(window, "fw")
    sql = (
        f"SELECT DISTINCT ServiceName FROM {table} WHERE {predicate.sql} "  # noqa: S608
        f"LIMIT {_SERVICE_NAME_CAP}"
    )
    return SqlStatement(sql=sql, params=dict(predicate.params))
