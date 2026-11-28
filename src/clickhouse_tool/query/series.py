"""Builders for `metrics series` (attribute values per metric) and `metrics rate` (window deltas)."""

from __future__ import annotations

import re

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import SqlStatement
from clickhouse_tool.query.builder import (
    _CUMULATIVE_DT,
    _DELTA_DT,
    _NANOS,
    _RATE_ELIGIBLE,
    _SERVICE_EXPR,
    _host_expr,
    _series_hash,
)
from clickhouse_tool.query.intents import MetricSource, RateQuery, SeriesQuery
from clickhouse_tool.query.predicates import Predicate, host_predicate, time_predicate
from clickhouse_tool.query.timerange import parse_time_range

SERIES_COLUMNS = ("HostName", "ServiceName", "ScopeName")
# An attribute key becomes a column alias, so it is limited to plain characters.
_KEY = re.compile(r"^[A-Za-z0-9_.-]+$")
_FRAME = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
_KEYS_TOP = 30


def _where(predicates: list[Predicate]) -> tuple[str, dict[str, object]]:
    params: dict[str, object] = {}
    for predicate in predicates:
        params.update(predicate.params)
    return " WHERE " + " AND ".join(p.sql for p in predicates), params


def _series_filters(query: SeriesQuery, source: MetricSource) -> list[Predicate]:
    if (query.name is None) == (query.like is None):
        raise ConfigError("give a metric NAME or --like PATTERN, not both and not neither")
    if query.like is not None:
        name = Predicate("MetricName LIKE %(like)s", {"like": query.like})
    else:
        name = Predicate("MetricName = %(name)s", {"name": query.name})
    filters = [name, time_predicate(query.window, column="TimeUnix")]
    if query.host is not None:
        filters.append(host_predicate(query.host, column=_host_expr(source)))
    return filters


def _attribute_expr(by: str, source: MetricSource) -> str:
    """A metric column for HostName, ServiceName, ScopeName; else the attribute key's value."""
    if by == "HostName":
        return _host_expr(source)
    if by == "ServiceName":
        return _SERVICE_EXPR
    if by == "ScopeName":
        return "ScopeName"
    return "if(mapContains(Attributes, %(by)s), Attributes[%(by)s], ResourceAttributes[%(by)s])"


def build_metric_series(query: SeriesQuery, sources: tuple[MetricSource, ...]) -> SqlStatement:
    """Series count and last sample per attribute value (``by``), or per attribute key (``keys``).

    ``per_host`` adds the host to the grouping. Samples without the attribute are skipped.
    """
    if query.keys == (query.by is not None):
        raise ConfigError("give --by ATTRIBUTE or --keys")
    selects: list[str] = []
    params: dict[str, object] = {}
    for source in sources:
        where, source_params = _where(_series_filters(query, source))
        params.update(source_params)
        sid = _series_hash(source)
        if query.keys:
            selects.append(
                f"SELECT {sid} AS sid, TimeUnix AS ts, k, v "  # noqa: S608
                f"FROM {source.table} ARRAY JOIN mapKeys(Attributes) AS k, "
                f"mapValues(Attributes) AS v{where}"
            )
            continue
        by = query.by or ""
        params["by"] = by
        selects.append(
            f"SELECT {_host_expr(source)} AS host, {_attribute_expr(by, source)} AS value, "  # noqa: S608
            f"{sid} AS sid, TimeUnix AS ts FROM {source.table}{where}"
        )
    union = " UNION ALL ".join(selects)
    if query.keys:
        sql = (
            "SELECT k AS key, uniqExact(v) AS distinct_values, uniqExact(sid) AS series, "  # noqa: S608
            f"max(ts) AS last_seen FROM ({union}) GROUP BY key "
            "ORDER BY distinct_values DESC, key LIMIT %(limit)s"
        )
        params["limit"] = min(query.limit, _KEYS_TOP)
        return SqlStatement(sql=sql, params=params)
    host = "host, " if query.per_host else ""
    sql = (
        f"SELECT {host}value, uniqExact(sid) AS series, max(ts) AS last_seen "  # noqa: S608
        f"FROM ({union}) WHERE value != '' GROUP BY {host}value "
        f"ORDER BY {host}series DESC, value LIMIT %(limit)s"
    )
    params["limit"] = query.limit
    return SqlStatement(sql=sql, params=params)


def _step_select(source: MetricSource, which: int, pname: str, query: RateQuery) -> str:
    """Per-sample counter steps of one metric: ``dv`` (kept delta) and ``kdt`` (its seconds)."""
    sid = _series_hash(source)
    over = f"OVER (PARTITION BY {sid} ORDER BY TimeUnix {_FRAME})"
    predicates = [
        Predicate(f"MetricName = %({pname})s", {}),
        Predicate(_RATE_ELIGIBLE, {}),
        time_predicate(query.window, pname="rb", column="TimeUnix"),
    ]
    if query.host is not None:
        predicates.append(host_predicate(query.host, column=_host_expr(source)))
    where, _ = _where(predicates)
    cumulative = (
        f"(temporality = 2 AND {_NANOS}(prev_ts) > 0 AND {_CUMULATIVE_DT} > 0 "
        "AND value >= prev_value)"
    )
    delta = f"(temporality = 1 AND {_DELTA_DT} > 0)"
    inner = (
        f"SELECT {_host_expr(source)} AS host, Attributes AS attrs, TimeUnix AS ts, Value AS value, "  # noqa: S608
        "AggregationTemporality AS temporality, StartTimeUnix AS start_ts, "
        f"lagInFrame(Value) {over} AS prev_value, lagInFrame(TimeUnix) {over} AS prev_ts "
        f"FROM {source.table}{where}"
    )
    window = time_predicate(query.window, pname="rw", column="ts")
    return (
        f"SELECT {which} AS w, host, attrs, ts, multiIf({delta}, value, {cumulative}, "  # noqa: S608
        f"value - prev_value, 0) AS dv, multiIf({delta}, {_DELTA_DT}, {cumulative}, "
        f"{_CUMULATIVE_DT}, 0) AS kdt FROM ({inner}) WHERE {window.sql}"
    )


def build_metric_rate(query: RateQuery, sources: tuple[MetricSource, ...]) -> SqlStatement:
    """Window delta and rate of a counter, or the ratio of its delta to ``per``'s, per group.

    A step down is a counter reset: that step and its seconds are dropped. Samples are read
    over twice the window so the first in-window sample has a step.
    """
    sums = tuple(source for source in sources if source.kind == "sum")
    if not sums:
        raise ConfigError("counters live in the sum table, which this profile does not have")
    by = query.by
    if by not in ("host", "attrs") and not _KEY.match(by):
        raise ConfigError(f"--by '{by}' must be host, attrs or a plain attribute key")
    count, _ = parse_time_range(query.window)
    params: dict[str, object] = {"rb_count": count * 2, "rw_count": count, "m0": query.name}
    names = [query.name]
    if query.per is not None:
        params["m1"] = query.per
        names.append(query.per)
    steps = [
        _step_select(source, which, f"m{which}", query)
        for which in range(len(names))
        for source in sums
    ]
    if query.host is not None:
        params["host"] = query.host
    group = {"host": "", "attrs": ", attrs"}.get(by, ", attrs[%(by)s] AS `" + by + "`")
    key = "" if by == "host" else (", attrs" if by == "attrs" else f", `{by}`")
    if by not in ("host", "attrs"):
        params["by"] = by
    measures = "sumIf(dv, w = 0) AS delta, "
    if query.per is None:
        measures += "sumIf(kdt, w = 0) AS seconds, if(seconds > 0, delta / seconds, NULL) AS rate"
    else:
        measures += (
            "sumIf(dv, w = 1) AS delta_per, if(delta_per > 0, delta / delta_per, NULL) AS ratio"
        )
    sql = (
        f"SELECT host{group}, {measures} FROM ({' UNION ALL '.join(steps)}) "  # noqa: S608
        f"GROUP BY host{key} HAVING countIf(w = 0) > 0 ORDER BY host{key} LIMIT %(limit)s"
    )
    params["limit"] = query.limit
    return SqlStatement(sql=sql, params=params)
