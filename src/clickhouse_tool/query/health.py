"""Builders for the source-health verbs: sources, seen, gaps and flow exporters.

Each builder returns one statement that aggregates in ClickHouse over a bounded window.
User values bind as parameters.
"""

from __future__ import annotations

from dataclasses import replace

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import SqlStatement
from clickhouse_tool.query.builder import _SERVICE_EXPR, FLOW_LATE_ARRIVAL, _host_expr
from clickhouse_tool.query.intents import GapQuery, LogSource, MetricSource, SourcesQuery
from clickhouse_tool.query.predicates import (
    Predicate,
    host_predicate,
    metric_name_predicate,
    time_predicate,
)
from clickhouse_tool.query.timerange import parse_time_range, window_seconds

SOURCES_BY = ("host", "service", "exporter", "scope")
SOURCES_SORT = ("age", "rows", "name")
GAPS_SORT = ("length", "time")
# Aliases that name a host besides ``host.name``; an absent key reads as an empty string.
HOST_ALIAS_KEYS = (
    "host.name",
    "host.id",
    "host.fqdn",
    "cloud.instance.id",
    "ec2.tag.Name",
    "aws.ec2.name",
)
FLOW_SOURCE = "if(notEmpty(exporter), exporter, cloud)"
_ALIAS_WINDOW = "1h"
_NAME_CAP = 20000
_SORT_SQL = {
    "age": "age_s DESC, kind, source",
    "rows": "rows DESC, kind, source",
    "name": "source, kind",
}


def log_host_expr(source: LogSource) -> str:
    """The ``HostName`` column when the table has it, else the ``host.name`` resource attribute."""
    return _host_expr(MetricSource("logs", source.table, source.has_host))


def flow_window(window: str, pname: str = "fw") -> Predicate:
    """Flows loaded within ``window``; ``start_time`` bounds the scan to recent partitions."""
    count, unit = parse_time_range(window)
    sql = (
        f"loaded_at >= now() - INTERVAL %({pname}_count)s {unit} "
        f"AND start_time >= now() - INTERVAL %({pname}_count)s {unit} "
        f"- INTERVAL {FLOW_LATE_ARRIVAL}"
    )
    return Predicate(sql, {f"{pname}_count": count})


def _where(*predicates: Predicate) -> tuple[str, dict[str, object]]:
    params: dict[str, object] = {}
    for predicate in predicates:
        params.update(predicate.params)
    return " WHERE " + " AND ".join(p.sql for p in predicates), params


def _source_branches(
    query: SourcesQuery,
    logs: LogSource | None,
    metrics: tuple[MetricSource, ...],
    flow_table: str | None,
    *,
    cheap: bool = False,
) -> list[tuple[str, dict[str, object]]]:
    """One ``SELECT kind, source, seen`` per store the query covers, with its parameters.

    ``cheap`` names hosts and services from their columns only, skipping the attribute maps.
    """
    branches: list[tuple[str, dict[str, object]]] = []
    if logs is not None and "logs" in query.kinds and query.by != "exporter":
        host = "HostName" if cheap and logs.has_host else log_host_expr(logs)
        name = {
            "host": f"if(notEmpty(ServiceName), concat({host}, '/', ServiceName), {host})",
            "service": "ServiceName",
            "scope": "concat(ScopeName, ' ', ScopeVersion)",
        }[query.by]
        seen = "InsertedAt" if logs.has_inserted_at else "toDateTime(Timestamp)"
        where, params = _where(time_predicate(query.window, "lw"))
        branches.append(
            (
                f"SELECT 'logs' AS kind, {name} AS source, {seen} AS seen FROM {logs.table}{where}",  # noqa: S608
                params,
            )
        )
    if "metrics" in query.kinds and query.by != "exporter":
        for source in metrics:
            name = {
                "host": "HostName" if cheap and source.has_host else _host_expr(source),
                "service": "ServiceName" if cheap else _SERVICE_EXPR,
                "scope": "concat(ScopeName, ' ', ScopeVersion)",
            }[query.by]
            where, params = _where(time_predicate(query.window, "mw", column="TimeUnix"))
            branches.append(
                (
                    f"SELECT 'metrics' AS kind, {name} AS source, toDateTime(TimeUnix) AS seen FROM {source.table}{where}",  # noqa: S608
                    params,
                )
            )
    if flow_table is not None and "flows" in query.kinds and query.by in ("host", "exporter"):
        where, params = _where(flow_window(query.window))
        branches.append(
            (
                f"SELECT 'flows' AS kind, {FLOW_SOURCE} AS source, loaded_at AS seen FROM {flow_table}{where}",  # noqa: S608
                params,
            )
        )
    return branches


def build_sources(
    query: SourcesQuery,
    logs: LogSource | None,
    metrics: tuple[MetricSource, ...],
    flow_table: str | None,
) -> SqlStatement:
    """One row per source: rows, first and last seen, active seconds and age, over the window.

    Logs read ``InsertedAt`` when the table has it; metrics read ``TimeUnix``; flows ``loaded_at``.
    """
    if query.by not in SOURCES_BY:
        raise ConfigError(f"unknown --by '{query.by}'; accepted: {', '.join(SOURCES_BY)}")
    if query.sort not in _SORT_SQL:
        raise ConfigError(f"unknown --sort '{query.sort}'; accepted: {', '.join(SOURCES_SORT)}")
    branches = _source_branches(query, logs, metrics, flow_table)
    if not branches:
        raise ConfigError(f"no source of the chosen --kind is grouped by '{query.by}'")
    params: dict[str, object] = {"limit": query.limit}
    for _, branch_params in branches:
        params.update(branch_params)
    outer = ""
    if query.contains is not None:
        outer = " WHERE positionCaseInsensitive(source, %(contains)s) > 0"
        params["contains"] = query.contains
    union = " UNION ALL ".join(sql for sql, _ in branches)
    sql = (
        "SELECT kind, source, count() AS rows, min(seen) AS first_seen, max(seen) AS last_seen, "  # noqa: S608
        "uniq(toUnixTimestamp(seen)) AS active_s, dateDiff('second', max(seen), now()) AS age_s "
        f"FROM ({union}){outer} GROUP BY kind, source "
        f"ORDER BY {_SORT_SQL[query.sort]} LIMIT %(limit)s"
    )
    return SqlStatement(sql=sql, params=params)


def _history(
    branches: list[tuple[str, dict[str, object]]],
    contains: str | None = None,
    *,
    cadence: bool = True,
) -> SqlStatement:
    """Last arrival, age and median gap between arrival seconds per ``kind, source``.

    Without ``cadence`` the median is NULL and no per-second grouping is read, which is cheaper.
    """
    params: dict[str, object] = {}
    for _, branch_params in branches:
        params.update(branch_params)
    outer = ""
    if contains is not None:
        outer = " WHERE positionCaseInsensitive(source, %(contains)s) > 0"
        params["contains"] = contains
    union = " UNION ALL ".join(sql for sql, _ in branches)
    head = "SELECT kind, source, max(seen) AS last_seen, dateDiff('second', max(seen), now()) AS age_s, "
    if not cadence:
        sql = (
            f"{head}CAST(NULL AS Nullable(Float64)) AS median_gap_s "
            f"FROM ({union}){outer} GROUP BY kind, source LIMIT {_NAME_CAP}"
        )
        return SqlStatement(sql=sql, params=params)
    frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    sql = (
        f"{head}"  # noqa: S608
        "if(countIf(gap > 0) > 0, quantileIf(0.5)(gap, gap > 0), NULL) AS median_gap_s FROM ("
        "SELECT kind, source, seen, dateDiff('second', lagInFrame(seen, 1, seen) OVER w, seen) "
        f"AS gap FROM (SELECT kind, source, seen FROM ({union}){outer} GROUP BY kind, source, seen) "
        f"WINDOW w AS (PARTITION BY kind, source ORDER BY seen {frame})) "
        f"GROUP BY kind, source LIMIT {_NAME_CAP}"
    )
    return SqlStatement(sql=sql, params=params)


def build_sources_history(
    query: SourcesQuery,
    logs: LogSource | None,
    metrics: tuple[MetricSource, ...],
    flow_table: str | None,
    lookback: str,
) -> tuple[SqlStatement, ...]:
    """History over ``lookback``: flows with a median arrival gap; logs and metrics with last arrival."""
    wide = replace(query, window=lookback)
    branches = _source_branches(wide, logs, metrics, flow_table, cheap=True)
    flows = [b for b in branches if "'flows' AS kind" in b[0]]
    other = [b for b in branches if b not in flows]
    statements = []
    if flows:
        statements.append(_history(flows, query.contains))
    if other:
        statements.append(_history(other, query.contains, cadence=False))
    return tuple(statements)


def build_flow_history(table: str, lookback: str) -> SqlStatement:
    """Per exporter over ``lookback``: last arrival, age and median gap between arrival seconds."""
    query = SourcesQuery(window=lookback, by="exporter", kinds=("flows",))
    return _history(_source_branches(query, None, (), table))


def _name_match(candidates: list[str], term: str) -> Predicate:
    """Case-insensitive match of ``term`` to a name or the first label of a dotted name."""
    names = ", ".join(f"lower({expr})" for expr in candidates)
    sql = f"arrayExists(n -> n = %(seen)s OR startsWith(n, concat(%(seen)s, '.')), [{names}])"
    return Predicate(sql, {"seen": term.lower()})


def _alias_exprs(host: str) -> list[str]:
    return [host, *(f"ResourceAttributes['{key}']" for key in HOST_ALIAS_KEYS)]


def build_seen_names(
    term: str, window: str, logs: LogSource, metric: MetricSource | None
) -> SqlStatement:
    """Host names and addresses of what ``term`` matches by name, instance id or EC2 tag.

    A table matches by ``HostName`` over the window, and by every alias over the last hour
    only. That keeps the scan of the resource attribute maps small.
    """
    alias_window = window if window_seconds(window) <= 3600 else _ALIAS_WINDOW
    stores = [(logs.table, log_host_expr(logs), logs.has_host, "Timestamp", "l")]
    if metric is not None:
        stores.append((metric.table, _host_expr(metric), metric.has_host, "TimeUnix", "m"))
    selects: list[str] = []
    params: dict[str, object] = {}
    for table, host, has_host, column, prefix in stores:
        for span, candidates, pname in (
            (window, ["HostName"] if has_host else [host], prefix + "w"),
            (alias_window, _alias_exprs(host), prefix + "a"),
        ):
            where, extra = _where(
                time_predicate(span, pname, column=column), _name_match(candidates, term)
            )
            params.update(extra)
            selects.append(
                f"SELECT {host} AS name, ResourceAttributes['host.ip'] AS ip "  # noqa: S608
                f"FROM {table}{where}"
            )
    sql = (
        f"SELECT name, anyLast(ip) AS ip FROM ({' UNION ALL '.join(selects)}) "  # noqa: S608
        "WHERE name != '' GROUP BY name ORDER BY name LIMIT 50"
    )
    return SqlStatement(sql=sql, params=params)


def build_seen_logs(names: tuple[str, ...], window: str, logs: LogSource) -> SqlStatement:
    """Rows, first and last sample of the named hosts' logs, by service and collector version."""
    column = "HostName" if logs.has_host else log_host_expr(logs)
    named = Predicate(f"has(%(names)s, {column})", {"names": list(names)})
    where, params = _where(time_predicate(window, "lw"), named)
    sql = (
        f"SELECT {_SERVICE_EXPR} AS service, ScopeVersion AS version, count() AS rows, "  # noqa: S608
        f"min(Timestamp) AS first_seen, max(Timestamp) AS last_seen FROM {logs.table}{where} "
        "GROUP BY service, version"
    )
    return SqlStatement(sql=sql, params=params)


def _seen_metric_union(
    names: tuple[str, ...], window: str, metrics: tuple[MetricSource, ...], projection: str
) -> SqlStatement:
    params: dict[str, object] = {}
    selects = []
    for source in metrics:
        # The HostName column is cheap to read; the resource attribute map is not.
        column = "HostName" if source.has_host else _host_expr(source)
        named = Predicate(f"has(%(names)s, {column})", {"names": list(names)})
        where, params = _where(time_predicate(window, "mw", column="TimeUnix"), named)
        selects.append(f"SELECT {projection} FROM {source.table}{where}")  # noqa: S608
    return SqlStatement(sql=" UNION ALL ".join(selects), params=params)


def build_seen_metrics(
    names: tuple[str, ...], window: str, metrics: tuple[MetricSource, ...]
) -> SqlStatement:
    """Rows, first and last sample of each metric the named hosts sent, most rows first."""
    inner = _seen_metric_union(names, window, metrics, "MetricName AS metric, TimeUnix AS ts")
    sql = (
        "SELECT metric, count() AS rows, min(ts) AS first_seen, max(ts) AS last_seen "  # noqa: S608
        f"FROM ({inner.sql}) GROUP BY metric ORDER BY rows DESC, metric"
    )
    return SqlStatement(sql=sql, params=inner.params)


def build_seen_metric_meta(
    names: tuple[str, ...], window: str, metrics: tuple[MetricSource, ...]
) -> SqlStatement:
    """Rows, first and last sample of the named hosts' metrics, by service and collector version."""
    projection = f"{_SERVICE_EXPR} AS service, ScopeVersion AS version, TimeUnix AS ts"
    inner = _seen_metric_union(names, window, metrics, projection)
    sql = (
        "SELECT service, version, count() AS rows, min(ts) AS first_seen, "  # noqa: S608
        f"max(ts) AS last_seen FROM ({inner.sql}) GROUP BY service, version"
    )
    return SqlStatement(sql=sql, params=inner.params)


def build_seen_flows(addresses: tuple[str, ...], window: str, flow_table: str) -> SqlStatement:
    """Rows and first and last arrival of flows whose exporter is one of ``addresses``."""
    named = Predicate("has(%(addresses)s, exporter)", {"addresses": list(addresses)})
    where, params = _where(flow_window(window), named)
    sql = (
        "SELECT exporter, count() AS rows, min(loaded_at) AS first_seen, "  # noqa: S608
        f"max(loaded_at) AS last_seen FROM {flow_table}{where} GROUP BY exporter"
    )
    return SqlStatement(sql=sql, params=params)


def build_host_names(window: str, logs: LogSource, metric: MetricSource | None) -> SqlStatement:
    """Distinct host names in the window, for the closest-name hint. Stops after 3 s with what it has."""
    where, params = _where(time_predicate(window, "lw"))
    selects = [f"SELECT {log_host_expr(logs)} AS name FROM {logs.table}{where}"]  # noqa: S608
    if metric is not None:
        where, extra = _where(time_predicate(window, "mw", column="TimeUnix"))
        params.update(extra)
        selects.append(f"SELECT {_host_expr(metric)} AS name FROM {metric.table}{where}")  # noqa: S608
    sql = (
        f"SELECT DISTINCT name FROM ({' UNION ALL '.join(selects)}) "  # noqa: S608
        f"WHERE name != '' LIMIT {_NAME_CAP}"
    )
    settings = {"max_execution_time": 3, "timeout_overflow_mode": "break"}
    return SqlStatement(sql=sql, params=params, settings=settings)


def build_gaps(
    query: GapQuery, logs: LogSource | None, metrics: tuple[MetricSource, ...]
) -> SqlStatement:
    """Silent periods of at least ``min_gap`` per host, service and metric series.

    Includes both window edges: flag ``ongoing`` runs to now, flag ``window start`` from the window start.
    """
    if query.sort not in GAPS_SORT:
        raise ConfigError(f"unknown --sort '{query.sort}'; accepted: {', '.join(GAPS_SORT)}")
    selects: list[str] = []
    params: dict[str, object] = {}
    if query.logs:
        if logs is None:
            raise ConfigError("this profile has no logs table")
        host = log_host_expr(logs)
        predicates = [time_predicate(query.window, "gw")]
        if query.host is not None:
            predicates.append(host_predicate(query.host, column=host))
        where, params = _where(*predicates)
        selects.append(
            f"SELECT {host} AS host, '' AS service, 'logs' AS metric, "  # noqa: S608
            f"toDateTime(Timestamp) AS t FROM {logs.table}{where}"
        )
    else:
        if query.metric is None:
            raise ConfigError("--metric is required unless --kind logs")
        for source in metrics:
            host = _host_expr(source)
            predicates = [
                time_predicate(query.window, "gw", column="TimeUnix"),
                metric_name_predicate(query.metric),
            ]
            if query.host is not None:
                predicates.append(host_predicate(query.host, column=host))
            where, params = _where(*predicates)
            selects.append(
                f"SELECT {host} AS host, {_SERVICE_EXPR} AS service, MetricName AS metric, "  # noqa: S608
                f"toDateTime(TimeUnix) AS t FROM {source.table}{where}"
            )
    count, unit = parse_time_range(query.window)
    params["min_s"] = window_seconds(query.min_gap)
    params["limit"] = query.limit
    frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    union = " UNION ALL ".join(selects)
    order = "secs DESC, gap_start" if query.sort == "length" else "gap_start, host, metric"
    sql = (
        "SELECT host, service, metric, g.1 AS gap_start, g.2 AS gap_end, g.3 AS flag, "  # noqa: S608
        "dateDiff('second', g.1, g.2) AS secs FROM ("
        "SELECT host, service, metric, arrayJoin(["
        "(prev_t, t, '', toUInt8(toUnixTimestamp(prev_t) > 0)), "
        f"(toDateTime(now() - INTERVAL {count} {unit}), t, 'window start', "
        "toUInt8(toUnixTimestamp(prev_t) = 0)), "
        "(t, toDateTime(now()), 'ongoing', toUInt8(toUnixTimestamp(next_t) = 0))]) AS g FROM ("
        "SELECT host, service, metric, t, "
        "lagInFrame(t, 1, toDateTime(0)) OVER w AS prev_t, "
        "leadInFrame(t, 1, toDateTime(0)) OVER w AS next_t "
        f"FROM (SELECT host, service, metric, t FROM ({union}) GROUP BY host, service, metric, t) "
        f"WINDOW w AS (PARTITION BY host, service, metric ORDER BY t {frame}))) "
        f"WHERE g.4 = 1 AND secs >= %(min_s)s ORDER BY {order} LIMIT %(limit)s"
    )
    return SqlStatement(sql=sql, params=params)


def build_flow_exporters(table: str, window: str) -> SqlStatement:
    """Per exporter: rows, last arrival and flow start, arrival age, ingest lag p50 and min.

    Lag is ``loaded_at`` minus ``end_time``. A cloud flow row has no exporter, so its cloud names it.
    """
    where, params = _where(flow_window(window))
    lag = "dateDiff('second', end_time, loaded_at)"
    sql = (
        f"SELECT {FLOW_SOURCE} AS exporter, count() AS rows, max(loaded_at) AS last_arrival, "  # noqa: S608
        "max(start_time) AS last_start, dateDiff('second', max(loaded_at), now()) AS age_s, "
        f"quantile(0.5)({lag}) AS lag_p50, min({lag}) AS lag_min "
        f"FROM {table}{where} GROUP BY exporter ORDER BY exporter"
    )
    return SqlStatement(sql=sql, params=params)
