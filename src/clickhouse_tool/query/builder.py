"""Pure functions turning an intent into a parameterized SqlStatement.

One builder per intent type. The count builder assembles its own
statement from the intent's filters instead of editing another
builder's rendered SQL.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import SqlStatement
from clickhouse_tool.query.columns import (
    COLUMN_MAP,
    DEFAULT_LOG_COLS,
    LAG_COLUMN,
    lag_expression,
    source_expression,
    validate_columns,
)
from clickhouse_tool.query.intents import (
    CountIntent,
    FacetIntent,
    Filters,
    FlowQuery,
    LiftIntent,
    ListIntent,
    LogsIntent,
    MetricQuery,
    MetricSource,
)
from clickhouse_tool.query.predicates import (
    Predicate,
    address_predicate,
    build_search_predicate,
    container_predicate,
    host_predicate,
    level_predicate,
    match_predicate,
    metric_name_predicate,
    namespace_predicate,
    port_predicate,
    protocol_predicate,
    service_predicate,
    since_predicate,
    time_predicate,
)
from clickhouse_tool.query.sort import canonicalise_sort
from clickhouse_tool.query.tables import SYSTEM_TABLES, validate_table
from clickhouse_tool.query.timerange import parse_time_range

# 20 is a comfortable interactive page size for row output. FacetIntent.limit
# stays 200 (query/intents.py) -- a facet list is a distribution summary,
# not a page of rows, and the two are deliberately different (see test
# pinning it).
_DEFAULT_ROW_LIMIT = 20

NAMESPACE_ATTRIBUTE = "ResourceAttributes['k8s.namespace.name']"


def _assemble_predicates(
    filters: Filters,
) -> tuple[list[str], dict[str, object], dict[str, object]]:
    clauses: list[str] = []
    params: dict[str, object] = {}
    meta: dict[str, object] = {}

    if filters.host is not None:
        predicate = host_predicate(filters.host)
        clauses.append(predicate.sql)
        params.update(predicate.params)
    if filters.service is not None:
        predicate = service_predicate(filters.service)
        clauses.append(predicate.sql)
        params.update(predicate.params)
    if filters.source is not None:
        predicate = match_predicate(
            source_expression(filters.has_namespace), filters.source, "source"
        )
        clauses.append(predicate.sql)
        params.update(predicate.params)
    if filters.namespace is not None:
        column = "Namespace" if filters.has_namespace else NAMESPACE_ATTRIBUTE
        predicate = namespace_predicate(filters.namespace, column=column)
        clauses.append(predicate.sql)
        params.update(predicate.params)
    if filters.container is not None:
        predicate = container_predicate(filters.container)
        clauses.append(predicate.sql)
        params.update(predicate.params)
        meta["container_preflight_required"] = True
    if filters.level is not None:
        predicate = level_predicate(filters.level)
        clauses.append(predicate.sql)
        params.update(predicate.params)
    if filters.time_range is not None:
        predicate = time_predicate(filters.time_range, upper_bound=not filters.include_future)
        clauses.append(predicate.sql)
        params.update(predicate.params)
    if filters.search is not None:
        predicate, strategy = build_search_predicate(filters.search)
        clauses.append(predicate.sql)
        params.update(predicate.params)
        meta["search_strategy"] = strategy

    return clauses, params, meta


def _where_clause(clauses: list[str]) -> str:
    if not clauses:
        return ""
    return " WHERE " + " AND ".join(clauses)


def _projection(columns: tuple[str, ...] | None, full: bool, raw: bool) -> str:
    if full or raw:
        return "*"
    names = validate_columns(columns or DEFAULT_LOG_COLS)
    return ", ".join(f"{COLUMN_MAP[name]} AS {name}" for name in names)


def _narrow_meta(intent: LogsIntent, *hidden: str) -> tuple[str, ...]:
    return (*validate_columns(intent.columns or DEFAULT_LOG_COLS), *hidden)


def _hidden_projection(intent: LogsIntent) -> tuple[str, tuple[str, ...]]:
    """SQL suffix and aliases for the intent's hidden layout columns."""
    if not intent.hidden:
        return "", ()
    suffix = "".join(f", {expr} AS {alias}" for expr, alias in intent.hidden)
    return suffix, tuple(alias for _expr, alias in intent.hidden)


def build_logs(intent: LogsIntent, table: str, has_inserted_at: bool | None = None) -> SqlStatement:
    """Page of log rows. ``has_inserted_at`` adds the hidden lag column (narrow only)."""
    clauses, params, meta = _assemble_predicates(intent.filters)
    projection = _projection(intent.columns, intent.full, intent.raw)
    sort_sql = canonicalise_sort(intent.sort)
    limit = intent.limit if intent.limit is not None else _DEFAULT_ROW_LIMIT
    hidden: tuple[str, ...] = ()
    if has_inserted_at is not None and not (intent.full or intent.raw):
        projection += f", {lag_expression(has_inserted_at)}"
        hidden = (LAG_COLUMN,)
    if not (intent.full or intent.raw):
        suffix, aliases = _hidden_projection(intent)
        projection += suffix
        hidden += aliases

    # projection/sort come from COLUMN_MAP/SORT_ALIASES dict lookups, clauses
    # bind every user value as a parameter -- no raw user text reaches this f-string.
    sql = (
        f"SELECT {projection} FROM {table}{_where_clause(clauses)} "  # noqa: S608
        f"ORDER BY {sort_sql} LIMIT %(limit)s"
    )
    params["limit"] = limit
    if intent.full or intent.raw:
        meta["nested_output"] = True
    else:
        meta["column_names"] = _narrow_meta(intent, *hidden)
        params["tz"] = intent.tz
    return SqlStatement(sql=sql, params=params, meta=meta)


FOLLOW_BATCH_LIMIT = 5000
CURSOR_COLUMN = "__cursor_ts"
ARRIVAL_CURSOR_COLUMN = "__cursor_ins"
# A second is read only once it is this far behind the server clock, so an
# insert still landing in it cannot be skipped by the cursor.
ARRIVAL_SETTLE_S = 2
# Partition pruning for the arrival poll: late rows older than this are missed.
ARRIVAL_MAX_AGE_DAYS = 1


# Arrival cursors are epoch values, so the server session timezone cannot shift them.
_ARRIVAL_AFTER = "(toDateTime(toUInt32(%({ins})s)), fromUnixTimestamp64Nano(toInt64(%({ts})s)))"
_ARRIVAL_PROJECTION = (
    f"toString(toUnixTimestamp(InsertedAt)) AS {ARRIVAL_CURSOR_COLUMN}, "
    f"toString(toUnixTimestamp64Nano(Timestamp)) AS {CURSOR_COLUMN}"
)


def build_logs_since(
    intent: LogsIntent, table: str, since: str, has_inserted_at: bool | None = None
) -> SqlStatement:
    """Poll variant of :func:`build_logs`: rows strictly after ``since``, oldest first.

    ``since`` and :data:`CURSOR_COLUMN` are full-precision strings.
    Python's ``datetime`` truncates ``DateTime64(9)``, re-matching the
    same row on the next poll.
    """
    static_filters = replace(intent.filters, time_range=None)
    clauses, params, meta = _assemble_predicates(static_filters)
    since_pred = since_predicate(since)
    clauses.append(since_pred.sql)
    params.update(since_pred.params)

    projection = _projection(intent.columns, intent.full, intent.raw)
    hidden: tuple[str, ...] = (CURSOR_COLUMN,)
    if has_inserted_at is not None and not (intent.full or intent.raw):
        projection += f", {lag_expression(has_inserted_at)}"
        hidden = (LAG_COLUMN, CURSOR_COLUMN)
    if not (intent.full or intent.raw):
        suffix, aliases = _hidden_projection(intent)
        projection += suffix
        hidden = (*hidden[:-1], *aliases, CURSOR_COLUMN)
    projection += f", toString(Timestamp) AS {CURSOR_COLUMN}"

    # projection/clauses bind every user value as a parameter or come from
    # dict lookups -- no raw user text reaches this f-string.
    sql = (
        f"SELECT {projection} FROM {table}{_where_clause(clauses)} "  # noqa: S608
        f"ORDER BY Timestamp ASC LIMIT %(limit)s"
    )
    params["limit"] = FOLLOW_BATCH_LIMIT
    if intent.full or intent.raw:
        meta["nested_output"] = True
    else:
        meta["column_names"] = _narrow_meta(intent, *hidden)
        params["tz"] = intent.tz
    return SqlStatement(sql=sql, params=params, meta=meta)


def build_logs_since_arrival(
    intent: LogsIntent, table: str, since: tuple[str, str]
) -> SqlStatement:
    """Arrival-order poll: rows inserted after ``since`` in settled seconds.

    ``since`` is ``(InsertedAt, Timestamp)`` as epoch seconds and epoch nanoseconds. Seconds younger
    than :data:`ARRIVAL_SETTLE_S` are left for the next poll.
    """
    static_filters = replace(intent.filters, time_range=None)
    clauses, params, meta = _assemble_predicates(static_filters)
    clauses.append(
        f"(InsertedAt, Timestamp) > {_ARRIVAL_AFTER.format(ins='since_ins', ts='since_ts')}"
    )
    clauses.append(f"InsertedAt < now() - INTERVAL {ARRIVAL_SETTLE_S} SECOND")
    clauses.append(f"toDate(Timestamp) >= today() - {ARRIVAL_MAX_AGE_DAYS}")
    params["since_ins"], params["since_ts"] = since

    projection = _projection(intent.columns, intent.full, intent.raw)
    hidden: tuple[str, ...] = (ARRIVAL_CURSOR_COLUMN, CURSOR_COLUMN)
    if not (intent.full or intent.raw):
        suffix, aliases = _hidden_projection(intent)
        projection += f", {lag_expression(True)}{suffix}"
        hidden = (LAG_COLUMN, *aliases, *hidden)
    projection += f", {_ARRIVAL_PROJECTION}"

    # projection/clauses bind every user value as a parameter or come from
    # dict lookups -- no raw user text reaches this f-string.
    sql = (
        f"SELECT {projection} FROM {table}{_where_clause(clauses)} "  # noqa: S608
        f"ORDER BY InsertedAt ASC, Timestamp ASC LIMIT %(limit)s"
    )
    params["limit"] = FOLLOW_BATCH_LIMIT
    if intent.full or intent.raw:
        meta["nested_output"] = True
    else:
        meta["column_names"] = _narrow_meta(intent, *hidden)
        params["tz"] = intent.tz
    return SqlStatement(sql=sql, params=params, meta=meta)


def build_logs_window(
    intent: LogsIntent,
    table: str,
    window: tuple[int, int],
    after: tuple[str, ...] | None = None,
    *,
    arrival: bool,
    has_inserted_at: bool | None = None,
) -> SqlStatement:
    """Replay poll: rows in ``[window[0], window[1])`` epoch seconds, oldest first.

    The window is over ``InsertedAt`` (``arrival``) or ``Timestamp``. ``after`` holds the last
    row's cursor columns after a full page: the next page resumes there.
    """
    static_filters = replace(intent.filters, time_range=None)
    clauses, params, meta = _assemble_predicates(static_filters)
    column = "InsertedAt" if arrival else "Timestamp"
    clauses.append(f"{column} >= toDateTime(%(win_start)s) AND {column} < toDateTime(%(win_end)s)")
    params["win_start"], params["win_end"] = window
    if arrival:
        clauses.append(
            f"toDate(Timestamp) >= toDate(toDateTime(%(win_start)s)) - {ARRIVAL_MAX_AGE_DAYS}"
        )
        cursors: tuple[tuple[str, str], ...] = (
            (ARRIVAL_CURSOR_COLUMN, "toUnixTimestamp(InsertedAt)"),
            (CURSOR_COLUMN, "toUnixTimestamp64Nano(Timestamp)"),
        )
        order = "InsertedAt ASC, Timestamp ASC"
        if after is not None:
            clauses.append(
                f"(InsertedAt, Timestamp) > {_ARRIVAL_AFTER.format(ins='after_ins', ts='after_ts')}"
            )
            params["after_ins"], params["after_ts"] = after
    else:
        cursors = ((CURSOR_COLUMN, "Timestamp"),)
        order = "Timestamp ASC"
        if after is not None:
            clauses.append("Timestamp > toDateTime64(%(after_ts)s, 9)")
            params["after_ts"] = after[0]

    projection = _projection(intent.columns, intent.full, intent.raw)
    hidden: tuple[str, ...] = ()
    lag = True if arrival else has_inserted_at
    if not (intent.full or intent.raw):
        if lag is not None:
            projection += f", {lag_expression(lag)}"
            hidden = (LAG_COLUMN,)
        suffix, aliases = _hidden_projection(intent)
        projection += suffix
        hidden = (*hidden, *aliases)
    projection += "".join(f", toString({expr}) AS {name}" for name, expr in cursors)
    hidden = (*hidden, *(name for name, _expr in cursors))

    # projection/clauses bind every user value as a parameter or come from
    # dict lookups -- no raw user text reaches this f-string.
    sql = (
        f"SELECT {projection} FROM {table}{_where_clause(clauses)} "  # noqa: S608
        f"ORDER BY {order} LIMIT %(limit)s"
    )
    params["limit"] = FOLLOW_BATCH_LIMIT
    if intent.full or intent.raw:
        meta["nested_output"] = True
    else:
        meta["column_names"] = _narrow_meta(intent, *hidden)
        params["tz"] = intent.tz
    return SqlStatement(sql=sql, params=params, meta=meta)


def build_logs_late_count(intent: LogsIntent, table: str, window_start: int) -> SqlStatement:
    """Count rows inserted in the last 70 s whose ``Timestamp`` is before ``window_start``, already played."""
    static_filters = replace(intent.filters, time_range=None)
    clauses, params, _meta = _assemble_predicates(static_filters)
    clauses.append("InsertedAt >= now() - INTERVAL 70 SECOND")
    clauses.append("Timestamp < toDateTime(%(win_start)s)")
    clauses.append("Timestamp >= toDateTime(%(win_start)s) - INTERVAL 2 HOUR")
    params["win_start"] = window_start
    sql = f"SELECT count() FROM {table}{_where_clause(clauses)}"  # noqa: S608
    return SqlStatement(sql=sql, params=params)


def build_arrival_start_cursor() -> SqlStatement:
    """Server-side start for arrival follow: the newest second not yet settled."""
    sql = (
        f"SELECT toString(toUnixTimestamp(now() - INTERVAL {ARRIVAL_SETTLE_S} SECOND)) AS ins, "
        "'0' AS ts"
    )
    return SqlStatement(sql=sql)


def build_initial_cursor(window: str) -> SqlStatement:
    """A one-row probe for ``--follow``'s starting cursor, evaluated server-side.

    Full-precision string, matching :func:`build_logs_since` -- see its
    docstring for why a raw ``DateTime64(9)`` bound is unsafe here.
    """
    count, unit = parse_time_range(window)
    sql = f"SELECT toString(now() - INTERVAL %(n)s {unit}) AS cursor"
    return SqlStatement(sql=sql, params={"n": count})


def build_latest_cursor(intent: LogsIntent, table: str) -> SqlStatement:
    """``--follow``'s starting cursor: the matching table's most recent row.

    Skips ``time_range``/backlog; computed server-side. Empty when
    nothing matches -- caller falls back to :func:`build_initial_cursor`.
    """
    static_filters = replace(intent.filters, time_range=None)
    clauses, params, _meta = _assemble_predicates(static_filters)

    # clauses bind every user value as a parameter -- no raw user text reaches this f-string.
    sql = (
        f"SELECT toString(Timestamp) AS cursor FROM {table}"  # noqa: S608
        f"{_where_clause(clauses)} ORDER BY Timestamp DESC LIMIT 1"
    )
    return SqlStatement(sql=sql, params=params)


def build_count(intent: CountIntent, table: str) -> SqlStatement:
    clauses, params, meta = _assemble_predicates(intent.filters)
    # clauses bind every user value as a parameter; no raw user text here.
    sql = f"SELECT count() FROM {table}{_where_clause(clauses)}"  # noqa: S608
    return SqlStatement(sql=sql, params=params, meta=meta)


def build_facet(intent: FacetIntent, table: str) -> SqlStatement:
    if intent.facet_field not in ("host", "service"):
        raise ConfigError(f"unknown facet field '{intent.facet_field}'; accepted: host, service")
    group_col = "HostName" if intent.facet_field == "host" else "ServiceName"
    clauses, params, meta = _assemble_predicates(intent.filters)

    # group_col comes from the "host"/"service" branch above, clauses bind
    # every user value as a parameter -- no raw user text reaches this f-string.
    sql = (
        f"SELECT {group_col} AS {intent.facet_field}, count() AS count, "  # noqa: S608
        f"max(Timestamp) AS last_seen FROM {table}"
        f"{_where_clause(clauses)} GROUP BY {group_col} ORDER BY count DESC"
    )
    if not intent.unbounded:
        sql += " LIMIT %(limit)s"
        params["limit"] = intent.limit
    return SqlStatement(sql=sql, params=params, meta=meta)


_METRICS_UNSUPPORTED_FILTERS = ("namespace", "container", "level", "search")
_METRICS_FACET_COLUMNS = {"host": "HostName", "service": "ServiceName", "metric": "MetricName"}


def build_metrics_facet(intent: FacetIntent, table: str) -> SqlStatement:
    """Grouped count over the metrics stream's host, service, or metric name.

    Metrics carry no log-shaped attributes -- only the time filter
    applies; any other filter raises.
    """
    if intent.facet_field not in _METRICS_FACET_COLUMNS:
        accepted = ", ".join(_METRICS_FACET_COLUMNS)
        raise ConfigError(f"unknown facet field '{intent.facet_field}'; accepted: {accepted}")
    unsupported = [
        name for name in _METRICS_UNSUPPORTED_FILTERS if getattr(intent.filters, name) is not None
    ]
    if unsupported:
        raise ConfigError(f"--stream metrics does not support: {', '.join(unsupported)}")
    group_col = _METRICS_FACET_COLUMNS[intent.facet_field]
    clauses: list[str] = []
    params: dict[str, object] = {}
    if intent.filters.time_range is not None:
        predicate = time_predicate(intent.filters.time_range, column="TimeUnix")
        clauses.append(predicate.sql)
        params.update(predicate.params)

    # group_col comes from the _METRICS_FACET_COLUMNS lookup above, clauses bind
    # every user value as a parameter -- no raw user text reaches this f-string.
    sql = (
        f"SELECT {group_col} AS {intent.facet_field}, count() AS count, "  # noqa: S608
        f"max(TimeUnix) AS last_seen FROM {table}"
        f"{_where_clause(clauses)} GROUP BY {group_col} ORDER BY count DESC"
    )
    if not intent.unbounded:
        sql += " LIMIT %(limit)s"
        params["limit"] = intent.limit
    return SqlStatement(sql=sql, params=params, meta={})


_DEFAULT_METRIC_VALUES_LIMIT = 1000
METRIC_CURSOR_COLUMN = "__cursor_ts"
METRIC_COUNT_CAP = 100000
_METRIC_KINDS = ("gauge", "sum")
_SERVICE_EXPR = "if(notEmpty(ServiceName), ServiceName, ResourceAttributes['service.name'])"


def _host_expr(source: MetricSource) -> str:
    """HostName when the table has it and it is set, else the ``host.name`` resource attribute."""
    if source.has_host:
        return "if(notEmpty(HostName), HostName, ResourceAttributes['host.name'])"
    return "ResourceAttributes['host.name']"


def _source_clauses(
    query: MetricQuery, source: MetricSource, *, include_time_range: bool = True
) -> tuple[list[str], dict[str, object]]:
    clauses: list[str] = []
    params: dict[str, object] = {}
    for predicate in (
        metric_name_predicate(query.name),
        *(
            (host_predicate(query.host, column=_host_expr(source)),)
            if query.host is not None
            else ()
        ),
        *(
            (service_predicate(query.service, column=_SERVICE_EXPR),)
            if query.service is not None
            else ()
        ),
    ):
        clauses.append(predicate.sql)
        params.update(predicate.params)
    if include_time_range and query.time_range is not None:
        predicate = time_predicate(query.time_range, column="TimeUnix")
        clauses.append(predicate.sql)
        params.update(predicate.params)
    return clauses, params


def _kind_literal(source: MetricSource) -> str:
    if source.kind not in _METRIC_KINDS:
        raise ConfigError(
            f"unknown metric kind '{source.kind}'; accepted: {', '.join(_METRIC_KINDS)}"
        )
    return f"'{source.kind}'"


def _metric_union(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    projection: Callable[[MetricSource], str],
    *,
    include_time_range: bool = True,
    extra: tuple[Predicate, ...] = (),
) -> tuple[str, dict[str, object]]:
    """One SELECT per source joined by UNION ALL; the sources share one parameter set."""
    selects: list[str] = []
    params: dict[str, object] = {}
    for source in sources:
        clauses, source_params = _source_clauses(
            query, source, include_time_range=include_time_range
        )
        params.update(source_params)
        for predicate in extra:
            clauses.append(predicate.sql)
            params.update(predicate.params)
        # projection is built from fixed fragments and validated kinds; clauses bind user values.
        selects.append(f"SELECT {projection(source)} FROM {source.table}{_where_clause(clauses)}")  # noqa: S608
    return " UNION ALL ".join(selects), params


def _value_projection(source: MetricSource, attrs: bool) -> str:
    columns = (
        f"TimeUnix AS ts, {_host_expr(source)} AS host, {_SERVICE_EXPR} AS service, "
        f"MetricName AS metric, {_kind_literal(source)} AS kind, MetricUnit AS unit, Value AS value"
    )
    return f"{columns}, Attributes AS attrs" if attrs else columns


def _stat_projection(source: MetricSource) -> str:
    return (
        f"MetricName AS metric, {_kind_literal(source)} AS kind, {_host_expr(source)} AS host, "
        f"{_SERVICE_EXPR} AS service, Value AS value, TimeUnix AS ts"
    )


_VALUE_COLUMNS = "ts, host, service, metric, kind, unit, value"
_RATE_ELIGIBLE = "(IsMonotonic AND AggregationTemporality IN (1, 2))"
_NANOS = "toUnixTimestamp64Nano"
_CUMULATIVE_DT = f"(({_NANOS}(ts) - {_NANOS}(prev_ts)) / 1e9)"
_DELTA_DT = f"(({_NANOS}(ts) - {_NANOS}(start_ts)) / 1e9)"
# Cumulative: a value below the previous sample is a counter reset, so the new value counts
# from 0 (rate = value / dt) rather than going negative. Delta: value over its own start..end span.
_RATE_EXPR = (
    f"multiIf(temporality = 2 AND {_NANOS}(prev_ts) > 0 AND {_CUMULATIVE_DT} > 0, "
    f"if(value >= prev_value, value - prev_value, value) / {_CUMULATIVE_DT}, "
    f"temporality = 1 AND {_DELTA_DT} > 0, value / {_DELTA_DT}, NULL)"
)


def _series_hash(source: MetricSource) -> str:
    """Series identity: host, service, metric name, attributes and resource attributes."""
    return (
        f"cityHash64({_host_expr(source)}, {_SERVICE_EXPR}, MetricName, "
        "toString(mapSort(Attributes)), toString(mapSort(ResourceAttributes)))"
    )


def _rate_projection(source: MetricSource) -> str:
    sid = _series_hash(source)
    frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    over = f"OVER (PARTITION BY {sid} ORDER BY TimeUnix {frame})"
    return (
        f"{_value_projection(source, True)}, {sid} AS sid, "
        f"AggregationTemporality AS temporality, StartTimeUnix AS start_ts, "
        f"lagInFrame(Value) {over} AS prev_value, lagInFrame(TimeUnix) {over} AS prev_ts"
    )


def _rate_rows(
    query: MetricQuery, sources: tuple[MetricSource, ...]
) -> tuple[str, dict[str, object]]:
    """Per-sample rates of rate-capable sum series, with a ``sid`` column.

    Samples are read over twice the window so the first rows in the window have a previous one.
    """
    rate_sources = tuple(source for source in sources if source.kind == "sum")
    if not rate_sources or query.time_range is None:
        raise ConfigError("rates need the sum table and a time range")
    count, _ = parse_time_range(query.time_range)
    back = time_predicate(query.time_range, pname="rb", column="TimeUnix")
    back = Predicate(back.sql, {"rb_count": count * 2})
    eligible = Predicate(_RATE_ELIGIBLE, {})
    union, params = _metric_union(
        query, rate_sources, _rate_projection, include_time_range=False, extra=(back, eligible)
    )
    in_window = time_predicate(query.time_range, column="ts")
    params.update(in_window.params)
    sql = (
        "SELECT ts, host, service, metric, kind, concat(if(unit = '', '1', unit), '/s') AS unit, "  # noqa: S608
        "rate AS value, attrs, sid "
        f"FROM (SELECT *, {_RATE_EXPR} AS rate FROM ({union})) "
        f"WHERE rate IS NOT NULL AND {in_window.sql}"
    )
    return sql, params


def build_metric_values_rate(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    limit: int | None = None,
    attrs: bool = True,
) -> SqlStatement:
    """Per-sample rates for ``metrics values --rate``, oldest first."""
    inner, params = _rate_rows(query, sources)
    columns = f"{_VALUE_COLUMNS}, attrs" if attrs else _VALUE_COLUMNS
    sql = f"SELECT {columns} FROM ({inner}) ORDER BY ts ASC LIMIT %(limit)s"  # noqa: S608
    params["limit"] = limit if limit is not None else _DEFAULT_METRIC_VALUES_LIMIT
    return SqlStatement(sql=sql, params=params)


def build_metric_latest(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    limit: int,
    attrs: bool = True,
    rate: bool = False,
) -> SqlStatement:
    """Newest value (or rate) of each series in the window, by metric, host, service, attrs."""
    if rate:
        inner, params = _rate_rows(query, sources)
    else:
        inner, params = _metric_union(
            query,
            sources,
            lambda source: f"{_value_projection(source, True)}, {_series_hash(source)} AS sid",
        )
    columns = f"{_VALUE_COLUMNS}, attrs" if attrs else _VALUE_COLUMNS
    sql = (
        f"SELECT {columns} FROM (SELECT * FROM ({inner}) ORDER BY ts DESC LIMIT 1 BY sid) "  # noqa: S608
        "ORDER BY metric, host, service, toString(attrs) LIMIT %(limit)s"
    )
    params["limit"] = limit
    return SqlStatement(sql=sql, params=params)


def build_metric_rate_coverage(
    query: MetricQuery, sources: tuple[MetricSource, ...]
) -> SqlStatement:
    """Series in the window that have a rate (``rated``) and those that do not (``skipped``)."""

    def projection(source: MetricSource) -> str:
        eligible = _RATE_ELIGIBLE if source.kind == "sum" else "0"
        return f"{_series_hash(source)} AS sid, {eligible} AS eligible"

    inner, params = _metric_union(query, sources, projection)
    sql = (
        "SELECT uniqExactIf(sid, eligible) AS rated, "  # noqa: S608
        f"uniqExactIf(sid, NOT eligible) AS skipped FROM ({inner})"
    )
    return SqlStatement(sql=sql, params=params)


def build_metric_names(
    sources: tuple[MetricSource, ...], time_range: str, limit: int, unbounded: bool
) -> SqlStatement:
    """Per-metric unit, kind, datapoint count, distinct series and last-seen time."""
    query = MetricQuery(name="", time_range=time_range)

    def projection(source: MetricSource) -> str:
        return (
            f"MetricName AS metric, MetricUnit AS unit, {_kind_literal(source)} AS kind, "
            f"{_series_hash(source)} AS sid, TimeUnix AS ts"
        )

    inner, params = _metric_union(query, sources, projection)
    sql = (
        "SELECT metric, unit, kind, count() AS count, uniqExact(sid) AS series, "  # noqa: S608
        f"max(ts) AS last_seen FROM ({inner}) "
        "GROUP BY metric, unit, kind ORDER BY count DESC, metric"
    )
    if not unbounded:
        sql += " LIMIT %(limit)s"
        params["limit"] = limit
    return SqlStatement(sql=sql, params=params)


_SPLIT_BY_COLUMNS = ("host", "service")


def _split_by_keys(split_by: tuple[str, ...], multi_kind: bool) -> str:
    """Validate ``split_by``; the grouping key, metric first, as SQL column names."""
    unknown = [name for name in split_by if name not in _SPLIT_BY_COLUMNS]
    if unknown:
        accepted = ", ".join(_SPLIT_BY_COLUMNS)
        raise ConfigError(f"unknown --split-by field(s) {', '.join(unknown)}; accepted: {accepted}")
    return ", ".join(("metric", *(("kind",) if multi_kind else ()), *split_by))


def build_metric_status(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    split_by: tuple[str, ...] = (),
) -> SqlStatement:
    """Per-metric min/max/avg/stddev summary, one row per matched metric name.

    ``split_by`` (``"host"``, ``"service"``, or both) breaks each metric's
    summary out per host/service. Several sources add a ``kind`` column.
    """
    keys = _split_by_keys(split_by, len(sources) > 1)
    inner, params = _metric_union(query, sources, _stat_projection)
    sql = (
        f"SELECT {keys}, count() AS count, min(value) AS min, "  # noqa: S608
        "max(value) AS max, avg(value) AS avg, stddevPop(value) AS stddev "
        f"FROM ({inner}) GROUP BY {keys} ORDER BY {keys}"
    )
    return SqlStatement(sql=sql, params=params)


def build_metric_values(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    limit: int | None = None,
    attrs: bool = True,
) -> SqlStatement:
    """Raw datapoints for a metric (or stem), oldest first."""
    union, params = _metric_union(query, sources, lambda source: _value_projection(source, attrs))
    sql = f"SELECT * FROM ({union}) ORDER BY ts ASC LIMIT %(limit)s"  # noqa: S608
    params["limit"] = limit if limit is not None else _DEFAULT_METRIC_VALUES_LIMIT
    return SqlStatement(sql=sql, params=params)


def _since_union(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    since: str,
    projection: Callable[[MetricSource], str],
) -> tuple[str, dict[str, object]]:
    """One SELECT per source over rows after ``since``, joined by UNION ALL."""
    since_pred = since_predicate(since, column="TimeUnix")
    selects: list[str] = []
    params: dict[str, object] = {}
    for source in sources:
        clauses, source_params = _source_clauses(query, source, include_time_range=False)
        clauses.append(since_pred.sql)
        params.update(source_params)
        # projection is built from fixed fragments and validated kinds; clauses bind user values.
        selects.append(f"SELECT {projection(source)} FROM {source.table}{_where_clause(clauses)}")  # noqa: S608
    params.update(since_pred.params)
    return " UNION ALL ".join(selects), params


def build_metric_values_since(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    since: str,
    attrs: bool = True,
    max_rows: int | None = None,
) -> SqlStatement:
    """Poll variant of :func:`build_metric_values` for ``metrics values --follow``.

    Mirrors :func:`build_logs_since`'s full-precision string cursor. ``max_rows`` keeps the newest rows.
    """

    def projection(source: MetricSource) -> str:
        return f"{_value_projection(source, attrs)}, toString(TimeUnix) AS {METRIC_CURSOR_COLUMN}"

    union, params = _since_union(query, sources, since, projection)
    order = "DESC" if max_rows is not None else "ASC"
    sql = f"SELECT * FROM ({union}) ORDER BY ts {order} LIMIT %(limit)s"  # noqa: S608
    params["limit"] = max_rows if max_rows is not None else FOLLOW_BATCH_LIMIT
    return SqlStatement(sql=sql, params=params)


def build_metric_count_since(
    query: MetricQuery, sources: tuple[MetricSource, ...], since: str
) -> SqlStatement:
    """Rows after ``since``, counted up to ``METRIC_COUNT_CAP + 1`` so the scan stays cheap."""
    union, params = _since_union(query, sources, since, lambda _source: "1 AS n")
    sql = f"SELECT count() FROM (SELECT n FROM ({union}) LIMIT %(cap)s)"  # noqa: S608
    params["cap"] = METRIC_COUNT_CAP + 1
    return SqlStatement(sql=sql, params=params)


def build_latest_metric_cursor(
    query: MetricQuery, sources: tuple[MetricSource, ...]
) -> SqlStatement:
    """Starting cursor for ``metrics values --follow``, shared by all source tables.

    Each table gives its newest matching row. The oldest of those is the
    cursor, so a lagging table is not skipped. Empty when nothing matches.
    """
    selects: list[str] = []
    params: dict[str, object] = {}
    for source in sources:
        clauses, source_params = _source_clauses(query, source, include_time_range=False)
        params.update(source_params)
        selects.append(
            f"(SELECT TimeUnix AS m FROM {source.table}{_where_clause(clauses)} "  # noqa: S608
            "ORDER BY m DESC LIMIT 1)"
        )
    sql = (
        f"SELECT toString(m) AS cursor FROM ({' UNION ALL '.join(selects)}) "  # noqa: S608
        "ORDER BY m ASC LIMIT 1"
    )
    return SqlStatement(sql=sql, params=params)


def build_metric_histogram(
    query: MetricQuery,
    sources: tuple[MetricSource, ...],
    bucket: str,
    split_by: tuple[str, ...] = (),
) -> SqlStatement:
    """Time-bucketed min/max/avg/count per matched metric name.

    ``split_by`` (``"host"``, ``"service"``, or both) breaks each metric's
    buckets out per host/service. Several sources add a ``kind`` column.
    """
    keys = _split_by_keys(split_by, len(sources) > 1)
    inner, params = _metric_union(query, sources, _stat_projection)
    bucket_count, bucket_unit = parse_time_range(bucket)
    params["bucket_n"] = bucket_count
    sql = (
        f"SELECT {keys}, "  # noqa: S608
        f"toStartOfInterval(ts, INTERVAL %(bucket_n)s {bucket_unit}) AS bucket, "
        "min(value) AS min, max(value) AS max, avg(value) AS avg, count() AS count "
        f"FROM ({inner}) GROUP BY {keys}, bucket ORDER BY {keys}, bucket"
    )
    return SqlStatement(sql=sql, params=params)


# Bytes and packets are sampled only when the rate is above 1; 0 means unsampled.
_FLOW_BYTES = "if(sampling_rate > 1, bytes * sampling_rate, bytes)"
_FLOW_PACKETS = "if(sampling_rate > 1, packets * sampling_rate, packets)"
# AWS rows land up to 30 minutes after the flow and GCP rows over 2 hours after it.
# The start_time bound is the window plus this, so partitions prune and late rows still show.
FLOW_LATE_ARRIVAL = "3 HOUR"
FLOW_CURSOR_COLUMN = "__cursor_ins"
FLOW_START_COLUMN = "__cursor_start"
FLOW_TIE_COLUMN = "__cursor_tie"
# Orders rows that share a loaded_at second; the follow cursor resumes after it.
_FLOW_TIE = (
    "cityHash64(start_time, end_time, srcaddr, dstaddr, srcport, dstport, protocol, "
    "bytes, packets, exporter, interface_id, flow_direction)"
)
FLOW_LINE_COLUMNS: tuple[str, ...] = (
    "srcaddr",
    "srcport",
    "dstaddr",
    "dstport",
    "protocol",
    "tcp_flags",
    "exporter",
    "input_interface",
    "output_interface",
    "cloud",
    "account_id",
    "action",
    "flow_direction",
    "interface_id",
    "vpc_id",
)
_FLOW_TEXT_FILTERS = (
    ("exporter", "exporter"),
    ("action", "action"),
    ("cloud", "cloud"),
    ("account", "account_id"),
    ("direction", "flow_direction"),
)


def _flow_clauses(query: FlowQuery) -> tuple[list[str], dict[str, object]]:
    predicates: list[Predicate] = []
    if query.src is not None:
        predicates.append(address_predicate(query.src, "src", "srcaddr"))
    if query.dst is not None:
        predicates.append(address_predicate(query.dst, "dst", "dstaddr"))
    if query.port is not None:
        predicates.append(port_predicate(query.port))
    if query.proto is not None:
        predicates.append(protocol_predicate(query.proto))
    for field_name, column in _FLOW_TEXT_FILTERS:
        value = getattr(query, field_name)
        if value is not None:
            predicates.append(match_predicate(column, value, field_name))
    clauses = [predicate.sql for predicate in predicates]
    params: dict[str, object] = {}
    for predicate in predicates:
        params.update(predicate.params)
    if query.min_bytes is not None:
        clauses.append(f"{_FLOW_BYTES} >= %(min_bytes)s")
        params["min_bytes"] = query.min_bytes
    if not query.all_status:
        clauses.append("log_status NOT IN ('NODATA', 'SKIPDATA')")
    return clauses, params


def _flow_raw_columns(query: FlowQuery) -> str:
    if not query.columns:
        return "*"
    if any("`" in name for name in query.columns):
        raise ConfigError("flow table column name contains a backtick")
    return ", ".join(f"`{name}`" for name in query.columns)


def _flow_projection(query: FlowQuery) -> str:
    adjusted = f"{_FLOW_BYTES} AS adjusted_bytes"
    if not query.line:
        return f"{_flow_raw_columns(query)}, {adjusted}"
    return (
        "formatDateTime(start_time, '%Y-%m-%d %H:%i:%S', %(tz)s) AS ts, "
        f"{', '.join(FLOW_LINE_COLUMNS)}, {adjusted}, {_FLOW_PACKETS} AS adjusted_packets"
    )


def _flow_meta(query: FlowQuery, *hidden: str) -> dict[str, object]:
    if not query.line:
        meta: dict[str, object] = {"nested_output": True}
        if query.columns:
            meta["column_names"] = (*query.columns, "adjusted_bytes", *hidden)
        return meta
    names = ("ts", *FLOW_LINE_COLUMNS, "adjusted_bytes", "adjusted_packets", *hidden)
    return {"column_names": names}


def build_flows(query: FlowQuery, table: str) -> SqlStatement:
    """Flows that arrived within the window, newest first.

    ``loaded_at`` sets the window and ``start_time`` bounds it for partition pruning.
    """
    count, unit = parse_time_range(query.time_range)
    clauses, params = _flow_clauses(query)
    clauses.append(f"loaded_at >= now() - INTERVAL %(tr_count)s {unit}")
    clauses.append(
        f"start_time >= now() - INTERVAL %(tr_count)s {unit} - INTERVAL {FLOW_LATE_ARRIVAL}"
    )
    params["tr_count"] = count
    params["limit"] = query.limit if query.limit is not None else _DEFAULT_ROW_LIMIT
    if query.line:
        params["tz"] = query.tz
    # projection and clauses bind every user value as a parameter or are fixed text.
    sql = (
        f"SELECT {_flow_projection(query)} FROM {table}{_where_clause(clauses)} "  # noqa: S608
        "ORDER BY start_time DESC, end_time DESC, srcaddr, dstaddr, srcport, dstport "
        "LIMIT %(limit)s"
    )
    return SqlStatement(sql=sql, params=params, meta=_flow_meta(query))


def build_flows_since(query: FlowQuery, table: str, since: tuple[str, str, str]) -> SqlStatement:
    """Flow poll: rows loaded after ``since`` in settled seconds, oldest first.

    ``since`` is ``(loaded_at, start_time, tie)``; the times are epoch seconds, so no timezone
    applies. Seconds younger than :data:`ARRIVAL_SETTLE_S` wait.
    """
    clauses, params = _flow_clauses(query)
    clauses.append(
        f"(loaded_at, start_time, {_FLOW_TIE}) > "
        "(toDateTime(toUInt32(%(since_ins)s)), toDateTime(toUInt32(%(since_start)s)), "
        "toUInt64(%(since_tie)s))"
    )
    clauses.append(f"loaded_at < now() - INTERVAL {ARRIVAL_SETTLE_S} SECOND")
    clauses.append(f"start_time >= now() - INTERVAL {FLOW_LATE_ARRIVAL}")
    params["since_ins"], params["since_start"], params["since_tie"] = since
    params["limit"] = FOLLOW_BATCH_LIMIT
    if query.line:
        params["tz"] = query.tz
    projection = (
        f"{_flow_projection(query)}, toString(toUnixTimestamp(loaded_at)) AS {FLOW_CURSOR_COLUMN}, "
        f"toString(toUnixTimestamp(start_time)) AS {FLOW_START_COLUMN}, "
        f"toString({_FLOW_TIE}) AS {FLOW_TIE_COLUMN}"
    )
    # projection and clauses bind every user value as a parameter or are fixed text.
    sql = (
        f"SELECT {projection} FROM {table}{_where_clause(clauses)} "  # noqa: S608
        f"ORDER BY loaded_at ASC, start_time ASC, {_FLOW_TIE} ASC LIMIT %(limit)s"
    )
    hidden = (FLOW_CURSOR_COLUMN, FLOW_START_COLUMN, FLOW_TIE_COLUMN)
    return SqlStatement(sql=sql, params=params, meta=_flow_meta(query, *hidden))


def build_flow_start_cursor() -> SqlStatement:
    """Server-side start for flow follow: the newest settled second, before any row."""
    sql = (
        f"SELECT toString(toUnixTimestamp(now() - INTERVAL {ARRIVAL_SETTLE_S} SECOND)) AS ins, "
        "'0' AS start, '0' AS tie"
    )
    return SqlStatement(sql=sql)


# Replay pages inside one window by this key; the last row's columns are the next page's cursor.
_FLOW_PAGE_KEY = ("start_time", "srcaddr", "dstaddr", "srcport", "dstport", _FLOW_TIE)
_FLOW_PAGE_PARAMS = ("toDateTime", "toString", "toString", "toInt32", "toInt32", "toUInt64")
FLOW_REPLAY_CURSOR_COLUMNS = (
    CURSOR_COLUMN,
    "__cursor_src",
    "__cursor_dst",
    "__cursor_sport",
    "__cursor_dport",
    FLOW_TIE_COLUMN,
)


def build_flow_clock() -> SqlStatement:
    """The server clock in epoch seconds, for the replay window bounds."""
    return SqlStatement(sql="SELECT toUnixTimestamp(now())")


def build_flows_window(
    query: FlowQuery,
    table: str,
    window: tuple[int, int],
    after: tuple[str, ...] | None = None,
) -> SqlStatement:
    """Replay poll: flows that started in ``[window[0], window[1])`` epoch seconds, oldest first.

    ``after`` is the last row's cursor columns when a full page was returned; the next page
    resumes after it inside the same window.
    """
    clauses, params = _flow_clauses(query)
    clauses.append(
        "start_time >= toDateTime(%(win_start)s) AND start_time < toDateTime(%(win_end)s)"
    )
    params["win_start"], params["win_end"] = window
    if after is not None:
        names = [f"after{i}" for i in range(len(after))]
        bound = ", ".join(f"{fn}(%({n})s)" for fn, n in zip(_FLOW_PAGE_PARAMS, names, strict=True))
        clauses.append(f"({', '.join(_FLOW_PAGE_KEY)}) > ({bound})")
        params.update(zip(names, after, strict=True))
    params["limit"] = FOLLOW_BATCH_LIMIT
    if query.line:
        params["tz"] = query.tz
    cursor = ", ".join(
        f"toString({expr}) AS {name}"
        for expr, name in zip(_FLOW_PAGE_KEY, FLOW_REPLAY_CURSOR_COLUMNS, strict=True)
    )
    # projection and clauses bind every user value as a parameter or are fixed text.
    sql = (
        f"SELECT {_flow_projection(query)}, {cursor} FROM {table}{_where_clause(clauses)} "  # noqa: S608
        f"ORDER BY {', '.join(_FLOW_PAGE_KEY)} LIMIT %(limit)s"
    )
    meta = _flow_meta(query, *FLOW_REPLAY_CURSOR_COLUMNS)
    return SqlStatement(sql=sql, params=params, meta=meta)


def build_flows_late_count(query: FlowQuery, table: str, window_start: int) -> SqlStatement:
    """Count flows loaded in the last 70 s that started before ``window_start``, already played."""
    clauses, params = _flow_clauses(query)
    clauses.append("loaded_at >= now() - INTERVAL 70 SECOND")
    clauses.append("start_time < toDateTime(%(win_start)s)")
    clauses.append("start_time >= toDateTime(%(win_start)s) - INTERVAL 2 HOUR")
    params["win_start"] = window_start
    sql = f"SELECT count() FROM {table}{_where_clause(clauses)}"  # noqa: S608
    return SqlStatement(sql=sql, params=params)


def build_list(intent: ListIntent) -> SqlStatement:
    table = validate_table(intent.table)
    projection = "*" if intent.columns is None else ", ".join(intent.columns)
    params: dict[str, object] = {}
    # table is gated by validate_table's allow-list above.
    sql = f"SELECT {projection} FROM {table}"  # noqa: S608
    if intent.limit is not None:
        sql += " LIMIT %(limit)s"
        params["limit"] = intent.limit
    return SqlStatement(sql=sql, params=params, meta={})


def build_lift(intent: LiftIntent) -> SqlStatement:
    table = validate_table(intent.table)
    database, _, table_name = table.partition(".")
    sql = (
        "SELECT name, type FROM system.columns WHERE database = %(database)s AND table = %(table)s"
    )
    return SqlStatement(sql=sql, params={"database": database, "table": table_name}, meta={})


def build_tables_list(database: str) -> SqlStatement:
    """Every table `list`/`lift`/`query` may target: the profile's `otel.*` plus system tables.

    System table names come from :data:`SYSTEM_TABLES`, this module's own
    fixed allow-list, not user input.
    """
    system_names = ", ".join(f"'{name.partition('.')[2]}'" for name in sorted(SYSTEM_TABLES))
    sql = (
        "SELECT concat(database, '.', name) AS table FROM system.tables "  # noqa: S608
        f"WHERE database = %(database)s OR (database = 'system' AND name IN ({system_names})) "
        "ORDER BY table"
    )
    return SqlStatement(sql=sql, params={"database": database}, meta={})


def build_container_preflight(container: str, table: str) -> SqlStatement:
    """Fixed 24h-lookback existence check for a container-scoped query.

    Returns both an existence signal and the key's most recent occurrence,
    so the CLI can warn before returning zero rows silently.
    """
    predicate = container_predicate(container)
    # predicate.sql binds the container value as a parameter, not raw text.
    sql = (
        "SELECT count() > 0 AS key_exists, max(Timestamp) AS last_seen "  # noqa: S608
        f"FROM {table} WHERE {predicate.sql} "
        "AND Timestamp >= now() - INTERVAL 24 HOUR"
    )
    return SqlStatement(sql=sql, params=predicate.params, meta={"kind": "container_preflight"})
