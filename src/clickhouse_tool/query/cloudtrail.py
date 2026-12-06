"""The statement behind `cloudtrail`: AWS CloudTrail events stored as logs."""

from __future__ import annotations

from clickhouse_tool.core.models import SqlStatement, TimeSlice
from clickhouse_tool.query.intents import CloudtrailQuery
from clickhouse_tool.query.predicates import Predicate, time_predicate
from clickhouse_tool.query.timerange import parse_time_range

CLOUDTRAIL_COLUMNS = ("time", "event", "principal", "resources", "region", "source_ip", "error")
_ATTR = "LogAttributes"
_METHOD = rf"replaceRegexpOne({_ATTR}['rpc.method'], '^.*/', '')"
_SERVICE = rf"replaceRegexpOne({_ATTR}['rpc.service'], '\\.amazonaws\\.com$', '')"
_ARN = f"{_ATTR}['aws.principal.arn']"
_RESOURCES = f"{_ATTR}['aws.resources']"
_BY = f"{_ATTR}['aws.user_identity.invoked_by']"
_USER = f"{_ATTR}['user.name']"
# The leading bucket matches a (toStartOfFiveMinutes(Timestamp), ...) sort key,
# so the server reads newest first and stops at the limit. Row order is by time.
_NEWEST_FIRST = "toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC"
_PROJECTION = (
    "formatDateTime(Timestamp, '%Y-%m-%d %H:%i:%S', 'UTC') AS time, "
    f"concat({_SERVICE}, ':', {_METHOD}) AS event, "
    f"multiIf(notEmpty({_ARN}), arrayElement(splitByChar('/', {_ARN}), -1), "
    f"notEmpty({_BY}), {_BY}, {_USER}) AS principal, "
    "arrayStringConcat(arrayMap(x -> JSONExtractString(x, 'arn'), "
    f"JSONExtractArrayRaw({_RESOURCES})), ',') AS resources, "
    "ResourceAttributes['cloud.region'] AS region, "
    f"{_ATTR}['source.address'] AS source_ip, {_ATTR}['aws.error.code'] AS error"
)


def _text_predicate(name: str, value: str, *columns: str) -> Predicate:
    """Any-case substring of any column: one search over the newline-joined text, without OR."""
    separator = r", '\n', "
    text = f"concat({separator.join(columns)})"
    return Predicate(f"positionCaseInsensitive({text}, %({name})s) > 0", {name: value})


def _slice_predicate(piece: TimeSlice) -> Predicate:
    """Epoch seconds ``[start, end)``, or ``[start, end]`` for the newest slice."""
    upper = "<=" if piece.newest else "<"
    sql = (
        "Timestamp >= toDateTime(%(win_start)s) "
        "AND toDate(Timestamp) >= toDate(toDateTime(%(win_start)s)) "
        f"AND Timestamp {upper} toDateTime(%(win_end)s)"
    )
    return Predicate(sql, {"win_start": piece.start, "win_end": piece.end})


def _filters(query: CloudtrailQuery, piece: TimeSlice | None) -> list[Predicate]:
    """The log source first, then the time window or slice, then each filter given."""
    filters = [
        Predicate(f"{_ATTR}['log.source'] IN ('cloudtrail', 'aws.cloudtrail')", {}),
        time_predicate(query.window) if piece is None else _slice_predicate(piece),
    ]
    if query.instance is not None:
        columns = (
            _RESOURCES,
            f"{_ATTR}['aws.request.parameters']",
            f"{_ATTR}['aws.response.elements']",
            _ARN,
        )
        filters.append(_text_predicate("instance", query.instance, *columns))
    if query.principal is not None:
        filters.append(_text_predicate("principal", query.principal, _ARN, _USER))
    if query.method is not None:
        op = "ILIKE" if "%" in query.method else "="
        filters.append(Predicate(f"{_METHOD} {op} %(method)s", {"method": query.method}))
    if query.service is not None:
        names = "[%(service)s, concat(%(service)s, '.amazonaws.com')]"
        filters.append(
            Predicate(f"has({names}, {_ATTR}['rpc.service'])", {"service": query.service})
        )
    if query.errors:
        filters.append(Predicate(f"notEmpty({_ATTR}['aws.error.code'])", {}))
    return filters


def build_cloudtrail_bounds(window: str) -> SqlStatement:
    """The server's epoch seconds now and at the start of ``window``, to pin every slice."""
    count, unit = parse_time_range(window)
    sql = f"SELECT toUnixTimestamp(now()), toUnixTimestamp(now() - INTERVAL %(tr_count)s {unit})"
    return SqlStatement(sql=sql, params={"tr_count": count})


def build_cloudtrail(
    query: CloudtrailQuery, table: str, piece: TimeSlice | None = None
) -> SqlStatement:
    """Newest CloudTrail events first, with the event, short principal, resources and error.

    ``piece`` reads one slice of the window, up to its own row limit.
    """
    filters = _filters(query, piece)
    params: dict[str, object] = {"limit": query.limit if piece is None else piece.limit}
    for predicate in filters:
        params.update(predicate.params)
    where = " AND ".join(p.sql for p in filters)
    sql = (
        f"SELECT {_PROJECTION} FROM {table} WHERE {where} "  # noqa: S608
        f"ORDER BY {_NEWEST_FIRST} LIMIT %(limit)s"
    )
    return SqlStatement(sql=sql, params=params)
