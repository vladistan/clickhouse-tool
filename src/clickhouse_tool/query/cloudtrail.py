"""The statement behind `cloudtrail`: AWS CloudTrail events stored as logs."""

from __future__ import annotations

from clickhouse_tool.core.models import SqlStatement
from clickhouse_tool.query.intents import CloudtrailQuery
from clickhouse_tool.query.predicates import Predicate, time_predicate

CLOUDTRAIL_COLUMNS = ("time", "event", "principal", "resources", "region", "source_ip", "error")
_ATTR = "LogAttributes"
_METHOD = rf"replaceRegexpOne({_ATTR}['rpc.method'], '^.*/', '')"
_SERVICE = rf"replaceRegexpOne({_ATTR}['rpc.service'], '\\.amazonaws\\.com$', '')"
_ARN = f"{_ATTR}['aws.principal.arn']"
_RESOURCES = f"{_ATTR}['aws.resources']"
_PROJECTION = (
    "formatDateTime(Timestamp, '%Y-%m-%d %H:%i:%S', 'UTC') AS time, "
    f"concat({_SERVICE}, ':', {_METHOD}) AS event, "
    f"if(notEmpty({_ARN}), arrayElement(splitByChar('/', {_ARN}), -1), "
    f"{_ATTR}['aws.user_identity.invoked_by']) AS principal, "
    "arrayStringConcat(arrayMap(x -> JSONExtractString(x, 'arn'), "
    f"JSONExtractArrayRaw({_RESOURCES})), ',') AS resources, "
    "ResourceAttributes['cloud.region'] AS region, "
    f"{_ATTR}['source.address'] AS source_ip, {_ATTR}['aws.error.code'] AS error"
)


def _filters(query: CloudtrailQuery) -> list[Predicate]:
    """The log source first, then the time window, then each filter given."""
    filters = [
        Predicate(f"{_ATTR}['log.source'] IN ('cloudtrail', 'aws.cloudtrail')", {}),
        time_predicate(query.window),
    ]
    if query.instance is not None:
        text = f"concat({_RESOURCES}, {_ATTR}['aws.request.parameters'])"
        filters.append(
            Predicate(
                f"positionCaseInsensitive({text}, %(instance)s) > 0", {"instance": query.instance}
            )
        )
    if query.principal is not None:
        filters.append(
            Predicate(
                f"positionCaseInsensitive({_ARN}, %(principal)s) > 0",
                {"principal": query.principal},
            )
        )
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


def build_cloudtrail(query: CloudtrailQuery, table: str) -> SqlStatement:
    """Newest CloudTrail events first, with the event, short principal, resources and error."""
    filters = _filters(query)
    params: dict[str, object] = {"limit": query.limit}
    for predicate in filters:
        params.update(predicate.params)
    where = " AND ".join(p.sql for p in filters)
    sql = (
        f"SELECT {_PROJECTION} FROM {table} WHERE {where} "  # noqa: S608
        "ORDER BY Timestamp DESC LIMIT %(limit)s"
    )
    return SqlStatement(sql=sql, params=params)
