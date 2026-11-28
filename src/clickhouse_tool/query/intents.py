"""Intent dataclasses describing what the user asked for.

Each intent carries filter values only, with no SQL knowledge. The query
builder (builder.py) is the only module that turns an intent into a
SqlStatement.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class Filters:
    """Filter values shared by every intent that scopes a time window."""

    host: str | None = None
    service: str | None = None
    source: str | None = None
    namespace: str | None = None
    has_namespace: bool = True
    container: str | None = None
    level: str | None = None
    time_range: str | None = None
    search: str | None = None
    include_future: bool = False


@dataclass(frozen=True, slots=True)
class LogsIntent:
    """A request for raw log rows, as issued by the `logs` command."""

    filters: Filters = field(default_factory=Filters)
    columns: tuple[str, ...] | None = None
    full: bool = False
    raw: bool = False
    sort: str | None = None
    limit: int | None = None
    tz: str = "UTC"
    # (SQL expression, alias) pairs appended to the narrow projection for a
    # formatter's own use; aliases start with "__" and never reach json/toon.
    hidden: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True, slots=True)
class CountIntent:
    """A request for a row count, built from a LogsIntent's filters.

    A distinct type rather than a LogsIntent with a flag, so `--count`
    is a build-time variant instead of a string rewrite of rendered SQL.
    """

    filters: Filters = field(default_factory=Filters)

    @classmethod
    def from_logs_intent(cls, intent: LogsIntent) -> CountIntent:
        return cls(filters=intent.filters)


@dataclass(frozen=True, slots=True)
class FacetIntent:
    """A request for a grouped count over hosts or services."""

    facet_field: str
    filters: Filters = field(default_factory=Filters)
    limit: int = 200
    unbounded: bool = False


@dataclass(frozen=True, slots=True)
class MetricQuery:
    """A metric-name-scoped request: `metrics status`/`values`/`histogram`.

    ``name`` matches by exact string or, for a dotted stem, every child
    metric (see `query.predicates.metric_name_predicate`).
    """

    name: str
    host: str | None = None
    service: str | None = None
    time_range: str | None = None


@dataclass(frozen=True, slots=True)
class MetricSource:
    """One metrics table to read: its kind and whether it has a ``HostName`` column."""

    kind: str
    table: str
    has_host: bool = True


@dataclass(frozen=True, slots=True)
class LogSource:
    """The logs table to read and which of its optional columns exist."""

    table: str
    has_host: bool = True
    has_inserted_at: bool = True


@dataclass(frozen=True, slots=True)
class SourcesQuery:
    """A request for one row per telemetry source, as issued by `sources`."""

    window: str = "1h"
    by: str = "host"
    kinds: tuple[str, ...] = ("logs", "metrics", "flows")
    contains: str | None = None
    limit: int = 50
    sort: str = "age"


@dataclass(frozen=True, slots=True)
class GapQuery:
    """A request for silent periods of one metric (or the logs) as issued by `gaps`."""

    metric: str | None = None
    host: str | None = None
    window: str = "24h"
    min_gap: str = "5m"
    logs: bool = False
    limit: int = 50
    sort: str = "length"


@dataclass(frozen=True, slots=True)
class FlowQuery:
    """A request for network flows, as issued by the `flows` command.

    Address, port, protocol and text filters take comma lists, as the log filters do.
    """

    time_range: str = "15m"
    src: str | None = None
    dst: str | None = None
    port: str | None = None
    proto: str | None = None
    exporter: str | None = None
    action: str | None = None
    cloud: str | None = None
    account: str | None = None
    direction: str | None = None
    min_bytes: int | None = None
    all_status: bool = False
    line: bool = True
    # Table column names for the raw projection of a streaming format; empty selects *.
    columns: tuple[str, ...] = ()
    limit: int | None = None
    tz: str = "UTC"


@dataclass(frozen=True, slots=True)
class SeriesQuery:
    """A request for attribute values of one metric, as issued by `metrics series`."""

    name: str | None = None
    like: str | None = None
    by: str | None = None
    keys: bool = False
    per_host: bool = False
    host: str | None = None
    window: str = "1h"
    limit: int = 100


@dataclass(frozen=True, slots=True)
class RateQuery:
    """A request for the window delta, rate or ratio of counters, as issued by `metrics rate`."""

    name: str
    per: str | None = None
    host: str | None = None
    window: str = "15m"
    by: str = "attrs"
    limit: int = 100


@dataclass(frozen=True, slots=True)
class CloudtrailQuery:
    """A request for AWS CloudTrail events stored as logs, as issued by `cloudtrail`."""

    instance: str | None = None
    principal: str | None = None
    method: str | None = None
    service: str | None = None
    errors: bool = False
    window: str = "24h"
    limit: int = 100


@dataclass(frozen=True, slots=True)
class ListIntent:
    """A request to list rows from an allow-listed table, e.g. system.parts."""

    table: str
    columns: tuple[str, ...] | None = None
    limit: int | None = None


@dataclass(frozen=True, slots=True)
class LiftIntent:
    """A request to describe column metadata for an allow-listed table."""

    table: str
