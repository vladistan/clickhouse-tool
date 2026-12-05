"""One function per CLI filter flag, each returning a bound predicate.

Every fragment binds its user value as a parameter. No function here
joins clauses with OR, since that can defeat index usage. Predicates
only ever combine with AND.
"""

from __future__ import annotations

import ipaddress
import re
from typing import NamedTuple

from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.query.timerange import parse_time_range

_SEVERITY_LADDER: dict[str, int] = {
    "trace": 1,
    "debug": 5,
    "info": 9,
    "warn": 13,
    "error": 17,
    "fatal": 21,
}

# IP protocol numbers the flow views name; any other protocol shows as its number.
PROTOCOLS: dict[str, int] = {"icmp": 1, "tcp": 6, "udp": 17, "gre": 47, "esp": 50, "icmp6": 58}

_TOKEN_PATTERN = re.compile(r"^[A-Za-z0-9]{3,}$")


class Predicate(NamedTuple):
    """A WHERE-clause fragment paired with the values it binds."""

    sql: str
    params: dict[str, object]


def host_predicate(value: str, pname: str = "host", column: str = "HostName") -> Predicate:
    """Match a dotted name exactly; a short name also matches it under any domain."""
    sql = f"{column} = %({pname})s"
    if "." not in value:
        first_label = f"splitByChar('.', {column})[1] = %({pname})s"
        # startsWith lets the index on the column narrow the read.
        sql = f"startsWith({column}, %({pname})s) AND {first_label}"
    return Predicate(sql=sql, params={pname: value})


def _match_predicate(column: str, value: str, pname: str) -> Predicate:
    """Match ``column`` against comma-separated values; ``*`` is a wildcard.

    One exact value is ``=``, several are ``has``, one wildcard is LIKE,
    and a wildcard among several becomes one anchored regex, never OR.
    """
    parts = [part.strip() for part in value.split(",") if part.strip()]
    if not parts:
        raise ConfigError("filter value is empty")
    wild = any("*" in part for part in parts)
    if len(parts) == 1 and not wild:
        return Predicate(sql=f"{column} = %({pname})s", params={pname: parts[0]})
    if not wild:
        return Predicate(sql=f"has(%({pname})s, {column})", params={pname: parts})
    if len(parts) == 1:
        like = re.sub(r"([\\%_])", r"\\\1", parts[0]).replace("*", "%")
        return Predicate(sql=f"{column} LIKE %({pname})s", params={pname: like})
    alternatives = "|".join(
        ".*".join(re.sub(r"([\\.+?()\[\]{}|^$])", r"\\\1", piece) for piece in part.split("*"))
        for part in parts
    )
    return Predicate(sql=f"match({column}, %({pname})s)", params={pname: f"^(?:{alternatives})$"})


def match_predicate(column: str, value: str, pname: str) -> Predicate:
    """Public form of :func:`_match_predicate` for filters on any text column."""
    return _match_predicate(column, value, pname)


def service_predicate(value: str, pname: str = "service", column: str = "ServiceName") -> Predicate:
    return _match_predicate(column, value, pname)


def namespace_predicate(
    value: str, pname: str = "namespace", column: str = "Namespace"
) -> Predicate:
    return _match_predicate(column, value, pname)


def container_predicate(value: str, pname: str = "container") -> Predicate:
    """Map-key predicate against LogAttributes. Callers must also request
    a preflight (see builder.build_container_preflight) before trusting a
    container-scoped result."""
    return Predicate(sql=f"LogAttributes['container_name'] = %({pname})s", params={pname: value})


def level_predicate(level: str, pname: str = "level") -> Predicate:
    """At-or-above filter: a level name (``warning`` aliases ``warn``) or number 1-24."""
    key = level.strip().lower()
    if key == "warning":
        key = "warn"
    if key in _SEVERITY_LADDER:
        number = _SEVERITY_LADDER[key]
    elif key.isdigit() and 1 <= int(key) <= 24:
        number = int(key)
    else:
        accepted = ", ".join(_SEVERITY_LADDER)
        raise ConfigError(f"unknown level '{level}'; accepted: {accepted}, or a number 1-24")
    return Predicate(sql=f"SeverityNumber >= %({pname})s", params={pname: number})


def _parts(value: str) -> list[str]:
    parts = [part.strip() for part in value.split(",") if part.strip()]
    if not parts:
        raise ConfigError("filter value is empty")
    return parts


def _network(part: str) -> str:
    try:
        return str(ipaddress.ip_network(part, strict=False))
    except ValueError:
        raise ConfigError(f"'{part}' is not an IP address or CIDR prefix") from None


def address_predicate(value: str, pname: str, column: str) -> Predicate:
    """Match an address column against comma-separated values, as :func:`_match_predicate` does.

    A value with ``/`` makes every value a CIDR prefix, tested with ``isIPAddressInRange``.
    A column value that is not an address never matches.
    """
    parts = _parts(value)
    if not any("/" in part for part in parts):
        return _match_predicate(column, value, pname)
    if any("*" in part for part in parts):
        raise ConfigError("a CIDR filter cannot also use the * wildcard")
    test = (
        f"if(isIPv4String({column}) + isIPv6String({column}) > 0, "
        f"isIPAddressInRange({column}, r), 0)"
    )
    return Predicate(
        sql=f"arrayExists(r -> {test}, %({pname})s)",
        params={pname: [_network(part) for part in parts]},
    )


def port_predicate(value: str, pname: str = "port") -> Predicate:
    """Match flows whose source or destination port is any of the comma-separated ports."""
    ports = []
    for part in _parts(value):
        if not part.isdigit() or int(part) > 65535:
            raise ConfigError(f"'{part}' is not a port number (0-65535)")
        ports.append(int(part))
    return Predicate(sql=f"hasAny([srcport, dstport], %({pname})s)", params={pname: ports})


def protocol_predicate(value: str, pname: str = "proto") -> Predicate:
    """Match an IP protocol by name (see :data:`PROTOCOLS`) or number, comma-separated."""
    numbers = []
    for part in _parts(value):
        number = PROTOCOLS.get(part.lower())
        if number is None:
            if not part.isdigit() or int(part) > 255:
                accepted = ", ".join(PROTOCOLS)
                raise ConfigError(f"unknown protocol '{part}'; accepted: {accepted}, or 0-255")
            number = int(part)
        numbers.append(number)
    if len(numbers) == 1:
        return Predicate(sql=f"protocol = %({pname})s", params={pname: numbers[0]})
    return Predicate(sql=f"has(%({pname})s, protocol)", params={pname: numbers})


def metric_name_predicate(name: str, pname: str = "name") -> Predicate:
    """Matches an exact metric name or, for a stem like ``k8s.node.memory``, every child."""
    return Predicate(sql=f"startsWith(MetricName, %({pname})s)", params={pname: name})


def since_predicate(cursor: object, pname: str = "since", column: str = "Timestamp") -> Predicate:
    """Row-append predicate for polling: rows strictly after ``cursor``."""
    return Predicate(sql=f"{column} > %({pname})s", params={pname: cursor})


def time_predicate(
    window: str, pname: str = "tr", column: str = "Timestamp", upper_bound: bool = True
) -> Predicate:
    """Timestamp window plus its toDate partition-pruning companion.

    ``upper_bound`` caps the window at ``now()``; a source with a bad
    clock otherwise fills every newest-first view with future rows.
    """
    count, unit = parse_time_range(window)
    count_param = f"{pname}_count"
    sql = (
        f"{column} >= now() - INTERVAL %({count_param})s {unit} "
        f"AND toDate({column}) >= toDate(now() - INTERVAL %({count_param})s {unit})"
    )
    if upper_bound:
        sql += f" AND {column} <= now()"
    return Predicate(sql=sql, params={count_param: count})


def build_search_predicate(term: str, pname: str = "search") -> tuple[Predicate, str]:
    """Token-index match for a single plain word, substring match otherwise.

    Quote, percent, underscore and backslash characters in `term` are bound
    as part of the parameter value, never escaped into the SQL text.
    """
    if _TOKEN_PATTERN.fullmatch(term):
        return Predicate(sql=f"hasToken(Body, %({pname})s)", params={pname: term}), "token"
    return Predicate(sql=f"Body ILIKE %({pname})s", params={pname: f"%{term}%"}), "ilike"
