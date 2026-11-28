"""Turns a resolved profile into a client, and its logs table into a name.

Where a profile unwraps a secret or becomes a client. Table resolution
is a separate path (:func:`resolve_logs_table`), so the two never diverge.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from pydantic import SecretStr

from clickhouse_tool.core import tracing
from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.client.factory import make_client
from clickhouse_tool.core.client.hints import HintingClient
from clickhouse_tool.core.client.resilient import ResilientClient
from clickhouse_tool.core.config import ResolvedProfile, SsmRef, load_layers, resolve_profile
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.schema import probe_columns
from clickhouse_tool.core.ssm import materialise_secrets
from clickhouse_tool.formatters.cells import dim
from clickhouse_tool.query.intents import MetricSource
from clickhouse_tool.query.tables import validate_qualified_table

_CREDENTIALS_MESSAGE = "Getting credentials..."
_ERASE_LINE = "\r\x1b[2K"
_DRIVER_PACKAGE = {"native": "clickhouse-driver", "http": "clickhouse-connect"}


@dataclass(slots=True)
class ConnectionParams:
    """A resolved profile narrowed to the plain types the client protocol needs.

    Not frozen: ``ClientProfile`` declares settable attributes, and mypy's
    structural check on a ``Protocol`` requires a matching settable field.
    """

    host: str
    port: int
    transport: str
    database: str
    user: str
    password: str
    secure: bool
    connect_timeout: float
    query_timeout: float


def _unwrap_credential(value: str | SsmRef | SecretStr | None, field_name: str) -> str:
    if value is None:
        return ""
    if isinstance(value, SsmRef):
        raise ConfigError(
            f"unresolved secret reference on '{field_name}' (ssm:{value.ssm}) survived into "
            "the connection adapter"
        )
    if isinstance(value, SecretStr):
        return value.get_secret_value()
    return value


@contextmanager
def _credentials_notice(profile: ResolvedProfile) -> Iterator[None]:
    """Show a message on a terminal's stderr while SSM secrets are fetched, then erase it."""
    pending = any(isinstance(getattr(profile, name), SsmRef) for name in ("user", "password"))
    if not (pending and sys.stderr.isatty()):
        yield
        return
    styled = not os.environ.get("NO_COLOR")
    print(dim(_CREDENTIALS_MESSAGE, styled), end="", file=sys.stderr, flush=True)
    try:
        yield
    finally:
        print(_ERASE_LINE, end="", file=sys.stderr, flush=True)


def open_client(
    resolved_profile: ResolvedProfile, *, reconnect_cap: float | None = None
) -> ChClient:
    """Materialise secrets, narrow types into the adapter, and open the backend client.

    With ``reconnect_cap`` (long-running commands), the first connect must succeed at once;
    later failures retry for up to that many seconds.
    """
    with _credentials_notice(resolved_profile):
        profile = materialise_secrets(resolved_profile)
    params = ConnectionParams(
        host=profile.host,
        port=profile.port,
        transport=profile.transport,
        database=profile.database,
        user=_unwrap_credential(profile.user, "user"),
        password=_unwrap_credential(profile.password, "password"),
        secure=profile.secure,
        connect_timeout=float(profile.connect_timeout),
        query_timeout=float(profile.query_timeout),
    )
    try:
        with tracing.span("cli.connect", transport=params.transport):
            client: ChClient = HintingClient(make_client(params), params.database)
            if reconnect_cap is not None:
                client.ping()
                client = ResilientClient(client, cap_s=reconnect_cap)
            return client
    except ImportError as exc:
        package = _DRIVER_PACKAGE.get(profile.transport, profile.transport)
        raise ConfigError(
            f"transport '{profile.transport}' requires the '{package}' package, "
            f"which is not installed -- install it with `pip install clickhouse-tool[{profile.transport}]`"
        ) from exc


def resolve_logs_table(profile: ResolvedProfile) -> str:
    """Turn a resolved profile's database and logs table into a validated qualified name."""
    return validate_qualified_table(profile.database, profile.logs_table)


def resolve_flow_table(profile: ResolvedProfile) -> str:
    """Turn a resolved profile's ``flow_table`` into a validated qualified name.

    A bare table name lives in the profile's database.
    """
    database, dot, table = profile.flow_table.partition(".")
    if not dot:
        return validate_qualified_table(profile.database, database)
    return validate_qualified_table(database, table)


_METRICS_GAUGE_TABLE = "otel_metrics_gauge"
_METRIC_KINDS = ("gauge", "sum", "all")


def resolve_metrics_table(profile: ResolvedProfile) -> str:
    """Turn a resolved profile's database into the metrics gauge table's qualified name."""
    return validate_qualified_table(profile.database, _METRICS_GAUGE_TABLE)


def resolve_metric_sources(
    profile: ResolvedProfile, client: ChClient, kind: str
) -> tuple[MetricSource, ...]:
    """The metrics tables ``kind`` (gauge, sum or all) selects, each probed for ``HostName``."""
    if kind not in _METRIC_KINDS:
        raise ConfigError(f"unknown --kind '{kind}'; accepted: {', '.join(_METRIC_KINDS)}")
    kinds = ("gauge", "sum") if kind == "all" else (kind,)
    probed = []
    for name in kinds:
        table = validate_qualified_table(profile.database, f"otel_metrics_{name}")
        probed.append((name, table, probe_columns(client, table)))
    present = [item for item in probed if item[2]]
    if kind == "all" and present and len(present) < len(probed):
        absent = next(name for name, _, columns in probed if not columns)
        text = f"note: no {absent} table in this profile; showing {present[0][0]} metrics only"
        print(dim(text, sys.stderr.isatty() and not os.environ.get("NO_COLOR")), file=sys.stderr)
        probed = present
    return tuple(
        MetricSource(name, table, "HostName" in columns) for name, table, columns in probed
    )


def load_profile(profile_name: str | None, **cli_overrides: object) -> ResolvedProfile:
    """Load the TOML config layers and resolve the profile for one CLI invocation."""
    config = load_layers()
    resolved = resolve_profile(config, profile_name, **cli_overrides)
    if resolved.active_profile:
        tracing.set_tag("profile", resolved.active_profile)
    return resolved
