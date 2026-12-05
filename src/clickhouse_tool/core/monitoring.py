"""Sentry integration for error tracking and performance monitoring.

DSN precedence: CLICKHOUSE_TOOL_SENTRY_DSN, then ``sentry_dsn`` in the
TOML config, then the built-in endpoint. An empty override disables
reporting.
"""

from __future__ import annotations

import importlib.metadata
import json
import os
import sys
from collections.abc import Iterable
from typing import Any
from urllib.parse import urlsplit

import sentry_sdk
from sentry_sdk.integrations.atexit import AtexitIntegration
from sentry_sdk.integrations.stdlib import StdlibIntegration

from clickhouse_tool.__about__ import __version__
from clickhouse_tool.core import tracing
from clickhouse_tool.core.config import load_layers
from clickhouse_tool.core.errors import ConfigError

_DISTRIBUTION = "clickhouse-tool"
_DSN_ENV_VAR = "CLICKHOUSE_TOOL_SENTRY_DSN"
_FLUSH_TIMEOUT_S = 2.0
# Seconds the exit hook waits for queued events; the command's own flush runs first.
_SHUTDOWN_TIMEOUT_S = 0.5
_SLOW_ENV_VAR = "CLICKHOUSE_TOOL_SLOW_QUERY_S"
_DEFAULT_DSN = "https://2931aea481d7dee6cfec6081784dd77c@o4508594232426496.ingest.us.sentry.io/4512104538832896"  # pragma: allowlist secret  # gitleaks:allow


def _quiet_shutdown(pending: int, timeout: float) -> None:
    """Replace Sentry's "attempting to send pending events" banner: exit stays silent."""


def resolve_dsn() -> tuple[str, str]:
    """Return the effective DSN and the name of the level that supplied it."""
    env_dsn = os.environ.get(_DSN_ENV_VAR)
    if env_dsn is not None:
        return env_dsn, f"env: {_DSN_ENV_VAR}"
    config_dsn = _config_file_dsn()
    if config_dsn is not None:
        return config_dsn, "config file"
    return _DEFAULT_DSN, "default"


def _config_file_dsn() -> str | None:
    # An unreadable config must not stop Sentry starting; the command
    # that needs the config reports the same error through the CLI funnel.
    try:
        return load_layers().sentry_dsn
    except (ConfigError, OSError):
        return None


def resolve_slow_query_s() -> float:
    """Seconds above which a query span gets the slow tag: env, then config, then 2."""
    raw = os.environ.get(_SLOW_ENV_VAR)
    if raw:
        try:
            return float(raw)
        except ValueError:
            return tracing.DEFAULT_SLOW_QUERY_S
    try:
        configured = load_layers().slow_query_s
    except (ConfigError, OSError):
        configured = None
    return tracing.DEFAULT_SLOW_QUERY_S if configured is None else configured


def mask_dsn(dsn: str) -> str:
    """Render a DSN for display with its public key hidden."""
    if not dsn:
        return "(disabled)"
    key = urlsplit(dsn).username
    if not key:
        return dsn
    return dsn.replace(f"{key}@", "***@", 1)


def detect_environment() -> str:
    """``local`` for an editable or source-directory install, ``prod`` otherwise."""
    try:
        dist = importlib.metadata.distribution(_DISTRIBUTION)
    except importlib.metadata.PackageNotFoundError:
        return "local"
    return environment_for(dist.read_text("direct_url.json"))


def environment_for(direct_url_json: str | None) -> str:
    """Map a PEP 610 ``direct_url.json`` body to a Sentry environment name."""
    if direct_url_json is None:
        return "prod"
    return "local" if "dir_info" in json.loads(direct_url_json) else "prod"


def scrub_argv(argv: Iterable[str], commands: frozenset[str]) -> list[str]:
    """Keep command names and flag names; drop every value.

    Values can hold SQL text, search terms and host names.
    """
    kept: list[str] = []
    for token in argv:
        if token.startswith("--"):
            kept.append(token.split("=", 1)[0])
        elif token.startswith("-") and len(token) > 1:
            kept.append(token[:2])
        elif token in commands:
            kept.append(token)
    return kept


def setup_sentry(environment: str | None = None, commands: frozenset[str] = frozenset()) -> None:
    """Initialize Sentry from the resolved DSN, or no-op if explicitly disabled.

    ``commands`` names the CLI's subcommands, so reports can keep them
    while dropping argument values.
    """
    dsn, _source = resolve_dsn()
    if not dsn:
        return

    def before_send(event: Any, _hint: dict[str, Any]) -> Any:
        extra = event.get("extra")
        if extra and "sys.argv" in extra:
            extra["sys.argv"] = scrub_argv(sys.argv[1:], commands)
        return event

    def before_send_span(span: Any, _hint: dict[str, Any]) -> Any:
        attributes = span.get("attributes") or {}
        if "process.command_args" in attributes:
            attributes["process.command_args"] = scrub_argv(sys.argv[1:], commands)
        return span

    sentry_sdk.init(
        dsn=dsn,
        traces_sample_rate=1.0,
        environment=environment or detect_environment(),
        release=__version__,
        attach_stacktrace=True,
        # Frame locals, breadcrumbs and query data can hold credentials and SQL text.
        data_collection={
            "user_info": False,
            "stack_frame_variables": False,
            "database_query_data": False,
            "http_bodies": [],
        },
        max_breadcrumbs=0,
        before_send=before_send,
        before_send_span=before_send_span,
        # Library spans carry raw SQL and URLs; only the scrubbed spans go out.
        auto_enabling_integrations=False,
        disabled_integrations=[StdlibIntegration],
        shutdown_timeout=_SHUTDOWN_TIMEOUT_S,
        integrations=[AtexitIntegration(callback=_quiet_shutdown)],
    )
    tracing.activate(resolve_slow_query_s())


def report_crash(exc: BaseException) -> None:
    """Send one unexpected exception and wait briefly for delivery."""
    sentry_sdk.capture_exception(exc)
    sentry_sdk.flush(timeout=_FLUSH_TIMEOUT_S)
