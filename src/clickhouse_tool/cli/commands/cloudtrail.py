"""The `cloudtrail` verb: AWS CloudTrail events that were shipped as logs."""

from __future__ import annotations

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.header import (
    HEADER_OPT,
    RAW_TZ,
    SINCE_HELP,
    resolve_window,
    show_header,
    table_label,
)
from clickhouse_tool.cli.runner import run_statement
from clickhouse_tool.core.logging import setup_logging
from clickhouse_tool.formatters import get_formatter
from clickhouse_tool.query.cloudtrail import build_cloudtrail
from clickhouse_tool.query.intents import CloudtrailQuery

_DEFAULT_WINDOW = "24h"


def cloudtrail(
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
    instance: str | None = typer.Option(
        None, "--instance", help="EC2 instance id, found in aws.resources or the request parameters"
    ),
    principal: str | None = typer.Option(
        None, "--principal", help="Text in aws.principal.arn, any case"
    ),
    method: str | None = typer.Option(
        None, "--method", help="Event name, e.g. RunInstances; with % a pattern, e.g. Describe%"
    ),
    source: str | None = typer.Option(
        None, "--source", help="Service, e.g. ec2 or ec2.amazonaws.com (rpc.service)"
    ),
    errors: bool = typer.Option(False, "--errors", help="Only events with aws.error.code"),
    time_range: str | None = typer.Option(
        None, "-t", "--time-range", help=f"Window, e.g. 6h, 2d (default: {_DEFAULT_WINDOW})"
    ),
    since: str | None = typer.Option(None, "--since", help=SINCE_HELP),
    limit: int = typer.Option(100, "-n", "--limit", help="Maximum events returned"),
    output_format: str | None = typer.Option(None, "-f", "--format", help="Output format"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging"),
    header: bool | None = HEADER_OPT,
) -> None:
    """AWS CloudTrail events, newest first: time (UTC), event, principal, resources, error.

    Reads logs with log.source aws.cloudtrail. Principal is the last segment of the ARN.
    Event is service:method. Region and source address come from the event.
    """
    setup_logging(verbose)
    window = resolve_window(time_range, since) or _DEFAULT_WINDOW
    resolved = wiring.load_profile(profile)
    table = wiring.resolve_logs_table(resolved)
    query = CloudtrailQuery(instance, principal, method, source, errors, window, limit)
    show_header(
        resolved,
        header,
        table=table_label(resolved, table),
        time_column="time",
        zone=RAW_TZ,
        window=f"-{window}..now",
    )
    formatter = get_formatter(output_format or resolved.default_format)
    run_statement(wiring.open_client(resolved), build_cloudtrail(query, table), formatter)
