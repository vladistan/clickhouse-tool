"""The typer application, its global options, and the sole error funnel.

The only place in the package that decides an exit code.
"""

from __future__ import annotations

import os
import re
import sys
import traceback

import typer

from clickhouse_tool.__about__ import __version__
from clickhouse_tool.cli.commands import (
    attributes,
    cloudtrail,
    facets,
    flows,
    gaps,
    listing,
    logs,
    metrics,
    query,
    sources,
    tables,
)
from clickhouse_tool.cli.commands import config as config_command
from clickhouse_tool.core import tracing
from clickhouse_tool.core.client.resilient import is_connection_failure, short_reason
from clickhouse_tool.core.errors import ClickhouseToolError, ConnectionFailed, server_summary
from clickhouse_tool.core.exit_codes import ExitCode
from clickhouse_tool.core.logging import is_verbose
from clickhouse_tool.core.monitoring import report_crash, setup_sentry

# Frees the single-letter flag from typer's default help binding so a verb
# can use it for --host instead.
app = typer.Typer(
    help="clickhouse-tool -- query and administer the OTel ClickHouse store.",
    context_settings={"help_option_names": ["--help"]},
    no_args_is_help=True,
)


def _print_version(value: bool) -> None:
    if value:
        typer.echo(f"clickhouse-tool {__version__}")
        raise typer.Exit(int(ExitCode.SUCCESS))


@app.callback()
def _global_options(
    version: bool = typer.Option(
        False,
        "--version",
        callback=_print_version,
        is_eager=True,
        help="Show the version and exit",
    ),
) -> None:
    # No docstring: it would replace the app help text.
    pass


app.command("logs")(logs.logs)
app.add_typer(flows.app, name="flows")
app.command("cloudtrail")(cloudtrail.cloudtrail)
app.command("facets")(attributes.facets)
app.command("sources")(sources.sources)
app.command("seen")(sources.seen)
app.command("gaps")(gaps.gaps)
app.command("hosts")(facets.hosts)
app.command("services")(facets.services)
app.command("list")(listing.list_)
app.command("lift")(listing.lift)
app.command("query", context_settings={"ignore_unknown_options": True})(query.query)
app.add_typer(config_command.app, name="config")
app.command("tables")(tables.tables)
app.add_typer(metrics.app, name="metrics")


def _command_names(typer_app: typer.Typer) -> frozenset[str]:
    """Every command and sub-app name registered on ``typer_app``, recursively."""
    names = {command.name for command in typer_app.registered_commands if command.name}
    for group in typer_app.registered_groups:
        if group.name:
            names.add(group.name)
        if group.typer_instance is not None:
            names |= _command_names(group.typer_instance)
    return frozenset(names)


_COMMAND_NAMES = _command_names(app)
_SERVER_GUESS = re.compile(r"\s*Maybe you meant: \[[^\]]*\]\.?")
# Set to any non-empty value to raise after startup: verifies crash reporting end to end.
FORCE_CRASH_ENV_VAR = "CLICKHOUSE_TOOL_FORCE_CRASH"


def run() -> None:
    """Entry point installed as the ``clickhouse-tool`` console script."""
    setup_sentry(commands=_COMMAND_NAMES)
    tracing.start_command(sys.argv[1:], _COMMAND_NAMES)
    status = "ok"
    try:
        _run()
    except SystemExit as exc:
        status = {0: "ok", None: "ok", 130: "cancelled"}.get(exc.code, "internal_error")  # type: ignore[arg-type]
        raise
    except BaseException:
        status = "internal_error"
        raise
    finally:
        tracing.finish_command(status)
        tracing.flush()


def _run() -> None:
    try:
        if os.environ.get(FORCE_CRASH_ENV_VAR):
            raise RuntimeError(f"forced crash: {FORCE_CRASH_ENV_VAR} is set")
        app()
    except ClickhouseToolError as exc:
        typer.echo(_error_text(exc), err=True)
        raise SystemExit(int(exc.exit_code)) from None
    except BrokenPipeError:
        _silence_broken_pipe()
        raise SystemExit(0) from None
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except SystemExit:
        raise
    except Exception as exc:
        if is_connection_failure(exc):
            typer.echo(f"Error: connection failed: {short_reason(exc)}", err=True)
            raise SystemExit(int(ExitCode.CONNECTION_FAILED)) from None
        report_crash(exc)
        typer.echo(f"Error: {exc}", err=True)
        raise SystemExit(int(ExitCode.GENERAL_ERROR)) from None


def _error_text(exc: ClickhouseToolError) -> str:
    """The stderr text: one ``error: code N: ...`` line for a server error, full detail with -v."""
    if exc.code is None:
        if isinstance(exc, ConnectionFailed) and not is_verbose():
            return f"Error: connection failed: {short_reason(exc)}"
        return f"Error: {exc.message}"
    summary = server_summary(exc.message)
    if exc.hints:
        summary = _SERVER_GUESS.sub("", summary)
    text = f"error: code {exc.code}: {summary}"
    if exc.hints:
        text += f" did you mean: {', '.join(exc.hints)}"
    if is_verbose():
        trace = "".join(traceback.format_exception(exc))
        text += f"\n{exc.message}\n{trace}"
    return text


def _silence_broken_pipe() -> None:
    """Redirect stdout to devnull so Python's shutdown doesn't report the pipe error."""
    devnull = os.open(os.devnull, os.O_WRONLY)
    os.dup2(devnull, sys.stdout.fileno())
    os.close(devnull)


if __name__ == "__main__":
    run()
