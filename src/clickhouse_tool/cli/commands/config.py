"""The skip-secrets verb: shows the resolved profile with provenance.

Never materialises secrets and never opens a connection, so it works
with no AWS credentials present at all.
"""

from __future__ import annotations

import json

import typer

from clickhouse_tool.cli import wiring
from clickhouse_tool.core.monitoring import mask_dsn, resolve_dsn
from clickhouse_tool.formatters.tables import TABLES_ENV, tables_dir
from clickhouse_tool.formatters.tables import sources as table_sources

app = typer.Typer(help="Show the resolved configuration, or `tables` for the lookup tables.")


@app.callback(invoke_without_command=True)
def _group(
    ctx: typer.Context,
    profile: str | None = typer.Option(None, "--profile", help="Named connection profile"),
) -> None:
    """Show the resolved configuration, with secrets redacted."""
    if ctx.invoked_subcommand is None:
        config(profile)


def config(profile: str | None = None) -> None:
    """Print the resolved configuration, with secrets redacted."""
    resolved = wiring.load_profile(profile)
    shown = resolved.model_dump()
    sources = shown.pop("sources")
    dsn, dsn_source = resolve_dsn()
    shown["sentry_dsn"] = mask_dsn(dsn)
    sources["sentry_dsn"] = dsn_source
    shown["sources"] = sources
    print(json.dumps(shown, indent=2, default=str))


@app.command("tables")
def tables() -> None:
    """List the lookup table files read: bundled examples and the user's overlay files."""
    print(f"tables dir: {tables_dir()}  (override: {TABLES_ENV})")
    for source in table_sources():
        user = "not present" if source.user_entries is None else f"{source.user_entries} entries"
        print(f"{source.filename}")
        print(f"  bundled  {source.bundled_path}  {source.bundled_entries} entries")
        print(f"  user     {source.user_path}  {user}")
