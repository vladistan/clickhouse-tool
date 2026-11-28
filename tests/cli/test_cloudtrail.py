"""The `cloudtrail` verb against a stubbed connection."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

import clickhouse_tool.cli.commands.cloudtrail as cloudtrail_module
from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.main import app
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.models import SqlStatement

pytestmark = pytest.mark.unit

runner = CliRunner()


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> dict[str, SqlStatement]:
    seen: dict[str, SqlStatement] = {}

    def run_statement(
        _client: object, statement: SqlStatement, _formatter: object, **_k: object
    ) -> None:
        seen["statement"] = statement

    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: ResolvedProfile())
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: object())
    monkeypatch.setattr(wiring, "resolve_logs_table", lambda _p: "otel.otel_logs")
    monkeypatch.setattr(cloudtrail_module, "run_statement", run_statement)
    return seen


def test_cloudtrail_passes_every_filter(captured: dict[str, SqlStatement]) -> None:
    result = runner.invoke(
        app,
        [
            "cloudtrail", "--instance", "i-1", "--principal", "ops", "--method", "Describe%",
            "--source", "ec2", "--errors", "--since", "6h", "-n", "5", "--no-header",
        ],
    )  # fmt: skip
    assert result.exit_code == 0, result.stdout
    params = captured["statement"].params
    assert (params["instance"], params["principal"], params["method"]) == (
        "i-1",
        "ops",
        "Describe%",
    )
    assert (params["service"], params["limit"], params["tr_count"]) == ("ec2", 5, 6)


def test_cloudtrail_header_names_the_utc_time_column(captured: dict[str, SqlStatement]) -> None:
    result = runner.invoke(app, ["cloudtrail", "--header"])
    assert result.exit_code == 0, result.stdout
    assert "time=time (UTC)" in result.stderr
    assert "window=-24h..now" in result.stderr


def test_cloudtrail_rejects_both_window_options(captured: dict[str, SqlStatement]) -> None:
    result = runner.invoke(app, ["cloudtrail", "-t", "1h", "--since", "2h"])
    assert result.exit_code != 0
