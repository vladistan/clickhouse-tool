"""The source header line, ``--since``, clean server errors and the alias warning."""

from __future__ import annotations

import sys

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli import main as main_module
from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.query import warn_keyword_aliases
from clickhouse_tool.cli.header import (
    header_line,
    resolve_window,
    show_header,
    table_label,
    zone_label,
)
from clickhouse_tool.cli.main import app
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import SchemaError
from clickhouse_tool.core.exit_codes import ExitCode
from clickhouse_tool.core.logging import is_verbose, setup_logging
from clickhouse_tool.core.models import RowSet, SqlStatement
from clickhouse_tool.query.intents import MetricSource

pytestmark = pytest.mark.unit

runner = CliRunner()
_LOCAL = ResolvedProfile(host="ch.example", database="otel", active_profile="local")
_STACK = ResolvedProfile(
    host="ch.stack.example",
    database="default",
    active_profile="stack",
    store_label="ClickStack",
)


def test_header_names_profile_store_table_time_and_window() -> None:
    line = header_line(
        _LOCAL, table="otel_logs", time_column="Timestamp", zone="UTC", window="-1h..now"
    )
    assert line == (
        "profile=local  store=ch.example/otel  table=otel_logs  time=Timestamp (UTC)  window=-1h..now"
    )


def test_header_marks_stack_as_clickstack_and_never_shows_a_password() -> None:
    secret = ResolvedProfile(
        host="h",
        active_profile="stack",
        store_label="ClickStack",
        password="hunter2",  # noqa: S106  # pragma: allowlist secret
        user="app",
    )
    line = header_line(secret)
    assert line.startswith("profile=stack (ClickStack)  store=h/")
    assert "hunter2" not in line
    assert "ClickStack" not in header_line(_LOCAL)


def test_header_stays_under_160_cells() -> None:
    long = ResolvedProfile(host="h" * 200, active_profile="p")
    assert len(header_line(long, table="t", window="-1h..now")) < 160


def test_labels() -> None:
    assert zone_label("UTC", utc=False, configured="local") == "UTC"
    assert zone_label("Europe/Berlin", utc=False, configured="local") == "local Europe/Berlin"
    assert zone_label("Europe/Berlin", utc=True, configured="local") == "Europe/Berlin"
    assert zone_label("Asia/Tokyo", utc=False, configured="Asia/Tokyo") == "Asia/Tokyo"
    assert table_label(_LOCAL, "otel.otel_logs") == "otel_logs"
    assert table_label(_LOCAL, "flowlogs.flow_log") == "flowlogs.flow_log"


def test_show_header_follows_the_flag_and_the_terminal(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys.stdout, "isatty", lambda: False)
    show_header(_LOCAL, None)
    show_header(_LOCAL, False)
    assert capsys.readouterr().err == ""
    show_header(_LOCAL, True)
    captured = capsys.readouterr()
    assert captured.err.startswith("profile=local")
    assert captured.out == ""
    monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
    show_header(_LOCAL, None)
    assert capsys.readouterr().err.startswith("profile=local")
    show_header(_LOCAL, False)
    assert capsys.readouterr().err == ""


def test_resolve_window() -> None:
    assert resolve_window("2h", None) == "2h"
    assert resolve_window(None, "30m") == "30m"
    assert resolve_window(None, None) is None
    with pytest.raises(Exception, match="not both"):
        resolve_window("2h", "30m")


class _Client:
    def execute(self, statement: SqlStatement) -> RowSet:
        if "system.columns" in statement.sql:
            return RowSet(columns=(), rows=(("Timestamp",), ("InsertedAt",)), row_count=2)
        return RowSet(columns=(), rows=((1, 2, 3),), row_count=1)

    def close(self) -> None:
        pass


@pytest.fixture
def _stubs(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    import clickhouse_tool.cli.commands.facets as facets_module
    import clickhouse_tool.cli.commands.flows as flows_module
    import clickhouse_tool.cli.commands.logs as logs_module
    import clickhouse_tool.cli.commands.metrics as metrics_module

    seen: dict[str, object] = {}

    def fake_run(_client: object, statement: SqlStatement, *_a: object, **_k: object) -> None:
        seen["statement"] = statement

    def fake_sources(
        _profile: ResolvedProfile, _client: object, kind: str
    ) -> tuple[MetricSource, ...]:
        kinds = ("gauge", "sum") if kind == "all" else (kind,)
        return tuple(MetricSource(k, f"otel.otel_metrics_{k}") for k in kinds)

    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: _LOCAL)
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _Client())
    monkeypatch.setattr(wiring, "resolve_metric_sources", fake_sources)
    for module in (logs_module, flows_module, metrics_module, facets_module):
        monkeypatch.setattr(module, "run_statement", fake_run)
    return seen


def test_logs_header_names_the_logs_table_and_window(_stubs: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--header", "--since", "30m", "--utc"])
    assert result.exit_code == 0, result.stderr
    assert "table=otel_logs  time=Timestamp (UTC)  window=-30m..now" in result.stderr
    assert "profile=" not in result.stdout


def test_logs_follow_header_uses_the_arrival_column(
    _stubs: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    import clickhouse_tool.cli.commands.logs as logs_module

    monkeypatch.setattr(logs_module, "run_follow", lambda *_a, **_k: None)
    result = runner.invoke(app, ["logs", "--header", "--follow", "--utc"])
    assert result.exit_code == 0, result.stderr
    assert "time=InsertedAt (UTC)  window=now..follow" in result.stderr


def test_no_header_flag_silences_the_line(_stubs: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--no-header"])
    assert result.exit_code == 0
    assert "profile=" not in result.stderr


def test_flows_header_names_start_time_and_since_works(_stubs: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--header", "--since", "5m"])
    assert result.exit_code == 0, result.stderr
    assert "time=start_time" in result.stderr
    assert "window=-5m..now" in result.stderr


def test_metrics_header_names_timeunix_and_both_tables(_stubs: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "names", "--header", "--since", "1h"])
    assert result.exit_code == 0, result.stderr
    assert (
        "table=otel_metrics_gauge+otel_metrics_sum  time=TimeUnix (UTC)  window=-1h..now"
        in result.stderr
    )


def test_facets_header(_stubs: dict[str, object]) -> None:
    result = runner.invoke(app, ["hosts", "--header", "--stream", "logs"])
    assert result.exit_code == 0, result.stderr
    assert "table=otel_logs  time=Timestamp  window=-2h..now" in result.stderr


@pytest.mark.parametrize(
    "argv",
    [
        ["logs", "-t", "1h", "--since", "2h"],
        ["flows", "-t", "1h", "--since", "2h"],
        ["metrics", "names", "-t", "1h", "--since", "2h"],
        ["metrics", "latest", "-t", "1h", "--since", "2h"],
    ],
)
def test_time_range_and_since_together_is_a_usage_error(
    _stubs: dict[str, object], argv: list[str]
) -> None:
    result = runner.invoke(app, argv)
    assert result.exit_code == 2


def test_latest_since_sets_the_window(_stubs: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "latest", "--header", "--since", "45m"])
    assert result.exit_code == 0, result.stderr
    assert "window=-45m..now" in result.stderr


def test_since_and_header_show_in_help() -> None:
    for verb in ("logs", "flows"):
        text = runner.invoke(app, [verb, "--help"]).stdout
        assert "--since" in text
        assert "--no-header" in text


def test_query_header_has_profile_and_store_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import clickhouse_tool.cli.commands.query as query_module

    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: _STACK)
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _Client())
    monkeypatch.setattr(query_module, "run_statement", lambda *_a, **_k: None)
    monkeypatch.setattr(query_module, "_resolve_sql", lambda sql: sql)
    result = runner.invoke(app, ["query", "SELECT 1 AS first", "--header"])
    assert result.exit_code == 0, result.stderr
    assert "profile=stack (ClickStack)  store=ch.stack.example/default" in result.stderr
    assert "warning: alias 'first' may clash with a keyword" in result.stderr


def test_alias_warning_lists_each_clashing_alias_once(
    capsys: pytest.CaptureFixture[str],
) -> None:
    warn_keyword_aliases("SELECT a AS first, b as `Last`, c AS first, d AS ok, e AS order")
    lines = capsys.readouterr().err.splitlines()
    assert lines == [
        "warning: alias 'first' may clash with a keyword",
        "warning: alias 'last' may clash with a keyword",
        "warning: alias 'order' may clash with a keyword",
    ]
    warn_keyword_aliases("SELECT 1 AS total")
    assert capsys.readouterr().err == ""


def test_server_error_prints_one_clean_line_with_hints() -> None:
    error = SchemaError(
        "Code: 47.\nDB::Exception: Unknown identifier `X`. Maybe you meant: ['Y']. "
        "Stack trace:\n\n0. DB::Exception",
        code=47,
    )
    error.hints = ("Y", "Z")
    setup_logging(False)
    assert main_module._error_text(error) == (
        "error: code 47: Unknown identifier `X`. did you mean: Y, Z"
    )


def test_verbose_server_error_adds_full_message_and_traceback() -> None:
    error = SchemaError("Code: 60.\nDB::Exception: gone. Stack trace:\n\n0. frame", code=60)
    setup_logging(True)
    try:
        assert is_verbose()
        text = main_module._error_text(error)
    finally:
        setup_logging(False)
    assert text.startswith("error: code 60: gone.\n")
    assert "0. frame" in text
    assert "SchemaError" in text


def test_error_without_a_server_code_keeps_the_plain_format() -> None:
    from clickhouse_tool.core.errors import ConfigError

    assert main_module._error_text(ConfigError("bad flag")) == "Error: bad flag"


def test_run_exits_with_schema_code_and_one_stderr_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class _Failing(_Client):
        def execute(self, statement: SqlStatement) -> RowSet:
            if "system.columns" in statement.sql:
                return RowSet(columns=(), rows=(("TimeUnix",),), row_count=1)
            raise SchemaError("Code: 47.\nDB::Exception: Unknown identifier `TimeUnixx`.", code=47)

    import clickhouse_tool.cli.commands.query as query_module

    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: _LOCAL)
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _Failing())
    monkeypatch.setattr(query_module, "_resolve_sql", lambda sql: sql)
    monkeypatch.setattr(sys, "argv", ["clickhouse-tool", "query", "SELECT TimeUnixx FROM a.b"])
    with pytest.raises(SystemExit) as info:
        main_module.run()
    assert info.value.code == int(ExitCode.SCHEMA_ERROR)
    err = capsys.readouterr().err.strip().splitlines()
    assert err == ["error: code 47: Unknown identifier `TimeUnixx`."]


def test_zone_label_says_utc_where_the_values_print_raw(_stubs: dict[str, object]) -> None:
    flows_json = runner.invoke(app, ["flows", "--header", "-f", "json"])
    assert "time=start_time (UTC)" in flows_json.stderr
    full = runner.invoke(app, ["logs", "--header", "--full", "-f", "json"])
    assert "time=Timestamp (UTC)" in full.stderr


def test_facets_accept_since_and_reject_both(_stubs: dict[str, object]) -> None:
    result = runner.invoke(app, ["hosts", "--header", "--stream", "logs", "--since", "3h"])
    assert result.exit_code == 0, result.stderr
    assert "window=-3h..now" in result.stderr
    statement = _stubs["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["tr_count"] == 3
    result = runner.invoke(app, ["services", "--stream", "logs", "--since", "3h"])
    assert result.exit_code == 0, result.stderr
    assert runner.invoke(app, ["hosts", "-t", "1h", "--since", "2h"]).exit_code == 2
    assert runner.invoke(app, ["services", "-t", "1h", "--since", "2h"]).exit_code == 2
