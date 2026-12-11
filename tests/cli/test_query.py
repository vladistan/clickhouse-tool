"""Tests for the raw-SQL query verb: input resolution and parameter parsing."""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.query import _parse_params, _resolve_sql
from clickhouse_tool.cli.main import app
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import SqlStatement

pytestmark = pytest.mark.unit

runner = CliRunner()


def test_positional_argument_is_used_when_present(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    assert _resolve_sql("SELECT 1") == "SELECT 1"


def test_piped_input_is_used_when_no_argument_is_given(monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    monkeypatch.setattr("sys.stdin", io.StringIO("SELECT 2"))
    assert _resolve_sql(None) == "SELECT 2"


def test_both_supplied_fails_before_any_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    monkeypatch.setattr("sys.stdin", io.StringIO("SELECT 2"))
    with pytest.raises(ConfigError):
        _resolve_sql("SELECT 1")


def test_neither_with_a_terminal_attached_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    with pytest.raises(ConfigError):
        _resolve_sql(None)


def test_repeated_param_flags_collect_into_named_values_split_on_first_separator() -> None:
    params = _parse_params(["a=1", "b=x=y"])
    assert params == {"a": "1", "b": "x=y"}


def test_malformed_param_without_separator_raises() -> None:
    with pytest.raises(ConfigError):
        _parse_params(["missing-separator"])


def test_query_verb_wraps_sql_and_params_with_no_table_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import clickhouse_tool.cli.commands.query as query_module

    captured: dict[str, object] = {}
    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: ResolvedProfile())
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: object())

    def _fake_run_statement(
        _client: object, statement: SqlStatement, _formatter: object, **kwargs: object
    ) -> None:
        captured["statement"] = statement
        captured["table"] = kwargs.get("table")

    monkeypatch.setattr(query_module, "run_statement", _fake_run_statement)
    # sql-resolution's stdin-vs-argument edge cases are covered directly
    # above; CliRunner's stdin is never a tty, which would otherwise trip
    # the "both supplied" branch for every CliRunner invocation.
    monkeypatch.setattr(query_module, "_resolve_sql", lambda sql: sql)

    result = runner.invoke(app, ["query", "SELECT 1", "--param", "x=5"])
    assert result.exit_code == 0, result.stdout
    statement = captured["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.sql == "SELECT 1"
    assert statement.params == {"x": "5"}
    assert captured["table"] is None


def test_positional_sql_wins_when_stdin_is_dev_null(monkeypatch: pytest.MonkeyPatch) -> None:
    with Path(os.devnull).open() as devnull:
        monkeypatch.setattr("sys.stdin", devnull)
        assert _resolve_sql("SELECT 1") == "SELECT 1"


def test_positional_sql_wins_when_stdin_is_an_open_unwritten_pipe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    read_fd, write_fd = os.pipe()
    with os.fdopen(read_fd) as reader:
        monkeypatch.setattr("sys.stdin", reader)
        started = time.monotonic()
        assert _resolve_sql("SELECT 1") == "SELECT 1"
        with pytest.raises(ConfigError, match="no SQL given"):
            _resolve_sql(None)
        assert time.monotonic() - started < 2
    os.close(write_fd)


def test_non_empty_pipe_with_positional_sql_still_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    read_fd, write_fd = os.pipe()
    os.write(write_fd, b"SELECT 2")
    os.close(write_fd)
    with os.fdopen(read_fd) as reader:
        monkeypatch.setattr("sys.stdin", reader)
        with pytest.raises(ConfigError, match="both"):
            _resolve_sql("SELECT 1")


def test_piped_sql_alone_is_read_from_a_real_pipe(monkeypatch: pytest.MonkeyPatch) -> None:
    read_fd, write_fd = os.pipe()
    os.write(write_fd, b"SELECT 2")
    os.close(write_fd)
    with os.fdopen(read_fd) as reader:
        monkeypatch.setattr("sys.stdin", reader)
        assert _resolve_sql(None) == "SELECT 2"


@pytest.mark.parametrize(
    ("args", "configured", "expected_zone"),
    [
        (["--utc"], "Asia/Tokyo", "UTC"),
        ([], "Asia/Tokyo", "Asia/Tokyo"),
    ],
    ids=["utc-flag", "configured-zone"],
)
def test_query_sets_session_timezone(
    monkeypatch: pytest.MonkeyPatch, args: list[str], configured: str, expected_zone: str
) -> None:
    import clickhouse_tool.cli.commands.query as query_module

    captured: dict[str, object] = {}
    monkeypatch.setattr(
        wiring,
        "load_profile",
        lambda _p, **_k: ResolvedProfile(default_timezone=configured),
    )
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: object())
    monkeypatch.setattr(
        query_module,
        "run_statement",
        lambda _c, statement, _f, **_k: captured.__setitem__("statement", statement),
    )
    monkeypatch.setattr(query_module, "_resolve_sql", lambda sql: sql)

    result = runner.invoke(app, ["query", "SELECT timeZone()", *args])

    assert result.exit_code == 0, result.stdout
    statement = captured["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.settings == {"session_timezone": expected_zone}


def _capture_statement(monkeypatch: pytest.MonkeyPatch) -> dict[str, SqlStatement]:
    import clickhouse_tool.cli.commands.query as query_module

    captured: dict[str, SqlStatement] = {}
    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: ResolvedProfile())
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: object())
    monkeypatch.setattr(
        query_module,
        "run_statement",
        lambda _c, statement, _f, **_k: captured.update(statement=statement),
    )
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    return captured


@pytest.mark.parametrize(
    "sql", ["-- note\nSELECT 1", "-- note", "--note\nSELECT 1", "-- --param x=1\nSELECT 1"]
)
def test_sql_starting_with_a_comment_is_taken_as_the_argument(
    monkeypatch: pytest.MonkeyPatch, sql: str
) -> None:
    captured = _capture_statement(monkeypatch)
    result = runner.invoke(app, ["query", sql, "--param", "x=5"])
    assert result.exit_code == 0, result.output
    assert captured["statement"].sql == sql
    assert captured["statement"].params == {"x": "5"}


def test_double_dash_separator_still_passes_sql_through(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _capture_statement(monkeypatch)
    result = runner.invoke(app, ["query", "--", "-- note\nSELECT 1"])
    assert result.exit_code == 0, result.output
    assert captured["statement"].sql == "-- note\nSELECT 1"


def test_mistyped_option_is_rejected_instead_of_run_as_sql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _capture_statement(monkeypatch)
    result = runner.invoke(app, ["query", "--parm"])
    assert result.exit_code != 0
    assert "statement" not in captured
    assert "no such option: --parm" in str(result.exception)
    assert runner.invoke(app, ["query", "--parm", "x=1"]).exit_code != 0
    assert "statement" not in captured


def test_piped_sql_with_leading_comment_is_read_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    import io

    monkeypatch.setattr("sys.stdin", io.StringIO("-- note\nSELECT 2"))
    assert _resolve_sql(None) == "-- note\nSELECT 2"
