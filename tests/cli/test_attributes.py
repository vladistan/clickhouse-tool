"""The `facets` verb: the statement it sends and what it prints."""

from __future__ import annotations

import json

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.attributes import facet_rows
from clickhouse_tool.cli.commands.sources import build_rowset
from clickhouse_tool.cli.main import app
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.models import RowSet, SqlStatement
from clickhouse_tool.query.attributes import build_attribute_facets, build_service_names

pytestmark = pytest.mark.unit

runner = CliRunner()
_TABLE = "otel.otel_logs"
_ROWS = [
    ("log", "level", 3, 900, [(700, "info"), (150, "warn"), (50, "error")]),
    ("resource", "host.name", 1, 1000, [(1000, "web-1")]),
]


class _Client:
    def __init__(self, found: list[tuple[object, ...]], names: list[str]) -> None:
        self.found = found
        self.names = names
        self.statements: list[SqlStatement] = []
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.statements.append(statement)
        if "DISTINCT ServiceName" in statement.sql:
            return build_rowset(("s",), [(n,) for n in self.names])
        return build_rowset(("c",), self.found)

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> _Client:
    made = _Client(_ROWS, ["payments", "payroll", "web"])
    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: ResolvedProfile())
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: made)
    monkeypatch.setattr(wiring, "resolve_logs_table", lambda _p: _TABLE)
    return made


def test_the_statement_samples_with_a_limit_subquery_and_binds_every_value() -> None:
    statement = build_attribute_facets("web", "1h", _TABLE, 500)

    assert f"FROM {_TABLE} WHERE" in statement.sql
    assert "LIMIT %(sample)s" in statement.sql
    assert "LogAttributes" in statement.sql
    assert "ResourceAttributes" in statement.sql
    assert statement.params["sample"] == 500
    assert statement.params["top"] == 5
    assert "web" in statement.params.values() or "^(?:web)$" in statement.params.values()


def test_default_window_and_sample(client: _Client) -> None:
    result = runner.invoke(app, ["facets", "--service", "web", "--no-header"])

    assert result.exit_code == 0, result.output
    statement = client.statements[0]
    assert statement.params["sample"] == 20000
    assert statement.params["fw_count"] == 1
    assert client.closed


def test_window_since_and_sample_options(client: _Client) -> None:
    result = runner.invoke(
        app, ["facets", "--service", "web", "--since", "6h", "--sample", "100", "--no-header"]
    )

    assert result.exit_code == 0, result.output
    assert client.statements[0].params["fw_count"] == 6
    assert client.statements[0].params["sample"] == 100


def test_profile_comes_after_the_subcommand(client: _Client) -> None:
    result = runner.invoke(app, ["facets", "--profile", "lab", "--service", "web", "--no-header"])

    assert result.exit_code == 0, result.output


def test_json_lists_keys_with_distinct_rows_and_top_values(client: _Client) -> None:
    result = runner.invoke(app, ["facets", "--service", "web", "-f", "json", "--no-header"])

    records = json.loads(result.stdout)
    assert records[0] == {
        "scope": "log",
        "key": "level",
        "distinct": 3,
        "rows": 900,
        "top": "info (700), warn (150), error (50)",
    }
    assert records[1]["scope"] == "resource"


def test_table_prints_every_key(client: _Client) -> None:
    result = runner.invoke(app, ["facets", "--service", "web", "--no-header"])

    assert "level" in result.stdout
    assert "host.name" in result.stdout


def test_long_and_multiline_values_are_cut_to_one_line() -> None:
    rows = build_rowset(
        ("a", "b", "c", "d", "e"), [("log", "msg", 1, 1, [(1, "x\ny" + "z" * 100)])]
    )

    (row,) = facet_rows(rows).rows

    assert "\n" not in row[4]
    assert row[4].count("z") < 100
    assert len(row[4]) < 60


def test_no_rows_prints_a_message_and_the_closest_services(
    client: _Client, capsys: pytest.CaptureFixture[str]
) -> None:
    client.found = []

    result = runner.invoke(app, ["facets", "--service", "paymnts", "--no-header"])

    assert result.exit_code == 0
    assert "no data for service 'paymnts' in the last 1h" in result.output
    assert result.output.index("payments") < result.output.index("web")
    assert client.closed


def test_no_rows_in_json_keeps_stdout_parseable(client: _Client) -> None:
    client.found = []

    result = runner.invoke(app, ["facets", "--service", "paymnts", "-f", "json", "--no-header"])

    assert [r["closest"] for r in json.loads(result.stdout)] == ["payments", "payroll", "web"]
    assert "no data for service" not in result.stdout


def test_service_is_required(client: _Client) -> None:
    result = runner.invoke(app, ["facets", "--no-header"])

    assert result.exit_code == 2


def test_help_shows_the_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLUMNS", "200")
    result = runner.invoke(app, ["facets", "--help"])

    assert "(default: 1h)" in result.output
    assert "(default: 20000)" in result.output


def test_service_name_query_is_bounded() -> None:
    statement = build_service_names("1h", _TABLE)

    assert "LIMIT 5000" in statement.sql
