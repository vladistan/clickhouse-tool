"""The `sources`, `seen`, `gaps` and `flows exporters` verbs, against a scripted client."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime, timedelta

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.commands.flows import annotate_exporters
from clickhouse_tool.cli.commands.gaps import annotate_gaps
from clickhouse_tool.cli.commands.sources import (
    annotate_sources,
    build_rowset,
    closest_names,
    effective_lookback,
    is_gap,
    is_silent,
    seen_rows,
)
from clickhouse_tool.cli.main import app
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import RowSet, SqlStatement
from clickhouse_tool.query.intents import MetricSource

pytestmark = pytest.mark.unit

runner = CliRunner()
_T0 = datetime(2026, 11, 22, 10, 0, 0)
_T1 = _T0 + timedelta(hours=1)
_LOGS_TABLE = "otel.otel_logs"
_GAUGE_TABLE = "otel.otel_metrics_gauge"
_FLOW_TABLE = "flowlogs.flow_log"


class _Scripted:
    """Answers each statement with the rows of the first script entry its SQL contains."""

    def __init__(self, script: list[tuple[str, list[tuple[object, ...]]]]) -> None:
        self.script = script
        self.statements: list[SqlStatement] = []
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.statements.append(statement)
        for needle, rows in self.script:
            if needle in statement.sql:
                return build_rowset(("c",), rows)
        return build_rowset(("c",), [])

    def stream(self, statement: SqlStatement) -> Iterator[tuple[object, ...]]:
        yield from self.execute(statement).rows

    def close(self) -> None:
        self.closed = True


def _columns(*names: str) -> list[tuple[object, ...]]:
    return [(name,) for name in names]


@pytest.fixture
def scripted(monkeypatch: pytest.MonkeyPatch) -> list[_Scripted]:
    """Stub the connection; tests set ``script`` on the one client the command opens."""
    clients: list[_Scripted] = []
    holder: dict[str, list[tuple[str, list[tuple[object, ...]]]]] = {"script": []}

    def open_client(_profile: object) -> _Scripted:
        client = _Scripted(holder["script"])
        clients.append(client)
        return client

    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: ResolvedProfile())
    monkeypatch.setattr(wiring, "open_client", open_client)
    monkeypatch.setattr(wiring, "resolve_logs_table", lambda _p: _LOGS_TABLE)
    monkeypatch.setattr(wiring, "resolve_flow_table", lambda _p: _FLOW_TABLE)
    monkeypatch.setattr(
        wiring,
        "resolve_metric_sources",
        lambda _p, _c, _k: (MetricSource("gauge", _GAUGE_TABLE),),
    )
    clients.append(_Scripted([]))
    clients[0].script = holder["script"]
    return clients


def _script(
    scripted: list[_Scripted], *entries: tuple[str, list[tuple[object, ...]]]
) -> list[tuple[str, list[tuple[object, ...]]]]:
    script = scripted[0].script
    script.extend(entries)
    return script


_NO_HISTORY: tuple[str, list[tuple[object, ...]]] = ("median_gap_s", [])
_PROBE = ("system.columns", _columns("HostName", "InsertedAt", "Timestamp"))


def test_is_gap_uses_three_intervals_with_a_one_minute_floor() -> None:
    assert is_gap(40, 10, 300) is False
    assert is_gap(61, 10, 300) is True
    assert is_gap(500, 300, 300) is False
    assert is_gap(901, 300, 300) is True


def test_is_gap_falls_back_to_the_stale_limit_without_an_interval() -> None:
    assert is_gap(299, None, 300) is False
    assert is_gap(301, None, 300) is True


def test_annotate_sources_adds_rate_age_and_flag() -> None:
    rows = build_rowset(
        ("kind", "source", "rows", "first_seen", "last_seen", "active_s", "age_s"),
        [
            ("logs", "a/b", 120, _T0, _T1, 61, 4),
            ("flows", "", 6, _T0, _T0, 1, 3600),
        ],
    )
    out = annotate_sources(rows, 3600, 300)
    assert [c.name for c in out.columns][-3:] == ["per_min", "age", "gap"]
    assert out.rows[0][5:] == (2.0, "4s", "")
    assert out.rows[1][1] == "-"
    assert out.rows[1][5:] == (0.1, "1h", "GAP")


def test_sources_command_prints_rows_with_a_gap_flag(scripted: list[_Scripted]) -> None:
    grouped: list[tuple[object, ...]] = [("logs", "app-hub/cron", 12, _T0, _T1, 12, 4000)]
    _script(scripted, _PROBE, _NO_HISTORY, ("GROUP BY kind, source", grouped))
    result = runner.invoke(app, ["sources", "-f", "json", "--no-header", "--since", "2h"])
    assert result.exit_code == 0, result.stderr
    [row] = json.loads(result.stdout)
    assert row["source"] == "app-hub/cron"
    assert row["gap"] == "GAP"
    assert row["age"] == "1h 6m"
    assert scripted[1].closed


def test_sources_command_rejects_unknown_kind(scripted: list[_Scripted]) -> None:
    result = runner.invoke(app, ["sources", "--kind", "nope"])
    assert isinstance(result.exception, ConfigError)
    assert "unknown --kind" in str(result.exception)


def test_sources_command_prints_the_header_with_the_arrival_label(
    scripted: list[_Scripted],
) -> None:
    _script(scripted, _PROBE)
    result = runner.invoke(app, ["sources", "--header", "--kind", "flows", "-t", "30m"])
    assert result.exit_code == 0, result.stderr
    assert "time=arrival (UTC)" in result.stderr
    assert "table=flowlogs.flow_log" in result.stderr
    assert "window=-30m..now" in result.stderr


def test_closest_names_compares_the_first_label_too() -> None:
    names = ["app-hub.r4.example", "host12", "app-hug", "zzzz", "app-hub.r4.example"]
    assert closest_names("APP-HUB", names, 2) == ["app-hub.r4.example", "app-hug"]


def test_seen_rows_lists_totals_services_versions_and_top_metrics() -> None:
    logs = [("cron", "0.3", 5, _T0, _T1), ("", "0.3", 2, _T0, _T0)]
    meta = [("", "0.1", 9, _T0, _T1)]
    metric_names = [(f"m{i}", 100 - i, _T0, _T1) for i in range(12)]
    flows = [("203.0.113.1", 40, _T0, _T1)]
    rows = seen_rows(("app-hub",), logs, meta, metric_names, flows)
    kinds = [(row[0], row[1], row[2]) for row in rows]
    assert kinds[0] == ("match", "host", "app-hub")
    assert ("logs", "host", "app-hub") in kinds
    assert ("logs", "service", "-") in kinds
    assert ("logs", "collector", "0.3") in kinds
    assert ("metrics", "distinct_metrics", "-") in kinds
    assert sum(1 for row in rows if row[1] == "metric") == 10
    host = next(row for row in rows if row[:2] == ("logs", "host"))
    assert host[3:6] == (7, _T0, _T1)
    assert ("flows", "exporter", "203.0.113.1") in kinds


def test_seen_command_reports_a_matched_host(scripted: list[_Scripted]) -> None:
    _script(
        scripted,
        _PROBE,
        ("AS ip", [("app-hub", '["203.0.113.8","203.0.113.7"]')]),
        ("AS version", [("cron", "0.3", 5, _T0, _T1)]),
        ("GROUP BY metric", [("system.cpu.time", 50, _T0, _T1)]),
        ("AS exporter", []),
        ("FROM flowlogs.flow_log", [("203.0.113.7", 3, _T0, _T1)]),
    )
    result = runner.invoke(app, ["seen", "app-hub", "-f", "json", "--no-header"])
    assert result.exit_code == 0, result.stderr
    rows = json.loads(result.stdout)
    assert {"stream": "match", "kind": "host", "name": "app-hub"}.items() <= rows[0].items()
    assert any(r["stream"] == "flows" and r["name"] == "203.0.113.7" for r in rows)
    flows_call = next(s for s in scripted[1].statements if "flow_log" in s.sql)
    assert flows_call.params["addresses"] == ["203.0.113.8", "203.0.113.7"]


def test_seen_command_without_a_match_lists_the_closest_names(
    scripted: list[_Scripted],
) -> None:
    _script(scripted, _PROBE, ("SELECT DISTINCT name", [("app-hug",), ("host12",)]))
    result = runner.invoke(app, ["seen", "app-hub", "--no-header", "-t", "6h"])
    assert result.exit_code == 0, result.stderr
    assert "no data for 'app-hub' in the last 6h" in result.stdout
    assert "Windows hosts report under the OS hostname" in result.stdout
    assert "app-hug" in result.stdout


def test_seen_command_without_a_match_keeps_json_clean(scripted: list[_Scripted]) -> None:
    _script(scripted, _PROBE, ("SELECT DISTINCT name", [("app-hug",)]))
    result = runner.invoke(app, ["seen", "app-hub", "-f", "json", "--no-header"])
    assert json.loads(result.stdout) == [{"closest": "app-hug"}]
    assert "no data for 'app-hub'" in result.stderr


def test_seen_command_needs_a_logs_table(scripted: list[_Scripted]) -> None:
    result = runner.invoke(app, ["seen", "app-hub", "--no-header"])
    assert isinstance(result.exception, ConfigError)
    assert "no logs table" in str(result.exception)
    assert scripted[1].closed


def test_annotate_gaps_replaces_seconds_with_text() -> None:
    rows = build_rowset(
        ("host", "service", "metric", "gap_start", "gap_end", "flag", "secs"),
        [("app-hub", "", "m", _T0, _T1, "ongoing", 6360)],
    )
    out = annotate_gaps(rows)
    assert [c.name for c in out.columns] == [
        "host",
        "service",
        "metric",
        "start",
        "end",
        "duration",
        "flag",
    ]
    assert out.rows[0][5:] == ("1h 46m", "ongoing")


def test_gaps_command_runs_for_a_metric(scripted: list[_Scripted]) -> None:
    gap = ("app-hub", "", "m", _T0, _T1, "", 3600)
    _script(scripted, ("lagInFrame", [gap]))
    result = runner.invoke(
        app,
        ["gaps", "--metric", "m", "--host", "app-hub", "--min", "5m", "-f", "json", "--no-header"],
    )
    assert result.exit_code == 0, result.stderr
    assert json.loads(result.stdout)[0]["duration"] == "1h"
    params = scripted[1].statements[0].params
    assert (params["host"], params["min_s"]) == ("app-hub", 300)


def test_gaps_command_for_logs(scripted: list[_Scripted]) -> None:
    _script(scripted, _PROBE)
    result = runner.invoke(app, ["gaps", "--kind", "logs", "--host", "app-hub", "--header"])
    assert result.exit_code == 0, result.stderr
    assert "table=otel.otel_logs  time=Timestamp (UTC)  window=-24h..now" in result.stderr
    assert "'logs' AS metric" in scripted[1].statements[-1].sql


def test_gaps_command_needs_a_metric_unless_logs(scripted: list[_Scripted]) -> None:
    result = runner.invoke(app, ["gaps"])
    assert isinstance(result.exception, ConfigError)
    assert "--metric is required" in str(result.exception)
    result = runner.invoke(app, ["gaps", "--metric", "m", "--kind", "nope"])
    assert isinstance(result.exception, ConfigError)


def test_annotate_exporters_flags_silence_and_lag() -> None:
    rows = build_rowset(
        ("exporter", "rows", "last_arrival", "last_start", "age_s", "lag_p50", "lag_min"),
        [
            ("192.0.2.1", 600, _T0, _T0, 3, 20.0, 2),
            ("192.0.2.2", 60, _T0, _T0, 900, 20.0, -2),
            ("gcp", 60, _T0, _T0, 10, 5462.5, 1447),
            ("203.0.113.99", 0, _T0, _T0, 10, 20.0, 1),
        ],
    )
    out = annotate_exporters(rows, 3600, 300)
    assert [row[-1] for row in out.rows] == ["", "silent", "lag", ""]
    assert out.rows[0][:4] == ("192.0.2.1", "🌐 firewall", 600, 10.0)
    assert out.rows[1][1] == "🔗2 switch"
    assert out.rows[2][1] == "-"
    assert out.rows[1][7:9] == ("20s", "-2s")


def test_flows_exporters_runs_and_plain_flows_still_works(scripted: list[_Scripted]) -> None:
    row = ("192.0.2.1", 600, _T0, _T0, 3, 20.0, 2)
    _script(scripted, _NO_HISTORY, ("quantile", [row]))
    result = runner.invoke(
        app, ["flows", "exporters", "-t", "2h", "--stale", "10m", "-f", "json", "--header"]
    )
    assert result.exit_code == 0, result.stderr
    assert "time=loaded_at (UTC)  window=-2h..now" in result.stderr
    [out] = json.loads(result.stdout)
    assert out["vantage"] == "🌐 firewall"
    assert out["per_min"] == 5.0
    assert scripted[1].statements[-1].params["fw_count"] == 2
    help_text = runner.invoke(app, ["flows", "--help"]).stdout
    assert "exporters" in help_text
    assert "--follow" in help_text


def test_ndjson_keeps_field_names_for_sources_exporters_and_gaps(
    scripted: list[_Scripted],
) -> None:
    grouped: list[tuple[object, ...]] = [("logs", "app-hub/cron", 12, _T0, _T1, 12, 4)]
    exporter = ("192.0.2.1", 600, _T0, _T0, 3, 20.0, 2)
    gap = ("app-hub", "", "m", _T0, _T1, "", 3600)
    _script(
        scripted,
        _NO_HISTORY,
        _PROBE,
        ("GROUP BY kind, source", grouped),
        ("quantile", [exporter]),
        ("lagInFrame", [gap]),
    )
    sources_out = runner.invoke(app, ["sources", "-f", "ndjson", "--no-header"])
    assert json.loads(sources_out.stdout)["source"] == "app-hub/cron"
    exporters_out = runner.invoke(app, ["flows", "exporters", "-f", "ndjson", "--no-header"])
    assert json.loads(exporters_out.stdout)["exporter"] == "192.0.2.1"
    gaps_out = runner.invoke(app, ["gaps", "--metric", "m", "-f", "ndjson", "--no-header"])
    assert json.loads(gaps_out.stdout)["duration"] == "1h"


def test_is_silent_waits_for_three_median_gaps_or_the_stale_limit() -> None:
    assert is_silent(2100, 3600, 300) is False
    assert is_silent(10801, 3600, 300) is True
    assert is_silent(301, 10, 300) is True
    assert is_silent(299, None, 300) is False
    assert is_silent(301, float("nan"), 300) is True


def test_effective_lookback_is_the_longer_span_and_zero_turns_it_off() -> None:
    assert effective_lookback("7d", "1h") == "7d"
    assert effective_lookback("30m", "1h") == "1h"
    assert effective_lookback("0d", "1h") is None


def test_exporters_with_hourly_batches_are_not_silent_after_minutes() -> None:
    rows = build_rowset(
        ("exporter", "rows", "last_arrival", "last_start", "age_s", "lag_p50", "lag_min"),
        [("gcp", 60, _T0, _T0, 2100, 20.0, 5), ("aws", 60, _T0, _T0, 2100, 20.0, 5)],
    )
    history = [("flows", "gcp", _T0, 2100, 3600.0), ("flows", "aws", _T0, 2100, 20.0)]
    out = annotate_exporters(rows, 3600, 300, history)
    assert [(row[0], row[-1]) for row in out.rows] == [("gcp", ""), ("aws", "silent")]


def test_exporter_silent_for_the_whole_window_is_listed_with_zero_rows() -> None:
    rows = build_rowset(
        ("exporter", "rows", "last_arrival", "last_start", "age_s", "lag_p50", "lag_min"),
        [("192.0.2.1", 600, _T0, _T0, 3, 20.0, 2)],
    )
    history = [
        ("flows", "192.0.2.2", _T0, 90000, 20.0),
        ("flows", "weekly", _T0, 90000, 604800.0),
        ("flows", "192.0.2.1", _T1, 3, 20.0),
    ]
    out = annotate_exporters(rows, 3600, 300, history)
    assert [row[0] for row in out.rows] == ["192.0.2.1", "192.0.2.2"]
    silent = out.rows[1]
    assert silent[2:7] == (0, 0.0, _T0, None, "1d 1h")
    assert silent[-1] == "silent"


def test_sources_use_the_exporter_cadence_and_list_silent_sources() -> None:
    rows = build_rowset(
        ("kind", "source", "rows", "first_seen", "last_seen", "active_s", "age_s"),
        [
            ("flows", "gcp", 60, _T0, _T1, 2, 2100),
            ("logs", "a/b", 120, _T0, _T1, 61, 4),
        ],
    )
    history = [
        ("flows", "gcp", _T1, 2100, 3600.0),
        ("logs", "gone/svc", _T0, 90000, None),
        ("logs", "a/b", _T1, 4, None),
    ]
    out = annotate_sources(rows, 3600, 300, history, sort="age", limit=10)
    flags = {row[1]: row[-1] for row in out.rows}
    assert flags == {"gcp": "", "a/b": "", "gone/svc": "GAP"}
    assert out.rows[0][1] == "gone/svc"
    assert out.rows[0][2:6] == (0, None, _T0, 0.0)
    assert len(annotate_sources(rows, 3600, 300, history, sort="name", limit=1).rows) == 1
    by_rows = annotate_sources(rows, 3600, 300, history, sort="rows")
    assert by_rows.rows[0][1] == "a/b"


def test_exporters_command_lists_a_silent_exporter_from_the_lookback(
    scripted: list[_Scripted],
) -> None:
    row = ("192.0.2.1", 600, _T0, _T0, 3, 20.0, 2)
    history: tuple[str, list[tuple[object, ...]]] = (
        "median_gap_s",
        [("flows", "192.0.2.0", _T0, 90000, 15.0)],
    )
    _script(scripted, history, ("quantile", [row]))
    result = runner.invoke(
        app, ["flows", "exporters", "--lookback", "3d", "-f", "json", "--no-header"]
    )
    assert result.exit_code == 0, result.stderr
    out = json.loads(result.stdout)
    assert [(r["exporter"], r["rows"], r["gap"]) for r in out] == [
        ("192.0.2.0", 0, "silent"),
        ("192.0.2.1", 600, ""),
    ]
    assert scripted[1].statements[0].params["fw_count"] == 3


def test_exporters_command_skips_the_history_query_at_zero_lookback(
    scripted: list[_Scripted],
) -> None:
    result = runner.invoke(app, ["flows", "exporters", "--lookback", "0d", "--no-header"])
    assert result.exit_code == 0, result.stderr
    assert len(scripted[1].statements) == 1


def test_sources_command_reads_history_and_lists_silent_sources(
    scripted: list[_Scripted],
) -> None:
    history: tuple[str, list[tuple[object, ...]]] = (
        "median_gap_s",
        [("logs", "gone/svc", _T0, 90000, None)],
    )
    _script(scripted, _PROBE, history)
    result = runner.invoke(
        app, ["sources", "--kind", "logs", "--lookback", "7d", "-f", "json", "--no-header"]
    )
    assert result.exit_code == 0, result.stderr
    [row] = json.loads(result.stdout)
    assert (row["source"], row["rows"], row["gap"]) == ("gone/svc", 0, "GAP")
