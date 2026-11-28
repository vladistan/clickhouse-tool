"""Tests for the `metrics` verb group: names, status, values, histogram."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.main import app
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters.metricline import MetricLineFormatter
from clickhouse_tool.query.intents import MetricSource

pytestmark = pytest.mark.unit

runner = CliRunner()


@pytest.fixture(autouse=True)
def _no_real_connection(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    import clickhouse_tool.cli.commands.facets as facets_module
    import clickhouse_tool.cli.commands.metrics as metrics_module

    captured: dict[str, object] = {}

    def _fake_load_profile(_profile: str | None, **_kwargs: object) -> ResolvedProfile:
        return ResolvedProfile()

    def _fake_open_client(_profile: ResolvedProfile, **_kwargs: object) -> object:
        return object()

    def _fake_run_statement(
        _client: object, statement: SqlStatement, formatter: object, **kwargs: object
    ) -> None:
        captured["statement"] = statement
        captured["formatter"] = formatter

    def _fake_sources(
        _profile: ResolvedProfile, _client: object, kind: str
    ) -> tuple[MetricSource, ...]:
        captured["kind"] = kind
        kinds = ("gauge", "sum") if kind == "all" else (kind,)
        return tuple(MetricSource(k, f"otel.otel_metrics_{k}") for k in kinds)

    monkeypatch.setattr(wiring, "load_profile", _fake_load_profile)
    monkeypatch.setattr(wiring, "open_client", _fake_open_client)
    monkeypatch.setattr(wiring, "resolve_metric_sources", _fake_sources)
    monkeypatch.setattr(facets_module, "run_statement", _fake_run_statement)
    monkeypatch.setattr(metrics_module, "run_statement", _fake_run_statement)
    return captured


def test_names_lists_metric_names(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "names"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "GROUP BY metric, unit, kind" in statement.sql


def test_bare_metrics_defaults_to_names(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "GROUP BY metric, unit, kind" in statement.sql


def test_status_reports_summary_stats_for_a_name(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "status", "k8s.node.memory"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "stddevPop(value)" in statement.sql
    assert "k8s.node.memory" in statement.params.values()


def test_status_split_by_parses_a_comma_separated_list(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app, ["metrics", "status", "k8s.node.memory", "--split-by", "host,service"]
    )
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "GROUP BY metric, host, service" in statement.sql


def test_values_returns_raw_datapoints(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "values", "k8s.node.memory.usage"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "ORDER BY ts ASC" in statement.sql


def test_values_follow_rejects_explicit_limit(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(
        app, ["metrics", "values", "k8s.node.memory.usage", "--follow", "-n", "10"]
    )
    assert result.exit_code != 0


def test_values_follow_seeds_from_the_latest_matching_datapoint(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    import clickhouse_tool.cli.commands.metrics as metrics_module

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            assert "ORDER BY m DESC LIMIT 1" in statement.sql
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00.123456789",),), row_count=1)

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())

    seeds: dict[str, object] = {}

    def _fake_run_metric_follow(
        _client: object, *, since: str, sources: tuple[MetricSource, ...], **_kwargs: object
    ) -> None:
        seeds["since"] = since
        seeds["tables"] = [source.table for source in sources]

    monkeypatch.setattr(metrics_module, "run_metric_follow", _fake_run_metric_follow)

    result = runner.invoke(app, ["metrics", "values", "k8s.node.memory.usage", "--follow"])

    assert result.exit_code == 0, result.stdout
    assert seeds["since"] == "2026-01-01 00:00:00.123456789"
    assert seeds["tables"] == ["otel.otel_metrics_gauge", "otel.otel_metrics_sum"]


def test_histogram_defaults_bucket_size_to_the_time_window(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["metrics", "histogram", "k8s.node.memory.usage", "-t", "1h"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "INTERVAL %(bucket_n)s MINUTE" in statement.sql
    assert statement.params["bucket_n"] == 5


def test_values_table_output_uses_second_precision_for_a_short_window(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app, ["metrics", "values", "system.cpu.utilization", "-t", "15m", "-f", "table"]
    )
    assert result.exit_code == 0, result.stdout
    formatter = _no_real_connection["formatter"]
    assert isinstance(formatter, MetricLineFormatter)
    assert formatter._ts_precision == "s"


def test_values_table_output_drops_to_minute_precision_for_a_long_window(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app, ["metrics", "values", "system.cpu.utilization", "-t", "24h", "-f", "table"]
    )
    assert result.exit_code == 0, result.stdout
    formatter = _no_real_connection["formatter"]
    assert isinstance(formatter, MetricLineFormatter)
    assert formatter._ts_precision == "m"


def test_values_explicit_ts_decimals_forces_second_precision_even_for_a_long_window(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app,
        [
            "metrics",
            "values",
            "system.cpu.utilization",
            "-t",
            "24h",
            "-f",
            "table",
            "--ts-decimals",
            "3",
        ],
    )
    assert result.exit_code == 0, result.stdout
    formatter = _no_real_connection["formatter"]
    assert isinstance(formatter, MetricLineFormatter)
    assert formatter._ts_precision == "s"
    assert formatter._ts_decimals == 3


def test_histogram_honours_an_explicit_bucket_override(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app, ["metrics", "histogram", "k8s.node.memory.usage", "-t", "1h", "--bucket", "1m"]
    )
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["bucket_n"] == 1


def test_histogram_split_by_parses_a_comma_separated_list(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app,
        ["metrics", "histogram", "k8s.node.memory.usage", "-t", "1h", "--split-by", "host,service"],
    )
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "GROUP BY metric, host, service, bucket" in statement.sql


def test_histogram_without_split_by_groups_on_metric_and_bucket_only(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["metrics", "histogram", "k8s.node.memory.usage", "-t", "1h"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "GROUP BY metric, bucket" in statement.sql


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["names"], "all"),
        (["values", "m"], "all"),
        (["status", "m"], "gauge"),
        (["histogram", "m"], "gauge"),
    ],
)
def test_default_kind_per_subcommand(
    _no_real_connection: dict[str, object], args: list[str], expected: str
) -> None:
    runner.invoke(app, ["metrics", *args])
    assert _no_real_connection["kind"] == expected


def test_kind_option_selects_the_sum_table(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "values", "system.cpu.time", "--kind", "sum"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "otel_metrics_sum" in statement.sql
    assert "otel_metrics_gauge" not in statement.sql


def test_values_no_attrs_drops_the_attributes_column(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["metrics", "values", "m", "-f", "table", "--no-attrs"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "Attributes AS attrs" not in statement.sql


def test_values_attrs_is_off_when_piped_and_on_when_asked(
    _no_real_connection: dict[str, object],
) -> None:
    runner.invoke(app, ["metrics", "values", "m", "-f", "table"])
    piped = _no_real_connection["statement"]
    runner.invoke(app, ["metrics", "values", "m", "-f", "table", "--attrs"])
    asked = _no_real_connection["statement"]
    assert isinstance(piped, SqlStatement)
    assert isinstance(asked, SqlStatement)
    assert "Attributes AS attrs" not in piped.sql
    assert "Attributes AS attrs" in asked.sql


def test_values_json_always_carries_attributes(_no_real_connection: dict[str, object]) -> None:
    runner.invoke(app, ["metrics", "values", "m", "-f", "json", "--no-attrs"])
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "Attributes AS attrs" in statement.sql


def test_latest_defaults_to_a_15m_window_and_200_series(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["metrics", "latest"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "LIMIT 1 BY sid" in statement.sql
    assert statement.params["limit"] == 200
    assert statement.params["tr_count"] == 15
    assert statement.params["name"] == ""
    assert _no_real_connection["kind"] == "all"


def test_latest_passes_name_filters_and_kind(_no_real_connection: dict[str, object]) -> None:
    args = ["metrics", "latest", "a.b", "-t", "5m", "-n", "7", "--kind", "sum", "-h", "h1"]
    result = runner.invoke(app, [*args, "--service", "s1"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["name"] == "a.b"
    assert statement.params["limit"] == 7
    assert statement.params["host"] == "h1"
    assert statement.params["service"] == "s1"
    assert _no_real_connection["kind"] == "sum"


def test_values_follow_rejects_rate(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "values", "m", "--follow", "--rate"])
    assert result.exit_code != 0
    assert "--follow does not support --rate" in result.output


class _CoverageClient:
    def __init__(self, rated: int, skipped: int) -> None:
        self._counts = (rated, skipped)
        self.closed = False

    def execute(self, _statement: SqlStatement) -> RowSet:
        return RowSet(columns=(), rows=(self._counts,), row_count=1)

    def close(self) -> None:
        self.closed = True


def _use_client(monkeypatch: pytest.MonkeyPatch, client: _CoverageClient) -> None:

    monkeypatch.setattr(wiring, "open_client", lambda _profile, **_k: client)


def test_values_rate_swaps_in_the_rate_query_and_notes_skipped_series(
    _no_real_connection: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _use_client(monkeypatch, _CoverageClient(rated=2, skipped=3))
    result = runner.invoke(app, ["metrics", "values", "m", "--rate", "-t", "3m"])
    assert result.exit_code == 0, result.output
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "lagInFrame" in statement.sql
    assert "skipped 3 series" in result.output


def test_latest_rate_fails_when_no_series_has_a_rate(
    _no_real_connection: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _CoverageClient(rated=0, skipped=4)
    _use_client(monkeypatch, client)
    result = runner.invoke(app, ["metrics", "latest", "m", "--rate"])
    assert result.exit_code != 0
    assert "no monotonic sum series" in str(result.exception)
    assert "statement" not in _no_real_connection
    assert client.closed


def test_latest_rate_table_output_heads_the_column_rate(
    _no_real_connection: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _use_client(monkeypatch, _CoverageClient(rated=1, skipped=0))
    result = runner.invoke(app, ["metrics", "latest", "m", "--rate", "-f", "table"])
    assert result.exit_code == 0, result.output
    formatter = _no_real_connection["formatter"]
    assert isinstance(formatter, MetricLineFormatter)
    empty = RowSet(columns=(ColumnMeta("ts", ""),), rows=(), row_count=0)
    assert "rate" in next(iter(formatter.format(empty)))


def test_values_requires_a_name_unless_following(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "values"])
    assert result.exit_code != 0
    assert "NAME is required unless --follow" in result.output


def test_values_max_per_poll_needs_follow_without_a_name(
    _no_real_connection: dict[str, object],
) -> None:
    named = runner.invoke(app, ["metrics", "values", "m", "--follow", "--max-per-poll", "5"])
    assert named.exit_code != 0
    assert "--max-per-poll applies only to --follow without NAME" in named.output
    plain = runner.invoke(app, ["metrics", "values", "m", "--max-per-poll", "5"])
    assert plain.exit_code != 0


def _capture_follow(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    import clickhouse_tool.cli.commands.metrics as metrics_module

    class _FakeClient:
        def execute(self, _statement: SqlStatement) -> RowSet:
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00",),), row_count=1)

    seen: dict[str, object] = {}

    def _fake(_client: object, **kwargs: object) -> None:
        seen.update(kwargs)

    monkeypatch.setattr("clickhouse_tool.cli.wiring.open_client", lambda _p, **_k: _FakeClient())
    monkeypatch.setattr(metrics_module, "run_metric_follow", _fake)
    monkeypatch.setattr(metrics_module, "run_latest_follow", _fake)
    return seen


def test_values_follow_without_a_name_caps_each_poll(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    seen = _capture_follow(monkeypatch)
    assert runner.invoke(app, ["metrics", "values", "--follow"]).exit_code == 0
    assert seen.pop("max_per_poll") == 200
    assert (
        runner.invoke(app, ["metrics", "values", "--follow", "--max-per-poll", "20"]).exit_code == 0
    )
    assert seen.pop("max_per_poll") == 20


def test_values_follow_with_a_name_is_uncapped(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    seen = _capture_follow(monkeypatch)
    assert runner.invoke(app, ["metrics", "values", "m", "--follow"]).exit_code == 0
    assert seen["max_per_poll"] is None


def test_latest_follow_defaults_to_a_ten_second_interval(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    seen = _capture_follow(monkeypatch)
    assert runner.invoke(app, ["metrics", "latest", "m", "--follow"]).exit_code == 0
    assert seen.pop("interval") == 10.0
    assert seen["window"] == "15m"
    seen.clear()
    assert runner.invoke(app, ["metrics", "latest", "--follow", "--interval", "5"]).exit_code == 0
    assert seen.pop("interval") == 5.0


def test_latest_interval_needs_follow_and_must_be_positive(
    _no_real_connection: dict[str, object],
) -> None:
    assert runner.invoke(app, ["metrics", "latest", "--interval", "5"]).exit_code != 0
    assert runner.invoke(app, ["metrics", "latest", "--follow", "--interval", "0"]).exit_code != 0


def test_series_by_attribute_builds_the_series_statement(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app, ["metrics", "series", "zfs.dataset.used", "--by", "dataset", "--per-host", "-n", "7"]
    )
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "GROUP BY host, value" in statement.sql
    assert (statement.params["by"], statement.params["limit"]) == ("dataset", 7)
    assert statement.params["tr_count"] == 1


def test_series_keys_and_like(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(
        app, ["metrics", "series", "--like", "system.%", "--keys", "--kind", "gauge", "-t", "2h"]
    )
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "ARRAY JOIN" in statement.sql
    assert statement.params["like"] == "system.%"
    assert _no_real_connection["kind"] == "gauge"


def test_series_needs_by_or_keys(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "series", "m"])
    assert result.exit_code != 0


def test_rate_with_per_builds_a_ratio_over_the_sum_table(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(
        app,
        ["metrics", "rate", "a", "--per", "b", "--by", "device", "--host", "h1", "--since", "5m"],
    )
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "AS ratio" in statement.sql
    assert _no_real_connection["kind"] == "sum"
    assert (statement.params["m0"], statement.params["m1"]) == ("a", "b")
    assert statement.params["rw_count"] == 5


def test_rate_alone_reports_delta_seconds_and_rate(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["metrics", "rate", "a"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "AS rate" in statement.sql
    assert statement.params["rw_count"] == 15
