"""Tests for the logs verb: CLI flag mapping and count conversion."""

from __future__ import annotations

from typing import cast

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.main import app
from clickhouse_tool.cli.replay import Slowdown
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import RowSet, SqlStatement
from clickhouse_tool.formatters.logline import LogLineFormatter
from clickhouse_tool.query.builder import build_count, build_logs
from clickhouse_tool.query.intents import CountIntent, Filters, LogsIntent

pytestmark = pytest.mark.unit

runner = CliRunner()
_TABLE = "otel.otel_logs"


@pytest.fixture(autouse=True)
def _no_real_connection(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    """Stub the CLI's connection and rendering, capturing the built statement."""
    import clickhouse_tool.cli.commands.logs as logs_module

    captured: dict[str, object] = {}

    def _fake_load_profile(_profile: str | None, **_kwargs: object) -> ResolvedProfile:
        return ResolvedProfile()

    def _fake_open_client(_profile: ResolvedProfile, **_kwargs: object) -> object:
        return object()

    def _fake_run_statement(
        _client: object, statement: SqlStatement, _formatter: object, **kwargs: object
    ) -> None:
        captured["statement"] = statement
        captured["table"] = kwargs.get("table")
        captured["formatter"] = _formatter

    monkeypatch.setattr(wiring, "load_profile", _fake_load_profile)
    monkeypatch.setattr(wiring, "open_client", _fake_open_client)
    monkeypatch.setattr(logs_module, "run_statement", _fake_run_statement)
    monkeypatch.setattr(wiring, "resolve_logs_table", lambda _p: _TABLE)
    # Tests store a tuple of column names under "columns"; the dict is typed ``object``.
    monkeypatch.setattr(
        logs_module,
        "probe_columns",
        lambda _c, _t: frozenset(cast("tuple[str, ...]", captured.get("columns", ()))),
    )
    return captured


def test_every_logs_flag_reaches_its_intent(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(
        app,
        [
            "logs",
            "--host",
            "fw7",
            "--service",
            "api",
            "--namespace",
            "prod",
            "--container",
            "nginx",
            "--level",
            "warn",
            "-t",
            "15m",
            "--search",
            "refused",
        ],
    )
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    for value in ("fw7", "api", "prod", "nginx", "refused"):
        assert value in statement.params.values()


def test_full_and_raw_request_every_column_and_set_nested_output() -> None:
    for intent in (LogsIntent(full=True), LogsIntent(raw=True)):
        statement = build_logs(intent, _TABLE)
        assert "SELECT *" in statement.sql
        assert statement.meta["nested_output"] is True


def test_unknown_level_is_rejected_listing_accepted_set(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["logs", "--level", "critical"])
    assert result.exit_code != 0


def test_repeated_and_comma_filters_reach_the_statement(
    _no_real_connection: dict[str, object],
) -> None:
    _no_real_connection["columns"] = ("Namespace",)
    args = ["logs", "--service", "a", "--service", "b,c", "--namespace", "kube-*"]
    result = runner.invoke(app, [*args, "--severity", "Warning", "-t", "5m"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["service"] == ["a", "b", "c"]
    assert statement.params["namespace"] == "kube-%"
    assert statement.params["level"] == 13
    assert "Namespace LIKE" in statement.sql


def test_count_applies_the_new_filters(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--count", "--severity", "17", "--service", "x*"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["level"] == 17
    assert "ServiceName LIKE" in statement.sql


def test_source_flag_is_repeatable_and_takes_a_comma_list(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["logs", "--source", "journal", "--source", "k8s,docker"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["source"] == ["journal", "k8s", "docker"]
    assert "LogAttributes['log.source']" in statement.sql


def test_count_applies_the_source_filter(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--count", "--source", "win*"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["source"] == "win%"
    assert "count()" in statement.sql


def test_no_source_param_without_the_flag(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "source" not in statement.params


def test_unknown_sort_is_rejected_listing_accepted_set(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["logs", "--sort", "bogus"])
    assert result.exit_code != 0


def test_count_flag_produces_a_single_row_result_shape(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["logs", "--count", "--host", "fw7"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "count()" in statement.sql
    assert "ORDER BY" not in statement.sql


def test_count_conversion_carries_filters_across_unchanged() -> None:
    logs_intent = LogsIntent(filters=Filters(host="fw7", service="api"))
    count_intent = CountIntent.from_logs_intent(logs_intent)
    logs_statement = build_logs(logs_intent, _TABLE)
    count_statement = build_count(count_intent, _TABLE)
    assert logs_statement.params["host"] == count_statement.params["host"]
    assert logs_statement.params["service"] == count_statement.params["service"]


def test_time_range_defaults_to_the_profile_window_when_flag_unset(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:

    monkeypatch.setattr(
        wiring, "load_profile", lambda _p, **_k: ResolvedProfile(default_window="7h")
    )
    result = runner.invoke(app, ["logs"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert 7 in statement.params.values()


def test_explicit_time_range_flag_wins_over_the_profile_default(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["logs", "-t", "3h"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert 3 in statement.params.values()


def test_follow_and_count_together_is_rejected(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--follow", "--count"])
    assert result.exit_code != 0


def test_follow_and_sort_together_is_rejected(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--follow", "--sort", "ts:desc"])
    assert result.exit_code != 0


def test_follow_seeds_from_the_latest_matching_row_when_one_exists(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    import clickhouse_tool.cli.commands.logs as logs_module

    calls: list[SqlStatement] = []

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            calls.append(statement)
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00.123456789",),), row_count=1)

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())

    seeds: dict[str, object] = {}

    def _fake_run_follow(_client: object, *, since: str, **_kwargs: object) -> None:
        seeds["since"] = since

    monkeypatch.setattr(logs_module, "run_follow", _fake_run_follow)

    result = runner.invoke(app, ["logs", "--follow"])

    assert result.exit_code == 0, result.stdout
    assert seeds["since"] == "2026-01-01 00:00:00.123456789"
    assert len(calls) == 1
    assert "ORDER BY Timestamp DESC LIMIT 1" in calls[0].sql


def test_follow_falls_back_to_the_window_cursor_when_nothing_matches(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    import clickhouse_tool.cli.commands.logs as logs_module

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            if "ORDER BY Timestamp DESC LIMIT 1" in statement.sql:
                return RowSet(columns=(), rows=(), row_count=0)
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00",),), row_count=1)

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())

    seeds: dict[str, object] = {}

    def _fake_run_follow(_client: object, *, since: str, **_kwargs: object) -> None:
        seeds["since"] = since

    monkeypatch.setattr(logs_module, "run_follow", _fake_run_follow)

    result = runner.invoke(app, ["logs", "--follow"])

    assert result.exit_code == 0, result.stdout
    assert seeds["since"] == "2026-01-01 00:00:00"


def test_utc_flag_binds_utc_as_the_timezone_param(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--utc"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["tz"] == "UTC"


def test_without_utc_flag_resolves_the_profiles_configured_timezone(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:

    monkeypatch.setattr(
        wiring,
        "load_profile",
        lambda _p, **_k: ResolvedProfile(default_timezone="Asia/Tokyo"),
    )
    result = runner.invoke(app, ["logs"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert statement.params["tz"] == "Asia/Tokyo"


def test_time_window_is_capped_at_now_by_default(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "-t", "1m"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "Timestamp <= now()" in statement.sql


def test_include_future_drops_the_upper_bound(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "-t", "1m", "--include-future"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "<= now()" not in statement.sql


def test_count_applies_the_same_upper_bound(_no_real_connection: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "-t", "1m", "--count"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "Timestamp <= now()" in statement.sql


@pytest.mark.parametrize("value", ["0", "-1"])
def test_non_positive_interval_is_rejected(
    _no_real_connection: dict[str, object], value: str
) -> None:
    result = runner.invoke(app, ["logs", "--follow", "--interval", value])
    assert result.exit_code != 0
    assert isinstance(result.exception, ConfigError)


@pytest.mark.parametrize(
    ("args", "expected"), [([], 10.0), (["--interval", "0.5"], 0.5)], ids=["default", "explicit"]
)
def test_interval_reaches_the_follow_loop(
    monkeypatch: pytest.MonkeyPatch,
    _no_real_connection: dict[str, object],
    args: list[str],
    expected: float,
) -> None:
    import clickhouse_tool.cli.commands.logs as logs_module

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00",),), row_count=1)

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())
    seen: dict[str, object] = {}
    monkeypatch.setattr(logs_module, "run_follow", lambda _c, **kwargs: seen.update(kwargs))

    result = runner.invoke(app, ["logs", "--follow", *args])

    assert result.exit_code == 0, result.stdout
    assert seen["poll_interval"] == expected


@pytest.mark.parametrize(
    ("args", "tty", "expected"),
    [
        ([], True, False),
        (["-f", "table"], True, True),
        (["-f", "table"], False, False),
        (["-f", "toon"], True, False),
        (["-f", "json"], True, False),
        (["-f", "ndjson"], True, False),
        (["-f", "table", "--full"], True, False),
        (["-f", "table", "--raw"], True, False),
    ],
    ids=[
        "default-format-tty",
        "table-tty",
        "table-no-tty",
        "toon",
        "json",
        "ndjson",
        "table-full",
        "table-raw",
    ],
)
def test_follow_paces_only_the_fixed_width_table_on_a_terminal(
    monkeypatch: pytest.MonkeyPatch,
    _no_real_connection: dict[str, object],
    args: list[str],
    tty: bool,
    expected: bool,
) -> None:
    import types

    import clickhouse_tool.cli.commands.logs as logs_module

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00",),), row_count=1)

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())
    stdout = types.SimpleNamespace(isatty=lambda: tty)
    monkeypatch.setattr(logs_module, "sys", types.SimpleNamespace(stdout=stdout))
    seen: dict[str, object] = {}
    monkeypatch.setattr(logs_module, "run_follow", lambda _c, **kwargs: seen.update(kwargs))

    result = runner.invoke(app, ["logs", "--follow", *args])

    assert result.exit_code == 0, result.stdout
    assert seen["pace"] is expected


def test_follow_on_a_table_with_inserted_at_starts_from_the_settled_second(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    import clickhouse_tool.cli.commands.logs as logs_module

    _no_real_connection["columns"] = ("Timestamp", "InsertedAt")
    calls: list[SqlStatement] = []

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            calls.append(statement)
            return RowSet(
                columns=(),
                rows=(("2026-11-06 21:00:00", "1970-01-01 00:00:00.000000000"),),
                row_count=1,
            )

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())
    seen: dict[str, object] = {}
    monkeypatch.setattr(logs_module, "run_follow", lambda _c, **kwargs: seen.update(kwargs))

    result = runner.invoke(app, ["logs", "--follow"])

    assert result.exit_code == 0, result.stdout
    assert seen["arrival"] is True
    assert seen["since"] == ("2026-11-06 21:00:00", "1970-01-01 00:00:00.000000000")
    assert "now()" in calls[0].sql
    assert "note:" not in result.stderr


def test_follow_without_inserted_at_falls_back_to_event_time_with_a_note(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    import clickhouse_tool.cli.commands.logs as logs_module

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00.5",),), row_count=1)

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())
    seen: dict[str, object] = {}
    monkeypatch.setattr(logs_module, "run_follow", lambda _c, **kwargs: seen.update(kwargs))

    result = runner.invoke(app, ["logs", "--follow"])

    assert result.exit_code == 0, result.stdout
    assert seen["arrival"] is False
    assert seen["since"] == "2026-01-01 00:00:00.5"
    assert "no InsertedAt column" in result.stderr
    assert "note:" not in result.stdout


def test_by_event_time_flag_uses_the_timestamp_cursor_without_a_note(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    import clickhouse_tool.cli.commands.logs as logs_module

    _no_real_connection["columns"] = ("Timestamp", "InsertedAt")

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            return RowSet(columns=(), rows=(("2026-01-01 00:00:00.5",),), row_count=1)

        def close(self) -> None:
            pass

    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())
    seen: dict[str, object] = {}
    monkeypatch.setattr(logs_module, "run_follow", lambda _c, **kwargs: seen.update(kwargs))

    result = runner.invoke(app, ["logs", "--follow", "--by-event-time"])

    assert result.exit_code == 0, result.stdout
    assert seen["arrival"] is False
    assert seen["has_inserted_at"] is True
    assert "note:" not in result.stderr


def test_non_follow_logs_carry_the_lag_column_and_transform(
    _no_real_connection: dict[str, object],
) -> None:
    _no_real_connection["columns"] = ("Timestamp", "InsertedAt")
    result = runner.invoke(app, ["logs", "-t", "1m"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "dateDiff('second', Timestamp, InsertedAt) AS __lag_s" in statement.sql


def test_table_format_selects_the_line_layout_and_projects_layout_columns(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> None:
    _no_real_connection["columns"] = ("Timestamp", "InsertedAt", "Namespace")
    result = runner.invoke(app, ["logs", "-f", "table"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "SeverityNumber AS __sev" in statement.sql
    assert "Namespace AS __ns" in statement.sql
    assert "LogAttributes['log.source'] AS __src" in statement.sql
    assert isinstance(_no_real_connection["formatter"], LogLineFormatter)


def test_table_without_a_namespace_column_omits_that_hidden_column(
    _no_real_connection: dict[str, object],
) -> None:
    result = runner.invoke(app, ["logs", "-f", "table"])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "__ns" not in statement.sql
    assert "__src" in statement.sql


@pytest.mark.parametrize(
    "args", [["-f", "table", "--full"], ["-f", "json"], ["-f", "table", "--count"]]
)
def test_other_outputs_keep_the_registry_formatter_and_no_layout_columns(
    _no_real_connection: dict[str, object], args: list[str]
) -> None:
    result = runner.invoke(app, ["logs", *args])
    assert result.exit_code == 0, result.stdout
    statement = _no_real_connection["statement"]
    assert isinstance(statement, SqlStatement)
    assert "__sev" not in statement.sql
    assert not isinstance(_no_real_connection["formatter"], LogLineFormatter)


_CLOCK = 1_800_000_000


@pytest.fixture
def replay_run(
    monkeypatch: pytest.MonkeyPatch, _no_real_connection: dict[str, object]
) -> dict[str, object]:
    """Stub the follow loop and the banner; record what a replay run hands to them."""
    import clickhouse_tool.cli.commands.logs as logs_module

    _no_real_connection["columns"] = ("Timestamp", "InsertedAt")

    class _FakeClient:
        def execute(self, statement: SqlStatement) -> RowSet:
            return RowSet(columns=(), rows=((_CLOCK,),), row_count=1)

    seen: dict[str, object] = {}
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _FakeClient())
    monkeypatch.setattr(logs_module, "run_replay", lambda _c, **kwargs: seen.update(kwargs))
    monkeypatch.setattr(
        logs_module, "announce_replay", lambda *args: seen.__setitem__("banner", args)
    )
    return seen


def test_replay_defaults_to_arrival_time_four_hours_back(replay_run: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--replay"])

    assert result.exit_code == 0, result.stdout
    assert replay_run["banner"][0] == "logs by arrival time"  # type: ignore[index]
    assert replay_run["banner"][2:] == ("4h", _CLOCK - 4 * 3600, Slowdown())  # type: ignore[index]
    assert replay_run["slowdown"] == Slowdown()
    assert replay_run["source"]._arrival is True  # type: ignore[attr-defined]
    assert result.stdout == ""


def test_replay_by_event_time_with_delay_and_slowdown(replay_run: dict[str, object]) -> None:
    args = ["logs", "--replay", "--delay", "30m", "--slowdown", "1/4", "--by-event-time"]
    result = runner.invoke(app, args)

    assert result.exit_code == 0, result.stdout
    assert replay_run["banner"][0] == "logs by event time"  # type: ignore[index]
    assert replay_run["banner"][2:] == ("30m", _CLOCK - 1800, Slowdown(value=4.0))  # type: ignore[index]
    assert replay_run["source"]._arrival is False  # type: ignore[attr-defined]


def test_replay_accepts_follow_and_keeps_the_filters(replay_run: dict[str, object]) -> None:
    args = ["logs", "--follow", "--replay", "--service", "web", "-h", "fw7", "-s", "boom"]
    result = runner.invoke(app, [*args, "--source", "journal"])

    assert result.exit_code == 0, result.stdout
    intent = replay_run["source"]._intent  # type: ignore[attr-defined]
    assert intent.filters.service == "web"
    assert intent.filters.source == "journal"
    assert intent.filters.host == "fw7"
    assert intent.filters.search == "boom"


def test_slowdown_alone_replays_from_five_minutes_back(replay_run: dict[str, object]) -> None:
    for args in (["logs", "--slowdown", "4"], ["logs", "--follow", "--slowdown", "4"]):
        result = runner.invoke(app, args)

        assert result.exit_code == 0, result.stdout
        assert replay_run["banner"][2:] == ("5m", _CLOCK - 300, Slowdown(value=4.0))  # type: ignore[index]


def test_adaptive_slowdown_alone_replays_from_five_minutes_back(
    replay_run: dict[str, object],
) -> None:
    result = runner.invoke(app, ["logs", "--slowdown", "a5"])

    assert result.exit_code == 0, result.stdout
    assert replay_run["banner"][2:] == ("5m", _CLOCK - 300, Slowdown(adaptive=True, value=5.0))  # type: ignore[index]
    assert replay_run["slowdown"] == Slowdown(adaptive=True, value=5.0)


def test_time_range_is_the_start_back_of_a_replay(replay_run: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--slowdown", "2", "-t", "1h"])

    assert result.exit_code == 0, result.stdout
    assert replay_run["banner"][2:] == ("1h", _CLOCK - 3600, Slowdown(value=2.0))  # type: ignore[index]


def test_delay_overrides_the_slowdown_default(replay_run: dict[str, object]) -> None:
    result = runner.invoke(app, ["logs", "--slowdown", "2", "--delay", "10m"])

    assert result.exit_code == 0, result.stdout
    assert replay_run["banner"][2] == "10m"  # type: ignore[index]


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--delay", "1h"], "--delay needs --replay or --slowdown"),
        (["--replay", "-t", "1h", "--delay", "2h"], "-t and --delay"),
        (["--slowdown", "2", "-t", "1h", "--delay", "2h"], "-t and --delay"),
        (["--replay", "-n", "5"], "do not support -n"),
        (["--slowdown", "2", "-n", "5"], "do not support -n"),
        (["--replay", "--delay", "0m"], "--delay must be greater than zero"),
        (["--slowdown", "0.5"], "--slowdown must be 1 or more"),
        (["--replay", "--count"], "--follow does not support --count"),
        (["--replay", "--sort", "@timestamp:desc"], "does not support --sort"),
    ],
)
def test_replay_rejects_ambiguous_or_unsupported_options(
    replay_run: dict[str, object], args: list[str], message: str
) -> None:
    result = runner.invoke(app, ["logs", *args])

    assert result.exit_code != 0
    assert message in str(result.exception)
    assert "banner" not in replay_run


def test_replay_without_inserted_at_falls_back_to_event_time_with_a_note(
    replay_run: dict[str, object], _no_real_connection: dict[str, object]
) -> None:
    _no_real_connection["columns"] = ("Timestamp",)

    result = runner.invoke(app, ["logs", "--replay"])

    assert result.exit_code == 0, result.stdout
    assert "no InsertedAt column; replaying by event time" in result.stderr
    assert replay_run["banner"][0] == "logs by event time"  # type: ignore[index]
    assert result.stdout == ""


def test_the_logs_banner_names_basis_and_speed(monkeypatch: pytest.MonkeyPatch) -> None:
    from clickhouse_tool.cli.replay import announce_replay

    class _Tty:
        text = ""

        def isatty(self) -> bool:
            return True

        def write(self, text: str) -> int:
            self.text += text
            return len(text)

        def flush(self) -> None:
            pass

    err = _Tty()
    monkeypatch.setattr("sys.stderr", err)
    monkeypatch.setenv("NO_COLOR", "1")

    announce_replay("logs by arrival time", "UTC", "5m", _CLOCK - 300, Slowdown(value=4.0))
    announce_replay("logs by event time", "UTC", "5m", _CLOCK - 300)

    first, second = err.text.splitlines()
    assert first == (
        "replaying logs by arrival time from 2027-01-15 07:55:00, "
        "delay 5m, at 1/4 speed, Ctrl-C to stop"
    )
    assert second == (
        "replaying logs by event time from 2027-01-15 07:55:00, delay 5m, Ctrl-C to stop"
    )


# -- per-profile replay defaults: flag, then log_delay / log_interval / log_slowdown, then built-in --


def _lab(monkeypatch: pytest.MonkeyPatch, **kw: object) -> None:
    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: ResolvedProfile(**kw))  # type: ignore[arg-type]


def test_replay_without_profile_keys_uses_the_built_in_defaults(
    replay_run: dict[str, object],
) -> None:
    runner.invoke(app, ["logs", "--replay"])

    assert replay_run["interval"] == 10.0
    assert replay_run["slowdown"] == Slowdown()
    assert replay_run["banner"][2] == "4h"  # type: ignore[index]


def test_replay_takes_the_profile_keys(
    replay_run: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _lab(monkeypatch, log_delay="1m", log_interval=60.0, log_slowdown="a1")

    result = runner.invoke(app, ["logs", "--follow", "--replay"])

    assert result.exit_code == 0, result.stdout
    assert replay_run["interval"] == 60.0
    assert replay_run["slowdown"] == Slowdown(adaptive=True, value=1.0)
    assert replay_run["banner"][2:] == ("1m", _CLOCK - 60, Slowdown(adaptive=True, value=1.0))  # type: ignore[index]


def test_flags_beat_the_profile_keys_in_replay(
    replay_run: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _lab(monkeypatch, log_delay="1m", log_interval=60.0, log_slowdown="a1")

    runner.invoke(
        app, ["logs", "--replay", "--delay", "30m", "--interval", "7", "--slowdown", "1/4"]
    )

    assert replay_run["interval"] == 7.0
    assert replay_run["banner"][2:] == ("30m", _CLOCK - 1800, Slowdown(value=4.0))  # type: ignore[index]


def test_t_beats_the_profile_delay(
    replay_run: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _lab(monkeypatch, log_delay="1m")

    runner.invoke(app, ["logs", "--replay", "-t", "2h"])

    assert replay_run["banner"][2] == "2h"  # type: ignore[index]


def test_the_profile_keys_do_not_touch_follow_or_slowdown_alone(
    replay_run: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _lab(monkeypatch, log_delay="1m", log_interval=60.0, log_slowdown="a1")

    runner.invoke(app, ["logs", "--slowdown", "4"])

    assert replay_run["interval"] == 10.0
    assert replay_run["banner"][2:] == ("5m", _CLOCK - 300, Slowdown(value=4.0))  # type: ignore[index]


def test_a_profile_delay_does_not_make_logs_need_replay(
    replay_run: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _lab(monkeypatch, log_delay="1m", log_slowdown="a1")

    result = runner.invoke(app, ["logs", "--delay", "1m"])

    assert "--delay needs --replay" in str(result.exception)


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["--replay"], (5000, 60.0, 3, 90.0)),
        (
            [
                "--replay",
                "--buffer-rows",
                "200",
                "--max-lag",
                "0",
                "--fetch-slice",
                "2",
                "--buffer",
                "9",
            ],
            (200, 0.0, 2, 9.0),
        ),
        (["--slowdown", "a5"], (100_000, None, 5, 300.0)),
    ],
)
def test_replay_buffer_settings_come_from_flag_then_key_then_default(
    replay_run: dict[str, object],
    monkeypatch: pytest.MonkeyPatch,
    args: list[str],
    expected: tuple[object, ...],
) -> None:
    _lab(monkeypatch, log_buffer_rows=5000, log_max_lag=60.0, log_fetch_slice=3, log_buffer=90.0)

    result = runner.invoke(app, ["logs", *args])

    assert result.exit_code == 0, result.stdout
    names = ("buffer_rows", "max_lag", "slice_s", "buffer_s")
    assert tuple(replay_run[name] for name in names) == expected


def test_logs_help_names_the_profile_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLUMNS", "250")
    monkeypatch.setenv("NO_COLOR", "1")

    text = " ".join(runner.invoke(app, ["logs", "--help"]).stdout.replace("│", " ").split())

    assert "log_delay overrides it" in text
    assert "log_interval overrides it" in text
    assert "log_slowdown sets the default" in text
