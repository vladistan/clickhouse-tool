"""Tests for the flows verb: option mapping, rejections, and the follow loop."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

import clickhouse_tool.cli.commands.flows as flows_module
from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.main import app
from clickhouse_tool.cli.replay import Slowdown, parse_slowdown
from clickhouse_tool.cli.runner import SLOW_QUERY_S, run_follow
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters.flowline import FlowLineFormatter
from clickhouse_tool.formatters.flowpair import PairingFlowFormatter
from clickhouse_tool.query.builder import build_flows_since
from clickhouse_tool.query.intents import FlowQuery

pytestmark = pytest.mark.unit

runner = CliRunner()


_SERVER_EPOCH = 1_800_000_000


class _Stop(Exception):
    pass


class _StartClient:
    """Answers the follow start-cursor probe and the column probe."""

    def execute(self, statement: SqlStatement) -> RowSet:
        if "AS ins" in statement.sql:
            return RowSet(columns=(), rows=(("1767225600", "0", "0"),), row_count=1)
        if "toUnixTimestamp" in statement.sql:
            return RowSet(columns=(), rows=((_SERVER_EPOCH,),), row_count=1)
        if "system.columns" in statement.sql:
            return RowSet(columns=(), rows=(("srcaddr",), ("bytes",)), row_count=2)
        return RowSet(columns=(), rows=(("1767225600", "0", "0"),), row_count=1)


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    """Stub the connection and the two runners, recording what the command passes."""
    seen: dict[str, object] = {"profile": ResolvedProfile()}

    monkeypatch.setattr(wiring, "load_profile", lambda _name, **_kw: seen["profile"])
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: _StartClient())

    def fake_statement(_client: object, statement: SqlStatement, formatter: object) -> None:
        seen["statement"] = statement
        seen["formatter"] = formatter

    def fake_follow(_client: object, **kwargs: object) -> None:
        seen["follow"] = kwargs
        seen["formatter"] = kwargs["formatter"]

    monkeypatch.setattr(flows_module, "run_statement", fake_statement)
    monkeypatch.setattr(flows_module, "run_follow", fake_follow)

    def fake_replay(_client: object, **kwargs: object) -> None:
        seen["replay"] = kwargs
        seen["formatter"] = kwargs["formatter"]

    monkeypatch.setattr(flows_module, "run_replay", fake_replay)
    return seen


def _statement(captured: dict[str, object]) -> SqlStatement:
    statement = captured["statement"]
    assert isinstance(statement, SqlStatement)
    return statement


def test_defaults_are_a_fifteen_minute_window_of_twenty_rows_in_the_default_table(
    captured: dict[str, object],
) -> None:
    result = runner.invoke(app, ["flows"])

    assert result.exit_code == 0, result.stdout
    statement = _statement(captured)
    assert "FROM flowlogs.flow_log" in statement.sql
    assert statement.params["tr_count"] == 15
    assert statement.params["limit"] == 20
    assert "log_status NOT IN" in statement.sql
    assert isinstance(captured["formatter"], PairingFlowFormatter)
    assert result.stdout.startswith("TIME ")


def test_the_profile_flow_table_is_used(captured: dict[str, object]) -> None:
    captured["profile"] = ResolvedProfile(flow_table="netflow.flows_v2")

    runner.invoke(app, ["flows"])

    assert "FROM netflow.flows_v2" in _statement(captured).sql


def test_every_filter_reaches_the_statement(captured: dict[str, object]) -> None:
    result = runner.invoke(
        app,
        [
            "flows",
            "--src", "10.0.0.0/8",
            "--dst", "203.0.113.254",
            "--port", "443",
            "--port", "8443",
            "--proto", "tcp",
            "--exporter", "fw1",
            "--action", "reject",
            "--cloud", "AWS",
            "--account", "123",
            "--direction", "Ingress",
            "--min-bytes", "5000",
            "--all-status",
            "-t", "2h",
            "-n", "7",
        ],
    )  # fmt: skip

    assert result.exit_code == 0, result.stdout
    params = _statement(captured).params
    assert params["src"] == ["10.0.0.0/8"]
    assert params["dst"] == "203.0.113.254"
    assert params["port"] == [443, 8443]
    assert params["proto"] == 6
    assert params["exporter"] == "fw1"
    assert params["action"] == "REJECT"
    assert params["cloud"] == "aws"
    assert params["account"] == "123"
    assert params["direction"] == "ingress"
    assert params["min_bytes"] == 5000
    assert params["tr_count"] == 2
    assert params["limit"] == 7
    assert "log_status" not in _statement(captured).sql


def test_time_long_option_and_repeated_values_are_accepted(captured: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--time", "30m", "--proto", "tcp", "--proto", "udp"])

    assert result.exit_code == 0, result.stdout
    assert _statement(captured).params["proto"] == [6, 17]


def test_ndjson_names_its_columns_from_the_table(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "-f", "ndjson"])

    statement = _statement(captured)
    assert statement.sql.startswith("SELECT `srcaddr`, `bytes`, ")
    assert statement.meta["column_names"] == ("srcaddr", "bytes", "adjusted_bytes")


@pytest.mark.parametrize("fmt", ["json", "toon"])
def test_raw_formats_select_every_column_with_adjusted_bytes(
    captured: dict[str, object], fmt: str
) -> None:
    result = runner.invoke(app, ["flows", "-f", fmt])

    assert result.exit_code == 0, result.stdout
    statement = _statement(captured)
    assert statement.sql.startswith("SELECT *, ")
    assert "AS adjusted_bytes" in statement.sql
    assert not isinstance(captured["formatter"], FlowLineFormatter)
    assert "TIME" not in result.stdout


def test_full_turns_off_address_truncation(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--full"])

    formatter = captured["formatter"]
    assert isinstance(formatter, PairingFlowFormatter)
    assert formatter._inner._o.full is True


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--interval", "0"], "--interval must be a positive"),
        (["--proto", "bogus"], "unknown protocol"),
        (["--port", "https"], "not a port number"),
        (["--src", "10.0.0.0/99"], "not an IP address or CIDR"),
        (["-t", "15x"], "unrecognised time range"),
    ],
)
def test_bad_values_are_rejected(
    captured: dict[str, object], args: list[str], message: str
) -> None:
    result = runner.invoke(app, ["flows", *args])

    assert result.exit_code != 0
    assert message in str(result.exception)
    assert "statement" not in captured


@pytest.mark.parametrize("args", [["--min-bytes", "-1"], ["--min-bytes", "x"], ["--nope"]])
def test_bad_option_syntax_is_a_usage_error(captured: dict[str, object], args: list[str]) -> None:
    result = runner.invoke(app, ["flows", *args])

    assert result.exit_code == 2


def test_follow_starts_from_the_server_cursor_and_builds_flow_polls(
    captured: dict[str, object],
) -> None:
    result = runner.invoke(
        app, ["flows", "--follow", "--interval", "5", "--port", "22", "--profile", "pilot"]
    )

    assert result.exit_code == 0, result.stdout
    follow = captured["follow"]
    assert isinstance(follow, dict)
    assert follow["since"] == ("1767225600", "0", "0")
    assert follow["poll_interval"] == 5.0
    assert "pace" not in follow
    assert "replay" not in captured
    poll = follow["build_poll"]
    statement = poll(("1767225609", "1767225607", "42"))
    assert statement.params["since_ins"] == "1767225609"
    assert statement.params["since_start"] == "1767225607"
    assert statement.params["since_tie"] == "42"
    assert statement.params["port"] == [22]
    assert result.stdout.startswith("TIME ")


def _replay(captured: dict[str, object]) -> dict[str, object]:
    replay = captured["replay"]
    assert isinstance(replay, dict)
    return replay


def _window(captured: dict[str, object]) -> SqlStatement:
    replay = _replay(captured)
    start = replay["clock"].start  # type: ignore[attr-defined]
    return replay["source"].window(start, start + 10)  # type: ignore[attr-defined, no-any-return]


def test_replay_plays_by_flow_time_with_a_four_hour_delay(
    captured: dict[str, object],
) -> None:
    result = runner.invoke(app, ["flows", "--replay", "--cloud", "aws"])

    assert result.exit_code == 0, result.stdout
    statement = _window(captured)
    assert statement.params["win_start"] == _SERVER_EPOCH - 4 * 3600
    assert "loaded_at" not in statement.sql
    assert statement.params["cloud"] == "aws"
    assert "follow" not in captured
    assert _replay(captured)["slowdown"] == Slowdown()
    assert result.stdout.startswith("TIME ")


def test_replay_delay_is_parsed_like_the_time_option(captured: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--replay", "--delay", "45m", "--interval", "5"])

    assert result.exit_code == 0, result.stdout
    assert _window(captured).params["win_start"] == _SERVER_EPOCH - 45 * 60
    assert _replay(captured)["interval"] == 5.0


def test_follow_together_with_replay_is_accepted(captured: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--follow", "--replay"])

    assert result.exit_code == 0, result.stdout
    assert _window(captured).params["win_start"] == _SERVER_EPOCH - 4 * 3600


def test_a_plain_follow_stays_arrival_based(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--follow"])

    follow = captured["follow"]
    assert isinstance(follow, dict)
    assert "pace" not in follow
    assert "since_ins" in follow["build_poll"](("1", "0", "0")).params


@pytest.mark.parametrize(
    "args",
    [["--delay", "4h"], ["--follow", "--delay", "4h"]],
)
def test_delay_without_replay_is_rejected(captured: dict[str, object], args: list[str]) -> None:
    result = runner.invoke(app, ["flows", *args])

    assert result.exit_code != 0
    assert "--delay needs --replay" in str(result.exception)
    assert "follow" not in captured


def test_replay_rejects_a_row_limit(captured: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--replay", "-n", "5"])

    assert result.exit_code != 0
    assert "--replay does not support -n" in str(result.exception)
    assert "replay" not in captured


def test_follow_rejects_a_row_limit(captured: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--follow", "-n", "5"])

    assert result.exit_code != 0
    assert "--follow does not support -n" in str(result.exception)
    assert "follow" not in captured


@pytest.mark.parametrize("delay", ["0h", "x", "4"])
def test_replay_rejects_a_bad_delay(captured: dict[str, object], delay: str) -> None:
    result = runner.invoke(app, ["flows", "--replay", "--delay", delay])

    assert result.exit_code != 0
    assert "replay" not in captured


class _Tty:
    def __init__(self, tty: bool) -> None:
        self.tty = tty
        self.text = ""

    def isatty(self) -> bool:
        return self.tty

    def write(self, text: str) -> int:
        self.text += text
        return len(text)

    def flush(self) -> None:
        pass


def test_the_replay_banner_goes_once_to_a_terminal_stderr(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    err = _Tty(True)
    monkeypatch.setattr("sys.stderr", err)
    monkeypatch.delenv("NO_COLOR", raising=False)

    flows_module._announce_replay("UTC", "4h", _SERVER_EPOCH - 4 * 3600)

    assert err.text.count("replaying flows by flow time from 2027-01-15 04:00:00") == 1
    assert "delay 4h, Ctrl-C to stop" in err.text
    assert "\x1b[2m" in err.text
    assert capsys.readouterr().out == ""


def test_the_replay_banner_is_silent_when_stderr_is_not_a_terminal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    err = _Tty(False)
    monkeypatch.setattr("sys.stderr", err)

    flows_module._announce_replay("UTC", "4h", _SERVER_EPOCH - 4 * 3600)

    assert err.text == ""


def test_the_replay_banner_never_reaches_stdout(captured: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--replay"])

    assert "replaying flows" not in result.stdout


# -- the follow loop, driven the way the command drives it ----------------------------------

_COLUMNS = ("ts", "srcaddr", "__cursor_ins", "__cursor_start", "__cursor_tie")


class _Time:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _TimedClient:
    def __init__(self, fake: _Time, batches: list[RowSet], durations: list[float]) -> None:
        self._fake = fake
        self._batches = batches
        self._durations = durations
        self.statements: list[SqlStatement] = []
        self.starts: list[float] = []
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.statements.append(statement)
        self.starts.append(self._fake.now)
        if not self._batches:
            raise _Stop
        self._fake.now += self._durations.pop(0) if self._durations else 0.0
        return self._batches.pop(0)

    def close(self) -> None:
        self.closed = True


def _batch(*rows: tuple[object, ...]) -> RowSet:
    columns = tuple(ColumnMeta(name=name, ch_type="") for name in _COLUMNS)
    return RowSet(columns=columns, rows=rows, row_count=len(rows))


class _Recorder:
    streaming = False

    def __init__(self) -> None:
        self.seen: list[list[tuple[object, ...]]] = []
        self.names: list[str] = []

    def format(self, rows: RowSet) -> list[str]:
        self.seen.append(list(rows.rows))
        self.names = [column.name for column in rows.columns]
        return []

    def format_stream(self, blocks: object) -> list[str]:  # pragma: no cover
        return []


def _run(client: _TimedClient, fake: _Time, recorder: _Recorder, interval: float = 10.0) -> None:
    query = FlowQuery()
    run_follow(
        client,  # type: ignore[arg-type]
        formatter=recorder,  # type: ignore[arg-type]
        since=("1767225600", "0", "0"),
        poll_interval=interval,
        sleep=fake.sleep,
        clock=fake.clock,
        build_poll=lambda at: build_flows_since(query, "flowlogs.flow_log", (at[0], at[1], at[2])),
    )


def test_follow_moves_the_cursor_to_the_last_row_and_hides_the_cursor_columns() -> None:
    fake = _Time()
    first = _batch(
        ("a", "x", "1767225605", "1767225001", "11"),
        ("b", "y", "1767225606", "1767225002", "22"),
    )
    client = _TimedClient(fake, [first, _batch()], [])
    recorder = _Recorder()

    with pytest.raises(_Stop):
        _run(client, fake, recorder)

    params = [statement.params for statement in client.statements]
    keys = ("since_ins", "since_start", "since_tie")
    assert tuple(params[0][k] for k in keys) == ("1767225600", "0", "0")
    assert tuple(params[1][k] for k in keys) == ("1767225606", "1767225002", "22")
    assert recorder.seen == [[("a", "x"), ("b", "y")]]
    assert recorder.names == ["ts", "srcaddr"]
    assert client.closed


def test_follow_polls_every_interval_measured_from_the_query_start() -> None:
    fake = _Time()
    client = _TimedClient(fake, [_batch(), _batch()], [3.0, 4.0])

    with pytest.raises(_Stop):
        _run(client, fake, _Recorder())

    assert client.starts == [0.0, 10.0, 20.0]
    assert fake.sleeps == [7.0, 6.0]


def test_follow_marks_a_slow_query(capsys: pytest.CaptureFixture[str]) -> None:
    fake = _Time()
    client = _TimedClient(fake, [_batch()], [SLOW_QUERY_S + 5])

    with pytest.raises(_Stop):
        _run(client, fake, _Recorder())

    assert "***** query slow: 15s *****" in capsys.readouterr().err


def test_follow_polls_again_at_once_after_a_full_batch() -> None:
    fake = _Time()
    rows = tuple(("t", "x", str(1767225600 + i % 60), "0", str(i)) for i in range(5000))
    client = _TimedClient(fake, [_batch(*rows)], [])

    with pytest.raises(_Stop):
        _run(client, fake, _Recorder())

    assert fake.sleeps == []
    assert client.statements[1].params["since_tie"] == "4999"


def test_follow_needs_an_intent_or_a_poll_builder() -> None:
    with pytest.raises(TypeError, match="intent or a build_poll"):
        run_follow(_StartClient(), formatter=_Recorder(), since="x")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("4", Slowdown(value=4.0)),
        ("4.0", Slowdown(value=4.0)),
        ("1/4", Slowdown(value=4.0)),
        ("1/16", Slowdown(value=16.0)),
        ("1", Slowdown()),
        ("a5", Slowdown(adaptive=True, value=5.0)),
        ("A10", Slowdown(adaptive=True, value=10.0)),
        ("a2.5", Slowdown(adaptive=True, value=2.5)),
    ],
)
def test_slowdown_accepts_n_one_over_n_and_a_rate(text: str, expected: Slowdown) -> None:
    assert parse_slowdown(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "0",
        "0.5",
        "-2",
        "abc",
        "1/0",
        "2/4",
        "1/",
        "nan",
        "1/0.5",
        "a",
        "a0",
        "a-1",
        "ab",
        "ax",
        "a1/2",
    ],
)
def test_slowdown_rejects_anything_else(text: str) -> None:
    with pytest.raises(ConfigError, match="--slowdown"):
        parse_slowdown(text)


def test_slowdown_without_replay_is_rejected(captured: dict[str, object]) -> None:
    result = runner.invoke(app, ["flows", "--follow", "--slowdown", "4"])

    assert result.exit_code != 0
    assert "--slowdown needs --replay" in str(result.exception)


@pytest.mark.parametrize(
    ("text", "expected"), [("1/8", Slowdown(value=8.0)), ("a5", Slowdown(adaptive=True, value=5.0))]
)
def test_replay_passes_the_slowdown_to_the_player(
    captured: dict[str, object], text: str, expected: Slowdown
) -> None:
    result = runner.invoke(app, ["flows", "--replay", "--slowdown", text])

    assert result.exit_code == 0, result.stdout
    assert _replay(captured)["slowdown"] == expected


def test_the_replay_banner_names_the_speed_only_when_slowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    err = _Tty(True)
    monkeypatch.setattr("sys.stderr", err)
    monkeypatch.setenv("NO_COLOR", "1")

    flows_module._announce_replay("UTC", "4h", _SERVER_EPOCH - 4 * 3600, Slowdown(value=4.0))
    flows_module._announce_replay("UTC", "4h", _SERVER_EPOCH - 4 * 3600)
    flows_module._announce_replay(
        "UTC", "4h", _SERVER_EPOCH - 4 * 3600, Slowdown(adaptive=True, value=5.0)
    )

    first, second, third = err.text.splitlines()
    assert first.endswith("delay 4h, at 1/4 speed, Ctrl-C to stop")
    assert second.endswith("delay 4h, Ctrl-C to stop")
    assert third.endswith("delay 4h, at up to 5 rows/s, Ctrl-C to stop")


# -- per-profile defaults: flag, then flow_delay / flow_interval, then 4h and 10 s ----------


def _lab(captured: dict[str, object], **kw: object) -> None:
    captured["profile"] = ResolvedProfile(**kw)


def test_the_fallbacks_are_ten_seconds_and_four_hours(captured: dict[str, object]) -> None:
    runner.invoke(app, ["flows", "--replay"])

    assert _replay(captured)["interval"] == 10.0
    assert _window(captured).params["win_start"] == _SERVER_EPOCH - 4 * 3600


def test_the_profile_keys_replace_the_fallbacks_in_replay(captured: dict[str, object]) -> None:
    _lab(captured, flow_delay="25m", flow_interval=3.0)

    result = runner.invoke(app, ["flows", "--replay"])

    assert result.exit_code == 0, result.stdout
    assert _replay(captured)["interval"] == 3.0
    assert _window(captured).params["win_start"] == _SERVER_EPOCH - 25 * 60


def test_flags_beat_the_profile_keys_in_replay(captured: dict[str, object]) -> None:
    _lab(captured, flow_delay="25m", flow_interval=3.0)

    runner.invoke(app, ["flows", "--replay", "--delay", "1h", "--interval", "7"])

    assert _replay(captured)["interval"] == 7.0
    assert _window(captured).params["win_start"] == _SERVER_EPOCH - 3600


def test_the_profile_interval_applies_to_follow_and_a_flag_beats_it(
    captured: dict[str, object],
) -> None:
    _lab(captured, flow_interval=3.0, flow_delay="25m")

    runner.invoke(app, ["flows", "--follow"])
    assert captured["follow"]["poll_interval"] == 3.0  # type: ignore[index]

    runner.invoke(app, ["flows", "--follow", "--interval", "6"])
    assert captured["follow"]["poll_interval"] == 6.0  # type: ignore[index]


def test_the_profile_slowdown_applies_in_replay_and_a_flag_beats_it(
    captured: dict[str, object],
) -> None:
    _lab(captured, flow_slowdown="a1")

    runner.invoke(app, ["flows", "--follow", "--replay"])
    assert _replay(captured)["slowdown"] == Slowdown(adaptive=True, value=1.0)

    runner.invoke(app, ["flows", "--replay", "--slowdown", "1/4"])
    assert _replay(captured)["slowdown"] == Slowdown(value=4.0)


def test_the_profile_slowdown_does_not_touch_follow_or_the_flag_check(
    captured: dict[str, object],
) -> None:
    _lab(captured, flow_slowdown="a1")

    result = runner.invoke(app, ["flows", "--follow"])
    assert result.exit_code == 0, result.stdout
    assert "replay" not in captured

    result = runner.invoke(app, ["flows", "--follow", "--slowdown", "4"])
    assert "--slowdown needs --replay" in str(result.exception)


def test_a_profile_delay_does_not_make_follow_need_replay(captured: dict[str, object]) -> None:
    _lab(captured, flow_delay="25m")

    result = runner.invoke(app, ["flows", "--follow"])

    assert result.exit_code == 0, result.stdout
    assert "replay" not in captured
    assert captured["follow"]["poll_interval"] == 10.0  # type: ignore[index]


def test_the_banner_shows_the_resolved_delay(
    captured: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    banners: list[str] = []
    monkeypatch.setattr(
        flows_module, "_announce_replay", lambda _tz, delay, *_a: banners.append(delay)
    )
    _lab(captured, flow_delay="25m")

    runner.invoke(app, ["flows", "--replay"])
    runner.invoke(app, ["flows", "--replay", "--delay", "2h"])

    assert banners == ["25m", "2h"]


def test_the_explicit_delay_flag_is_still_checked_before_the_profile(
    captured: dict[str, object],
) -> None:
    _lab(captured, flow_delay="25m")

    result = runner.invoke(app, ["flows", "--delay", "0h"])

    assert "--delay needs --replay" in str(result.exception)


def test_help_states_the_fallbacks_and_the_profile_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLUMNS", "250")
    monkeypatch.setenv("NO_COLOR", "1")

    text = " ".join(runner.invoke(app, ["flows", "--help"]).stdout.replace("│", " ").split())

    assert "(default 4h; the profile key flow_delay overrides it)" in text
    assert "(default 10; the profile key flow_interval overrides it)" in text
    assert "the profile key flow_slowdown sets the default" in text


@pytest.mark.parametrize("verb", [["logs"], ["metrics", "latest"]])
def test_logs_and_metrics_do_not_use_the_flow_keys(verb: list[str]) -> None:
    text = " ".join(runner.invoke(app, [*verb, "--help"]).stdout.replace("│", " ").split())

    assert "--interval" in text
    assert "flow_interval" not in text
