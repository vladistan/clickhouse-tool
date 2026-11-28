"""Tests for the reconnecting client wrapper, the start-up check and the clean error line."""

from __future__ import annotations

import socket
import sys

import pytest

import clickhouse_tool.cli.main as main_module
import clickhouse_tool.cli.wiring as wiring_module
from clickhouse_tool.cli.player import Buffer, Fetcher
from clickhouse_tool.cli.replay import Replay, ReplayClock
from clickhouse_tool.core.client.native import translate_native_error
from clickhouse_tool.core.client.resilient import (
    BACKOFF_MAX_S,
    ReconnectGaveUp,
    ResilientClient,
    backoff_delay,
    cap_text,
    is_connection_failure,
)
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import ConnectionFailed, QueryTimeout, SchemaError
from clickhouse_tool.core.exit_codes import ExitCode
from clickhouse_tool.core.models import RowSet, SqlStatement

pytestmark = pytest.mark.unit

_STATEMENT = SqlStatement("SELECT 1")
_ROWS = RowSet(columns=(), rows=((1,),), row_count=1)


class _Time:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _Down:
    """Fails with ``error`` until ``until`` seconds of fake time have passed."""

    def __init__(self, fake: _Time, until: float, error: Exception) -> None:
        self.fake, self.until, self.error = fake, until, error
        self.calls = 0

    def ping(self) -> None:
        pass

    def execute(self, statement: SqlStatement) -> RowSet:
        self.calls += 1
        if self.fake.now < self.until:
            raise self.error
        return _ROWS

    def close(self) -> None:
        pass


def _wrap(
    inner: _Down, fake: _Time, said: list[str], cap: float = 180.0, draw: float = 0.5
) -> ResilientClient:
    return ResilientClient(
        inner,  # type: ignore[arg-type]
        cap_s=cap,
        clock=fake.clock,
        sleep=fake.sleep,
        draw=lambda: draw,
        say=said.append,
    )


def _network_error() -> Exception:
    from clickhouse_driver.errors import NetworkError

    return NetworkError("Code: 210. nodename nor servname provided, or not known")


def test_dns_and_network_errors_are_connection_failures() -> None:
    assert is_connection_failure(socket.gaierror(8, "nodename nor servname provided"))
    assert is_connection_failure(_network_error())
    assert is_connection_failure(translate_native_error(_network_error()))
    assert is_connection_failure(ConnectionResetError())
    assert is_connection_failure(EOFError())
    assert is_connection_failure(TimeoutError())
    assert is_connection_failure(ConnectionFailed("x"))


def test_server_errors_are_not_connection_failures() -> None:
    assert not is_connection_failure(QueryTimeout("max_execution_time", code=159))
    assert not is_connection_failure(SchemaError("no column", code=47))
    assert not is_connection_failure(ValueError("bad"))


def test_an_outage_of_twenty_seconds_is_ridden_out_with_two_stderr_lines() -> None:
    fake, said = _Time(), []
    inner = _Down(fake, 20.0, _network_error())

    rows = _wrap(inner, fake, said).execute(_STATEMENT)

    assert rows is _ROWS
    assert said[0].startswith("connection lost: nodename nor servname provided")
    assert said[0].endswith("retrying (cap 3 min)")
    assert said[1] == "reconnected after 31s"
    assert len(said) == 2
    assert all(wait <= BACKOFF_MAX_S for wait in fake.sleeps)


def test_an_outage_over_the_cap_gives_up_with_one_clean_message() -> None:
    fake, said = _Time(), []
    inner = _Down(fake, 1e9, socket.gaierror(8, "nodename nor servname provided"))

    with pytest.raises(ReconnectGaveUp, match="gave up reconnecting after 3 min") as caught:
        _wrap(inner, fake, said).execute(_STATEMENT)

    assert fake.now == pytest.approx(180.0)
    assert caught.value.exit_code == ExitCode.CONNECTION_FAILED
    assert len(said) == 1


def test_a_server_error_is_raised_at_once_without_a_retry() -> None:
    fake, said = _Time(), []
    inner = _Down(fake, 1e9, SchemaError("no column", code=47))

    with pytest.raises(SchemaError):
        _wrap(inner, fake, said).execute(_STATEMENT)

    assert inner.calls == 1
    assert said == []
    assert fake.sleeps == []


def test_a_cap_of_zero_fails_at_the_first_connection_error() -> None:
    fake, said = _Time(), []
    inner = _Down(fake, 1e9, ConnectionFailed("down"))

    with pytest.raises(ConnectionFailed):
        _wrap(inner, fake, said, cap=0).execute(_STATEMENT)

    assert inner.calls == 1
    assert said == []


def test_the_backoff_restarts_at_one_second_after_a_success() -> None:
    fake, said = _Time(), []
    inner = _Down(fake, 10.0, ConnectionFailed("down"))
    client = _wrap(inner, fake, said)
    client.execute(_STATEMENT)
    first = list(fake.sleeps)
    fake.sleeps.clear()
    inner.until = fake.now + 10.0

    client.execute(_STATEMENT)

    assert fake.sleeps == first


def test_the_backoff_doubles_with_jitter_and_stays_under_the_cap() -> None:
    middle = [backoff_delay(n, lambda: 0.5) for n in range(1, 9)]
    assert middle == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0]
    for n in range(1, 12):
        low, high = backoff_delay(n, lambda: 0.0), backoff_delay(n, lambda: 1.0)
        assert 0.8 * min(2 ** (n - 1), 30) - 1e-9 <= low <= high <= BACKOFF_MAX_S


def test_the_cap_reads_in_minutes_when_whole() -> None:
    assert cap_text(180) == "3 min"
    assert cap_text(90) == "90 s"


class _Pinged:
    def __init__(self, error: Exception | None) -> None:
        self.error = error
        self.pings = 0

    def ping(self) -> None:
        self.pings += 1
        if self.error is not None:
            raise self.error


def test_start_up_fails_fast_when_the_server_cannot_be_reached(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    inner = _Pinged(ConnectionFailed("Code: 210. nodename nor servname provided"))
    monkeypatch.setattr(wiring_module, "make_client", lambda _params: inner)
    monkeypatch.setattr("time.sleep", lambda _s: pytest.fail("start-up must not wait"))

    with pytest.raises(ConnectionFailed):
        wiring_module.open_client(ResolvedProfile(user="u", password="p"), reconnect_cap=180.0)  # noqa: S106

    assert inner.pings == 1


def test_start_up_wraps_a_live_client_for_reconnects(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(wiring_module, "make_client", lambda _params: _Pinged(None))

    client = wiring_module.open_client(
        ResolvedProfile(user="u", password="p"),  # noqa: S106
        reconnect_cap=180.0,
    )

    assert isinstance(client, ResilientClient)


def _run_main(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> int:
    def boom() -> None:
        raise error

    monkeypatch.setattr(main_module, "app", boom)
    monkeypatch.setattr(sys, "argv", ["clickhouse-tool", "logs"])
    with pytest.raises(SystemExit) as caught:
        main_module._run()
    return int(caught.value.code)  # type: ignore[arg-type]


def test_a_raw_dns_error_prints_one_clean_line_and_exits_four(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code = _run_main(monkeypatch, socket.gaierror(8, "nodename nor servname provided"))

    err = capsys.readouterr().err.strip().splitlines()
    assert code == ExitCode.CONNECTION_FAILED
    assert err == ["Error: connection failed: [Errno 8] nodename nor servname provided"]


def test_a_driver_connection_error_message_loses_its_stack(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    error = ConnectionFailed("Code: 210. nodename nor servname provided\nTraceback ...")

    code = _run_main(monkeypatch, error)

    assert code == ExitCode.CONNECTION_FAILED
    assert (
        capsys.readouterr().err.strip()
        == "Error: connection failed: nodename nor servname provided"
    )


def test_the_gave_up_error_prints_its_one_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code = _run_main(monkeypatch, ReconnectGaveUp("gave up reconnecting after 3 min"))

    assert code == ExitCode.CONNECTION_FAILED
    assert capsys.readouterr().err.strip() == "Error: gave up reconnecting after 3 min"


class _Source(Replay):
    stamp_column = "__cursor_ts"

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return SqlStatement(sql="w", params={"lo": start, "hi": end, "after": after})


class _Failing:
    def execute(self, statement: SqlStatement) -> RowSet:
        raise TimeoutError("hung")

    def close(self) -> None:
        pass


def _fetcher(fake_now: list[float], cap: float | None) -> Fetcher:
    clock = ReplayClock(1_800_000_000, 1800, wall=lambda: 1_800_000_000 + fake_now[0])
    return Fetcher(
        _Failing(),  # type: ignore[arg-type]
        _Source(),
        Buffer(purge=True, tz="UTC"),
        clock=clock,
        window_s=10.0,
        reconnect_cap=cap,
    )


def test_the_fetcher_gives_up_once_failures_pass_the_cap() -> None:
    now = [0.0]
    fetcher = _fetcher(now, 60.0)
    assert fetcher.step() == 1.0
    now[0] = 59.0
    assert fetcher.step() > 0
    now[0] = 61.0

    with pytest.raises(ReconnectGaveUp, match="after 1 min"):
        fetcher.step()


def test_the_fetcher_fails_at_once_with_a_cap_of_zero() -> None:
    with pytest.raises(ReconnectGaveUp):
        _fetcher([0.0], 0.0).step()
