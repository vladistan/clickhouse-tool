"""Tests for Sentry span creation: scrubbing, query spans, phases and threads."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from typing import Any

import pytest
import sentry_sdk
from sentry_sdk.transport import Transport

from clickhouse_tool.cli.player import Buffer, Fetcher
from clickhouse_tool.cli.replay import Replay, ReplayClock
from clickhouse_tool.cli.runner import run_follow
from clickhouse_tool.core import tracing
from clickhouse_tool.core.client.hints import HintingClient
from clickhouse_tool.core.errors import ConnectionFailed
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.core.monitoring import resolve_slow_query_s, setup_sentry
from clickhouse_tool.formatters.flowpair import PairingFlowFormatter

pytestmark = pytest.mark.unit

SECRET = "hunter2-user-term"  # noqa: S105  # pragma: allowlist secret


class _Inner:
    last_query_id = "qid-1"
    last_read_bytes = 42

    def __init__(self, fail: bool = False) -> None:
        self.fail = fail

    def ping(self) -> None:  # pragma: no cover
        return

    def execute(self, statement: SqlStatement) -> RowSet:
        if self.fail:
            raise ConnectionFailed("down")
        return RowSet(columns=(ColumnMeta(name="a", ch_type=""),), rows=((1,),), row_count=1)

    def stream(self, statement: SqlStatement) -> Iterator[tuple[object, ...]]:
        yield (1,)
        yield (2,)

    def close(self) -> None:
        return


class _Capture(Transport):
    def __init__(self, sink: list[dict[str, Any]]) -> None:
        super().__init__()
        self._sink = sink

    def capture_envelope(self, envelope: Any) -> None:
        for item in envelope.items:
            if item.type == "span":
                for span in item.payload.json["items"]:
                    attrs = {k: v["value"] for k, v in span["attributes"].items()}
                    self._sink.append({**span, "attributes": attrs})


@pytest.fixture
def events() -> Iterator[list[dict[str, Any]]]:
    """Sentry with an in-process transport; spans on with a 0.5 s slow limit."""
    captured: list[dict[str, Any]] = []
    sentry_sdk.init(
        dsn="http://key@127.0.0.1:1/1",
        traces_sample_rate=1.0,
        transport=_Capture(captured),
    )
    tracing.activate(0.5)
    yield captured
    _stop_sentry()


def _stop_sentry() -> None:
    tracing.deactivate()
    sentry_sdk.flush(1)
    client = sentry_sdk.get_client()
    if client.is_active():
        client.close()
    for scope in (
        sentry_sdk.get_global_scope(),
        sentry_sdk.get_isolation_scope(),
        sentry_sdk.get_current_scope(),
    ):
        scope.set_client(None)


def _roots(captured: list[dict[str, Any]], op: str) -> list[dict[str, Any]]:
    """The root spans of ``op``, each with the spans of its segment under ``spans``."""
    sentry_sdk.flush(2)
    return [
        {
            **root,
            "spans": [
                s for s in captured if s["trace_id"] == root["trace_id"] and not s["is_segment"]
            ],
        }
        for root in captured
        if root["is_segment"] and root["attributes"]["sentry.op"] == op
    ]


def _op(span: dict[str, Any]) -> str:
    return str(span["attributes"]["sentry.op"])


def test_scrub_sql_replaces_literals_and_placeholders() -> None:
    sql = (
        "SELECT a FROM db.t WHERE h = 'o''neil' AND p = %(p)s AND n IN (1, 2, 3) "
        "AND x > 0.5 AND y = 0xFF -- note secret\nAND z = 'x\\'y' /* c */"
    )
    out = tracing.scrub_sql(sql)
    assert (
        out == "SELECT a FROM db.t WHERE h = ? AND p = ? AND n IN (?) AND x > ? AND y = ? AND z = ?"
    )
    assert "neil" not in out and "secret" not in out
    assert tracing.table_of(sql) == "db.t"
    assert tracing.table_of("SELECT 1") is None
    assert len(tracing.scrub_sql("SELECT " + "a, " * 2000)) <= 1024


def test_disabled_is_a_shared_no_op() -> None:
    tracing.deactivate()
    assert tracing.begin("cli.poll", "x") is tracing._OFF
    with tracing.span("cli.render") as trace:
        trace.data("k", 1)
        trace.tag("k", 1)
        trace.fail()
        with trace.bind():
            pass
    with tracing.query_span("SELECT 1", "db") as query:
        query.done(1)
    tracing.start_command(["flows"], frozenset({"flows"}))
    tracing.set_tag("profile", "lab")
    tracing.finish_command()
    tracing.mark("cli.skip")
    tracing.flush()
    assert tracing.is_active() is False
    client = HintingClient(_Inner(), "db")  # type: ignore[arg-type]
    assert client.execute(SqlStatement("SELECT 1")).row_count == 1


def test_command_transaction_with_query_span(events: list[dict[str, Any]]) -> None:
    tracing.start_command(
        ["flows", "--src", SECRET, "--format", "json", "--follow"], frozenset({"flows"})
    )
    tracing.set_tag("profile", "lab")
    client = HintingClient(_Inner(), "otel")  # type: ignore[arg-type]
    with tracing.span("cli.schema"):
        client.execute(SqlStatement("SELECT a FROM otel.t WHERE h = 'secretvalue'", {"h": SECRET}))
    tracing.finish_command()

    (txn,) = _roots(events, "cli.command")
    assert txn["name"] == "clickhouse-tool flows"
    assert txn["attributes"]["mode"] == "follow"
    assert txn["attributes"]["output_format"] == "json"
    assert txn["attributes"]["profile"] == "lab"
    query = next(s for s in txn["spans"] if _op(s) == "db.query")
    assert query["name"] == "SELECT a FROM otel.t WHERE h = ?"
    assert query["attributes"]["db.system"] == "clickhouse"
    assert query["attributes"]["db.sql.table"] == "otel.t"
    assert query["attributes"]["rows"] == 1
    assert query["attributes"]["query_id"] == "qid-1"
    assert query["attributes"]["read_bytes"] == 42
    assert query["attributes"]["slow"] == "False"
    assert any(_op(s) == "cli.schema" for s in txn["spans"])
    assert SECRET not in json.dumps(events) and "secretvalue" not in json.dumps(events)


def test_slow_query_is_tagged_and_errors_set_status(
    events: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    tracing.activate(-1.0)
    tracing.start_command(["logs"], frozenset({"logs"}))
    client = HintingClient(_Inner(fail=True), "otel")  # type: ignore[arg-type]
    with pytest.raises(ConnectionFailed):
        client.execute(SqlStatement("SELECT 1"))
    list(HintingClient(_Inner(), "otel").stream(SqlStatement("SELECT 2")))  # type: ignore[arg-type]
    tracing.finish_command("internal_error")

    (txn,) = _roots(events, "cli.command")
    failed, streamed = [s for s in txn["spans"] if _op(s) == "db.query"]
    assert failed["attributes"]["slow"] == "True"
    assert failed["status"] == "error"
    assert failed["attributes"]["error_type"] == "ConnectionFailed"
    assert streamed["attributes"]["rows"] == 2
    assert txn["status"] == "error"
    assert txn["attributes"]["outcome"] == "internal_error"


def test_query_spans_stop_at_the_cap(events: list[dict[str, Any]]) -> None:
    tracing.start_command(["metrics"], frozenset({"metrics"}))
    client = HintingClient(_Inner(), "otel")  # type: ignore[arg-type]
    for _ in range(tracing.MAX_QUERY_SPANS + 5):
        client.execute(SqlStatement("SELECT 1"))
    tracing.finish_command()
    (txn,) = _roots(events, "cli.command")
    assert len([s for s in txn["spans"] if _op(s) == "db.query"]) == tracing.MAX_QUERY_SPANS


def test_finish_command_twice_sends_once(events: list[dict[str, Any]]) -> None:
    tracing.start_command(["flows"], frozenset({"flows"}))
    tracing.finish_command()
    tracing.finish_command()
    assert len(_roots(events, "cli.command")) == 1


class _Source(Replay):
    stamp_column = "__cursor_ts"

    def window(self, start: int, end: int, after: tuple[str, ...] | None = None) -> SqlStatement:
        return SqlStatement(sql="SELECT m FROM t WHERE ts >= %(lo)s", params={"lo": start})


def test_fetch_in_a_worker_thread_is_its_own_transaction(events: list[dict[str, Any]]) -> None:
    tracing.start_command(["flows", "--replay"], frozenset({"flows"}))
    clock = ReplayClock(10_000, 600, wall=lambda: 0.0)
    buffer = Buffer(purge=False, tz="UTC")
    client = HintingClient(_Inner(), "otel")  # type: ignore[arg-type]
    fetcher = Fetcher(client, _Source(), buffer, clock=clock, window_s=10)
    tracing.finish_command()
    worker = threading.Thread(target=fetcher.step)
    worker.start()
    worker.join()

    (txn,) = _roots(events, "cli.fetch")
    assert txn["attributes"]["mode"] == "replay"
    assert txn["attributes"]["late_poll"] == "True"
    data = txn["attributes"]
    assert data["rows_fetched"] == 1
    assert data["rows_after_pair"] == 1
    assert data["buffer_depth"] == 1
    assert data["purges"] == 0
    ops = [_op(s) for s in txn["spans"]]
    assert "cli.query" in ops and "db.query" in ops
    db = next(s for s in txn["spans"] if _op(s) == "db.query")
    query = next(s for s in txn["spans"] if _op(s) == "cli.query")
    assert db["parent_span_id"] == query["span_id"]


def test_spans_carry_no_argument_values(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    captured: list[dict[str, Any]] = []
    real_init = sentry_sdk.init
    monkeypatch.setattr(
        sentry_sdk, "init", lambda **kw: real_init(**kw, transport=_Capture(captured))
    )
    monkeypatch.setenv("CLICKHOUSE_TOOL_SENTRY_DSN", "http://key@127.0.0.1:1/1")
    monkeypatch.setattr("sys.argv", ["clickhouse-tool", "logs", "--search", SECRET])
    setup_sentry(commands=frozenset({"logs"}))
    try:
        tracing.mark("cli.skip")
        with tracing.span("cli.orphan"):
            pass
        sentry_sdk.flush(2)
    finally:
        _stop_sentry()

    (root,) = captured
    assert root["attributes"]["process.command_args"] == ["logs", "--search"]
    assert SECRET not in json.dumps(captured)


def test_skip_note_sends_a_mark(events: list[dict[str, Any]]) -> None:
    tracing.mark("cli.skip", note="[5 rows skipped]")
    (txn,) = _roots(events, "cli.skip")
    assert txn["attributes"]["skip"] == "true"


class _Followed(_Inner):
    calls = 0

    def execute(self, statement: SqlStatement) -> RowSet:
        self.calls += 1
        if self.calls > 1:
            raise KeyboardInterrupt
        return RowSet(
            columns=(
                ColumnMeta(name="m", ch_type=""),
                ColumnMeta(name="__cursor", ch_type=""),
            ),
            rows=(("x", "1700000000"),),
            row_count=1,
        )


class _Lines:
    streaming = False

    def format(self, rows: RowSet) -> Iterator[str]:
        return iter(["line"] * rows.row_count)

    def format_stream(self, blocks: Iterator[RowSet]) -> Iterator[str]:  # pragma: no cover
        return iter(())


def test_follow_poll_is_a_transaction_per_iteration(
    events: list[dict[str, Any]], capsys: pytest.CaptureFixture[str]
) -> None:
    tracing.start_command(["logs", "--follow"], frozenset({"logs"}))
    clock_values = iter([0.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0])

    with pytest.raises(KeyboardInterrupt):
        run_follow(
            HintingClient(_Followed(), "otel"),  # type: ignore[arg-type]
            formatter=_Lines(),  # type: ignore[arg-type]
            since="0",
            build_poll=lambda at: SqlStatement("SELECT m, 1 FROM t WHERE c > %(c)s", {"c": at[0]}),
            sleep=lambda _s: None,
            clock=lambda: next(clock_values, 5.0),
        )

    assert len(_roots(events, "cli.command")) == 1
    polls = _roots(events, "cli.poll")
    first = polls[0]
    assert first["attributes"]["mode"] == "follow"
    assert {"cli.query", "db.query", "cli.render"} <= {_op(s) for s in first["spans"]}
    assert first["attributes"]["rows_fetched"] == 1
    assert first["attributes"]["cursor_epoch"] == 1700000000.0
    assert first["attributes"]["idle_ticks"] == 0


def test_pairing_formatter_adds_a_pair_span(events: list[dict[str, Any]]) -> None:
    from clickhouse_tool.formatters.flowline import FlowLayout, FlowLineFormatter

    formatter = PairingFlowFormatter(FlowLineFormatter(FlowLayout(terminal=False, tz="UTC")))
    trace = tracing.begin("cli.poll", "p")
    with trace.bind():
        list(formatter.format(RowSet(columns=(), rows=(), row_count=0)))
    trace.finish()
    (txn,) = _roots(events, "cli.poll")
    pair = next(s for s in txn["spans"] if _op(s) == "cli.pair")
    assert pair["attributes"]["rows_out"] == 0
    assert formatter.waiting == 0


def test_slow_threshold_resolution(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    monkeypatch.setattr("clickhouse_tool.core.config.USER_CONFIG_PATH", tmp_path / "u.toml")
    monkeypatch.setattr("clickhouse_tool.core.config.PROJECT_CONFIG_PATH", tmp_path / "p.toml")
    monkeypatch.delenv("CLICKHOUSE_TOOL_SLOW_QUERY_S", raising=False)
    assert resolve_slow_query_s() == 2.0
    (tmp_path / "u.toml").write_text("slow_query_s = 7.5\n")
    assert resolve_slow_query_s() == 7.5
    monkeypatch.setenv("CLICKHOUSE_TOOL_SLOW_QUERY_S", "1.25")
    assert resolve_slow_query_s() == 1.25
    monkeypatch.setenv("CLICKHOUSE_TOOL_SLOW_QUERY_S", "abc")
    assert resolve_slow_query_s() == 2.0


def test_a_command_gets_a_run_id_and_its_replay_flags_as_tags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tracing._state, "active", True)
    monkeypatch.setattr(tracing, "begin", lambda *a, **k: tracing._OFF)
    monkeypatch.setattr(tracing.sentry_sdk, "get_current_scope", lambda: type("S", (), {})())
    tracing.start_command(
        ["flows", "--replay", "--delay", "6h", "--slowdown=a5", "--interval", "60"],
        frozenset({"flows"}),
    )

    tags = tracing._state.tags
    assert len(tags["run_id"]) == 12
    assert (tags["delay"], tags["slowdown"], tags["interval"]) == ("6h", "a5", "60")
    tracing.deactivate()
