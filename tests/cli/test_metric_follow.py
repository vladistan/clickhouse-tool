"""``metrics values --follow`` over the gauge and sum tables with one shared cursor."""

from __future__ import annotations

import pytest

from clickhouse_tool.cli.runner import SLOW_QUERY_S, run_latest_follow, run_metric_follow
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.formatters.metricline import MetricLineFormatter
from clickhouse_tool.query.intents import MetricQuery, MetricSource

pytestmark = pytest.mark.unit

_SOURCES = (
    MetricSource("gauge", "otel.otel_metrics_gauge"),
    MetricSource("sum", "otel.otel_metrics_sum", has_host=False),
)
_COLUMNS = ("ts", "host", "service", "metric", "kind", "unit", "value", "__cursor_ts")


class _Stop(Exception):
    pass


class _Client:
    def __init__(self, batches: list[RowSet]) -> None:
        self.batches = batches
        self.statements: list[SqlStatement] = []
        self.closed = False

    def execute(self, statement: SqlStatement) -> RowSet:
        self.statements.append(statement)
        if not self.batches:
            raise _Stop
        return self.batches.pop(0)

    def close(self) -> None:
        self.closed = True


def _batch(*rows: tuple[object, ...]) -> RowSet:
    return RowSet(
        columns=tuple(ColumnMeta(name=c, ch_type="") for c in _COLUMNS),
        rows=rows,
        row_count=len(rows),
    )


def test_follow_polls_both_tables_and_advances_one_shared_cursor(
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = _Client(
        [
            _batch(
                (
                    "2026-01-01 00:00:01",
                    "h",
                    "svc",
                    "m.a",
                    "gauge",
                    "1",
                    1,
                    "2026-01-01 00:00:01.5",
                ),
                ("2026-01-01 00:00:02", "h", "svc", "m.b", "sum", "s", 2, "2026-01-01 00:00:02.5"),
            ),
            _batch(),
        ]
    )

    with pytest.raises(_Stop):
        run_metric_follow(
            client,  # type: ignore[arg-type]
            query=MetricQuery(name="m"),
            sources=_SOURCES,
            formatter=MetricLineFormatter(follow=True),
            since="2026-01-01 00:00:00",
            poll_interval=0,
        )

    first, second = client.statements[:2]
    assert first.sql.count("TimeUnix > %(since)s") == 2
    assert first.params["since"] == "2026-01-01 00:00:00"
    assert second.params["since"] == "2026-01-01 00:00:02.5"
    assert client.closed
    out = capsys.readouterr().out
    assert "m.a" in out
    assert "m.b" in out
    assert "__cursor_ts" not in out


def _interrupt(_seconds: float) -> None:
    raise KeyboardInterrupt


def test_ctrl_c_prints_one_stderr_line_and_nothing_on_stdout_in_both_metric_follows(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    values, latest = _Client([_batch()]), _Client([_batch()])

    with pytest.raises(KeyboardInterrupt):
        run_metric_follow(
            values,  # type: ignore[arg-type]
            query=MetricQuery(name="m"),
            sources=_SOURCES,
            formatter=MetricLineFormatter(follow=True),
            since="a",
            sleep=_interrupt,
        )
    first = capsys.readouterr()
    with pytest.raises(KeyboardInterrupt):
        run_latest_follow(
            latest,  # type: ignore[arg-type]
            statement=SqlStatement(sql="SELECT 1", params={}),
            formatter=MetricLineFormatter(),
            window="5m",
            interval=10,
            table=False,
            tty=False,
            sleep=_interrupt,
        )
    second = capsys.readouterr()

    for captured in (first, second):
        assert captured.err == "\n^C received, exiting...\n"
        assert "^C" not in captured.out
    assert values.closed
    assert latest.closed


def _desc(*stamps: str) -> RowSet:
    """Rows newest first, as the capped query returns them."""
    return _batch(*((f"t{i}", "h", "s", "m", "gauge", "1", i, ts) for i, ts in enumerate(stamps)))


def _count(total: int) -> RowSet:
    return RowSet(columns=(ColumnMeta(name="c", ch_type=""),), rows=((total,),), row_count=1)


def test_capped_follow_prints_oldest_first_and_jumps_the_cursor(
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = _Client([_desc("c", "b"), _count(7), _batch()])
    naps: list[float] = []

    with pytest.raises(_Stop):
        run_metric_follow(
            client,  # type: ignore[arg-type]
            query=MetricQuery(name=""),
            sources=_SOURCES,
            formatter=MetricLineFormatter(follow=True),
            since="a",
            poll_interval=3,
            max_per_poll=2,
            sleep=naps.append,
        )

    poll, count, again = client.statements[:3]
    assert poll.params["limit"] == 2
    assert "ORDER BY ts DESC" in poll.sql
    assert count.params["since"] == "a"
    assert again.params["since"] == "c"
    assert naps == [3, 3]
    captured = capsys.readouterr()
    assert captured.out.index("t1") < captured.out.index("t0")
    assert "… 5 more rows not shown (narrow with --host/--service/--kind" in captured.err


def test_capped_follow_skips_the_count_when_the_poll_is_under_the_cap(
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = _Client([_desc("b"), _batch()])

    with pytest.raises(_Stop):
        run_metric_follow(
            client,  # type: ignore[arg-type]
            query=MetricQuery(name=""),
            sources=_SOURCES,
            formatter=MetricLineFormatter(follow=True),
            since="a",
            max_per_poll=2,
            sleep=lambda _s: None,
        )

    assert all(not st.sql.startswith("SELECT count()") for st in client.statements)
    assert "more rows" not in capsys.readouterr().err


def test_capped_follow_reports_a_capped_count(capsys: pytest.CaptureFixture[str]) -> None:
    client = _Client([_desc("c", "b"), _count(100001), _batch()])

    with pytest.raises(_Stop):
        run_metric_follow(
            client,  # type: ignore[arg-type]
            query=MetricQuery(name=""),
            sources=_SOURCES,
            formatter=MetricLineFormatter(follow=True),
            since="a",
            max_per_poll=2,
            sleep=lambda _s: None,
        )

    assert "… 100000+ more rows not shown" in capsys.readouterr().err


class _Clock:
    """Fake clock: each query advances it by the next duration."""

    def __init__(self, durations: list[float]) -> None:
        self.now = 0.0
        self.durations = durations

    def __call__(self) -> float:
        return self.now


class _LatestClient(_Client):
    def __init__(self, batches: list[RowSet], clock: _Clock) -> None:
        super().__init__(batches)
        self.clock = clock

    def execute(self, statement: SqlStatement) -> RowSet:
        rows = super().execute(statement)
        self.clock.now += self.clock.durations.pop(0)
        return rows


def _latest(
    client: _Client,
    clock: _Clock,
    naps: list[float],
    *,
    tty: bool,
    table: bool = True,
    clears: list[int] | None = None,
) -> None:
    with pytest.raises(_Stop):
        run_latest_follow(
            client,  # type: ignore[arg-type]
            statement=SqlStatement(sql="SELECT 1", params={}),
            formatter=MetricLineFormatter(),
            window="5m",
            interval=10,
            table=table,
            tty=tty,
            sleep=naps.append,
            clock=clock,
            clear=lambda: clears.append(1) if clears is not None else None,
        )
    assert client.closed


def test_latest_follow_prints_header_led_blocks_when_piped(
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _Clock([2.0, 4.0])
    client = _LatestClient([_desc("b"), _desc("c", "b")], clock)
    naps: list[float] = []

    _latest(client, clock, naps, tty=False)

    out = capsys.readouterr().out
    heads = [line for line in out.splitlines() if line.startswith("updated ")]
    assert len(heads) == 2
    assert heads[0].endswith(" UTC, 1 series, window 5m")
    assert heads[1].endswith(" UTC, 2 series, window 5m")
    assert "\n\nupdated " in out
    assert out.startswith("updated ")
    assert naps == [8.0, 6.0]


def test_latest_follow_clears_the_screen_on_a_terminal(capsys: pytest.CaptureFixture[str]) -> None:
    clock = _Clock([1.0, 1.0])
    client = _LatestClient([_desc("b"), _desc("b")], clock)
    clears: list[int] = []

    _latest(client, clock, [], tty=True, clears=clears)

    out = capsys.readouterr().out
    assert len(clears) == 2
    assert "\n\n" not in out


def test_latest_follow_structured_output_has_no_header_or_clearing(
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _Clock([1.0, 1.0])
    client = _LatestClient([_desc("b"), _desc("b")], clock)
    clears: list[int] = []

    _latest(client, clock, [], tty=True, table=False, clears=clears)

    assert clears == []
    assert "updated " not in capsys.readouterr().out


def test_latest_follow_never_waits_a_negative_time_and_marks_slow_queries(
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _Clock([SLOW_QUERY_S + 5, 1.0])
    client = _LatestClient([_desc("b"), _desc("b")], clock)
    naps: list[float] = []

    _latest(client, clock, naps, tty=False)

    assert naps[0] == 0.0
    assert "***** query slow: 15s *****" in capsys.readouterr().err


def test_latest_follow_closes_the_client_on_ctrl_c() -> None:
    clock = _Clock([1.0])
    client = _LatestClient([_desc("b")], clock)

    def interrupt(_seconds: float) -> None:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run_latest_follow(
            client,  # type: ignore[arg-type]
            statement=SqlStatement(sql="SELECT 1", params={}),
            formatter=MetricLineFormatter(),
            window="5m",
            interval=10,
            tty=False,
            sleep=interrupt,
            clock=clock,
        )

    assert client.closed
