"""The `cloudtrail` verb against a stubbed connection."""

from __future__ import annotations

import json
from itertools import pairwise
from typing import Any

import pytest
from typer.testing import CliRunner

import clickhouse_tool.cli.commands.cloudtrail as cloudtrail_module
from clickhouse_tool.cli import runner as search_runner
from clickhouse_tool.cli import wiring
from clickhouse_tool.cli.main import app
from clickhouse_tool.core.config import ResolvedProfile
from clickhouse_tool.core.errors import QueryTimeout, ServerResourceError
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement, TimeSlice
from clickhouse_tool.formatters import get_formatter

pytestmark = pytest.mark.unit

runner = CliRunner()


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> dict[str, SqlStatement]:
    seen: dict[str, SqlStatement] = {}

    def run_statement(
        _client: object, statement: SqlStatement, _formatter: object, **_k: object
    ) -> None:
        seen["statement"] = statement

    monkeypatch.setattr(wiring, "load_profile", lambda _p, **_k: ResolvedProfile())
    monkeypatch.setattr(wiring, "open_client", lambda _p, **_k: object())
    monkeypatch.setattr(wiring, "resolve_logs_table", lambda _p: "otel.otel_logs")

    def run_newest_first(_client: object, **kwargs: Any) -> None:
        piece = TimeSlice(0, 300, True, kwargs["limit"])
        seen["statement"] = kwargs["build"](piece)
        seen["bounds"] = kwargs["bounds"]

    monkeypatch.setattr(cloudtrail_module, "run_statement", run_statement)
    monkeypatch.setattr(cloudtrail_module, "run_newest_first", run_newest_first)
    return seen


def test_cloudtrail_passes_every_filter(captured: dict[str, SqlStatement]) -> None:
    result = runner.invoke(
        app,
        [
            "cloudtrail", "--instance", "i-1", "--principal", "ops", "--method", "Describe%",
            "--source", "ec2", "--errors", "--since", "6h", "-n", "5", "--no-header",
        ],
    )  # fmt: skip
    assert result.exit_code == 0, result.stdout
    params = captured["statement"].params
    assert (params["instance"], params["principal"], params["method"]) == (
        "i-1",
        "ops",
        "Describe%",
    )
    assert (params["service"], params["limit"]) == ("ec2", 5)
    assert captured["bounds"].params == {"tr_count": 6}


@pytest.mark.parametrize(
    ("arguments", "sliced"),
    [(["-t", "1h"], False), (["-t", "30m"], False), (["-t", "61m"], True), ([], True),
     (["-t", "7d", "-n", "0"], False)],
)  # fmt: skip
def test_only_a_window_over_an_hour_is_sliced(
    captured: dict[str, SqlStatement], arguments: list[str], sliced: bool
) -> None:
    result = runner.invoke(app, ["cloudtrail", *arguments])
    assert result.exit_code == 0, result.stdout
    assert ("bounds" in captured) is sliced


def test_cloudtrail_header_names_the_utc_time_column(captured: dict[str, SqlStatement]) -> None:
    result = runner.invoke(app, ["cloudtrail", "--header"])
    assert result.exit_code == 0, result.stdout
    assert "time=time (UTC)" in result.stderr
    assert "window=-24h..now" in result.stderr


def test_cloudtrail_rejects_both_window_options(captured: dict[str, SqlStatement]) -> None:
    result = runner.invoke(app, ["cloudtrail", "-t", "1h", "--since", "2h"])
    assert result.exit_code != 0


_NOW = 1_000_000_123
_DAY = 86400
_OLDEST = _NOW - 7 * _DAY
_BOUNDS = SqlStatement(sql="bounds")


def _rowset(names: list[str], rows: list[tuple[object, ...]]) -> RowSet:
    columns = tuple(ColumnMeta(name, "String") for name in names)
    return RowSet(columns=columns, rows=tuple(rows), row_count=len(rows))


class _Table:
    """Answers each slice from a list of event times; ``took`` advances the fake clock."""

    def __init__(
        self,
        stamps: list[float],
        *,
        seconds_per_hour: float = 0.0,
        longest: int | None = None,
        failures: dict[int, BaseException] | None = None,
    ) -> None:
        self.stamps = sorted(stamps, reverse=True)
        self.pieces: list[TimeSlice] = []
        self.now = 0.0
        self.closed = False
        self._rate = seconds_per_hour
        self._longest = longest
        self._failures = failures or {}

    def clock(self) -> float:
        return self.now

    def execute(self, statement: SqlStatement) -> RowSet:
        if statement.sql == "bounds":
            return _rowset(["now", "oldest"], [(_NOW, _OLDEST)])
        piece: TimeSlice = statement.params["piece"]
        self.pieces.append(piece)
        if len(self.pieces) in self._failures:
            raise self._failures[len(self.pieces)]
        if self._longest is not None and piece.end - piece.start > self._longest:
            raise QueryTimeout("too slow", code=159)
        self.now += self._rate * (piece.end - piece.start) / 3600
        found = [
            (t,)
            for t in self.stamps
            if piece.start <= t and (t <= piece.end if piece.newest else t < piece.end)
        ]
        return _rowset(["time"], found[: piece.limit])

    def close(self) -> None:
        self.closed = True


def _search(table: _Table, limit: int = 100, output: str = "json") -> None:
    search_runner.run_newest_first(
        table,  # type: ignore[arg-type]
        bounds=_BOUNDS,
        build=lambda piece: SqlStatement(sql="slice", params={"piece": piece}),
        formatter=get_formatter(output),
        limit=limit,
        query_timeout=60,
        clock=table.clock,
    )


def _times(text: str) -> list[float]:
    return [row["time"] for row in json.loads(text)]


def _single_query(stamps: list[float], limit: int) -> list[float]:
    return sorted((t for t in stamps if _OLDEST <= t <= _NOW), reverse=True)[:limit]


def _contiguous(pieces: list[TimeSlice]) -> bool:
    return all(newer.start == older.end for newer, older in pairwise(pieces))


@pytest.mark.parametrize("limit", [1, 3, 8, 100])
def test_slices_give_the_rows_of_one_query(limit: int, capsys: pytest.CaptureFixture[str]) -> None:
    probe = _Table([])
    _search(probe)
    capsys.readouterr()
    edges = [float(p.start) for p in probe.pieces]
    stamps = [*edges, *(e - 0.5 for e in edges), *(e + 0.5 for e in edges)]
    stamps += [_NOW, _NOW + 0.5, _OLDEST - 1, edges[0], edges[0]]
    table = _Table(stamps)
    _search(table, limit)
    assert _times(capsys.readouterr().out) == _single_query(stamps, limit)
    assert table.closed


def test_slices_cover_the_window_once_and_widen_while_fast() -> None:
    table = _Table([])
    _search(table)
    first, last = table.pieces[0], table.pieces[-1]
    assert (first.end, first.newest, last.start) == (_NOW, True, _OLDEST)
    assert _contiguous(table.pieces)
    assert not any(p.newest for p in table.pieces[1:])
    assert all(p.start % search_runner.MIN_SLICE_S == 0 for p in table.pieces[:-1])
    spans = [p.end - p.start for p in table.pieces]
    assert len(spans) <= 5
    assert spans[1] >= 4 * 3600


def test_the_search_stops_at_the_limit_and_asks_only_for_the_rest() -> None:
    table = _Table([_NOW - 10, _NOW - 2 * 3600, _NOW - 3 * 3600, _NOW - 3 * _DAY])
    _search(table, limit=3)
    assert [p.limit for p in table.pieces] == [3, 2]


def test_a_slow_query_stops_the_widening() -> None:
    table = _Table([], seconds_per_hour=5.0)
    _search(table)
    spans = [p.end - p.start for p in table.pieces[1:-1]]
    assert max(spans) <= 3.5 * 3600
    assert min(spans) >= 2.5 * 3600


def test_a_timed_out_slice_is_halved(capsys: pytest.CaptureFixture[str]) -> None:
    stamps = [_NOW - 5 * _DAY]
    table = _Table(stamps, longest=2 * 3600 + 600, seconds_per_hour=4.0)
    _search(table)
    assert _times(capsys.readouterr().out) == stamps
    answered = [p for p in table.pieces if p.end - p.start <= 2 * 3600 + 600]
    assert _contiguous(answered)
    assert answered[-1].start == _OLDEST


def test_a_shortest_slice_that_times_out_raises(capsys: pytest.CaptureFixture[str]) -> None:
    table = _Table([], longest=1)
    with pytest.raises(QueryTimeout):
        _search(table)
    assert len(table.pieces) <= 5
    assert table.closed
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("failure", [KeyboardInterrupt(), ServerResourceError("memory", code=241)])
def test_a_stopped_search_keeps_the_rows_found(
    failure: BaseException, capsys: pytest.CaptureFixture[str]
) -> None:
    table = _Table([_NOW - 10, _NOW - 6 * _DAY], failures={2: failure})
    with pytest.raises(type(failure)):
        _search(table)
    out, err = capsys.readouterr()
    assert _times(out) == [_NOW - 10]
    assert "incomplete result: 1 rows, complete back to " in err
    assert len(table.pieces) == 2
    assert table.closed


def test_a_streaming_format_prints_each_slice_once(capsys: pytest.CaptureFixture[str]) -> None:
    table = _Table([_NOW - 10, _NOW - 2 * 3600], failures={3: KeyboardInterrupt()})
    with pytest.raises(KeyboardInterrupt):
        _search(table, output="ndjson")
    lines = capsys.readouterr().out.splitlines()
    assert [json.loads(line)["time"] for line in lines] == [_NOW - 10, _NOW - 2 * 3600]


@pytest.mark.parametrize("output", ["table", "json", "toon"])
def test_an_empty_window_says_no_rows(output: str, capsys: pytest.CaptureFixture[str]) -> None:
    _search(_Table([]), output=output)
    out, err = capsys.readouterr()
    assert err == "no rows\n"
    if output == "json":
        assert json.loads(out) == []


def test_progress_goes_to_a_terminal_once_the_search_is_slow(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("sys.stderr.isatty", lambda: True)
    _search(_Table([], seconds_per_hour=5.0))
    assert "searched back to " in capsys.readouterr().err
