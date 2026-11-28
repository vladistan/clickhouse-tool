"""Flow follow pages one loaded_at second by start time without losing or repeating a row."""

from __future__ import annotations

import contextlib
from typing import cast

from clickhouse_tool.cli.runner import run_follow
from clickhouse_tool.core.models import ColumnMeta, RowSet, SqlStatement
from clickhouse_tool.query.builder import build_flows_since
from clickhouse_tool.query.intents import FlowQuery

_COLUMNS = ("ts", "srcaddr", "__cursor_ins", "__cursor_start", "__cursor_tie")
_LOADED = "2026-01-01 10:50:00"
_STARTS = (
    "10:45:07",
    "10:44:02",
    "10:45:01",
    "10:44:59",
    "10:44:02",
    "10:46:00",
    "10:44:30",
    "10:45:30",
)


class _Stop(Exception):
    pass


class _PagedClient:
    """Answers each poll the way the SQL would: rows past the cursor, ordered, one page."""

    def __init__(self, page: int) -> None:
        self.page = page
        # row id doubles as the tie; the two 10:44:02 rows differ only by it
        self.table = [(_LOADED, f"2026-01-01 {start}", i) for i, start in enumerate(_STARTS)]
        self.polls = 0

    def close(self) -> None:
        pass

    def execute(self, statement: SqlStatement) -> RowSet:
        self.polls += 1
        p = statement.params
        after = (str(p["since_ins"]), str(p["since_start"]), int(str(p["since_tie"])))
        due = sorted(row for row in self.table if row > after)[: self.page]
        if self.polls > 1 and not due:
            raise _Stop
        rows = tuple((s[11:], f"203.0.113.{tie}", ld, s, str(tie)) for ld, s, tie in due)
        columns = tuple(ColumnMeta(name=name, ch_type="") for name in _COLUMNS)
        return RowSet(columns=columns, rows=rows, row_count=len(rows))


class _Recorder:
    streaming = False

    def __init__(self) -> None:
        self.rows: list[tuple[object, ...]] = []

    def format(self, rows: RowSet) -> list[str]:
        self.rows.extend(rows.rows)
        return []

    def format_stream(self, blocks: object) -> list[str]:  # pragma: no cover
        return []


def test_a_shared_loaded_at_second_comes_out_by_start_time_across_pages() -> None:
    client = _PagedClient(page=3)
    recorder = _Recorder()
    query = FlowQuery()

    with contextlib.suppress(_Stop):
        run_follow(
            client,  # type: ignore[arg-type]
            formatter=recorder,  # type: ignore[arg-type]
            since=("2026-01-01 00:00:00", "1970-01-01 00:00:00", "0"),
            poll_interval=0.0,
            sleep=lambda seconds: None,
            clock=lambda: 0.0,
            build_poll=lambda at: build_flows_since(query, "t", (at[0], at[1], at[2])),
        )

    rows = cast("list[tuple[str, ...]]", recorder.rows)  # the fake client only emits strings
    starts = [row[0] for row in rows]
    assert starts == sorted(starts)
    assert sorted(row[1] for row in rows) == sorted(f"203.0.113.{i}" for i in range(8))
    assert len(recorder.rows) == 8
    assert client.polls == 4
