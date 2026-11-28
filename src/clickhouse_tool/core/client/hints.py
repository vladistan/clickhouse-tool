"""Spelling hints for unknown column, function and table errors.

:class:`HintingClient` wraps a client. On code 47, 46 or 60 it asks
``system`` for real names and stores the closest ones on the error.
"""

from __future__ import annotations

import difflib
import re
from collections.abc import Callable, Iterator
from typing import Any

from clickhouse_tool.core import tracing
from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.errors import ClickhouseToolError
from clickhouse_tool.core.models import RowSet, SqlStatement

_COLUMN, _FUNCTION, _TABLE = 47, 46, 60
HINT_CODES = frozenset({_COLUMN, _FUNCTION, _TABLE})
LOOKUP_SECONDS = 3
_MATCHES = 3

_BAD_NAME = (
    re.compile(r"identifier `([^`]+)`"),
    re.compile(r"identifier '([^']+)'"),
    re.compile(r"name `([^`]+)`"),
    re.compile(r"Missing columns: '([^']+)'"),
    re.compile(r"Table ([\w.]+) does(?:n't| not) exist"),
)
_FROM = re.compile(r"\bFROM\s+([\w.`]+)", re.IGNORECASE)


def _lookup(code: int, name: str, sql: str, database: str) -> tuple[SqlStatement, str] | None:
    """The system query listing real names, and the name to compare, for one error."""
    settings = {"max_execution_time": LOOKUP_SECONDS}
    if code == _FUNCTION:
        return SqlStatement("SELECT name FROM system.functions", settings=settings), name
    if code == _TABLE:
        db, _, table = name.rpartition(".")
        query = "SELECT name FROM system.tables WHERE database = %(db)s"
        return SqlStatement(query, {"db": db or database}, settings=settings), table
    found = _FROM.search(sql)
    if found is None:
        return None
    db, _, table = found.group(1).replace("`", "").rpartition(".")
    query = "SELECT name FROM system.columns WHERE database = %(db)s AND table = %(tbl)s"
    params = {"db": db or database, "tbl": table}
    return SqlStatement(query, params, settings=settings), name.rpartition(".")[2]


def attach_hints(
    run: Callable[[SqlStatement], RowSet], error: ClickhouseToolError, sql: str, database: str
) -> None:
    """Set ``error.hints`` to the closest real names. Never raises."""
    try:
        if error.code not in HINT_CODES:
            return
        for pattern in _BAD_NAME:
            found = pattern.search(error.message)
            if found:
                break
        else:
            return
        plan = _lookup(error.code, found.group(1), sql, database)
        if plan is None:
            return
        statement, wanted = plan
        names = [str(row[0]) for row in run(statement).rows]
        error.hints = tuple(difflib.get_close_matches(wanted, names, n=_MATCHES))
    except Exception:
        return


class HintingClient:
    """A :class:`ChClient` that adds spelling hints to unknown-name errors."""

    def __init__(self, inner: ChClient, database: str) -> None:
        self._inner = inner
        self._database = database

    def ping(self) -> None:
        self._inner.ping()

    def execute(self, statement: SqlStatement) -> RowSet:
        with tracing.query_span(statement.sql, self._database) as query:
            try:
                result = self._inner.execute(statement)
            except ClickhouseToolError as exc:
                query.done(None, getattr(self._inner, "last_query_id", None))
                attach_hints(self._inner.execute, exc, statement.sql, self._database)
                raise
            query.done(
                result.row_count,
                getattr(self._inner, "last_query_id", None),
                getattr(self._inner, "last_read_bytes", None),
            )
            return result

    def stream(self, statement: SqlStatement) -> Iterator[tuple[Any, ...]]:
        with tracing.query_span(statement.sql, self._database) as query:
            count = 0
            try:
                for row in self._inner.stream(statement):
                    count += 1
                    yield row
            except ClickhouseToolError as exc:
                attach_hints(self._inner.execute, exc, statement.sql, self._database)
                raise
            finally:
                query.done(count)

    @property
    def stream_columns(self) -> tuple[str, ...] | None:
        """Column names of the newest streamed result, once its first row is read."""
        return getattr(self._inner, "stream_columns", None)

    def close(self) -> None:
        self._inner.close()
