"""Spelling hints on unknown column, function and table errors."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from clickhouse_tool.core.client.hints import HintingClient, attach_hints
from clickhouse_tool.core.errors import ClickhouseToolError, ConfigError, SchemaError
from clickhouse_tool.core.models import RowSet, SqlStatement

pytestmark = pytest.mark.unit

_COLUMN_MSG = "Code: 47.\nDB::Exception: Unknown expression identifier `TimeUnixx` in scope x."
_FUNCTION_MSG = "Function with name `nowx` does not exist. In scope SELECT nowx()"
_TABLE_MSG = "Unknown table expression identifier 'otel.otel_logz' in scope SELECT 1"


class _Lookup:
    """Records lookup statements and answers with fixed names."""

    def __init__(self, names: list[str]) -> None:
        self.names = names
        self.seen: list[SqlStatement] = []

    def __call__(self, statement: SqlStatement) -> RowSet:
        self.seen.append(statement)
        rows = tuple((name,) for name in self.names)
        return RowSet(columns=(), rows=rows, row_count=len(rows))


def test_column_error_looks_in_system_columns_of_the_from_table() -> None:
    lookup = _Lookup(["TimeUnix", "StartTimeUnix", "Value"])
    error = SchemaError(_COLUMN_MSG, code=47)
    attach_hints(lookup, error, "SELECT TimeUnixx FROM `otel`.otel_metrics_gauge", "default")
    assert error.hints == ("TimeUnix", "StartTimeUnix")
    assert "system.columns" in lookup.seen[0].sql
    assert lookup.seen[0].params == {"db": "otel", "tbl": "otel_metrics_gauge"}
    assert lookup.seen[0].settings == {"max_execution_time": 3}


def test_function_error_looks_in_system_functions() -> None:
    lookup = _Lookup(["now", "now64", "pow", "zzz"])
    error = SchemaError(_FUNCTION_MSG, code=46)
    attach_hints(lookup, error, "SELECT nowx()", "default")
    assert error.hints == ("now", "now64")
    assert "system.functions" in lookup.seen[0].sql


def test_table_error_uses_the_named_database_or_the_default() -> None:
    lookup = _Lookup(["otel_logs", "otel_metrics_sum"])
    error = SchemaError(_TABLE_MSG, code=60)
    attach_hints(lookup, error, "SELECT 1 FROM otel.otel_logz", "default")
    assert error.hints == ("otel_logs",)
    assert lookup.seen[0].params == {"db": "otel"}
    bare = SchemaError("Table zz does not exist", code=60)
    attach_hints(lookup, bare, "SELECT 1 FROM zz", "mydb")
    assert lookup.seen[1].params == {"db": "mydb"}


def test_other_codes_and_unparsable_messages_get_no_lookup() -> None:
    lookup = _Lookup(["a"])
    attach_hints(lookup, ClickhouseToolError("x", code=159), "SELECT 1", "d")
    attach_hints(lookup, SchemaError("odd text", code=47), "SELECT 1", "d")
    attach_hints(lookup, SchemaError(_COLUMN_MSG, code=47), "SELECT 1", "d")  # no FROM
    assert lookup.seen == []


def test_a_failing_lookup_never_raises() -> None:
    def broken(_statement: SqlStatement) -> RowSet:
        raise ConfigError("boom")

    error = SchemaError(_COLUMN_MSG, code=47)
    attach_hints(broken, error, "SELECT x FROM t.u", "d")
    assert error.hints == ()


class _Inner:
    def __init__(self, error: ClickhouseToolError | None) -> None:
        self.error = error
        self.closed = False
        self.pinged = False

    def ping(self) -> None:
        self.pinged = True

    def execute(self, statement: SqlStatement) -> RowSet:
        if self.error is not None and "system." not in statement.sql:
            raise self.error
        return RowSet(columns=(), rows=(("TimeUnix",),), row_count=1)

    def stream(self, statement: SqlStatement) -> Iterator[tuple[object, ...]]:
        if self.error is not None:
            raise self.error
        yield (1,)

    def close(self) -> None:
        self.closed = True


def test_hinting_client_adds_hints_on_execute_and_stream_errors() -> None:
    sql = SqlStatement("SELECT TimeUnixx FROM otel.t")
    for call in ("execute", "stream"):
        error = SchemaError(_COLUMN_MSG, code=47)
        client = HintingClient(_Inner(error), "otel")
        with pytest.raises(SchemaError):
            if call == "execute":
                client.execute(sql)
            else:
                list(client.stream(sql))
        assert error.hints == ("TimeUnix",)


def test_hinting_client_passes_results_and_calls_through() -> None:
    inner = _Inner(None)
    client = HintingClient(inner, "otel")
    assert client.execute(SqlStatement("SELECT 1")).row_count == 1
    assert list(client.stream(SqlStatement("SELECT 1"))) == [(1,)]
    client.ping()
    client.close()
    assert inner.pinged
    assert inner.closed
