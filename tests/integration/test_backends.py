"""Live integration harness: both backends against the real pilot.

Run with: ``uv run pytest -m integration``

Assertions check shape and invariants only -- never exact row counts or
message content, since the pilot is live data with a TTL change coming.
"""

from __future__ import annotations

from collections.abc import Generator
from typing import cast

import pytest

from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.models import SqlStatement

pytestmark = pytest.mark.integration


def test_native_ping_execute_stream_close(native_client: ChClient) -> None:
    native_client.ping()

    rowset = native_client.execute(SqlStatement(sql="SELECT 1 AS one"))
    assert rowset.row_count >= 1
    assert rowset.columns[0].name == "one"

    rows = list(native_client.stream(SqlStatement(sql="SELECT number FROM system.numbers LIMIT 5")))
    assert len(rows) == 5


def test_http_ping_execute_stream_close(http_client: ChClient) -> None:
    http_client.ping()

    rowset = http_client.execute(SqlStatement(sql="SELECT 1 AS one"))
    assert rowset.row_count >= 1
    assert rowset.columns[0].name == "one"

    rows = list(http_client.stream(SqlStatement(sql="SELECT number FROM system.numbers LIMIT 5")))
    assert len(rows) == 5


def test_first_row_observable_before_native_stream_completes(native_client: ChClient) -> None:
    # Both adapters return generators; the test closes one to prove early abandonment is safe.
    stream = cast(
        "Generator[tuple[object, ...], None, None]",
        native_client.stream(SqlStatement(sql="SELECT number FROM system.numbers LIMIT 1000000")),
    )
    first = next(stream)
    assert isinstance(first, tuple)
    stream.close()


def test_first_row_observable_before_http_stream_completes(http_client: ChClient) -> None:
    stream = cast(
        "Generator[tuple[object, ...], None, None]",
        http_client.stream(SqlStatement(sql="SELECT number FROM system.numbers LIMIT 1000000")),
    )
    first = next(stream)
    assert isinstance(first, tuple)
    stream.close()
