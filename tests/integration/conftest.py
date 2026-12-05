"""Fixtures for the live integration harness (``-m integration``).

Connection details come from the environment, never the config layer.
Fixtures skip cleanly when unreachable. Opt-in (``pytest -m
integration``), not part of the offline gate.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass

import pytest

from clickhouse_tool.core.client.base import ChClient


@dataclass(frozen=True)
class LiveConnection:
    host: str
    native_port: int
    http_port: int
    database: str
    user: str
    password: str
    secure: bool = False


def _live_connection() -> LiveConnection | None:
    host = os.environ.get("CLICKHOUSE_TOOL_TEST_HOST")
    user = os.environ.get("CLICKHOUSE_TOOL_TEST_USER")
    password = os.environ.get("CLICKHOUSE_TOOL_TEST_PASSWORD")
    if not host or not user or password is None:
        return None
    return LiveConnection(
        host=host,
        native_port=int(os.environ.get("CLICKHOUSE_TOOL_TEST_NATIVE_PORT", "9000")),
        http_port=int(os.environ.get("CLICKHOUSE_TOOL_TEST_HTTP_PORT", "8123")),
        database=os.environ.get("CLICKHOUSE_TOOL_TEST_DATABASE", "otel"),
        user=user,
        password=password,
    )


@pytest.fixture
def live() -> LiveConnection:
    connection = _live_connection()
    if connection is None:
        pytest.skip(
            "live connection not configured -- set CLICKHOUSE_TOOL_TEST_HOST/"
            "USER/PASSWORD to run the live integration suite"
        )
    return connection


@pytest.fixture
def native_client(live: LiveConnection) -> Iterator[ChClient]:
    from clickhouse_tool.core.client.native import NativeChClient
    from clickhouse_tool.core.errors import ClickhouseToolError

    client = NativeChClient(
        host=live.host,
        port=live.native_port,
        database=live.database,
        user=live.user,
        password=live.password,
        secure=live.secure,
    )
    try:
        client.ping()
    except ClickhouseToolError as exc:
        pytest.skip(f"server unreachable over native transport: {exc}")
    yield client
    client.close()


@pytest.fixture
def http_client(live: LiveConnection) -> Iterator[ChClient]:
    from clickhouse_tool.core.client.http import HttpChClient
    from clickhouse_tool.core.errors import ClickhouseToolError

    client = HttpChClient(
        host=live.host,
        port=live.http_port,
        database=live.database,
        user=live.user,
        password=live.password,
        secure=live.secure,
    )
    try:
        client.ping()
    except ClickhouseToolError as exc:
        pytest.skip(f"server unreachable over HTTP transport: {exc}")
    yield client
    client.close()
