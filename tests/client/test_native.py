"""Tests for NativeChClient."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from typing import Any, cast

import pytest

from clickhouse_tool.core.errors import ConnectionFailed, SchemaError
from clickhouse_tool.core.models import SqlStatement

pytestmark = pytest.mark.unit


class FakeDriverClient:
    """Stand-in for ``clickhouse_driver.Client``."""

    def __init__(self, **kwargs: object) -> None:
        self.kwargs = kwargs
        self.disconnected = False
        self.executed: list[str] = []
        self.executed_iter: list[str] = []

    def execute(
        self,
        sql: str,
        params: object = None,
        with_column_types: bool = False,
        settings: object = None,
        query_id: str | None = None,
    ) -> Any:
        self.executed.append(sql)
        if sql == "RAISE_CODED":
            from clickhouse_driver.errors import ServerException

            raise ServerException("Code: 60. Table not found", code=60)
        if sql == "RAISE_UNCODED":
            from clickhouse_driver.errors import NetworkError

            raise NetworkError("connection refused")
        if with_column_types:
            return [(1, "a"), (2, "b")], [("id", "UInt32"), ("name", "String")]
        return [(1,), (2,)]

    def execute_iter(
        self,
        sql: str,
        params: object = None,
        with_column_types: bool = False,
        **kwargs: object,
    ) -> Iterator[object]:
        self.executed_iter.append(sql)
        if sql == "MALFORMED_HEADER":

            def malformed() -> Iterator[object]:
                yield "not-a-header"

            return malformed()
        if sql == "RAISE_MID_STREAM":

            def mid_stream_failure() -> Iterator[object]:
                yield [("id", "UInt32")]
                from clickhouse_driver.errors import ServerException

                raise ServerException("Code: 159. Timeout", code=159)

            return mid_stream_failure()
        if sql == "EMPTY":

            def empty() -> Iterator[object]:
                return
                yield  # pragma: no cover

            return empty()

        def rows() -> Iterator[object]:
            yield [("id", "UInt32")]
            yield (1,)
            yield (2,)

        return rows()

    def disconnect(self) -> None:
        self.disconnected = True


@pytest.fixture
def fake_client(monkeypatch: pytest.MonkeyPatch) -> FakeDriverClient:
    import clickhouse_driver

    holder: dict[str, FakeDriverClient] = {}

    def fake_ctor(**kwargs: object) -> FakeDriverClient:
        client = FakeDriverClient(**kwargs)
        holder["client"] = client
        return client

    monkeypatch.setattr(clickhouse_driver, "Client", fake_ctor)
    from clickhouse_tool.core.client.native import NativeChClient

    NativeChClient(
        host="ch.example",
        port=9000,
        database="otel",
        user="ch_tool",
        password="secret",  # noqa: S106 - test fixture value  # pragma: allowlist secret
    )
    return holder["client"]


def _client(fake_client: FakeDriverClient) -> Any:
    from clickhouse_tool.core.client.native import NativeChClient

    instance = NativeChClient.__new__(NativeChClient)
    instance._client = cast("Any", fake_client)  # the fake only mimics the driver client
    return instance


def test_native_client_not_imported_at_module_scope() -> None:
    sys.modules.pop("clickhouse_driver", None)
    import clickhouse_tool.core.client.native  # noqa: F401

    assert "clickhouse_driver" not in sys.modules


def test_execute_returns_rowset_with_column_metadata(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    rowset = client.execute(SqlStatement(sql="SELECT id, name FROM t"))
    assert [c.name for c in rowset.columns] == ["id", "name"]
    assert rowset.rows == ((1, "a"), (2, "b"))
    assert rowset.row_count == 2


def test_execute_escapes_literal_percent_signs_but_not_placeholders(
    fake_client: FakeDriverClient,
) -> None:
    client = _client(fake_client)
    client.execute(
        SqlStatement(
            sql="SELECT formatDateTime(Timestamp, '%Y-%m-%d') FROM t WHERE x = %(x)s",
            params={"x": "v"},
        )
    )
    assert fake_client.executed == [
        "SELECT formatDateTime(Timestamp, '%%Y-%%m-%%d') FROM t WHERE x = %(x)s"
    ]


def test_stream_escapes_literal_percent_signs(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    list(client.stream(SqlStatement(sql="SELECT '%Y' FROM t")))
    assert fake_client.executed_iter == ["SELECT '%%Y' FROM t"]


def test_execute_translates_coded_server_error(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    with pytest.raises(SchemaError):
        client.execute(SqlStatement(sql="RAISE_CODED"))


def test_execute_translates_uncoded_transport_error(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    with pytest.raises(ConnectionFailed):
        client.execute(SqlStatement(sql="RAISE_UNCODED"))


def test_stream_never_surfaces_column_header_as_a_row(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    rows = list(client.stream(SqlStatement(sql="SELECT id FROM t")))
    assert rows == [(1,), (2,)]


def test_stream_raises_schema_error_on_malformed_first_item(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    with pytest.raises(SchemaError):
        list(client.stream(SqlStatement(sql="MALFORMED_HEADER")))


def test_stream_translates_mid_stream_failure(fake_client: FakeDriverClient) -> None:
    from clickhouse_tool.core.errors import QueryTimeout

    client = _client(fake_client)
    with pytest.raises(QueryTimeout):
        list(client.stream(SqlStatement(sql="RAISE_MID_STREAM")))


def test_stream_empty_result_yields_nothing(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    assert list(client.stream(SqlStatement(sql="EMPTY"))) == []


def test_stream_disconnects_on_early_abandonment(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    gen = client.stream(SqlStatement(sql="SELECT id FROM t"))
    next(gen)
    gen.close()
    assert fake_client.disconnected is True


def test_close_disconnects(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    client.close()
    assert fake_client.disconnected is True


def test_default_settings_carry_no_timeout(fake_client: FakeDriverClient) -> None:
    assert fake_client.kwargs["settings"] == {"readonly": 2}


def test_configured_query_timeout_reaches_driver_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    import clickhouse_driver

    holder: dict[str, FakeDriverClient] = {}

    def fake_ctor(**kwargs: object) -> FakeDriverClient:
        client = FakeDriverClient(**kwargs)
        holder["client"] = client
        return client

    monkeypatch.setattr(clickhouse_driver, "Client", fake_ctor)
    from clickhouse_tool.core.client.native import NativeChClient

    NativeChClient(
        host="ch.example",
        port=9000,
        database="otel",
        user="ch_tool",
        password="secret",  # noqa: S106 - test fixture value  # pragma: allowlist secret
        query_timeout=45.0,
    )
    assert holder["client"].kwargs["settings"] == {"readonly": 2, "max_execution_time": 45.0}


def test_build_query_settings_omits_timeout_when_unset() -> None:
    from clickhouse_tool.core.client.native import build_query_settings

    assert build_query_settings(None) == {"readonly": 2}


def test_build_query_settings_carries_configured_timeout() -> None:
    from clickhouse_tool.core.client.native import build_query_settings

    assert build_query_settings(30.0) == {"readonly": 2, "max_execution_time": 30.0}


def test_stream_exposes_column_names_from_the_header(fake_client: FakeDriverClient) -> None:
    client = _client(fake_client)
    assert client.stream_columns is None
    list(client.stream(SqlStatement(sql="SELECT id FROM t")))
    assert client.stream_columns == ("id",)


class _RecordingDriverClient(FakeDriverClient):
    """Fake that keeps the per-call settings the tool passes to the driver."""

    def __init__(self, **kwargs: object) -> None:
        super().__init__(**kwargs)
        self.call_settings: object = None
        self.call_params: object = None

    def execute(
        self,
        sql: str,
        params: object = None,
        with_column_types: bool = False,
        settings: object = None,
        query_id: str | None = None,
    ) -> Any:
        self.call_settings = settings
        self.call_params = params
        return super().execute(sql, params, with_column_types, settings, query_id)


def _recording(fake_client: FakeDriverClient) -> tuple[Any, _RecordingDriverClient]:
    recording = _RecordingDriverClient()
    client = _client(fake_client)
    client._client = recording
    return client, recording


def test_typed_placeholders_send_parameters_to_the_server(fake_client: FakeDriverClient) -> None:
    client, driver = _recording(fake_client)
    sql = "SELECT {days:UInt32} FROM {tbl:Identifier} WHERE x LIKE '%a%'"
    client.execute(
        SqlStatement(sql, {"tbl": "t", "days": "7"}, settings={"session_timezone": "UTC"})
    )
    assert driver.executed == [sql]
    assert driver.call_params == {"tbl": "t", "days": "7"}
    assert driver.call_settings == {"session_timezone": "UTC", "server_side_params": True}


def test_percent_placeholders_stay_client_side(fake_client: FakeDriverClient) -> None:
    client, driver = _recording(fake_client)
    client.execute(SqlStatement("SELECT %(x)s LIKE '%a'", {"x": "5"}))
    assert driver.executed == ["SELECT %(x)s LIKE '%%a'"]
    assert driver.call_settings is None


def test_typed_placeholder_for_an_unbound_name_stays_client_side(
    fake_client: FakeDriverClient,
) -> None:
    client, driver = _recording(fake_client)
    client.execute(SqlStatement("SELECT {other:UInt8}", {"x": "5"}))
    assert driver.call_settings is None
