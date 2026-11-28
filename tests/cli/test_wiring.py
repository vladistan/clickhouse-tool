"""Tests for the connection adapter and logs-table resolution."""

from __future__ import annotations

import pytest
from pydantic import SecretStr

from clickhouse_tool.cli.wiring import (
    ConnectionParams,
    _unwrap_credential,
    open_client,
    resolve_flow_table,
    resolve_logs_table,
    resolve_metric_sources,
)
from clickhouse_tool.core.client.factory import ClientProfile
from clickhouse_tool.core.config import ResolvedProfile, SsmRef
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.core.models import RowSet, SqlStatement
from clickhouse_tool.query.intents import MetricSource

pytestmark = pytest.mark.unit


def test_connection_params_satisfies_client_protocol_structurally() -> None:
    params = ConnectionParams(
        host="h",
        port=9000,
        transport="native",
        database="otel",
        user="u",
        password="p",  # noqa: S106 - test fixture value, never a real credential
        secure=False,
        connect_timeout=10.0,
        query_timeout=60.0,
    )
    assert isinstance(params, ClientProfile)
    assert isinstance(params.user, str)
    assert isinstance(params.connect_timeout, float)


def test_open_client_unwraps_literal_credential(monkeypatch: pytest.MonkeyPatch) -> None:
    # Constructing a real backend here would import clickhouse_driver into
    # sys.modules for the rest of the test session, breaking the "the
    # contract layer imports no driver" isolation test elsewhere in the
    # suite. Capture the narrowed params instead of building a real client.
    import clickhouse_tool.cli.wiring as wiring_module

    captured: dict[str, object] = {}
    monkeypatch.setattr(
        wiring_module, "make_client", lambda params: captured.setdefault("params", params)
    )
    profile = ResolvedProfile(user="alice", password="secret", transport="native")  # noqa: S106
    open_client(profile)
    params = captured["params"]
    assert isinstance(params, ConnectionParams)
    assert params.user == "alice"
    assert params.password == "secret"  # pragma: allowlist secret # noqa: S105


def test_unwrap_credential_raises_on_reference_that_survived_materialisation() -> None:
    with pytest.raises(ConfigError, match="unresolved secret reference"):
        _unwrap_credential(SsmRef(ssm="/x/y"), "user")


def test_open_client_defaults_absent_credentials_to_empty_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import clickhouse_tool.cli.wiring as wiring_module

    captured: dict[str, object] = {}
    monkeypatch.setattr(
        wiring_module, "make_client", lambda params: captured.setdefault("params", params)
    )
    profile = ResolvedProfile(transport="native")
    open_client(profile)
    params = captured["params"]
    assert isinstance(params, ConnectionParams)
    assert params.user == ""
    assert params.password == ""


def test_unwrap_credential_reads_secretstr_value() -> None:
    assert _unwrap_credential(SecretStr("s3cret"), "password") == "s3cret"


def test_open_client_missing_driver_raises_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    import clickhouse_tool.cli.wiring as wiring_module

    def _boom(_params: object) -> object:
        raise ImportError("no module named clickhouse_driver")

    monkeypatch.setattr(wiring_module, "make_client", _boom)
    profile = ResolvedProfile(user="a", password="b", transport="native")  # noqa: S106
    with pytest.raises(ConfigError, match=r"clickhouse-driver.*clickhouse-tool\[native\]"):
        open_client(profile)


def test_resolve_logs_table_joins_database_and_logs_table() -> None:
    profile = ResolvedProfile(database="otel", logs_table="otel_logs")
    assert resolve_logs_table(profile) == "otel.otel_logs"


def test_resolve_logs_table_rejects_malformed_identifier() -> None:
    profile = ResolvedProfile(database="ot el", logs_table="otel_logs")
    with pytest.raises(ConfigError):
        resolve_logs_table(profile)


def test_resolve_flow_table_defaults_to_the_flowlogs_database() -> None:
    assert resolve_flow_table(ResolvedProfile(database="otel")) == "flowlogs.flow_log"


def test_resolve_flow_table_takes_a_profile_override() -> None:
    profile = ResolvedProfile(flow_table="netflow.flows_v2")
    assert resolve_flow_table(profile) == "netflow.flows_v2"


def test_resolve_flow_table_puts_a_bare_name_in_the_profile_database() -> None:
    profile = ResolvedProfile(database="otel", flow_table="flows")
    assert resolve_flow_table(profile) == "otel.flows"


@pytest.mark.parametrize("name", ["flowlogs.flow log", "a.b.c", "flowlogs.", ".flow_log"])
def test_resolve_flow_table_rejects_a_malformed_name(name: str) -> None:
    with pytest.raises(ConfigError):
        resolve_flow_table(ResolvedProfile(flow_table=name))


class _ProbeClient:
    """Answers the column probe: the sum table has no HostName."""

    def execute(self, statement: SqlStatement) -> RowSet:
        columns = ["MetricName"] if statement.params["tbl"] == "otel_metrics_sum" else ["HostName"]
        return RowSet(columns=(), rows=tuple((c,) for c in columns), row_count=len(columns))


def test_resolve_metric_sources_probes_host_name_per_table() -> None:
    profile = ResolvedProfile(database="default")
    sources = resolve_metric_sources(profile, _ProbeClient(), "all")  # type: ignore[arg-type]
    assert sources == (
        MetricSource("gauge", "default.otel_metrics_gauge", has_host=True),
        MetricSource("sum", "default.otel_metrics_sum", has_host=False),
    )


def test_resolve_metric_sources_single_kind() -> None:
    sources = resolve_metric_sources(ResolvedProfile(database="otel"), _ProbeClient(), "sum")  # type: ignore[arg-type]
    assert [s.table for s in sources] == ["otel.otel_metrics_sum"]


class _TablesClient:
    """Answers the column probe for only the named tables."""

    def __init__(self, *tables: str) -> None:
        self.tables = tables

    def execute(self, statement: SqlStatement) -> RowSet:
        rows = (("HostName",),) if statement.params["tbl"] in self.tables else ()
        return RowSet(columns=(), rows=rows, row_count=len(rows))


def test_all_kind_uses_the_gauge_table_alone_and_notes_it(
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = _TablesClient("otel_metrics_gauge")
    sources = resolve_metric_sources(ResolvedProfile(database="d"), client, "all")  # type: ignore[arg-type]
    assert [s.kind for s in sources] == ["gauge"]
    assert capsys.readouterr().err == (
        "note: no sum table in this profile; showing gauge metrics only\n"
    )


def test_all_kind_uses_the_sum_table_alone_and_notes_it(capsys: pytest.CaptureFixture[str]) -> None:
    client = _TablesClient("otel_metrics_sum")
    sources = resolve_metric_sources(ResolvedProfile(database="d"), client, "all")  # type: ignore[arg-type]
    assert [s.kind for s in sources] == ["sum"]
    assert "no gauge table" in capsys.readouterr().err


def test_all_kind_is_silent_when_both_tables_exist(capsys: pytest.CaptureFixture[str]) -> None:
    client = _TablesClient("otel_metrics_gauge", "otel_metrics_sum")
    sources = resolve_metric_sources(ResolvedProfile(database="d"), client, "all")  # type: ignore[arg-type]
    assert [s.kind for s in sources] == ["gauge", "sum"]
    assert capsys.readouterr().err == ""


def test_explicit_kind_keeps_a_missing_table(capsys: pytest.CaptureFixture[str]) -> None:
    sources = resolve_metric_sources(
        ResolvedProfile(database="d"),
        _TablesClient("otel_metrics_gauge"),  # type: ignore[arg-type]
        "sum",
    )
    assert [(s.kind, s.has_host) for s in sources] == [("sum", False)]
    assert capsys.readouterr().err == ""


def test_all_kind_with_no_tables_keeps_both_sources() -> None:
    sources = resolve_metric_sources(ResolvedProfile(database="d"), _TablesClient(), "all")  # type: ignore[arg-type]
    assert [s.kind for s in sources] == ["gauge", "sum"]


def test_resolve_metric_sources_rejects_an_unknown_kind() -> None:
    with pytest.raises(ConfigError, match="unknown --kind"):
        resolve_metric_sources(ResolvedProfile(), _ProbeClient(), "histogram")  # type: ignore[arg-type]
