"""Tests for the start-up message shown while SSM credentials are fetched."""

from __future__ import annotations

import io
import sys
from typing import Any
from unittest.mock import patch

import pytest

from clickhouse_tool.cli import wiring
from clickhouse_tool.core.config import ResolvedProfile, SsmRef
from clickhouse_tool.core.errors import ConfigError

pytestmark = pytest.mark.unit

MESSAGE = wiring._CREDENTIALS_MESSAGE
ERASE = "\r\x1b[2K"


class _Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


class _FakeSsm:
    def __init__(self, error: Exception | None = None):
        self._error = error

    def get_parameter(self, Name: str, WithDecryption: bool) -> dict[str, Any]:  # noqa: N803
        if self._error:
            raise self._error
        return {"Parameter": {"Value": "pw"}}


def _run(
    monkeypatch: pytest.MonkeyPatch,
    profile: ResolvedProfile,
    *,
    tty: bool,
    client: _FakeSsm | None = None,
    err: io.StringIO | None = None,
) -> tuple[str, str]:
    err = err if err is not None else _Tty() if tty else io.StringIO()
    out = io.StringIO()
    monkeypatch.setattr(sys, "stderr", err)
    monkeypatch.setattr(sys, "stdout", out)
    fake = client or _FakeSsm()
    with (
        patch("clickhouse_tool.core.ssm._ssm_client", return_value=fake),
        patch.object(wiring, "make_client", return_value=object()),
    ):
        try:
            wiring.open_client(profile)
        finally:
            captured = (err.getvalue(), out.getvalue())
    return captured


def test_tty_shows_dim_message_then_erases(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    err, out = _run(monkeypatch, ResolvedProfile(password=SsmRef(ssm="/a")), tty=True)
    assert err.count(MESSAGE) == 1
    assert err.startswith("\x1b[")
    assert err.endswith(ERASE)
    assert out == ""


def test_failed_fetch_still_erases_and_error_text_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    profile = ResolvedProfile(password=SsmRef(ssm="/a"))
    err = _Tty()
    failing = _FakeSsm(RuntimeError("denied"))
    with pytest.raises(ConfigError, match=r"Failed to resolve secret\(s\) from SSM: password"):
        _run(monkeypatch, profile, tty=True, client=failing, err=err)
    assert err.getvalue().count(MESSAGE) == 1
    assert err.getvalue().endswith(ERASE)


def test_no_ssm_refs_prints_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    profile = ResolvedProfile(user="u", password="literal")  # noqa: S106
    assert _run(monkeypatch, profile, tty=True) == ("", "")


def test_not_a_tty_prints_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _run(monkeypatch, ResolvedProfile(password=SsmRef(ssm="/a")), tty=False) == ("", "")


def test_no_color_is_plain_text(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NO_COLOR", "1")
    err, _ = _run(monkeypatch, ResolvedProfile(password=SsmRef(ssm="/a")), tty=True)
    assert err == MESSAGE + ERASE
