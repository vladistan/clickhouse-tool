"""``--help`` keeps the bracketed default text that Rich markup used to eat."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli.main import app

runner = CliRunner()


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        (
            ["logs"],
            (
                "(default: 2h)",
                "(default: 4h",
                "(default 10; with --replay the profile key log_interval",
            ),
        ),
        (["flows"], ("(default: 15m)", "(default: table)", "(default 10;")),
        (["metrics", "values"], ("(default: 2h)",)),
    ],
)
def test_help_shows_default_text(
    monkeypatch: pytest.MonkeyPatch, command: list[str], expected: tuple[str, ...]
) -> None:
    monkeypatch.setenv("COLUMNS", "200")
    monkeypatch.setenv("TERMINAL_WIDTH", "200")
    result = runner.invoke(app, [*command, "--help"])
    assert result.exit_code == 0
    for text in expected:
        assert text in result.output
