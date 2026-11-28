"""Layered lookup tables: bundled examples overlaid by the user's files."""

from __future__ import annotations

from pathlib import Path

import pytest
from typer.testing import CliRunner

from clickhouse_tool.cli.main import app
from clickhouse_tool.core.errors import ConfigError
from clickhouse_tool.formatters import tables
from clickhouse_tool.formatters.flowline import (
    account_names,
    alias_address,
    ip_aliases,
    legend_names,
    port_emoji,
    vantage_points,
)

pytestmark = pytest.mark.unit

runner = CliRunner()


@pytest.fixture(autouse=True)
def _fresh() -> None:
    for function in (account_names, ip_aliases, legend_names, port_emoji, vantage_points):
        function.cache_clear()


@pytest.fixture
def tables_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "user_tables"
    folder.mkdir()
    monkeypatch.setenv(tables.TABLES_ENV, str(folder))
    return folder


def test_bundled_tables_alone_when_the_user_dir_is_empty(tables_dir: Path) -> None:
    assert port_emoji()["443"] == "📃🔒"
    assert account_names()["111122223333"] == "apps"
    assert vantage_points()["192.0.2.1"] == "🌐"
    assert alias_address("192.0.2.10") == "🍏"


def test_missing_dir_is_fine(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv(tables.TABLES_ENV, str(tmp_path / "absent"))

    assert port_emoji()["53"] == "📇"


def test_user_key_replaces_the_bundled_value(tables_dir: Path) -> None:
    (tables_dir / "port_emoji.toml").write_text('443 = "🌐"\n', encoding="utf-8")

    assert port_emoji()["443"] == "🌐"
    assert port_emoji()["80"] == "📃"


def test_user_keys_extend_every_section(tables_dir: Path) -> None:
    (tables_dir / "ip_aliases.toml").write_text(
        '[hosts]\n"203.0.113.7" = "🍏"\n[prefixes]\n"203.0.113" = "🏠"\n[names]\n"🍏" = "mine"\n',
        encoding="utf-8",
    )
    (tables_dir / "account_names.toml").write_text('[accounts]\n"999900001111" = "mine"\n')
    hosts, _, prefixes, _ = ip_aliases()

    assert hosts["203.0.113.7"] == "🍏"
    assert hosts["192.0.2.10"] == "🍏"
    assert prefixes == {"192.0.2": "🏠", "203.0.113": "🏠"}
    assert account_names() == {
        "111122223333": "apps",
        "444455556666": "data",
        "777788889999": "sandbox",
        "999900001111": "mine",
    }
    assert legend_names()["🍏"] == "mine"


def test_user_names_override_the_bundled_names(tables_dir: Path) -> None:
    (tables_dir / "vantage_points.toml").write_text('[names]\n"🔗" = "access switch"\n')

    assert legend_names()["🔗"] == "access switch"


def test_malformed_user_file_is_a_config_error_naming_the_file(tables_dir: Path) -> None:
    (tables_dir / "port_emoji.toml").write_text("443 = = x", encoding="utf-8")

    with pytest.raises(ConfigError, match=r"port_emoji\.toml: invalid TOML") as caught:
        port_emoji()

    assert "\n" not in caught.value.message
    assert caught.value.exit_code == 3


@pytest.mark.parametrize(
    ("filename", "text", "key"),
    [
        ("port_emoji.toml", '443 = "x"\n', "443"),
        ("port_emoji.toml", '443 = "❤️"\n', "443"),
        ("port_emoji.toml", '443 = "\U0001f4c3\U0001f512\U0001f4c3"\n', "443"),
        ("port_emoji.toml", "443 = 5\n", "443"),
        ("vantage_points.toml", '"192.0.2.9" = ""\n', "192.0.2.9"),
        ("ip_aliases.toml", '[cidrs]\n"198.18.0.0/15" = "ab"\n', "[cidrs] 198.18.0.0/15"),
        ("ip_aliases.toml", '[names]\n"x" = "bad"\n', "[names] x"),
    ],
)
def test_emoji_rule_violation_reports_file_and_key(
    tables_dir: Path, filename: str, text: str, key: str
) -> None:
    (tables_dir / filename).write_text(text, encoding="utf-8")

    with pytest.raises(ConfigError) as caught:
        tables.read_user(filename)

    assert str(tables_dir / filename) in caught.value.message
    assert key in caught.value.message


def test_an_emoji_named_differently_in_two_user_files_is_an_error(tables_dir: Path) -> None:
    (tables_dir / "port_emoji.toml").write_text('[names]\n"🐘" = "postgres"\n')
    (tables_dir / "ip_aliases.toml").write_text('[names]\n"🐘" = "elephant"\n')

    with pytest.raises(ConfigError, match=r"named .postgres. but ip_aliases\.toml"):
        legend_names()


def test_the_env_var_beats_the_config_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    config_dir = tmp_path / "cfg"
    (config_dir / "tables").mkdir(parents=True)
    monkeypatch.delenv(tables.TABLES_ENV)
    monkeypatch.setattr("clickhouse_tool.core.config.USER_CONFIG_PATH", config_dir / "config.toml")

    assert tables.tables_dir() == config_dir / "tables"
    monkeypatch.setenv(tables.TABLES_ENV, str(tmp_path / "other"))
    assert tables.tables_dir() == tmp_path / "other"


def test_config_tables_lists_bundled_and_user_files(tables_dir: Path) -> None:
    (tables_dir / "port_emoji.toml").write_text('443 = "🌐"\n8081 = "📃"\n[names]\n"📃" = "http"\n')
    result = runner.invoke(app, ["config", "tables"])

    assert result.exit_code == 0, result.output
    out = result.stdout
    assert f"tables dir: {tables_dir}" in out
    assert f"  user     {tables_dir / 'port_emoji.toml'}  2 entries" in out
    assert f"  user     {tables_dir / 'ip_aliases.toml'}  not present" in out
    assert out.count("  bundled  ") == 4
    assert "ip_aliases.toml" in out and "account_names.toml" in out


def test_config_tables_reports_a_bad_user_file_as_a_config_error(tables_dir: Path) -> None:
    (tables_dir / "account_names.toml").write_text("[accounts\n")
    result = runner.invoke(app, ["config", "tables"])

    assert isinstance(result.exception, ConfigError)
    assert "account_names.toml" in result.exception.message


def test_a_bare_config_command_still_shows_the_profile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr("clickhouse_tool.core.config.USER_CONFIG_PATH", tmp_path / "u.toml")
    monkeypatch.setattr("clickhouse_tool.core.config.PROJECT_CONFIG_PATH", tmp_path / "p.toml")
    result = runner.invoke(app, ["config"])

    assert result.exit_code == 0, result.output
    assert '"host"' in result.stdout
