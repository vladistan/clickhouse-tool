"""Tests for the per-profile log_delay, log_interval and log_slowdown keys."""

from __future__ import annotations

from pathlib import Path

import pytest

from clickhouse_tool.core.config import load_layers, resolve_profile
from clickhouse_tool.core.errors import ConfigError

pytestmark = pytest.mark.unit


def _load(tmp_path: Path, body: str):  # type: ignore[no-untyped-def]
    user_file = tmp_path / "user.toml"
    user_file.write_text(body)
    return load_layers(project_path=tmp_path / "p.toml", user_path=user_file)


def test_keys_default_to_none_and_are_read_per_profile(tmp_path: Path) -> None:
    config = _load(
        tmp_path,
        '[profiles.lab]\nlog_delay = "1m"\nlog_interval = 60\nlog_slowdown = "a1"\n'
        '[profiles.cloud]\nhost = "h"\n',
    )

    lab = resolve_profile(config, "lab")
    cloud = resolve_profile(config, "cloud")

    assert (lab.log_delay, lab.log_interval, lab.log_slowdown) == ("1m", 60.0, "a1")
    assert (cloud.log_delay, cloud.log_interval, cloud.log_slowdown) == (None, None, None)


@pytest.mark.parametrize("value", ["a1", "1/5", "2"])
def test_slowdown_accepts_the_flag_grammar(tmp_path: Path, value: str) -> None:
    config = _load(tmp_path, f'[profiles.lab]\nlog_slowdown = "{value}"\n')

    assert resolve_profile(config, "lab").log_slowdown == value


@pytest.mark.parametrize(
    ("line", "key"),
    [
        ('log_delay = "soon"', "log_delay"),
        ('log_delay = "0h"', "log_delay"),
        ("log_delay = 1", "log_delay"),
        ("log_interval = 0", "log_interval"),
        ("log_interval = -1", "log_interval"),
        ('log_interval = "3"', "log_interval"),
        ("log_interval = true", "log_interval"),
        ('log_slowdown = "fast"', "log_slowdown"),
        ('log_slowdown = "a0"', "log_slowdown"),
        ('log_slowdown = "0.5"', "log_slowdown"),
        ("log_slowdown = 2", "log_slowdown"),
    ],
)
def test_invalid_values_name_the_profile_and_the_key(tmp_path: Path, line: str, key: str) -> None:
    with pytest.raises(ConfigError) as caught:
        _load(tmp_path, f"[profiles.lab]\n{line}\n")

    assert "profiles.lab" in str(caught.value)
    assert key in str(caught.value)
