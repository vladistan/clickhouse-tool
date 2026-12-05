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


@pytest.mark.parametrize("prefix", ["log", "flow"])
def test_buffer_keys_are_read_for_logs_and_flows(tmp_path: Path, prefix: str) -> None:
    keys = {"buffer_rows": 5000, "max_lag": 0, "fetch_slice": 3, "buffer": 60}
    body = "".join(f"{prefix}_{name} = {value}\n" for name, value in keys.items())

    lab = resolve_profile(_load(tmp_path, f"[profiles.lab]\n{body}"), "lab")

    assert {name: getattr(lab, f"{prefix}_{name}") for name in keys} == keys


@pytest.mark.parametrize("prefix", ["log", "flow"])
@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("buffer_rows", "99"),
        ("buffer_rows", "100.5"),
        ("buffer_rows", "true"),
        ("max_lag", "2"),
        ("max_lag", '"120"'),
        ("fetch_slice", "0"),
        ("fetch_slice", "1.5"),
        ("buffer", "4"),
        ("buffer", '"60"'),
    ],
)
def test_invalid_buffer_keys_are_rejected(
    tmp_path: Path, prefix: str, name: str, value: str
) -> None:
    with pytest.raises(ConfigError, match=f"{prefix}_{name}"):
        _load(tmp_path, f"[profiles.lab]\n{prefix}_{name} = {value}\n")
