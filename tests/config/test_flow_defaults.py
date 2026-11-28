"""Tests for the per-profile flow_delay, flow_interval and flow_slowdown keys."""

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
        '[profiles.lab]\nflow_delay = "25m"\nflow_interval = 3\nflow_slowdown = "a1"\n[profiles.cloud]\nhost = "h"\n',
    )

    lab = resolve_profile(config, "lab")
    cloud = resolve_profile(config, "cloud")

    assert (lab.flow_delay, lab.flow_interval, lab.flow_slowdown) == ("25m", 3.0, "a1")
    assert (cloud.flow_delay, cloud.flow_interval, cloud.flow_slowdown) == (None, None, None)
    assert resolve_profile(config).flow_delay is None


def test_a_fractional_interval_is_accepted(tmp_path: Path) -> None:
    config = _load(tmp_path, "[profiles.lab]\nflow_interval = 2.5\n")

    assert resolve_profile(config, "lab").flow_interval == 2.5


@pytest.mark.parametrize("value", ["a1", "1/5", "2"])
def test_slowdown_accepts_the_flag_grammar(tmp_path: Path, value: str) -> None:
    config = _load(tmp_path, f'[profiles.lab]\nflow_slowdown = "{value}"\n')

    assert resolve_profile(config, "lab").flow_slowdown == value


@pytest.mark.parametrize(
    ("line", "key"),
    [
        ('flow_delay = "soon"', "flow_delay"),
        ('flow_delay = "0h"', "flow_delay"),
        ("flow_delay = 25", "flow_delay"),
        ("flow_interval = 0", "flow_interval"),
        ("flow_interval = -1", "flow_interval"),
        ('flow_interval = "3"', "flow_interval"),
        ("flow_interval = true", "flow_interval"),
        ('flow_slowdown = "fast"', "flow_slowdown"),
        ('flow_slowdown = "a0"', "flow_slowdown"),
        ('flow_slowdown = "0.5"', "flow_slowdown"),
        ("flow_slowdown = 2", "flow_slowdown"),
    ],
)
def test_invalid_values_name_the_profile_and_the_key(tmp_path: Path, line: str, key: str) -> None:
    with pytest.raises(ConfigError) as caught:
        _load(tmp_path, f"[profiles.lab]\n{line}\n")

    assert "profiles.lab" in str(caught.value)
    assert key in str(caught.value)
