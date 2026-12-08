"""Real tests for config/asx_index.json loader/validator (Phase 1 §3.1)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from asx_index.config import ConfigError, load_config, validate_config

CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "asx_index.json"


def _valid() -> dict:
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def test_valid_config_loads() -> None:
    cfg = load_config(CONFIG_PATH)
    assert cfg["symbol"] == "^AXJO"
    assert cfg["interval"] == "5m"
    assert cfg["timezone"] == "Australia/Sydney"
    assert cfg["streaming_lateness_minutes"] == 30
    assert cfg["automatic_late_processing_hours"] == 24
    assert cfg["historical_backfill_enabled"] is True
    assert cfg["volume_null_policy"] == "preserve_null"
    assert cfg["dedup_keys"] == ["symbol", "bar_ts"]


def test_missing_key() -> None:
    cfg = _valid()
    del cfg["kafka_topic"]
    with pytest.raises(ConfigError, match="Missing required config key"):
        validate_config(cfg)


def test_negative_threshold() -> None:
    cfg = _valid()
    cfg["streaming_lateness_minutes"] = -1
    with pytest.raises(ConfigError, match="positive integer"):
        validate_config(cfg)


def test_zero_threshold() -> None:
    cfg = _valid()
    cfg["automatic_late_processing_hours"] = 0
    with pytest.raises(ConfigError, match="positive integer"):
        validate_config(cfg)


def test_boolean_as_int_threshold() -> None:
    cfg = _valid()
    cfg["streaming_lateness_minutes"] = True
    with pytest.raises(ConfigError, match="must be an integer"):
        validate_config(cfg)


def test_automatic_window_not_greater_than_classification() -> None:
    cfg = _valid()
    # 1h = 60 min is NOT strictly greater than a 60-minute classification window.
    cfg["automatic_late_processing_hours"] = 1
    cfg["streaming_lateness_minutes"] = 60
    with pytest.raises(ConfigError, match="strictly greater"):
        validate_config(cfg)


def test_malformed_timezone() -> None:
    cfg = _valid()
    cfg["timezone"] = "Not/AZone"
    with pytest.raises(ConfigError, match="Invalid timezone"):
        validate_config(cfg)


def test_non_boolean_backfill_flag() -> None:
    cfg = _valid()
    cfg["historical_backfill_enabled"] = "yes"
    with pytest.raises(ConfigError, match="must be a boolean"):
        validate_config(cfg)


def test_invalid_interval() -> None:
    cfg = _valid()
    cfg["interval"] = "1h"
    with pytest.raises(ConfigError, match="Unsupported interval"):
        validate_config(cfg)


def test_config_has_no_bootstrap_secret() -> None:
    raw = CONFIG_PATH.read_text(encoding="utf-8")
    assert "bootstrap" not in raw.lower()
    assert "localhost" not in raw
