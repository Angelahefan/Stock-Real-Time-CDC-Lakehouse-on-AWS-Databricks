"""Typed configuration loader/validator for config/asx_index.json.

Phase 1: this module is real and tested. It enforces the Phase 1 §3.1 contract
and fails fast on invalid configuration. No secrets are read from the JSON
file — Kafka bootstrap / credentials come from the environment.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

REQUIRED_KEYS = {
    "symbol": str,
    "interval": str,
    "timezone": str,
    "session_start": str,
    "session_end": str,
    "kafka_topic": str,
    "catalog": str,
    "schemas": dict,
    "dedup_keys": list,
    "volume_null_policy": str,
    "streaming_lateness_minutes": int,
    "automatic_late_processing_hours": int,
    "historical_backfill_enabled": bool,
}

SUPPORTED_INTERVALS = {"5m"}
SUPPORTED_VOLUME_NULL_POLICIES = {"preserve_null"}
SCHEMA_KEYS = {"bronze", "silver", "gold", "ops"}
_SESSION_TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")


class ConfigError(ValueError):
    """Raised when configuration is missing, mistyped, or out of range."""


def _is_int_not_bool(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def load_config(path: str | Path) -> dict:
    """Load and validate config/asx_index.json. Returns the validated dict."""
    path = Path(path)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigError(f"Config file not found: {path}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Config file is not valid JSON: {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("Config must be a JSON object")
    return validate_config(raw)


def validate_config(raw: dict) -> dict:
    """Validate an already-loaded config dict. Returns it unchanged."""
    for key, expected in REQUIRED_KEYS.items():
        if key not in raw:
            raise ConfigError(f"Missing required config key: {key}")
        value = raw[key]
        if expected is int:
            if not _is_int_not_bool(value):
                raise ConfigError(
                    f"Config key {key!r} must be an integer, got {type(value).__name__}"
                )
        elif expected is bool:
            if not isinstance(value, bool):
                raise ConfigError(
                    f"Config key {key!r} must be a boolean, got {type(value).__name__}"
                )
        elif not isinstance(value, expected):
            raise ConfigError(
                f"Config key {key!r} must be {expected.__name__}, "
                f"got {type(value).__name__}"
            )

    if raw["interval"] not in SUPPORTED_INTERVALS:
        raise ConfigError(f"Unsupported interval: {raw['interval']!r}")
    if raw["volume_null_policy"] not in SUPPORTED_VOLUME_NULL_POLICIES:
        raise ConfigError(
            f"Unsupported volume_null_policy: {raw['volume_null_policy']!r}"
        )
    for key in ("session_start", "session_end"):
        if not _SESSION_TIME_RE.match(raw[key]):
            raise ConfigError(f"Invalid session time {key}={raw[key]!r}, expected HH:MM")
    if raw["session_start"] >= raw["session_end"]:
        raise ConfigError("session_start must be earlier than session_end")

    try:
        import zoneinfo

        zoneinfo.ZoneInfo(raw["timezone"])
    except Exception as exc:
        raise ConfigError(f"Invalid timezone: {raw['timezone']!r}") from exc

    schemas = raw["schemas"]
    if set(schemas) != SCHEMA_KEYS:
        raise ConfigError(f"schemas must contain exactly {sorted(SCHEMA_KEYS)}")
    if any(not isinstance(v, str) or not v for v in schemas.values()):
        raise ConfigError("schema names must be non-empty strings")
    if not raw["dedup_keys"] or any(
        not isinstance(k, str) or not k for k in raw["dedup_keys"]
    ):
        raise ConfigError("dedup_keys must be a non-empty list of strings")

    classification_minutes = raw["streaming_lateness_minutes"]
    automatic_minutes = raw["automatic_late_processing_hours"] * 60
    if classification_minutes <= 0:
        raise ConfigError("streaming_lateness_minutes must be a positive integer")
    if raw["automatic_late_processing_hours"] <= 0:
        raise ConfigError("automatic_late_processing_hours must be a positive integer")
    if automatic_minutes <= classification_minutes:
        raise ConfigError(
            "automatic_late_processing_hours (converted to minutes) must be "
            "strictly greater than streaming_lateness_minutes"
        )
    return raw
