"""Parsing of raw Kafka payloads into typed OHLCV rows.

Phase 3: real implementation. Pure Python — no Spark/JVM needed, so the
decision logic is unit-testable locally.

Payload contract (Phase 2, ``serialize_bar``): JSON object with ``symbol``,
``bar_ts`` (UTC ISO-8601, ``Z`` suffix), ``open``/``high``/``low``/``close``
(finite numbers) and ``volume`` (non-negative integer or ``null``).

Validation rules (rule ids are stable — they are stored on quarantine
records in Phase 4):
- ``E_JSON_MALFORMED`` — not UTF-8 JSON
- ``E_NOT_OBJECT`` — JSON is not an object
- ``E_MISSING_FIELD`` — a required field is absent
- ``E_INVALID_SYMBOL`` — symbol empty / not a string / not the expected symbol
- ``E_INVALID_TIMESTAMP`` — bar_ts not a parseable timezone-aware ISO timestamp
- ``E_NON_FINITE_OHLC`` — OHLC missing, non-numeric, or not finite
- ``E_HIGH_LOW_ORDER`` — high < low
- ``E_OPEN_CLOSE_RANGE`` — open or close outside [low, high]
- ``E_BAR_ALIGNMENT`` — bar_ts not on a 5-minute boundary
- ``E_INVALID_VOLUME`` — volume not null, not a non-negative integer

Never fabricate values: a missing volume stays ``None``; an invalid row is
rejected with its raw payload preserved, never repaired in place.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

SYDNEY_TZ = ZoneInfo("Australia/Sydney")

RULE_JSON_MALFORMED = "E_JSON_MALFORMED"
RULE_NOT_OBJECT = "E_NOT_OBJECT"
RULE_MISSING_FIELD = "E_MISSING_FIELD"
RULE_INVALID_SYMBOL = "E_INVALID_SYMBOL"
RULE_INVALID_TIMESTAMP = "E_INVALID_TIMESTAMP"
RULE_NON_FINITE_OHLC = "E_NON_FINITE_OHLC"
RULE_HIGH_LOW_ORDER = "E_HIGH_LOW_ORDER"
RULE_OPEN_CLOSE_RANGE = "E_OPEN_CLOSE_RANGE"
RULE_BAR_ALIGNMENT = "E_BAR_ALIGNMENT"
RULE_INVALID_VOLUME = "E_INVALID_VOLUME"
RULE_INVALID_INGESTION_MODE = "E_INVALID_INGESTION_MODE"

#: Ingestion-mode marker values (Phase 5, audit M3). A replay-mode
#: record was re-published by the producer's ``--replay``; its new
#: Kafka offset is NOT authoritative — only an approved override may
#: let it supersede a newer accepted row. A missing marker means
#: "normal" (backward compatibility with pre-marker messages).
INGESTION_MODE_NORMAL = "normal"
INGESTION_MODE_REPLAY = "replay"
INGESTION_MODES = frozenset({INGESTION_MODE_NORMAL, INGESTION_MODE_REPLAY})

_REQUIRED_FIELDS = ("symbol", "bar_ts", "open", "high", "low", "close")


@dataclass(frozen=True)
class BarRecord:
    """One validated OHLCV bar. ``bar_ts`` is timezone-aware UTC."""

    symbol: str
    bar_ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int | None
    trading_date: date  # Sydney date derived from bar_ts, Australia/Sydney
    # Ingestion-mode marker (Phase 5, audit M3): "normal" or "replay".
    # Missing in the payload means "normal". It is provenance, not
    # market data, so it is excluded from the payload fingerprint.
    ingestion_mode: str = INGESTION_MODE_NORMAL

    @property
    def key(self) -> tuple[str, datetime]:
        """Business key (symbol, bar_ts)."""
        return (self.symbol, self.bar_ts)

    @property
    def values(self) -> tuple[float, float, float, float, int | None]:
        """OHLCV values, used for identical-vs-changed comparisons."""
        return (self.open, self.high, self.low, self.close, self.volume)

    def fingerprint(self) -> str:
        """Deterministic payload fingerprint (provenance, ADR-001)."""
        canonical = json.dumps(
            {
                "symbol": self.symbol,
                "bar_ts": self.bar_ts.astimezone(UTC).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "open": self.open,
                "high": self.high,
                "low": self.low,
                "close": self.close,
                "volume": self.volume,
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class QuarantineRecord:
    """A rejected payload, kept quarantine-ready (Phase 4 writes these to
    ``ops.quarantine``). The raw payload is preserved exactly."""

    raw_value: bytes
    rule_ids: tuple[str, ...]
    error_details: str
    topic: str | None = None
    partition: int | None = None
    offset: int | None = None
    kafka_timestamp: datetime | None = None

    @property
    def quarantine_id(self) -> str:
        """Deterministic id from source identity + raw payload hash."""
        digest = hashlib.sha256(self.raw_value).hexdigest()[:16]
        source = f"{self.topic}:{self.partition}:{self.offset}"
        return f"{source}:{digest}"


class BarParseError(ValueError):
    """A payload failed structural validation. ``rule_id`` is stable."""

    def __init__(self, rule_id: str, message: str) -> None:
        super().__init__(message)
        self.rule_id = rule_id
        self.message = message


def _parse_timestamp(raw: object) -> datetime:
    if not isinstance(raw, str) or not raw:
        raise BarParseError(
            RULE_INVALID_TIMESTAMP, f"bar_ts must be an ISO-8601 string, got {raw!r}"
        )
    text = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise BarParseError(
            RULE_INVALID_TIMESTAMP, f"bar_ts is not a valid ISO timestamp: {raw!r}"
        ) from exc
    if parsed.tzinfo is None:
        raise BarParseError(
            RULE_INVALID_TIMESTAMP,
            f"bar_ts must carry a timezone (UTC expected), got {raw!r}",
        )
    return parsed.astimezone(UTC)


def _parse_number(raw: object, field: str) -> float:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise BarParseError(
            RULE_NON_FINITE_OHLC, f"{field} must be a number, got {raw!r}"
        )
    value = float(raw)
    if not math.isfinite(value):
        raise BarParseError(
            RULE_NON_FINITE_OHLC, f"{field} must be finite, got {raw!r}"
        )
    return value


def _parse_volume(raw: object) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise BarParseError(
            RULE_INVALID_VOLUME, f"volume must be null or an integer, got {raw!r}"
        )
    if isinstance(raw, int):
        if raw < 0:
            raise BarParseError(
                RULE_INVALID_VOLUME, f"volume must be non-negative, got {raw!r}"
            )
        return raw
    if isinstance(raw, float) and raw.is_integer() and raw >= 0:
        return int(raw)
    raise BarParseError(
        RULE_INVALID_VOLUME, f"volume must be null or an integer, got {raw!r}"
    )


def parse_bar(
    payload: bytes | bytearray | str, *, expected_symbol: str | None = None
) -> BarRecord:
    """Parse one Kafka value (JSON) into a validated :class:`BarRecord`.

    Raises :class:`BarParseError` (with a stable ``rule_id``) on any
    malformed or invalid payload. Never fabricates values.
    """
    if isinstance(payload, (bytes, bytearray)):
        raw_bytes = bytes(payload)
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise BarParseError(
                RULE_JSON_MALFORMED, "payload is not valid UTF-8"
            ) from exc
    else:
        raw_bytes = payload.encode("utf-8")
        text = payload
    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        raise BarParseError(
            RULE_JSON_MALFORMED, f"payload is not valid JSON: {exc}"
        ) from exc
    if not isinstance(obj, dict):
        raise BarParseError(
            RULE_NOT_OBJECT, f"payload JSON must be an object, got {type(obj).__name__}"
        )
    for field in _REQUIRED_FIELDS:
        if field not in obj:
            raise BarParseError(
                RULE_MISSING_FIELD, f"missing required field: {field}"
            )
    symbol = obj["symbol"]
    if not isinstance(symbol, str) or not symbol:
        raise BarParseError(
            RULE_INVALID_SYMBOL, f"symbol must be a non-empty string, got {symbol!r}"
        )
    if expected_symbol is not None and symbol != expected_symbol:
        raise BarParseError(
            RULE_INVALID_SYMBOL,
            f"symbol {symbol!r} does not match expected {expected_symbol!r}",
        )
    ingestion_mode = obj.get("ingestion_mode", INGESTION_MODE_NORMAL)
    if not isinstance(ingestion_mode, str) or ingestion_mode not in INGESTION_MODES:
        raise BarParseError(
            RULE_INVALID_INGESTION_MODE,
            f"ingestion_mode must be 'normal' or 'replay', got {ingestion_mode!r}",
        )
    bar_ts = _parse_timestamp(obj["bar_ts"])
    open_v = _parse_number(obj["open"], "open")
    high_v = _parse_number(obj["high"], "high")
    low_v = _parse_number(obj["low"], "low")
    close_v = _parse_number(obj["close"], "close")
    if high_v < low_v:
        raise BarParseError(
            RULE_HIGH_LOW_ORDER, f"high ({high_v}) must be >= low ({low_v})"
        )
    for field, value in (("open", open_v), ("close", close_v)):
        if value < low_v or value > high_v:
            raise BarParseError(
                RULE_OPEN_CLOSE_RANGE,
                f"{field} ({value}) must be within [low, high] "
                f"[{low_v}, {high_v}]",
            )
    if (
        bar_ts.minute % 5 != 0
        or bar_ts.second != 0
        or bar_ts.microsecond != 0
    ):
        raise BarParseError(
            RULE_BAR_ALIGNMENT,
            f"bar_ts {bar_ts.isoformat()} is not on a 5-minute boundary",
        )
    volume = _parse_volume(obj.get("volume"))
    return BarRecord(
        symbol=symbol,
        bar_ts=bar_ts,
        open=open_v,
        high=high_v,
        low=low_v,
        close=close_v,
        volume=volume,
        trading_date=bar_ts.astimezone(SYDNEY_TZ).date(),
        ingestion_mode=ingestion_mode,
    )


def parse_record(
    payload: bytes | bytearray | str,
    *,
    topic: str | None = None,
    partition: int | None = None,
    offset: int | None = None,
    kafka_timestamp: datetime | None = None,
    expected_symbol: str | None = None,
) -> tuple[BarRecord | None, QuarantineRecord | None]:
    """Parse one Kafka record, returning ``(bar, None)`` on success or
    ``(None, quarantine_record)`` on failure. The raw payload is always
    preserved on the quarantine record."""
    raw_bytes = (
        bytes(payload)
        if isinstance(payload, (bytes, bytearray))
        else payload.encode("utf-8")
    )
    try:
        return parse_bar(payload, expected_symbol=expected_symbol), None
    except BarParseError as exc:
        return None, QuarantineRecord(
            raw_value=raw_bytes,
            rule_ids=(exc.rule_id,),
            error_details=exc.message,
            topic=topic,
            partition=partition,
            offset=offset,
            kafka_timestamp=kafka_timestamp,
        )
