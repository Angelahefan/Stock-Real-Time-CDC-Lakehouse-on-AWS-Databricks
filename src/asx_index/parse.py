"""Parsing of raw Kafka payloads into typed OHLCV rows.

Phase 1: interface stub only. Implemented in Phase 3 (Transformation).
"""

from __future__ import annotations

from typing import Any


def parse_bar(payload: bytes) -> dict[str, Any]:
    """Parse one Kafka value (JSON bytes) into a typed OHLCV dict.

    Raises NotImplementedError until Phase 3 implements it.
    """
    raise NotImplementedError("parse_bar is implemented in Phase 3")
