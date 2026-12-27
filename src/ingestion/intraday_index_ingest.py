"""ASX 200 5-minute index ingestion: Yahoo Finance (yfinance) -> Kafka.

Phase 2 implementation. Fetches real ``^AXJO`` 5-minute OHLCV bars via
``yfinance``, normalizes timestamps to UTC, validates each bar, and publishes
deterministic JSON to Kafka topic ``asx_index_5m`` with confluent-kafka.

Message contract (see ``docs/plans/phase-2-ingestion.md``):

* topic ``asx_index_5m`` (exactly one partition in the dev MVP)
* key ``symbol|bar_ts`` with a UTC ISO-8601 bar-start timestamp
* value JSON: ``symbol``, ``bar_ts`` (UTC ISO), ``open``/``high``/``low``/
  ``close`` (finite numbers), ``volume`` (non-negative integer or null);
  re-published bars (``--replay``) also carry ``ingestion_mode``:
  ``"replay"`` — a missing marker means "normal" (Phase 5, audit M3).
  The Silver path treats a replay-mode record's new Kafka offset as
  non-authoritative unless an approved override applies.

Rules enforced here:

* Never publish the still-forming bar: a bar starting at ``T`` is only
  publishable once ``now >= T + 5 minutes + PUBLICATION_LAG_SECONDS``.
* Sydney session guard (weekdays 10:00-16:00 ``Australia/Sydney``, plus a
  short post-close grace so the final bars of the day are still collected).
  Holidays and shortened sessions are not assumed: the guard only says when
  to poll, never how many bars a day must contain.
* ``--dry-run`` never constructs a Kafka producer.
* ``--replay`` is a bounded source republish tool (explicit UTC start/end,
  at most ``MAX_REPLAY_DAYS``). It is NOT the Phase 5 approved historical
  backfill: republishing an old bar gets a new Kafka offset and must not be
  treated as an authoritative correction (ADR-001).
* Kafka bootstrap comes from the environment (``KAFKA_BOOTSTRAP_SERVERS``,
  local-dev default ``localhost:9092``). For a cloud broker (Aiven),
  set ``KAFKA_SASL_USERNAME`` / ``KAFKA_SASL_PASSWORD`` (and
  ``KAFKA_SSL_CA_LOCATION`` for the broker CA certificate) to switch the
  client to SASL_SSL/PLAIN; with no username the client stays plaintext.
  No credentials are stored here.
* Symbol, interval, topic and session come from ``config/asx_index.json``
  via ``src/asx_index/config.py``; this module does not keep a second copy
  of that contract.

Pure boundaries (injectable for offline tests): ``fetch_bars``,
``normalize_bars``, ``serialize_bar``, ``publish_bars``, ``run_once``,
``main(argv=None)``. The module is import-safe: ``yfinance`` and
``confluent_kafka`` are imported lazily, so unit tests for normalization do
not need a broker or network access.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from datetime import time as dt_time
from pathlib import Path
from typing import Any

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from asx_index.config import ConfigError, load_config
from asx_index.errors import (
    BACKOFF_BASE_SECONDS,
    BACKOFF_CAP_SECONDS,
    YAHOO_MAX_ATTEMPTS,
    retry_with_budget,
)
from asx_index.monitoring import session_close, session_kind

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"

# A bar starting at T is complete at T + 5 minutes; wait this long again
# before trusting Yahoo to have published it.
PUBLICATION_LAG_SECONDS = 60
BAR_INTERVAL = timedelta(minutes=5)

# Polls shortly after the 16:00 close still collect the final bars of the
# day (the 15:55 bar is only publishable after 16:01). This is a fetch
# grace window, not an extension of the trading session.
FETCH_GRACE_AFTER_CLOSE_MINUTES = 30

MAX_YAHOO_ATTEMPTS = YAHOO_MAX_ATTEMPTS

MAX_REPLAY_DAYS = 60
DEFAULT_REPLAY_DAYS = 5

PRODUCE_MAX_ATTEMPTS = 3
KAFKA_FLUSH_TIMEOUT_SECONDS = 30.0

SOURCE_TIMEZONE = "Australia/Sydney"

REQUIRED_COLUMNS = ("open", "high", "low", "close")


class IngestionError(RuntimeError):
    """A visible ingestion failure (fetch, validation, publish, config)."""


class TopicPartitionError(IngestionError):
    """The dev topic does not have exactly one partition."""


@dataclass(frozen=True)
class Bar:
    """One normalized, validated 5-minute OHLCV bar (UTC bar start)."""

    symbol: str
    bar_ts: datetime  # timezone-aware, UTC
    open: float
    high: float
    low: float
    close: float
    volume: int | None  # None means the source did not publish a volume


@dataclass
class RejectedRow:
    """A source row that was dropped, with the reason why."""

    bar_ts: str | None
    reason: str


@dataclass
class NormalizeResult:
    """Outcome of :func:`normalize_bars`."""

    bars: list[Bar] = field(default_factory=list)
    rejected: list[RejectedRow] = field(default_factory=list)
    duplicates_dropped: int = 0
    # Rows that are valid but not yet complete (the still-forming bar).
    # Counted separately from rejections: a forming bar is not bad data.
    not_yet_complete: int = 0


@dataclass
class PublishResult:
    """Outcome of :func:`publish_bars`."""

    attempted: int = 0
    acked: int = 0
    failed: int = 0
    errors: list[str] = field(default_factory=list)


@dataclass
class RunResult:
    """Outcome of one :func:`run_once` cycle."""

    status: str  # published | partial | failed | dry_run | no_bars |
    # skipped_outside_session
    fetched: int = 0
    published: int = 0
    acked: int = 0
    failed: int = 0
    rejected: int = 0
    duplicates_dropped: int = 0
    not_yet_complete: int = 0
    message: str = ""


def get_bootstrap_servers() -> str:
    """Return the Kafka bootstrap address from the environment."""
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS)


# Environment variables for cloud-Kafka (Aiven) SASL authentication.
# No credential is ever stored in a file: the producer and the admin client
# read these only from the process environment at call time.
KAFKA_SASL_USERNAME_ENV = "KAFKA_SASL_USERNAME"
KAFKA_SASL_PASSWORD_ENV = "KAFKA_SASL_PASSWORD"
KAFKA_SSL_CA_LOCATION_ENV = "KAFKA_SSL_CA_LOCATION"


def get_kafka_client_config(
    bootstrap_servers: str,
    client_id: str = "asx-index-ingest-dev",
) -> dict[str, Any]:
    """Return the shared confluent-kafka client config for one broker.

    Always includes ``bootstrap.servers``, ``client.id``, ``acks=all`` and
    idempotent production. When ``KAFKA_SASL_USERNAME`` is set (cloud
    broker, e.g. Aiven), SASL_SSL/PLAIN authentication is added from the
    environment, plus ``ssl.ca.location`` when ``KAFKA_SSL_CA_LOCATION``
    points at the broker's CA certificate file. When no username is set,
    the config stays plaintext — the local-dev behaviour against
    ``localhost:9092``. The password is read from the environment only
    and is never logged or written to a file.
    """
    config: dict[str, Any] = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
    }
    username = os.environ.get(KAFKA_SASL_USERNAME_ENV)
    if username:
        config["security.protocol"] = "SASL_SSL"
        config["sasl.mechanism"] = "PLAIN"
        config["sasl.username"] = username
        config["sasl.password"] = os.environ.get(KAFKA_SASL_PASSWORD_ENV, "")
        ca_location = os.environ.get(KAFKA_SSL_CA_LOCATION_ENV)
        if ca_location:
            config["ssl.ca.location"] = ca_location
    return config


def default_config_path() -> Path:
    """Return ``<repo-root>/config/asx_index.json`` for this checkout."""
    return Path(__file__).resolve().parents[2] / "config" / "asx_index.json"


def load_ingestion_config(path: str | Path | None = None) -> dict:
    """Load and validate the ingestion config (symbol/topic/session)."""
    return load_config(Path(path) if path else default_config_path())


# ---------------------------------------------------------------------------
# Session policy
# ---------------------------------------------------------------------------


def _parse_session_time(value: str) -> dt_time:
    hour, minute = value.split(":")
    return dt_time(int(hour), int(minute))


def in_session(now_utc: datetime, config: dict) -> bool:
    """True when ``now_utc`` falls in the Sydney trading session.

    Weekdays only, 10:00 to the calendar close ``Australia/Sydney``
    (16:00, or 14:10 on ASX early-close days such as 24/31 Dec) plus a
    short post-close grace (see ``FETCH_GRACE_AFTER_CLOSE_MINUTES``).
    Holidays/weekends are closed. Polling until 16:30 on an early-close
    day let Yahoo's stray post-close bars (2026-12-24 15:45) into
    Silver and failed EOD reconciliation.
    """
    from zoneinfo import ZoneInfo

    sydney_now = now_utc.astimezone(ZoneInfo(config["timezone"]))
    if session_kind(sydney_now.date()) in ("closed", "unverified"):
        return False
    start = _parse_session_time(config["session_start"])
    end = session_close(sydney_now.date())
    end_with_grace = (
        datetime.combine(sydney_now.date(), end)
        + timedelta(minutes=FETCH_GRACE_AFTER_CLOSE_MINUTES)
    ).time()
    return start <= sydney_now.time() <= end_with_grace


# ---------------------------------------------------------------------------
# Fetch (yfinance adapter, injectable for tests)
# ---------------------------------------------------------------------------


def _default_downloader(
    symbol: str,
    interval: str,
    start: datetime | None,
    end: datetime | None,
    period: str | None,
) -> pd.DataFrame:
    """Fetch via yfinance. Returns the raw frame (possibly empty)."""
    import yfinance as yf

    kwargs: dict[str, Any] = {
        "interval": interval,
        "auto_adjust": False,
        "progress": False,
    }
    if start is not None and end is not None:
        kwargs["start"] = start
        kwargs["end"] = end
    elif period is not None:
        kwargs["period"] = period
    frame = yf.download(symbol, **kwargs)
    if frame is None:
        return pd.DataFrame()
    return frame


def fetch_bars(
    symbol: str,
    interval: str = "5m",
    start: datetime | None = None,
    end: datetime | None = None,
    period: str | None = "1d",
    attempts: int = MAX_YAHOO_ATTEMPTS,
    sleep: Callable[[float], None] = time.sleep,
    downloader: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Fetch source bars with bounded retry (shared helper, Phase 5).

    Up to ``attempts`` total tries with bounded exponential backoff
    plus jitter, then raises :class:`IngestionError`. An empty frame
    is a valid result (no bars published yet / holiday), not an error.
    Any fetch exception is retryable within the budget — the budget
    itself is the guard, and the final error names the attempt count.
    """
    fetch = downloader or _default_downloader

    def _once() -> pd.DataFrame:
        return fetch(symbol, interval, start, end, period)

    try:
        return retry_with_budget(
            _once,
            max_attempts=attempts,
            base_delay=BACKOFF_BASE_SECONDS,
            cap_delay=BACKOFF_CAP_SECONDS,
            sleep=sleep,
        )
    except Exception as exc:
        raise IngestionError(
            f"Yahoo fetch failed after {attempts} attempts: {exc}"
        ) from exc


# ---------------------------------------------------------------------------
# Normalize
# ---------------------------------------------------------------------------


def _flatten_yahoo_columns(frame: pd.DataFrame, symbol: str) -> pd.DataFrame:
    """Reduce a yfinance frame to flat ``Open/High/Low/Close/Volume`` columns.

    Handles both flat frames and MultiIndex frames (field level / ticker
    level in either order). Raises :class:`IngestionError` when the symbol
    cannot be found in a multi-ticker frame.
    """
    cols = frame.columns
    if not isinstance(cols, pd.MultiIndex):
        return frame
    for level in range(cols.nlevels):
        if symbol in set(cols.get_level_values(level)):
            return frame.xs(symbol, axis=1, level=level)
    for level in range(cols.nlevels):
        if len(set(cols.get_level_values(level))) == 1:
            return frame.droplevel(level, axis=1)
    raise IngestionError(
        f"Could not find symbol {symbol!r} in Yahoo columns: {list(cols)[:8]}"
    )


def _finite_float(value: Any) -> float | None:
    """Return ``float(value)`` when finite, else None."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _volume_value(value: Any) -> int | None:
    """Return a non-negative integer volume, None when missing.

    Returns the sentinel ``_INVALID`` (see below) when the value is present
    but not a valid volume, so the caller can reject the row instead of
    inventing a number.
    """
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return _INVALID
    if math.isnan(number):
        return None
    if not number.is_integer() or number < 0:
        return _INVALID
    return int(number)


_INVALID: Any = object()


def normalize_bars(
    frame: pd.DataFrame,
    symbol: str,
    now_utc: datetime,
    lag_seconds: int = PUBLICATION_LAG_SECONDS,
    source_timezone: str = SOURCE_TIMEZONE,
) -> NormalizeResult:
    """Normalize a raw Yahoo frame into validated UTC bars.

    * flat or MultiIndex columns, field names matched case-insensitively
    * tz-aware bar starts converted to UTC (naive index is assumed to be in
      the source timezone and is labelled, never silently shifted)
    * only 5-minute-aligned bar starts are accepted
    * the still-forming bar is excluded: a bar starting at ``T`` is only
      accepted when ``now_utc >= T + 5 minutes + lag_seconds``
    * OHLC must be finite with ``high >= max(open, close)`` and
      ``low <= min(open, close)``; missing volume stays None, never 0
    * identical duplicate payloads in one fetch are deduplicated;
      conflicting duplicates are rejected
    """
    result = NormalizeResult()
    if frame is None or frame.empty:
        return result
    if not isinstance(frame.index, pd.DatetimeIndex):
        raise IngestionError("Yahoo frame index must be a DatetimeIndex")

    flat = _flatten_yahoo_columns(frame, symbol)
    by_lower = {str(c).lower(): c for c in flat.columns}
    for name in REQUIRED_COLUMNS:
        if name not in by_lower:
            raise IngestionError(f"Yahoo frame is missing column {name!r}")
    volume_col = by_lower.get("volume")

    index = flat.index
    if index.tz is None:
        from zoneinfo import ZoneInfo

        index = index.tz_localize(ZoneInfo(source_timezone))
    index_utc = index.tz_convert(UTC)

    cutoff = now_utc - BAR_INTERVAL - timedelta(seconds=lag_seconds)
    seen: dict[tuple[str, datetime], Bar] = {}

    opens = flat[by_lower["open"]]
    highs = flat[by_lower["high"]]
    lows = flat[by_lower["low"]]
    closes = flat[by_lower["close"]]
    volumes = flat[volume_col] if volume_col is not None else None

    for pos, bar_ts in enumerate(index_utc):
        bar_ts = bar_ts.to_pydatetime()
        label = bar_ts.strftime("%Y-%m-%dT%H:%M:%SZ")
        if bar_ts > cutoff:
            result.not_yet_complete += 1
            continue
        if (
            bar_ts.minute % 5 != 0
            or bar_ts.second != 0
            or bar_ts.microsecond != 0
        ):
            result.rejected.append(
                RejectedRow(label, "bar start is not 5-minute aligned")
            )
            continue
        # Drop bars outside the calendar session (early-close days:
        # anything after close+5; closed days: everything). Optional
        # closing-auction bars at close/close+5 are kept.
        from zoneinfo import ZoneInfo

        bar_day = bar_ts.astimezone(ZoneInfo(source_timezone)).date()
        if session_kind(bar_day) in ("closed", "unverified") or (
            bar_ts
            > datetime.combine(bar_day, session_close(bar_day),
                               tzinfo=ZoneInfo(source_timezone)).astimezone(UTC)
            + timedelta(minutes=5)
        ):
            result.rejected.append(
                RejectedRow(label, "bar outside calendar session (post-close)")
            )
            continue
        open_v = _finite_float(opens.iloc[pos])
        high_v = _finite_float(highs.iloc[pos])
        low_v = _finite_float(lows.iloc[pos])
        close_v = _finite_float(closes.iloc[pos])
        if None in (open_v, high_v, low_v, close_v):
            result.rejected.append(
                RejectedRow(label, "non-finite OHLC value")
            )
            continue
        assert open_v is not None and high_v is not None
        assert low_v is not None and close_v is not None
        if high_v < low_v or high_v < max(open_v, close_v) or low_v > min(
            open_v, close_v
        ):
            result.rejected.append(
                RejectedRow(label, "inconsistent OHLC (high/low range)")
            )
            continue
        volume: int | None = None
        if volumes is not None:
            volume = _volume_value(volumes.iloc[pos])
            if volume is _INVALID:
                result.rejected.append(
                    RejectedRow(label, "invalid volume (must be a "
                    "non-negative integer or missing)")
                )
                continue
        bar = Bar(symbol, bar_ts, open_v, high_v, low_v, close_v, volume)
        key = (symbol, bar_ts)
        previous = seen.get(key)
        if previous is None:
            seen[key] = bar
        elif previous == bar:
            result.duplicates_dropped += 1
        else:
            result.rejected.append(
                RejectedRow(label, "conflicting duplicate bar in one fetch")
            )

    result.bars = [seen[key] for key in sorted(seen)]
    return result


# ---------------------------------------------------------------------------
# Serialize
# ---------------------------------------------------------------------------


def bar_timestamp_iso(bar_ts: datetime) -> str:
    """Format a UTC bar start as ISO-8601 with a ``Z`` suffix."""
    return bar_ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def bar_to_key(bar: Bar) -> str:
    """Deterministic Kafka key: ``symbol|bar_ts`` (UTC ISO bar start)."""
    return f"{bar.symbol}|{bar_timestamp_iso(bar.bar_ts)}"


def serialize_bar(
    bar: Bar, *, ingestion_mode: str = "normal"
) -> tuple[str, bytes]:
    """Return ``(key, deterministic JSON bytes)`` for one bar.

    ``ingestion_mode`` is the Phase 5 replay marker (audit M3):
    ``"replay"`` is included in the payload only for re-published
    bars; normal bars carry no marker (a missing marker means
    "normal", so the pre-marker wire format is unchanged). The Silver
    path treats a replay-mode record's new Kafka offset as
    non-authoritative unless an approved override applies.
    """
    if ingestion_mode not in ("normal", "replay"):
        raise ValueError(
            f"ingestion_mode must be 'normal' or 'replay', "
            f"got {ingestion_mode!r}"
        )
    payload: dict[str, Any] = {
        "symbol": bar.symbol,
        "bar_ts": bar_timestamp_iso(bar.bar_ts),
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "volume": bar.volume,
    }
    if ingestion_mode == "replay":
        payload["ingestion_mode"] = "replay"
    value = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("utf-8")
    return bar_to_key(bar), value


# ---------------------------------------------------------------------------
# Publish (confluent-kafka, injectable producer for tests)
# ---------------------------------------------------------------------------


class _DeliveryTracker:
    """Thread-safe ack/error counts for producer delivery callbacks."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.acked = 0
        self.failed = 0
        self.errors: list[str] = []

    def callback(self, err: Any, msg: Any) -> None:
        with self.lock:
            if err is None:
                self.acked += 1
            else:
                self.failed += 1
                self.errors.append(str(err))


def _make_producer(bootstrap_servers: str) -> Any:
    """Create a confluent-kafka producer (idempotent, acks=all).

    Connection/authentication come from :func:`get_kafka_client_config`:
    plaintext against a local broker, SASL_SSL/PLAIN when
    ``KAFKA_SASL_USERNAME`` is set (Aiven).
    """
    from confluent_kafka import Producer

    config = get_kafka_client_config(bootstrap_servers)
    config["message.timeout.ms"] = 30_000
    config["queue.buffering.max.messages"] = 10_000
    return Producer(config)


def verify_topic_partitions(
    bootstrap_servers: str, topic: str, timeout: float = 10.0
) -> int | None:
    """Verify the dev topic has exactly one partition.

    Returns the partition count, or None when the broker cannot be queried
    (caller logs a warning and proceeds; producing will fail visibly if the
    broker is down). Creates the topic with one partition when it does not
    exist yet (dev only). Raises :class:`TopicPartitionError` when the topic
    exists with a different partition count — changing it needs an
    architecture review, never a silent change.
    """
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(
        get_kafka_client_config(
            bootstrap_servers, client_id="asx-index-ingest-admin"
        )
    )
    metadata = admin.list_topics(topic=topic, timeout=timeout)
    existing = metadata.topics.get(topic)
    if existing is None or existing.error is not None:
        created = admin.create_topics(
            [NewTopic(topic, num_partitions=1, replication_factor=1)]
        )
        future = created[topic]
        try:
            future.result(timeout=timeout)
        except Exception as exc:
            # The topic was created concurrently (e.g. by the caller just
            # before this check, while metadata had not propagated yet).
            # That is not a failure: fall through and read the real count.
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
        metadata = admin.list_topics(topic=topic, timeout=timeout)
        existing = metadata.topics.get(topic)
        if existing is None or existing.error is not None:
            raise TopicPartitionError(
                f"Could not confirm Kafka topic {topic!r} exists after "
                "creation attempt; broker metadata still reports an error."
            )
    count = len(existing.partitions)
    if count != 1:
        raise TopicPartitionError(
            f"Kafka topic {topic!r} has {count} partitions, expected exactly "
            "1 for the MVP. Changing the partition count requires an "
            "architecture review (ADR-001)."
        )
    return count


def publish_bars(
    producer: Any,
    topic: str,
    bars: list[Bar],
    max_attempts: int = PRODUCE_MAX_ATTEMPTS,
    flush_timeout: float = KAFKA_FLUSH_TIMEOUT_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
    ingestion_mode: str = "normal",
) -> PublishResult:
    """Publish bars with ack callbacks and bounded retry.

    Only acknowledged sends count as successful. A full local queue
    (``BufferError``) is retried after polling, up to ``max_attempts`` per
    message. ``flush`` is always called before returning.
    ``ingestion_mode`` marks re-published bars (Phase 5, audit M3).
    """
    tracker = _DeliveryTracker()
    result = PublishResult(attempted=len(bars))

    for bar in bars:
        key, value = serialize_bar(bar, ingestion_mode=ingestion_mode)
        sent = False
        for _ in range(max_attempts):
            try:
                producer.produce(
                    topic,
                    key=key.encode("utf-8"),
                    value=value,
                    on_delivery=tracker.callback,
                )
                sent = True
                break
            except BufferError:
                producer.poll(1.0)
                sleep(0.1)
        if not sent:
            result.failed += 1
            result.errors.append(f"{key}: local queue full after retries")
        producer.poll(0)

    producer.flush(flush_timeout)
    result.acked = tracker.acked
    # Messages produced but neither acked nor error-reported within the
    # flush window count as failed (not silently successful).
    unaccounted = result.attempted - result.failed - tracker.acked - tracker.failed
    result.failed += tracker.failed + max(unaccounted, 0)
    result.errors.extend(tracker.errors)
    if unaccounted > 0:
        result.errors.append(f"{unaccounted} message(s) not acknowledged")
    return result


# ---------------------------------------------------------------------------
# Replay range
# ---------------------------------------------------------------------------


def parse_replay_range(start_raw: str, end_raw: str) -> tuple[datetime, datetime]:
    """Parse and validate an explicit UTC replay range.

    Both bounds must be timezone-aware ISO-8601 timestamps, ``start < end``,
    and the span must be at most ``MAX_REPLAY_DAYS``. Replay is a source
    republish tool, not the Phase 5 approved historical backfill.
    """
    try:
        start = datetime.fromisoformat(start_raw)
        end = datetime.fromisoformat(end_raw)
    except ValueError as exc:
        raise IngestionError(
            f"Invalid replay range (expected ISO-8601 UTC): {exc}"
        ) from exc
    if start.tzinfo is None or end.tzinfo is None:
        raise IngestionError("Replay start/end must be timezone-aware (UTC)")
    start = start.astimezone(UTC)
    end = end.astimezone(UTC)
    if start >= end:
        raise IngestionError("Replay start must be earlier than replay end")
    if end - start > timedelta(days=MAX_REPLAY_DAYS):
        raise IngestionError(
            f"Replay span exceeds {MAX_REPLAY_DAYS} days "
            "(Yahoo 5-minute history is limited; use Phase 5 backfill)"
        )
    return start, end


# ---------------------------------------------------------------------------
# One cycle
# ---------------------------------------------------------------------------


def run_once(
    config: dict,
    now: datetime | None = None,
    dry_run: bool = False,
    replay: tuple[datetime, datetime] | None = None,
    source: Callable[..., pd.DataFrame] | None = None,
    producer_factory: Callable[[], Any] | None = None,
    bootstrap_servers: str | None = None,
    admin_check: bool = True,
    out: Any = None,
) -> RunResult:
    """Run a single ingestion cycle: fetch, normalize, publish (or print).

    ``source`` replaces the Yahoo downloader (tests); ``producer_factory``
    replaces producer construction (tests). In dry-run mode no producer is
    constructed at all. Outside the Sydney session (and not replaying) the
    cycle is skipped, not failed.
    """
    now_utc = now or datetime.now(UTC)
    symbol = config["symbol"]
    interval = config["interval"]
    topic = config["kafka_topic"]

    if replay is None and not in_session(now_utc, config):
        return RunResult(
            status="skipped_outside_session",
            message=f"Outside Sydney session "
            f"{config['session_start']}-{config['session_end']} "
            f"{config['timezone']}; nothing fetched.",
        )

    if replay is not None:
        frame = fetch_bars(
            symbol,
            interval,
            start=replay[0],
            end=replay[1],
            period=None,
            attempts=config.get("yahoo_max_attempts", MAX_YAHOO_ATTEMPTS),
            downloader=source,
        )
    else:
        frame = fetch_bars(
            symbol,
            interval,
            attempts=config.get("yahoo_max_attempts", MAX_YAHOO_ATTEMPTS),
            downloader=source,
        )

    normalized = normalize_bars(frame, symbol, now_utc)
    result = RunResult(
        status="no_bars",
        fetched=(
            len(normalized.bars)
            + len(normalized.rejected)
            + normalized.duplicates_dropped
            + normalized.not_yet_complete
        ),
        rejected=len(normalized.rejected),
        duplicates_dropped=normalized.duplicates_dropped,
        not_yet_complete=normalized.not_yet_complete,
    )
    if not normalized.bars:
        result.message = (
            f"No publishable bars (rejected={len(normalized.rejected)}). "
            "Empty results are normal on holidays / before the first bar."
        )
        return result

    if dry_run:
        stream = out if out is not None else sys.stdout
        for bar in normalized.bars:
            _, value = serialize_bar(bar)
            print(value.decode("utf-8"), file=stream)
        result.status = "dry_run"
        result.published = len(normalized.bars)
        result.message = (
            f"Dry run: {len(normalized.bars)} bar(s) would be published to "
            f"{topic}; no Kafka producer was constructed."
        )
        return result

    bootstrap = bootstrap_servers or get_bootstrap_servers()
    if admin_check:
        try:
            verify_topic_partitions(bootstrap, topic)
        except TopicPartitionError:
            raise
        except Exception as exc:  # noqa: BLE001 - broker/admin unavailable
            print(
                f"Warning: could not verify topic {topic!r} partitions "
                f"({exc}); continuing, produce will fail visibly if the "
                "broker is unreachable.",
                file=sys.stderr,
            )
    producer = (
        producer_factory() if producer_factory else _make_producer(bootstrap)
    )
    # Audit M3: a replay cycle re-publishes old bars with new Kafka
    # offsets. The "replay" marker tells the Silver path those offsets
    # are not authoritative; only an approved backfill override may
    # let a replay supersede a newer accepted row.
    published = publish_bars(
        producer,
        topic,
        normalized.bars,
        ingestion_mode="replay" if replay is not None else "normal",
    )
    result.published = published.attempted
    result.acked = published.acked
    result.failed = published.failed
    if published.failed == 0:
        result.status = "published"
        result.message = (
            f"Published {published.acked} bar(s) to {topic} "
            f"(acked={published.acked})."
        )
    elif published.acked > 0:
        result.status = "partial"
        result.message = (
            f"Partial publish to {topic}: acked={published.acked}, "
            f"failed={published.failed}: {published.errors[:3]}"
        )
    else:
        result.status = "failed"
        result.message = (
            f"Publish to {topic} failed: {published.errors[:3]}"
        )
    return result


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint. Returns a process exit code (0 = ok)."""
    parser = argparse.ArgumentParser(
        description="ASX 200 5-minute index ingestion: Yahoo Finance -> Kafka"
    )
    parser.add_argument(
        "--once", action="store_true",
        help="Run a single cycle (the only mode; scheduling is external)",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print the JSON that would be published; send nothing to Kafka",
    )
    parser.add_argument(
        "--replay", action="store_true",
        help="Republish source bars for the last "
        f"{DEFAULT_REPLAY_DAYS} days (source republish, NOT the Phase 5 "
        "approved historical backfill)",
    )
    parser.add_argument(
        "--replay-start", metavar="ISO-UTC",
        help="Replay range start, e.g. 2026-12-01T00:00:00Z",
    )
    parser.add_argument(
        "--replay-end", metavar="ISO-UTC",
        help="Replay range end, e.g. 2026-12-03T00:00:00Z",
    )
    parser.add_argument("--config", help="Path to config/asx_index.json")
    parser.add_argument(
        "--bootstrap-servers",
        help="Override KAFKA_BOOTSTRAP_SERVERS (dev only)",
    )
    parser.add_argument(
        "--no-admin-check", action="store_true",
        help="Skip the one-partition topic verification",
    )
    args = parser.parse_args(argv)

    try:
        config = load_ingestion_config(args.config)
    except (ConfigError, OSError) as exc:
        print(f"Config error: {exc}", file=sys.stderr)
        return 1

    replay: tuple[datetime, datetime] | None = None
    try:
        if args.replay_start or args.replay_end:
            if not (args.replay_start and args.replay_end):
                print(
                    "Both --replay-start and --replay-end are required.",
                    file=sys.stderr,
                )
                return 1
            replay = parse_replay_range(args.replay_start, args.replay_end)
        elif args.replay:
            end = datetime.now(UTC)
            replay = (end - timedelta(days=DEFAULT_REPLAY_DAYS), end)
    except IngestionError as exc:
        print(f"Replay error: {exc}", file=sys.stderr)
        return 1

    try:
        result = run_once(
            config,
            dry_run=args.dry_run,
            replay=replay,
            bootstrap_servers=args.bootstrap_servers,
            admin_check=not args.no_admin_check,
        )
    except (IngestionError, TopicPartitionError) as exc:
        print(f"Ingestion failed: {exc}", file=sys.stderr)
        return 1

    print(
        f"{result.status}: fetched={result.fetched} "
        f"published={result.published} acked={result.acked} "
        f"failed={result.failed} rejected={result.rejected} "
        f"duplicates={result.duplicates_dropped} "
        f"not_yet_complete={result.not_yet_complete} — {result.message}"
    )
    return 0 if result.status in {
        "published", "dry_run", "no_bars", "skipped_outside_session",
    } else 1


if __name__ == "__main__":
    raise SystemExit(main())
