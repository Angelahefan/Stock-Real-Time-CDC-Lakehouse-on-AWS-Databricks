"""Deterministic Silver MERGE, Gold MERGE, CDF processing and recomputation.

Phase 3: real implementation.

Two layers in this module:

1. **Pure-Python decision logic** (no Spark/JVM) — classification, dedup,
   Last Arrival Wins resolution, daily/MA math, cursor arithmetic, stable
   ids. Unit-tested locally.
2. **Thin Spark/Delta wrappers** (``ensure_tables``, ``merge_silver``,
   ``get_cdf_cursor``/``advance_cdf_cursor``, ``apply_gold_*``) that call
   the pure logic and issue Delta SQL. They only run on Databricks; the
   integration test for them is blocked here (no workspace).

Rules that govern this module (ADR-001–005, phase-3 plan §5–§6):

- One Silver row per (symbol, bar_ts). Identical values are a no-op.
- Changed values follow **Last Arrival Wins by original Kafka offset
  within the same topic-partition**. A stale replay (offset <= accepted
  offset) never overwrites a newer accepted row. A newly re-published
  stale Yahoo bar gets a new Kafka offset but must NOT gain authority
  from it — only an approved Yahoo override (topic ``"yahoo"``,
  sentinel offset -1, audited replay id) bypasses the offset guard,
  never DQ, and only for the approved selected keys. The override is
  persisted on the Silver row (``override_replay_id``) so a later
  Kafka/Bronze replay cannot silently undo the correction by plain
  offset ordering (Phase 5 audit H1).
- Cross-partition same-key changed values are a **conflict**: recorded,
  never silently resolved by picking the larger offset.
- No ``.withWatermark()`` / ``.dropDuplicates()`` as Silver dedup.
  Correctness comes from ``foreachBatch`` + deterministic dedup + Delta
  ``MERGE``.
- Each Gold consumer (``gold_fact``, ``gold_daily``, ``gold_ma``) has an
  independent CDF commit-version cursor in ``ops.watermarks``; a cursor
  advances only after its own target write and matching gate pass.
  ``fully_published_version`` is the minimum of the three committed
  versions, or ``NOT_READY``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from asx_index.dq import candidate_fingerprint, gate_candidate_id
from asx_index.errors import (
    DELTA_MAX_ATTEMPTS,
    is_transient_delta_error,
    retry_with_budget,
    with_delta_retry,
)
from asx_index.parse import BarRecord

# ---------------------------------------------------------------------------
# Arrival classification
# ---------------------------------------------------------------------------

#: Operational lateness thresholds (config/asx_index.json).
CLASSIFICATION_MINUTES_DEFAULT = 30
AUTOMATIC_LATE_HOURS_DEFAULT = 24

#: Source-publication lag allowance, in minutes.
#:
#: Yahoo Finance publishes ``^AXJO`` 5-minute bars with a delay: the Phase 2
#: live dry-run (2026-12-08 ~14:44 Sydney) showed the latest available bar
#: starting 14:20 while wall-clock was ~14:44 — roughly a 20-minute lag.
#: A bar must not be classified "late" merely because Yahoo published it
#: late, so the *effective* age nets out this allowance:
#: ``effective_age = (arrival - bar_ts) - allowance``.
#: 30 minutes covers the observed ~20-minute lag plus headroom; reassess
#: in Phase 6 after observing the real arrival-delay distribution.
#: DECISION TO CONFIRM with Angela: allowance = 30 minutes.
SOURCE_LAG_ALLOWANCE_MINUTES = 30

NORMAL = "normal"
AUTOMATIC_LATE = "automatic_late"
HISTORICAL_PENDING = "historical_pending"

#: Yahoo direct-backfill provenance (Phase 5): a Yahoo source read has
#: no Kafka offset, so it uses topic ``"yahoo"`` and this sentinel.
#: Only a row with this provenance, inside an approved replay, may
#: supersede Kafka-offset precedence (plan §9.3, audit H1).
YAHOO_TOPIC = "yahoo"
YAHOO_SENTINEL_OFFSET = -1


def is_yahoo_override(topic: str, offset: int, approved_override: bool) -> bool:
    """True only for an approved Yahoo-override row.

    ``approved_override`` on its own bypasses AGE ROUTING only (a valid
    >24h bar may land in Silver instead of a work item). The offset
    guard is bypassed only when the row is Yahoo-sourced — topic
    ``"yahoo"``, sentinel offset -1 — inside an approved replay.
    Ordinary Kafka/Bronze replay remains subject to original-offset
    ordering, however it was approved.
    """
    return (
        approved_override
        and topic == YAHOO_TOPIC
        and offset == YAHOO_SENTINEL_OFFSET
    )


@dataclass(frozen=True)
class ArrivalClassification:
    """Result of classifying one bar's operational age."""

    category: str  # "normal" | "automatic_late" | "historical_pending"
    apparent_age: timedelta
    effective_age: timedelta
    clock_skew: bool  # arrival before bar_ts (negative apparent age)
    source_lag_allowance: timedelta


def classify_arrival(
    bar_ts: datetime,
    arrival_ts: datetime,
    *,
    classification_minutes: int = CLASSIFICATION_MINUTES_DEFAULT,
    automatic_late_processing_hours: int = AUTOMATIC_LATE_HOURS_DEFAULT,
    source_lag_allowance_minutes: int = SOURCE_LAG_ALLOWANCE_MINUTES,
) -> ArrivalClassification:
    """Classify a bar by operational age.

    ``apparent_age = arrival_ts - bar_ts``; ``effective_age`` nets out the
    source-publication lag allowance. Boundaries: exactly 30 minutes
    (effective) is normal; exactly 24 hours (effective) is automatic.
    A negative apparent age (clock skew, or a bar from the future) is
    treated as normal, never as historical — it is a clock problem, not
    an old bar.
    """
    apparent = arrival_ts - bar_ts
    allowance = timedelta(minutes=source_lag_allowance_minutes)
    clock_skew = apparent < timedelta(0)
    if clock_skew:
        effective = timedelta(0)
    else:
        effective = max(timedelta(0), apparent - allowance)
    if effective <= timedelta(minutes=classification_minutes):
        category = NORMAL
    elif effective <= timedelta(hours=automatic_late_processing_hours):
        category = AUTOMATIC_LATE
    else:
        category = HISTORICAL_PENDING
    return ArrivalClassification(
        category=category,
        apparent_age=apparent,
        effective_age=effective,
        clock_skew=clock_skew,
        source_lag_allowance=allowance,
    )


# ---------------------------------------------------------------------------
# Silver candidates and Last Arrival Wins
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SilverCandidate:
    """One candidate Silver row with its original Kafka provenance."""

    symbol: str
    bar_ts: datetime  # aware UTC
    open: float
    high: float
    low: float
    close: float
    volume: int | None
    topic: str
    partition: int
    offset: int
    kafka_timestamp: datetime | None = None
    # Ingestion-mode marker (Phase 5, audit M3): "replay" records were
    # re-published by the producer's --replay and their new Kafka
    # offset is NOT authoritative. Only an approved override may let
    # one supersede a newer accepted row. Missing marker = "normal".
    ingestion_mode: str = "normal"
    # Approved Historical Backfill override (Phase 5): bypasses AGE
    # ROUTING only — a valid >24h bar lands in Silver instead of a
    # work item. It does NOT bypass the offset guard on its own; only
    # a Yahoo-override row (see ``is_yahoo_override``) may supersede
    # Kafka-offset precedence. Never bypasses DQ.
    approved_override: bool = False
    replay_run_id: str | None = None
    # Durable approved-Yahoo-override marker (Phase 5 audit H1): the
    # replay id that wrote this row, or None for ordinary rows. It is
    # persisted on the Silver row so a later Kafka/Bronze replay
    # cannot silently beat the correction by plain offset ordering.
    override_replay_id: str | None = None

    @property
    def key(self) -> tuple[str, datetime]:
        return (self.symbol, self.bar_ts)

    @property
    def is_yahoo_override(self) -> bool:
        """True when this row may supersede offset precedence."""
        return is_yahoo_override(self.topic, self.offset, self.approved_override)

    @property
    def values(self) -> tuple[float, float, float, float, int | None]:
        return (self.open, self.high, self.low, self.close, self.volume)

    @property
    def provenance(self) -> tuple[str, int, int]:
        """Original Kafka identity (topic, partition, offset)."""
        return (self.topic, self.partition, self.offset)

    def to_bar_record(self) -> BarRecord:
        """Validated bar view (recomputes the Sydney trading date)."""
        from asx_index.parse import SYDNEY_TZ

        return BarRecord(
            symbol=self.symbol,
            bar_ts=self.bar_ts,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
            trading_date=self.bar_ts.astimezone(SYDNEY_TZ).date(),
        )


@dataclass(frozen=True)
class DedupConflict:
    """Same business key, changed values across partitions — needs review."""

    key: tuple[str, datetime]
    candidates: tuple[SilverCandidate, ...]
    reason: str


@dataclass
class DedupResult:
    winners: list[SilverCandidate] = field(default_factory=list)
    conflicts: list[DedupConflict] = field(default_factory=list)


def dedup_candidates(candidates: list[SilverCandidate]) -> DedupResult:
    """Deterministic intra-batch dedup (one micro-batch).

    - Same key + same values: one winner (no-op duplicate). The winner is
      the deterministically latest provenance record.
    - Same key + changed values, all in one partition: the highest offset
      wins (Last Arrival Wins, ADR-001).
    - Same key + changed values spanning partitions: conflict, no winner —
      offsets are incomparable, never silently pick one.
    """
    result = DedupResult()
    by_key: dict[tuple[str, datetime], list[SilverCandidate]] = {}
    for candidate in candidates:
        by_key.setdefault(candidate.key, []).append(candidate)
    for key in sorted(by_key):
        group = by_key[key]
        distinct_values = {c.values for c in group}
        if len(distinct_values) == 1:
            # Identical values: single winner, latest provenance wins.
            result.winners.append(max(group, key=lambda c: c.provenance))
            continue
        partitions = {c.partition for c in group}
        if len(partitions) == 1:
            # A re-published stale bar (ingestion_mode "replay") must
            # not gain authority from its new Kafka offset (audit M3):
            # when a normal candidate for the same key exists, the
            # replay candidate is dropped from the winner pool unless
            # it carries an approved override. A batch of only replay
            # records still picks its max offset — resolution against
            # Silver then marks it stale unless approved.
            pool = [
                c
                for c in group
                if c.ingestion_mode != "replay" or c.approved_override
            ] or group
            result.winners.append(max(pool, key=lambda c: c.offset))
            continue
        result.conflicts.append(
            DedupConflict(
                key=key,
                candidates=tuple(sorted(group, key=lambda c: c.provenance)),
                reason=(
                    "changed values for the same business key across "
                    "different Kafka partitions; offsets are incomparable "
                    "(ADR-001)"
                ),
            )
        )
    return result


# Resolution of one incoming candidate against the accepted Silver row.
RESOLUTION_NOOP = "noop"  # identical values
RESOLUTION_UPDATE = "update"  # insert or newer-offset / approved change
RESOLUTION_STALE = "stale"  # older-or-equal offset replay, changed values
RESOLUTION_CONFLICT = "conflict"  # cross-partition changed values


def resolve_against_accepted(
    candidate: SilverCandidate, accepted: SilverCandidate | None
) -> str:
    """Decide what one candidate does to the accepted Silver row.

    Order matters (Phase 5 audit H1): ``approved_override`` bypasses
    AGE ROUTING only. The offset guard is bypassed only by an approved
    Yahoo-override row (topic ``"yahoo"``, sentinel offset -1); and a
    Silver row written by such an override (``override_replay_id``
    set) cannot be beaten by plain offset ordering — only a newer
    approved Yahoo override may supersede it. Ordinary Kafka/Bronze
    replay remains subject to original-offset ordering.
    """
    if accepted is None:
        return RESOLUTION_UPDATE
    if candidate.values == accepted.values:
        return RESOLUTION_NOOP
    # Approved Yahoo override: the only path that supersedes
    # Kafka-offset precedence (plan §9.3), for the approved keys.
    # Its sentinel offset (-1) is never compared against real offsets.
    if candidate.is_yahoo_override:
        return RESOLUTION_UPDATE
    # A row written by an approved Yahoo override cannot be beaten by
    # plain offset ordering: a later Bronze/Kafka record (any real
    # offset > -1) would otherwise silently undo the correction.
    if accepted.override_replay_id is not None:
        return RESOLUTION_STALE
    # Audit M3: a re-published stale bar's new Kafka offset is not
    # authoritative. Without an approved override it is stale, even
    # when its offset is larger than the accepted row's. An APPROVED
    # replay is subject to normal offset ordering below — the
    # approval bypasses age routing only (audit H1).
    if candidate.ingestion_mode == "replay" and not candidate.approved_override:
        return RESOLUTION_STALE
    if candidate.partition != accepted.partition:
        return RESOLUTION_CONFLICT
    if candidate.offset > accepted.offset:
        return RESOLUTION_UPDATE
    return RESOLUTION_STALE


@dataclass
class BatchOutcome:
    """Pure-logic outcome of one Bronze micro-batch (before any writes)."""

    inserts: list[SilverCandidate] = field(default_factory=list)
    updates: list[SilverCandidate] = field(default_factory=list)
    noops: list[SilverCandidate] = field(default_factory=list)
    stale: list[SilverCandidate] = field(default_factory=list)
    conflicts: list[DedupConflict] = field(default_factory=list)
    historical_pending: list[SilverCandidate] = field(default_factory=list)


def apply_silver_batch(
    candidates: list[SilverCandidate],
    accepted_by_key: dict[tuple[str, datetime], SilverCandidate],
) -> BatchOutcome:
    """Apply intra-batch dedup, then resolve each winner against Silver.

    ``accepted_by_key`` is the current Silver state for the affected keys
    (empty dict = no accepted row). Pure: performs no writes.
    """
    outcome = BatchOutcome()
    deduped = dedup_candidates(candidates)
    outcome.conflicts.extend(deduped.conflicts)
    for winner in deduped.winners:
        accepted = accepted_by_key.get(winner.key)
        resolution = resolve_against_accepted(winner, accepted)
        if resolution == RESOLUTION_UPDATE:
            (outcome.updates if accepted is not None else outcome.inserts).append(
                winner
            )
        elif resolution == RESOLUTION_NOOP:
            outcome.noops.append(winner)
        elif resolution == RESOLUTION_STALE:
            outcome.stale.append(winner)
        else:  # RESOLUTION_CONFLICT
            outcome.conflicts.append(
                DedupConflict(
                    key=winner.key,
                    candidates=(winner, accepted) if accepted else (winner,),
                    reason=(
                        "changed values for the same business key across "
                        "different Kafka partitions; offsets are "
                        "incomparable (ADR-001)"
                    ),
                )
            )
    return outcome


# ---------------------------------------------------------------------------
# Gold: daily aggregates and moving averages (pure math over BarRecords)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DailyAggregate:
    symbol: str
    trading_date: date
    open: float  # first open (earliest bar)
    high: float  # max high
    low: float  # min low
    close: float  # last close (latest bar)
    volume: int | None  # None if ANY contributing volume is NULL
    volume_data_complete: bool
    bar_count: int


def compute_daily_aggregate(
    symbol: str, trading_date: date, bars: list[BarRecord]
) -> DailyAggregate | None:
    """Aggregate one Sydney trading day. Returns None for zero bars (no
    daily row is generated for zero bars)."""
    if not bars:
        return None
    ordered = sorted(bars, key=lambda b: b.bar_ts)
    volumes = [b.volume for b in ordered]
    complete = all(v is not None for v in volumes)
    return DailyAggregate(
        symbol=symbol,
        trading_date=trading_date,
        open=ordered[0].open,
        high=max(b.high for b in ordered),
        low=min(b.low for b in ordered),
        close=ordered[-1].close,
        volume=sum(volumes) if complete else None,  # type: ignore[arg-type]
        volume_data_complete=complete,
        bar_count=len(ordered),
    )


@dataclass(frozen=True)
class MaRow:
    symbol: str
    bar_ts: datetime
    ma5: float | None  # NULL until 5 observed closes
    ma20: float | None  # NULL until 20 observed closes


def compute_moving_averages(bars: list[BarRecord]) -> list[MaRow]:
    """One MA row per valid bar, ordered by bar_ts.

    MA5/MA20 are means of the last 5/20 *observed* closes including the
    current bar; NULL until 5/20 observations — never partial averages.
    Missing intervals are not filled. This is the ONE shared recomputation
    function (ADR-004) used by normal updates and backfill alike.
    """
    ordered = sorted(bars, key=lambda b: b.bar_ts)
    closes = [b.close for b in ordered]
    rows: list[MaRow] = []
    for i, bar in enumerate(ordered):
        ma5 = (
            sum(closes[i - 4 : i + 1]) / 5 if i >= 4 else None
        )
        ma20 = (
            sum(closes[i - 19 : i + 1]) / 20 if i >= 19 else None
        )
        rows.append(MaRow(symbol=bar.symbol, bar_ts=bar.bar_ts, ma5=ma5, ma20=ma20))
    return rows


def recompute_ma_after_change(
    bars: list[BarRecord], changed_bar_ts: datetime
) -> list[MaRow]:
    """Recompute the MA rows affected by one inserted/corrected bar.

    Returns the MA rows for the changed bar and the next 19 observed bars
    (MA20 reach; MA5 reach is the first 5 of those), computed with at
    least 19 preceding observed bars as context. Identical to recomputing
    the full series and slicing the affected range — verified by tests.
    """
    ordered = sorted(bars, key=lambda b: b.bar_ts)
    index = next(
        (i for i, b in enumerate(ordered) if b.bar_ts == changed_bar_ts), None
    )
    if index is None:
        return []
    context_start = max(0, index - 19)
    windowed = compute_moving_averages(ordered[context_start:])
    # windowed[k] corresponds to ordered[context_start + k].
    first = index - context_start
    last = min(len(ordered), index + 20) - context_start
    return windowed[first:last]


# ---------------------------------------------------------------------------
# CDF cursors, readiness, stable ids
# ---------------------------------------------------------------------------

GOLD_CONSUMERS = ("gold_fact", "gold_daily", "gold_ma")
NOT_READY = "NOT_READY"


def fully_published_version(cursors: dict[str, int | None]) -> int | str:
    """Readiness barrier (ADR-002): the minimum committed version across
    all three Gold consumers — but only if all are initialized with a
    successful gate; otherwise ``NOT_READY``. Not an atomic publication."""
    versions = [cursors.get(name) for name in GOLD_CONSUMERS]
    if any(v is None for v in versions):
        return NOT_READY
    return min(versions)  # type: ignore[arg-type]


def validate_cursor_advance(current: int | None, new: int) -> int:
    """A cursor never decreases. Raises on regression (stale writer)."""
    if current is not None and new < current:
        raise ValueError(
            f"cursor regression: current={current}, attempted new={new}"
        )
    return new


def historical_work_item_id(topic: str, partition: int, offset: int) -> str:
    """Stable work-item id from Kafka source identity (ADR-005)."""
    return f"hwi:{topic}:{partition}:{offset}"


# ``candidate_fingerprint`` / ``gate_candidate_id`` are defined in
# ``asx_index.dq`` (Phase 4) and re-exported here so existing imports
# (``asx_index.tables.gate_candidate_id``) keep working.


__all__ = [
    "AUTOMATIC_LATE",
    "HISTORICAL_PENDING",
    "NORMAL",
    "SOURCE_LAG_ALLOWANCE_MINUTES",
    "ArrivalClassification",
    "BatchOutcome",
    "DailyAggregate",
    "DedupConflict",
    "DedupResult",
    "MaRow",
    "SilverBatchBuild",
    "SilverCandidate",
    "apply_silver_batch",
    "build_silver_batch",
    "candidate_fingerprint",
    "classify_arrival",
    "compute_daily_aggregate",
    "compute_moving_averages",
    "dedup_candidates",
    "fully_published_version",
    "gate_candidate_id",
    "historical_work_item_id",
    "is_yahoo_override",
    "recompute_ma_after_change",
    "resolve_against_accepted",
    "validate_cursor_advance",
]


# ---------------------------------------------------------------------------
# Spark / Delta wrappers (Databricks only — integration blocked here)
# ---------------------------------------------------------------------------
# These functions run on Databricks (Spark + Delta + CDF). They call the
# pure logic above and issue Delta SQL. They are NOT exercised by local
# unit tests (no JVM/Delta on this VM); the Databricks integration test
# is recorded as blocked, not passed.


def ensure_tables(spark: object, catalog: str) -> None:
    """Create Bronze / Silver / Gold tables if they do not exist.

    Silver has CDF enabled (``delta.enableChangeDataFeed=true``) before
    any Gold consumer reads it. Ops tables are created by
    ``asx_index.ops.ensure_ops_tables`` (Phase 3 subset: watermarks +
    historical_work_items) and ``asx_index.ops.ensure_dq_tables``
    (Phase 4: quarantine, dq_results, dq_gate_results).
    """
    from asx_index.ops import ensure_dq_tables, ensure_ops_tables

    sql = spark.sql  # type: ignore[attr-defined]
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.silver")
    sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.bronze.kafka_asx_index (
            key BINARY, value BINARY, topic STRING, partition INT,
            offset BIGINT, timestamp TIMESTAMP, timestampType INT,
            ingested_at TIMESTAMP
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.silver.asx_index_5m (
            symbol STRING NOT NULL, bar_ts TIMESTAMP NOT NULL,
            open DOUBLE NOT NULL, high DOUBLE NOT NULL,
            low DOUBLE NOT NULL, close DOUBLE NOT NULL,
            volume BIGINT, ingested_at TIMESTAMP,
            topic STRING, partition INT, offset BIGINT,
            kafka_timestamp TIMESTAMP, fingerprint STRING,
            override_replay_id STRING
        ) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"""
    )
    # The Bronze notebook runs ensure_tables on Databricks, so the
    # Silver table may already exist from before the override marker
    # was added (Phase 5 audit H1): add the column idempotently.
    # Existing rows get NULL (ordinary rows — no override).
    # NOTE (2026-12-10, live Bronze failure): `ADD COLUMN IF NOT
    # EXISTS` is NOT accepted by the Spark SQL parser on the
    # Databricks runtime ([PARSE_SYNTAX_ERROR] at 'EXISTS'), so check
    # the schema first and add the column only when it is missing.
    existing_cols = [
        row["col_name"]
        for row in sql(
            f"DESCRIBE TABLE {catalog}.silver.asx_index_5m"
        ).collect()
    ]
    if "override_replay_id" not in existing_cols:
        sql(
            f"""ALTER TABLE {catalog}.silver.asx_index_5m
            ADD COLUMN override_replay_id STRING"""
        )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.fact_asx_index_5m (
            symbol STRING NOT NULL, bar_ts TIMESTAMP NOT NULL,
            open DOUBLE NOT NULL, high DOUBLE NOT NULL,
            low DOUBLE NOT NULL, close DOUBLE NOT NULL,
            volume BIGINT, topic STRING, partition INT, offset BIGINT,
            fingerprint STRING
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.agg_daily_asx_index (
            symbol STRING NOT NULL, trading_date DATE NOT NULL,
            open DOUBLE NOT NULL, high DOUBLE NOT NULL,
            low DOUBLE NOT NULL, close DOUBLE NOT NULL,
            volume BIGINT, volume_data_complete BOOLEAN NOT NULL,
            bar_count INT NOT NULL
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.agg_asx_index_5m_ma (
            symbol STRING NOT NULL, bar_ts TIMESTAMP NOT NULL,
            ma5 DOUBLE, ma20 DOUBLE
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.dim_index (
            symbol STRING NOT NULL, name STRING
        ) USING DELTA"""
    )
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.dim_date (
            date DATE NOT NULL, year INT, month INT, day INT,
            day_of_week INT, is_weekend BOOLEAN
        ) USING DELTA"""
    )
    ensure_ops_tables(spark, catalog)
    ensure_dq_tables(spark, catalog)


@dataclass
class SilverBatchBuild:
    """Parsed + classified candidates for one batch (before resolution).

    Produced by :func:`build_silver_batch`, the single parse/DQ/
    classify path shared by ``merge_silver`` and the Historical
    Backfill conflict preview — no second transformation path.
    """

    candidates: list[SilverCandidate]
    quarantine_records: list
    pending_items: list[dict]
    evaluations: list
    failed_payloads: list
    counts: dict[str, int]
    active_rules: tuple


def build_silver_batch(
    rows: list,
    *,
    rules: Any | None = None,
    approved_override: bool = False,
    run_id: str | None = None,
    now: datetime | None = None,
) -> SilverBatchBuild:
    """Parse + DQ + classify collected batch rows into Silver candidates.

    Shared parse/DQ/classify path (``dq.evaluate_payload`` runs in
    Python; the winners are resolved later by ``apply_silver_batch``).
    ``approved_override`` bypasses AGE ROUTING only: a valid >24h bar
    becomes a candidate instead of a historical work item. It never
    bypasses DQ, and it never bypasses the offset guard on its own —
    only a Yahoo-override row (``is_yahoo_override``) may supersede
    Kafka-offset precedence, and its durable marker is set on the
    candidate (``override_replay_id``) so the Silver row records it.
    """
    from asx_index.dq import (
        DISPOSITION_FAILED,
        DISPOSITION_WARNED,
        default_rules,
        evaluate_payload,
    )

    now = now or datetime.now(UTC)
    active_rules = tuple(rules) if rules is not None else default_rules()
    candidates: list[SilverCandidate] = []
    quarantine_records: list = []
    pending_items: list[dict] = []
    evaluations: list = []
    failed_payloads: list = []
    counts = {
        "rows_in": len(rows),
        "valid": 0,
        "invalid": 0,
        "warned": 0,
        "normal": 0,
        "automatic_late": 0,
        "historical_pending": 0,
        "approved_backfill": 0,
    }
    for row in rows:
        value = bytes(row["value"]) if row["value"] is not None else b""
        payload = evaluate_payload(
            value,
            topic=row["topic"],
            partition=row["partition"],
            offset=row["offset"],
            kafka_timestamp=row["timestamp"],
            expected_symbol="^AXJO",
            rules=active_rules,
        )
        evaluations.append(payload.record_evaluation)
        if payload.quarantine is not None:
            counts["invalid"] += 1
            quarantine_records.append(payload.quarantine)
            if (
                payload.record_evaluation.disposition == DISPOSITION_FAILED
            ):
                failed_payloads.append(payload)
            continue
        counts["valid"] += 1
        if payload.record_evaluation.disposition == DISPOSITION_WARNED:
            counts["warned"] += 1
        assert payload.bar is not None
        bar = payload.bar
        arrival = row["timestamp"] or now
        if arrival.tzinfo is None:
            arrival = arrival.replace(tzinfo=UTC)
        classification = classify_arrival(bar.bar_ts, arrival)
        counts[classification.category] += 1
        candidate = SilverCandidate(
            symbol=bar.symbol,
            bar_ts=bar.bar_ts,
            open=bar.open,
            high=bar.high,
            low=bar.low,
            close=bar.close,
            volume=bar.volume,
            topic=row["topic"],
            partition=row["partition"],
            offset=row["offset"],
            kafka_timestamp=row["timestamp"],
            # Audit M3: the payload's ingestion-mode marker travels
            # with the candidate so a replay cannot gain authority
            # from its new Kafka offset.
            ingestion_mode=bar.ingestion_mode,
            # Approved Historical Backfill (Phase 5): the override
            # applies to every candidate in this batch, not only to
            # >24h bars — a backfill interval may also contain recent
            # bars, and an approved replay must be able to correct
            # them. DQ still ran above; the flag bypasses AGE ROUTING
            # only. The offset guard is bypassed only by a Yahoo
            # override row (audit H1); its durable marker is set
            # below so the Silver row records it.
            approved_override=approved_override,
            replay_run_id=run_id if approved_override else None,
            override_replay_id=(
                run_id
                if is_yahoo_override(
                    row["topic"], row["offset"], approved_override
                )
                else None
            ),
        )
        if (
            classification.category == HISTORICAL_PENDING
            and approved_override
        ):
            # Approved Historical Backfill: the bar lands in Silver
            # instead of being routed to a work item again.
            counts["approved_backfill"] += 1
            candidates.append(candidate)
            continue
        if classification.category == HISTORICAL_PENDING:
            pending_items.append(
                {
                    "work_item_id": historical_work_item_id(
                        row["topic"], row["partition"], row["offset"]
                    ),
                    "symbol": bar.symbol,
                    "bar_ts": bar.bar_ts,
                    "topic": row["topic"],
                    "partition": row["partition"],
                    "offset": row["offset"],
                    "detected_at": now,
                    "status": "PENDING",
                    "approved_by": None,
                    "replay_run_id": None,
                    "completed_at": None,
                    "error_details": (
                        f"valid bar older than 24h (effective age "
                        f"{classification.effective_age}); routed to "
                        f"controlled Historical Backfill, not quarantined"
                    ),
                }
            )
            continue
        candidates.append(candidate)
    return SilverBatchBuild(
        candidates=candidates,
        quarantine_records=quarantine_records,
        pending_items=pending_items,
        evaluations=evaluations,
        failed_payloads=failed_payloads,
        counts=counts,
        active_rules=active_rules,
    )


def merge_silver(
    batch_df: object,
    catalog: str,
    *,
    batch_id: int | None = None,
    run_id: str | None = None,
    rules: Any | None = None,
    approved_override: bool = False,
    spark: Any | None = None,
) -> dict:
    """Idempotently MERGE one Bronze micro-batch into Silver.

    ``batch_df`` is the Bronze streaming batch (Kafka key/value/topic/
    partition/offset/timestamp). Shared parse + DQ evaluation
    (``dq.evaluate_payload``) runs in Python; the winners are written
    with a Delta MERGE on (symbol, bar_ts). Valid >24h bars become
    historical work items; invalid payloads go to ``ops.quarantine``
    and unresolved ADR-001 correction conflicts are quarantined for
    review — never silently resolved. Per-rule metrics are written to
    ``ops.dq_results`` with deterministic evaluation ids. If any record
    fails a ``fail``-action rule, evidence is recorded first and then
    :class:`asx_index.dq.DataQualityError` is raised (never swallowed).

    ``batch_id`` (the foreachBatch id) and ``run_id`` make the DQ
    evaluation ids deterministic. When omitted, ``batch_id`` defaults
    to ``"unknown"`` and ``run_id`` to ``None`` — there is no fallback
    to the batch's offset range, so every batch without them hashes
    to the same evaluation ids and each batch's ``dq_results`` MERGE
    overwrites the previous batch's rows. Callers must pass
    ``batch_id`` (and a ``run_id`` when one exists) to keep per-batch
    DQ history. ``approved_override`` is the Phase 5
    Historical Backfill approval flag, wired here so the Phase 4
    quarantine-review tool can reprocess an approved record: a valid
    >24h bar is then inserted into Silver instead of being routed to
    a work item again. It bypasses AGE ROUTING only — never DQ, and
    never the offset guard on its own. Only a Yahoo-override row
    (topic ``"yahoo"``, sentinel offset -1, ``is_yahoo_override``)
    may supersede Kafka-offset precedence, and its durable marker
    (``override_replay_id``) is persisted on the Silver row so a
    later Kafka/Bronze replay cannot silently undo the correction
    (Phase 5 audit H1). Returns a summary dict of counts.

    NOTE: no ``.withWatermark()`` and no ``.dropDuplicates()`` are used
    as Silver dedup — correctness comes from foreachBatch + deterministic
    dedup + MERGE (phase-3 plan §5.2). Age is routing, never a DQ
    failure: a valid >24h bar is never quarantined merely for age.

    ``spark`` is the SparkSession to run DDL/MERGE against. Callers on
    Databricks Serverless (Spark Connect) MUST pass it: deriving the
    session from ``batch_df.sql_ctx.sparkSession`` is broken there —
    a Connect DataFrame has no ``sql_ctx`` attribute, and attribute
    access silently returns a ``Column`` (``batch_df.sql_ctx`` →
    ``Column("sql_ctx")``), so the first DDL call fails with
    ``TypeError: 'Column' object is not callable`` (seen live
    2026-12-10). When ``spark`` is omitted the old derivation is kept
    for classic Spark / local fakes.
    """

    from asx_index.dq import (
        ACTION_FAIL,
        DataQualityError,
        conflict_quarantine_record,
        dq_result_rows,
        quarantine_bad_rows,
        summarize_evaluations,
    )
    from asx_index.ops import ensure_dq_tables, ensure_ops_tables, write_dq_results

    if spark is None:
        spark = batch_df.sql_ctx.sparkSession  # type: ignore[attr-defined]
    ensure_ops_tables(spark, catalog)
    ensure_dq_tables(spark, catalog)
    now = datetime.now(UTC)
    rows = batch_df.collect()  # type: ignore[attr-defined]
    dataset = f"{catalog}.silver.asx_index_5m"
    batch_label = batch_id if batch_id is not None else "unknown"
    built = build_silver_batch(
        rows,
        rules=rules,
        approved_override=approved_override,
        run_id=run_id,
        now=now,
    )
    candidates = built.candidates
    quarantine_records = built.quarantine_records
    pending_items = built.pending_items
    evaluations = built.evaluations
    failed_payloads = built.failed_payloads
    counts = built.counts
    active_rules = built.active_rules

    accepted = _read_silver_accepted(spark, catalog, candidates)
    outcome = apply_silver_batch(candidates, accepted)
    winners = outcome.inserts + outcome.updates
    # Unresolved correction conflicts are quarantined for review —
    # never silently resolved by picking an offset.
    for conflict in outcome.conflicts:
        for candidate in conflict.candidates:
            quarantine_records.append(
                conflict_quarantine_record(
                    symbol=candidate.symbol,
                    bar_ts=candidate.bar_ts,
                    open_=candidate.open,
                    high=candidate.high,
                    low=candidate.low,
                    close=candidate.close,
                    volume=candidate.volume,
                    topic=candidate.topic,
                    partition=candidate.partition,
                    offset=candidate.offset,
                    reason=conflict.reason,
                    kafka_timestamp=candidate.kafka_timestamp,
                )
            )
    if winners:
        _merge_winners(spark, catalog, winners, now)
    if quarantine_records:
        quarantine_bad_rows(
            spark, catalog, quarantine_records, detected_at=now
        )
    if pending_items:
        _merge_work_items(spark, catalog, pending_items)
    # DQ metrics: one row per evaluated rule (PASS rows included),
    # deterministic evaluation ids — a replay replaces, never adds.
    result = summarize_evaluations(evaluations)
    write_dq_results(
        spark,
        catalog,
        dq_result_rows(
            dataset=dataset,
            batch_id=batch_label,
            run_id=run_id,
            rules=active_rules,
            result=result,
            evaluated_at=now,
        ),
    )
    counts.update(
        {
            "inserts": len(outcome.inserts),
            "updates": len(outcome.updates),
            "noops": len(outcome.noops),
            "stale": len(outcome.stale),
            "conflicts": len(outcome.conflicts),
            "work_items": len(pending_items),
            "quarantine": len(quarantine_records),
            "dq_failed": len(failed_payloads),
        }
    )
    # Fail the batch only after all evidence is recorded — never
    # report task success when a fail-action rule fired.
    if failed_payloads:
        failed_rules = sorted(
            {
                name
                for payload in failed_payloads
                for name in payload.record_evaluation.failed_for(ACTION_FAIL)
            }
        )
        raise DataQualityError(
            f"data-quality FAIL in Silver batch {batch_label}: "
            f"{len(failed_payloads)} record(s) failed fail-action rules: "
            f"{failed_rules}",
            rule_names=tuple(failed_rules),
            failed_rows=len(failed_payloads),
        )
    return counts


def _read_silver_accepted(
    spark: object, catalog: str, candidates: list[SilverCandidate]
) -> dict[tuple[str, datetime], SilverCandidate]:
    """Current Silver rows for the candidate keys (small: one symbol)."""
    if not candidates:
        return {}
    # NOTE (2026-12-10, live Silver failure): the previous form used a
    # row-value IN — WHERE (symbol, UNIX_TIMESTAMP(bar_ts)) IN
    # (('^AXJO', 17968...), ...) — which Spark rejects with
    # DATATYPE_MISMATCH: the row constructor's struct fields get
    # different names on the two sides ((symbol, col2) vs (col1, col2)),
    # so the structs are not the same type. Compare scalars instead,
    # grouped by symbol; UNIX_TIMESTAMP(bar_ts) is epoch seconds, the
    # same instant as int(bar_ts.timestamp()). Epochs are deduped per
    # symbol (a batch can hold the same bar twice).
    by_symbol: dict[str, set[int]] = {}
    for c in candidates:
        by_symbol.setdefault(c.symbol, set()).add(int(c.bar_ts.timestamp()))
    conds = []
    for symbol, epochs in sorted(by_symbol.items()):
        escaped = symbol.replace("'", "''")
        epochs_csv = ", ".join(str(e) for e in sorted(epochs))
        conds.append(
            f"(symbol = '{escaped}' AND UNIX_TIMESTAMP(bar_ts) IN ({epochs_csv}))"
        )
    where = " OR ".join(conds)
    rows = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT symbol, bar_ts, open, high, low, close, volume,
            topic, partition, offset, kafka_timestamp,
            override_replay_id
            FROM {catalog}.silver.asx_index_5m
            WHERE {where}"""
    ).collect()
    accepted = {}
    for r in rows:
        bar_ts = r["bar_ts"]
        if bar_ts.tzinfo is None:
            bar_ts = bar_ts.replace(tzinfo=UTC)
        accepted[(r["symbol"], bar_ts)] = SilverCandidate(
            symbol=r["symbol"],
            bar_ts=bar_ts,
            open=r["open"],
            high=r["high"],
            low=r["low"],
            close=r["close"],
            volume=r["volume"],
            topic=r["topic"],
            partition=r["partition"],
            offset=r["offset"],
            kafka_timestamp=r["kafka_timestamp"],
            # Durable approved-Yahoo-override marker (audit H1): a
            # row written by an approved Yahoo override cannot be
            # beaten by plain offset ordering.
            override_replay_id=r["override_replay_id"],
        )
    return accepted


@with_delta_retry()
def _merge_winners(
    spark: object, catalog: str, winners: list[SilverCandidate], now: datetime
) -> None:
    """Delta MERGE of winning candidates into Silver (temp view).

    Transient concurrent-write conflicts are retried (5 total
    attempts, Phase 5); permanent failures fail fast. The explicit
    ``SILVER_WINNERS_SCHEMA`` keeps all-None columns (``volume``,
    ``kafka_timestamp``, ``override_replay_id``) typed instead of
    NullType (Phase 5 audit M1).
    """
    from asx_index.schema import SILVER_WINNERS_SCHEMA

    data = [
        (
            w.symbol,
            w.bar_ts,
            w.open,
            w.high,
            w.low,
            w.close,
            w.volume,
            now,
            w.topic,
            w.partition,
            w.offset,
            w.kafka_timestamp,
            w.to_bar_record().fingerprint(),
            w.override_replay_id,
        )
        for w in winners
    ]
    df = spark.createDataFrame(  # type: ignore[attr-defined]
        data,
        schema=SILVER_WINNERS_SCHEMA,
    )
    df.createOrReplaceTempView("silver_winners")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.silver.asx_index_5m AS t
            USING silver_winners AS s
            ON t.symbol = s.symbol AND t.bar_ts = s.bar_ts
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


@with_delta_retry()
def _merge_work_items(
    spark: object, catalog: str, rows: list[dict]
) -> None:
    """MERGE historical work items by work_item_id (idempotent).

    Explicit ``WORK_ITEM_SCHEMA`` (audit M1): the nullable audit
    columns (``approved_by``, ``replay_run_id``, ``completed_at``,
    ``error_details``) are usually all None in a batch.
    """
    from asx_index.schema import WORK_ITEM_SCHEMA

    df = spark.createDataFrame(rows, schema=WORK_ITEM_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("work_items_batch")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.ops.historical_work_items AS t
            USING work_items_batch AS s
            ON t.work_item_id = s.work_item_id
            WHEN NOT MATCHED THEN INSERT *"""
    )


# ---------------------------------------------------------------------------
# CDF cursors and Gold consumers (Spark / Delta)
# ---------------------------------------------------------------------------


def get_cdf_cursor(
    spark: object, consumer_name: str, catalog: str = "asx_dev"
) -> int | None:
    """Return the last committed CDF version for a Gold consumer.

    Returns None when the consumer has never committed (bootstrap)."""
    rows = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT last_committed_version FROM {catalog}.ops.watermarks
            WHERE consumer_name = '{consumer_name}'"""
    ).collect()
    if not rows:
        return None
    return int(rows[0][0])


def advance_cdf_cursor(
    spark: object,
    consumer_name: str,
    new_version: int,
    run_id: str | None = None,
    catalog: str = "asx_dev",
) -> None:
    """Advance one consumer's cursor, monotonically (conditional MERGE).

    Raises on regression. Call only after the consumer's target write and
    matching gate have passed. Transient concurrent-write conflicts are
    retried (5 total attempts, Phase 5); the MERGE is conditional, so a
    retry can never move the cursor backwards.
    """

    current = get_cdf_cursor(spark, consumer_name, catalog)
    validate_cursor_advance(current, new_version)
    now = datetime.now(UTC)
    sql = spark.sql  # type: ignore[attr-defined]
    sql(
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.watermarks (
            consumer_name STRING NOT NULL, last_committed_version BIGINT NOT NULL,
            updated_at TIMESTAMP NOT NULL, run_id STRING, status STRING NOT NULL
        ) USING DELTA"""
    )
    run_value = f"'{run_id}'" if run_id else "NULL"
    retry_with_budget(
        lambda: sql(
            f"""MERGE INTO {catalog}.ops.watermarks AS t
            USING (SELECT '{consumer_name}' AS consumer_name,
                          {new_version} AS last_committed_version,
                          TIMESTAMP '{now.strftime('%Y-%m-%d %H:%M:%S')}' AS updated_at,
                          {run_value} AS run_id,
                          'COMMITTED' AS status) AS s
            ON t.consumer_name = s.consumer_name
            WHEN MATCHED AND s.last_committed_version > t.last_committed_version
              THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
        ),
        max_attempts=DELTA_MAX_ATTEMPTS,
        retryable=is_transient_delta_error,
    )


def _silver_current_version(spark: object, catalog: str) -> int:
    rows = spark.sql(  # type: ignore[attr-defined]
        f"DESCRIBE HISTORY {catalog}.silver.asx_index_5m"
    ).collect()
    return max(int(r["version"]) for r in rows)


def silver_current_version(spark: object, catalog: str) -> int:
    """Current Silver Delta version (public wrapper)."""
    return _silver_current_version(spark, catalog)


def _dedupe_cdf_fact_rows(rows: list[dict]) -> list[dict]:
    """Keep the latest postimage per (symbol, bar_ts) by _commit_version.

    One bar corrected twice inside a single Gold window yields two
    postimages for the same business key in one CDF range; feeding
    both to the gate fails ``gold_fact_unique_key`` and the fact
    consumer stalls — the cursor never advances past the range.
    Rows without ``_commit_version`` (e.g. bootstrap SELECTs) keep
    their first occurrence. Input order is otherwise preserved.
    """
    latest: dict[tuple, dict] = {}
    order: list[tuple] = []
    for row in rows:
        key = (row["symbol"], row["bar_ts"])
        version = row.get("_commit_version") or 0
        prev = latest.get(key)
        if prev is None:
            latest[key] = row
            order.append(key)
        elif version > (prev.get("_commit_version") or 0):
            latest[key] = row
    return [latest[k] for k in order]


def _read_cdf_range(
    spark: object, catalog: str, start_version: int, end_version: int
) -> object:
    """Silver CDF changes in [start_version, end_version]."""
    return (
        spark.read.format("delta")  # type: ignore[attr-defined]
        .option("readChangeFeed", "true")
        .option("startingVersion", start_version)
        .option("endingVersion", end_version)
        .table(f"{catalog}.silver.asx_index_5m")
    )


@dataclass
class GoldCandidate:
    """A prepared, not-yet-published Gold candidate (Phase 4, DQ6).

    Prepare → gate → publish. The candidate carries the exact CDF
    version range it was computed from, its content fingerprint, and
    the gate decision; ``publish_gold_candidate`` refuses to write
    unless the gate PASSED for exactly this candidate, and only then
    marks the gate published and advances the cursor.
    """

    consumer: str
    version_start: int  # first CDF version consumed (0 on bootstrap)
    version_end: int  # current Silver version at prepare time
    rows: list[dict]
    fingerprint: str
    decision: Any | None = None

    @property
    def gate_id(self) -> str | None:
        return self.decision.gate_id if self.decision is not None else None

    @property
    def gate_status(self) -> str | None:
        return self.decision.status if self.decision is not None else None


def prepare_gold_candidate(
    spark: object,
    catalog: str,
    consumer: str,
    version_start: int,
    version_end: int,
    rows: list[dict],
    *,
    bars: Any | None = None,
) -> GoldCandidate:
    """Evaluate a Gold candidate against the version-bound gate (DQ6).

    Fingerprints the candidate rows, evaluates
    ``dq.evaluate_gold_gate`` for exactly this CDF range, and persists
    the decision to ``ops.dq_gate_results`` (``published_at`` NULL).
    Does NOT write the target table and does NOT advance the cursor —
    that is ``publish_gold_candidate``'s job, and only on PASS.

    ``bars`` is the Silver evidence the gate's consistency checks
    need: a flat ``BarRecord`` list for ``gold_fact``/``gold_ma``, or
    a ``(symbol, trading_date) -> bars`` dict for ``gold_daily``
    (flattened here). A missing evidence input for a non-empty daily
    or MA candidate is a gate ERROR, never a silent pass.
    """
    from asx_index.dq import evaluate_gold_gate
    from asx_index.ops import write_gate_result

    fingerprint = candidate_fingerprint(rows)
    if isinstance(bars, dict):
        silver_bars = [b for group in bars.values() for b in group]
    else:
        silver_bars = bars
    decision = evaluate_gold_gate(
        consumer,
        version_start,
        version_end,
        rows,
        silver_bars=silver_bars,
    )
    write_gate_result(spark, catalog, decision)
    return GoldCandidate(
        consumer=consumer,
        version_start=version_start,
        version_end=version_end,
        rows=rows,
        fingerprint=fingerprint,
        decision=decision,
    )


def publish_gold_candidate(
    spark: object,
    catalog: str,
    candidate: GoldCandidate,
    write_fn: Any,
    *,
    run_id: str | None = None,
) -> None:
    """Publish a gated Gold candidate, then mark and advance (DQ6).

    ``write_fn`` is a zero-arg callable performing the target MERGE.
    Raises :class:`asx_index.dq.DataQualityError` (via
    ``require_gate_pass``) when the gate is FAIL or ERROR — the target
    write and the cursor advance are both blocked. The gate decision
    is also re-bound to the candidate rows here: a PASS decision for
    a different candidate (different fingerprint) can never authorize
    this publish. On success the gate row gets ``published_at`` and
    the consumer cursor advances to ``candidate.version_end``.
    """
    from asx_index.dq import DataQualityError, require_gate_pass
    from asx_index.ops import mark_gate_published

    if candidate.decision is None:
        raise DataQualityError(
            f"gold candidate for {candidate.consumer} was never gated"
        )
    if candidate_fingerprint(candidate.rows) != candidate.decision.candidate_id:
        raise DataQualityError(
            f"gate decision {candidate.decision.gate_id} does not match "
            f"the candidate rows for {candidate.consumer} "
            f"versions {candidate.version_start}..{candidate.version_end}: "
            "an old PASS cannot authorize a new candidate"
        )
    require_gate_pass(candidate.decision)
    # The target MERGE is idempotent (keyed on the business key), so a
    # transient concurrent-write conflict may be retried (5 total
    # attempts, Phase 5). The cursor advance below runs after this
    # returns, so a crash between the two is recovered by replaying
    # the same CDF range.
    retry_with_budget(
        write_fn,
        max_attempts=DELTA_MAX_ATTEMPTS,
        retryable=is_transient_delta_error,
    )
    assert candidate.gate_id is not None
    mark_gate_published(spark, catalog, candidate.gate_id, datetime.now(UTC))
    advance_cdf_cursor(
        spark, candidate.consumer, candidate.version_end, run_id, catalog
    )


def gold_candidate_rows(
    spark: object, catalog: str, consumer: str, version_start: int, version_end: int
) -> tuple[list[dict], Any | None]:
    """Build the gate candidate rows for one consumer over a CDF range.

    Shared by the ``ops/dq_gate.py`` entrypoint; the ``apply_gold_*``
    consumers build their candidates inline with the same construction
    (same CDF range, same recomputation helpers). ``version_start`` is
    the first CDF version consumed (0 = bootstrap from the full Silver
    table). Returns ``(rows, bars)`` where ``bars`` is the Silver
    evidence the gate's consistency checks need (``None`` for
    ``gold_fact``; a ``(symbol, date) -> bars`` dict for ``gold_daily``;
    the full bar history for ``gold_ma``).
    """
    from asx_index.parse import SYDNEY_TZ

    if consumer == "gold_fact":
        if version_start == 0:
            rows = spark.sql(  # type: ignore[attr-defined]
                f"SELECT * FROM {catalog}.silver.asx_index_5m"
            ).collect()
            return [dict(r.asDict()) for r in rows], None
        cdf = _read_cdf_range(spark, catalog, version_start, version_end)
        changes = cdf.filter(
            "_change_type IN ('insert', 'update_postimage')"
        ).collect()
        return (
            _dedupe_cdf_fact_rows([dict(r.asDict()) for r in changes]),
            None,
        )
    if consumer == "gold_daily":
        if version_start == 0:
            dates = spark.sql(  # type: ignore[attr-defined]
                f"""SELECT DISTINCT symbol,
                    CAST(from_utc_timestamp(bar_ts, 'Australia/Sydney') AS DATE)
                      AS trading_date
                    FROM {catalog}.silver.asx_index_5m"""
            ).collect()
            affected = {(r["symbol"], r["trading_date"]) for r in dates}
        else:
            cdf = _read_cdf_range(spark, catalog, version_start, version_end)
            changed = cdf.filter(
                "_change_type IN ('insert', 'update_postimage')"
            ).collect()
            affected = {
                (r["symbol"], r["bar_ts"].astimezone(SYDNEY_TZ).date())
                for r in changed
            }
        daily_rows, bars_by_date = _compute_daily_rows(
            spark, catalog, affected
        )
        return daily_rows, bars_by_date
    if consumer == "gold_ma":
        if version_start == 0:
            all_rows = spark.sql(  # type: ignore[attr-defined]
                f"SELECT DISTINCT bar_ts FROM {catalog}.silver.asx_index_5m"
            ).collect()
            changed_ts = {r["bar_ts"] for r in all_rows}
        else:
            cdf = _read_cdf_range(spark, catalog, version_start, version_end)
            changed = cdf.filter(
                "_change_type IN ('insert', 'update_postimage')"
            ).collect()
            changed_ts = {r["bar_ts"] for r in changed}
        ma_rows, bars = _compute_ma_rows(spark, catalog, changed_ts)
        return ma_rows, bars
    raise ValueError(f"unknown Gold consumer: {consumer!r}")


def apply_gold_fact(
    spark: object, catalog: str, *, run_id: str | None = None
) -> dict:
    """Incremental Gold fact load for one consumer run.

    Bootstrap (no cursor): full snapshot MERGE of Silver, then set the
    cursor to the current Silver version. Otherwise process the bounded
    CDF range (cursor+1 .. current version); re-running the same range
    is safe (idempotent MERGE). The candidate is gated (DQ6) before
    publish; FAIL/ERROR blocks the write and the cursor advance.
    Returns a summary dict.
    """
    cursor = get_cdf_cursor(spark, "gold_fact", catalog)
    current = _silver_current_version(spark, catalog)
    if cursor is None:
        rows = spark.sql(  # type: ignore[attr-defined]
            f"SELECT * FROM {catalog}.silver.asx_index_5m"
        ).collect()
        candidate = prepare_gold_candidate(
            spark,
            catalog,
            "gold_fact",
            0,
            current,
            [dict(r.asDict()) for r in rows],
        )
        publish_gold_candidate(
            spark,
            catalog,
            candidate,
            lambda: _merge_fact_snapshot(spark, catalog, candidate.rows),
            run_id=run_id,
        )
        return {
            "consumer": "gold_fact",
            "mode": "bootstrap",
            "version": current,
            "gate_id": candidate.gate_id,
            "gate_status": candidate.gate_status,
        }
    if cursor >= current:
        return {"consumer": "gold_fact", "mode": "up_to_date", "version": current}
    cdf = _read_cdf_range(spark, catalog, cursor + 1, current)
    changes = cdf.filter("_change_type IN ('insert', 'update_postimage')").collect()
    rows = _dedupe_cdf_fact_rows([dict(r.asDict()) for r in changes])
    candidate = prepare_gold_candidate(
        spark,
        catalog,
        "gold_fact",
        cursor + 1,
        current,
        rows,
    )
    publish_gold_candidate(
        spark,
        catalog,
        candidate,
        lambda: _merge_fact_snapshot(spark, catalog, candidate.rows),
        run_id=run_id,
    )
    return {
        "consumer": "gold_fact",
        "mode": "incremental",
        "from_version": cursor + 1,
        "to_version": current,
        "rows": len(rows),
        "gate_id": candidate.gate_id,
        "gate_status": candidate.gate_status,
    }


def _merge_fact_snapshot(spark: object, catalog: str, rows: list) -> None:
    """MERGE pre-computed, gate-checked fact rows into Gold.

    Explicit ``FACT_CANDIDATE_SCHEMA`` (audit M1): ``volume`` is None
    for every bar of an index, so an inferred schema would be NullType.
    """
    from asx_index.schema import FACT_CANDIDATE_SCHEMA

    data = [
        (
            r["symbol"],
            r["bar_ts"],
            r["open"],
            r["high"],
            r["low"],
            r["close"],
            r["volume"],
            r["topic"],
            r["partition"],
            r["offset"],
            r["fingerprint"],
        )
        for r in rows
    ]
    if not data:
        return
    df = spark.createDataFrame(  # type: ignore[attr-defined]
        data,
        schema=FACT_CANDIDATE_SCHEMA,
    )
    df.createOrReplaceTempView("fact_candidate")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.gold.fact_asx_index_5m AS t
            USING fact_candidate AS s
            ON t.symbol = s.symbol AND t.bar_ts = s.bar_ts
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


def apply_gold_daily(
    spark: object, catalog: str, *, run_id: str | None = None
) -> dict:
    """Recompute affected Sydney trading days from the CDF range, then
    MERGE daily aggregates and advance the ``gold_daily`` cursor."""
    from asx_index.parse import SYDNEY_TZ

    cursor = get_cdf_cursor(spark, "gold_daily", catalog)
    current = _silver_current_version(spark, catalog)
    if cursor is None:
        start_version, affected = 0, None
    elif cursor >= current:
        return {"consumer": "gold_daily", "mode": "up_to_date", "version": current}
    else:
        start_version = cursor + 1
        cdf = _read_cdf_range(spark, catalog, start_version, current)
        changed = cdf.filter(
            "_change_type IN ('insert', 'update_postimage')"
        ).collect()
        affected = {
            (r["symbol"], r["bar_ts"].astimezone(SYDNEY_TZ).date())
            for r in changed
        }
    if affected is None:
        # Bootstrap: all distinct Sydney dates in Silver.
        dates = spark.sql(  # type: ignore[attr-defined]
            f"""SELECT DISTINCT symbol,
                CAST(from_utc_timestamp(bar_ts, 'Australia/Sydney') AS DATE) AS trading_date
                FROM {catalog}.silver.asx_index_5m"""
        ).collect()
        affected = {(r["symbol"], r["trading_date"]) for r in dates}
    if not affected:
        advance_cdf_cursor(spark, "gold_daily", current, run_id, catalog)
        return {"consumer": "gold_daily", "mode": "no_affected_dates",
                "version": current}
    daily_rows, bars_by_date = _compute_daily_rows(spark, catalog, affected)
    candidate = prepare_gold_candidate(
        spark,
        catalog,
        "gold_daily",
        0 if cursor is None else cursor + 1,
        current,
        daily_rows,
        bars=bars_by_date,
    )
    publish_gold_candidate(
        spark,
        catalog,
        candidate,
        lambda: _merge_daily_rows(spark, catalog, candidate.rows),
        run_id=run_id,
    )
    return {
        "consumer": "gold_daily",
        "mode": "bootstrap" if cursor is None else "incremental",
        "to_version": current,
        "dates": sorted(f"{s}:{d}" for s, d in affected),
        "gate_id": candidate.gate_id,
        "gate_status": candidate.gate_status,
    }


def _compute_daily_rows(
    spark: object, catalog: str, affected: set[tuple[str, date]]
) -> tuple[list[dict], dict[tuple[str, date], list[BarRecord]]]:
    """Recompute each affected (symbol, trading_date) from full Silver.

    Returns ``(daily_rows, bars_by_date)``: the daily aggregates plus
    the full Silver bars behind each date, which the DQ6 gate uses
    for the daily-consistency check.
    """
    from asx_index.parse import BarRecord

    rows_out: list[dict] = []
    bars_by_date: dict[tuple[str, date], list[BarRecord]] = {}
    for symbol, trading_date in sorted(affected):
        rows = spark.sql(  # type: ignore[attr-defined]
            f"""SELECT symbol, bar_ts, open, high, low, close, volume
                FROM {catalog}.silver.asx_index_5m
                WHERE symbol = '{symbol}'
                  AND CAST(from_utc_timestamp(bar_ts, 'Australia/Sydney') AS DATE)
                      = DATE '{trading_date.isoformat()}'
                ORDER BY bar_ts"""
        ).collect()
        bars = [
            BarRecord(
                symbol=r["symbol"],
                bar_ts=r["bar_ts"],
                open=r["open"],
                high=r["high"],
                low=r["low"],
                close=r["close"],
                volume=r["volume"],
                trading_date=trading_date,
            )
            for r in rows
        ]
        bars_by_date[(symbol, trading_date)] = bars
        agg = compute_daily_aggregate(symbol, trading_date, bars)
        if agg is None:
            continue
        rows_out.append(
            {
                "symbol": agg.symbol,
                "trading_date": agg.trading_date,
                "open": agg.open,
                "high": agg.high,
                "low": agg.low,
                "close": agg.close,
                "volume": agg.volume,
                "volume_data_complete": agg.volume_data_complete,
                "bar_count": agg.bar_count,
            }
        )
    return rows_out, bars_by_date


def _merge_daily_rows(
    spark: object, catalog: str, rows_out: list[dict]
) -> None:
    """MERGE pre-computed, gate-checked daily rows into Gold.

    Explicit ``DAILY_CANDIDATE_SCHEMA`` (audit M1): ``volume`` is
    None whenever any contributing bar's volume is missing.
    """
    from asx_index.schema import DAILY_CANDIDATE_SCHEMA

    if not rows_out:
        return
    df = spark.createDataFrame(rows_out, schema=DAILY_CANDIDATE_SCHEMA)  # type: ignore[attr-defined]
    df.createOrReplaceTempView("daily_candidate")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.gold.agg_daily_asx_index AS t
            USING daily_candidate AS s
            ON t.symbol = s.symbol AND t.trading_date = s.trading_date
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


def apply_gold_ma(
    spark: object, catalog: str, *, run_id: str | None = None
) -> dict:
    """Hourly CDF incremental batch for MA5/MA20 (NOT a continuous stream).

    Reads the CDF range, finds changed bar timestamps, and recomputes
    the affected MA rows with the ONE shared function
    (:func:`recompute_ma_after_change`, ADR-004). Advances the
    ``gold_ma`` cursor only after the MERGE succeeds.
    """
    cursor = get_cdf_cursor(spark, "gold_ma", catalog)
    current = _silver_current_version(spark, catalog)
    if cursor is None:
        start_version = 0
        changed_ts: set[datetime] | None = None
    elif cursor >= current:
        return {"consumer": "gold_ma", "mode": "up_to_date", "version": current}
    else:
        start_version = cursor + 1
        cdf = _read_cdf_range(spark, catalog, start_version, current)
        changed = cdf.filter(
            "_change_type IN ('insert', 'update_postimage')"
        ).collect()
        changed_ts = {r["bar_ts"] for r in changed}
    if changed_ts is None:
        # Bootstrap: every bar is "changed".
        all_rows = spark.sql(  # type: ignore[attr-defined]
            f"SELECT DISTINCT bar_ts FROM {catalog}.silver.asx_index_5m"
        ).collect()
        changed_ts = {r["bar_ts"] for r in all_rows}
    if not changed_ts:
        advance_cdf_cursor(spark, "gold_ma", current, run_id, catalog)
        return {"consumer": "gold_ma", "mode": "no_changes", "version": current}
    ma_rows, bars = _compute_ma_rows(spark, catalog, changed_ts)
    candidate = prepare_gold_candidate(
        spark,
        catalog,
        "gold_ma",
        0 if cursor is None else cursor + 1,
        current,
        ma_rows,
        bars=bars,
    )
    publish_gold_candidate(
        spark,
        catalog,
        candidate,
        lambda: _merge_ma_rows(spark, catalog, candidate.rows),
        run_id=run_id,
    )
    return {
        "consumer": "gold_ma",
        "mode": "bootstrap" if cursor is None else "incremental",
        "to_version": current,
        "changed_bars": len(changed_ts),
        "gate_id": candidate.gate_id,
        "gate_status": candidate.gate_status,
    }


def _compute_ma_rows(
    spark: object, catalog: str, changed_ts: set[datetime]
) -> tuple[list[dict], list[BarRecord]]:
    """Recompute MA rows affected by the changed bars (shared function).

    Returns ``(ma_rows, bars)``: the candidate MA rows as plain dicts
    plus the full Silver bar history behind them, which the DQ6 gate
    uses for the MA-consistency check.
    """
    from asx_index.parse import BarRecord

    all_rows = spark.sql(  # type: ignore[attr-defined]
        f"""SELECT symbol, bar_ts, open, high, low, close, volume
            FROM {catalog}.silver.asx_index_5m ORDER BY bar_ts"""
    ).collect()
    bars = [
        BarRecord(
            symbol=r["symbol"],
            bar_ts=r["bar_ts"],
            open=r["open"],
            high=r["high"],
            low=r["low"],
            close=r["close"],
            volume=r["volume"],
            trading_date=r["bar_ts"].date(),
        )
        for r in all_rows
    ]
    affected: dict[tuple[str, datetime], MaRow] = {}
    for ts in sorted(changed_ts):
        for row in recompute_ma_after_change(bars, ts):
            affected[(row.symbol, row.bar_ts)] = row
    ma_rows = [
        {
            "symbol": row.symbol,
            "bar_ts": row.bar_ts,
            "ma5": row.ma5,
            "ma20": row.ma20,
        }
        for row in (affected[key] for key in sorted(affected))
    ]
    return ma_rows, bars


def _merge_ma_rows(
    spark: object, catalog: str, ma_rows: list[dict] | list[MaRow]
) -> None:
    """MERGE pre-computed, gate-checked MA rows into Gold.

    Accepts plain dicts (the gated candidate) or ``MaRow`` objects.
    Explicit ``MA_CANDIDATE_SCHEMA`` (audit M1): ``ma5``/``ma20`` are
    None for every row during warm-up, so an inferred schema would
    be NullType.
    """
    from asx_index.schema import MA_CANDIDATE_SCHEMA

    if not ma_rows:
        return
    data = [
        (
            row["symbol"] if isinstance(row, dict) else row.symbol,
            row["bar_ts"] if isinstance(row, dict) else row.bar_ts,
            row["ma5"] if isinstance(row, dict) else row.ma5,
            row["ma20"] if isinstance(row, dict) else row.ma20,
        )
        for row in ma_rows
    ]
    df = spark.createDataFrame(  # type: ignore[attr-defined]
        data, schema=MA_CANDIDATE_SCHEMA
    )
    df.createOrReplaceTempView("ma_candidate")
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.gold.agg_asx_index_5m_ma AS t
            USING ma_candidate AS s
            ON t.symbol = s.symbol AND t.bar_ts = s.bar_ts
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *"""
    )


def create_dim_index(spark: object, catalog: str) -> None:
    """Idempotently create the one ^AXJO dimension row."""
    spark.sql(  # type: ignore[attr-defined]
        f"""MERGE INTO {catalog}.gold.dim_index AS t
            USING (SELECT '^AXJO' AS symbol, 'S&P/ASX 200 Index' AS name) AS s
            ON t.symbol = s.symbol
            WHEN NOT MATCHED THEN INSERT *"""
    )


def create_dim_date(spark: object, catalog: str) -> None:
    """Idempotently create the 2020-2030 calendar dimension."""
    spark.sql(  # type: ignore[attr-defined]
        f"""INSERT INTO {catalog}.gold.dim_date
            SELECT d AS date, YEAR(d) AS year, MONTH(d) AS month,
                   DAY(d) AS day, DAYOFWEEK(d) AS day_of_week,
                   DAYOFWEEK(d) IN (1, 7) AS is_weekend
            FROM (SELECT EXPLODE(SEQUENCE(
                DATE '2020-01-01', DATE '2030-12-31', INTERVAL 1 DAY)) AS d)
            WHERE d NOT IN (SELECT date FROM {catalog}.gold.dim_date)"""
    )
