# Phase 2 Capability Plan: Ingestion (Yahoo Finance → Kafka)

**Project:** `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
**Architecture baseline:** `docs/architecture.md` and `docs/architecture-decisions.md`  
**Prerequisite:** Phase 1 Foundation  
**Environment:** `dev` only  
**Status:** Planning; no implementation claimed

## 1. Objective and scope

Preserve/refactor the existing `src/ingestion/intraday_index_ingest.py` to fetch real `^AXJO` 5-minute OHLCV bars via `yfinance`, normalize timestamps and fields, and publish deterministic JSON to Kafka topic `asx_index_5m`. Keep one reusable business-logic implementation callable from VS Code CLI and future Databricks Jobs. Provide `--dry-run`, one-cycle execution, bounded `--replay`, retry, tests and a real dev Kafka round-trip. Do not implement Bronze/Silver/Gold here.

## 2. Message contract

| Element | Contract |
|---|---|
| Topic | `asx_index_5m` |
| Key | UTF-8 `symbol|bar_ts` with UTC ISO-8601 bar-start timestamp |
| Fields | `symbol` STRING `^AXJO`; `bar_ts` UTC ISO string; `open`, `high`, `low`, `close` finite numeric; `volume` nonnegative integer or null |
| Identity | (`symbol`, `bar_ts`) is the downstream business key |
| Source provenance | Kafka topic, partition, offset and broker timestamp are retained by Bronze and used for ADR-001 ordering |

For the single-symbol MVP, create/configure Kafka topic `asx_index_5m` with **exactly one partition** and keep that partition count fixed throughout the MVP. Verify the existing topic partition count before attempting to create or change it; do not modify a live topic silently. Producer should use stable key-based partitioning. Confirm the **same business key** stays in the same Kafka topic-partition under the deployed topic configuration. If partitions are changed, do not assume offsets across partitions are comparable. This is a prerequisite for Last Arrival Wins in Silver. A Kafka key is **not** a uniqueness constraint: repeat polls can send multiple messages for one bar. Preserve original offset provenance through replay rather than using replay execution time to define a new authoritative order.

## 3. Source and scheduling

- Nominal Sydney trading session: weekdays 10:00–16:00 with 5-minute starts through 15:55; use `Australia/Sydney`, not fixed UTC offset.
- Post-close grace (decided by Angela 2026-12-08, kept; extended 15 → 30 min the same evening after checking the `stock` repo: Yahoo publishes the final 15:55 bar around 16:15–16:20, so a 15-min grace ending 16:15 was borderline): the producer keeps polling until 16:30 Sydney so the final 15:55 bar is collected the same day instead of waiting until next morning. The trading session itself is still 10:00–16:00; only the fetch window extends to 16:30. Implemented as `FETCH_GRACE_AFTER_CLOSE_MINUTES = 30` in `src/ingestion/intraday_index_ingest.py`.
- Holidays/shortened sessions require a verified calendar; do not assume every weekday has 72 published bars.
- Never publish the still-forming bar. Define and test source-publication safety lag.
- Handle empty results, source limits, flat/MultiIndex Yahoo frames, timezone-aware bar starts, missing volume and provider delays.
- Normal execution should be a single cycle; scheduling belongs to deployment. `--replay` uses a bounded explicit UTC interval and may run outside market hours.
- Keep broker addresses/authentication outside Git, and do not fabricate missing historical data.

## 4. Module interfaces

| Path | Responsibility |
|---|---|
| `src/ingestion/intraday_index_ingest.py` | Fetch, normalize, validate, serialize, publish, CLI/dry-run/replay |
| `src/asx_index/schema.py` | Canonical OHLCV schema from Foundation |
| `config/asx_index.json` | Non-secret symbol, interval, topic and session config |
| `tests/unit/test_ingestion.py` | Source normalization, session, timestamps, payload fixtures |
| `tests/unit/test_kafka_producer.py` | Mock producer, delivery acknowledgments and retry failures |
| `tests/integration/test_ingestion_kafka.py` | Opt-in dev broker publish/independent consume |

Suggested pure boundaries: `fetch_bars`, `normalize_bars`, `serialize_bar`, `publish_bars`, `run_once`, `main(argv=None)`. Inject clock/source/producer for offline tests; do not parse notebook kernel arguments on import.

## 5. Error and replay policy

- Yahoo fetch: up to **3 total attempts** with bounded backoff/jitter, then fail visibly.
- Kafka: bounded retry, callback acknowledgment, poll/flush before exit; count only acknowledged sends as successful.
- Invalid OHLC or timestamps: reject and report; no partial JSON or invented volume.
- Identical payloads in one fetch: deterministically deduplicate for efficiency, but do not assume Kafka or source replay is exactly once.
- Repeat publish may generate a **new Kafka offset** for the same business key. Silver's ADR-001 Last Arrival Wins handles original Kafka source ordering, identical values as no-op, and changed values as updates; old Bronze replay must not manufacture newer source offsets.
- Dry-run must not construct/send a live Kafka producer. Backfill of valid >24-hour data is a **separate Phase 5 manual job**; this Phase 2 source `--replay` is a source republish tool and must not bypass the Phase 5 approval/reconciliation controls when used for historical correction.

## 6. Small implementation tasks

### I1. Inspect existing ingestion draft
Review existing script, imports, CLI flags, Yahoo output and Kafka/Postgres legacy assumptions. Preserve working code. **Evidence:** import-safe inventory. **Commit:** `docs: inventory ingestion draft`.

### I2. Fetch and normalize source bars
Inject `yfinance` adapter; handle MultiIndex, UTC/Sydney conversion, OHLC validation, null volume, 5-minute alignment and completed-bar cutoff. **Evidence:** fixture tests. **Commit:** `feat: normalize ASX source bars`.

### I3. Add session policy and dry-run
Add Sydney-time guard, holidays/short sessions policy, `--once` and `--dry-run`; no Kafka sends in dry-run. **Evidence:** source smoke test and DST fixtures. **Commit:** `feat: add market-hours dry run`.

### I4. Publish to Kafka
Use deterministic key/JSON, secure broker config, acknowledgment callbacks, bounded retries and flush. Verify that the dev topic has exactly one partition and that the same key consistently routes there; fail the MVP readiness check if this assumption is false. **Evidence:** mock producer tests. **Commit:** `feat: publish ASX bars to Kafka`.

### I5. Bounded replay and restart safety
Add explicit UTC start/end replay, source retention checks and stable serialization; document difference between republishing to Kafka and Phase 5 controlled historical backfill. **Evidence:** replay and invalid-range tests. **Commit:** `feat: support bounded source replay`.

### I6. Live dev Kafka integration
Publish a small real/approved test set; independently consume, compare topic/key/partition/offset/value and record sanitized evidence. **Evidence:** successful round trip or explicit blocker. **Commit:** `test: verify ASX Kafka round trip`.

### I7. Review and handoff
Run lint/unit/integration, review secrets, README and Git commits. Hand off raw message and partition-order evidence to Phase 3. **Evidence:** test report. **Commit:** `docs: finalize ingestion handoff`.

## 7. Tests and acceptance criteria

```powershell
python -m pytest tests/unit/test_ingestion.py tests/unit/test_kafka_producer.py -q
ruff check src/ingestion src/asx_index tests/unit
python src/ingestion/intraday_index_ingest.py --dry-run --once
```

- [ ] Existing draft preserved and imports safely.
- [ ] Actual Yahoo 5-minute source schema and timestamps verified.
- [ ] Valid UTC OHLCV JSON and deterministic Kafka key; null volume preserved.
- [ ] Source delay, DST, holidays, empty responses and invalid rows tested.
- [ ] Kafka delivery acknowledgment and bounded retry behavior tested.
- [ ] MVP topic `asx_index_5m` has exactly **one Kafka partition**, verified in the actual dev broker; changing partition count requires an architecture review.
- [ ] Stable same-key partition routing and original offset provenance documented for ADR-001.
- [ ] Dry-run performs no Kafka writes; bounded replay respects source availability.
- [ ] Real dev Kafka round-trip passes or Phase remains blocked/partial.
- [ ] No credentials committed; README and Git commits reflect verified work.

## ADR integration note

- ADR-001: preserve Kafka key, topic, partition, offset and original source ordering; changed-value Last Arrival Wins is implemented by Phase 3, not the producer.
- ADR-002/004: independent Gold cursors and shared MA recomputation belong to Phase 3.
- ADR-003: Phase 2 source replay does not replace the separately approved Phase 5 Historical Backfill.
- ADR-005: Phase 2 does not create Ops tables; ownership remains Phases 3–6.


**Handoff:** Phase 3 uses Kafka topic-partition/offset as original source order, `foreachBatch + MERGE` for Silver, and the 30-minute/24-hour late routing. Phase 5 owns manually approved historical backfill.

### Producer replay authority clarification

Kafka `offset` is assigned by the broker and is **not a field in Yahoo's OHLCV JSON contract**. A normal new Kafka event may participate in same-partition Last Arrival Wins. **Source re-publish** of an old Yahoo bar obtains a new Kafka offset and must not be treated as an authoritative correction merely because that offset is larger. Keep a trusted execution-mode/audit marker outside user-controlled payload data; Bronze replay retains original Kafka topic/partition/offset. An approved Yahoo Historical Backfill is executed via Phase 5's separate audited override, not ordinary producer `--replay` as an implicit correction. Test stale re-publish after a newer accepted bar.
