"""Phase 6 audit (M1): monitoring aggregation step.

``aggregate_arrival_metrics`` and ``backlog_summary`` (pure, in
``asx_index.monitoring``) previously had no production caller, and
``evaluate_alerts`` was only ever called with ``freshness=`` — so
HISTORICAL_BACKLOG_AGING, DQ_GATE_FAILED, CORRECTION_CONFLICT and
PIPELINE_FAILED could never fire in production. This module is the
wiring: it reads the live work items + Silver provenance, persists
the lateness/backlog metrics to ``ops.monitoring_metrics``, and
returns the inputs the entrypoints pass into ``evaluate_alerts``.

It writes metrics only — it never executes a backfill, a restore,
or any other recovery action. Alerting itself stays with the
entrypoints (they call ``evaluate_alerts`` and ``raise_alert``).

Usage (from an entrypoint, e.g. freshness / integrity):
    aggregation = run_monitoring_aggregation(spark, catalog, now=now)
    events = evaluate_aggregation_alerts(aggregation)
    for event in events:
        raise_alert(spark, catalog, event.alert_type, event.message, ...)
"""

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any


# Allow running from the repo root (Databricks Git folder or local
# clone) or from ops/ itself: walk up from cwd to the ancestor that
# holds src/asx_index, mirroring the other entrypoints.
def _repo_root() -> Path:
    for candidate in (Path.cwd(), *Path.cwd().parents):
        if (candidate / "src" / "asx_index").is_dir():
            return candidate
    return Path.cwd()


sys.path.insert(0, str(_repo_root() / "src"))

from asx_index.monitoring import (
    aggregate_arrival_metrics,
    as_utc_aware,
    backlog_summary,
    evaluate_alerts,
)
from asx_index.ops import (
    ensure_monitoring_tables,
    write_monitoring_metric,
)
from asx_index.tables import classify_arrival

SYMBOL = "^AXJO"
GATE_FAILURE_LOOKBACK_HOURS = 24


def _read_work_items(spark: Any, catalog: str) -> list[dict[str, Any]]:
    """All historical work items (status, detection time, bar)."""
    rows = spark.sql(
        f"""SELECT work_item_id, bar_ts, status, detected_at
            FROM {catalog}.ops.historical_work_items"""
    ).collect()
    items = []
    for row in rows:
        item = dict(row)
        item["bar_ts"] = as_utc_aware(item.get("bar_ts"))
        item["detected_at"] = as_utc_aware(item.get("detected_at"))
        items.append(item)
    return items


def _read_silver_provenance(
    spark: Any, catalog: str
) -> list[dict[str, Any]]:
    """Silver bars with their ingestion time (arrival provenance)."""
    rows = spark.sql(
        f"""SELECT symbol, bar_ts, ingested_at
            FROM {catalog}.silver.asx_index_5m"""
    ).collect()
    provenance = []
    for row in rows:
        item = dict(row)
        item["bar_ts"] = as_utc_aware(item.get("bar_ts"))
        item["ingested_at"] = as_utc_aware(item.get("ingested_at"))
        provenance.append(item)
    return provenance


def _read_recent_gate_failures(
    spark: Any, catalog: str, *, since: datetime
) -> list[dict[str, Any]]:
    """DQ gate FAIL/ERROR decisions in the last 24 hours."""
    since_s = since.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    rows = spark.sql(
        f"""SELECT consumer_name, gate_id, status, evaluated_at
            FROM {catalog}.ops.dq_gate_results
            WHERE status IN ('FAIL', 'ERROR')
              AND evaluated_at >= TIMESTAMP '{since_s}'"""
    ).collect()
    return [
        {
            "consumer": row["consumer_name"],
            "status": row["status"],
            "details": (
                f"DQ gate {row['status']} for {row['consumer_name']} "
                f"(gate {row['gate_id']})"
            ),
        }
        for row in rows
    ]


def _read_open_conflicts(spark: Any, catalog: str) -> list[dict[str, Any]]:
    """Unresolved ADR-001 correction conflicts in quarantine.

    A conflict quarantine row carries failed rule
    ``correction_precedence`` and status NEW (not yet reviewed).
    """
    rows = spark.sql(
        f"""SELECT quarantine_id, topic, partition, offset,
                   error_details
            FROM {catalog}.ops.quarantine
            WHERE status = 'NEW'
              AND array_contains(failed_rules, 'correction_precedence')"""
    ).collect()
    return [
        {
            "business_key": (
                f"{row['topic']}:{row['partition']}:{row['offset']}"
            ),
            "details": row.get("error_details")
            or "unresolved correction conflict needs review",
        }
        for row in rows
    ]


def _arrival_records(
    provenance: list[dict[str, Any]], items: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """One classification record per distinct (symbol, bar_ts) key.

    Silver rows are classified by their actual ingestion time
    (``ingested_at`` as the arrival instant); a work item whose bar
    is not in Silver yet contributes a historical_pending record for
    the same key. Deduplication by business key happens in
    ``aggregate_arrival_metrics`` (first record per key wins), so
    Silver is listed first.
    """
    records: list[dict[str, Any]] = []
    for row in provenance:
        bar_ts = as_utc_aware(row.get("bar_ts"))
        ingested_at = as_utc_aware(row.get("ingested_at"))
        if bar_ts is None:
            continue
        arrival = ingested_at if ingested_at is not None else bar_ts
        classification = classify_arrival(bar_ts, arrival)
        delay = None
        if ingested_at is not None:
            delay = (ingested_at - bar_ts).total_seconds() / 60.0
        records.append(
            {
                "business_key": (row.get("symbol") or SYMBOL, bar_ts),
                "category": classification.category,
                "delay_minutes": delay,
                "duplicate_noop": False,
                "correction_accepted": False,
                "correction_conflict": False,
            }
        )
    seen_keys = {r["business_key"] for r in records}
    for item in items:
        bar_ts = as_utc_aware(item.get("bar_ts"))
        detected_at = as_utc_aware(item.get("detected_at"))
        if bar_ts is None or detected_at is None:
            continue
        key = (SYMBOL, bar_ts)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        delay = (detected_at - bar_ts).total_seconds() / 60.0
        records.append(
            {
                "business_key": key,
                "category": "historical_pending",
                "delay_minutes": delay,
                "duplicate_noop": False,
                "correction_accepted": False,
                "correction_conflict": False,
            }
        )
    return records


def run_monitoring_aggregation(
    spark: Any,
    catalog: str,
    *,
    now: datetime | None = None,
    run_id: str | None = None,
    read_work_items_fn: Any | None = None,
    read_silver_fn: Any | None = None,
    read_gate_failures_fn: Any | None = None,
    read_conflicts_fn: Any | None = None,
) -> dict[str, Any]:
    """Aggregate lateness/backlog, persist metrics, return alert inputs.

    Returns ``{"arrival_metrics", "backlog", "dq_gate_failures",
    "conflicts", "checked_at"}``. The reader fns (``(spark,
    catalog)`` except the gate-failures fn, which also takes
    ``since``) default to the live Spark adapters and are injectable
    for unit tests.
    """
    checked_at = as_utc_aware(now or datetime.now(UTC))
    assert checked_at is not None
    read_items = read_work_items_fn or _read_work_items
    read_silver = read_silver_fn or _read_silver_provenance
    read_gates = read_gate_failures_fn or (
        lambda s, c: _read_recent_gate_failures(
            s, c, since=checked_at - timedelta(hours=GATE_FAILURE_LOOKBACK_HOURS)
        )
    )
    read_conflicts = read_conflicts_fn or _read_open_conflicts
    items = read_items(spark, catalog)
    provenance = read_silver(spark, catalog)
    metrics = aggregate_arrival_metrics(
        _arrival_records(provenance, items)
    )
    backlog = backlog_summary(items, checked_at)
    gate_failures = read_gates(spark, catalog)
    conflicts = read_conflicts(spark, catalog)
    ensure_monitoring_tables(spark, catalog)
    stamp = checked_at.astimezone(UTC).strftime("%Y%m%dT%H%M")
    values: list[tuple[str, float | None, str]] = [
        ("arrival_normal", float(metrics.normal_count), "distinct keys"),
        ("arrival_late_auto", float(metrics.late_auto_count), "distinct keys"),
        (
            "arrival_historical_pending",
            float(metrics.historical_pending_count),
            "distinct keys",
        ),
        (
            "arrival_duplicate_noop",
            float(metrics.duplicate_noop_count),
            "distinct keys",
        ),
        (
            "arrival_correction_accepted",
            float(metrics.correction_accepted_count),
            "distinct keys",
        ),
        (
            "arrival_correction_conflict",
            float(metrics.correction_conflict_count),
            "distinct keys",
        ),
        ("delay_p50_minutes", metrics.delay_p50, "minutes"),
        ("delay_p95_minutes", metrics.delay_p95, "minutes"),
        ("delay_p99_minutes", metrics.delay_p99, "minutes"),
        (
            "delay_sample_count",
            float(metrics.delay_sample_count),
            "distinct keys",
        ),
        ("backlog_open", float(backlog.open_count), "work items"),
        (
            "backlog_oldest_pending_age_minutes",
            backlog.oldest_pending_age_minutes,
            "minutes",
        ),
    ]
    for name, value, details in values:
        write_monitoring_metric(
            spark,
            catalog,
            {
                "metric_id": f"metrics:{name}:{stamp}",
                "metric_name": name,
                "metric_value": value,
                "checked_at": checked_at,
                "run_id": run_id,
                "details": details,
            },
        )
    return {
        "arrival_metrics": metrics,
        "backlog": backlog,
        "dq_gate_failures": gate_failures,
        "conflicts": conflicts,
        "checked_at": checked_at,
    }


def evaluate_aggregation_alerts(
    aggregation: dict[str, Any],
) -> list[Any]:
    """Alert events for the backlog / gate / conflict inputs.

    HISTORICAL_BACKLOG_AGING fires only past the 24-hour default
    threshold (inside ``evaluate_alerts``); DQ_GATE_FAILED fires per
    recent failed gate; CORRECTION_CONFLICT fires per open conflict.
    """
    return evaluate_alerts(
        backlog=aggregation["backlog"],
        dq_gate_failures=aggregation["dq_gate_failures"],
        conflicts=aggregation["conflicts"],
    )
