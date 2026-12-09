# ASX Pipeline Tracker

Live checklist for the ASX 200 real-time index pipeline
(`Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`).
The interactive version lives in Muse as the "ASX Pipeline Tracker" space;
this file is the repo snapshot — update it when a phase lands.

Source: Yahoo Finance `^AXJO`, 5-minute bars, polled every 5 minutes during
ASX hours 10:00–16:00 Sydney time (plus 30-minute post-close grace to 16:30).
Kafka topic `asx_index_5m`, exactly 1 partition, key `symbol|bar_ts`.
Broker: Aiven for Apache Kafka (free tier), SASL_SSL/PLAIN.
Catalog: `asx_dev` (schemas bronze/silver/gold/ops), S3 `s3://databricks-stock-stream/asx_dev/`.

## Phase 1 — Foundation (done)

- [x] Skeleton built (49 files: src, notebooks, tests, config, setup SQL, DAB)
- [x] Local tests green: pytest 14 passed, 3 skipped; ruff clean
- [x] Setup SQL run for catalog `asx_dev` (bronze/silver/gold/ops, checkpoints volume)
- [x] Pushed to GitHub main (48 of 49 files)
- [x] `.github/workflows/ci-cd.yml` added 2026-12-09 (created via GitHub web UI — the GitHub App cannot push workflow files; commit `c6685d6`, content verified identical to the local copy)

## Phase 2 — Ingestion (done)

- [x] `intraday_index_ingest.py` rewritten with confluent-kafka (localhost:9092)
- [x] Dry-run fetched real `^AXJO` bars from Yahoo
- [x] I6 live local Kafka publish/consume round-trip passed (2 fixture bars)
- [x] SASL_SSL support added (env vars only, no credentials in code); pushed 2026-12-09
- [x] Aiven service created; topic `asx_index_5m` with 1 partition confirmed
- [x] Live producer run 2026-12-09: published 41 real bars to Aiven, acked=41, failed=0
- [x] Verified by consuming the topic back: 3 bars read, values correct (volume 0 — Yahoo reports 0 for an index)
- [ ] Schedule the producer to run every 5 minutes during ASX hours (Ops follow-up)

## Phase 3 — Transformation (code done, Databricks run pending)

- [x] Parse/validate, late-arrival routing (30 min / 24 h), Last Arrival Wins dedup
- [x] Silver `foreachBatch` MERGE, Gold fact/daily/MA5/MA20 via CDF cursors
- [x] Local tests green: 124 passed, 2 skipped; ruff clean (latest run 2026-12-09)
- [x] Bronze Databricks fixes pushed 2026-12-09: repo-root import for Git-folder runs, available_now default (jobs pin continuous), shaded JAAS login module, Aiven CA PEM truststore (commits `1622e4e`–`9d08309`)
- [ ] Run Bronze → Silver → Gold on Databricks (Bronze verified 2026-12-09: Run All succeeded, `SELECT COUNT(*)` = 0 as expected after close; Silver/Gold runs pending)
- [ ] Confirm the 30-minute source-lag allowance with Angela (post-close grace 30 min is approved; source-lag allowance is separate)

## Phase 4 — Data quality (not started)

- [ ] Full DQ rule engine (`ops.dq_gate_results`)
- [ ] Quarantine tables and review flow

## Phase 5 — Error handling (not started)

- [ ] `pipeline_runs` logging, alerts, Historical Backfill (manual, dry-run-first, approval-controlled)
- [ ] Retry / dead-letter handling for failed batches

## Phase 6 — Monitoring (not started)

- [ ] Freshness / integrity / reconciliation checks and alerts
- [ ] Databricks system-table dashboards (billing, audit, job timeline, query history)

## Phase 7 — Deployment (not started)

- [ ] `databricks bundle validate -t dev` (blocked: no CLI/workspace access from here)
- [ ] CI/CD via GitHub Actions (workflow in repo, commit `c6685d6`; first 3 runs on main all green 2026-12-09, ~1m15s each; first run showed 1 warning annotation, run itself successful)
- [ ] End-to-end live trace: Yahoo → Aiven → Bronze → Silver → Gold on Databricks

## Follow-ups

- [x] Aiven password rotated 2026-12-09 (old password was pasted in chat; new password is in the Databricks secret, never in chat or code)
- [x] Databricks secret scope `asx-kafka`, key `sasl-password` — stored 2026-12-09; Bronze Run All verified the same evening (count 0, expected after close)
- [ ] Producer scheduling (every 5 min, ASX hours)
