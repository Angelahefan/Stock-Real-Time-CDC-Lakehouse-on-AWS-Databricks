# Producer schedule — GitHub Actions proposal (free)

> **Update 2026-12-11:** GitHub Actions' own schedule trigger proved
> unreliable on its first live day (one scheduled run in ~4 hours
> instead of every 5 minutes). The workflow file below is unchanged,
> but the primary trigger is now an AWS Lambda: EventBridge Scheduler
> every 5 min in ASX hours → Lambda → `workflow_dispatch` (code and
> console setup in `aws/lambda-trigger/README.md`; $0/month within
> the always-free tiers). The Databricks Job route was considered
> first and dropped before any code was written. The `schedule:`
> block in the workflow stays as a backup for now.

The producer (`src/ingestion/intraday_index_ingest.py --once`) fetches
Yahoo Finance `^AXJO` 5-minute bars and publishes them to Aiven Kafka.
It has a built-in Sydney session guard: outside weekdays 10:00–16:30
Australia/Sydney it exits with status `skipped_outside_session` (exit
code 0, nothing published). So the scheduler can run it every 5 minutes
around the clock and the script itself decides whether to publish.

## Why GitHub Actions (free)

- This repo is **public**, and GitHub Actions is **free with no minute
  limit for public repositories**. 288 runs/day × ~1 minute each is
  roughly 8,600 minutes/month — free here.
- No extra account, no server to keep on, no credit card. The local
  Windows Task Scheduler alternative is also automatic once set, but
  it only runs while Angela's PC is on and awake.
- Caveats: Actions cron can start a few minutes late; that is fine
  because each run fetches every available bar and Silver deduplicates.
  Scheduled workflows are auto-disabled after 60 days of repo
  inactivity; this repo is active.

## Workflow file (paste via GitHub web UI)

The GitHub App cannot push `.github/workflows/*`, so paste this file
as `.github/workflows/asx-producer.yml` via the web UI (same as
`ci-cd.yml` was added).

```yaml
name: ASX producer (Yahoo -> Aiven Kafka)

on:
  schedule:
    # Every 5 minutes. The producer's Sydney session guard no-ops
    # outside market hours (weekdays 10:00-16:30 Australia/Sydney),
    # so no timezone math is needed in the cron.
    - cron: "*/5 * * * *"
  workflow_dispatch: {}  # manual "Run workflow" button

jobs:
  produce:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - name: Install dependencies
        run: pip install -r requirements.txt
      - name: Write Aiven CA certificate
        run: printf '%s' "${{ secrets.KAFKA_SSL_CA_PEM }}" > ca.pem
      - name: Run producer once
        env:
          KAFKA_BOOTSTRAP_SERVERS: ${{ secrets.KAFKA_BOOTSTRAP_SERVERS }}
          KAFKA_SASL_USERNAME: ${{ secrets.KAFKA_SASL_USERNAME }}
          KAFKA_SASL_PASSWORD: ${{ secrets.KAFKA_SASL_PASSWORD }}
          KAFKA_SSL_CA_LOCATION: ${{ github.workspace }}/ca.pem
        run: python src/ingestion/intraday_index_ingest.py --once
```

## Secrets (Settings → Secrets and variables → Actions)

Add these four; never paste secret values in chat:

| Secret | Value |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka-stock-toangelamail-2b09.g.aivencloud.com:22753` |
| `KAFKA_SASL_USERNAME` | `avnadmin` |
| `KAFKA_SASL_PASSWORD` | current Aiven password |
| `KAFKA_SSL_CA_PEM` | full contents of the Aiven `ca.pem` file |

## Check it works

Actions tab → "ASX producer" workflow → a run during market hours
should show `published` with `acked` equal to the number of new bars;
a run outside market hours shows `skipped_outside_session`. If a run
fails, open its log — the producer prints the status and the reason.

## Fallback

If Yahoo blocks the GitHub runner IPs, the runs will fail at the
fetch step. Fall back to the local Windows Task Scheduler (every
5 minutes during market hours), which is already proven to work.
