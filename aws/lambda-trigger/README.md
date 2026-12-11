# ASX producer trigger — AWS Lambda + EventBridge Scheduler

The producer workflow (`.github/workflows/asx-producer.yml`) runs the
producer on GitHub Actions, which is free for this public repo. But
GitHub Actions' own schedule trigger proved unreliable: on its first
live day (2026-12-11) it fired once in ~4 hours instead of every 5
minutes. So the trigger now comes from AWS:

```
EventBridge Scheduler --every 5 min, ASX hours--> Lambda
  --POST workflow_dispatch--> GitHub Actions --runs--> producer --once
  --> Aiven Kafka asx_index_5m
```

The workflow file is unchanged. The Lambda only dispatches it; the
producer, its secrets and its session guard all stay where they are.

## Cost

$0/month within the always-free tiers: Lambda 1M requests +
400,000 GB-s/month, EventBridge Scheduler 14M invocations/month.
Usage is ~1,700 invocations/month (78 trading-day runs). Even with
no free tier at all it would be a few cents a month.

## Setup (AWS Console, region ap-southeast-2)

### Step 1 — GitHub token (fine-grained PAT)

1. GitHub → your avatar → **Settings** → **Developer settings** →
   **Personal access tokens** → **Fine-grained tokens** →
   **Generate new token**.
2. Token name: `asx-producer-dispatch`. Expiration: 365 days.
   (Fine-grained tokens last at most 1 year; when it expires, make a
   new one and update the Lambda env var in Step 2.)
3. Resource owner: `Angelahefan`. Repository access: **Only select
   repositories** → `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`.
4. Repository permissions: **Actions** → **Read and write**.
   Nothing else is needed.
5. **Generate token** and copy it now — it is shown once. Never paste
   it in chat or into any file in this repo.

### Step 2 — Lambda function

1. AWS Console → **Lambda** → **Create function** → **Author from
   scratch**.
2. Function name: `asx-producer-trigger`. Runtime: **Python 3.11**.
   Architecture: x86_64. Permissions: **Create a new role with basic
   Lambda permissions** (the default).
3. **Create function**, then in the **Code** tab replace the sample
   `lambda_function.py` with the contents of
   `aws/lambda-trigger/lambda_function.py` in this repo. **Deploy**.
4. **Configuration** → **Environment variables** → **Edit** → add:
   `GITHUB_PAT` = the token from Step 1. **Save**.
5. **Configuration** → **General configuration** → **Edit** →
   Timeout: **30 seconds** (the default 3 s is short for one HTTPS
   call). Memory stays 128 MB. **Save**.

### Step 3 — EventBridge Scheduler schedule

1. AWS Console → **EventBridge** → **Scheduler** → **Create
   schedule**.
2. Schedule name: `asx-producer-trigger`. Schedule pattern:
   **Recurring schedule**, **Cron-based schedule**:
   `2/5 10-16 ? * MON-FRI *`, Timezone: **Australia/Sydney**.
   (Every 5 minutes starting at :02, 10:00–16:59, Mon–Fri. The :02
   offset staggers the dispatch just after the hour so the producer
   has fresh bars to publish.)
3. Flexible time window: **Off**.
4. Target: **AWS Lambda — Invoke**. Function:
   `asx-producer-trigger`. For the execution role choose **Create new
   role for this schedule** (the console creates a role that may only
   invoke this function).
5. **Create schedule**.

Note: runs at 16:32–16:57 exit as `skipped_outside_session` — the
producer's session guard ends at 16:30. That is by design; the last
useful run is 16:27, which catches the 15:55 bar Yahoo publishes
around 16:15–16:20.

### Step 4 — Test

1. Lambda console → **Test** tab → create a test event with `{}` →
   **Test**. Expect `{"statusCode": 200, ... "dispatched": true}`.
2. GitHub → repo → **Actions** → **ASX producer (Yahoo -> Aiven
   Kafka)**: a new run should appear within a minute, with event
   `workflow_dispatch`.
3. During market hours, confirm a run appears at the next :02/:07/
   :12… slot, and that Bronze picks the bars up.

## Leaving the GitHub cron in place

The workflow file still has its own `schedule: */5 * * * *` block.
It will still fire occasionally — harmless, because re-publishing is
safe (Silver dedups by `(symbol, bar_ts)`). Leave it as a backup for
now; once the Lambda trigger has proved reliable for a week, the
`schedule:` block can be removed via the GitHub web UI.

## Troubleshooting

- **401/403 from GitHub**: the token is wrong, expired, or lacks
  Actions read/write on this repo. Regenerate it (Step 1) and update
  the Lambda env var.
- **404**: wrong repo or workflow name — check `GITHUB_REPO` /
  `GITHUB_WORKFLOW` env vars (defaults are this repo and
  `asx-producer.yml`).
- **422**: the `main` branch or `workflow_dispatch` is missing —
  check the workflow file is on `main`.
- **Lambda timeout**: check **Monitor** → **View logs in
  CloudWatch** for the error; a single POST should take 1–2 s.
- **No run appears**: check the schedule is **Enabled** in
  EventBridge Scheduler, and that its timezone is Australia/Sydney
  (a UTC schedule would fire 11 hours off).

## Local checks

```bash
python -m py_compile aws/lambda-trigger/lambda_function.py
python -m pytest tests/unit/test_lambda_trigger.py -q
ruff check aws tests/unit/test_lambda_trigger.py
```

(`aws/` is not in the CI ruff scope `src tests notebooks ops`, so
lint it explicitly as above.)
