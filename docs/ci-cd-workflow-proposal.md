# CI/CD workflow proposal — Phase 7 (DEP5/DEP6)

> **Status: PROPOSAL ONLY — not applied.** The GitHub App cannot push
> `.github/workflows/*` files (403, no workflow permission), so this
> file cannot be applied by an API push. Angela applies it by hand in
> the GitHub web UI (steps below). Do NOT edit
> `.github/workflows/ci-cd.yml` locally as if it could be pushed.

## What changes vs the current workflow

The current `.github/workflows/ci-cd.yml` (commit `c6685d6`) only runs
lint + unit tests on PRs and pushes. This proposal adds, without
changing the existing checks:

1. **Ruff scope expanded** — `ruff check src tests notebooks ops`
   (was `src tests/unit`), matching the local verification command.
   This closes the Phase 1–4 audit L7 gap (CI did not cover
   `notebooks/` or `ops/`).
2. **`databricks bundle validate -t dev`** in the check job —
   runs on every check. (An earlier draft guarded these steps with
   `if: secrets.DATABRICKS_HOST != ''` so fork PRs would skip them,
   but GitHub rejects the `secrets` context in a step `if`
   condition — run #146 failed on 2026-12-10 with "Unrecognized
   named-value: 'secrets'" — so the guard was removed. A fork PR
   without secrets would fail at validation instead of skipping;
   not a concern for this repo. Run #147 the same evening also
   showed `databricks/setup-cli@v0` does not resolve — the action
   is at v1 now, so both references use `@v1`. That also failed
   (run #149): `git ls-remote` on 2026-12-10 shows the repo has
   no floating `v0`/`v1` tags at all, only full versions
   (v1.14.0–v1.30.0), so both references are pinned to `@v1.24.0`,
   the version the official Databricks docs use.)
3. **Trusted `main` deploy job** — runs only on pushes to `main`
   (never on PRs), in the protected GitHub environment `dev`, and
   deploys **dev only** (`databricks bundle deploy -t dev`).
4. **Isolated integration test** — after deploy, runs
   `databricks bundle run -t dev asx_integration_test`, which waits
   for the job's terminal status; CI fails if the job fails or times
   out. A submitted job is not a passing test.
5. **Tag safety** — the workflow triggers only on pushes to `main`
   and PRs to `main`. A `v*.*.*` tag never triggers a deploy, and
   there is no production target anywhere in the bundle.

## Secrets to create first (names only — never paste values in chat)

Repo → Settings → Secrets and variables → Actions → New repository secret:

| Secret | Value (Angela fills in) |
|---|---|
| `DATABRICKS_HOST` | Databricks workspace URL, e.g. `https://dbc-8905f1f8-8da3.cloud.databricks.com` (the workspace already used for Bronze) |
| `DATABRICKS_TOKEN` | A Databricks personal access token with workspace + Jobs permissions for the dev deploy. Prefer a dedicated CI token (not the `asx-secret-setup` token, which was revoked). Rotate it if it ever leaks. |

## Protected environment (repo Settings → Environments)

1. Create environment **`dev`**.
2. Optional but recommended: add a required reviewer (Angela) so a
   deploy waits for approval before running.
3. Leave "deployment branches" restricted to `main`.

The deploy job references `environment: dev`; without the environment
existing, the job still runs (GitHub auto-creates it unprotected), so
creating it first is what makes the protection real.

## How to apply

1. GitHub web UI → repo `Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`
   → `.github/workflows/ci-cd.yml` → Edit (pencil icon).
2. Select all, delete, paste the YAML below in full.
3. Commit directly to `main` (commit message suggestion:
   `ci: deploy dev bundle and run integration tests on main`).
4. Verify: Actions tab → the new run shows `check` green on the PR/push;
   on the merge commit it also shows `deploy` green with the
   integration-test job reaching a terminal success state.

## Deployment / backfill separation

The workflow deploys the **definition** of the backfill job but never
**runs** a real historical backfill: no step invokes
`asx_historical_backfill`, and the CI token is never given an incident
approval. A real backfill still requires an operator to run the job
manually with `--execute` + `--incident-id` (see the README runbook).
Deployment permission does not imply replay authorisation.

## Proposed workflow (paste in full)

```yaml
# Phase 7 (DEP5/DEP6): PR checks + trusted main dev deploy + isolated
# integration tests. Dev only — no prod target exists in the bundle.
# Tags never trigger this workflow (pushes to main only).
name: ci-cd

on:
  pull_request:
    branches: [main]
  push:
    branches: [main]

# Serialize dev deployments: two pushes must not deploy concurrently.
concurrency:
  group: asx-dev-deploy
  cancel-in-progress: false

jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - run: pip install -r requirements.txt -r requirements-dev.txt
      - run: ruff check src tests notebooks ops
      - run: python -m pytest tests/unit -q
      # Bundle validation runs on every check: GitHub does not allow
      # the `secrets` context in a step `if` condition, so the
      # secrets-presence guard was removed (2026-12-10). A fork PR
      # without secrets would fail here instead of skipping — not a
      # concern for this repo.
      - name: Set up Databricks CLI
        uses: databricks/setup-cli@v1.24.0
      - name: Validate bundle (dev)
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
        run: databricks bundle validate -t dev

  deploy:
    needs: check
    # Trusted main-branch pushes only. PRs never reach this job.
    if: github.event_name == 'push' && github.ref == 'refs/heads/main'
    runs-on: ubuntu-latest
    environment: dev
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - run: pip install -r requirements.txt -r requirements-dev.txt
      - uses: databricks/setup-cli@v1.24.0
      - name: Deploy dev bundle
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
        run: |
          databricks bundle validate -t dev
          databricks bundle deploy -t dev
          echo "deployed commit ${{ github.sha }} to dev"
      # `bundle run` waits for the job to reach a terminal state;
      # CI fails if the integration job fails or times out.
      - name: Run isolated integration test job
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
        run: databricks bundle run -t dev asx_integration_test
```
