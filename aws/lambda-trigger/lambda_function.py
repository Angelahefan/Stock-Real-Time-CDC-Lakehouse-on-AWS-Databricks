"""Trigger the ASX producer GitHub Actions workflow on a schedule.

EventBridge Scheduler invokes this Lambda every 5 minutes during ASX
market hours; the function POSTs a workflow_dispatch to GitHub, and
the existing ``.github/workflows/asx-producer.yml`` workflow runs the
producer (``src/ingestion/intraday_index_ingest.py --once``).

Why this exists: GitHub Actions' own schedule trigger proved
unreliable on its first live day (2026-12-11: one scheduled run in
~4 hours instead of every 5 minutes). A dispatch from an external
scheduler is reliable; the workflow itself is unchanged and still
free (public repo, standard runner).

Configuration (Lambda environment variables, set in the console):
  GITHUB_PAT: a fine-grained GitHub personal access token with
    Actions read/write on this one repository only. Never put the
    token in code, in chat, or in this repo.
  GITHUB_REPO (optional): "Angelahefan/Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks".
  GITHUB_WORKFLOW (optional): "asx-producer.yml".
  GITHUB_REF (optional): "main".

Stdlib only -- no dependencies to package.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

DEFAULT_REPO = "Angelahefan/Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks"
DEFAULT_WORKFLOW = "asx-producer.yml"
DEFAULT_REF = "main"
GITHUB_API = "https://api.github.com"


def _dispatch_url(repo: str, workflow: str) -> str:
    return f"{GITHUB_API}/repos/{repo}/actions/workflows/{workflow}/dispatches"


def dispatch_producer(token: str, repo: str, workflow: str, ref: str) -> int:
    """POST a workflow_dispatch. Returns the HTTP status (204 = ok)."""
    payload = json.dumps({"ref": ref}).encode("utf-8")
    request = urllib.request.Request(
        _dispatch_url(repo, workflow),
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status
    except urllib.error.HTTPError as exc:
        # Never log the request: it carries the token in a header.
        body = exc.read().decode("utf-8", "replace")[:500]
        raise RuntimeError(
            f"workflow_dispatch failed: HTTP {exc.code}: {body}"
        ) from exc


def lambda_handler(event: dict, context: object) -> dict:
    """EventBridge Scheduler entrypoint. ``event`` is ignored."""
    token = os.environ.get("GITHUB_PAT", "")
    if not token:
        raise RuntimeError("GITHUB_PAT environment variable is not set")
    repo = os.environ.get("GITHUB_REPO", DEFAULT_REPO)
    workflow = os.environ.get("GITHUB_WORKFLOW", DEFAULT_WORKFLOW)
    ref = os.environ.get("GITHUB_REF", DEFAULT_REF)
    status = dispatch_producer(token, repo, workflow, ref)
    if status != 204:
        raise RuntimeError(
            f"workflow_dispatch returned HTTP {status}, expected 204"
        )
    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "dispatched": True,
                "repo": repo,
                "workflow": workflow,
                "ref": ref,
            }
        ),
    }
