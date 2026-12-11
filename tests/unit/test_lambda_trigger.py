"""Unit tests for aws/lambda-trigger/lambda_function.py.

The module lives outside src/, so it is loaded by file path.
Network calls are mocked: no real GitHub request is made.
"""

from __future__ import annotations

import importlib.util
import io
import json
import urllib.error
from pathlib import Path
from unittest import mock

import pytest

REPO = Path(__file__).resolve().parents[2]
LAMBDA_FILE = REPO / "aws" / "lambda-trigger" / "lambda_function.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("lambda_function", LAMBDA_FILE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _ok_response(status: int = 204):
    response = mock.MagicMock()
    response.status = status
    response.__enter__.return_value = response
    return response


def test_dispatch_posts_correct_request() -> None:
    mod = _load_module()
    with mock.patch(
        "urllib.request.urlopen", return_value=_ok_response()
    ) as urlopen:
        status = mod.dispatch_producer(
            "test-token", "owner/repo", "asx-producer.yml", "main"
        )
    assert status == 204
    request = urlopen.call_args.args[0]
    assert request.full_url == (
        "https://api.github.com/repos/owner/repo"
        "/actions/workflows/asx-producer.yml/dispatches"
    )
    assert request.get_method() == "POST"
    assert json.loads(request.data.decode("utf-8")) == {"ref": "main"}
    assert request.headers["Authorization"] == "Bearer test-token"
    assert request.headers["Accept"] == "application/vnd.github+json"


def test_dispatch_raises_on_http_error() -> None:
    mod = _load_module()
    error = urllib.error.HTTPError(
        "https://api.github.com/x",
        403,
        "Forbidden",
        hdrs=None,
        fp=io.BytesIO(b'{"message": "Resource not accessible"}'),
    )
    with mock.patch(
        "urllib.request.urlopen", side_effect=error
    ), pytest.raises(RuntimeError, match="HTTP 403"):
        mod.dispatch_producer(
            "bad-token", "owner/repo", "asx-producer.yml", "main"
        )


def test_lambda_handler_missing_token(monkeypatch) -> None:
    mod = _load_module()
    monkeypatch.delenv("GITHUB_PAT", raising=False)
    with pytest.raises(RuntimeError, match="GITHUB_PAT"):
        mod.lambda_handler({}, None)


def test_lambda_handler_success(monkeypatch) -> None:
    mod = _load_module()
    monkeypatch.setenv("GITHUB_PAT", "test-token")
    with mock.patch(
        "urllib.request.urlopen", return_value=_ok_response()
    ):
        result = mod.lambda_handler({}, None)
    assert result["statusCode"] == 200
    assert json.loads(result["body"])["dispatched"] is True


def test_lambda_handler_non_204_raises(monkeypatch) -> None:
    mod = _load_module()
    monkeypatch.setenv("GITHUB_PAT", "test-token")
    with mock.patch(
        "urllib.request.urlopen", return_value=_ok_response(status=202)
    ), pytest.raises(RuntimeError, match="expected 204"):
        mod.lambda_handler({}, None)
