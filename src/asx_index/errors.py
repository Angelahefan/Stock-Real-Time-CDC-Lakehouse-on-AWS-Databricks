"""Stable error taxonomy, sanitized metadata and bounded retries (Phase 5).

Pure Python — no Spark/JVM, no network — so retry budgets, failure
classification and secret redaction are unit-testable locally.

Error codes follow the phase-5 plan §5 table. Two rules govern every
use:

- **Retryable** failures (transient source/broker/compute/Delta
  conflicts) are retried within a bounded budget; **permanent**
  failures (bad config/auth, bad data, DQ gate FAIL, CDF gaps,
  corruption) fail fast — never auto-retried into a pass.
- **Never print secrets.** Every error message that leaves this
  module goes through :func:`sanitize_message` first: Databricks
  tokens (``dapi…``), SASL passwords, ``Authorization`` headers and
  credential-bearing URLs are replaced with ``[REDACTED]``.

Retry budgets (plan §7, attempt counts include the first call):

- Yahoo fetch: **3 total attempts**.
- Transient Delta MERGE: **5 total attempts**.
- Kafka publish keeps its own bounded per-message budget in the
  producer (``PRODUCE_MAX_ATTEMPTS``); it is not wrapped here, so
  nested retries never multiply attempts.
"""

from __future__ import annotations

import functools
import random
import re
import time
from collections.abc import Callable
from typing import Any, TypeVar

# ---------------------------------------------------------------------------
# Error taxonomy (phase-5 plan §5)
# ---------------------------------------------------------------------------

SOURCE_TRANSIENT = "SOURCE_TRANSIENT"
SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
KAFKA_TRANSIENT = "KAFKA_TRANSIENT"
KAFKA_AUTH_CONFIG = "KAFKA_AUTH_CONFIG"
STREAM_TRANSIENT = "STREAM_TRANSIENT"
CHECKPOINT_INVALID = "CHECKPOINT_INVALID"
DATA_INVALID = "DATA_INVALID"
CORRECTION_CONFLICT = "CORRECTION_CONFLICT"
HISTORICAL_PENDING = "HISTORICAL_PENDING"
DELTA_CONFLICT = "DELTA_CONFLICT"
CDF_GAP = "CDF_GAP"
GOLD_PARTIAL_WRITE = "GOLD_PARTIAL_WRITE"
DQ_GATE_FAILURE = "DQ_GATE_FAILURE"
DATA_CORRUPTION = "DATA_CORRUPTION"
UNKNOWN_ERROR = "UNKNOWN_ERROR"

ERROR_CODES: frozenset[str] = frozenset(
    {
        SOURCE_TRANSIENT,
        SOURCE_UNAVAILABLE,
        KAFKA_TRANSIENT,
        KAFKA_AUTH_CONFIG,
        STREAM_TRANSIENT,
        CHECKPOINT_INVALID,
        DATA_INVALID,
        CORRECTION_CONFLICT,
        HISTORICAL_PENDING,
        DELTA_CONFLICT,
        CDF_GAP,
        GOLD_PARTIAL_WRITE,
        DQ_GATE_FAILURE,
        DATA_CORRUPTION,
        UNKNOWN_ERROR,
    }
)

#: Codes that may be retried within a bounded budget. Everything else
#: fails fast. In particular a DQ gate FAIL is never auto-retried into
#: a PASS, and a CDF gap is never skipped over.
RETRYABLE_CODES: frozenset[str] = frozenset(
    {SOURCE_TRANSIENT, KAFKA_TRANSIENT, STREAM_TRANSIENT, DELTA_CONFLICT}
)

SEVERITY_WARNING = "warning"
SEVERITY_ERROR = "error"
SEVERITY_CRITICAL = "critical"

#: Severity per plan §5: warning for expected/recoverable conditions,
#: error for failed tasks or unprocessed work, critical for suspected
#: data loss, corruption, unsafe cursor state or irrecoverable gaps.
ERROR_SEVERITY: dict[str, str] = {
    SOURCE_TRANSIENT: SEVERITY_WARNING,
    KAFKA_TRANSIENT: SEVERITY_WARNING,
    STREAM_TRANSIENT: SEVERITY_WARNING,
    HISTORICAL_PENDING: SEVERITY_WARNING,
    DELTA_CONFLICT: SEVERITY_WARNING,
    SOURCE_UNAVAILABLE: SEVERITY_ERROR,
    KAFKA_AUTH_CONFIG: SEVERITY_ERROR,
    CHECKPOINT_INVALID: SEVERITY_ERROR,
    DATA_INVALID: SEVERITY_ERROR,
    CORRECTION_CONFLICT: SEVERITY_ERROR,
    DQ_GATE_FAILURE: SEVERITY_ERROR,
    GOLD_PARTIAL_WRITE: SEVERITY_ERROR,
    CDF_GAP: SEVERITY_CRITICAL,
    DATA_CORRUPTION: SEVERITY_CRITICAL,
    UNKNOWN_ERROR: SEVERITY_ERROR,
}


def severity_for(code: str) -> str:
    """Severity for an error code (``error`` for unknown codes)."""
    return ERROR_SEVERITY.get(code, SEVERITY_ERROR)


def is_retryable(code: str) -> bool:
    """True when the error code may be retried within a bounded budget."""
    return code in RETRYABLE_CODES


class PipelineError(RuntimeError):
    """A typed pipeline failure carrying a stable error code.

    ``details`` is structured metadata for ``ops.pipeline_runs`` — it
    must already be sanitized (no secrets, no raw payloads).
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        if code not in ERROR_CODES:
            raise ValueError(f"unknown error code: {code!r}")
        self.error_code = code
        self.message = message
        self.details = dict(details or {})

    @property
    def severity(self) -> str:
        return severity_for(self.error_code)

    @property
    def retryable(self) -> bool:
        return is_retryable(self.error_code)


class RunLockError(PipelineError):
    """A second run tried to claim a run lock already held (plan §9.3)."""

    def __init__(self, run_id: str, holder_status: str) -> None:
        super().__init__(
            STREAM_TRANSIENT,
            f"run lock already held for {run_id!r} "
            f"(holder status {holder_status!r}); refusing concurrent run",
            details={"run_id": run_id, "holder_status": holder_status},
        )


class SourceCoverageError(PipelineError):
    """The selected historical source does not cover the interval."""

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(SOURCE_UNAVAILABLE, message, details=details)


class CheckpointError(PipelineError):
    """An unsafe or invalid checkpoint-recovery request (plan §10)."""

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(CHECKPOINT_INVALID, message, details=details)


class RestoreError(PipelineError):
    """An unsafe or invalid Delta restore request (plan §11)."""

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(DATA_CORRUPTION, message, details=details)


def classify_exception(exc: BaseException) -> str:
    """Best-effort error code for an arbitrary exception.

    Known typed errors keep their code; DQ gate failures map to
    ``DQ_GATE_FAILURE``; network-shaped stdlib errors map to
    ``SOURCE_TRANSIENT``; everything else is ``UNKNOWN_ERROR`` (never
    silently retried — the caller decides the retry policy).
    """
    if isinstance(exc, PipelineError):
        return exc.error_code
    # DQ failures carry their own typed error (asx_index.dq); importing
    # it here would create a cycle, so match on the class name.
    if type(exc).__name__ == "DataQualityError":
        if "gate" in str(exc).lower():
            return DQ_GATE_FAILURE
        return DATA_INVALID
    if type(exc).__name__ in ("IngestionError",):
        return SOURCE_TRANSIENT
    if type(exc).__name__ == "TopicPartitionError":
        return KAFKA_AUTH_CONFIG
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return SOURCE_TRANSIENT
    return UNKNOWN_ERROR


# ---------------------------------------------------------------------------
# Sanitization — never print secrets (plan §6)
# ---------------------------------------------------------------------------

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Databricks personal access tokens: dapi + 20+ hex chars.
    (re.compile(r"dapi[0-9a-fA-F]{20,}"), "[REDACTED_TOKEN]"),
    # password=... / passwd=... / pwd=... (quoted or bare token).
    (
        re.compile(
            r"(?i)(password|passwd|pwd)\s*=\s*('[^']*'|\"[^\"]*\"|\S+)"
        ),
        r"\1=[REDACTED]",
    ),
    # sasl.password / kafka.sasl.password in JAAS or client configs.
    (
        re.compile(
            r"(?i)((?:kafka\.)?sasl\.password[\"']?\s*[:=]\s*['\"]?)[^'\";\s,}]+"
        ),
        r"\1[REDACTED]",
    ),
    # Authorization: <scheme> <credentials> header.
    (
        re.compile(r"(?i)(authorization\s*:\s*)[^\s]+(\s+[^\s]+)?"),
        r"\1[REDACTED]",
    ),
    # api_key / api-key / secret=... assignments.
    (
        re.compile(
            r"(?i)((?:api[_-]?key|secret|access[_-]?key)\s*[:=]\s*['\"]?)[^'\";\s,}]+"
        ),
        r"\1[REDACTED]",
    ),
    # URLs with embedded credentials: scheme://user:pass@host.
    (
        re.compile(r"(://[^:/@\s]+:)[^@/\s]+(@)"),
        r"\1[REDACTED]\2",
    ),
)

_SECRET_KEY_NAMES: frozenset[str] = frozenset(
    {
        "password",
        "passwd",
        "pwd",
        "token",
        "secret",
        "api_key",
        "apikey",
        "access_key",
        "sasl_password",
        "kafka_sasl_password",
        "databricks_token",
    }
)


def sanitize_message(text: str, *, extra_secrets: tuple[str, ...] = ()) -> str:
    """Redact secret-shaped values from a log/error message.

    ``extra_secrets`` are literal values to redact as well (e.g. a
    password read from the environment) — only values of length >= 8
    are redacted, so short common words are never blanked out.
    """
    cleaned = str(text)
    for pattern, replacement in _SECRET_PATTERNS:
        cleaned = pattern.sub(replacement, cleaned)
    for secret in extra_secrets:
        if secret and len(secret) >= 8 and secret in cleaned:
            cleaned = cleaned.replace(secret, "[REDACTED]")
    return cleaned


def sanitize_metadata(
    metadata: dict[str, Any], *, extra_secrets: tuple[str, ...] = ()
) -> dict[str, Any]:
    """Sanitize a structured-metadata dict for ``ops.pipeline_runs``.

    Values under secret-named keys are replaced wholesale; string
    values are passed through :func:`sanitize_message`.
    """
    cleaned: dict[str, Any] = {}
    for key, value in metadata.items():
        if key.lower() in _SECRET_KEY_NAMES:
            cleaned[key] = "[REDACTED]"
        elif isinstance(value, str):
            cleaned[key] = sanitize_message(value, extra_secrets=extra_secrets)
        else:
            cleaned[key] = value
    return cleaned


# ---------------------------------------------------------------------------
# Bounded retries (plan §7)
# ---------------------------------------------------------------------------

YAHOO_MAX_ATTEMPTS = 3
DELTA_MAX_ATTEMPTS = 5
BACKOFF_BASE_SECONDS = 2.0
BACKOFF_CAP_SECONDS = 30.0

T = TypeVar("T")


def backoff_delay(
    failed_attempt: int,
    *,
    base_delay: float = BACKOFF_BASE_SECONDS,
    cap_delay: float = BACKOFF_CAP_SECONDS,
    jitter: Callable[[float, float], float] | None = None,
) -> float:
    """Bounded exponential backoff for a failed attempt (1-based).

    ``min(base * 2**(failed_attempt - 1), cap) + uniform(0, 1)`` — the
    same formula Phase 2 used for Yahoo fetch, so existing retry
    behaviour is preserved exactly.
    """
    delay = min(base_delay * (2 ** (failed_attempt - 1)), cap_delay)
    jitter_fn = jitter or random.uniform
    return delay + jitter_fn(0, 1)


def retry_with_budget(
    fn: Callable[[], T],
    *,
    max_attempts: int,
    base_delay: float = BACKOFF_BASE_SECONDS,
    cap_delay: float = BACKOFF_CAP_SECONDS,
    retryable: Callable[[BaseException], bool] | None = None,
    sleep: Callable[[float], None] | None = None,
    jitter: Callable[[float, float], float] | None = None,
) -> T:
    """Call ``fn`` with a bounded retry budget.

    ``max_attempts`` includes the first call. A failure is retried
    only while attempts remain **and** ``retryable(exc)`` is true
    (default: retry any exception — callers with a stricter policy
    pass their own predicate, e.g. :func:`is_transient_delta_error`).
    Permanent failures fail fast on the first attempt. Raises the
    last exception after the budget is exhausted. ``sleep`` defaults
    to ``time.sleep``; pass a recorder/no-op in tests.
    """
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")
    sleep_fn = sleep if sleep is not None else time.sleep
    last_error: BaseException | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except BaseException as exc:  # noqa: BLE001 - retry policy decides
            last_error = exc
            if attempt == max_attempts:
                break
            if retryable is not None and not retryable(exc):
                break
            sleep_fn(
                backoff_delay(
                    attempt,
                    base_delay=base_delay,
                    cap_delay=cap_delay,
                    jitter=jitter,
                )
            )
    assert last_error is not None
    raise last_error


#: Substrings identifying transient Delta concurrent-write conflicts
#: (retryable). Permission / schema / analysis errors are deliberately
#: absent: they fail fast instead of burning the retry budget.
TRANSIENT_DELTA_MARKERS: tuple[str, ...] = (
    "ConcurrentAppend",
    "ConcurrentDelete",
    "ConcurrentTransaction",
    "ConcurrentModification",
    "DeltaConcurrentModification",
)


def is_transient_delta_error(exc: BaseException) -> bool:
    """True when a Delta failure looks like a transient write conflict.

    Matches the exception class name and message against the known
    concurrent-write markers. A ``PipelineError`` with a retryable
    code is also transient; permanent codes fail fast.
    """
    if isinstance(exc, PipelineError):
        return exc.retryable
    haystack = f"{type(exc).__name__} {exc}"
    return any(marker in haystack for marker in TRANSIENT_DELTA_MARKERS)


def with_delta_retry(
    max_attempts: int = DELTA_MAX_ATTEMPTS,
    sleep: Callable[[float], None] | None = None,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """Decorator: retry a Delta write on transient conflicts only.

    The wrapped function keeps its name/signature (``functools.wraps``)
    and is retried at most ``max_attempts`` total calls; permanent
    failures (permissions, schema) raise immediately. ``sleep`` is
    the backoff sleeper (tests pass a no-op).
    """

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapped(*args: Any, **kwargs: Any) -> T:
            return retry_with_budget(
                lambda: fn(*args, **kwargs),
                max_attempts=max_attempts,
                retryable=is_transient_delta_error,
                sleep=sleep,
            )

        return wrapped

    return decorator
