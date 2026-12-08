"""Local Spark fixture for unit tests.

Deterministic timezone (UTC) and minimal shuffle partitions. If no JVM is
available in this environment, the fixture skips Spark-dependent tests
instead of failing them — schema/config tests do not need Spark.
"""

from __future__ import annotations

import sys

import pytest

sys.path.insert(0, "src")


@pytest.fixture(scope="session")
def spark():
    """Session-scoped local SparkSession, or skip if the JVM is unavailable."""
    try:
        from pyspark.sql import SparkSession
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"PySpark unavailable: {exc}")
    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("asx-index-unit-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as exc:  # noqa: BLE001 - JVM missing, etc.
        pytest.skip(f"SparkSession unavailable (JVM?): {exc}")
    yield session
    session.stop()
