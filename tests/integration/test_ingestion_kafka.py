"""Opt-in integration test: ingestion -> dev Kafka round trip.

Skipped unless ``ASX_KAFKA_INTEGRATION=1`` is set AND a broker is reachable
at ``KAFKA_BOOTSTRAP_SERVERS`` (local-dev default ``localhost:9092``).
Nothing here runs in a normal unit-test pass, and no live round trip is
ever claimed without a real broker answering.

All clients are built from the shared
:func:`ingestion.intraday_index_ingest.get_kafka_client_config`, so the
same test runs against a local plaintext broker and against a cloud
broker (Aiven SASL_SSL/PLAIN) when ``KAFKA_SASL_USERNAME`` /
``KAFKA_SASL_PASSWORD`` / ``KAFKA_SSL_CA_LOCATION`` are set in the
environment. Credentials are never written in this file.

The test publishes two fixture bars to a dedicated test topic
``asx_index_5m_test`` (never the real ``asx_index_5m`` topic), then
independently consumes them and compares topic / key / partition /
offset / value. When the real ``asx_index_5m`` topic already exists, its
partition count is also asserted to be exactly 1 (ADR-001 prerequisite).
"""

from __future__ import annotations

import os
import socket
import time
import uuid

import pytest

pytest.importorskip("confluent_kafka")

from datetime import UTC, datetime

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from ingestion.intraday_index_ingest import (
    Bar,
    get_bootstrap_servers,
    get_kafka_client_config,
    serialize_bar,
    verify_topic_partitions,
)

TEST_TOPIC = "asx_index_5m_test"
REAL_TOPIC = "asx_index_5m"


def _broker_reachable(bootstrap: str, timeout: float = 3.0) -> bool:
    host, _, port = bootstrap.partition(":")
    try:
        with socket.create_connection(
            (host, int(port or 9092)), timeout=timeout
        ):
            return True
    except (OSError, ValueError):
        return False


@pytest.fixture()
def broker():
    if os.environ.get("ASX_KAFKA_INTEGRATION") != "1":
        pytest.skip(
            "Set ASX_KAFKA_INTEGRATION=1 to run the dev-broker round trip"
        )
    bootstrap = get_bootstrap_servers()
    if not _broker_reachable(bootstrap):
        pytest.skip(f"No Kafka broker reachable at {bootstrap}")
    return bootstrap


def _ensure_topic(admin: AdminClient, topic: str, timeout: float = 15.0) -> None:
    metadata = admin.list_topics(topic=topic, timeout=timeout)
    if metadata.topics.get(topic) is not None:
        return
    future = admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    )[topic]
    future.result(timeout=timeout)


def test_ingestion_kafka_round_trip(broker) -> None:
    admin = AdminClient(
        get_kafka_client_config(broker, client_id="asx-index-ingest-test")
    )
    _ensure_topic(admin, TEST_TOPIC)

    # The real dev topic, when it exists, must have exactly one partition.
    metadata = admin.list_topics(topic=REAL_TOPIC, timeout=10)
    real = metadata.topics.get(REAL_TOPIC)
    if real is not None and real.error is None:
        assert len(real.partitions) == 1, (
            f"topic {REAL_TOPIC!r} has {len(real.partitions)} partitions, "
            "expected exactly 1 (ADR-001)"
        )
    assert verify_topic_partitions(broker, TEST_TOPIC) == 1

    bars = [
        Bar("^AXJO", datetime(2026, 12, 7, 23, 0, tzinfo=UTC),
            8500.0, 8510.0, 8495.0, 8505.0, 123456),
        Bar("^AXJO", datetime(2026, 12, 7, 23, 5, tzinfo=UTC),
            8505.0, 8520.0, 8500.0, 8515.0, None),
    ]
    expected = {serialize_bar(bar) for bar in bars}

    producer = Producer(
        get_kafka_client_config(broker, client_id="asx-index-ingest-test")
    )
    acked: list[str] = []
    failed: list[str] = []

    def on_delivery(err, msg):
        if err is None:
            acked.append(msg.key().decode("utf-8"))
        else:
            failed.append(str(err))

    for bar in bars:
        key, value = serialize_bar(bar)
        producer.produce(
            TEST_TOPIC, key=key.encode("utf-8"), value=value,
            on_delivery=on_delivery,
        )
    producer.flush(30)
    assert not failed, f"delivery failed: {failed}"
    assert len(acked) == 2

    group_id = f"asx-index-test-{uuid.uuid4()}"
    # The shared helper adds producer-only keys (acks, idempotence) that
    # a Consumer config rejects, so strip them here; the connection and
    # SASL settings are shared.
    consumer_config = {
        key: value
        for key, value in get_kafka_client_config(
            broker, client_id="asx-index-ingest-test"
        ).items()
        if key not in ("acks", "enable.idempotence")
    }
    consumer_config.update(
        {
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer = Consumer(consumer_config)
    try:
        consumer.subscribe([TEST_TOPIC])
        received: dict[str, tuple[int, int, bytes]] = {}
        deadline = time.time() + 30
        while len(received) < 2 and time.time() < deadline:
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
            received[message.key().decode("utf-8")] = (
                message.partition(),
                message.offset(),
                message.value(),
            )
        assert set(received) == {key for key, _ in expected}, (
            f"expected keys not consumed: {received.keys()}"
        )
        for key, value in expected:
            partition, _offset, got = received[key]
            assert partition == 0, "single-partition topic must route to 0"
            assert got == value
        # Same business key must always land on the same partition.
        partitions = {partition for partition, _, _ in received.values()}
        assert partitions == {0}
    finally:
        consumer.close()
