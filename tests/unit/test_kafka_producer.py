"""Unit tests for Kafka publishing (mock producer).

Delivery acknowledgments, bounded retry on a full local queue, and
failure accounting. No broker is needed: ``FakeProducer`` mimics the
subset of the confluent-kafka ``Producer`` API used by ``publish_bars``
(``produce`` / ``poll`` / ``flush`` plus ``on_delivery`` callbacks).
"""

from __future__ import annotations

from datetime import UTC, datetime

from ingestion.intraday_index_ingest import (
    Bar,
    get_kafka_client_config,
    publish_bars,
    serialize_bar,
)


class FakeMessage:
    """Minimal stand-in for a confluent-kafka ``Message``."""

    def __init__(self, topic: str, partition: int, offset: int,
                 key: bytes, value: bytes) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes:
        return self._key

    def value(self) -> bytes:
        return self._value


class FakeError:
    """Stand-in for a confluent-kafka delivery error."""

    def __init__(self, message: str) -> None:
        self._message = message

    def __str__(self) -> str:
        return self._message


class FakeProducer:
    """In-memory producer with confluent-kafka-compatible delivery flow.

    ``produce`` queues the record; ``poll``/``flush`` invoke the delivery
    callbacks. Keys in ``fail_keys`` are delivered with an error.
    When ``buffer_error_on_first_produce`` is set, the first ``produce``
    call raises ``BufferError`` (full local queue) exactly once.
    """

    def __init__(
        self,
        fail_keys: set[bytes] | None = None,
        buffer_error_on_first_produce: bool = False,
    ) -> None:
        self.messages: list[dict] = []
        self.pending: list[tuple[dict, object]] = []
        self.fail_keys = set(fail_keys or [])
        self._buffer_error_armed = buffer_error_on_first_produce
        self.flush_calls: list[float | None] = []
        self.poll_calls = 0

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self._buffer_error_armed:
            self._buffer_error_armed = False
            raise BufferError("Local queue full")
        record = {
            "topic": topic,
            "key": key,
            "value": value,
            "partition": 0,
            "offset": len(self.messages),
        }
        self.messages.append(record)
        self.pending.append((record, on_delivery))

    def poll(self, timeout=0):
        self.poll_calls += 1
        pending, self.pending = self.pending, []
        for record, on_delivery in pending:
            err = None
            if record["key"] in self.fail_keys:
                err = FakeError("mock delivery failure")
            message = FakeMessage(
                record["topic"], record["partition"], record["offset"],
                record["key"], record["value"],
            )
            if on_delivery is not None:
                on_delivery(err, message)

    def flush(self, timeout=None):
        self.flush_calls.append(timeout)
        self.poll(0)
        return 0


def _bar(minute: int, close: float = 8505.0) -> Bar:
    return Bar(
        "^AXJO", datetime(2026, 12, 7, 23, minute, tzinfo=UTC),
        8500.0, 8510.0, 8495.0, close, 123456,
    )


def test_publish_all_acked() -> None:
    producer = FakeProducer()
    bars = [_bar(0), _bar(5)]
    result = publish_bars(producer, "asx_index_5m", bars, sleep=lambda _: None)
    assert result.attempted == 2
    assert result.acked == 2
    assert result.failed == 0
    assert result.errors == []
    assert producer.flush_calls  # flush is always called before exit
    assert len(producer.messages) == 2
    key, value = serialize_bar(bars[0])
    assert producer.messages[0]["topic"] == "asx_index_5m"
    assert producer.messages[0]["key"] == key.encode("utf-8")
    assert producer.messages[0]["value"] == value


def test_publish_delivery_error_counts_failed() -> None:
    _, value0 = serialize_bar(_bar(0))
    key0, _ = serialize_bar(_bar(0))
    producer = FakeProducer(fail_keys={key0.encode("utf-8")})
    result = publish_bars(
        producer, "asx_index_5m", [_bar(0), _bar(5)], sleep=lambda _: None
    )
    assert result.acked == 1
    assert result.failed == 1
    assert any("mock delivery failure" in e for e in result.errors)
    assert producer.messages[0]["value"] == value0


def test_publish_buffer_error_retried_then_acked() -> None:
    producer = FakeProducer(buffer_error_on_first_produce=True)
    result = publish_bars(
        producer, "asx_index_5m", [_bar(0), _bar(5)], sleep=lambda _: None
    )
    assert result.acked == 2
    assert result.failed == 0
    assert len(producer.messages) == 2


def test_publish_empty_list_still_flushes() -> None:
    producer = FakeProducer()
    result = publish_bars(producer, "asx_index_5m", [], sleep=lambda _: None)
    assert result.attempted == 0
    assert result.acked == 0
    assert result.failed == 0
    assert producer.flush_calls == [30.0]


def test_publish_unacked_messages_count_as_failed() -> None:
    """A producer that never invokes callbacks must not report success."""

    class SilentProducer(FakeProducer):
        def poll(self, timeout=0):
            self.poll_calls += 1  # deliver nothing, ever

    producer = SilentProducer()
    result = publish_bars(
        producer, "asx_index_5m", [_bar(0)], sleep=lambda _: None
    )
    assert result.acked == 0
    assert result.failed == 1
    assert any("not acknowledged" in e for e in result.errors)


def test_verify_topic_partitions_tolerates_concurrent_create(monkeypatch) -> None:
    """If the topic appears between the metadata check and the create call
    (TOPIC_ALREADY_EXISTS), the check must read the real partition count
    instead of failing. Regression test for the I6 round-trip failure on
    2026-12-08, where the test topic was created just before this check."""
    from ingestion.intraday_index_ingest import verify_topic_partitions

    class FakeTopic:
        def __init__(self, error, partitions):
            self.error = error
            self.partitions = partitions

    class FakeMetadata:
        def __init__(self, topics):
            self.topics = topics

    class FakeKafkaException(Exception):
        """Stand-in for cimpl.KafkaException (only its message matters)."""

    class FakeFuture:
        def result(self, timeout=None):
            raise FakeKafkaException(
                "KafkaError{code=TOPIC_ALREADY_EXISTS,val=36,"
                "str=\"Topic 'asx_index_5m_test' already exists.\"}"
            )

    class FakeAdmin:
        def __init__(self, config):
            self.calls = 0

        def list_topics(self, topic=None, timeout=None):
            self.calls += 1
            if self.calls == 1:
                # Metadata has not propagated the just-created topic yet.
                return FakeMetadata({topic: FakeTopic("error", {})})
            return FakeMetadata({topic: FakeTopic(None, {0: object()})})

        def create_topics(self, topics):
            return {topics[0].topic: FakeFuture()}

    class FakeNewTopic:
        def __init__(self, topic, num_partitions, replication_factor):
            self.topic = topic

    monkeypatch.setattr(
        "confluent_kafka.admin.AdminClient", FakeAdmin
    )
    monkeypatch.setattr("confluent_kafka.admin.NewTopic", FakeNewTopic)
    assert verify_topic_partitions("localhost:9092", "asx_index_5m_test") == 1


# --- shared Kafka client config (plaintext vs SASL) -----------------------


def _clear_sasl_env(monkeypatch) -> None:
    """Remove every SASL env var so the plaintext shape is tested."""
    for name in (
        "KAFKA_SASL_USERNAME",
        "KAFKA_SASL_PASSWORD",
        "KAFKA_SSL_CA_LOCATION",
    ):
        monkeypatch.delenv(name, raising=False)


def test_kafka_client_config_plaintext_without_sasl_env(monkeypatch) -> None:
    """No SASL env vars: plaintext config, local-dev behaviour."""
    _clear_sasl_env(monkeypatch)
    config = get_kafka_client_config("localhost:9092")
    assert config == {
        "bootstrap.servers": "localhost:9092",
        "client.id": "asx-index-ingest-dev",
        "acks": "all",
        "enable.idempotence": True,
    }
    assert "security.protocol" not in config
    assert "sasl.username" not in config
    assert "sasl.password" not in config


def test_kafka_client_config_sasl_with_all_env_vars(monkeypatch) -> None:
    """SASL env vars set: SASL_SSL/PLAIN plus username, password and CA."""
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "avnadmin")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-only-password")
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", "/tmp/ca.pem")
    config = get_kafka_client_config(
        "kafka-test.g.aivencloud.com:22753", client_id="test-client"
    )
    assert config["bootstrap.servers"] == "kafka-test.g.aivencloud.com:22753"
    assert config["client.id"] == "test-client"
    assert config["acks"] == "all"
    assert config["enable.idempotence"] is True
    assert config["security.protocol"] == "SASL_SSL"
    assert config["sasl.mechanism"] == "PLAIN"
    assert config["sasl.username"] == "avnadmin"
    assert config["sasl.password"] == "test-only-password"
    assert config["ssl.ca.location"] == "/tmp/ca.pem"


def test_kafka_client_config_sasl_without_ca_location(monkeypatch) -> None:
    """SASL without a CA file: no ssl.ca.location key at all."""
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "avnadmin")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-only-password")
    monkeypatch.delenv("KAFKA_SSL_CA_LOCATION", raising=False)
    config = get_kafka_client_config("kafka-test.g.aivencloud.com:22753")
    assert config["security.protocol"] == "SASL_SSL"
    assert "ssl.ca.location" not in config
