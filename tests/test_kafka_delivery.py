import json

import pytest
from confluent_kafka import OFFSET_INVALID, Consumer, Producer, TopicPartition

from event_notifier import consumer


def intake(state, key):
    return json.dumps(
        {"type": f"intake.intake.{state}", "data": {"status": state, "intake_key": key}}
    ).encode()


@pytest.fixture
def broker():
    producer = Producer({"test.mock.num.brokers": 1, "message.timeout.ms": 5000, "log_level": 0})
    brokers = producer.list_topics(timeout=3).brokers.values()
    assert brokers and all(node.host == "127.0.0.1" for node in brokers)
    config = {
        "bootstrap.servers": ",".join(f"{node.host}:{node.port}" for node in brokers),
        "socket.timeout.ms": 5000,
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 1000,
        "log_level": 0,
    }

    def publish(topic, *values):
        errors = []
        for value in values:
            producer.produce(
                topic, value, partition=0, on_delivery=lambda error, _: errors.append(error)
            )
        assert producer.flush(5) == 0
        assert errors == [None] * len(values)

    def committed(topic):
        reader = Consumer({**config, "group.id": consumer.GROUP_ID, "enable.auto.commit": False})
        try:
            (position,) = reader.committed([TopicPartition(topic, 0)], timeout=5)
            assert position.error is None
            return position.offset
        finally:
            reader.close()

    publish(consumer.TOPICS[0], b"{}")
    publish(consumer.TOPICS[1], intake("failed", "before-initialization"))
    return config, publish, committed


def drain(config, send):
    adapter = consumer.KafkaConsumer(config)
    try:
        return consumer.run(adapter, send, run_seconds=20, join_timeout=12, idle_seconds=0.1)
    finally:
        adapter.close()


def test_uninitialized_group_reports_missing_offset(broker):
    config, _publish, committed = broker
    sent = []

    result = drain(config, sent.append)

    assert (result.status, result.error) == ("error", "consumer offset unavailable")
    assert sent == []
    assert committed(consumer.TOPICS[1]) == OFFSET_INVALID


def test_failed_delivery_restarts_from_the_broker_committed_offset(broker):
    config, publish, committed = broker
    topic = consumer.TOPICS[1]
    positions = consumer.init_group(config)
    assert f"{topic}[0]@1" in positions
    assert committed(topic) == 1
    publish(
        topic,
        intake("landed", "ignored"),
        intake("failed", "retry-me"),
        b"{",
        intake("rejected", "next"),
    )

    attempted = []

    def reject(text):
        attempted.append(text)
        raise consumer.SendError("local delivery failed")

    failed = drain(config, reject)
    assert (failed.status, failed.error, failed.seen, failed.ignored) == (
        "error",
        "local delivery failed",
        2,
        1,
    )
    assert len(attempted) == 1 and "retry-me" in attempted[0]
    assert committed(topic) == 2

    sent = []
    retried = drain(config, sent.append)
    assert (retried.status, retried.seen, retried.notified, retried.invalid) == ("ok", 3, 2, 1), (
        retried
    )
    assert sent[0] == attempted[0]
    assert "next" in sent[1]
    assert committed(topic) == 5
