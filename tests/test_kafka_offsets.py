import json
from itertools import chain, repeat
from types import SimpleNamespace
from unittest.mock import Mock

import confluent_kafka
import pytest
from confluent_kafka import OFFSET_INVALID, KafkaError, KafkaException, TopicPartition

from event_notifier import consumer


@pytest.fixture
def broker(monkeypatch):
    client = Mock(spec=confluent_kafka.Consumer)
    client.list_topics.side_effect = lambda topic, timeout: SimpleNamespace(
        topics={topic: SimpleNamespace(error=None, partitions={0: None})}
    )
    client.get_watermark_offsets.side_effect = [(3, 12), (5, 28)]
    client.committed.return_value = [
        TopicPartition("commerce.events.v1", 0, OFFSET_INVALID),
        TopicPartition("data.ingest.v1", 0, OFFSET_INVALID),
    ]
    client.commit.return_value = [
        TopicPartition("commerce.events.v1", 0, 12),
        TopicPartition("data.ingest.v1", 0, 28),
    ]
    monkeypatch.setattr(confluent_kafka, "Consumer", Mock(return_value=client))
    monkeypatch.setattr(consumer, "kafka_config_from_env", dict)
    return client


def test_init_group_seeds_fresh_partitions_at_their_ends(broker):
    assert consumer.init_group({}) == ["commerce.events.v1[0]@12", "data.ingest.v1[0]@28"]
    broker.commit.assert_called_once()
    request = broker.commit.call_args.kwargs
    assert request["asynchronous"] is False
    assert [(p.topic, p.partition, p.offset) for p in request["offsets"]] == [
        ("commerce.events.v1", 0, 12),
        ("data.ingest.v1", 0, 28),
    ]
    broker.close.assert_called_once()


def test_init_group_leaves_committed_offsets_untouched(broker):
    broker.committed.return_value = [
        TopicPartition("commerce.events.v1", 0, 0),
        TopicPartition("data.ingest.v1", 0, 17),
    ]

    assert consumer.init_group({}) == ["already initialised"]
    broker.commit.assert_not_called()
    broker.close.assert_called_once()


def test_init_group_refuses_to_advance_a_partly_seeded_group(broker, capsys):
    broker.committed.return_value[0] = TopicPartition("commerce.events.v1", 0, 9)

    assert consumer.main(["init-group"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result == {"status": "error", "error": "consumer group partially initialised"}
    broker.commit.assert_not_called()
    broker.close.assert_called_once()


def test_init_group_refuses_to_seed_when_offset_lookup_reports_an_error(broker, capsys):
    broker.committed.return_value[0] = SimpleNamespace(
        topic="commerce.events.v1",
        partition=0,
        offset=OFFSET_INVALID,
        error=KafkaError(KafkaError._TIMED_OUT, "synthetic broker detail"),
    )

    assert consumer.main(["init-group"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result == {"status": "error", "error": "group initialisation offset lookup failed"}
    broker.commit.assert_not_called()
    broker.close.assert_called_once()


def test_init_group_refuses_to_seed_when_a_topic_is_unavailable(broker, capsys):
    available = SimpleNamespace(error=None, partitions={0: None})
    unavailable = SimpleNamespace(
        error=KafkaError(KafkaError._TIMED_OUT, "synthetic broker detail"), partitions={}
    )
    broker.list_topics.side_effect = [
        SimpleNamespace(topics={"commerce.events.v1": available}),
        SimpleNamespace(topics={"data.ingest.v1": unavailable}),
    ]
    broker.committed.return_value = broker.committed.return_value[:1]
    broker.commit.return_value = broker.commit.return_value[:1]

    assert consumer.main(["init-group"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result == {"status": "error", "error": "group initialisation topic lookup failed"}
    broker.commit.assert_not_called()
    broker.close.assert_called_once()


@pytest.mark.parametrize("failure", ["partition-error", "exception", "wrong-offset"])
def test_init_group_reports_commit_failure_without_broker_details(broker, capsys, failure):
    error = KafkaError(KafkaError._TIMED_OUT, "synthetic broker detail")
    if failure == "partition-error":
        broker.commit.return_value[1] = SimpleNamespace(
            topic="data.ingest.v1", partition=0, offset=28, error=error
        )
    elif failure == "exception":
        broker.commit.side_effect = KafkaException(error)
    else:
        broker.commit.return_value[1] = TopicPartition("data.ingest.v1", 0, 27)

    assert consumer.main(["init-group"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result == {"status": "error", "error": "group initialisation commit failed"}
    broker.close.assert_called_once()


@pytest.mark.parametrize("failure", ["absent", "partition-error", "exception", "wrong-offset"])
def test_run_reports_unconfirmed_commit_without_broker_details(broker, failure):
    topic = "data.ingest.v1"
    message = Mock()
    message.error.return_value = None
    message.value.return_value = (
        b'{"type":"intake.intake.failed","data":{"intake_key":"example","status":"failed"}}'
    )
    message.topic.return_value = topic
    message.partition.return_value = 0
    message.offset.return_value = 2
    broker.poll.side_effect = chain([message], repeat(None))
    error = KafkaError(KafkaError._TIMED_OUT, "synthetic broker detail")
    if failure == "absent":
        broker.commit.return_value = None
    elif failure == "partition-error":
        broker.commit.return_value = [SimpleNamespace(error=error)]
    elif failure == "exception":
        broker.commit.side_effect = KafkaException(error)
    else:
        broker.commit.return_value = [TopicPartition(topic, 0, 2)]

    adapter = consumer.KafkaConsumer({})
    broker.assignment.return_value = [TopicPartition(topic, 0)]
    sent = []
    result = consumer.run(adapter, sent.append, idle_seconds=0, clock=iter(range(30)).__next__)

    assert (result.status, result.error, result.notified) == ("error", "commit failed", 1)
    assert len(sent) == 1
    broker.poll.assert_called_once()


def test_run_reports_poll_exception_without_broker_details(broker):
    broker.poll.side_effect = KafkaException(KafkaError(KafkaError._TIMED_OUT, "broker fixture"))
    result = consumer.run(consumer.KafkaConsumer({}), Mock())

    assert (result.status, result.error, result.seen) == ("error", "consume error", 0)
    broker.commit.assert_not_called()
