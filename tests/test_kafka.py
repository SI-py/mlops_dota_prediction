"""Real broker duplicate delivery and PG-commit/Kafka-commit crash boundary."""

import json
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_storage import db, frame, ingest  # noqa: F401 - shared isolated DB fixture

pytestmark = pytest.mark.integration


def poll_record(consumer):
    until = time.monotonic() + 15
    while time.monotonic() < until:
        msg = consumer.poll(0.5)
        if msg is not None:
            if msg.error():
                raise AssertionError(str(msg.error()))
            return msg
    raise AssertionError("Kafka delivery timeout")


def test_real_ack_repeat_and_pg_commit_before_kafka_commit(db):  # noqa: F811 - pytest fixture
    store, _ = db
    event = ingest(db, [frame()])[0]["payload"]
    broker = store.settings.kafka_bootstrap
    admin = AdminClient({"bootstrap.servers": broker})
    topic = "dotapulse-test-" + uuid.uuid4().hex
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(15)
    consumers = []
    try:
        producer = Producer(
            {"bootstrap.servers": broker, "enable.idempotence": True, "acks": "all"}
        )
        # Relay received first ACK, crashed before marking sent; identical logical ID is resent.
        for _ in range(2):
            ack = []
            producer.produce(
                topic,
                key=event["analysis_session_id"],
                value=json.dumps(event),
                on_delivery=lambda err, msg, ack=ack: ack.append(err),
            )
            assert producer.flush(15) == 0 and ack == [None]
        cfg = {
            "bootstrap.servers": broker,
            "group.id": "test-" + uuid.uuid4().hex,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
        first = Consumer(cfg)
        consumers.append(first)
        first.assign([TopicPartition(topic, 0, 0)])
        msg = poll_record(first)
        store.process_record(topic, 0, msg.offset(), json.loads(msg.value()))
        # Durable business effect, then death before broker offset commit.
        first.close()
        consumers.remove(first)
        restarted = Consumer(cfg)
        consumers.append(restarted)
        restarted.assign([TopicPartition(topic, 0, 0)])
        duplicate = poll_record(restarted)
        assert (
            store.process_record(topic, 0, duplicate.offset(), json.loads(duplicate.value()))
            == "DUPLICATE_OFFSET"
        )
        replay = poll_record(restarted)
        assert (
            store.process_record(topic, 0, replay.offset(), json.loads(replay.value()))
            == "DUPLICATE_EVENT"
        )
        restarted.commit(
            offsets=[TopicPartition(topic, 0, replay.offset() + 1)], asynchronous=False
        )
        assert restarted.committed([TopicPartition(topic, 0)], timeout=10)[0].offset == 2
        assert store.checkpoint(topic, 0) == 2
        with store.connect() as c:
            assert c.execute("SELECT count(*) n FROM decisions").fetchone()["n"] == 1
            assert c.execute("SELECT count(*) n FROM consumer_inbox").fetchone()["n"] == 1
    finally:
        for consumer in consumers:
            consumer.close()
        admin.delete_topics([topic])[topic].result(15)


def test_init_is_idempotent_with_existing_topics(db):  # noqa: F811 - pytest fixture
    from dotapulse.worker import initialize

    store, model = db
    initialize(store, model)
    initialize(store, model)
    with store.connect() as c:
        assert c.execute("SELECT count(*) n FROM models").fetchone()["n"] == 1
        assert c.execute("SELECT count(*) n FROM kafka_topic_ids").fetchone()["n"] == 3
