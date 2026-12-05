"""`read_topic` and `latest_per_key`: reading an upsert table over Kafka as Flink reads it (D-076).

The four decision tables are upsert tables. A record carries an Avro key (the table's primary
key), a second record for a key replaces the first, and a tombstone (no value, what `uv run reset`
writes) deletes its key. `read_topic(..., keys=True)` decodes every key and keeps tombstones as
key-only records; `latest_per_key` folds them into the table's rows. The reading goes through a
fake consumer (the network boundary) and the real Avro serializer and deserializer, against an
in-memory Schema Registry holding the schemas Flink registers for `payments_decisions`.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.common.topic_reader import KAFKA_KEY, KAFKA_TIMESTAMP, TOMBSTONE, jsonable, latest_per_key, read_topic

TOPIC = "payments_decisions"
_TS = {"type": "long", "logicalType": "local-timestamp-millis"}  # a TIMESTAMP(3) (D-027)
# As Confluent Cloud registers them from sql/payments/04_create_table_payments_decisions.sql: the key holds the
# primary key's columns, in order; the value every column ('value.fields-include' = 'all'). Only
# the columns these tests read are in the value.
NAMESPACE = "org.apache.flink.avro.generated.record"
KEY_SCHEMA = {"type": "record", "name": "payments_decisions_key", "namespace": NAMESPACE,
              "fields": [{"name": "window_end", "type": _TS}, {"name": "service_name", "type": "string"}]}  # fmt: skip
VALUE_SCHEMA = {"type": "record", "name": "payments_decisions_value", "namespace": NAMESPACE,
                "fields": [{"name": "window_end", "type": _TS}, {"name": "service_name", "type": "string"},
                           {"name": "agent_name", "type": "string"}, {"name": "action", "type": "string"}]}  # fmt: skip
CARD = {k: "x" for k in ("AIOPS_KAFKA_BOOTSTRAP", "AIOPS_KAFKA_API_KEY", "AIOPS_KAFKA_API_SECRET",
                         "AIOPS_SCHEMA_REGISTRY_URL", "AIOPS_SR_API_KEY", "AIOPS_SR_API_SECRET")}  # fmt: skip
W1, W2 = datetime(2026, 11, 12, 9, 46, 0), datetime(2026, 11, 12, 9, 46, 10)  # naive: TIMESTAMP(3)s


@pytest.fixture
def registry() -> SchemaRegistryClient:
    sr = SchemaRegistryClient.new_client({"url": "mock://"})
    sr.register_schema(f"{TOPIC}-key", Schema(json.dumps(KEY_SCHEMA), "AVRO"))
    sr.register_schema(f"{TOPIC}-value", Schema(json.dumps(VALUE_SCHEMA), "AVRO"))
    return sr


def _bytes(sr, field: MessageField, record: dict) -> bytes:
    ser = AvroSerializer(sr, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True})
    return ser(record, SerializationContext(TOPIC, field))


def _decision(sr, window_end: datetime, agent: str, action: str, ts_ms: int):
    key = {"window_end": window_end, "service_name": "payments"}
    value = {**key, "agent_name": agent, "action": action}
    return _bytes(sr, MessageField.KEY, key), _bytes(sr, MessageField.VALUE, value), ts_ms


def _tombstone(sr, window_end: datetime, ts_ms: int):
    return _bytes(sr, MessageField.KEY, {"window_end": window_end, "service_name": "payments"}), None, ts_ms


def _read(monkeypatch, sr, messages, **kwargs) -> list[dict]:
    """`read_topic` over a fake consumer holding `messages` (key bytes, value bytes or None, Kafka
    timestamp) on one partition, then its end."""
    import confluent_kafka
    import confluent_kafka.schema_registry

    eof = SimpleNamespace(code=lambda: confluent_kafka.KafkaError._PARTITION_EOF)

    def msg(key=None, value=None, ts=None, end=False):
        return SimpleNamespace(error=lambda: eof if end else None, key=lambda: key, value=lambda: value,
                               partition=lambda: 0, timestamp=lambda: (1, ts))  # fmt: skip

    class FakeConsumer:
        def __init__(self, conf):
            self.queue = [msg(*m) for m in messages] + [msg(end=True)]

        def list_topics(self, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions={0: None})})

        def assign(self, partitions):
            pass

        def poll(self, timeout):
            return self.queue.pop(0) if self.queue else None

        def close(self):
            pass

    monkeypatch.setattr(confluent_kafka, "Consumer", FakeConsumer)
    monkeypatch.setattr(confluent_kafka.schema_registry, "SchemaRegistryClient", lambda conf: sr)
    return read_topic(CARD, TOPIC, **kwargs)


def test_without_keys_a_tombstone_is_skipped_as_before(monkeypatch, registry):
    records = _read(monkeypatch, registry, [_decision(registry, W1, "health_agent", "ROLLBACK", 1),
                                            _tombstone(registry, W1, 2)])  # fmt: skip
    assert records == [{"window_end": W1, "service_name": "payments", "agent_name": "health_agent",
                        "action": "ROLLBACK"}]  # fmt: skip


def test_with_keys_each_record_carries_its_decoded_key_and_a_tombstone_comes_back_as_its_key(monkeypatch, registry):
    messages = [_decision(registry, W1, "health_agent", "ROLLBACK", 1_800_000_004_250),
                _tombstone(registry, W1, 1_800_000_009_000)]  # fmt: skip
    live, tombstone = _read(monkeypatch, registry, messages, keys=True, timestamps=True)
    key = {"window_end": W1, "service_name": "payments"}  # through the registered key schema
    assert live == {**key, "agent_name": "health_agent", "action": "ROLLBACK", KAFKA_KEY: key,
                    KAFKA_TIMESTAMP: datetime(2027, 1, 15, 8, 0, 4, 250000, tzinfo=timezone.utc)}  # fmt: skip
    assert tombstone == {TOMBSTONE: True, KAFKA_KEY: key,
                         KAFKA_TIMESTAMP: datetime(2027, 1, 15, 8, 0, 9, tzinfo=timezone.utc)}  # fmt: skip


def test_read_with_keys_an_upsert_table_folds_into_its_rows(monkeypatch, registry):
    """A reset tombstoned W1's first answer and the replay wrote it again; W2 was written twice
    and then tombstoned."""
    messages = [
        _decision(registry, W1, "health_agent", "OBSERVE", 1),
        _decision(registry, W2, "health_agent", "ROLLBACK", 2),
        _tombstone(registry, W1, 3),
        _decision(registry, W2, "health_agent", "OBSERVE", 4),
        _tombstone(registry, W2, 5),
        _decision(registry, W1, "health_agent", "ROLLBACK", 6),
    ]
    rows = latest_per_key(_read(monkeypatch, registry, messages, keys=True))
    assert rows == [{"window_end": W1, "service_name": "payments", "agent_name": "health_agent", "action": "ROLLBACK"}]


# --- latest_per_key ------------------------------------------------------------------------


def _rec(window: str, action: str, **extra) -> dict:
    return {"window_end": window, "service_name": "payments", "action": action,
            KAFKA_KEY: {"window_end": window, "service_name": "payments"}, **extra}  # fmt: skip


def _gone(window: str) -> dict:
    return {TOMBSTONE: True, KAFKA_KEY: {"window_end": window, "service_name": "payments"}}


def test_the_latest_value_for_a_key_wins_and_rows_come_in_the_order_they_were_last_written():
    rows = latest_per_key([_rec("A", "OBSERVE"), _rec("B", "ROLLBACK"), _rec("A", "ROLLBACK", kafka_timestamp="t3")])
    assert rows == [
        {"window_end": "B", "service_name": "payments", "action": "ROLLBACK"},
        {"window_end": "A", "service_name": "payments", "action": "ROLLBACK", "kafka_timestamp": "t3"},
    ]


def test_a_key_whose_latest_record_is_a_tombstone_is_dropped_and_one_written_again_is_back():
    rows = latest_per_key([_rec("A", "OBSERVE"), _rec("B", "OBSERVE"), _gone("A"), _gone("B"), _rec("B", "ROLLBACK")])
    assert rows == [{"window_end": "B", "service_name": "payments", "action": "ROLLBACK"}]
    assert latest_per_key([_gone("A")]) == []  # a tombstone for a key never written deletes nothing


def test_the_keys_fields_fill_in_a_value_without_them_and_the_values_own_win():
    """Decision 7's fallback: were 'value.fields-include' = 'all' refused, the value would lack the
    key's columns, and the row would still read whole."""
    bare = {"action": "ROLLBACK", KAFKA_KEY: {"window_end": "A", "service_name": "payments"}}
    assert latest_per_key([bare]) == [{"window_end": "A", "service_name": "payments", "action": "ROLLBACK"}]
    odd = {**_rec("A", "OBSERVE"), "service_name": "from the value"}
    assert latest_per_key([odd])[0]["service_name"] == "from the value"


def test_a_record_without_a_key_stays_as_it_is():
    loose = {"window_end": "A", "action": "OBSERVE", KAFKA_KEY: None}
    rows = latest_per_key([loose, dict(loose), {TOMBSTONE: True, KAFKA_KEY: None}])
    assert rows == [{"window_end": "A", "action": "OBSERVE"}] * 2


def test_the_rows_dump_as_json():
    """`evaluate` dumps a decision table's rows: nothing of the key is left that JSON can't hold."""
    key = {"window_end": W1, "service_name": "p"}
    [row] = latest_per_key([{"window_end": W1, "action": "OBSERVE", KAFKA_KEY: key}])
    assert json.loads(json.dumps(jsonable(row))) == {"window_end": "2026-11-12T09:46:00.000Z", "service_name": "p",
                                                      "action": "OBSERVE"}  # fmt: skip
