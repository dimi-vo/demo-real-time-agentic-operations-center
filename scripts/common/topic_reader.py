"""Read a whole Flink-produced topic over Kafka, deserialized with its registered Avro schema.

Used by `uv run evaluate` (and later the dashboard) to read `service_health` and the
decision tables without starting a Flink statement: a plain Kafka consumer with
the card's Kafka key, manual partition assignment from the beginning, no committed
offsets, and `read_committed` isolation (Flink's sink is transactional, so this skips
anything a failed checkpoint aborted). It stops when every partition reports EOF.

These topics are small (`service_health` is one row per 10 s for payments, 360 rows an hour),
so reading from the beginning is cheap and gives callers the topic's head too, which
`evaluate` needs for its fresh-start measurement.

The four decision tables are upsert tables (D-076): each record has an Avro key (the table's
primary key), a second record for a key replaces the first, and a tombstone (a record with no
value, what `uv run reset` writes) deletes its key. A tombstone has no value to say which
decision it deletes, so `read_topic(..., keys=True)` decodes every key and keeps tombstones as
key-only records, and `latest_per_key` folds them into the rows Flink sees in the table.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

from scripts.common.tls import tls_conf

# The field `read_topic(..., timestamps=True)` adds to each record: its Kafka timestamp. Not a
# column; `evaluate` times the ticket agents' hops with it (D-068).
KAFKA_TIMESTAMP = "kafka_timestamp"
# The fields `read_topic(..., keys=True)` adds: each record's decoded Kafka key, and True on a
# tombstone, which comes back with its key and nothing of a value. Not columns either:
# `latest_per_key` uses them and drops them (D-076).
KAFKA_KEY = "kafka_key"
TOMBSTONE = "tombstone"


class TopicNotFound(Exception):
    """The topic doesn't exist (yet)."""


def _need(card: dict[str, str], key: str) -> str:
    value = card.get(key)
    if not value:
        raise SystemExit(f"Credential card is missing {key}. Re-run `uv run deploy --track pre-provisioned`.")
    return value


def schema_registry(card: dict[str, str]):
    """A Schema Registry client with the card's URL and key: what `read_topic` decodes with."""
    from confluent_kafka.schema_registry import SchemaRegistryClient

    return SchemaRegistryClient(
        {
            "url": _need(card, "AIOPS_SCHEMA_REGISTRY_URL"),
            "basic.auth.user.info": f"{_need(card, 'AIOPS_SR_API_KEY')}:{_need(card, 'AIOPS_SR_API_SECRET')}",
            **tls_conf(),
        }
    )


def decode_key(key: bytes | None, topic: str, key_deserializer) -> dict | None:
    """A message's Avro key as a dict of the table's primary-key columns, or None without one. A
    primitive string key is a ``service_name`` (``service_deployments``, D-048).

    The one key decoder: `read_topic` and the ops wall's consumer threads both read an upsert
    table's keys with it."""
    if key is None:
        return None
    from confluent_kafka.serialization import MessageField, SerializationContext

    key_record = key_deserializer(key, SerializationContext(topic, MessageField.KEY))
    if isinstance(key_record, dict):
        return key_record
    if isinstance(key_record, str):  # a primitive string key schema
        return {"service_name": key_record}
    return None


def read_topic(
    card: dict[str, str],
    topic: str,
    *,
    max_seconds: float = 180.0,
    idle_seconds: float = 15.0,
    isolation: str = "read_committed",
    timestamps: bool = False,
    keys: bool = False,
    quiet: bool = False,
) -> list[dict]:
    """Every record value in `topic`, oldest first per partition, as plain dicts.

    Raises TopicNotFound if the topic doesn't exist. Tombstones are skipped, unless `keys=True`.
    `isolation="read_uncommitted"` also shows rows of transactions Flink hasn't committed
    yet (useful to tell "slow" from "not committing"). `timestamps=True` adds each record's
    Kafka timestamp under `KAFKA_TIMESTAMP`, as a UTC datetime (None if the record has none).
    `keys=True` is for an upsert table (D-076): each record also carries its key under
    `KAFKA_KEY`, decoded with the topic's registered key schema by `decode_key` (None for a
    record without a key), and a tombstone comes back as a record holding only its key,
    `TOMBSTONE` True and, with `timestamps`, its Kafka timestamp. `latest_per_key` turns that
    into the table's rows. `quiet=True` silences librdkafka's own log lines (a refused key logs one
    every few seconds until the metadata request gives up), for a caller that reports the
    exception in its own words; errors still raise.
    """
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, KafkaException, TopicPartition
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    consumer = Consumer(
        {
            "bootstrap.servers": _need(card, "AIOPS_KAFKA_BOOTSTRAP").split("://", 1)[-1],
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": _need(card, "AIOPS_KAFKA_API_KEY"),
            "sasl.password": _need(card, "AIOPS_KAFKA_API_SECRET"),
            **tls_conf(),
            "group.id": f"aiops-reader-{uuid.uuid4().hex[:12]}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": isolation,
            **({"log_level": 0} if quiet else {}),
        }
    )
    # The writer's schema by the id in each payload, key or value.
    deserialize = AvroDeserializer(schema_registry(card))
    ctx = SerializationContext(topic, MessageField.VALUE)
    try:
        meta = consumer.list_topics(topic, timeout=30).topics.get(topic)
        if meta is None or meta.error is not None or not meta.partitions:
            raise TopicNotFound(topic)
        partitions = sorted(meta.partitions)
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
        remaining = set(partitions)
        rows: list[dict] = []
        deadline = time.monotonic() + max_seconds
        last_activity = time.monotonic()
        while remaining and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                if time.monotonic() - last_activity > idle_seconds:
                    break
                continue
            last_activity = time.monotonic()
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    remaining.discard(msg.partition())
                    continue
                raise KafkaException(msg.error())
            if msg.value() is None:
                if not keys:
                    continue
                value = {TOMBSTONE: True}  # a delete of its key (D-076): only the key says which
            else:
                value = deserialize(msg.value(), ctx)
            if value is not None:
                if keys:
                    value[KAFKA_KEY] = decode_key(msg.key(), topic, deserialize)
                if timestamps:
                    _, ts_ms = msg.timestamp()
                    value[KAFKA_TIMESTAMP] = (
                        datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc) if ts_ms and ts_ms > 0 else None
                    )
                rows.append(value)
        return rows
    finally:
        consumer.close()


def latest_per_key(records: Iterable[dict]) -> list[dict]:
    """An upsert table's rows, from its records as `read_topic(..., keys=True)` returns them: what
    Flink reads from the table (D-076). The latest record for a key wins, and a key whose latest
    record is a tombstone is dropped, so a key written again after its tombstone is back, with
    the new value. Records come oldest first per partition, and Kafka keeps a key on one
    partition, so the latest read is the latest written.

    Each row is that record's value with its key's fields merged in, the value's own winning: the
    decision tables keep their key columns in the value too ('value.fields-include' = 'all'), and
    a table that didn't would still read whole. `KAFKA_KEY` and `TOMBSTONE` are gone; a
    `KAFKA_TIMESTAMP` is the latest record's. The rows come in the order their latest records were
    written. A record with no key can't be replaced or deleted, so it stays as it is, and a
    tombstone with no key deletes nothing."""
    latest: dict[Any, dict] = {}
    for n, record in enumerate(records):
        key = record.get(KAFKA_KEY)
        ident = ("no key", n) if key is None else tuple(key.items()) if isinstance(key, dict) else key
        latest.pop(ident, None)  # re-inserted at the end: the order of the latest writes
        latest[ident] = record
    rows = []
    for record in latest.values():
        if record.get(TOMBSTONE):
            continue
        key = record.get(KAFKA_KEY)
        value = {k: v for k, v in record.items() if k not in (KAFKA_KEY, TOMBSTONE)}
        rows.append({**key, **value} if isinstance(key, dict) else value)
    return rows


def epoch_seconds(value: Any) -> float | None:
    """A timestamp field as epoch seconds: a datetime from fastavro (naive values are
    Flink TIMESTAMPs, which are UTC wall-clock here), epoch milliseconds, or ISO text."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.timestamp()
    if isinstance(value, (int, float)):
        return float(value) / 1000.0
    if isinstance(value, str):
        text = value.strip().replace("Z", "+00:00")
        if " " in text and "T" not in text:
            text = text.replace(" ", "T", 1)
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    raise TypeError(f"not a timestamp: {value!r}")


def iso(epoch: float | None) -> str | None:
    """Epoch seconds as ISO-8601 UTC with a Z, millisecond precision."""
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def jsonable(record: dict) -> dict:
    """A record with datetimes as ISO text, so it can be dumped to JSONL and read back."""
    out = {}
    for k, v in record.items():
        if isinstance(v, datetime):
            out[k] = iso(epoch_seconds(v))
        elif isinstance(v, (bytes, bytearray)):
            out[k] = v.hex()
        else:
            out[k] = v
    return out
