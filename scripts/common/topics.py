"""Empty Kafka topics without dropping them: the shared half of `reset` and `reset-all`.

Every workshop topic has delete cleanup (the DDL in `sql/` sets it), so Kafka's
delete-records call can move each partition's start offset up to its end. The topic,
its schema subject and the table on top of it stay in place; only the records go.

`reset` deletes the decisions in the three decision tables another way: it writes a tombstone
for every key (D-076). They are upsert tables, and Flink reads a tombstone as a DELETE of its
key, so every statement downstream retracts that decision. Delete-records takes the records
out of the log, but a statement that has already read them never hears of it and keeps
counting them. `reset --use-case` tombstones one service's keys only where two use cases share a
decision table (D-079), deciding by the key decoded with the topic's registered schema.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Collection

from scripts.common.topic_reader import decode_key, schema_registry

# The five topics the generator writes to (checkout's tickets since D-068, the scanner's
# findings since D-070, and answer_key, the one answer key for every use case since D-076, which
# replaced service_incidents, ticket_answer_key and cve_answer_key), and the ten the labs'
# INSERTs write to (lab 2.2's error-rate rule, D-067; the ARIMA detection; the section 4 agents'
# decisions; the two ticket classifiers' verdicts, lab 5.1's two lanes, and the two queues lab
# 5.2's router fills from them, D-089, and lab 5.3's ticket decisions, D-073; lab 6.1's
# findings, each kept once, D-088, and its critical findings, and lab 6.4's patch decisions,
# D-070). The platform team's Terraform creates the sources, the decision topics and
# PROGRESS_TOPIC below in every environment (D-050), and the intermediate topics only in demo/
# (D-090).
SOURCE_TOPICS = (
    "service_metrics",
    "service_deployments",
    "support_tickets",
    "cve_scans",
    "answer_key",
)
OUTPUT_TOPICS = (
    "service_error_rate",
    "service_health",
    "remediation_decisions",
    "ticket_verdicts",
    "ticket_triage",
    "ticket_backlog",
    "ticket_decisions",
    "cve_findings",
    "critical_cves",
    "patch_decisions",
)
# The three output topics behind upsert tables, keyed by their leading columns (D-076): the
# section 4 agents' decisions, lab 5.3's and lab 6.4's. `reset` tombstones them and empties only
# the other seven; `reset-all` empties all ten, since it deletes every statement downstream too.
DECISION_TOPICS = ("remediation_decisions", "ticket_decisions", "patch_decisions")
# The seven output topics between the inputs and the decision tables, in OUTPUT_TOPICS' order:
# web-gateway's, payments', checkout's three and code-security's two. Only demo/ creates their
# tables (D-090): a hackathon team designs its own, so the readiness check doesn't expect them,
# and the plain `reset` and `reset-all` skip one that is missing.
INTERMEDIATE_TOPICS = (
    "service_error_rate",
    "service_health",
    "ticket_verdicts",
    "ticket_triage",
    "ticket_backlog",
    "cve_findings",
    "critical_cves",
)
# The platform's running score (D-076): one row per use case, written by an INSERT the platform
# team's Terraform starts and keeps running. It is in none of the lists above, so `reset` never
# matches that INSERT (its matcher is `INSERT INTO <an output topic>`), tombstones the topic or
# empties it: the INSERT takes reset's tombstoned decisions back out by itself. `reset-all`
# deletes the INSERT with every running statement and empties this topic too, and the
# readiness check expects the table.
PROGRESS_TOPIC = "progress"
# The setup check: one record the platform team's Terraform writes once, at apply time
# (sql/insert_hackathon_ready.sql), which `uv run validate-setup` and `uv run ops-wall
# --validate-setup` read back. It is in none of the lists above on purpose: no reset empties it,
# since nothing would write the record again, and the readiness check doesn't expect it.
HACKATHON_READY_TOPIC = "hackathon_ready"
# The status the record carries when the setup check passes.
READY_STATUS = "OK"

# How long `tombstone_topics` reads one topic before it gives up on reaching the end. A decision
# topic holds at most a day of decisions (24 h retention), a few seconds' read.
TOMBSTONE_READ_SECONDS = 120.0
# How long it waits for the tombstones of one topic to be delivered.
TOMBSTONE_FLUSH_SECONDS = 30.0


def _kafka_config(card: dict) -> dict:
    """The card's Kafka cluster and API key: what the admin client, the consumer and the producer
    all start from."""
    return {
        "bootstrap.servers": card["AIOPS_KAFKA_BOOTSTRAP"].split("://", 1)[-1],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": card["AIOPS_KAFKA_API_KEY"],
        "sasl.password": card["AIOPS_KAFKA_API_SECRET"],
    }


def kafka_admin(card: dict):
    from confluent_kafka.admin import AdminClient

    return AdminClient(_kafka_config(card))


def kafka_consumer(card: dict):
    """A consumer for reading a topic to its end once: a fresh group and no commits, since
    `tombstone_topics` assigns its partitions itself. Uncommitted records too: a statement
    `reset` has just deleted can leave a transaction open, and a read-committed consumer would
    stop at the last stable offset until that transaction times out (D-076)."""
    from confluent_kafka import Consumer

    return Consumer(
        {
            **_kafka_config(card),
            "group.id": f"aiops-reset-{uuid.uuid4().hex[:12]}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_uncommitted",
        }
    )


def kafka_producer(card: dict):
    from confluent_kafka import Producer

    return Producer(_kafka_config(card))


def key_deserializer(card: dict):
    """An Avro deserializer that reads each key with the writer's schema, by the id in its bytes,
    as `read_topic` does: what `tombstone_topics` decodes remediation_decisions' keys with to tell
    web-gateway's decisions from payments' (D-079)."""
    from confluent_kafka.schema_registry.avro import AvroDeserializer

    return AvroDeserializer(schema_registry(card))


def topic_names(card: dict) -> set[str]:
    """Every topic name in the card's cluster: what `reset --prefix` matches against (D-090)."""
    return set(kafka_admin(card).list_topics(timeout=30).topics)


def empty_topics(
    card: dict, topics: tuple[str, ...] | list[str], heading: str, skip_missing: Collection[str] = ()
) -> list[str]:
    """Delete every record in each of `topics`, printing one line per topic.

    Returns the problems found (empty when all went well). A topic that is missing is a
    problem, not something to skip: the platform team's Terraform creates them all, so a
    missing one means the apply never finished. The exception is one in `skip_missing`, skipped
    without a word: the plain `reset` and `reset-all` pass INTERMEDIATE_TOPICS, which only demo/
    creates (D-090)."""
    from confluent_kafka import OFFSET_END, TopicPartition

    problems: list[str] = []
    print(f"\n{heading}")
    admin = kafka_admin(card)
    try:
        present = set(admin.list_topics(timeout=30).topics)
    except Exception as e:
        print(f"  Could not list topics: {e}")
        return [f"could not list topics ({e})"]
    for topic in topics:
        if topic not in present:
            if topic in skip_missing:
                continue
            print(f"  Topic {topic}: MISSING — ask your platform team to re-apply")
            problems.append(f"topic {topic} is missing")
            continue
        meta = admin.list_topics(topic=topic, timeout=30).topics[topic]
        parts = [TopicPartition(topic, p, OFFSET_END) for p in meta.partitions]
        errors = []
        for tp, fut in admin.delete_records(parts).items():
            try:
                fut.result()
            except Exception as e:
                errors.append((tp.partition, e))
        if errors:
            print(f"  Topic {topic}: {len(errors)} partition(s) failed")
            problems.append(f"could not clear {topic}")
        else:
            print(f"  Topic {topic}: cleared")
    return problems


def tombstone_topics(
    card: dict, topics: tuple[str, ...] | list[str], heading: str, service_name: str | None = None
) -> list[str]:
    """Write a tombstone for every live key in each of `topics`, printing one line per topic.

    For the upsert tables in DECISION_TOPICS (D-076). A key is live when its latest record has
    a value. A key whose latest record is already a tombstone is skipped, so a second reset in a
    row writes nothing.

    With `service_name`, only the keys whose `service_name` column is that one (`reset
    --use-case`, D-079): web-gateway's and payments' agents both write remediation_decisions, keyed
    (window_end, service_name). Every key read is decoded with the topic's registered schema before
    anything is written, so a key that won't decode stops that topic with nothing tombstoned; each
    tombstone still copies the raw key bytes.

    Returns the problems found (empty when all went well), as `empty_topics` does. A topic that
    is missing is a problem, and so is a read that stops short of the end, a key that won't decode
    or a tombstone that is not delivered."""
    problems: list[str] = []
    print(f"\n{heading}")
    admin = kafka_admin(card)
    try:
        present = set(admin.list_topics(timeout=30).topics)
    except Exception as e:
        print(f"  Could not list topics: {e}")
        return [f"could not list topics ({e})"]
    deserialize = key_deserializer(card) if service_name else None
    consumer = kafka_consumer(card)
    producer = kafka_producer(card)
    try:
        for topic in topics:
            if topic not in present:
                print(f"  Topic {topic}: MISSING — ask your platform team to re-apply")
                problems.append(f"topic {topic} is missing")
                continue
            try:
                partitions = sorted(admin.list_topics(topic=topic, timeout=30).topics[topic].partitions)
                problem = _tombstone_topic(consumer, producer, topic, partitions, service_name, deserialize)
            except Exception as e:
                print(f"  Topic {topic}: failed ({e})")
                problem = f"could not tombstone {topic} ({e})"
            if problem:
                problems.append(problem)
    finally:
        consumer.close()
        producer.flush(TOMBSTONE_FLUSH_SECONDS)  # anything a failed topic left queued still goes out
    return problems


def _tombstone_topic(
    consumer, producer, topic: str, partitions: list[int], service_name: str | None = None, deserialize=None
) -> str | None:
    """Tombstone one topic's live keys, or with `service_name` that service's only, and print its
    line; returns the problem, if any.

    A read that doesn't reach the end tombstones nothing: a key the read missed could be live,
    and `reset` run again starts over, skipping what is already deleted. Each tombstone copies
    the raw key bytes, so nothing is serialized again, and goes to the partition its key's
    records are in, whichever partitioner wrote them. A key is decoded only to choose."""
    latest, complete = _latest_records(consumer, topic, partitions)
    if not complete:
        print(f"  Topic {topic}: not read to its end within {TOMBSTONE_READ_SECONDS:.0f} s, so nothing was tombstoned")
        return f"could not read {topic} to its end"
    others = 0
    if service_name is not None:
        # The deleted keys are decoded too, so "already were" counts this service's alone.
        theirs = {
            partition_key: has_value
            for partition_key, has_value in latest.items()
            if (decode_key(partition_key[1], topic, deserialize) or {}).get("service_name") == service_name
        }
        others = len(latest) - len(theirs)
        latest = theirs
    # Counted from this topic's delivery reports: flush's return value counts the whole queue,
    # another topic's stragglers included.
    delivered: list[bool] = []
    errors: list = []

    def report(err, _msg) -> None:
        delivered.append(err is None)
        if err is not None:
            errors.append(err)

    live = [partition_key for partition_key, has_value in latest.items() if has_value]
    for partition, key in live:
        producer.produce(topic, key=key, value=None, partition=partition, on_delivery=report)
        producer.poll(0)
    producer.flush(TOMBSTONE_FLUSH_SECONDS)
    failed = len(live) - sum(delivered)
    if failed:
        why = f" ({errors[0]})" if errors else f" (still queued after {TOMBSTONE_FLUSH_SECONDS:.0f} s)"
        print(f"  Topic {topic}: {failed} of {len(live)} tombstone(s) not delivered{why}")
        return f"could not tombstone every key of {topic}"
    already = len(latest) - len(live)
    whose = f" of {service_name}" if service_name is not None else ""
    print(
        f"  Topic {topic}: {len(live)} key(s){whose} tombstoned"
        + (f", {already} already were" if already else "")
        + (f", {others} of other services left alone" if others else "")
    )
    return None


def _latest_records(consumer, topic: str, partitions: list[int]) -> tuple[dict[tuple[int, bytes], bool], bool]:
    """Whether the latest record of each (partition, raw key) in `topic` has a value, read from
    the beginning up to the end offsets the partitions have when the read starts; and whether
    every partition got there within TOMBSTONE_READ_SECONDS.

    The consumer reads uncommitted records (`kafka_consumer`), so the end offsets are the high
    watermarks, not the last stable offsets. A record past them was written after the read started,
    and nothing should write once `reset` has deleted the statements."""
    from confluent_kafka import OFFSET_BEGINNING, KafkaError, KafkaException, TopicPartition

    ends: dict[int, int] = {}
    for p in partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30, cached=False)
        if high > low:
            ends[p] = high
    latest: dict[tuple[int, bytes], bool] = {}
    if not ends:
        return latest, True
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in ends])
    deadline = time.monotonic() + TOMBSTONE_READ_SECONDS
    while ends and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(msg.error())
            # The last offset can be a transaction marker, which is never delivered as a record.
            if msg.topic() == topic:
                ends.pop(msg.partition(), None)
            continue
        p = msg.partition()
        if msg.topic() != topic or p not in ends:  # a previous topic's prefetch, or a finished partition
            continue
        if msg.offset() >= ends[p]:
            ends.pop(p)
            continue
        # Flink writes the key of every row of an upsert table. A record without one predates the
        # upsert tables (D-076), and there is no key to delete.
        if msg.key() is not None:
            latest[(p, msg.key())] = msg.value() is not None
        if msg.offset() >= ends[p] - 1:
            ends.pop(p)
    return latest, not ends
