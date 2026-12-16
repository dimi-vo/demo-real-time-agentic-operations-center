"""Kafka → DashboardState consumer threads, one per topic.

The demo view (``dashboard --demo``, D-090) reads fourteen topics with the keys on the attendee's
credential card:
``service_deployments`` and ``progress`` (keyed upserts, from earliest), ``service_health``,
``service_error_rate`` (lab 2.2, D-067), ``web_gateway_decisions``, ``payments_decisions``
(lab 4.3, D-091) and ``answer_key`` (from ~10 min ago by timestamp), ``service_metrics`` (from ~11 min ago by timestamp:
the chart's 10 minutes plus the margin the state keeps, D-061), checkout's three ticket
topics, ``support_tickets``, ``ticket_verdicts`` (lab 5.1, both classifier lanes,
D-089) and ``checkout_decisions`` (lab 5.3, D-073), from ~10 min ago by timestamp (D-068), and
the three topics of the code security incidents, ``cve_scans``, ``critical_cves`` (lab 6.1) and
``code_security_decisions`` (lab 6.4), from ~10 min ago by timestamp (D-070). ``answer_key`` is the
one answer key for every use case (D-076; it replaced ``service_incidents``,
``ticket_answer_key`` and ``cve_answer_key``), so one thread and one applier take the ground
truth of all three, and the state sends each record on by its ``service_name``. Each use
case's agent writes its own decisions table (D-073, D-091): ``web_gateway_decisions`` the release
agent's, ``payments_decisions`` the health agent's, ``checkout_decisions`` the ticket responder's,
``code_security_decisions`` the security agent's. The two section 4 tables have one shape, so
their two threads share an applier, which goes by each record's ``service_name`` as it did when
the two agents shared one table. Neither table has that column, since each holds one service
(D-098), and neither has ``service_error_rate`` (D-099), so each of those three threads adds its
topic's service to each record and tombstone key. The other two decision tables each go to their
own applier.
``progress`` is the running score the platform's INSERT keeps per use case (D-076), read whole:
the latest record per key is the score, and the score table counts everything in the topics,
not the last 10 minutes.

The hackathon view, the dashboard's default (D-090), reads ten of them: the five inputs, the four
decision tables and ``progress``. It doesn't start the threads of the four intermediate topics
above (``service_health``, ``service_error_rate``, ``ticket_verdicts`` and ``critical_cves``, all
in ``topics.INTERMEDIATE_TOPICS``), even if they exist: the teams build their own pipelines.

Each topic gets one thread with a dedicated consumer group id (so partitions
aren't shared across threads and nothing is ever committed; we always tail). The
consumers read uncommitted records: Flink's transactional sinks commit about once a
minute, and the dashboard shouldn't wait for that (D-063).
Avro deserialization is per-topic, driven off the Schema Registry's latest
version for each subject. ``service_deployments`` also decodes its key and merges
``service_name`` into the record, because Flink keeps the primary key out of the
value (D-027, D-048). The four decision tables are upsert tables (D-076), keyed by their
leading columns: their values hold every column, but ``uv run reset`` deletes a decision with
a tombstone, a record with a key and no value. So their threads decode keys too, and hand a
tombstone's key to the state's delete applier for that table, which forgets the decision; the
replay's record for the same key then counts like a first one. ``progress`` is an upsert table
keyed by ``service_name`` too, so its thread does the same: a tombstone zeroes that use case's
row. Every other topic still skips a record with no value. Timestamps arrive as
``datetime``s; DashboardState converts them. A missing topic is NOT fatal — it stays
silent until Flink registers it; the connection banner on the page surfaces the
reason so an empty dashboard never leaves the attendee guessing.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.common.tls import tls_conf
from scripts.common.topic_reader import decode_key
from scripts.common.topics import HACKATHON_READY_TOPIC, INTERMEDIATE_TOPICS
from scripts.dashboard.setup_check import SetupCheckState
from scripts.dashboard.state import HISTORY_SECONDS, RETAIN_MARGIN_SECONDS, DashboardState

logger = logging.getLogger("dashboard.consumer")

DEPLOYMENTS_TOPIC = "service_deployments"
HEALTH_TOPIC = "service_health"
ERROR_RATE_TOPIC = "service_error_rate"
# The section 4 agents' decisions, one table per use case (D-091): the release agent's and the
# health agent's. One shape, so both threads use apply_decision and delete_decision.
WEB_GATEWAY_DECISIONS_TOPIC = "web_gateway_decisions"
PAYMENTS_DECISIONS_TOPIC = "payments_decisions"
# The topics with no service_name, each holding one service: the two section 4 decisions tables
# (D-098) and lab 2.2's service_error_rate (D-099). The thread adds its topic's service to every
# record and tombstone key, so the appliers find the service as they always did.
TOPIC_SERVICES = {
    WEB_GATEWAY_DECISIONS_TOPIC: "web-gateway",
    PAYMENTS_DECISIONS_TOPIC: "payments",
    ERROR_RATE_TOPIC: "web-gateway",
}
ANSWER_KEY_TOPIC = "answer_key"  # the ground truth of every use case (D-076)
METRICS_TOPIC = "service_metrics"
TICKETS_TOPIC = "support_tickets"
# Every verdict of both classifier lanes (D-089). Lab 5.2's router splits it into ticket_triage and
# ticket_backlog, which the dashboard doesn't read: they hold the same verdicts, by severity.
VERDICTS_TOPIC = "ticket_verdicts"
CHECKOUT_DECISIONS_TOPIC = "checkout_decisions"
CVE_SCANS_TOPIC = "cve_scans"
CRITICAL_CVES_TOPIC = "critical_cves"
CODE_SECURITY_DECISIONS_TOPIC = "code_security_decisions"
PROGRESS_TOPIC = "progress"  # the running score, one row per use case (D-076)

STARTUP_BACKREAD_SECONDS = HISTORY_SECONDS  # read ~10 minutes of history on connect
METRICS_BACKREAD_SECONDS = HISTORY_SECONDS + RETAIN_MARGIN_SECONDS  # ~11 minutes
POLL_TIMEOUT_SEC = 0.5

IGNORED_ERROR_CODES = frozenset(
    {
        KafkaError.UNKNOWN_TOPIC_OR_PART,
        KafkaError._UNKNOWN_TOPIC,
        KafkaError._UNKNOWN_PARTITION,
        KafkaError._PARTITION_EOF,
    }
)


def _need(card: dict[str, str], key: str) -> str:
    v = card.get(key)
    if not v:
        raise SystemExit(f"Credential card is missing {key}. Re-run `uv run deploy`.")
    return v


def _bootstrap(raw: str) -> str:
    return raw.split("://", 1)[-1] if "://" in raw else raw


def _schema_registry(card: dict[str, str]) -> SchemaRegistryClient:
    return SchemaRegistryClient(
        {
            "url": _need(card, "AIOPS_SCHEMA_REGISTRY_URL"),
            "basic.auth.user.info": (f"{_need(card, 'AIOPS_SR_API_KEY')}:{_need(card, 'AIOPS_SR_API_SECRET')}"),
            **tls_conf(),
        }
    )


def _build_consumer(card: dict[str, str], topic: str) -> Consumer:
    """One consumer per topic; fresh group every launch, no offset commits."""
    return Consumer(
        {
            "bootstrap.servers": _bootstrap(_need(card, "AIOPS_KAFKA_BOOTSTRAP")),
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": _need(card, "AIOPS_KAFKA_API_KEY"),
            "sasl.password": _need(card, "AIOPS_KAFKA_API_SECRET"),
            **tls_conf(),
            "group.id": f"dashboard-{topic}-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "latest",  # overridden by explicit assignment below
            # Flink commits its sink transactions about once a minute; read_committed held
            # service_health and the decisions back that long. The appliers keep one
            # record per natural key, so a row an aborted transaction wrote and the replay
            # rewrote counts once (D-063).
            "isolation.level": "read_uncommitted",
            "log_level": 0,  # silence librdkafka's own noise; we route via callbacks
        }
    )


def _assign_from_timestamp(consumer: Consumer, topic: str, since_seconds: float) -> bool:
    """Assign every partition from the offset nearest `since_seconds` ago.

    Returns False if the topic doesn't exist yet — the thread will keep sleeping
    and retrying. Returns True once partitions are assigned.
    """
    md = consumer.list_topics(topic=topic, timeout=10)
    tmd = md.topics.get(topic)
    if tmd is None or tmd.error is not None:
        return False
    ts_ms = int((time.time() - since_seconds) * 1000)
    parts = [TopicPartition(topic, p, ts_ms) for p in tmd.partitions]
    resolved = consumer.offsets_for_times(parts, timeout=10)
    # If a partition has no messages at/after that time, fall back to beginning.
    for i, tp in enumerate(resolved):
        if tp.offset < 0:
            tp.offset = OFFSET_BEGINNING
            resolved[i] = tp
    consumer.assign(resolved)
    return True


def _assign_from_earliest(consumer: Consumer, topic: str) -> bool:
    md = consumer.list_topics(topic=topic, timeout=10)
    tmd = md.topics.get(topic)
    if tmd is None or tmd.error is not None:
        return False
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in tmd.partitions])
    return True


def make_deserializer(sr: SchemaRegistryClient) -> AvroDeserializer:
    # schema_str=None + use.latest.version=True resolves the registered schema per
    # subject, same pattern as datagen/kafka_io.py on the produce side.
    return AvroDeserializer(sr, schema_str=None, conf={"use.latest.version": True})


def decode_record(
    value: bytes,
    key: bytes | None,
    topic: str,
    value_deserializer: AvroDeserializer,
    key_deserializer: AvroDeserializer | None = None,
) -> dict | None:
    """One Kafka message as the dict DashboardState.apply_* expects. None for a message with no
    value: a tombstone is a delete, which only ``decode_key`` can say anything about.

    With a `key_deserializer`, the key's fields are merged in: Flink keeps a table's
    primary key out of the value, so a `service_deployments` value has no `service_name`
    (D-027, D-048). Fields already in the value win, so the decision tables, whose values keep
    their key columns too ('value.fields-include' = 'all', D-076), read the same either way."""
    record = value_deserializer(value, SerializationContext(topic, MessageField.VALUE))
    if record is None or key_deserializer is None:
        return record
    key_record = decode_key(key, topic, key_deserializer)
    return {**key_record, **record} if key_record else record


def _tail(
    state: DashboardState | SetupCheckState,
    card: dict[str, str],
    topic: str,
    apply: callable,
    stop: threading.Event,
    assign: callable,
    deserializer: AvroDeserializer,
    key_deserializer: AvroDeserializer | None = None,
    use_kafka_ts: bool = False,
    delete: callable | None = None,
) -> None:
    """One consumer thread: wait for topic, assign, poll, deserialize, apply, repeat. With
    `delete` (an upsert table's, D-076, which needs `key_deserializer` too), a tombstone's
    decoded key goes to it; without, a record with no value is skipped."""
    consumer = _build_consumer(card, topic)
    assigned = False
    try:
        while not stop.is_set():
            if not assigned:
                try:
                    assigned = assign(consumer)
                except KafkaException as exc:
                    state.record_error(topic, "ASSIGN_FAILED", str(exc))
                if not assigned:
                    stop.wait(2.0)  # wakes at once on a stop
                    continue
                logger.info("Tailing %s", topic)
                state.clear_error(topic)
            msg = consumer.poll(POLL_TIMEOUT_SEC)
            if stop.is_set():
                break  # shutting down: leave the record
            if msg is None:
                continue
            if msg.error():
                err = msg.error()
                if err.code() in IGNORED_ERROR_CODES:
                    continue
                logger.warning("[%s] %s: %s", topic, err.name(), err)
                state.record_error(topic, err.name(), err.str() or str(err))
                continue
            value = msg.value()
            if value is None and delete is None:
                continue  # a tombstone on a topic nothing is deleted from: nothing to undo
            try:
                # One bad record must not kill the tail: catch anything the
                # deserializer raises and surface it in /healthz, continue polling.
                if value is None:  # a tombstone: only its key says which row it deletes
                    record = decode_key(msg.key(), topic, key_deserializer)
                else:
                    record = decode_record(value, msg.key(), topic, deserializer, key_deserializer)
            except Exception as exc:
                logger.warning("[%s] deserialize failed: %s", topic, exc)
                state.record_error(topic, "DESERIALIZE_FAILED", str(exc))
                continue
            if record is None:
                continue
            if topic in TOPIC_SERVICES:
                record = {**record, "service_name": TOPIC_SERVICES[topic]}
            if value is None:
                # An upsert table deleted this key (D-076). On a decision table it is `uv run
                # reset`'s: forget the decision, so the replay's record for the same key counts
                # like a first one. On progress, Flink deleted a use case's row: zero its score.
                delete(record)
            elif use_kafka_ts:
                _, ts_ms = msg.timestamp()
                apply(record, kafka_ts=(ts_ms / 1000.0 if ts_ms else None))
            else:
                apply(record)
            state.clear_error(topic)
    finally:
        with _suppress():
            consumer.close()


def start_threads(state: DashboardState, card: dict[str, str], stop: threading.Event) -> list[threading.Thread]:
    """Start a daemon consumer thread per topic of the state's view and return them, each attached
    from its usual starting point: fourteen in the demo view, ten in the hackathon view, which
    skips ``INTERMEDIATE_TOPICS`` (D-090)."""
    sr = _schema_registry(card)

    # (topic, apply, assign, decode the key?, use the Kafka timestamp?, delete applier). Six
    # topics decode their Avro keys: service_deployments, because its value lacks service_name,
    # and the four decision tables and progress, because they are upsert tables (D-076): a
    # tombstone has only its key to say which decision `uv run reset` deleted, or which use
    # case's score Flink deleted, and their delete appliers take it. progress is read from the
    # earliest offset, as service_deployments is: its latest record per key is the score.
    # The keys of answer_key and the other ticket and finding topics are raw strings or none, not
    # Avro, and nothing deletes their records. A decision's Kafka timestamp is when the agent
    # answered; a support_tickets record's is when its classifier's run starts, in either lane, and
    # a ticket_verdicts record's when it ends (D-068, D-089), as a checkout_decisions record's is when
    # the responder's run ends (D-073: without it the responder's answer falls back to the ticket's
    # creation, and its bar and the time to remediate break); a critical_cves record's is when the
    # security agent's run starts, and a code_security_decisions record's when it ends (D-070).
    topics = [
        (
            DEPLOYMENTS_TOPIC,
            state.apply_deployment,
            lambda c: _assign_from_earliest(c, DEPLOYMENTS_TOPIC),
            True,
            False,
            None,
        ),
        (
            HEALTH_TOPIC,
            state.apply_health,
            lambda c: _assign_from_timestamp(c, HEALTH_TOPIC, STARTUP_BACKREAD_SECONDS),
            False,
            False,
            None,
        ),
        (
            ERROR_RATE_TOPIC,
            state.apply_error_rate,
            lambda c: _assign_from_timestamp(c, ERROR_RATE_TOPIC, STARTUP_BACKREAD_SECONDS),
            False,
            False,
            None,
        ),
        (
            WEB_GATEWAY_DECISIONS_TOPIC,
            state.apply_decision,
            lambda c: _assign_from_timestamp(c, WEB_GATEWAY_DECISIONS_TOPIC, STARTUP_BACKREAD_SECONDS),
            True,
            True,
            state.delete_decision,
        ),
        (
            PAYMENTS_DECISIONS_TOPIC,
            state.apply_decision,
            lambda c: _assign_from_timestamp(c, PAYMENTS_DECISIONS_TOPIC, STARTUP_BACKREAD_SECONDS),
            True,
            True,
            state.delete_decision,
        ),
        (
            ANSWER_KEY_TOPIC,
            state.apply_answer_key,
            lambda c: _assign_from_timestamp(c, ANSWER_KEY_TOPIC, STARTUP_BACKREAD_SECONDS),
            False,
            False,
            None,
        ),
        (
            METRICS_TOPIC,
            state.apply_metric,
            lambda c: _assign_from_timestamp(c, METRICS_TOPIC, METRICS_BACKREAD_SECONDS),
            False,
            False,
            None,
        ),
        (
            TICKETS_TOPIC,
            state.apply_ticket,
            lambda c: _assign_from_timestamp(c, TICKETS_TOPIC, STARTUP_BACKREAD_SECONDS),
            False,
            True,
            None,
        ),
        (
            VERDICTS_TOPIC,
            state.apply_verdict,
            lambda c: _assign_from_timestamp(c, VERDICTS_TOPIC, STARTUP_BACKREAD_SECONDS),
            False,
            True,
            None,
        ),
        (
            CHECKOUT_DECISIONS_TOPIC,
            state.apply_ticket_decision,
            lambda c: _assign_from_timestamp(c, CHECKOUT_DECISIONS_TOPIC, STARTUP_BACKREAD_SECONDS),
            True,
            True,
            state.delete_ticket_decision,
        ),
        (
            CVE_SCANS_TOPIC,
            state.apply_finding,
            lambda c: _assign_from_timestamp(c, CVE_SCANS_TOPIC, STARTUP_BACKREAD_SECONDS),
            False,
            False,
            None,
        ),
        (
            CRITICAL_CVES_TOPIC,
            state.apply_critical_cve,
            lambda c: _assign_from_timestamp(c, CRITICAL_CVES_TOPIC, STARTUP_BACKREAD_SECONDS),
            False,
            True,
            None,
        ),
        (
            CODE_SECURITY_DECISIONS_TOPIC,
            state.apply_patch_decision,
            lambda c: _assign_from_timestamp(c, CODE_SECURITY_DECISIONS_TOPIC, STARTUP_BACKREAD_SECONDS),
            True,
            True,
            state.delete_patch_decision,
        ),
        (
            PROGRESS_TOPIC,
            state.apply_progress,
            lambda c: _assign_from_earliest(c, PROGRESS_TOPIC),
            True,
            False,
            state.delete_progress,
        ),
    ]
    if not state.demo:
        topics = [t for t in topics if t[0] not in INTERMEDIATE_TOPICS]
    threads = []
    for topic, apply, assign, uses_key, uses_ts, delete in topics:
        deser = make_deserializer(sr)
        t = threading.Thread(
            target=_tail,
            kwargs=dict(
                state=state,
                card=card,
                topic=topic,
                apply=apply,
                stop=stop,
                assign=assign,
                deserializer=deser,
                key_deserializer=deser if uses_key else None,
                use_kafka_ts=uses_ts,
                delete=delete,
            ),
            name=f"dashboard-{topic}",
            daemon=True,
        )
        t.start()
        threads.append(t)
    return threads


def start_setup_check_thread(state: SetupCheckState, card: dict[str, str], stop: threading.Event) -> threading.Thread:
    """`dashboard --validate-setup`'s one daemon thread: ``hackathon_ready`` from the earliest
    offset, since its one record was written at apply time, into a SetupCheckState. A topic that
    doesn't exist yet is an error here, unlike on the dashboard: it is what the participant came to
    check, so the page says so instead of waiting silently, and keeps retrying. A refused key or
    an unreachable cluster gets the hint `uv run validate-setup` gives, next to Kafka's error."""

    def assign(c: Consumer) -> bool:
        try:
            if _assign_from_earliest(c, HACKATHON_READY_TOPIC):
                return True
        except KafkaException as exc:
            state.record_error(
                HACKATHON_READY_TOPIC,
                "ASSIGN_FAILED",
                f"Kafka refused the read or didn't answer ({exc}). "
                "Check AIOPS_KAFKA_BOOTSTRAP and the Kafka key on your credential card.",
            )
            return False
        state.record_error(
            HACKATHON_READY_TOPIC,
            "UNKNOWN_TOPIC",
            f"{HACKATHON_READY_TOPIC} doesn't exist in this cluster yet: "
            "ask your platform team to run `uv run create-statements`",
        )
        return False

    t = threading.Thread(
        target=_tail,
        kwargs=dict(
            state=state,
            card=card,
            topic=HACKATHON_READY_TOPIC,
            apply=state.apply_record,
            stop=stop,
            assign=assign,
            deserializer=make_deserializer(_schema_registry(card)),
        ),
        name=f"dashboard-{HACKATHON_READY_TOPIC}",
        daemon=True,
    )
    t.start()
    return t


class _suppress:
    """Tiny context manager — swallow anything from close() during shutdown."""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return True
