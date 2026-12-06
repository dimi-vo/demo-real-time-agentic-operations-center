"""Live ops-sim reads `web_gateway_decisions` and `payments_decisions`: the agents' answers, for
the engine (D-065).

`DecisionFeed` tails both topics with one consumer on one daemon thread with the card's Kafka
key: a fresh group every launch, no offset commits, uncommitted records (D-063), and every
partition of both assigned at its end once both topics are found, so decisions already in them
are never replayed. Each record is decoded through Schema Registry, with its own topic's schema,
into an `opsgen.engine.Decision` and queued; the driver drains the queue before every tick and
hands the decisions to `Simulation.tick`, where a correct answer resolves its incident.

The two tables hold the two lab 4.3 agents' decisions, one table per use case (D-091): the
release agent's on web-gateway and the health agent's on payments (D-072). Neither names its
agent or its service, and web_gateway_decisions has no trigger, its one trigger being
ERROR_RATE_HIGH (D-094, D-098): the topic says all three, so a decision gets them from the topic
it came from, and the engine takes the two alike. The ticket responder (lab 5.3) writes to its
own table, `checkout_decisions`, which ops-sim never reads: tickets are fire and forget for it,
since checkout never has an incident to resolve (D-073).

Each is an upsert table keyed by `window_end` (D-076, D-098), and its value keeps
every column (`'value.fields-include' = 'all'`), so a decision decodes from the value alone, as
before. `uv run reset` deletes decisions with tombstones, records with no value;
ops-sim skips them before decoding. A deleted decision changes nothing here: whatever it did
to the simulation, a rollback or an incident resolved, has already happened.

Trouble never stops the generator: a missing topic, an unreachable broker or a record that
won't decode is warned once per kind on stderr, and the feed keeps trying. Meanwhile
incidents expire at their cap, as they did before. `--dry-run` and `--simulate` never build
a feed.
"""

from __future__ import annotations

import queue
import sys
import threading
import uuid

from confluent_kafka import OFFSET_END, Consumer, KafkaError, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient, SchemaRegistryError
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from opsgen.engine import Decision
from scripts.common.tls import tls_conf
from scripts.common.topic_reader import epoch_seconds

# The section 4 agents' decisions, one table per use case (D-091): web-gateway's, then payments'.
DECISIONS_TOPICS = ("web_gateway_decisions", "payments_decisions")
# Each topic's service and agent, which neither table names, and web-gateway's one trigger,
# which its table doesn't write (D-094, D-098).
SERVICES = {"web_gateway_decisions": "web-gateway", "payments_decisions": "payments"}
AGENTS = {"web_gateway_decisions": "release_agent", "payments_decisions": "health_agent"}
FIXED_TRIGGERS = {"web_gateway_decisions": "ERROR_RATE_HIGH"}
# What the engine needs from the record; set on every decision. Not the action: it is null when
# the agent's call failed or its answer did not parse (D-097), a decision that resolves nothing.
_FIELDS = ("window_end",)
POLL_TIMEOUT_SECONDS = 0.5
RETRY_SECONDS = 3.0
# What a consumer reports while a topic or partition isn't there yet, or at its end: not
# trouble, as on the ops wall.
IGNORED_ERROR_CODES = frozenset({
    KafkaError.UNKNOWN_TOPIC_OR_PART,
    KafkaError._UNKNOWN_TOPIC,
    KafkaError._UNKNOWN_PARTITION,
    KafkaError._PARTITION_EOF,
})  # fmt: skip


def _need(card: dict[str, str], key: str) -> str:
    value = card.get(key)
    if not value:
        raise SystemExit(f"Credential card is missing {key}. Re-run `uv run deploy --track pre-provisioned`.")
    return value


def _build_consumer(card: dict[str, str]) -> Consumer:
    """The card's Kafka key, a fresh group every launch and no offset commits: ops-sim
    assigns its partitions itself and always tails. Uncommitted records: Flink commits its
    sink transactions about once a minute (D-063), so a committed reader would see every
    decision after its incident had already expired (D-065)."""
    return Consumer({
        "bootstrap.servers": _need(card, "AIOPS_KAFKA_BOOTSTRAP").split("://", 1)[-1],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": _need(card, "AIOPS_KAFKA_API_KEY"),
        "sasl.password": _need(card, "AIOPS_KAFKA_API_SECRET"),
        **tls_conf(),
        "group.id": f"ops-sim-decisions-{uuid.uuid4().hex[:8]}",
        "enable.auto.commit": False,
        "auto.offset.reset": "latest",  # the assignment sets the offset anyway
        "isolation.level": "read_uncommitted",
        "log_level": 0,  # librdkafka's own logging off: trouble is warned once, below
    })  # fmt: skip


def _schema_registry(card: dict[str, str]) -> SchemaRegistryClient:
    return SchemaRegistryClient({
        "url": _need(card, "AIOPS_SCHEMA_REGISTRY_URL"),
        "basic.auth.user.info": f"{_need(card, 'AIOPS_SR_API_KEY')}:{_need(card, 'AIOPS_SR_API_SECRET')}",
        **tls_conf(),
    })  # fmt: skip


def make_deserializer(sr: SchemaRegistryClient) -> AvroDeserializer:
    """Decodes against the registered schema, as the ops wall does."""
    return AvroDeserializer(sr, schema_str=None, conf={"use.latest.version": True})


def decode_decision(value: bytes, deserializer: AvroDeserializer, topic: str) -> Decision:
    """One message value of `topic`, one of `DECISIONS_TOPICS`, as a `Decision`, decoded with that
    topic's registered schema, its service, its agent and, for web-gateway, its trigger from the
    topic.
    `window_end` arrives as a naive datetime, UTC wall-clock (D-048). Raises if the record can't
    be decoded or lacks one of the fields the engine needs."""
    record = deserializer(value, SerializationContext(topic, MessageField.VALUE))
    fields = _FIELDS if topic in FIXED_TRIGGERS else (*_FIELDS, "trigger")
    missing = [f for f in fields if (record or {}).get(f) is None]
    if missing:
        raise ValueError(f"record lacks {', '.join(missing)}")
    return Decision(
        service_name=SERVICES[topic],
        window_end=epoch_seconds(record["window_end"]),
        agent_name=AGENTS[topic],
        trigger=FIXED_TRIGGERS.get(topic) or record["trigger"],
        action=record.get("action"),
    )


class DecisionFeed:
    """Tails `DECISIONS_TOPICS` with one consumer on one daemon thread and queues each decision
    for the driver, which `drain`s the queue before every tick."""

    def __init__(
        self, card: dict[str, str], *, consumer=None, deserializer=None, log=None, retry_seconds=RETRY_SECONDS
    ) -> None:
        # A missing card key exits here, on the main thread, before anything is produced.
        self._consumer = consumer if consumer is not None else _build_consumer(card)
        self._deserializer = deserializer if deserializer is not None else make_deserializer(_schema_registry(card))
        self._log = log if log is not None else sys.stderr
        self._retry_seconds = retry_seconds
        self._queue: queue.Queue = queue.Queue()
        self._warned: set[str] = set()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="ops-sim-decisions", daemon=True)
        self._thread.start()

    def drain(self) -> list[Decision]:
        """Every decision queued since the last call, in arrival order. Never blocks."""
        out = []
        while True:
            try:
                out.append(self._queue.get_nowait())
            except queue.Empty:
                return out

    def stop(self) -> None:
        """End the thread; it closes the consumer. Waits about one poll, so Ctrl-C stays
        quick: a thread stuck in a metadata lookup (an unreachable broker) is a daemon, and
        ends with the process. Nothing is lost, since ops-sim never commits offsets."""
        self._stop.set()
        self._thread.join(timeout=POLL_TIMEOUT_SECONDS + 1)

    def _run(self) -> None:
        assigned = False
        try:
            while not self._stop.is_set():
                if not assigned:
                    assigned = self._assign()
                    if not assigned:
                        self._stop.wait(self._retry_seconds)  # wakes at once on stop()
                    continue
                self._poll_once()
        finally:
            try:
                self._consumer.close()
            except Exception:
                pass

    def _assign(self) -> bool:
        """Assign every partition of both topics at its end, so decisions already in them are
        never replayed. False while a topic can't be found or assigned; the caller retries. The
        platform team's Terraform creates both tables together, so the feed waits for both."""
        partitions, missing = [], []
        try:
            for name in DECISIONS_TOPICS:
                topic = self._consumer.list_topics(topic=name, timeout=10).topics.get(name)
                if topic is None or topic.error is not None:
                    missing.append(name)
                    continue
                partitions += [TopicPartition(name, p, OFFSET_END) for p in topic.partitions]
            if missing:
                self._warn("missing", f"{' and '.join(missing)} not found. {self._retrying}")
                return False
            self._consumer.assign(partitions)
        except Exception as exc:  # KafkaException mostly: the broker can't be reached
            self._warn("assign", f"can't read {self._topics} ({exc}). {self._retrying}")
            return False
        return True

    def _poll_once(self) -> None:
        try:
            msg = self._consumer.poll(POLL_TIMEOUT_SECONDS)
        except Exception as exc:
            self._warn("poll", f"reading {self._topics} failed ({exc}). {self._retrying}")
            self._stop.wait(self._retry_seconds)
            return
        if msg is None:
            return
        if msg.error():
            err = msg.error()
            if err.code() not in IGNORED_ERROR_CODES:  # librdkafka keeps retrying; say so once
                self._warn(f"poll {err.name()}", f"reading {self._topics}: {err.name()} ({err}). Still trying")
            return
        if msg.value() is None:  # a tombstone from `uv run reset` (D-076): nothing to decide
            return
        topic = msg.topic()
        try:
            decision = decode_decision(msg.value(), self._deserializer, topic)
        except SchemaRegistryError as exc:
            self._warn("schema registry", f"skipped a {topic} record: Schema Registry failed ({exc})")
            return
        except Exception as exc:
            self._warn("bad record", f"skipped a {topic} record that doesn't decode ({exc})")
            return
        self._queue.put(decision)

    @property
    def _topics(self) -> str:
        return " and ".join(DECISIONS_TOPICS)

    @property
    def _retrying(self) -> str:
        return f"Retrying every {self._retry_seconds:g} s; meanwhile incidents expire at their cap"

    def _warn(self, kind: str, message: str) -> None:
        """Once per kind of trouble: the generator carries on, and so does the feed."""
        if kind in self._warned:
            return
        self._warned.add(kind)
        self._log.write(f"ops-sim: {message}.\n")
        self._log.flush()
