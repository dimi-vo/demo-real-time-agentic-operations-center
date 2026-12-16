"""Live data-gen reads `web_gateway_decisions` and `payments_decisions` and feeds the engine
(D-065, D-091).

The decoding goes through the real AvroSerializer/AvroDeserializer pair against the schema
Flink registers for each table (an in-memory Schema Registry), with real payments rows from the
Phase 4 live run. The feed runs its real thread against a fake consumer, so no broker.
"""

from __future__ import annotations

import io
import json
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from confluent_kafka import OFFSET_END, KafkaError, KafkaException
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from datagen import decisions
from datagen.decisions import DECISIONS_TOPICS, decode_decision, make_deserializer
from datagen.engine import Decision

ROOT = Path(__file__).resolve().parents[2]

WEB_GATEWAY, PAYMENTS = DECISIONS_TOPICS
# Each table's DDL, one per use case (D-091), with one shape.
DDL = {
    WEB_GATEWAY: ROOT / "sql" / "web-gateway" / "06_create_table_web_gateway_decisions.sql",
    PAYMENTS: ROOT / "sql" / "payments" / "04_create_table_payments_decisions.sql",
}
# The fixture's rows are payments' decisions.
FIXTURE = ROOT / "tests" / "fixtures" / "dashboard" / "payments_decisions.jsonl"


# Both decision tables as Confluent Cloud registers them from their DDL: TIMESTAMP(3) as
# local-timestamp-millis (D-027), NOT NULL columns bare, the rest nullable. The value keeps the
# key column too ('value.fields-include' = 'all', D-076). Neither names its agent (D-094) or its
# service (D-098), only payments' has a trigger (D-094), and the action is null for a failed call
# (D-097).
def _schema(*, trigger: bool) -> str:
    return json.dumps({
        "type": "record", "name": "record", "namespace": "org.apache.flink.avro.generated",
        "fields": [
            {"name": "window_end", "type": {"type": "long", "logicalType": "local-timestamp-millis"}},
            *([{"name": "trigger", "type": "string"}] if trigger else []),
            {"name": "action", "type": ["null", "string"], "default": None},
            {"name": "target", "type": ["null", "string"], "default": None},
            {"name": "reason", "type": ["null", "string"], "default": None},
            {"name": "agent_input", "type": ["null", "string"], "default": None},
            {"name": "raw_response", "type": ["null", "string"], "default": None},
        ],
    })  # fmt: skip


SCHEMAS = {WEB_GATEWAY: _schema(trigger=False), PAYMENTS: _schema(trigger=True)}


def _naive(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)


def _epoch(text: str) -> float:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()


def _live_rows() -> list[dict]:
    """The Phase 4 live run's decisions (the payments bad deploy), as the decoder hands them
    over: window_end a naive datetime."""
    rows = [json.loads(line) for line in FIXTURE.read_text().splitlines() if line.strip()]
    return [{**r, "window_end": _naive(r["window_end"])} for r in rows]


@pytest.fixture
def registry() -> SchemaRegistryClient:
    sr = SchemaRegistryClient.new_client({"url": "mock://"})
    for topic in DECISIONS_TOPICS:
        sr.register_schema(f"{topic}-value", Schema(SCHEMAS[topic], "AVRO"))
    return sr


def _value(sr, record: dict, topic: str = PAYMENTS) -> bytes:
    """Serialized as Flink writes it: against the topic's registered schema."""
    ser = AvroSerializer(sr, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True})
    return ser(record, SerializationContext(topic, MessageField.VALUE))


@pytest.mark.parametrize("topic", DECISIONS_TOPICS)
def test_the_schema_here_has_the_columns_of_the_table(topic):
    ddl = DDL[topic].read_text()
    assert f"CREATE TABLE IF NOT EXISTS `{topic}` (" in ddl
    columns = re.findall(r"^\s*`(\w+)`\s+[A-Z]", ddl, flags=re.MULTILINE)
    assert [f["name"] for f in json.loads(SCHEMAS[topic])["fields"]] == columns


def test_a_live_decision_decodes_with_window_end_in_epoch_seconds(registry):
    row = _live_rows()[0]
    decision = decode_decision(_value(registry, row), make_deserializer(registry), PAYMENTS)
    assert decision == Decision(
        service_name="payments",  # from the topic: the table doesn't name it (D-098)
        window_end=_epoch("2026-11-12T09:46:00Z"),  # a naive window_end is UTC (D-048)
        agent_name="health_agent",  # from the topic: the table doesn't name it (D-094)
        trigger="LATENCY_HIGH",
        action="ROLLBACK",
    )


@pytest.mark.parametrize("topic", DECISIONS_TOPICS)
def test_a_null_action_decodes_as_a_decision_that_resolves_nothing(registry, topic):
    """A failed call or an answer that did not parse writes a null action (D-097): still a decision,
    not a record that doesn't decode, so the feed queues it without a warning."""
    row = {**_live_rows()[0], "action": None}
    if topic == WEB_GATEWAY:
        del row["trigger"]
    decision = decode_decision(_value(registry, row, topic), make_deserializer(registry), topic)
    assert decision.action is None


# --- the feed ------------------------------------------------------------------------


class _Msg:
    def __init__(self, value=None, error=None, key=None, topic=PAYMENTS):
        self._value, self._error, self._key, self._topic = value, error, key, topic

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def key(self):
        return self._key

    def error(self):
        return self._error


class _FakeConsumer:
    """Just enough of `confluent_kafka.Consumer`. A topic in `missing_for` shows up after that
    many lookups of it, any other at once; `poll` hands out `messages` in order, then nothing."""

    def __init__(self, messages=(), missing_for=None):
        self.messages = list(messages)
        self.missing_for = dict(missing_for or {})
        self.lookups = 0
        self.looked_up: list[str] = []
        self.assigned = None
        self.closed = False
        self.commits = 0
        self.idle = threading.Event()  # set once a poll found nothing left to hand out

    def list_topics(self, topic=None, timeout=None):
        self.lookups += 1
        self.looked_up.append(topic)
        if self.looked_up.count(topic) <= self.missing_for.get(topic, 0):
            return SimpleNamespace(topics={})
        return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions={0: None})})

    def assign(self, partitions):
        self.assigned = partitions

    def poll(self, timeout):
        assert self.assigned is not None, "polled before assigning"
        if self.messages:
            return self.messages.pop(0)
        self.idle.set()
        time.sleep(0.005)
        return None

    def commit(self, *args, **kwargs):
        self.commits += 1

    def close(self):
        self.closed = True


def _feed(consumer, registry, log=None):
    return decisions.DecisionFeed(
        {}, consumer=consumer, deserializer=make_deserializer(registry), log=log or io.StringIO(), retry_seconds=0.01
    )


def _expected(rows):
    """The decisions the rows stand for, from the fixture's own text."""
    raw = [json.loads(line) for line in FIXTURE.read_text().splitlines() if line.strip()]
    by_text = {_naive(r["window_end"]): _epoch(r["window_end"]) for r in raw}
    return [
        Decision("payments", by_text[r["window_end"]], "health_agent", r["trigger"], r["action"]) for r in rows
    ]


def test_the_feed_queues_each_decision_and_drain_hands_them_over_once(registry):
    rows = _live_rows()
    consumer = _FakeConsumer([_Msg(_value(registry, r)) for r in rows])
    feed = _feed(consumer, registry)
    try:
        assert consumer.idle.wait(5)
        assert feed.drain() == _expected(rows)  # all of them, in the order they came
        assert feed.drain() == []
    finally:
        feed.stop()
    assert consumer.closed


def test_a_missing_topic_warns_once_and_the_feed_keeps_looking(registry):
    # Without its table there is no payments_decisions: data-gen says so once, then picks the
    # topics up when both are there, never one alone. Meanwhile incidents expire at their cap
    # (D-065).
    rows = _live_rows()[:1]
    consumer = _FakeConsumer([_Msg(_value(registry, r)) for r in rows], missing_for={PAYMENTS: 3})
    log = io.StringIO()
    feed = _feed(consumer, registry, log)
    try:
        assert consumer.idle.wait(5)
        assert feed.drain() == _expected(rows)
    finally:
        feed.stop()
    assert consumer.looked_up == [WEB_GATEWAY, PAYMENTS] * 4  # three misses, then both found
    assert [(tp.topic, tp.partition, tp.offset) for tp in consumer.assigned] == [
        (WEB_GATEWAY, 0, OFFSET_END), (PAYMENTS, 0, OFFSET_END),
    ]  # fmt: skip
    assert log.getvalue().count("payments_decisions not found") == 1, log.getvalue()
    assert "web_gateway_decisions" not in log.getvalue()


def test_both_topics_are_read_each_record_with_its_own_topics_schema(registry):
    # D-091: one consumer, two tables. A web-gateway decision comes in on its own topic and
    # decodes against that topic's subject, as a payments one does on its own. It has no trigger
    # column: its one trigger, ERROR_RATE_HIGH, its agent and, as for payments, its service come
    # from the topic (D-094, D-098).
    payments = _live_rows()[0]
    web_gateway = {k: v for k, v in payments.items() if k != "trigger"}
    web_gateway |= {"target": "4.1.2"}
    deserializer, contexts = make_deserializer(registry), []

    def recording(value, ctx):
        contexts.append(ctx.topic)
        return deserializer(value, ctx)

    messages = [_Msg(_value(registry, payments)), _Msg(_value(registry, web_gateway, WEB_GATEWAY), topic=WEB_GATEWAY)]
    consumer = _FakeConsumer(messages)
    feed = decisions.DecisionFeed({}, consumer=consumer, deserializer=recording, log=io.StringIO(), retry_seconds=0.01)
    try:
        assert consumer.idle.wait(5)
        assert [(d.service_name, d.agent_name, d.trigger) for d in feed.drain()] == [
            ("payments", "health_agent", "LATENCY_HIGH"), ("web-gateway", "release_agent", "ERROR_RATE_HIGH"),
        ]  # fmt: skip
    finally:
        feed.stop()
    assert contexts == [PAYMENTS, WEB_GATEWAY]


def test_a_record_that_does_not_decode_is_skipped_with_one_warning(registry):
    first, second = _live_rows()[:2]
    messages = [_Msg(_value(registry, first)), _Msg(b"not avro"), _Msg(b"\x00junk"), _Msg(_value(registry, second))]
    consumer = _FakeConsumer(messages)
    log = io.StringIO()
    feed = _feed(consumer, registry, log)
    try:
        assert consumer.idle.wait(5), "the feed stopped at the bad record"
        assert feed.drain() == _expected([first, second])
    finally:
        feed.stop()
    assert log.getvalue().count("skipped") == 1, log.getvalue()


def test_a_tombstone_is_skipped_before_decoding_and_without_a_warning(registry):
    # D-076: payments_decisions is an upsert table keyed by window_end (D-098), and
    # `uv run reset` deletes its decisions with tombstones: a key and no value. data-gen has
    # nothing to decide on one, so the feed skips it before the deserializer sees it, says
    # nothing, and reads on.
    first, second = _live_rows()[:2]
    deserializer, decoded = make_deserializer(registry), []

    def recording(value, ctx):
        decoded.append(value)
        return deserializer(value, ctx)

    tombstone = _Msg(None, key=b"\x00\x00\x00\x00\x02the raw key bytes")
    consumer = _FakeConsumer([_Msg(_value(registry, first)), tombstone, _Msg(_value(registry, second))])
    log = io.StringIO()
    feed = decisions.DecisionFeed({}, consumer=consumer, deserializer=recording, log=log, retry_seconds=0.01)
    try:
        assert consumer.idle.wait(5), "the feed stopped at the tombstone"
        assert feed.drain() == _expected([first, second])
    finally:
        feed.stop()
    assert len(decoded) == 2 and None not in decoded
    assert log.getvalue() == ""


class _UnreachableAtFirst(_FakeConsumer):
    """The broker can't be reached for the first `failures` lookups."""

    def __init__(self, messages=(), failures=2):
        super().__init__(messages)
        self.failures = failures

    def list_topics(self, topic=None, timeout=None):
        if self.failures:
            self.failures -= 1
            self.lookups += 1
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))
        return super().list_topics(topic, timeout)


def test_a_broker_that_cannot_be_reached_warns_once_and_the_feed_keeps_trying(registry):
    rows = _live_rows()[:1]
    consumer = _UnreachableAtFirst([_Msg(_value(registry, r)) for r in rows], failures=2)
    log = io.StringIO()
    feed = _feed(consumer, registry, log)
    try:
        assert consumer.idle.wait(5)
        assert feed.drain() == _expected(rows)
    finally:
        feed.stop()
    assert consumer.lookups == 4  # two that raised, then one lookup per topic
    assert log.getvalue().count("can't read web_gateway_decisions and payments_decisions") == 1, log.getvalue()


def test_a_poll_error_warns_once_per_kind_and_the_end_of_a_partition_is_no_error(registry):
    first, second = _live_rows()[:2]
    transport = KafkaError(KafkaError._TRANSPORT)
    messages = [
        _Msg(error=KafkaError(KafkaError._PARTITION_EOF)),
        _Msg(_value(registry, first)),
        _Msg(error=transport),
        _Msg(error=transport),
        _Msg(_value(registry, second)),
    ]
    consumer = _FakeConsumer(messages)
    log = io.StringIO()
    feed = _feed(consumer, registry, log)
    try:
        assert consumer.idle.wait(5)
        assert feed.drain() == _expected([first, second])
    finally:
        feed.stop()
    assert log.getvalue().count("data-gen:") == 1 and "_TRANSPORT" in log.getvalue(), log.getvalue()


CARD = {
    "AIOPS_KAFKA_BOOTSTRAP": "SASL_SSL://pkc-test.example:9092",
    "AIOPS_KAFKA_API_KEY": "key",
    "AIOPS_KAFKA_API_SECRET": "secret",
    "AIOPS_SCHEMA_REGISTRY_URL": "https://psrc-test.example",
    "AIOPS_SR_API_KEY": "sr-key",
    "AIOPS_SR_API_SECRET": "sr-secret",
}


def test_the_card_builds_an_uncommitted_reader_from_the_end_that_never_commits(monkeypatch):
    # read_uncommitted: Flink commits about once a minute (D-063), so a committed reader
    # would see every decision after its incident had expired. From the end: decisions
    # already in the topic are never replayed (D-065).
    configs, consumers = [], []

    def fake_consumer(conf):
        configs.append(conf)
        consumers.append(_FakeConsumer())
        return consumers[-1]

    monkeypatch.setattr(decisions, "Consumer", fake_consumer)
    feeds = [decisions.DecisionFeed(CARD, log=io.StringIO()) for _ in range(2)]
    try:
        assert all(c.idle.wait(5) for c in consumers)
    finally:
        for feed in feeds:
            feed.stop()
    conf = configs[0]
    assert conf["isolation.level"] == "read_uncommitted"
    assert conf["enable.auto.commit"] is False and consumers[0].commits == 0
    assert conf["bootstrap.servers"] == "pkc-test.example:9092"
    assert (conf["security.protocol"], conf["sasl.username"], conf["sasl.password"]) == ("SASL_SSL", "key", "secret")
    assert conf["group.id"].startswith("data-gen-decisions-")
    assert configs[1]["group.id"] != conf["group.id"]  # a fresh group every launch
    assert [(tp.topic, tp.partition, tp.offset) for tp in consumers[0].assigned] == [
        (topic, 0, OFFSET_END) for topic in DECISIONS_TOPICS
    ]


# --- the driver ----------------------------------------------------------------------


class _RecordingSink:
    def __init__(self):
        self.out = []

    def emit_metrics(self, records):
        self.out += [("metrics", r) for r in records]

    def emit_deployments(self, records):
        self.out += [("deployments", r) for r in records]

    def emit_logs(self, records):
        self.out += [("logs", r) for r in records]

    def emit_incident(self, record):
        self.out.append(("incident", record))

    def emit_event(self, ev):
        self.out.append(("event", ev))

    def emit_tickets(self, tickets):
        self.out += [("ticket", t) for t in tickets]

    def emit_findings(self, findings):
        self.out += [("finding", f) for f in findings]

    def flush(self):
        pass


class _FakeFeed:
    """Hands out one list of decisions per drain, in order, then nothing."""

    def __init__(self, per_drain):
        self.per_drain = list(per_drain)

    def drain(self):
        return self.per_drain.pop(0) if self.per_drain else []


def test_the_driver_ticks_with_the_drained_decisions_and_emits_the_end_on_that_tick():
    from datagen.driver import tick_once
    from datagen.engine import BAD_DEPLOY, Config
    from datagen.services import METRIC_SERVICES_BY_NAME
    from datagen.simulation import Simulation

    start = 1_800_000_000.0
    sim = Simulation(1, start=start, config=Config(quiet_period=0))
    picks = iter([(BAD_DEPLOY, "payments")])
    sim.engine._choose_incident = lambda now: next(picks, None)
    answer = Decision("payments", start + 10, "health_agent", "LATENCY_HIGH", "ROLLBACK")
    feed = _FakeFeed([[]] * 17 + [[answer]])  # read before tick 17
    sink = _RecordingSink()
    for k in range(18):
        sink.out.clear()
        tick_once(sim, sink, start + k, decisions=feed)

    tick_ms = 1_800_000_017_000
    [rollback] = [r for kind, r in sink.out if kind == "deployments"]
    assert (rollback["service_name"], rollback["last_change"]) == ("payments", "ROLLBACK")
    assert rollback["event_time"] == tick_ms
    [sample] = [r for kind, r in sink.out if kind == "metrics" and r["service_name"] == "payments"]
    assert 0.5 < sample["latency_ms"] / METRIC_SERVICES_BY_NAME["payments"].median_latency_ms < 2  # normal again (x4)
    [end] = [r for kind, r in sink.out if kind == "incident"]
    assert (end["trace_id"], end["ended_at"]) == ("INC0001", tick_ms)
    [event] = [ev for kind, ev in sink.out if kind == "event"]
    assert event.incident.resolved_by == "health_agent ROLLBACK"


# --- the command line ----------------------------------------------------------------


def test_dry_run_and_simulate_never_build_a_feed(monkeypatch):
    # No Kafka in either: every incident runs its 35 s (D-065).
    import datagen.cli as cli

    def no_feed(*args, **kwargs):
        raise AssertionError("built a DecisionFeed")

    monkeypatch.setattr(decisions, "DecisionFeed", no_feed)
    runs = []
    monkeypatch.setattr(cli, "run_realtime", lambda sim, sink, **kw: runs.append(kw))
    monkeypatch.setattr(cli, "run_simulate", lambda sim, minutes: None)
    cli.main(["--dry-run"])
    cli.main(["--dry-run", "--simulate", "1"])
    [dry_run] = runs
    assert dry_run.get("decisions") is None


def test_live_mode_reads_the_decisions_and_says_so(monkeypatch, tmp_path, capsys):
    import datagen.cli as cli
    import datagen.kafka_io
    import scripts.common.credentials
    import scripts.common.paths

    class FakeFeed:
        def __init__(self, card):
            self.card = card

    monkeypatch.setattr(decisions, "DecisionFeed", FakeFeed)
    monkeypatch.setattr(datagen.kafka_io, "KafkaSink", lambda card: "the sink")
    monkeypatch.setattr(scripts.common.credentials, "load_card", lambda creds, root: (tmp_path / "card", CARD))
    monkeypatch.setattr(scripts.common.paths, "get_project_root", lambda: tmp_path)
    runs = []
    monkeypatch.setattr(cli, "run_realtime", lambda sim, sink, **kw: runs.append((sink, kw)))
    cli.main(["--presenter"])
    [(sink, kw)] = runs
    assert sink == "the sink" and kw["root"] == tmp_path
    assert isinstance(kw["decisions"], FakeFeed) and kw["decisions"].card == CARD
    assert (
        "Reading web_gateway_decisions and payments_decisions: a correct agent answer resolves its incident."
        in capsys.readouterr().out
    )
