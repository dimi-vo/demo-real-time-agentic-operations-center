"""The live dashboard must understand records the way Kafka actually delivers them.

Plain dicts with epoch milliseconds and a service_name on every record never exercised
the live decoder. Two differences matter (D-048):

- Flink's TIMESTAMP(3) columns are registered as `local-timestamp-millis` (D-027), and
  the Avro decoder turns them into naive `datetime`s (UTC wall-clock here).
- `service_deployments` keeps its primary key out of the value: `service_name` is only
  in the message key (D-027).

The service_health and payments_decisions fixtures are real rows read from Confluent
Cloud in the Phase 4 live run (the payments bad deploy, 2026-11-12 09:45-09:47; the decisions
then sat in the table both section 4 agents shared, which D-091 split per use case), minus
the columns dropped since (D-043, D-044, D-058), with the two count columns renamed
traffic_count and expected_traffic_count (D-058). The dump stored the decoder's datetimes
as ISO text; `_as_decoded` turns them back. The real rows predate `detected_at` (D-054), so
`_fixture` adds a synthetic one to each health row. The other topics go through the real
AvroSerializer/AvroDeserializer pair against the repo's schemas, or the ones Flink registers
for the lab tables, in an in-memory Schema Registry, keys included. ``answer_key``, the one
answer key for every use case (D-076), goes through ``schemas/answer_key.avsc`` with what
data-gen writes for an incident, a ticket and a finding. The four decision tables are upsert
tables (D-076): their records carry an Avro key, and a tombstone (a key and no value) deletes a
decision; those go through a consumer thread over a fake consumer, and so does ``progress``, the
running score, an upsert table keyed by ``service_name``. The last section checks which topics
the consumer tails, and from when, without a broker.

Today's dashboard is the demo view (D-090): every test builds its state in demo mode through
`DashboardState` below, but the hackathon view's topic set, which builds its own.
"""

from __future__ import annotations

import json
import re
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.common import topics
from scripts.dashboard import consumer
from scripts.dashboard import state as dashboard
from scripts.dashboard.consumer import (
    ANSWER_KEY_TOPIC,
    CHECKOUT_DECISIONS_TOPIC,
    CODE_SECURITY_DECISIONS_TOPIC,
    DEPLOYMENTS_TOPIC,
    ERROR_RATE_TOPIC,
    METRICS_TOPIC,
    PAYMENTS_DECISIONS_TOPIC,
    PROGRESS_TOPIC,
    WEB_GATEWAY_DECISIONS_TOPIC,
    decode_record,
    make_deserializer,
)
from scripts.dashboard.state import CHART_SECONDS, _to_seconds

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "dashboard"
TIMESTAMP_COLUMNS = ("window_start", "window_end", "detected_at")
# SYNTHETIC: the Phase 4 rows were read before service_health had detected_at (D-054). Each
# health row gets one this long after its window_end, an estimate of the real delay (the
# window closes on the tick at its end, D-064, plus processing).
SYNTHETIC_DETECTION_DELAY = 1.0


def DashboardState(**kwargs) -> dashboard.DashboardState:
    """A state in the demo view, today's dashboard (D-090), which every test here but the hackathon
    view's topic set is about."""
    return dashboard.DashboardState(demo=True, **kwargs)


def _epoch(text: str) -> float:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def _naive(epoch: float) -> datetime:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).replace(tzinfo=None)


def _as_decoded(record: dict) -> dict:
    """A dumped row as the Avro decoder handed it over: timestamps as naive datetimes."""
    out = dict(record)
    for col in TIMESTAMP_COLUMNS:
        if isinstance(out.get(col), str):
            out[col] = _naive(_epoch(out[col]))
    return out


def _with_synthetic_detected_at(record: dict) -> dict:
    """detected_at is a TIMESTAMP_LTZ (timestamp-millis): the decoder hands over an aware datetime."""
    detected = _epoch(record["window_end"]) + SYNTHETIC_DETECTION_DELAY
    return {**record, "detected_at": datetime.fromtimestamp(detected, tz=timezone.utc)}


def _fixture(name: str) -> list[dict]:
    lines = (FIXTURES / name).read_text().splitlines()
    records = [json.loads(line) for line in lines if line.strip()]
    if name == "service_health.jsonl":
        records = [_with_synthetic_detected_at(r) for r in records]
    return [_as_decoded(r) for r in records]


def _service(st: DashboardState, name: str, now: float) -> dict:
    return next(s for s in st.snapshot(now=now)["services"] if s["name"] == name)


# --- timestamps --------------------------------------------------------------------


def test_a_naive_datetime_is_read_as_utc_wall_clock():
    assert _to_seconds(datetime(2026, 11, 12, 9, 46, 0)) == _epoch("2026-11-12T09:46:00Z")
    assert _to_seconds(datetime(2026, 11, 12, 9, 46, 0, tzinfo=timezone.utc)) == _epoch("2026-11-12T09:46:00Z")


# --- real service_health + payments_decisions rows ---------------------------------

HEALTH = _fixture("service_health.jsonl")
DECISIONS = _fixture("payments_decisions.jsonl")
NOW = _epoch("2026-11-12T09:47:30Z")
# The dump has no Kafka timestamps; a decision is written a few seconds after the detection.
ANSWER_LAG = 8.0


def _written_at(decision: dict) -> float:
    return _to_seconds(decision["window_end"]) + SYNTHETIC_DETECTION_DELAY + ANSWER_LAG


def _live_payments_dashboard() -> DashboardState:
    st = DashboardState()
    for row in HEALTH:
        st.apply_health(row)
    for d in DECISIONS:  # with the service the consumer adds from the topic (D-098)
        st.apply_decision({**d, "service_name": "payments"}, kafka_ts=_written_at(d))
    return st


def test_real_health_rows_reach_the_dashboard():
    payments = _service(_live_payments_dashboard(), "payments", NOW)
    assert payments["blocks"], "the HIGH latency windows must draw a block"
    assert payments["metrics"] == [], "the lines come from service_metrics, not service_health (D-061)"


def test_real_health_rows_reach_the_aggregated_records_whole():
    payments = _service(_live_payments_dashboard(), "payments", NOW)
    newest = payments["windows"]["newest"]
    last = max(HEALTH, key=lambda r: r["window_end"])
    assert newest[0]["windowEnd"] == _to_seconds(last["window_end"])
    record = newest[0]["record"]
    assert set(record) == set(last)  # every column of the dumped row, the synthetic detected_at included
    for column in ("avg_latency_ms", "traffic_count", "version", "latency_status", "traffic_status"):
        assert record[column] == last[column]
    assert record["window_end"] == _to_seconds(last["window_end"])
    for w in newest:  # the fixture flags latency only
        assert w["flags"] == (["avg_latency_ms", "latency_status"] if w["record"]["latency_status"] == "HIGH" else [])


def test_the_first_rollback_closes_the_real_detection():
    """4 flagged windows, one normal, one more: two blocks, and all 5 rollbacks counted."""
    st = _live_payments_dashboard()
    payments = _service(st, "payments", NOW)
    first, second = payments["blocks"]
    left = NOW - CHART_SECONDS
    first_flag = next(r for r in HEALTH if r["latency_status"] == "HIGH")
    assert first["start"] == pytest.approx(_to_seconds(first_flag["detected_at"]) - left)
    assert first["end"] == pytest.approx(_written_at(DECISIONS[0]) - left)
    assert (first["action"], first["target"]) == ("ROLLBACK", "2.9.4")
    assert first["decisions"]["ROLLBACK"] + second["decisions"]["ROLLBACK"] == len(DECISIONS) == 5


# --- service_deployments, answer_key and service_metrics through the real Avro path


@pytest.fixture
def registry() -> SchemaRegistryClient:
    """An in-memory Schema Registry holding the repo's copies of the registered schemas
    (kept in step with the DDL by tests/test_schema_vs_ddl.py)."""
    sr = SchemaRegistryClient.new_client({"url": "mock://"})
    for subject, avsc in (
        ("service_deployments-key", "service_deployments_key.avsc"),
        ("service_deployments-value", "service_deployments.avsc"),
        ("service_metrics-value", "service_metrics.avsc"),
        ("answer_key-value", "answer_key.avsc"),  # D-076
    ):
        sr.register_schema(subject, Schema((ROOT / "schemas" / avsc).read_text(), "AVRO"))
    return sr


def _ddl_columns(path: str) -> list[str]:
    """A table's column names, in the order its DDL declares them."""
    return re.findall(r"^\s+`(\w+)`\s+[A-Z]", (ROOT / path).read_text(), re.MULTILINE)


def _produce(sr, topic: str, field: MessageField, record: dict) -> bytes:
    """Serialize exactly as datagen/kafka_io.KafkaSink does."""
    ser = AvroSerializer(sr, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True})
    return ser(record, SerializationContext(topic, field))


def test_a_live_deployment_record_reaches_the_running_version_and_the_releases(registry):
    from datagen.services import METRIC_SERVICES_BY_NAME
    from datagen.simulation import Simulation

    sim = Simulation(1, start=1_800_000_000.0)
    sim.deployments["web-gateway"].deploy(1_800_000_000.0)
    record = sim._dep_record("web-gateway", 1_800_000_000.0)  # what data-gen produces
    key = _produce(registry, DEPLOYMENTS_TOPIC, MessageField.KEY, {"service_name": "web-gateway"})
    value = _produce(registry, DEPLOYMENTS_TOPIC, MessageField.VALUE, record)

    deser = make_deserializer(registry)
    decoded = decode_record(value, key, DEPLOYMENTS_TOPIC, deser, key_deserializer=deser)
    assert isinstance(decoded["deployed_at"], datetime), "the decoder hands over datetimes"
    assert decoded["service_name"] == "web-gateway", "service_name comes from the key"

    st = DashboardState()
    st.apply_deployment(decoded)
    row = _service(st, "web-gateway", 1_800_000_030.0)
    initial = METRIC_SERVICES_BY_NAME["web-gateway"].initial_version
    assert row["version"] == record["version"] != initial
    [release] = row["releases"]["newest"]
    assert (release["version"], release["deployedAt"], release["rolledBackAfter"]) == (
        record["version"], pytest.approx(1_800_000_000.0), None)


def test_a_live_incident_record_draws_its_ground_truth(registry):
    from datagen.engine import BAD_DEPLOY, Incident
    from datagen.groundtruth import end_record, start_record

    inc = Incident(
        "INC0001", BAD_DEPLOY, "payments", 1_800_000_000.0, 1_800_000_040.0, "LATENCY_HIGH", "ROLLBACK", 1_800_000_040.0
    )
    deser = make_deserializer(registry)
    st = DashboardState()
    for rec in (start_record(inc, 1_800_000_000.0), end_record(inc, 1_800_000_040.0)):
        value = _produce(registry, ANSWER_KEY_TOPIC, MessageField.VALUE, rec)
        # answer_key's key is the raw trace_id string, not Avro: the value carries every column.
        decoded = decode_record(value, b"INC0001", ANSWER_KEY_TOPIC, deser)
        # The dashboard reads the columns sql/source_answer_key.sql declares, in its order.
        assert list(decoded) == _ddl_columns("sql/source_answer_key.sql")
        st.apply_answer_key(decoded)
    now = 1_800_000_060.0
    [truth] = _service(st, "payments", now)["groundTruth"]
    axis_left = now - CHART_SECONDS
    assert truth["start"] == pytest.approx(1_800_000_000.0 - axis_left)
    assert truth["end"] == pytest.approx(1_800_000_040.0 - axis_left)
    assert truth["open"] is False
    # trace_id is the incident's id and anomaly_type its type
    assert (truth["incidentId"], truth["type"], truth["metric"]) == ("INC0001", BAD_DEPLOY, "latency")


def test_live_metrics_records_reach_the_charts_and_the_rail(registry):
    from datagen.simulation import Simulation

    start = 1_800_000_000.0
    sim = Simulation(1, start=start)
    deser = make_deserializer(registry)
    st = DashboardState()
    sent = []
    for k in range(10):
        for rec in sim._gen_metrics(start + k):  # what data-gen produces, one per service
            value = _produce(registry, METRICS_TOPIC, MessageField.VALUE, rec)
            st.apply_metric(decode_record(value, None, METRICS_TOPIC, deser))
            sent.append(rec)

    now = start + 10
    payments = _service(st, "payments", now)
    mine = [r for r in sent if r["service_name"] == "payments"]
    left = now - CHART_SECONDS
    assert [m["t"] for m in payments["metrics"]] == pytest.approx([start + k + 0.999 - left for k in range(10)])
    assert [m["traffic"] for m in payments["metrics"]] == [r["traffic_count"] for r in mine]
    assert [m["latency"] for m in payments["metrics"]] == [round(r["latency_ms"], 1) for r in mine]


# --- checkout's tickets through the real Avro path (D-068) ---------------------------

# The tables the labs write have no repo .avsc: their value schemas as Confluent Cloud
# registers them from sql/checkout/01_create_table_ticket_verdicts.sql and
# 10_create_table_checkout_decisions.sql (TIMESTAMP(3) as local-timestamp-millis, D-027; NOT NULL
# columns bare, the rest nullable). A primary-key column is NOT NULL even where the DDL doesn't
# say so (D-076, issue 04), so checkout_decisions' event_time and ticket_id are bare; not seen live
# yet, and the decoder reads with the writer's schema either way.
_TS = {"type": "long", "logicalType": "local-timestamp-millis"}
_TICKET_FIELDS = [
    {"name": "event_time", "type": ["null", _TS], "default": None},
    *({"name": n, "type": ["null", "string"], "default": None}
      for n in ("ticket_id", "source", "service_name", "priority", "subject", "description")),
]


def _flink_schema(fields: list[dict]) -> Schema:
    return Schema(json.dumps({"type": "record", "name": "record", "namespace": "org.apache.flink.avro.generated",
                              "fields": fields}), "AVRO")


# Both classifier lanes' verdicts (D-089), in the columns ticket_triage and ticket_backlog share.
VERDICTS_SCHEMA = _flink_schema([
    *_TICKET_FIELDS,
    {"name": "severity", "type": ["null", "string"], "default": None},  # null for a failed call (D-097)
    {"name": "reason", "type": ["null", "string"], "default": None},
    {"name": "raw_response", "type": ["null", "string"], "default": None},
])
# The responder's own table since D-073 (it wrote the section 4 agents' table under D-068): the ticket
# first, copied from ticket_triage, then the decision.
CHECKOUT_DECISIONS_SCHEMA = _flink_schema([
    {"name": "event_time", "type": _TS},
    {"name": "ticket_id", "type": "string"},
    *({"name": n, "type": ["null", "string"], "default": None} for n in ("source", "subject")),
    {"name": "action", "type": ["null", "string"], "default": None},  # null for a failed call (D-097)
    {"name": "reason", "type": ["null", "string"], "default": None},
    {"name": "agent_input", "type": ["null", "string"], "default": None},  # D-093
    {"name": "raw_response", "type": ["null", "string"], "default": None},
])


@pytest.mark.parametrize(("lane", "priorities"), [("p1_classifier", {"P1"}), ("non_p1_classifier", {"P2", "P3"})])
def test_a_record_from_each_ticket_topic_reaches_checkouts_row(registry, lane, priorities):
    # A truly HIGH P1, and a truly HIGH P2 or P3, which the non-P1 lane catches and hands to the
    # same responder (D-089).
    from datagen.simulation import Simulation

    tickets_avsc = (ROOT / "schemas/support_tickets.avsc").read_text()
    registry.register_schema("support_tickets-value", Schema(tickets_avsc, "AVRO"))
    registry.register_schema("ticket_verdicts-value", VERDICTS_SCHEMA)
    registry.register_schema("checkout_decisions-value", CHECKOUT_DECISIONS_SCHEMA)

    # The first ticket of those priorities the real ticket clock produces that is really HIGH (seed 1).
    start = 1_800_000_000.0
    sim = Simulation(1, start=start)
    new = next(n for k in range(3600) for n in sim.tick(start + k).tickets
               if n.ticket["priority"] in priorities and n.true_severity == "HIGH")
    created = new.ticket["event_time"] / 1000

    deser = make_deserializer(registry)
    st = DashboardState()

    def through(topic: str, record: dict) -> dict:
        return decode_record(_produce(registry, topic, MessageField.VALUE, record), None, topic, deser)

    ticket = through("support_tickets", new.ticket)  # what data-gen produces, a second after its creation
    st.apply_ticket(ticket, kafka_ts=created + 1)
    st.apply_answer_key(through(ANSWER_KEY_TOPIC, new.answer_key))  # a truly HIGH ticket has one (D-076)
    # what the lane's classifier (lab 5.1, either lane) and the responder (lab 5.3) write, with each
    # record's Kafka timestamp
    st.apply_verdict(through("ticket_verdicts", {**ticket, "severity": "HIGH", "reason": "Everyone is affected.",
                                                 "raw_response": "Severity: HIGH"}), kafka_ts=created + 4)
    st.apply_ticket_decision(through("checkout_decisions", {
        **{k: ticket[k] for k in ("event_time", "ticket_id", "source", "subject")},
        "action": new.expected_action, "reason": "It matches the cue.", "raw_response": "Action: ..."}),
        kafka_ts=created + 9)

    row = _service(st, "checkout", created + 30)
    assert row["tickets"]["newest"] == [{
        "id": new.ticket["ticket_id"], "source": new.ticket["source"],
        "sourceName": {"ZENDESK": "Zendesk", "SERVICENOW": "ServiceNow"}[new.ticket["source"]],
        "priority": new.ticket["priority"], "subject": new.ticket["subject"], "eventTime": pytest.approx(created)}]
    classifier, responder = row["runs"]
    assert (classifier["lane"], classifier["label"], classifier["reason"]) == (lane, "High in 3s",
                                                                               "Everyone is affected.")
    assert responder["lane"] == "responder"
    assert responder["label"].endswith(" in 5s") and responder["reason"] == "It matches the cue."
    # Every truly HIGH ticket is in the medians, whatever its priority (D-090; D-089 took the P1s alone).
    score = next(r for r in st.snapshot(now=created + 30)["score"]["rows"] if r["name"] == "checkout")
    assert (score["medianTimeToDetect"], score["medianTimeToRemediate"]) == (pytest.approx(4.0), pytest.approx(9.0))
    assert (score["medianTimeToDetectText"], score["medianTimeToRemediateText"]) == ("4s", "9s")


# --- the code security incidents through the real Avro path (D-070) ------------------

# As Confluent Cloud registers them from sql/code-security/03_create_table_critical_cves.sql and
# 08_create_table_code_security_decisions.sql, code_security_decisions' primary-key columns,
# event_time and finding_id, NOT NULL (D-076).
_FINDING_FIELDS = [
    {"name": "event_time", "type": ["null", _TS], "default": None},
    *({"name": n, "type": ["null", "string"], "default": None}
      for n in ("finding_id", "repository", "cve_id", "package", "installed_version", "fixed_version")),
    {"name": "cvss_score", "type": ["null", "double"], "default": None},
    {"name": "finding", "type": ["null", "string"], "default": None},
]
CRITICAL_CVES_SCHEMA = _flink_schema(_FINDING_FIELDS)
CODE_SECURITY_DECISIONS_SCHEMA = _flink_schema([
    {"name": "event_time", "type": _TS},
    {"name": "finding_id", "type": "string"},
    *({"name": n, "type": ["null", "string"], "default": None} for n in ("repository", "cve_id")),
    {"name": "cvss_score", "type": ["null", "double"], "default": None},
    {"name": "action", "type": ["null", "string"], "default": None},  # null for a failed call (D-097)
    {"name": "reason", "type": ["null", "string"], "default": None},
    {"name": "commit_sha", "type": ["null", "string"], "default": None},
    {"name": "patch_started_at", "type": ["null", _TS], "default": None},
    {"name": "patch_finished_at", "type": ["null", _TS], "default": None},
    {"name": "agent_input", "type": ["null", "string"], "default": None},  # D-093
    {"name": "raw_response", "type": ["null", "string"], "default": None},
])


def test_a_record_from_each_finding_topic_reaches_the_security_row(registry):
    from datagen.simulation import Simulation
    from scripts.patchagent.reply import REQUEST_KEYS, commit_for, format_reply

    registry.register_schema("cve_scans-value", Schema((ROOT / "schemas/cve_scans.avsc").read_text(), "AVRO"))
    registry.register_schema("critical_cves-value", CRITICAL_CVES_SCHEMA)
    registry.register_schema("code_security_decisions-value", CODE_SECURITY_DECISIONS_SCHEMA)

    # The first critical PATCH finding the real scan clock produces (seed 1).
    start = 1_800_000_000.0
    sim = Simulation(1, start=start)
    new = next(n for k in range(3600) for n in sim.tick(start + k).findings
               if n.expected_action == "PATCH")
    reported = new.scan["event_time"] / 1000

    deser = make_deserializer(registry)
    st = DashboardState()

    def through(topic: str, record: dict) -> dict:
        return decode_record(_produce(registry, topic, MessageField.VALUE, record), None, topic, deser)

    scan = through("cve_scans", new.scan)  # what data-gen produces
    assert isinstance(scan["event_time"], datetime) and scan["cvss_score"] >= 9.0
    st.apply_finding(scan)
    st.apply_answer_key(through(ANSWER_KEY_TOPIC, new.answer_key))  # a critical finding has one (D-076)
    # what labs 6.1 and 6.4 write, with each record's Kafka timestamp
    st.apply_critical_cve(through("critical_cves", scan), kafka_ts=reported + 1)
    f = new.scan
    # the security agent's request and answer, and the patch agent's reply, each one JSON object (D-092)
    request = json.dumps({k: f[k] for k in REQUEST_KEYS}, separators=(",", ":"))
    began, ended = reported + 4, reported + 10
    reply = json.loads(format_reply(request, datetime.fromtimestamp(began, tz=timezone.utc),
                                    datetime.fromtimestamp(ended, tz=timezone.utc)))
    answer = {"action": "PATCH", "reason": "It ships and the code is called.", "patch": reply}
    st.apply_patch_decision(through("code_security_decisions", {
        **{k: scan[k] for k in ("event_time", "finding_id", "repository", "cve_id", "cvss_score")},
        "action": "PATCH", "reason": "It ships and the code is called.",
        "commit_sha": commit_for(request), "patch_started_at": _naive(began), "patch_finished_at": _naive(ended),
        "raw_response": json.dumps(answer, ensure_ascii=False, separators=(",", ":"))}),
        kafka_ts=reported + 13)

    row = next(s for s in st.snapshot(now=reported + 30)["services"] if s["row"] == "security")
    assert row["findings"]["newest"] == [{
        "id": f["finding_id"], "repository": f["repository"], "cveId": f["cve_id"], "cvssScore": f["cvss_score"],
        "critical": True, "eventTime": pytest.approx(reported)}]
    security, external = row["runs"]
    assert (security["label"], security["commit"]) == ("Patched in 12s", commit_for(request))
    assert (external["label"], external["reply"]) == (f"{commit_for(request)} in 6s", reply["summary"])
    assert (external["startedAt"], external["finishedAt"]) == (pytest.approx(began), pytest.approx(ended))
    score = next(r for r in st.snapshot(now=reported + 30)["score"]["rows"] if r["name"] == row["name"])
    assert (score["medianTimeToDetect"], score["medianTimeToRemediate"]) == (pytest.approx(13.0), pytest.approx(10.0))
    assert (score["medianTimeToDetectText"], score["medianTimeToRemediateText"]) == ("13s", "10s")


# --- the topics the consumer tails ---------------------------------------------------


def test_the_consumer_tails_its_topics_from_where_the_chart_starts(monkeypatch):
    """start_threads is what a new dashboard calls."""
    tails, seeks, earliest = [], [], []
    monkeypatch.setattr(consumer, "_schema_registry", lambda card: object())
    monkeypatch.setattr(consumer, "make_deserializer", lambda sr: object())
    monkeypatch.setattr(consumer, "_tail", lambda **kw: tails.append(kw))
    monkeypatch.setattr(consumer, "_assign_from_timestamp",
                        lambda c, topic, since: seeks.append((topic, since)) or True)
    monkeypatch.setattr(consumer, "_assign_from_earliest", lambda c, topic: earliest.append(topic) or True)
    st = DashboardState()
    for t in consumer.start_threads(st, card={}, stop=threading.Event()):
        t.join()

    by_topic = {kw["topic"]: kw for kw in tails}
    assert set(by_topic) == {"service_deployments", "service_health", "service_error_rate",
                             # the section 4 agents' decisions, one table per use case (D-091)
                             "web_gateway_decisions", "payments_decisions", "service_metrics",
                             # the one answer key for every use case (D-076)
                             "answer_key",
                             # checkout's tickets (D-068), the responder's decisions their own (D-073),
                             # both classifier lanes' verdicts in one topic (D-089)
                             "support_tickets", "ticket_verdicts", "checkout_decisions",
                             # the code security incidents (D-070)
                             "cve_scans", "critical_cves", "code_security_decisions",
                             # the running score, under the rows (D-076)
                             "progress"}
    assert len(tails) == 14
    metrics = by_topic[METRICS_TOPIC]
    assert metrics["apply"] == st.apply_metric
    assert metrics["key_deserializer"] is None and metrics["use_kafka_ts"] is False
    assert metrics["assign"](object()) is True
    assert seeks == [(METRICS_TOPIC, 660.0)]  # the 10-minute chart plus the 60 s margin
    # lab 2.2's table (D-067), read like service_health: from the chart's 10 minutes back
    errors = by_topic["service_error_rate"]
    assert errors["apply"] == st.apply_error_rate
    assert errors["key_deserializer"] is None and errors["use_kafka_ts"] is False
    assert errors["assign"](object()) is True
    assert seeks[-1] == ("service_error_rate", 600)
    # The answer key, from the same 10 minutes back, its key a raw string and its records' own
    # times what counts: one thread and one applier for every use case's ground truth (D-076).
    truth = by_topic[ANSWER_KEY_TOPIC]
    assert (truth["apply"], truth["key_deserializer"], truth["use_kafka_ts"]) == (st.apply_answer_key, None, False)
    assert truth["assign"](object()) is True
    assert seeks[-1] == (ANSWER_KEY_TOPIC, 600)
    # The ticket topics, from the same 10 minutes back, all read with their Kafka timestamps, as
    # decisions are: a ticket's is when its classifier starts, in either lane, and a verdict's and a
    # decision's when each agent answered (D-068, D-073, D-089). Lab 5.2's router's two topics are
    # not read: they hold the same verdicts, split by severity.
    for topic, apply, uses_ts in (("support_tickets", st.apply_ticket, True),
                                  ("ticket_verdicts", st.apply_verdict, True),
                                  ("checkout_decisions", st.apply_ticket_decision, True)):
        tail = by_topic[topic]
        assert (tail["apply"], tail["use_kafka_ts"]) == (apply, uses_ts), topic
        assert tail["assign"](object()) is True
        assert seeks[-1] == (topic, 600)
    # The section 4 agents' two tables (D-091), from the same 10 minutes back, with their Kafka
    # timestamps, when each agent answered: one shape, so one applier for both.
    for topic in (WEB_GATEWAY_DECISIONS_TOPIC, PAYMENTS_DECISIONS_TOPIC):
        tail = by_topic[topic]
        assert (tail["apply"], tail["use_kafka_ts"]) == (st.apply_decision, True), topic
        assert tail["assign"](object()) is True
        assert seeks[-1] == (topic, 600)
    # The finding topics, from the same 10 minutes back. The two the labs write are read with
    # their Kafka timestamps: when the security agent's run starts, and when it answered (D-070).
    for topic, apply, uses_ts in (("cve_scans", st.apply_finding, False),
                                  ("critical_cves", st.apply_critical_cve, True),
                                  ("code_security_decisions", st.apply_patch_decision, True)):
        tail = by_topic[topic]
        assert (tail["apply"], tail["use_kafka_ts"]) == (apply, uses_ts), topic
        assert tail["assign"](object()) is True
        assert seeks[-1] == (topic, 600)
    # The four decision tables are upsert tables (D-076): they decode their Avro keys, and a
    # tombstone's key goes to their delete applier. service_deployments decodes its key for its
    # service_name, and nothing is deleted from it or any other topic.
    deletes = {WEB_GATEWAY_DECISIONS_TOPIC: st.delete_decision, PAYMENTS_DECISIONS_TOPIC: st.delete_decision,
               CHECKOUT_DECISIONS_TOPIC: st.delete_ticket_decision,
               CODE_SECURITY_DECISIONS_TOPIC: st.delete_patch_decision, PROGRESS_TOPIC: st.delete_progress}
    # progress, the running score (D-076), is an upsert table too, and read whole: from the
    # earliest offset, as service_deployments is, its latest record per key the score, with no
    # Kafka timestamp. Its name is the one reset and provision use.
    progress = by_topic[PROGRESS_TOPIC]
    assert (progress["apply"], progress["use_kafka_ts"]) == (st.apply_progress, False)
    assert progress["assign"](object()) is True
    assert earliest == [PROGRESS_TOPIC]
    assert PROGRESS_TOPIC == topics.PROGRESS_TOPIC
    for topic, tail in by_topic.items():
        keyed = topic in deletes or topic == DEPLOYMENTS_TOPIC
        assert (tail["key_deserializer"] is tail["deserializer"]) is keyed, topic
        assert (tail["key_deserializer"] is None) is not keyed, topic
        assert tail["delete"] == deletes.get(topic), topic


def test_the_hackathon_view_tails_ten_topics_and_no_intermediate_one(monkeypatch):
    """The dashboard's default (D-090): the five inputs, the four decision tables and progress. The
    teams build their own pipelines, so the reference pipeline's intermediate topics are not read,
    even if they exist."""
    tails = []
    monkeypatch.setattr(consumer, "_schema_registry", lambda card: object())
    monkeypatch.setattr(consumer, "make_deserializer", lambda sr: object())
    monkeypatch.setattr(consumer, "_tail", lambda **kw: tails.append(kw))
    st = dashboard.DashboardState()
    for t in consumer.start_threads(st, card={}, stop=threading.Event()):
        t.join()

    by_topic = {kw["topic"]: kw for kw in tails}
    assert set(by_topic) == {"service_metrics", "service_deployments", "support_tickets", "cve_scans", "answer_key",
                             "web_gateway_decisions", "payments_decisions", "checkout_decisions",
                             "code_security_decisions", "progress"}
    # every source but web_gateway_logs: the dashboard draws no logs (D-102)
    sources = set(topics.SOURCE_TOPICS) - {"web_gateway_logs"}
    assert set(by_topic) == {*sources, *topics.DECISION_TOPICS, topics.PROGRESS_TOPIC}
    assert len(tails) == 10
    assert not set(by_topic) & set(topics.INTERMEDIATE_TOPICS)
    # each read as the demo view reads it
    for topic in (WEB_GATEWAY_DECISIONS_TOPIC, PAYMENTS_DECISIONS_TOPIC):
        assert (by_topic[topic]["apply"], by_topic[topic]["delete"]) == (st.apply_decision, st.delete_decision)
    assert by_topic[ANSWER_KEY_TOPIC]["apply"] == st.apply_answer_key


def test_the_consumer_reads_uncommitted_records(monkeypatch):
    """Flink commits its sink transactions about once a minute, so a read_committed dashboard
    showed service_health and the decisions up to a minute late (D-063)."""
    configs = []
    monkeypatch.setattr(consumer, "Consumer", lambda conf: configs.append(conf))
    card = {k: "x" for k in ("AIOPS_KAFKA_BOOTSTRAP", "AIOPS_KAFKA_API_KEY",
                             "AIOPS_KAFKA_API_SECRET")}
    consumer._build_consumer(card, PAYMENTS_DECISIONS_TOPIC)
    assert configs[0]["isolation.level"] == "read_uncommitted"


# --- detected_at, the one instant in service_health (D-054) ------------------------

# The two time columns that matter, as Confluent Cloud registers them: TIMESTAMP(3) as
# local-timestamp-millis, TIMESTAMP_LTZ(3) as timestamp-millis (the Flink serialization
# reference). The rest of the row is left out; the dashboard reads by name.
HEALTH_TIME_SCHEMA = json.dumps({
    "type": "record", "name": "record", "namespace": "org.apache.flink.avro.generated",
    "fields": [
        {"name": "service_name", "type": ["null", "string"], "default": None},
        {"name": "window_end", "type": {"type": "long", "logicalType": "local-timestamp-millis"}},
        {"name": "latency_status", "type": "string"},
        {"name": "traffic_status", "type": "string"},
        {"name": "detected_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    ],
})


def test_detected_at_is_read_as_an_instant_through_the_avro_path():
    """A TIMESTAMP_LTZ arrives as an aware datetime and must land at its instant, whatever
    time zone the INSERT ran in: the workspace runs statements in the browser's zone, and a
    TIMESTAMP(3) cast put every detection an hour in the future on GMT+01:00."""
    sr = SchemaRegistryClient.new_client({"url": "mock://"})
    sr.register_schema("service_health-value", Schema(HEALTH_TIME_SCHEMA, "AVRO"))
    window_end = 1_800_000_000.0
    detected = window_end + 6.0
    record = {
        "service_name": "payments", "window_end": _naive(window_end),
        "latency_status": "HIGH", "traffic_status": "NORMAL",
        # what the statement computed in a GMT+01:00 session: the same instant, shown at +01:00
        "detected_at": datetime.fromtimestamp(detected, tz=timezone(timedelta(hours=1))),
    }
    value = _produce(sr, "service_health", MessageField.VALUE, record)
    decoded = decode_record(value, None, "service_health", make_deserializer(sr))
    assert decoded["detected_at"].tzinfo is not None, "timestamp-millis decodes to an aware datetime"

    st = DashboardState()
    st.apply_health(decoded)
    now = detected + 2.0
    [block] = _service(st, "payments", now)["blocks"]
    assert block["start"] == pytest.approx(detected - (now - CHART_SECONDS))
    assert block["open"] is True


# --- the decision tables are upsert tables: keys and tombstones (D-076) ----------------------


# The section 4 tables' values, as Confluent Cloud registers them from their DDL (every column,
# 'value.fields-include' = 'all'): one shape (D-091) but for payments' trigger, no agent_name
# (D-094) or service_name (D-098), and an action that is null for a failed call (D-097). Then the
# four key schemas: the primary key's columns, in order, NOT NULL.
def _metric_decisions_schema(*not_null):
    return _flink_schema([
        {"name": "window_end", "type": _TS},
        *({"name": n, "type": "string"} for n in not_null),
        *({"name": n, "type": ["null", "string"], "default": None}
          for n in ("action", "target", "reason", "agent_input", "raw_response")),  # agent_input since D-093
    ])


WEB_GATEWAY_DECISIONS_SCHEMA = _metric_decisions_schema()
PAYMENTS_DECISIONS_SCHEMA = _metric_decisions_schema("trigger")
DECISION_KEYS = {
    WEB_GATEWAY_DECISIONS_TOPIC: ("window_end",),  # one service per table (D-098)
    PAYMENTS_DECISIONS_TOPIC: ("window_end",),
    CHECKOUT_DECISIONS_TOPIC: ("event_time", "ticket_id"),
    CODE_SECURITY_DECISIONS_TOPIC: ("event_time", "finding_id"),
}


@pytest.fixture
def keyed_registry(registry) -> SchemaRegistryClient:
    for topic, value in ((WEB_GATEWAY_DECISIONS_TOPIC, WEB_GATEWAY_DECISIONS_SCHEMA),
                         (PAYMENTS_DECISIONS_TOPIC, PAYMENTS_DECISIONS_SCHEMA),
                         (CHECKOUT_DECISIONS_TOPIC, CHECKOUT_DECISIONS_SCHEMA),
                         (CODE_SECURITY_DECISIONS_TOPIC, CODE_SECURITY_DECISIONS_SCHEMA)):  # fmt: skip
        time_column, *id_columns = DECISION_KEYS[topic]
        key = _flink_schema([{"name": time_column, "type": _TS}, *({"name": c, "type": "string"} for c in id_columns)])
        registry.register_schema(f"{topic}-key", key)
        registry.register_schema(f"{topic}-value", value)
    return registry


class _Msg:
    """A Kafka message as the consumer polls it: key and value bytes (None for a tombstone's value)
    and its Kafka timestamp in ms."""

    def __init__(self, key: bytes | None, value: bytes | None, ts_ms: int):
        self._key, self._value, self._ts = key, value, ts_ms

    def error(self):
        return None

    def key(self):
        return self._key

    def value(self):
        return self._value

    def timestamp(self):
        return (1, self._ts)


def _run_tail(monkeypatch, topic: str, messages: list[_Msg], st: DashboardState, deser, **kw) -> None:
    """One consumer thread over a fake consumer: it polls `messages` in order, then stops."""
    stop = threading.Event()

    class FakeConsumer:
        def poll(self, timeout):
            if not messages:
                stop.set()
                return None
            return messages.pop(0)

        def close(self):
            pass

    monkeypatch.setattr(consumer, "_build_consumer", lambda card, t: FakeConsumer())
    consumer._tail(state=st, card={}, topic=topic, stop=stop, assign=lambda c: True, deserializer=deser, **kw)


def _decision_messages(sr, topic: str, value: dict, replay: dict, at: float) -> list[_Msg]:
    """A decision written at `at`, `uv run reset`'s tombstone for its key 20 s later, and the
    replay's decision for the same key 40 s after the first."""
    key = {column: value[column] for column in DECISION_KEYS[topic]}
    key_bytes = _produce(sr, topic, MessageField.KEY, key)
    return [
        _Msg(key_bytes, _produce(sr, topic, MessageField.VALUE, value), int(at * 1000)),
        _Msg(key_bytes, None, int((at + 20) * 1000)),
        _Msg(key_bytes, _produce(sr, topic, MessageField.VALUE, replay), int((at + 40) * 1000)),
    ]


AT = 1_800_000_000.0  # when the decision is written
DECISION_VALUES = {
    WEB_GATEWAY_DECISIONS_TOPIC: {"window_end": _naive(AT - 6), "action": "OBSERVE", "target": None, "reason": "r",
                                  "agent_input": '{"service_name":"web-gateway"}', "raw_response": "Action: OBSERVE"},
    PAYMENTS_DECISIONS_TOPIC: {"window_end": _naive(AT - 8), "trigger": "LATENCY_HIGH", "action": "ROLLBACK",
                               "target": "2.9.4", "reason": "r",
                               "agent_input": '{"service_name":"payments"}', "raw_response": "Action: ROLLBACK"},
    CHECKOUT_DECISIONS_TOPIC: {"event_time": _naive(AT - 10), "ticket_id": "ZD-48215", "source": "ZENDESK",
                               "subject": "s", "action": "SCALE_OUT", "reason": "r",
                               "agent_input": '{"ticket_id":"ZD-48215"}', "raw_response": ""},
    CODE_SECURITY_DECISIONS_TOPIC: {"event_time": _naive(AT - 12), "finding_id": "SCAN-000180",
                                    "repository": "checkout", "cve_id": "CVE-2026-41234", "cvss_score": 9.8,
                                    "action": "DISMISS", "reason": "r", "commit_sha": None,
                                    "patch_started_at": None, "patch_finished_at": None,
                                    "agent_input": '{"finding_id":"SCAN-000180"}', "raw_response": ""},
}  # fmt: skip


@pytest.mark.parametrize("topic", list(DECISION_VALUES))
def test_a_keyed_decision_decodes_and_its_tombstone_reaches_the_delete_applier(monkeypatch, keyed_registry, topic):
    """Each decision table's thread: the record comes through with its key merged in (the value's
    columns win, and are the same), the tombstone's key comes to the delete applier decoded, and
    the replay is applied after it, each with its Kafka timestamp. A section 4 thread adds its
    topic's service to the record and the key, which the tables don't hold (D-098)."""
    value = DECISION_VALUES[topic]
    replay = {**value, "reason": "the replay"}
    deser = make_deserializer(keyed_registry)
    calls = []
    _run_tail(monkeypatch, topic, _decision_messages(keyed_registry, topic, value, replay, AT), DashboardState(),
              deser, key_deserializer=deser, use_kafka_ts=True,
              apply=lambda record, kafka_ts: calls.append(("apply", record, kafka_ts)),
              delete=lambda key: calls.append(("delete", key)))  # fmt: skip
    service = {"service_name": consumer.TOPIC_SERVICES[topic]} if topic in consumer.TOPIC_SERVICES else {}
    key = {**{column: value[column] for column in DECISION_KEYS[topic]}, **service}
    assert calls == [("apply", {**value, **service}, pytest.approx(AT)), ("delete", key),
                     ("apply", {**replay, **service}, pytest.approx(AT + 40))]  # fmt: skip
    assert isinstance(calls[1][1][DECISION_KEYS[topic][0]], datetime), "the key's time decodes as the value's"


def test_a_reset_tombstone_reopens_the_block_and_the_replay_closes_it_afresh(monkeypatch, keyed_registry):
    """payments_decisions through the thread into the state: the health agent's ROLLBACK closes
    payments' latency block; the reset's tombstone opens it again; the replay closes it at its own
    write time, not the deleted decision's."""
    window_end = 1_800_000_000.0
    st = DashboardState()
    detected = datetime.fromtimestamp(window_end + 1, tz=timezone.utc)
    st.apply_health({"service_name": "payments", "window_end": _naive(window_end), "latency_status": "HIGH",
                     "traffic_status": "NORMAL", "detected_at": detected})
    value = {"window_end": _naive(window_end), "trigger": "LATENCY_HIGH", "action": "ROLLBACK", "target": "2.9.4",
             "reason": "r", "raw_response": ""}
    messages = _decision_messages(keyed_registry, PAYMENTS_DECISIONS_TOPIC, value, value, window_end + 9)
    deser = make_deserializer(keyed_registry)

    def block(now):
        [b] = _service(st, "payments", now)["blocks"]
        return b["open"], b["end"] - (CHART_SECONDS - (now - window_end))  # its end, from window_end

    def tail(n):
        _run_tail(monkeypatch, PAYMENTS_DECISIONS_TOPIC, messages[:n], st, deser, key_deserializer=deser,
                  use_kafka_ts=True, apply=st.apply_decision, delete=st.delete_decision)  # fmt: skip
        del messages[:n]

    tail(1)
    assert block(window_end + 25) == (False, pytest.approx(9.0))
    tail(1)  # the tombstone
    assert block(window_end + 25)[0] is True
    tail(1)  # the replay
    assert block(window_end + 60) == (False, pytest.approx(49.0))



def test_the_error_rate_thread_adds_web_gateway_to_each_row(monkeypatch):
    """service_error_rate has no service_name, every row being web-gateway's (D-099), so its thread
    adds the service and the row lands on web-gateway's row of the dashboard."""
    calls = []
    row = {"window_end": _naive(AT), "error_status": "HIGH"}
    _run_tail(monkeypatch, ERROR_RATE_TOPIC, [_Msg(None, b"a row", int(AT * 1000))], DashboardState(),
              lambda value, ctx: dict(row), apply=calls.append)  # fmt: skip
    assert calls == [{**row, "service_name": "web-gateway"}]

def test_a_tombstone_on_a_topic_nothing_is_deleted_from_is_skipped(monkeypatch, registry):
    calls = []
    deser = make_deserializer(registry)
    _run_tail(monkeypatch, ANSWER_KEY_TOPIC, [_Msg(b"INC0001", None, 1)], DashboardState(), deser,
              apply=lambda record: calls.append(record))  # fmt: skip
    assert calls == []


# --- progress, the running score (D-076) ------------------------------------------------------

# progress's value as Confluent Cloud would register it from sql/sink_progress.sql (every column,
# 'value.fields-include' = 'all'; NOT NULL columns bare). Not seen live yet: no data-gen writes it,
# so there is no repo .avsc, and the test below holds it to the DDL.
PROGRESS_SCHEMA = _flink_schema([
    {"name": "service_name", "type": "string"},
    *({"name": n, "type": "int"} for n in ("anomalies", "correct", "wrong_action", "false_alarms")),
])
# Its key, the primary key: an Avro record of service_name, as service_deployments' is
# (schemas/service_deployments_key.avsc), or a primitive string, which decode_key also reads.
PROGRESS_KEYS = {"record": _flink_schema([{"name": "service_name", "type": "string"}]),
                 "string": Schema(json.dumps("string"), "AVRO")}
AVRO_TYPES = {"STRING": "string", "INT": "int"}


def test_the_progress_schema_is_sql_sink_progress_sqls_columns():
    ddl = re.findall(r"^\s+`(\w+)`\s+(\w+)( NOT NULL)?", (ROOT / "sql/sink_progress.sql").read_text(), re.MULTILINE)
    expected = [(name, AVRO_TYPES[sql_type] if not_null else ["null", AVRO_TYPES[sql_type]])
                for name, sql_type, not_null in ddl]
    fields = json.loads(PROGRESS_SCHEMA.schema_str)["fields"]
    assert [(f["name"], f["type"]) for f in fields] == expected


@pytest.mark.parametrize("key_kind", list(PROGRESS_KEYS))
def test_a_progress_record_and_its_tombstone_reach_the_score_through_the_thread(monkeypatch, registry, key_kind):
    """The progress thread: each record's counts replace its use case's, the latest winning, and a
    tombstone, a key and no value, zeroes that use case."""
    registry.register_schema(f"{PROGRESS_TOPIC}-key", PROGRESS_KEYS[key_kind])
    registry.register_schema(f"{PROGRESS_TOPIC}-value", PROGRESS_SCHEMA)

    def key(service):
        return _produce(registry, PROGRESS_TOPIC, MessageField.KEY,
                        {"service_name": service} if key_kind == "record" else service)

    def row(service, *counts):
        value = dict(zip(_ddl_columns("sql/sink_progress.sql"), (service, *counts), strict=True))
        return _Msg(key(service), _produce(registry, PROGRESS_TOPIC, MessageField.VALUE, value), 1)

    st = DashboardState()
    deser = make_deserializer(registry)
    messages = [row("web-gateway", 3, 2, 1, 0), row("payments", 2, 2, 0, 1), row("code-security", 1, 1, 0, 0),
                row("web-gateway", 4, 3, 1, 0), _Msg(key("payments"), None, 2)]
    _run_tail(monkeypatch, PROGRESS_TOPIC, messages, st, deser, key_deserializer=deser,
              apply=st.apply_progress, delete=st.delete_progress)  # fmt: skip
    score = st.snapshot(now=NOW)["score"]
    assert [(r["name"], r["anomalies"], r["correct"], r["wrongAction"], r["falseAlarms"]) for r in score["rows"]] == [
        ("web-gateway", 4, 3, 1, 0), ("payments", 0, 0, 0, 0), ("checkout", 0, 0, 0, 0),
        ("Code security incidents", 1, 1, 0, 0)]
    total = score["total"]
    assert {k: total[k] for k in ("anomalies", "correct", "wrongAction", "falseAlarms")} == {
        "anomalies": 5, "correct": 4, "wrongAction": 1, "falseAlarms": 0}
