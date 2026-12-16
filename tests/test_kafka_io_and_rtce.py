"""The deployments key shape, what the Kafka sink produces, and the Lightning Query request
(no network)."""

import json
from types import SimpleNamespace

import pytest

from datagen.kafka_io import key_payload
from scripts.setup_rtce import LIGHTNING_QUERIES, LIGHTNING_QUERY, basic_token, lightning_command


def test_key_payload_primitive_schema():
    assert key_payload('"string"', "checkout") == "checkout"


def test_key_payload_record_schema():
    schema = json.dumps(
        {"type": "record", "name": "k", "fields": [{"name": "service_name", "type": "string"}]}
    )
    assert key_payload(schema, "checkout") == {"service_name": "checkout"}


def _kafka_sink(monkeypatch):
    """A KafkaSink over fake Kafka and Schema Registry clients (the network boundary). The
    fake serializer returns what it was asked to encode, and against which subject."""
    from confluent_kafka.serialization import MessageField

    from datagen import kafka_io

    produced, serializer_conf = [], {}

    class FakeProducer:
        def __init__(self, conf):
            self.conf = conf
            self.queued = 0  # what flush leaves behind

        def produce(self, topic, key, value, timestamp):
            produced.append((topic, key, value, timestamp))

        def poll(self, timeout):
            produced.append("poll")

        def flush(self, timeout):
            produced.append(("flush", timeout))
            return self.queued

    class FakeSchemaRegistry:
        def __init__(self, conf):
            pass

        def get_latest_version(self, subject):
            return SimpleNamespace(schema=SimpleNamespace(schema_str='"string"'))

    class FakeSerializer:
        def __init__(self, sr, schema_str, conf):
            serializer_conf.update(conf)

        def __call__(self, obj, ctx):
            field = "value" if ctx.field == MessageField.VALUE else "key"
            return (f"{ctx.topic}-{field}", obj)

    monkeypatch.setattr(kafka_io, "Producer", FakeProducer)
    monkeypatch.setattr(kafka_io, "SchemaRegistryClient", FakeSchemaRegistry)
    monkeypatch.setattr(kafka_io, "AvroSerializer", FakeSerializer)
    card = {
        "AIOPS_KAFKA_BOOTSTRAP": "SASL_SSL://pkc-1.example:9092",
        "AIOPS_SCHEMA_REGISTRY_URL": "https://psrc-1.example",
        "AIOPS_SR_API_KEY": "SRKEY",
        "AIOPS_SR_API_SECRET": "SRSEC",
        "AIOPS_KAFKA_API_KEY": "KKEY",
        "AIOPS_KAFKA_API_SECRET": "KSEC",
    }
    return kafka_io.KafkaSink(card), produced, serializer_conf


def test_kafka_sink_produces_tickets_and_a_high_ones_answer_key_keyed_by_raw_strings(monkeypatch):
    # D-068: no key schemas. A ticket is keyed by its service name, like service_metrics; its
    # answer-key record by its trace id, the ticket id. Both value schemas are looked up, never
    # registered. D-076: a LOW ticket has no answer-key record.
    from datagen.tickets import NewTicket

    sink, produced, serializer_conf = _kafka_sink(monkeypatch)
    high = {"event_time": 1_800_000_005_000, "ticket_id": "INC0041872", "source": "SERVICENOW",
            "service_name": "checkout", "priority": "P1", "subject": "s", "description": "d"}  # fmt: skip
    low = {**high, "ticket_id": "ZD-48215", "source": "ZENDESK"}
    sink.emit_tickets([NewTicket(high, "HIGH", "SCALE_OUT"), NewTicket(low, "LOW", None)])
    key = NewTicket(high, "HIGH", "SCALE_OUT").answer_key
    assert (key["trace_id"], key["anomaly_type"]) == ("INC0041872", "HIGH_TICKET")
    assert produced == [
        ("support_tickets", b"checkout", ("support_tickets-value", high), 1_800_000_005_000),
        ("answer_key", b"INC0041872", ("answer_key-value", key), 1_800_000_005_000),
        ("support_tickets", b"checkout", ("support_tickets-value", low), 1_800_000_005_000),
        "poll",
    ]
    assert serializer_conf["auto.register.schemas"] is False


def test_kafka_sink_produces_findings_and_a_critical_ones_answer_key_keyed_by_raw_strings(monkeypatch):
    # D-070: no key schemas. A finding is keyed by its repository, as support_tickets is by its
    # service; its answer-key record by its trace id, the finding id. Both value schemas are
    # looked up. D-076: a finding that isn't critical has no answer-key record.
    from datagen.findings import NewFinding

    sink, produced, serializer_conf = _kafka_sink(monkeypatch)
    critical = {"event_time": 1_800_000_005_000, "finding_id": "SCAN-000007", "repository": "payments",
                "cve_id": "CVE-2026-44052", "package": "pyyaml", "installed_version": "5.3.1",
                "fixed_version": "5.4.1", "cvss_score": 9.7, "finding": "f"}  # fmt: skip
    ordinary = {**critical, "finding_id": "SCAN-000008", "cvss_score": 5.1}
    sink.emit_findings([NewFinding(critical, "DISMISS"), NewFinding(ordinary, None)])
    key = NewFinding(critical, "DISMISS").answer_key
    assert (key["trace_id"], key["service_name"], key["anomaly_type"]) == (
        "SCAN-000007", "code-security", "CRITICAL_FINDING")
    assert produced == [
        ("cve_scans", b"payments", ("cve_scans-value", critical), 1_800_000_005_000),
        ("answer_key", b"SCAN-000007", ("answer_key-value", key), 1_800_000_005_000),
        ("cve_scans", b"payments", ("cve_scans-value", ordinary), 1_800_000_005_000),
        "poll",
    ]
    assert serializer_conf["auto.register.schemas"] is False


def test_kafka_sink_says_on_stderr_when_a_record_is_not_delivered(monkeypatch, capsys):
    # D-110: a refused or timed-out record used to vanish without a word. The producer's
    # delivery callback reports a failure and stays quiet on success.
    from datagen import kafka_io

    sink, _, _ = _kafka_sink(monkeypatch)
    callback = sink._producer.conf["on_delivery"]
    assert callback is kafka_io.report_failed_delivery
    msg = SimpleNamespace(topic=lambda: "answer_key")
    callback(None, msg)
    assert capsys.readouterr().err == ""
    callback("Local: Message timed out", msg)
    assert capsys.readouterr().err == "data-gen: record not delivered to answer_key: Local: Message timed out\n"


@pytest.mark.parametrize(("queued", "line"), [(0, ""), (3, "3 record(s) were still queued at exit")])
def test_kafka_sink_close_flushes_and_says_what_never_left(monkeypatch, capsys, queued, line):
    # D-110: the last flush waits longer than a tick's, and names what it could not send.
    sink, produced, _ = _kafka_sink(monkeypatch)
    sink._producer.queued = queued
    sink.close()
    assert produced == [("flush", 30)]
    err = capsys.readouterr().err
    assert (line in err) if line else err == ""


def test_kafka_sink_produces_metrics_deployments_and_incidents_at_their_event_time(monkeypatch):
    # service_metrics is keyed by the raw service name, an incident's answer-key record by its
    # raw trace id (D-076), and service_deployments by the service name encoded against its
    # registered key subject (a primitive one here).
    sink, produced, _ = _kafka_sink(monkeypatch)
    metrics = [{"event_time": 1_800_000_001_000, "service_name": "payments", "traffic_count": 50,
                "latency_ms": 35.0, "error_count": 0},
               {"event_time": 1_800_000_001_000, "service_name": "web-gateway", "traffic_count": 80,
                "latency_ms": 20.0, "error_count": 3}]  # fmt: skip
    deployment = {"event_time": 1_800_000_002_000, "service_name": "web-gateway", "version": "2.9.5",
                  "previous_version": "2.9.4", "deployed_at": 1_800_000_002_000, "last_change": "DEPLOY"}  # fmt: skip
    incident = {"event_time": 1_800_000_003_000, "trace_id": "INC0001", "service_name": "payments",
                "anomaly_type": "UPSTREAM_DROP"}  # fmt: skip
    sink.emit_metrics(metrics)
    sink.emit_deployments([deployment])
    sink.emit_incident(incident)
    assert produced == [
        ("service_metrics", b"payments", ("service_metrics-value", metrics[0]), 1_800_000_001_000),
        ("service_metrics", b"web-gateway", ("service_metrics-value", metrics[1]), 1_800_000_001_000),
        "poll",
        ("service_deployments", ("service_deployments-key", "web-gateway"),
         ("service_deployments-value", deployment), 1_800_000_002_000),
        "poll",
        ("answer_key", b"INC0001", ("answer_key-value", incident), 1_800_000_003_000),
        "poll",
    ]


def _card():
    return {
        "AIOPS_RTCE_MCP_ENDPOINT": (
            "https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/"
            "organizations/org-1/environments/env-1/kafka-clusters/lkc-1"
        ),
        "AIOPS_ENVIRONMENT_ID": "env-1",
        "AIOPS_CLUSTER_ID": "lkc-1",
        "AIOPS_RTCE_API_KEY": "GKEY",
        "AIOPS_RTCE_API_SECRET": "GSEC",
    }


def test_lightning_command_uses_query_v1_and_service_health():
    cmd = lightning_command(_card())
    assert "https://sql.us-east-1.aws.confluent.cloud/query/v1" in cmd
    assert "/query/v1alpha1" not in cmd  # D-008: current docs use /query/v1
    assert "service_health" in cmd
    assert '"catalog_name": "env-1"' in cmd
    assert '"database_name": "lkc-1"' in cmd
    assert f"Authorization: Basic {basic_token('GKEY', 'GSEC')}" in cmd


def test_lightning_query_has_no_aggregate_or_join():
    # Lightning SQL supports only SELECT/WHERE/ORDER BY/LIMIT (D-008 research).
    lowered = LIGHTNING_QUERY.lower()
    for banned in (" group by ", " join ", "count(", "sum(", "avg("):
        assert banned not in lowered


def test_lightning_rejects_bad_endpoint():
    with pytest.raises(ValueError):
        lightning_command({"AIOPS_RTCE_MCP_ENDPOINT": "https://example.com/not-rtce"})


def test_every_lightning_example_stays_within_the_supported_subset():
    """Lightning SQL has no aggregates, GROUP BY or joins (D-008)."""
    for table, query in LIGHTNING_QUERIES.items():
        lowered = query.lower()
        assert f"from {table}" in lowered
        assert " join " not in lowered and "group by" not in lowered
        assert "count(" not in lowered and "max(" not in lowered


def test_the_decisions_example_answers_the_walkthrough_question():
    """Brief section 8, step 7: the most recent decision, with reasoning. payments_decisions holds
    the health agent's decisions alone (D-091), so it needs no WHERE on the trigger."""
    query = LIGHTNING_QUERIES["payments_decisions"]
    assert "from payments_decisions order by window_end desc limit 1" in query.lower()
    assert "reason" in query and "where" not in query.lower()


def test_lightning_command_can_target_the_decisions_table():
    cmd = lightning_command(_card(), "payments_decisions")
    assert "payments_decisions" in cmd and "/query/v1" in cmd


def test_the_code_security_decisions_example_lists_the_latest_patches_with_their_commits():
    """D-070: Terraform turns RTCE on for code_security_decisions, so it gets an example too: the
    latest patched decisions, those with a commit (D-094), in plain SELECT/WHERE/ORDER BY/LIMIT."""
    query = LIGHTNING_QUERIES["code_security_decisions"]
    lowered = query.lower()
    assert lowered.startswith("select ")
    assert "where commit_sha is not null" in lowered
    assert "commit_sha" in query and "repository" in query and "cve_id" in query
    assert "order by event_time desc limit " in lowered


def test_lightning_command_can_target_code_security_decisions():
    cmd = lightning_command(_card(), "code_security_decisions")
    assert "FROM code_security_decisions" in cmd and "/query/v1" in cmd
