"""`uv run reset` (D-071): which statements it deletes, that nothing is dropped or emptied until
they are gone, that the decision topics get a tombstone per live key instead of being emptied
(D-076), that a missing intermediate topic is skipped (D-090), and that the source topics, ops-sim
and its state are never touched, nor the platform's progress INSERT and its table (D-076).
`--use-case` only tombstones one use case's decisions, which for web-gateway and payments are
their own keys in remediation_decisions (D-079, D-090). `--topics` and `--prefix` empty a team's
own topics and refuse the platform's, the internal ones and the decision tables (D-090). Driven
through `main(argv)`, or `tombstone_topics` directly, against a fake Flink session, a fake Kafka
and an in-memory Schema Registry (the `install_fakes` fixture in tests/conftest.py), so no network
is involved."""

import json
import re
from datetime import datetime
from pathlib import Path

import pytest
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from opsgen.state import state_path
from scripts import reset
from scripts.common import topics
from scripts.common.topics import (
    DECISION_TOPICS,
    HACKATHON_READY_TOPIC,
    INTERMEDIATE_TOPICS,
    PROGRESS_TOPIC,
    SOURCE_TOPICS,
    tombstone_topics,
)
from scripts.reset import OUTPUT_TOPICS, is_target, uses_lab_object, writes_output_table

ROOT = Path(__file__).resolve().parents[1]


def statement(name: str, sql: str, phase: str = "RUNNING") -> dict:
    return {"name": name, "sql": sql, "phase": phase}


HEALTH = "INSERT INTO `service_health`\nWITH enriched AS (SELECT 1) SELECT * FROM enriched;"
ERRORS = "INSERT INTO `service_error_rate`\nWITH enriched AS (SELECT 1) SELECT * FROM enriched;"  # lab 2.2, D-067
AGENT = "INSERT INTO `remediation_decisions` SELECT 1;"
# Section 5 (D-068, D-089): the two classifier lanes, the router, a statement set that names no
# agent, and the responder, which writes its own ticket_decisions (D-073).
P1_LANE = "-- 5.1.2\nINSERT INTO `ticket_verdicts` SELECT 1;"
NON_P1_LANE = "-- 5.1.3\nINSERT INTO `ticket_verdicts` SELECT 1;"
ROUTER = (ROOT / "sql/checkout/5.2_ticket_triage_and_backlog.sql").read_text()  # the file, as pasted
RESPONDER = "-- 5.3.1\nINSERT INTO `ticket_decisions` SELECT 1;"
# Section 6 (D-070): the critical filter and the security agent, which writes its own table, and
# before the filter the deduplication into cve_findings (D-088).
FINDINGS_DEDUP = (
    "INSERT INTO `cve_findings`\nSELECT `event_time` FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY `repository`, "
    "`cve_id`, `package` ORDER BY `event_time` ASC) AS `rn` FROM `cve_scans`)\nWHERE `rn` = 1;"
)
CRITICAL_FILTER = "INSERT INTO `critical_cves`\nSELECT `event_time` FROM `cve_findings`\nWHERE `cvss_score` >= 9.0;"
SECURITY = "-- 6.4\nINSERT INTO `patch_decisions`\nSELECT 1;"
# What uses a lab object without writing an output table.
CREATE_RELEASE = "CREATE AGENT `release_agent`\nUSING MODEL `m`\nUSING PROMPT 'Answer -- briefly';"
AGENT_PROBE = "SELECT * FROM `service_health`, LATERAL TABLE(AI_RUN_AGENT('health_agent', 'hi', 1));"
CREATE_TOOL = "CREATE TOOL `patch_agent_tool`\nUSING CONNECTION `patch_agent_connection`;"

DROPS = [
    "DROP AGENT IF EXISTS `release_agent`;",
    "DROP AGENT IF EXISTS `health_agent`;",
    "DROP AGENT IF EXISTS `p1_ticket_classifier`;",
    "DROP AGENT IF EXISTS `ticket_responder`;",
    "DROP AGENT IF EXISTS `non_p1_ticket_classifier`;",
    "DROP AGENT IF EXISTS `security_agent`;",
    "DROP TOOL IF EXISTS `patch_agent_tool`;",
    "DROP CONNECTION IF EXISTS `patch_agent_connection`;",
]


def test_the_output_topics_are_the_ten_the_labs_write():
    assert OUTPUT_TOPICS == (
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


def test_the_decision_topics_are_the_three_upsert_tables_and_the_other_seven_are_emptied():
    # D-076: the decision tables are keyed upsert tables, so reset tombstones them; the other seven
    # output topics, the intermediate ones (D-090), are append tables, emptied with delete-records.
    assert DECISION_TOPICS == ("remediation_decisions", "ticket_decisions", "patch_decisions")
    assert set(DECISION_TOPICS) < set(OUTPUT_TOPICS)
    assert (
        INTERMEDIATE_TOPICS
        == tuple(t for t in OUTPUT_TOPICS if t not in DECISION_TOPICS)
        == (
            "service_error_rate",
            "service_health",
            "ticket_verdicts",
            "ticket_triage",
            "ticket_backlog",
            "cve_findings",
            "critical_cves",
        )
    )


# --- the matcher: what counts as "writes an output table" --------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO service_health SELECT 1",
        "INSERT INTO `service_health` SELECT 1",
        "INSERT INTO remediation_decisions SELECT 1",
        "insert into SERVICE_HEALTH select 1",
        "INSERT  INTO\n  `service_health`\nSELECT 1",
        "INSERT INTO `my-env`.`my-cluster`.`service_health` SELECT 1",
        "INSERT INTO my_env.my_cluster.remediation_decisions SELECT 1",
        "INSERT INTO `env` . `cluster` . `service_health` SELECT 1",
        "INSERT INTO `service_health`(a, b) SELECT 1, 2",
        "INSERT INTO service_health;",
        "-- 2.5 pasted from the file\n-- more comments\nINSERT INTO `service_health` SELECT 1",
        "/* a block\n   comment */\nINSERT INTO service_health SELECT 1",
        "-- c\n/* d */\n-- e\n  INSERT INTO remediation_decisions SELECT 1",
        "  \n INSERT INTO service_health SELECT 1",
        "INSERT INTO `service_error_rate` SELECT 1",
        "INSERT INTO `ticket_verdicts` SELECT * FROM `support_tickets`",
        "-- 5.2\nINSERT INTO my_env.my_cluster.ticket_triage SELECT 1",
        # A statement set (D-089): matched by the INSERTs inside it, however it is written.
        ROUTER,
        ROUTER[ROUTER.index("EXECUTE STATEMENT SET\nBEGIN") :],
        "execute statement set begin insert into TICKET_BACKLOG select 1; end;",
        "EXECUTE STATEMENT SET\nBEGIN\n  INSERT INTO other_table SELECT 1;\n"
        "  INSERT INTO `env`.`c`.`ticket_triage` SELECT 1;\nEND;",
        "-- the router\n/* both legs */ EXECUTE  STATEMENT\n SET BEGIN -- the first\n"
        " INSERT INTO ticket_triage SELECT 1; END;",
        "INSERT INTO `cve_findings` SELECT * FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY `event_time`) AS rn FROM t)",
        "INSERT INTO `critical_cves` SELECT * FROM `cve_findings` WHERE `cvss_score` >= 9.0",
        "-- 6.4\nINSERT INTO my_env.my_cluster.patch_decisions SELECT 1",
    ],
)
def test_matches_every_way_of_writing_an_insert_into_an_output_table(sql):
    assert writes_output_table(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO service_health_other SELECT 1",
        "INSERT INTO `service_health_backup` SELECT 1",
        "INSERT INTO my_service_health SELECT 1",
        "SELECT * FROM service_health",
        "SELECT * FROM `service_health` WHERE service_name = 'checkout'",
        "INSERT INTO other_table SELECT * FROM service_health",
        "INSERT INTO `service_health`.`other` SELECT 1",
        "DROP TABLE service_health",
        "CREATE AGENT `release_agent` USING MODEL m",
        "-- INSERT INTO service_health\nSELECT 1",
        "/* INSERT INTO service_health */ SELECT 1",
        "",
        "SELECT * FROM `ticket_verdicts`",
        "INSERT INTO p1_tickets SELECT 1",  # gone since D-089: no lab writes it
        "EXECUTE STATEMENT SET BEGIN INSERT INTO other_table SELECT 1; INSERT INTO progress SELECT 1; END;",
        "EXECUTE STATEMENT SET BEGIN INSERT INTO other_table SELECT 'x; INSERT INTO ticket_triage'; END;",
        "-- EXECUTE STATEMENT SET BEGIN INSERT INTO ticket_triage SELECT 1; END;\nSELECT 1",
        "SELECT 1; INSERT INTO ticket_triage SELECT 1",  # one statement, a SELECT: no statement set
        "INSERT INTO support_tickets SELECT 1",  # a source table: the generator's, not a lab's
        "INSERT INTO answer_key SELECT 1",  # the generator's too (D-076)
        "SELECT * FROM `critical_cves`",
        "SELECT * FROM `cve_findings`",
        "INSERT INTO cve_scans SELECT 1",  # the generator's, like support_tickets
        "INSERT INTO `patch_decisions_backup` SELECT 1",
        "INSERT INTO progress SELECT 1",  # the platform's running score (D-076)
        "INSERT INTO `my-env`.`my-cluster`.`progress` SELECT 1",
    ],
)
def test_ignores_everything_else(sql):
    assert not writes_output_table(sql)


# --- the matcher: what counts as "uses a lab object" -------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        CREATE_RELEASE,
        AGENT_PROBE,
        CREATE_TOOL,
        "CREATE CONNECTION patch_agent_connection WITH ('type' = 'a2a');",
        "CREATE AGENT `security_agent` USING MODEL m USING TOOLS `patch_agent_tool`;",
        "select * from lateral table(ai_run_agent('P1_TICKET_CLASSIFIER', 'x', 1))",
        "SELECT * FROM t, LATERAL TABLE(AI_RUN_AGENT('non_p1_ticket_classifier', 'x', 1))",
        "SELECT * FROM t, LATERAL TABLE(AI_RUN_AGENT(`ticket_responder`, 'x', 1))",
        "-- a comment first\nSELECT AI_RUN_AGENT('release_agent', 'x', 1)",
        "SELECT AI_RUN_AGENT('release_agent', 'a -- not a comment', 1)",
    ],
)
def test_matches_every_statement_that_names_a_lab_object(sql):
    assert uses_lab_object(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM `service_health`",
        "-- uses release_agent later\nSELECT 1",
        "/* health_agent */ SELECT 1",
        "SELECT 1 /* patch_agent_tool\n spans lines */",
        "SELECT 1 -- security_agent",
        "CREATE AGENT `my_release_agent` USING MODEL m",
        "CREATE AGENT `release_agent_v2` USING MODEL m",
        "SELECT AI_RUN_AGENT('patch_agent', 'x', 1)",
        "SELECT AI_RUN_AGENT('ticket_classifier', 'x', 1)",  # D-089 renamed it p1_ticket_classifier
        "",
        # The platform team's DDL names agents in COMMENT clauses (sink_remediation_decisions.sql):
        # deleting its CREATE TABLE statement would take a Terraform resource away (D-050).
        "CREATE TABLE IF NOT EXISTS `remediation_decisions` (\n"
        "  `agent_name` STRING NOT NULL COMMENT 'release_agent or health_agent',\n"
        "  `reason` STRING COMMENT 'The agent''s explanation, never the ticket_responder''s'\n"
        ") COMMENT 'written by security_agent too';",
    ],
)
def test_ignores_comment_mentions_and_other_names(sql):
    assert not uses_lab_object(sql)


@pytest.mark.parametrize("table", ["remediation_decisions", "ticket_decisions", "progress"])
def test_the_platform_team_ddl_is_not_a_target(table):
    (ddl,) = (ROOT / "sql").rglob(f"sink_{table}.sql")
    assert not is_target(ddl.read_text())


def test_the_router_is_matched_by_its_inserts_though_it_names_no_agent():
    """D-089, spec decision 32: lab 5.2's router starts with EXECUTE STATEMENT SET and names no
    agent, so only its INSERTs into ticket_triage and ticket_backlog make it a target."""
    assert ROUTER.lstrip().startswith("--") and "\nEXECUTE STATEMENT SET\nBEGIN\n" in ROUTER
    assert not uses_lab_object(ROUTER)
    assert reset._insert_targets(ROUTER) == ["ticket_triage", "ticket_backlog"]
    assert writes_output_table(ROUTER, ("ticket_triage",)) and writes_output_table(ROUTER, ("ticket_backlog",))
    assert is_target(ROUTER)


PROGRESS_INSERT = (ROOT / "sql/insert_progress.sql").read_text()


@pytest.mark.parametrize(
    "sql",
    [PROGRESS_INSERT, PROGRESS_INSERT[PROGRESS_INSERT.index("INSERT INTO") :]],
    ids=["the file", "the statement Terraform runs"],
)
def test_the_progress_insert_is_not_a_target(sql):
    """D-076: Terraform runs it in every environment, and it retracts tombstoned decisions by
    itself. Neither matcher may pick it: it writes progress, not an output table, and it names
    no agent, tool or connection, not even in a string, which `uses_lab_object` counts."""
    assert not writes_output_table(sql)
    assert not uses_lab_object(sql)
    assert not is_target(sql)


def test_progress_is_in_none_of_the_topic_sets_reset_touches():
    # reset matches INSERTs into OUTPUT_TOPICS, tombstones DECISION_TOPICS and empties
    # INTERMEDIATE_TOPICS; the source topics are ops-sim's.
    assert PROGRESS_TOPIC == "progress"
    for topics_ in (OUTPUT_TOPICS, DECISION_TOPICS, INTERMEDIATE_TOPICS, SOURCE_TOPICS):
        assert PROGRESS_TOPIC not in topics_


def test_a_comment_clause_does_not_hide_a_real_use():
    assert uses_lab_object(
        "CREATE TABLE t (a STRING COMMENT 'release_agent') AS SELECT * FROM s, "
        "LATERAL TABLE(AI_RUN_AGENT('health_agent', 'x', 1))"
    )


# --- tombstone_topics: the decision topics are upsert tables (D-076) -----------------


@pytest.fixture
def h(install_fakes):
    return install_fakes(reset, topics=DECISION_TOPICS)


def tombstone(*names: str) -> list[str]:
    return tombstone_topics({}, names or DECISION_TOPICS, "Deleting every decision with a tombstone...")


def test_tombstones_every_key_whose_latest_record_is_live(h, capsys):
    h.kafka.add("ticket_decisions", b"a", b"first")
    h.kafka.add("ticket_decisions", b"b", b"first")
    h.kafka.add("ticket_decisions", b"a", b"rewritten")  # a second run overwrote it: still one key
    h.kafka.add("ticket_decisions", b"c", b"first", partition=1)
    assert tombstone("ticket_decisions") == []
    assert sorted(h.kafka.produced) == [
        ("ticket_decisions", 0, b"a", None),
        ("ticket_decisions", 0, b"b", None),
        ("ticket_decisions", 1, b"c", None),
    ]
    assert "  Topic ticket_decisions: 3 key(s) tombstoned\n" in capsys.readouterr().out
    assert [c.closed for c in h.kafka.consumers] == [True]


def test_skips_a_key_whose_latest_record_is_already_a_tombstone(h, capsys):
    h.kafka.add("patch_decisions", b"gone", b"decision")
    h.kafka.add("patch_decisions", b"gone", None)
    h.kafka.add("patch_decisions", b"back", None)
    h.kafka.add("patch_decisions", b"back", b"replayed")  # decided again after a reset: live
    h.kafka.add("patch_decisions", None, b"keyless")  # older than the upsert tables: no key to delete
    assert tombstone("patch_decisions") == []
    assert h.kafka.produced == [("patch_decisions", 0, b"back", None)]
    assert "  Topic patch_decisions: 1 key(s) tombstoned, 1 already were\n" in capsys.readouterr().out


def test_a_second_reset_in_a_row_tombstones_nothing(h, capsys):
    h.kafka.add("remediation_decisions", b"k", b"decision")
    assert tombstone("remediation_decisions") == []
    assert tombstone("remediation_decisions") == []  # it reads the first run's tombstone back
    assert h.kafka.produced == [("remediation_decisions", 0, b"k", None)]
    assert "  Topic remediation_decisions: 0 key(s) tombstoned, 1 already were\n" in capsys.readouterr().out


def test_copies_the_raw_key_bytes_into_the_partition_they_came_from(h):
    # An Avro key as Flink writes it: the magic byte, the schema id, then window_end and
    # service_name. It is copied as it is, never decoded or serialized again, and goes back to its
    # own partition, whichever partitioner wrote it.
    key = b"\x00\x00\x01\x86\xa1\xd2\x8f\xe9\xa8\xc6\x65\x16web-gateway"
    h.kafka.add("remediation_decisions", key, b"decision", partition=1)
    assert tombstone("remediation_decisions") == []
    assert h.kafka.produced == [("remediation_decisions", 1, key, None)]


@pytest.mark.parametrize("failure", ["delivery report", "still queued"])
def test_a_tombstone_that_is_not_delivered_is_a_problem(h, capsys, failure):
    from confluent_kafka import KafkaError

    h.kafka.add("ticket_decisions", b"a", b"decision")
    h.kafka.add("ticket_decisions", b"b", b"decision")
    if failure == "delivery report":
        h.kafka.delivery_error = KafkaError(KafkaError._MSG_TIMED_OUT)
    else:
        h.kafka.undelivered = 1
    assert tombstone("ticket_decisions", "patch_decisions") == ["could not tombstone every key of ticket_decisions"]
    out = capsys.readouterr().out
    if failure == "delivery report":
        assert "  Topic ticket_decisions: 2 of 2 tombstone(s) not delivered (" in out and "Message timed out" in out
    else:
        assert "  Topic ticket_decisions: 1 of 2 tombstone(s) not delivered (still queued after 30 s)" in out
    # The next topic is still done, and a tombstone still queued from ticket_decisions does not
    # count against it.
    assert "  Topic patch_decisions: 0 key(s) tombstoned" in out


def test_a_missing_topic_is_a_problem_and_the_others_are_still_tombstoned(install_fakes, capsys):
    h = install_fakes(reset, topics=("remediation_decisions", "patch_decisions"))
    h.kafka.add("patch_decisions", b"k", b"decision")
    assert tombstone() == ["topic ticket_decisions is missing"]
    assert "  Topic ticket_decisions: MISSING — ask your platform team to re-apply" in capsys.readouterr().out
    assert h.kafka.produced == [("patch_decisions", 0, b"k", None)]


def test_a_transaction_marker_at_the_end_does_not_stall_the_read(h):
    # The partition's last offset is a commit or abort marker, which no consumer gets as a record:
    # the partition-EOF event ends the read instead.
    h.kafka.add("ticket_decisions", b"k", b"decision")
    h.kafka.add_marker("ticket_decisions")
    assert tombstone("ticket_decisions") == []
    assert h.kafka.produced == [("ticket_decisions", 0, b"k", None)]


def test_a_read_that_never_reaches_the_end_is_a_problem_and_tombstones_nothing(h, monkeypatch, capsys):
    # A key the read missed could be live; `reset` run again starts over and skips what is done.
    monkeypatch.setattr(topics, "TOMBSTONE_READ_SECONDS", 0.05)
    h.kafka.eof = False
    h.kafka.add("ticket_decisions", b"k", b"decision")
    h.kafka.add_marker("ticket_decisions")
    assert tombstone("ticket_decisions") == ["could not read ticket_decisions to its end"]
    assert h.kafka.produced == []
    assert "  Topic ticket_decisions: not read to its end within 0 s, so nothing was tombstoned" in (
        capsys.readouterr().out
    )


def test_the_consumer_reads_uncommitted_with_a_fresh_group_and_the_admin_clients_credentials(monkeypatch):
    import confluent_kafka
    import confluent_kafka.admin

    configs: dict[str, list[dict]] = {"admin": [], "consumer": [], "producer": []}
    monkeypatch.setattr(confluent_kafka.admin, "AdminClient", configs["admin"].append)
    monkeypatch.setattr(confluent_kafka, "Consumer", configs["consumer"].append)
    monkeypatch.setattr(confluent_kafka, "Producer", configs["producer"].append)
    card = {
        "AIOPS_KAFKA_BOOTSTRAP": "SASL_SSL://pkc-1.example:9092",
        "AIOPS_KAFKA_API_KEY": "key",
        "AIOPS_KAFKA_API_SECRET": "secret",
    }
    topics.kafka_admin(card)
    topics.kafka_producer(card)
    topics.kafka_consumer(card)
    topics.kafka_consumer(card)
    [admin] = configs["admin"]
    assert admin["bootstrap.servers"] == "pkc-1.example:9092" and admin["sasl.username"] == "key"
    assert configs["producer"] == [admin]
    first, second = configs["consumer"]
    assert {k: first[k] for k in admin} == admin
    # A statement reset has just deleted can leave a transaction open: a read-committed consumer
    # would wait at the last stable offset until it timed out.
    assert first["isolation.level"] == "read_uncommitted"
    assert first["enable.auto.commit"] is False
    assert first["enable.partition.eof"] is True  # the end can be a transaction marker
    assert first["group.id"].startswith("aiops-reset-") and second["group.id"] != first["group.id"]


# --- the command ----------------------------------------------------------------------


@pytest.fixture
def run(install_fakes, monkeypatch):
    monkeypatch.setattr(reset, "WAIT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(reset, "POLL_SECONDS", 0.01)

    def go(
        *,
        statements=(),
        stuck=(),
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS),
        records=None,
        use_case=None,
        registry=None,
        shared=False,
        args=(),
    ):
        h = install_fakes(
            reset, statements=list(statements), stuck=stuck, topics=topics, records=records, registry=registry
        )
        if shared:  # the line a shared environment's deploy ends the card with (D-079)
            Path(h.card).write_text(Path(h.card).read_text() + "AIOPS_SHARED_ENV=1\n")
        reset.main(["--creds", h.card, *(["--use-case", use_case] if use_case else []), *args])
        return h

    return go


def deleted(h) -> set[str]:
    return {name for kind, name in h.events if kind == "deleted"}


def test_deletes_the_output_inserts_and_whatever_uses_a_lab_object_but_not_other_statements(run):
    h = run(
        statements=[
            statement("errors", ERRORS),
            statement("health", HEALTH),
            statement("release", "-- release\n" + AGENT),
            statement("health-agent", AGENT.lower()),
            statement("create-release", CREATE_RELEASE, phase="COMPLETED"),
            statement("probe", AGENT_PROBE),
            statement("create-tool", CREATE_TOOL, phase="COMPLETED"),
            statement("my-exploration", "SELECT * FROM `service_health` LIMIT 5"),
            statement("other-insert", "INSERT INTO other_table SELECT * FROM service_health"),
            statement("answer-key-watch", "SELECT * FROM answer_key"),
        ],
    )
    assert deleted(h) == {"errors", "health", "release", "health-agent", "create-release", "probe", "create-tool"}
    assert set(h.session.statements) == {"my-exploration", "other-insert", "answer-key-watch"}


def test_deletes_the_section_5_and_6_inserts_too(run):
    # D-068, D-070, D-073 and D-089: the two classifier lanes, the router, the responder, the
    # critical filter and the security agent each write their own table, and so does 6.1's
    # deduplication (D-088).
    h = run(
        statements=[
            statement("p1-lane", P1_LANE),
            statement("router", ROUTER),
            statement("responder", RESPONDER),
            statement("non-p1-lane", NON_P1_LANE),
            statement("findings-dedup", FINDINGS_DEDUP),
            statement("critical-filter", CRITICAL_FILTER),
            statement("security", SECURITY),
            statement("tickets-watch", "SELECT * FROM `support_tickets` WHERE `priority` = 'P1'"),
            statement("scans-watch", "SELECT * FROM `cve_scans` WHERE `cvss_score` >= 9.0"),
        ],
    )
    assert deleted(h) == {
        "p1-lane",
        "router",
        "responder",
        "non-p1-lane",
        "findings-dedup",
        "critical-filter",
        "security",
    }
    assert set(h.session.statements) == {"tickets-watch", "scans-watch"}


def test_deletes_statements_that_have_already_finished_too(run):
    # Their old copies would otherwise pile up in the statement list, one per iteration.
    h = run(
        statements=[
            statement("done", HEALTH, phase="COMPLETED"),
            statement("failed", AGENT, phase="FAILED"),
            statement("stopped", HEALTH, phase="STOPPED"),
            statement("live", HEALTH, phase="DEGRADED"),
            statement("old-select", "SELECT 1", phase="COMPLETED"),
        ],
    )
    assert deleted(h) == {"done", "failed", "stopped", "live"}
    assert set(h.session.statements) == {"old-select"}


def test_names_all_ten_tables_when_it_deletes(run, capsys):
    run(statements=[statement("security", SECURITY)])
    out = capsys.readouterr().out
    assert (
        "write service_error_rate, service_health, remediation_decisions, ticket_verdicts, ticket_triage, "
        "ticket_backlog, ticket_decisions, cve_findings, critical_cves or patch_decisions, or use a lab agent, "
        "tool or connection:" in out
    )


def test_deletes_then_drops_then_tombstones_the_decisions_then_empties_the_other_output_topics(run):
    # One live decision in each decision topic: each gets its tombstone, and no decision topic is
    # emptied, since delete-records would leave Flink's state downstream as it was (D-076).
    live = {topic: [(f"{topic}-key".encode(), b"decision")] for topic in DECISION_TOPICS}
    h = run(statements=[statement("health", HEALTH), statement("agent", AGENT)], records=live)
    assert h.session.submitted == DROPS
    assert not any("TABLE" in sql for sql in h.session.submitted)  # the tables are the platform team's
    assert [(topic, key, value) for topic, _, key, value in h.kafka.produced] == [
        (topic, f"{topic}-key".encode(), None) for topic in DECISION_TOPICS
    ]
    assert sorted(h.admin.emptied) == sorted(INTERMEDIATE_TOPICS)
    assert [kind for kind, _ in h.events] == [
        "deleted",
        "deleted",
        *["tombstoned"] * len(DECISION_TOPICS),
        *["emptied"] * len(INTERMEDIATE_TOPICS),
    ]


def test_calls_each_helper_with_its_own_topics(install_fakes, monkeypatch):
    calls = []
    monkeypatch.setattr(reset, "tombstone_topics", lambda card, ts, heading: calls.append(("tombstone", ts)) or [])
    monkeypatch.setattr(
        reset, "empty_topics", lambda card, ts, heading, skip_missing: calls.append(("empty", ts, skip_missing)) or []
    )
    h = install_fakes(reset, topics=OUTPUT_TOPICS)
    reset.main(["--creds", h.card])
    # Only demo/ creates the intermediate topics (D-090): a missing one is skipped.
    assert calls == [("tombstone", DECISION_TOPICS), ("empty", INTERMEDIATE_TOPICS, INTERMEDIATE_TOPICS)]


def test_leaves_the_progress_insert_running_and_its_topic_alone(run):
    # D-076: the decisions it counted are tombstoned, so its counts come down by themselves.
    h = run(
        statements=[statement("insert-progress", PROGRESS_INSERT), statement("health", HEALTH)],
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC),
        records={PROGRESS_TOPIC: [(b"web-gateway", b"score")]},
    )
    assert deleted(h) == {"health"}
    assert "insert-progress" in h.session.statements
    assert PROGRESS_TOPIC not in h.admin.emptied
    assert all(topic != PROGRESS_TOPIC for topic, *_ in h.kafka.produced)


def test_never_empties_or_tombstones_a_source_topic(run):
    h = run(statements=[statement("health", HEALTH)], records={"answer_key": [(b"INC0042", b"incident")]})
    assert not set(h.admin.emptied) & set(SOURCE_TOPICS)
    assert h.kafka.produced == []


def test_a_tombstone_that_is_not_delivered_is_a_problem_and_exits_nonzero(install_fakes, capsys):
    h = install_fakes(reset, topics=OUTPUT_TOPICS, records={"ticket_decisions": [(b"k", b"v")]})
    h.kafka.undelivered = 1
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card])
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "reset finished with problems: could not tombstone every key of ticket_decisions" in out
    assert sorted(h.admin.emptied) == sorted(INTERMEDIATE_TOPICS)  # the rest still happened
    assert "Next, run your statements again" not in out


def test_leaves_the_generator_state_alone_even_while_ops_sim_runs(install_fakes, monkeypatch, tmp_path):
    # ops-sim keeps producing into the source topics throughout the workshop; its state numbers
    # past them (D-046, D-067, D-068, D-070), so it stays, and there is no ops-sim guard.
    monkeypatch.setattr(reset, "_local_ops_sim", lambda: ["123  uv run ops-sim"], raising=False)
    path = state_path(tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{"incident_counter": 7, "next_finding_number": 124}')
    before = path.read_text()
    h = install_fakes(reset, topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS))
    reset.main(["--creds", h.card])
    assert path.read_text() == before
    assert sorted(h.admin.emptied) == sorted(INTERMEDIATE_TOPICS)


def test_a_statement_that_never_goes_away_means_nothing_is_dropped_or_emptied(install_fakes, monkeypatch, capsys):
    monkeypatch.setattr(reset, "WAIT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(reset, "POLL_SECONDS", 0.01)
    h = install_fakes(
        reset,
        statements=[statement("health", HEALTH), statement("agent", AGENT)],
        stuck=("agent",),
        topics=OUTPUT_TOPICS,
    )
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card])
    assert exit_.value.code == 1
    assert h.admin.emptied == []  # a running INSERT would write into the topic again
    assert h.session.submitted == []  # and nothing was dropped
    out = capsys.readouterr().out
    assert "Nothing was dropped or emptied" in out and "agent" in out
    assert "INSERT INTO `remediation_decisions` SELECT 1;" in out  # its SQL was still printed


def test_nothing_to_delete_still_drops_and_empties_and_exits_zero(run, capsys):
    h = run(statements=[statement("explore", "SELECT 1")])
    assert sorted(h.admin.emptied) == sorted(INTERMEDIATE_TOPICS)
    assert h.session.submitted == DROPS
    assert not any(kind == "deleted" for kind, _ in h.events)
    assert "No statement writes" in capsys.readouterr().out


@pytest.mark.parametrize("failing", ["security_agent", "patch_agent_tool"])
def test_a_drop_that_fails_is_a_problem_and_the_rest_still_happen(install_fakes, monkeypatch, capsys, failing):
    h = install_fakes(reset, topics=OUTPUT_TOPICS)

    def wait(name, timeout=180):  # that one DROP fails, every other one completes
        sql = h.session.submitted[int(name.rsplit("-", 1)[1]) - 1]
        return {"status": {"phase": "FAILED" if f"`{failing}`" in sql else "COMPLETED"}}

    monkeypatch.setattr(h.session, "wait", wait)
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card])
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert len(h.session.submitted) == 8
    assert f"  {failing}: FAILED" in out
    assert f"reset finished with problems: drop {failing}" in out
    assert sorted(h.admin.emptied) == sorted(INTERMEDIATE_TOPICS)
    assert "Next, run your statements again" not in out


def test_a_missing_topic_is_reported_and_exits_nonzero(run, capsys):
    with pytest.raises(SystemExit) as exit_:
        run(topics=("service_health",))
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "Topic remediation_decisions: MISSING" in out
    assert "Topic service_health: cleared" in out


def test_a_missing_intermediate_topic_is_skipped_without_a_word(run, capsys):
    # D-090: only demo/ creates the seven intermediate tables. A hackathon environment holds the
    # sources, the decision tables, progress and hackathon_ready.
    h = run(
        statements=[statement("health", HEALTH)],
        topics=(*SOURCE_TOPICS, *DECISION_TOPICS, PROGRESS_TOPIC, HACKATHON_READY_TOPIC, "service_health"),
    )
    assert deleted(h) == {"health"}
    assert h.admin.emptied == ["service_health"]  # the one that is there is still emptied
    out = capsys.readouterr().out
    assert "MISSING" not in out and "problems" not in out
    assert not any(f"Topic {topic}" in out for topic in INTERMEDIATE_TOPICS if topic != "service_health")
    assert "Next, run your statements again" in out


def test_prints_each_deleted_statement_then_the_drops_then_what_was_tombstoned_and_emptied(run, capsys):
    run(statements=[statement("health-1", HEALTH), statement("agent-1", AGENT)])
    out = capsys.readouterr().out
    # the SQL of every deleted statement, in full
    assert "--- health-1 ---" in out and "WITH enriched AS (SELECT 1) SELECT * FROM enriched;" in out
    assert "--- agent-1 ---" in out and AGENT in out
    positions = [
        out.index("health-1"),
        out.index("Dropping the 6 agents..."),
        out.index("  security_agent: dropped"),
        out.index("Dropping lab 6.2's tool and connection..."),
        out.index("  patch_agent_connection: dropped"),
        out.index("Deleting every decision with a tombstone"),
        out.index("Topic remediation_decisions: 0 key(s) tombstoned"),
        out.index("Topic patch_decisions: 0 key(s) tombstoned"),
        out.index("Emptying the other output topics"),
        out.index("Topic service_health: cleared"),
        out.index("Topic cve_findings: cleared"),
        out.index("Topic critical_cves: cleared"),
        out.index("Next, run your statements again"),
    ]
    assert positions == sorted(positions)


def test_the_next_steps_name_every_create_and_insert_in_lab_order(run, capsys):
    run(statements=[])
    out = capsys.readouterr().out
    tail = out[out.index("Next, run your statements again") :]
    files = (
        "2.2_service_error_rate.sql",
        "2.5_service_health.sql",
        "4.2_release_agent.sql",
        "4.2_health_agent.sql",
        "4.3_insert_release_agent.sql",
        "4.3_insert_health_agent.sql",
        "5.1.0_p1_ticket_classifier.sql",
        "5.1.1_non_p1_ticket_classifier.sql",
        "5.1.2_insert_p1_ticket_classifier.sql",
        "5.1.3_insert_non_p1_ticket_classifier.sql",
        "5.2_ticket_triage_and_backlog.sql",
        "5.3.0_ticket_responder.sql",
        "5.3.1_insert_ticket_responder.sql",
        "6.1_cve_findings_and_critical_cves.sql",
        "uv run patch-agent",
        "6.2_patch_agent_tool.sql",
        "6.3_security_agent.sql",
        "6.4_insert_security_agent.sql",
    )
    steps = [tail.index(f) for f in files]
    assert steps == sorted(steps)
    # The steps name no other file, and every one they name is in sql/: D-072 renamed two.
    named = set(re.findall(r"\b\d\.\d(?:\.\d)?_\w+\.sql\b", tail))
    assert named == {f for f in files if f.endswith(".sql")}
    assert all(any((ROOT / "sql").rglob(name)) for name in named)
    # D-071: every INSERT reads from the earliest offset, so only CREATE before INSERT matters.
    assert "earliest" in tail and "CREATE before INSERT" in tail
    assert "new\n     tunnel URL" in tail
    # D-088: 6.1 is two statements, and both run again, the deduplication first.
    assert "`INSERT INTO cve_findings`, then `INSERT INTO critical_cves`" in tail
    assert "6.4 writes FAILED for every replayed finding" in tail
    assert "24 hours" in tail and "the ops wall shows misses until they have\ncaught up" in tail
    # D-076: why the decisions were tombstoned and not emptied.
    flat = " ".join(tail.split())
    assert "remediation_decisions, ticket_decisions and patch_decisions were deleted with a tombstone per key" in flat
    assert "upsert tables, and Flink reads a tombstone as a DELETE" in flat
    assert tail.index("caught up") < tail.index("Restart the ops wall")


def test_help_explains_the_command(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--help"])
    assert exit_.value.code == 0
    out = " ".join(capsys.readouterr().out.split())  # argparse wraps to the terminal's width
    assert "service_health" in out and "remediation_decisions" in out and "ticket_decisions" in out
    assert "cve_findings" in out and "critical_cves" in out and "patch_decisions" in out
    assert "with a tombstone" in out and "empty the other seven topics" in out
    assert "source topics" in out and "ops-sim" in out
    assert "Run" in out


# --- every lab statement under sql/: the plain reset deletes them all ---------------------------

USE_CASES = ("web-gateway", "payments", "checkout", "code-security")


def _statements_in(path: Path) -> list[tuple[str, str]]:
    """(name, SQL) of each statement in a sql/ file, with the comments above it, as an attendee
    pastes it. A file holds one, named by the file, except 6.1 and 6.2: 6.1's deduplication and its
    filter (D-088), and 6.2's connection and its tool, split at the blank line after the first one's
    semicolon, are `file#1` and `file#2`. Lab 5.2's router is one statement, a statement set, though
    a blank line parts its two INSERTs (D-089)."""
    text = path.read_text()
    if re.search(r"^EXECUTE STATEMENT SET$", text, re.MULTILINE):
        return [(path.name, text)]
    parts = [
        part
        for part in re.split(r"(?<=;)\n\s*\n", text)
        if any(line.strip() and not line.lstrip().startswith("--") for line in part.splitlines())
    ]
    if len(parts) == 1:
        return [(path.name, parts[0])]
    return [(f"{path.name}#{n}", part) for n, part in enumerate(parts, 1)]


# Every lab statement under sql/, the platform's (its sixteen CREATE TABLEs and its progress INSERT
# from sql/, and its model, which only its Terraform holds), and two that no use case owns.
EVERY_STATEMENT = [
    *(s for path in sorted((ROOT / "sql").rglob("*.sql")) for s in _statements_in(path)),
    (
        "create-model",
        "CREATE MODEL IF NOT EXISTS `llm_textgen_model` INPUT (prompt STRING) OUTPUT (response STRING) "
        "WITH ('provider' = 'confluent', 'task' = 'text_generation');",
    ),
    ("unrelated-insert", "INSERT INTO other_table SELECT * FROM service_health"),
    ("decisions-of-no-agent", AGENT),  # an INSERT INTO remediation_decisions that names neither agent
]
# The lab statements of each use case, by sql/ file.
LAB_STATEMENTS = {
    "web-gateway": {"2.2_service_error_rate.sql", "4.2_release_agent.sql", "4.3_insert_release_agent.sql"},
    "payments": {"2.5_service_health.sql", "4.2_health_agent.sql", "4.3_insert_health_agent.sql"},
    "checkout": {
        "5.1.0_p1_ticket_classifier.sql",
        "5.1.1_non_p1_ticket_classifier.sql",
        "5.1.2_insert_p1_ticket_classifier.sql",
        "5.1.3_insert_non_p1_ticket_classifier.sql",
        "5.2_ticket_triage_and_backlog.sql",  # the router: by its INSERTs, since it names no agent (D-089)
        "5.3.0_ticket_responder.sql",
        "5.3.1_insert_ticket_responder.sql",
    },
    "code-security": {
        "6.1_cve_findings_and_critical_cves.sql#1",
        "6.1_cve_findings_and_critical_cves.sql#2",
        "6.2_patch_agent_tool.sql#1",
        "6.2_patch_agent_tool.sql#2",
        "6.3_security_agent.sql",
        "6.4_insert_security_agent.sql",
    },
}


def test_the_statement_list_holds_every_sql_file_and_6_1_and_6_2_as_two():
    assert {name.split("#")[0] for name, _ in EVERY_STATEMENT} >= {p.name for p in (ROOT / "sql").rglob("*.sql")}
    two = [sql for name, sql in EVERY_STATEMENT if name.startswith("6.1_")]
    assert [re.search(r"^INSERT INTO `\w+`", sql, re.MULTILINE).group() for sql in two] == [
        "INSERT INTO `cve_findings`",
        "INSERT INTO `critical_cves`",
    ]
    two = [sql for name, sql in EVERY_STATEMENT if name.startswith("6.2_")]
    assert [re.search(r"^CREATE \w+", sql, re.MULTILINE).group() for sql in two] == ["CREATE CONNECTION", "CREATE TOOL"]


def test_the_plain_reset_targets_every_lab_statement_and_one_that_names_no_agent_too():
    every_use_case = set().union(*LAB_STATEMENTS.values())
    assert {name for name, sql in EVERY_STATEMENT if is_target(sql)} == every_use_case | {"decisions-of-no-agent"}


# --- reset --use-case: that use case's decisions, and nothing else (D-079, D-090) ---------------


def test_each_use_case_names_its_decision_table_and_only_web_gateway_and_payments_share_one():
    assert tuple(reset.USE_CASES) == USE_CASES
    assert {name: (case.decisions, case.shared) for name, case in reset.USE_CASES.items()} == {
        "web-gateway": ("remediation_decisions", True),
        "payments": ("remediation_decisions", True),
        "checkout": ("ticket_decisions", False),
        "code-security": ("patch_decisions", False),
    }


_TS = {"type": "long", "logicalType": "local-timestamp-millis"}  # a TIMESTAMP(3) (D-027)
# remediation_decisions' key as Confluent Cloud registers it from sql/sink_remediation_decisions.sql:
# the primary key's columns, in order (D-076).
DECISIONS_KEY_SCHEMA = {
    "type": "record",
    "name": "remediation_decisions_key",
    "namespace": "org.apache.flink.avro.generated.record",
    "fields": [{"name": "window_end", "type": _TS}, {"name": "service_name", "type": "string"}],
}
W1, W2, W3 = (datetime(2026, 12, 8, 10, 0, s) for s in (0, 10, 20))  # naive: TIMESTAMP(3)s


@pytest.fixture
def registry() -> SchemaRegistryClient:
    sr = SchemaRegistryClient.new_client({"url": "mock://"})
    sr.register_schema("remediation_decisions-key", Schema(json.dumps(DECISIONS_KEY_SCHEMA), "AVRO"))
    return sr


def decision_key(sr, service: str, window_end: datetime) -> bytes:
    """A remediation_decisions key as Flink writes it: Avro, after the magic byte and the schema id."""
    ser = AvroSerializer(sr, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True})
    key = {"window_end": window_end, "service_name": service}
    return ser(key, SerializationContext("remediation_decisions", MessageField.KEY))


def every_decision(sr) -> dict[str, list[tuple[bytes, bytes]]]:
    """One live decision of every use case: web-gateway's and payments' in remediation_decisions,
    checkout's and code-security's in their own tables."""
    return {
        "remediation_decisions": [
            (decision_key(sr, "web-gateway", W1), b"decision"),
            (decision_key(sr, "payments", W1), b"decision"),
        ],
        "ticket_decisions": [(b"ticket", b"decision")],
        "patch_decisions": [(b"finding", b"decision")],
    }


@pytest.mark.parametrize("use_case", USE_CASES)
def test_a_use_case_reset_only_tombstones_its_own_decisions(run, registry, capsys, use_case):
    # D-090: no statement deleted, no agent dropped and no topic emptied. Teams name their own
    # statements and tables, so reset can't find them by the labs' names.
    records = every_decision(registry)
    h = run(
        statements=[statement(name, sql) for name, sql in EVERY_STATEMENT],
        records=records,
        use_case=use_case,
        registry=registry,
    )
    assert deleted(h) == set()
    assert set(h.session.statements) == {name for name, _ in EVERY_STATEMENT}
    assert h.session.submitted == [] and h.admin.emptied == []
    table = reset.USE_CASES[use_case].decisions
    mine = [key for key, _ in records[table]]
    if table == "remediation_decisions":  # only its own service_name's keys
        mine = [decision_key(registry, use_case, W1)]
    assert h.kafka.produced == [(table, 0, key, None) for key in mine]
    assert {kind for kind, _ in h.events} == {"tombstoned"}
    out = capsys.readouterr().out
    assert "Next, run" not in out and ".sql" not in out  # no lab files to run again
    flat = " ".join(out.split())
    assert f"progress takes them back out: the {use_case} row's correct" in flat
    assert "No statement was deleted" in flat


@pytest.mark.parametrize("args", [["--use-case", "checkout"], ["--topics", "team-x"], ["--prefix", "team-"]])
def test_a_scoped_reset_never_connects_to_flink(install_fakes, monkeypatch, args):
    h = install_fakes(reset, topics=(*DECISION_TOPICS, "team-x"))
    monkeypatch.setattr(reset, "FlinkSession", lambda _card: pytest.fail("a scoped reset needs no Flink session"))
    reset.main(["--creds", h.card, *args])


@pytest.mark.parametrize(
    ("use_case", "table"), [("checkout", "ticket_decisions"), ("code-security", "patch_decisions")]
)
def test_checkout_and_code_security_tombstone_every_live_key_of_their_decision_table(run, registry, use_case, table):
    # Raw keys, not Avro: these two own their tables, so nothing is decoded.
    records = {topic: [(f"{topic}-a".encode(), b"decision")] for topic in DECISION_TOPICS}
    records[table] += [(f"{table}-b".encode(), b"decision"), (f"{table}-gone".encode(), None)]
    h = run(use_case=use_case, records=records, registry=registry)
    assert h.kafka.produced == [(table, 0, f"{table}-a".encode(), None), (table, 0, f"{table}-b".encode(), None)]


@pytest.mark.parametrize(("use_case", "other"), [("web-gateway", "payments"), ("payments", "web-gateway")])
def test_web_gateway_and_payments_tombstone_only_their_own_live_keys_in_remediation_decisions(
    run, registry, capsys, use_case, other
):
    mine = [decision_key(registry, use_case, w) for w in (W1, W2)]
    mine_gone = decision_key(registry, use_case, W3)
    theirs = [decision_key(registry, other, w) for w in (W1, W3)]
    records = {
        "remediation_decisions": [
            (mine[0], b"decision"),
            (theirs[0], b"decision"),
            (mine_gone, b"decision"),
            (mine_gone, None),  # an earlier reset deleted it
            (mine[1], b"decision"),
            (theirs[1], b"decision"),
        ],
        "ticket_decisions": [(b"t", b"decision")],
        "patch_decisions": [(b"p", b"decision")],
    }
    h = run(use_case=use_case, records=records, registry=registry)
    # Byte for byte the keys Flink wrote: they are decoded only to choose.
    assert h.kafka.produced == [("remediation_decisions", 0, key, None) for key in mine]
    assert (
        f"  Topic remediation_decisions: 2 key(s) of {use_case} tombstoned, 1 already were, "
        "2 of other services left alone\n" in capsys.readouterr().out
    )


def test_a_key_that_does_not_decode_is_a_problem_and_nothing_in_that_topic_is_tombstoned(
    install_fakes, registry, capsys
):
    h = install_fakes(reset, topics=DECISION_TOPICS, registry=registry)
    h.kafka.add("remediation_decisions", decision_key(registry, "payments", W1), b"decision")
    h.kafka.add("remediation_decisions", b"not avro", b"decision")
    [problem] = tombstone_topics({}, ("remediation_decisions",), "Deleting...", service_name="payments")
    assert problem.startswith("could not tombstone remediation_decisions (")
    assert h.kafka.produced == []
    assert "  Topic remediation_decisions: failed (" in capsys.readouterr().out


def test_a_use_case_reset_whose_decision_table_is_missing_is_a_problem(run, capsys):
    with pytest.raises(SystemExit) as exit_:
        run(use_case="checkout", topics=SOURCE_TOPICS)
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "Topic ticket_decisions: MISSING" in out
    assert "reset finished with problems: topic ticket_decisions is missing" in out


@pytest.mark.parametrize("use_case", USE_CASES)
def test_a_use_case_reset_leaves_the_sources_the_progress_insert_and_its_table_alone(run, registry, use_case):
    h = run(
        statements=[statement("insert-progress", PROGRESS_INSERT)],
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC),
        records={PROGRESS_TOPIC: [(b"web-gateway", b"score")], "answer_key": [(b"INC0042", b"incident")]},
        use_case=use_case,
        registry=registry,
    )
    assert deleted(h) == set()
    assert h.admin.emptied == []
    assert h.kafka.produced == []


# --- reset --topics and --prefix: a team's own topics, records only (D-090) ---------------------

# A hackathon environment: the platform's topics, a few a team made, and Confluent's internal ones.
TEAM_TOPICS = ("team-checkout-verdicts", "team-checkout-triage", "team-payments-health", "my-team-checkout-copy")
HACKATHON_TOPICS = (
    *SOURCE_TOPICS,
    *DECISION_TOPICS,
    PROGRESS_TOPIC,
    HACKATHON_READY_TOPIC,
    *TEAM_TOPICS,
    "_confluent-command",
)


def scoped(run, *args, **kw):
    return run(topics=kw.pop("topics", HACKATHON_TOPICS), args=args, **kw)


def refused(run, *args, **kw) -> str:
    """Run a scoped reset that must refuse; return its message, flattened. `sys.exit(message)`
    exits with status 1 and prints the message on stderr."""
    with pytest.raises(SystemExit) as exit_:
        scoped(run, *args, **kw)
    assert isinstance(exit_.value.code, str), f"exited with {exit_.value.code!r}, not a refusal"
    return " ".join(exit_.value.code.split())


def test_topics_empties_the_named_topics_and_nothing_else(run, capsys):
    h = scoped(
        run,
        "--topics",
        "team-checkout-triage, team-payments-health",
        statements=[statement(name, sql) for name, sql in EVERY_STATEMENT],
        records={"ticket_decisions": [(b"k", b"decision")]},
    )
    assert h.admin.emptied == ["team-checkout-triage", "team-payments-health"]
    # No statement deleted, no agent dropped, no decision tombstoned.
    assert deleted(h) == set() and h.session.submitted == [] and h.kafka.produced == []
    assert "No statement was deleted" in capsys.readouterr().out


def test_prefix_is_a_plain_startswith_against_the_clusters_topics(run):
    h = scoped(run, "--prefix", "team-checkout")
    # Sorted, and not my-team-checkout-copy, whose name only contains the prefix.
    assert h.admin.emptied == ["team-checkout-triage", "team-checkout-verdicts"]


def test_topics_and_prefix_together_empty_both_each_once(run):
    h = scoped(run, "--topics", "team-payments-health,team-checkout-triage", "--prefix", "team-checkout")
    assert h.admin.emptied == ["team-payments-health", "team-checkout-triage", "team-checkout-verdicts"]


def test_a_scoped_reset_warns_first_then_lists_the_topics_then_empties_them(run, capsys):
    scoped(run, "--prefix", "team-checkout")
    out = capsys.readouterr().out
    flat = " ".join(out.split())
    assert (
        "This reset deletes no statement and drops no agent, so stop your own statements first: a running INSERT "
        "writes into an emptied topic again" in flat
    )
    assert "The topic(s) to empty: team-checkout-triage, team-checkout-verdicts." in out
    positions = [
        out.index("Using credential card"),
        out.index("stop your own statements first"),
        out.index("The topic(s) to empty"),
        out.index("Emptying your topics"),
        out.index("Topic team-checkout-triage: cleared"),
        out.index("Topic team-checkout-verdicts: cleared"),
    ]
    assert positions == sorted(positions)


@pytest.mark.parametrize("topic", [*SOURCE_TOPICS, PROGRESS_TOPIC, HACKATHON_READY_TOPIC, "_confluent-command"])
def test_topics_refuses_the_platforms_topics_and_internal_ones_and_does_nothing(run, registry, topic):
    message = refused(run, "--topics", f"team-checkout-triage,{topic}", use_case="checkout", registry=registry)
    assert message.startswith("Error: reset won't empty these topics, so it emptied and tombstoned nothing:")
    assert f" {topic}: " in message


@pytest.mark.parametrize("topic", DECISION_TOPICS)
def test_topics_refuses_a_decision_table_and_points_to_use_case(run, topic):
    message = refused(run, "--topics", topic)
    assert f"{topic}: a decision table." in message
    assert "`uv run reset --use-case <web-gateway|payments|checkout|code-security>`" in message


@pytest.mark.parametrize(
    ("prefix", "named"),
    [
        ("service_", ["service_metrics", "service_deployments"]),  # two input topics
        ("pro", ["progress"]),
        ("hack", ["hackathon_ready"]),
        ("_", ["_confluent-command"]),
        ("ticket_", ["ticket_decisions"]),
        ("", ["service_metrics", "progress", "_confluent-command", "patch_decisions"]),  # every topic
    ],
)
def test_prefix_refuses_when_it_matches_a_protected_topic(run, registry, prefix, named):
    message = refused(run, "--prefix", prefix, use_case="checkout", records=every_decision(registry), registry=registry)
    assert message.startswith("Error: reset won't empty these topics, so it emptied and tombstoned nothing:")
    assert all(topic in message for topic in named)


def test_a_refusal_comes_before_anything_is_tombstoned_or_emptied(install_fakes, registry):
    h = install_fakes(reset, topics=HACKATHON_TOPICS, records=every_decision(registry), registry=registry)
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card, "--use-case", "checkout", "--topics", "team-checkout-triage,progress"])
    assert isinstance(exit_.value.code, str)
    assert h.events == [] and h.kafka.produced == [] and h.admin.emptied == []


def test_a_prefix_that_matches_nothing_says_so_and_does_nothing(install_fakes, registry):
    h = install_fakes(reset, topics=HACKATHON_TOPICS, records=every_decision(registry), registry=registry)
    for argv in (["--prefix", "nobody-"], ["--prefix", "team-*"], ["--use-case", "checkout", "--prefix", "nobody-"]):
        with pytest.raises(SystemExit) as exit_:
            reset.main(["--creds", h.card, *argv])
        assert exit_.value.code == (
            f"Error: no topic starts with `{argv[-1]}`, so reset emptied and tombstoned nothing."
        )
    assert h.events == []


def test_a_named_topic_that_does_not_exist_says_so_and_does_nothing(run):
    message = refused(run, "--topics", "team-checkout-triage,team-checkout-typo")
    assert message == "Error: there is no topic team-checkout-typo, so reset emptied and tombstoned nothing."


def test_use_case_and_prefix_together_tombstone_its_decisions_then_empty_its_topics(run, registry, capsys):
    # The spec's example: `reset --use-case checkout --prefix team-checkout`.
    h = scoped(
        run, "--prefix", "team-checkout", use_case="checkout", records=every_decision(registry), registry=registry
    )
    assert h.kafka.produced == [("ticket_decisions", 0, b"ticket", None)]
    assert h.admin.emptied == ["team-checkout-triage", "team-checkout-verdicts"]
    assert [kind for kind, _ in h.events] == ["tombstoned", "emptied", "emptied"]
    assert deleted(h) == set() and h.session.submitted == []
    flat = " ".join(capsys.readouterr().out.split())
    assert "Deleting checkout's decisions with a tombstone" in flat and "the checkout row's correct" in flat


@pytest.mark.parametrize("args", [["--topics", "team-checkout-triage"], ["--prefix", "team-checkout"]])
def test_topics_and_prefix_go_ahead_on_a_shared_card_without_presenter(run, args):
    h = scoped(run, *args, shared=True, statements=[statement("health", HEALTH)])
    assert "team-checkout-triage" in h.admin.emptied
    assert deleted(h) == set()


def test_an_empty_topics_list_is_still_a_scoped_reset_not_the_plain_one(run):
    # `--topics ""` names nothing: it must never fall through to deleting every lab statement.
    h = scoped(run, "--topics", "", statements=[statement("health", HEALTH)])
    assert deleted(h) == set() and h.session.submitted == [] and h.events == []


def test_help_lists_use_case_and_its_four_values(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--help"])
    assert exit_.value.code == 0
    out = " ".join(capsys.readouterr().out.split())
    assert "--use-case {web-gateway,payments,checkout,code-security}" in out
    assert "--topics A,B,C" in out and "--prefix P" in out


def test_an_unknown_use_case_is_rejected_with_the_four_choices(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--use-case", "nonsense"])
    assert exit_.value.code == 2
    err = capsys.readouterr().err
    assert "--use-case" in err and "invalid choice" in err and "nonsense" in err
    assert all(use_case in err for use_case in USE_CASES)
