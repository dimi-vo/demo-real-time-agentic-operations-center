"""`uv run reset` (D-071, D-127): on its own it does nothing, and `--all` (tested in
tests/test_reset_all.py) goes alone. What counts as using a lab object (`uses_lab_object`, which
`--all` and create-statements share), and that the decision topics get a tombstone per live key
instead of being emptied (D-076).
`--use-case` only tombstones one use case's decisions, every live key of its own decision table
(D-079, D-090, D-091). `--topics` and `--prefix` empty a team's
own topics and refuse the platform's, the internal ones and the decision tables (D-090). Driven
through `main(argv)`, or `tombstone_topics` directly, against a fake Flink session and a fake Kafka
(the `install_fakes` fixture in tests/conftest.py), so no network is involved."""

from pathlib import Path

import pytest

from scripts import reset
from scripts.common import topics
from scripts.common.topics import (
    AGENT_LOGS_OTLP_TOPIC,
    AGENT_LOGS_TOPIC,
    DECISION_TOPICS,
    HACKATHON_READY_TOPIC,
    INTERMEDIATE_TOPICS,
    PROGRESS_TOPIC,
    SOURCE_TOPICS,
    tombstone_topics,
)
from scripts.reset import OUTPUT_TOPICS, uses_lab_object

ROOT = Path(__file__).resolve().parents[1]


def statement(name: str, sql: str, phase: str = "RUNNING") -> dict:
    return {"name": name, "sql": sql, "phase": phase}


HEALTH = "INSERT INTO `service_health`\nWITH enriched AS (SELECT 1) SELECT * FROM enriched;"
AGENT = "INSERT INTO `payments_decisions` SELECT 1;"
# What uses a lab object.
CREATE_RELEASE = "CREATE AGENT `release_agent`\nUSING MODEL `m`\nUSING PROMPT 'Answer -- briefly';"
AGENT_PROBE = "SELECT * FROM `service_health`, LATERAL TABLE(AI_RUN_AGENT('health_agent', 'hi', 1));"
CREATE_TOOL = "CREATE TOOL `patch_agent_tool`\nUSING CONNECTION `patch_agent_connection`;"


def test_the_output_topics_are_the_twelve_the_labs_write():
    assert OUTPUT_TOPICS == (
        "service_error_rate",
        "web_gateway_log_windows",
        "service_health",
        "web_gateway_decisions",
        "payments_decisions",
        "ticket_verdicts",
        "ticket_triage",
        "ticket_backlog",
        "checkout_decisions",
        "cve_findings",
        "critical_cves",
        "code_security_decisions",
    )


def test_the_decision_topics_are_the_four_upsert_tables_and_the_other_eight_are_emptied():
    # D-076: the decision tables are keyed upsert tables, one per use case (D-091), so reset
    # tombstones them; the other eight output topics, the intermediate ones (D-090, D-102), are
    # append tables, emptied with delete-records.
    assert DECISION_TOPICS == (
        "web_gateway_decisions",
        "payments_decisions",
        "checkout_decisions",
        "code_security_decisions",
    )
    assert set(DECISION_TOPICS) < set(OUTPUT_TOPICS)
    assert (
        INTERMEDIATE_TOPICS
        == tuple(t for t in OUTPUT_TOPICS if t not in DECISION_TOPICS)
        == (
            "service_error_rate",
            "web_gateway_log_windows",
            "service_health",
            "ticket_verdicts",
            "ticket_triage",
            "ticket_backlog",
            "cve_findings",
            "critical_cves",
        )
    )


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
        # The platform team's DDL names agents in COMMENT clauses (06_create_table_web_gateway_decisions.sql):
        # deleting its CREATE TABLE statement would take a Terraform resource away (D-050).
        "CREATE TABLE IF NOT EXISTS `web_gateway_decisions` (\n"
        "  `action` STRING NOT NULL COMMENT 'release_agent, never health_agent',\n"
        "  `reason` STRING COMMENT 'The agent''s explanation, never the ticket_responder''s'\n"
        ") COMMENT 'written by security_agent too';",
    ],
)
def test_ignores_comment_mentions_and_other_names(sql):
    assert not uses_lab_object(sql)


@pytest.mark.parametrize(
    "ddl",
    [
        "web-gateway/06_create_table_web_gateway_decisions.sql",
        "payments/04_create_table_payments_decisions.sql",
        "checkout/10_create_table_checkout_decisions.sql",
        "sink_progress.sql",
    ],
)
def test_the_platform_team_ddl_names_no_lab_object(ddl):
    assert not uses_lab_object((ROOT / "sql" / ddl).read_text())


PROGRESS_INSERT = (ROOT / "sql/insert_progress.sql").read_text()


@pytest.mark.parametrize(
    "sql",
    [PROGRESS_INSERT, PROGRESS_INSERT[PROGRESS_INSERT.index("INSERT INTO") :]],
    ids=["the file", "the statement Terraform runs"],
)
def test_the_progress_insert_names_no_lab_object(sql):
    """D-076: create-statements runs it in every environment. It names no agent, tool or
    connection, not even in a string, which `uses_lab_object` counts, so create-statements never
    takes it for a user of one it rebuilds (D-126)."""
    assert not uses_lab_object(sql)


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
    h.kafka.add("checkout_decisions", b"a", b"first")
    h.kafka.add("checkout_decisions", b"b", b"first")
    h.kafka.add("checkout_decisions", b"a", b"rewritten")  # a second run overwrote it: still one key
    h.kafka.add("checkout_decisions", b"c", b"first", partition=1)
    assert tombstone("checkout_decisions") == []
    assert sorted(h.kafka.produced) == [
        ("checkout_decisions", 0, b"a", None),
        ("checkout_decisions", 0, b"b", None),
        ("checkout_decisions", 1, b"c", None),
    ]
    assert "  Topic checkout_decisions: 3 key(s) tombstoned\n" in capsys.readouterr().out
    assert [c.closed for c in h.kafka.consumers] == [True]


def test_skips_a_key_whose_latest_record_is_already_a_tombstone(h, capsys):
    h.kafka.add("code_security_decisions", b"gone", b"decision")
    h.kafka.add("code_security_decisions", b"gone", None)
    h.kafka.add("code_security_decisions", b"back", None)
    h.kafka.add("code_security_decisions", b"back", b"replayed")  # decided again after a reset: live
    h.kafka.add("code_security_decisions", None, b"keyless")  # older than the upsert tables: no key to delete
    assert tombstone("code_security_decisions") == []
    assert h.kafka.produced == [("code_security_decisions", 0, b"back", None)]
    assert "  Topic code_security_decisions: 1 key(s) tombstoned, 1 already were\n" in capsys.readouterr().out


def test_a_second_reset_in_a_row_tombstones_nothing(h, capsys):
    h.kafka.add("payments_decisions", b"k", b"decision")
    assert tombstone("payments_decisions") == []
    assert tombstone("payments_decisions") == []  # it reads the first run's tombstone back
    assert h.kafka.produced == [("payments_decisions", 0, b"k", None)]
    assert "  Topic payments_decisions: 0 key(s) tombstoned, 1 already were\n" in capsys.readouterr().out


def test_copies_the_raw_key_bytes_into_the_partition_they_came_from(h):
    # An Avro key as Flink writes it: the magic byte, the schema id, then window_end and
    # service_name. It is copied as it is, never decoded or serialized again, and goes back to its
    # own partition, whichever partitioner wrote it.
    key = b"\x00\x00\x01\x86\xa1\xd2\x8f\xe9\xa8\xc6\x65\x16web-gateway"
    h.kafka.add("web_gateway_decisions", key, b"decision", partition=1)
    assert tombstone("web_gateway_decisions") == []
    assert h.kafka.produced == [("web_gateway_decisions", 1, key, None)]


@pytest.mark.parametrize("failure", ["delivery report", "still queued"])
def test_a_tombstone_that_is_not_delivered_is_a_problem(h, capsys, failure):
    from confluent_kafka import KafkaError

    h.kafka.add("checkout_decisions", b"a", b"decision")
    h.kafka.add("checkout_decisions", b"b", b"decision")
    if failure == "delivery report":
        h.kafka.delivery_error = KafkaError(KafkaError._MSG_TIMED_OUT)
    else:
        h.kafka.undelivered = 1
    assert tombstone("checkout_decisions", "code_security_decisions") == [
        "could not tombstone every key of checkout_decisions"
    ]
    out = capsys.readouterr().out
    if failure == "delivery report":
        assert "  Topic checkout_decisions: 2 of 2 tombstone(s) not delivered (" in out and "Message timed out" in out
    else:
        assert "  Topic checkout_decisions: 1 of 2 tombstone(s) not delivered (still queued after 30 s)" in out
    # The next topic is still done, and a tombstone still queued from checkout_decisions does not
    # count against it.
    assert "  Topic code_security_decisions: 0 key(s) tombstoned" in out


def test_a_missing_topic_is_a_problem_and_the_others_are_still_tombstoned(install_fakes, capsys):
    h = install_fakes(reset, topics=("web_gateway_decisions", "payments_decisions", "code_security_decisions"))
    h.kafka.add("code_security_decisions", b"k", b"decision")
    assert tombstone() == ["topic checkout_decisions is missing"]
    assert (
        "  Topic checkout_decisions: MISSING — ask your platform team to run `uv run create-statements`"
        in capsys.readouterr().out
    )
    assert h.kafka.produced == [("code_security_decisions", 0, b"k", None)]


def test_a_topic_that_fails_is_a_problem_and_the_others_are_still_tombstoned(h, monkeypatch, capsys):
    listed = h.admin.list_topics

    def list_topics(topic=None, timeout=0):
        if topic == "checkout_decisions":
            raise RuntimeError("timed out")
        return listed(topic, timeout)

    monkeypatch.setattr(h.admin, "list_topics", list_topics)
    h.kafka.add("checkout_decisions", b"a", b"decision")
    h.kafka.add("code_security_decisions", b"k", b"decision")
    assert tombstone("checkout_decisions", "code_security_decisions") == [
        "could not tombstone checkout_decisions (timed out)"
    ]
    assert h.kafka.produced == [("code_security_decisions", 0, b"k", None)]
    assert "  Topic checkout_decisions: failed (timed out)\n" in capsys.readouterr().out


def test_a_transaction_marker_at_the_end_does_not_stall_the_read(h):
    # The partition's last offset is a commit or abort marker, which no consumer gets as a record:
    # the partition-EOF event ends the read instead.
    h.kafka.add("checkout_decisions", b"k", b"decision")
    h.kafka.add_marker("checkout_decisions")
    assert tombstone("checkout_decisions") == []
    assert h.kafka.produced == [("checkout_decisions", 0, b"k", None)]


def test_a_read_that_never_reaches_the_end_is_a_problem_and_tombstones_nothing(h, monkeypatch, capsys):
    # A key the read missed could be live; `reset` run again starts over and skips what is done.
    monkeypatch.setattr(topics, "TOMBSTONE_READ_SECONDS", 0.05)
    h.kafka.eof = False
    h.kafka.add("checkout_decisions", b"k", b"decision")
    h.kafka.add_marker("checkout_decisions")
    assert tombstone("checkout_decisions") == ["could not read checkout_decisions to its end"]
    assert h.kafka.produced == []
    assert "  Topic checkout_decisions: not read to its end within 0 s, so nothing was tombstoned" in (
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
def run(install_fakes):
    def go(
        *,
        statements=(),
        stuck=(),
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS),
        records=None,
        use_case=None,
        args=(),
    ):
        h = install_fakes(reset, statements=list(statements), stuck=stuck, topics=topics, records=records)
        reset.main(["--creds", h.card, *(["--use-case", use_case] if use_case else []), *args])
        return h

    return go


def deleted(h) -> set[str]:
    return {name for kind, name in h.events if kind == "deleted"}


# --- every lab statement under sql/: a use-case reset deletes none of them ------------------------

USE_CASES = ("web-gateway", "payments", "checkout", "code-security")


# Every lab statement under sql/, the platform's (its eighteen CREATE TABLEs and its progress INSERT
# from sql/, and its model, which only its Terraform holds), and two that no use case owns. Each
# sql/ file holds one statement, named by the file, with the comments above it, as an attendee
# pastes it; lab 5.2's router is one statement set (D-089).
EVERY_STATEMENT = [
    *((path.name, path.read_text()) for path in sorted((ROOT / "sql").rglob("*.sql"))),
    (
        "create-model",
        "CREATE MODEL IF NOT EXISTS `llm_textgen_model` INPUT (prompt STRING) OUTPUT (response STRING) "
        "WITH ('provider' = 'confluent', 'task' = 'text_generation');",
    ),
    ("unrelated-insert", "INSERT INTO other_table SELECT * FROM service_health"),
    ("decisions-of-no-agent", AGENT),  # an INSERT INTO payments_decisions that names neither agent
]


def test_the_statement_list_holds_every_sql_file_once():
    names = [name for name, _ in EVERY_STATEMENT]
    assert len(names) == len(set(names))
    assert set(names) >= {p.name for p in (ROOT / "sql").rglob("*.sql")}


# --- reset --use-case: that use case's decisions, and nothing else (D-079, D-090) ---------------


def test_each_use_case_names_its_own_decision_table():
    # D-091: one decisions table per use case, so none is shared.
    assert reset.USE_CASES == {
        "web-gateway": "web_gateway_decisions",
        "payments": "payments_decisions",
        "checkout": "checkout_decisions",
        "code-security": "code_security_decisions",
    }
    assert tuple(reset.USE_CASES) == USE_CASES


def every_decision() -> dict[str, list[tuple[bytes, bytes]]]:
    """One live decision of every use case, each in its own table (D-091). The keys are plain
    bytes: tombstoning a whole table copies them and decodes none."""
    return {topic: [(f"{topic}-key".encode(), b"decision")] for topic in DECISION_TOPICS}


@pytest.mark.parametrize("use_case", USE_CASES)
def test_a_use_case_reset_only_tombstones_its_own_decisions(run, capsys, use_case):
    # D-090: no statement deleted, no agent dropped and no topic emptied. Teams name their own
    # statements and tables, so reset can't find them by the labs' names.
    records = every_decision()
    h = run(statements=[statement(name, sql) for name, sql in EVERY_STATEMENT], records=records, use_case=use_case)
    assert deleted(h) == set()
    assert set(h.session.statements) == {name for name, _ in EVERY_STATEMENT}
    assert h.session.submitted == [] and h.admin.emptied == []
    table = reset.USE_CASES[use_case]
    assert h.kafka.produced == [(table, 0, key, None) for key, _ in records[table]]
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
    ("use_case", "table"),
    [
        ("web-gateway", "web_gateway_decisions"),
        ("payments", "payments_decisions"),
        ("checkout", "checkout_decisions"),
        ("code-security", "code_security_decisions"),
    ],
)
def test_each_use_case_tombstones_every_live_key_of_its_own_decision_table(run, capsys, use_case, table):
    # Every other use case's table keeps its live decision: nothing else is tombstoned or emptied.
    records = every_decision()
    records[table] += [(f"{table}-b".encode(), b"decision"), (f"{table}-gone".encode(), None)]
    h = run(use_case=use_case, records=records)
    assert h.kafka.produced == [(table, 0, f"{table}-key".encode(), None), (table, 0, f"{table}-b".encode(), None)]
    assert h.admin.emptied == []
    assert f"  Topic {table}: 2 key(s) tombstoned, 1 already were\n" in capsys.readouterr().out


def test_a_use_case_reset_whose_decision_table_is_missing_is_a_problem(run, capsys):
    with pytest.raises(SystemExit) as exit_:
        run(use_case="checkout", topics=SOURCE_TOPICS)
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "Topic checkout_decisions: MISSING" in out
    assert "reset finished with problems: topic checkout_decisions is missing" in out


@pytest.mark.parametrize("use_case", USE_CASES)
def test_a_use_case_reset_leaves_the_sources_the_progress_insert_and_its_table_alone(run, use_case):
    h = run(
        statements=[statement("insert-progress", PROGRESS_INSERT)],
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC),
        records={PROGRESS_TOPIC: [(b"web-gateway", b"score")], "answer_key": [(b"INC0042", b"incident")]},
        use_case=use_case,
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
    AGENT_LOGS_TOPIC,
    AGENT_LOGS_OTLP_TOPIC,  # the presenter turned Langfuse on (D-132)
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
        records={"checkout_decisions": [(b"k", b"decision")]},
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


@pytest.mark.parametrize(
    "topic",
    [
        *SOURCE_TOPICS,
        PROGRESS_TOPIC,
        AGENT_LOGS_TOPIC,
        AGENT_LOGS_OTLP_TOPIC,
        HACKATHON_READY_TOPIC,
        "_confluent-command",
    ],
)
def test_topics_refuses_the_platforms_topics_and_internal_ones_and_does_nothing(run, topic):
    message = refused(run, "--topics", f"team-checkout-triage,{topic}", use_case="checkout")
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
        ("agent_", ["agent_logs", "agent_logs_otlp"]),
        ("_", ["_confluent-command"]),
        ("checkout_", ["checkout_decisions"]),  # a decision table
        ("", ["service_metrics", "progress", "_confluent-command", "code_security_decisions"]),  # every topic
    ],
)
def test_prefix_refuses_when_it_matches_a_protected_topic(run, prefix, named):
    message = refused(run, "--prefix", prefix, use_case="checkout", records=every_decision())
    assert message.startswith("Error: reset won't empty these topics, so it emptied and tombstoned nothing:")
    assert all(topic in message for topic in named)


def test_a_refusal_comes_before_anything_is_tombstoned_or_emptied(install_fakes):
    h = install_fakes(reset, topics=HACKATHON_TOPICS, records=every_decision())
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card, "--use-case", "checkout", "--topics", "team-checkout-triage,progress"])
    assert isinstance(exit_.value.code, str)
    assert h.events == [] and h.kafka.produced == [] and h.admin.emptied == []


def test_a_prefix_that_matches_nothing_says_so_and_does_nothing(install_fakes):
    h = install_fakes(reset, topics=HACKATHON_TOPICS, records=every_decision())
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


def test_use_case_and_prefix_together_tombstone_its_decisions_then_empty_its_topics(run, capsys):
    # The spec's example: `reset --use-case checkout --prefix team-checkout`.
    h = scoped(run, "--prefix", "team-checkout", use_case="checkout", records=every_decision())
    assert h.kafka.produced == [("checkout_decisions", 0, b"checkout_decisions-key", None)]
    assert h.admin.emptied == ["team-checkout-triage", "team-checkout-verdicts"]
    assert [kind for kind, _ in h.events] == ["tombstoned", "emptied", "emptied"]
    assert deleted(h) == set() and h.session.submitted == []
    flat = " ".join(capsys.readouterr().out.split())
    assert "Deleting checkout's decisions with a tombstone" in flat and "the checkout row's correct" in flat


def test_an_empty_topics_list_is_still_a_scoped_reset(run):
    # `--topics ""` names nothing: it must never fall through to the "pass an option" error.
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


# --- the options: nothing on its own, --all alone (D-127) ---------------------------------------


def no_go(install_fakes, capsys, *args: str) -> str:
    """Run reset with `args`, which argparse must reject before anything connects; return stderr."""
    h = install_fakes(reset, statements=[statement("health", HEALTH)], topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS))
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card, *args])
    assert exit_.value.code == 2
    assert h.events == [] and h.session.submitted == [] and set(h.session.statements) == {"health"}
    return capsys.readouterr().err


def test_reset_on_its_own_does_nothing_and_says_what_to_pass(install_fakes, capsys):
    assert "pass --all, or --use-case, --topics or --prefix" in no_go(install_fakes, capsys)


@pytest.mark.parametrize("scoped", [["--use-case", "checkout"], ["--topics", "team-x"], ["--prefix", "team-"]])
def test_all_goes_alone(install_fakes, capsys, scoped):
    assert "--all can't be combined" in no_go(install_fakes, capsys, "--all", *scoped)


@pytest.mark.parametrize("flag", ["--keep-source", "--force"])
def test_keep_source_and_force_go_with_all(install_fakes, capsys, flag):
    assert "go with --all" in no_go(install_fakes, capsys, "--use-case", "checkout", flag)


def test_reset_has_no_presenter_flag(install_fakes, capsys):
    assert "--presenter" in no_go(install_fakes, capsys, "--all", "--presenter")
