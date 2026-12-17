"""`uv run reset --all` (the full wipe, D-071, D-127): what it stops, drops and empties,
driven through `main(argv)` against a fake Flink session and a fake Kafka admin (the
`install_fakes` fixture in tests/conftest.py).

The pinned lists matter: the output tables are the platform team's, so `reset --all` empties
their topics and never drops them, and it must purge every source topic the generator writes to.
It stops the platform's progress INSERT with every running statement and empties `progress` too
(D-076), so the score starts over when `uv run create-statements` runs again."""

from pathlib import Path

import pytest

from datagen.state import state_path
from scripts import reset
from scripts.common.lab_objects import LAB_AGENTS
from scripts.reset import AGENT_LOGS_OTLP_TOPIC, AGENT_LOGS_TOPIC, OUTPUT_TOPICS, PROGRESS_TOPIC, SOURCE_TOPICS

ALL_TOPICS = (*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC, AGENT_LOGS_TOPIC)
ROOT = Path(__file__).resolve().parents[1]


def statement(name: str, sql: str, phase: str = "RUNNING") -> dict:
    return {"name": name, "sql": sql, "phase": phase}


def test_source_topics_include_the_answer_key():
    assert "answer_key" in SOURCE_TOPICS


def test_source_topics_are_exactly_the_generator_streams():
    # Mirror of datagen/kafka_io.py: the five topics the KafkaSink writes to, checkout's tickets
    # (D-068), the scanner's findings (D-070) and the one answer key for all of them (D-076)
    # included.
    assert set(SOURCE_TOPICS) == {
        "service_metrics",
        "service_deployments",
        "support_tickets",
        "cve_scans",
        "answer_key",
        "web_gateway_logs",
    }


def test_the_source_topics_are_every_topic_the_generator_writes():
    from datagen import kafka_io

    written = {value for name, value in vars(kafka_io).items() if name.endswith("_TOPIC")}
    assert written == set(SOURCE_TOPICS)


def test_output_topics_are_exactly_the_twelve_lab_tables():
    # D-067's error rate; D-091's section 4 decisions, one table per use case; D-089's verdicts (lab
    # 5.1's two lanes) and the router's two queues (lab 5.2); D-073's ticket decisions (lab 5.3);
    # D-088's findings, each kept once, and D-070's critical findings (lab 6.1) and the security
    # agent's decisions (lab 6.4).
    assert set(OUTPUT_TOPICS) == {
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
    }


@pytest.fixture
def run_reset(install_fakes):
    def run(*args, **fakes):
        h = install_fakes(reset, topics=fakes.pop("topics", ALL_TOPICS), **fakes)
        reset.main(["--creds", h.card, "--all", *args])
        return h

    return run


def test_empties_all_nineteen_topics(run_reset):
    # The six source topics, the twelve output topics and progress, the running score (D-076).
    assert len(ALL_TOPICS) == 20
    h = run_reset()
    assert sorted(h.admin.emptied) == sorted(ALL_TOPICS)
    # The decision topics too, with delete-records: they keep delete cleanup, and reset --all deletes
    # every statement downstream of them, so no tombstone is needed (D-076).
    assert h.kafka.produced == []


def test_empties_agent_logs_otlp_too_once_uv_run_langfuse_made_it(run_reset):
    # D-132: only `uv run langfuse` creates it; without it, it is skipped like an intermediate topic.
    h = run_reset(topics=(*ALL_TOPICS, AGENT_LOGS_OTLP_TOPIC))
    assert sorted(h.admin.emptied) == sorted((*ALL_TOPICS, AGENT_LOGS_OTLP_TOPIC))


def test_keep_source_empties_only_the_output_topics_and_the_score(run_reset):
    h = run_reset("--keep-source")
    assert sorted(h.admin.emptied) == sorted((*OUTPUT_TOPICS, PROGRESS_TOPIC, AGENT_LOGS_TOPIC))


def test_stops_the_progress_insert_and_says_to_run_create_statements_again(run_reset, capsys):
    # D-076: reset --all deletes every running statement, the platform's progress INSERT included,
    # and only create-statements starts it again.
    progress_insert = (ROOT / "sql/insert_progress.sql").read_text()
    h = run_reset(statements=[statement("insert-progress", progress_insert)])
    assert ("deleted", "insert-progress") in h.events
    assert PROGRESS_TOPIC in h.admin.emptied
    tail = capsys.readouterr().out.split("Reset complete.", 1)[1]
    assert "progress INSERT, the running score, was stopped too: run `uv run create-statements` again" in tail


def test_drops_the_agents_then_the_tool_then_the_connection_and_never_a_table(run_reset):
    # CREATE AGENT, TOOL and CONNECTION have no IF NOT EXISTS: labs 4.2, 5.1, 5.3, 6.2 and 6.3
    # could not run again otherwise. security_agent uses patch_agent_tool, which uses
    # patch_agent_connection, so each goes before what it uses (D-070).
    h = run_reset()
    assert h.session.submitted == [
        "DROP AGENT IF EXISTS `release_agent`;",
        "DROP AGENT IF EXISTS `health_agent`;",
        "DROP AGENT IF EXISTS `p1_ticket_classifier`;",
        "DROP AGENT IF EXISTS `ticket_responder`;",
        "DROP AGENT IF EXISTS `non_p1_ticket_classifier`;",
        "DROP AGENT IF EXISTS `security_agent`;",
        "DROP TOOL IF EXISTS `patch_agent_tool`;",
        "DROP CONNECTION IF EXISTS `patch_agent_connection`;",
    ]
    assert not any("TABLE" in sql for sql in h.session.submitted)


def test_the_tool_and_the_connection_are_reported_like_the_agents(run_reset, capsys):
    run_reset()
    out = capsys.readouterr().out
    positions = [
        out.index(f"Dropping the {len(LAB_AGENTS)} agents..."),
        out.index("  security_agent: dropped"),
        out.index("Dropping lab 6.2's tool and connection..."),
        out.index("  patch_agent_tool: dropped"),
        out.index("  patch_agent_connection: dropped"),
    ]
    assert positions == sorted(positions)


@pytest.mark.parametrize("failing", ["security_agent", "patch_agent_tool"])
def test_a_drop_that_fails_is_a_problem_and_the_rest_are_still_dropped(install_fakes, monkeypatch, capsys, failing):
    h = install_fakes(reset, topics=ALL_TOPICS)

    def wait(name, timeout=180):  # that one DROP fails, every other one completes
        sql = h.session.submitted[int(name.rsplit("-", 1)[1]) - 1]
        return {"status": {"phase": "FAILED" if f"`{failing}`" in sql else "COMPLETED"}}

    monkeypatch.setattr(h.session, "wait", wait)
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card, "--all"])
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert len(h.session.submitted) == 8
    assert f"  {failing}: FAILED" in out
    assert out.count(": dropped") == 7
    assert f"Reset finished with problems: drop {failing}" in out
    assert sorted(h.admin.emptied) == sorted(ALL_TOPICS)


def test_stops_running_statements_before_emptying_any_topic(run_reset):
    h = run_reset(
        statements=[
            statement("insert-health", "INSERT INTO service_health SELECT 1"),
            statement("old", "SELECT 1", phase="COMPLETED"),
        ],
    )
    kinds = [e[0] for e in h.events]
    assert h.events[0] == ("deleted", "insert-health")
    assert ("deleted", "old") not in h.events  # already terminal, nothing to stop
    assert kinds.index("deleted") < kinds.index("emptied")


def test_a_completed_create_agent_statement_is_deleted_before_the_agent_is_dropped(install_fakes, monkeypatch):
    # D-124: create-statements --with-solution skips a statement whose SQL it already finds, so the CREATE
    # left behind would keep the dropped agent from ever coming back.
    h = install_fakes(
        reset,
        topics=ALL_TOPICS,
        statements=[
            statement("create-health-agent", "CREATE AGENT `health_agent` USING MODEL m", phase="COMPLETED"),
            statement("create-cve-findings", "CREATE TABLE cve_findings (id STRING)", phase="COMPLETED"),
        ],
    )
    submit = h.session.submit
    monkeypatch.setattr(
        h.session, "submit", lambda sql, label="aiops": h.events.append(("submitted", sql)) or submit(sql)
    )
    reset.main(["--creds", h.card, "--all"])
    assert ("deleted", "create-cve-findings") not in h.events  # names no lab object
    drop = ("submitted", "DROP AGENT IF EXISTS `health_agent`;")
    assert h.events.index(("deleted", "create-health-agent")) < h.events.index(drop)


def test_a_statement_that_will_not_go_away_is_a_problem(run_reset, monkeypatch, capsys):
    monkeypatch.setattr(reset, "STATEMENTS_GONE_TIMEOUT", 0)
    with pytest.raises(SystemExit) as exit_:
        run_reset(
            statements=[statement("stuck", "INSERT INTO service_health SELECT 1")],
            stuck=("stuck",),
        )
    assert exit_.value.code == 1
    assert "statement stuck is still running" in capsys.readouterr().out


def test_a_missing_topic_is_reported_and_exits_nonzero(run_reset, capsys):
    with pytest.raises(SystemExit) as exit_:
        run_reset(topics=tuple(t for t in ALL_TOPICS if t != "payments_decisions"))
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "Topic payments_decisions: MISSING — ask your platform team to run `uv run create-statements`" in out
    assert "Topic service_health: cleared" in out  # the others are still emptied


def test_a_missing_intermediate_topic_is_skipped_without_a_word(run_reset, capsys):
    # D-090: only demo/ creates the seven intermediate tables; every other topic is still emptied.
    from scripts.common.topics import INTERMEDIATE_TOPICS

    h = run_reset(topics=tuple(t for t in ALL_TOPICS if t not in INTERMEDIATE_TOPICS))
    assert sorted(h.admin.emptied) == sorted(t for t in ALL_TOPICS if t not in INTERMEDIATE_TOPICS)
    out = capsys.readouterr().out
    assert "MISSING" not in out and "problems" not in out
    assert "Reset complete." in out


def _state_file(root):
    path = state_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        '{"incident_counter": 7, "next_ticket_numbers": {"ZENDESK": 48231, "SERVICENOW": 41889}, '
        '"next_finding_number": 124}'
    )
    return path


def test_deletes_the_generator_state_file(run_reset, tmp_path):
    path = _state_file(tmp_path)
    run_reset()
    assert not path.exists()


def test_keep_source_keeps_the_generator_state_file(run_reset, tmp_path, capsys):
    # The kept source topics hold the incidents, versions, tickets and findings the file counts
    # past, so deleting it would make the next data-gen reuse their ids next to them (D-046,
    # D-067, D-068, D-070).
    path = _state_file(tmp_path)
    before = path.read_text()
    run_reset("--keep-source")
    assert path.read_text() == before
    assert "Kept the generator's persisted state" in capsys.readouterr().out


def test_refuses_while_a_local_data_gen_runs(install_fakes, monkeypatch, capsys):
    h = install_fakes(reset, topics=ALL_TOPICS)
    monkeypatch.setattr(reset, "_local_data_gen", lambda: ["123  uv run data-gen"])
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card, "--all"])
    assert exit_.value.code == 1
    assert h.admin.emptied == [] and h.session.submitted == []
    assert "Stop `uv run data-gen`" in capsys.readouterr().out
    reset.main(["--creds", h.card, "--all", "--force"])  # --force overrides the check
    assert sorted(h.admin.emptied) == sorted(ALL_TOPICS)


def test_keep_source_goes_ahead_while_a_local_data_gen_runs(install_fakes, monkeypatch):
    # D-127: the sources stay, so there is nothing for the generator to refill.
    h = install_fakes(reset, topics=ALL_TOPICS)
    monkeypatch.setattr(reset, "_local_data_gen", lambda: pytest.fail("--keep-source looks for no data-gen"))
    reset.main(["--creds", h.card, "--all", "--keep-source"])
    assert sorted(h.admin.emptied) == sorted((*OUTPUT_TOPICS, PROGRESS_TOPIC, AGENT_LOGS_TOPIC))
