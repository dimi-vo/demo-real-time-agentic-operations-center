"""Readiness check behaviour: table check uses one Flink `SHOW TABLES`, both table and
model errors surface with `?` instead of being mistaken for "missing" (D-020), and the eight
intermediate tables are not expected (D-090, D-102)."""

from __future__ import annotations

from pathlib import Path

import pytest
import requests

from scripts.common.topics import DECISION_TOPICS, INTERMEDIATE_TOPICS, OUTPUT_TOPICS
from scripts.preprovisioned import provision

CARD_FIELDS = {
    "AIOPS_FLINK_REST_ENDPOINT": "https://flink.example/",
    "AIOPS_ORGANIZATION_ID": "org",
    "AIOPS_ENVIRONMENT_ID": "env",
    "AIOPS_COMPUTE_POOL_ID": "pool",
    "AIOPS_CATALOG": "cat",
    "AIOPS_DATABASE": "db",
    "AIOPS_FLINK_API_KEY": "k",
    "AIOPS_FLINK_API_SECRET": "s",
}


def _write_card(tmp_path: Path) -> Path:
    card = tmp_path / "DEMO.env"
    card.write_text("\n".join(f"{k}={v}" for k, v in CARD_FIELDS.items()) + "\n")
    return card


@pytest.fixture
def card_path(tmp_path: Path) -> Path:
    return _write_card(tmp_path)


def _patch(monkeypatch, *, tables=None, tables_error=None, model=None, model_error=None):
    def fake_list_tables(session):
        if tables_error is not None:
            raise tables_error
        return set(tables or ())

    def fake_model_exists(session, name):
        if model_error is not None:
            raise model_error
        return bool(model)

    monkeypatch.setattr(provision, "list_tables", fake_list_tables)
    monkeypatch.setattr(provision, "model_exists", fake_model_exists)


def test_all_present(monkeypatch, capsys, card_path):
    _patch(monkeypatch, tables=provision.PLATFORM_TABLES, model=True)
    assert provision._verify_ready(card_path.parent, card_path) is True
    out = capsys.readouterr().out
    for table in provision.PLATFORM_TABLES:
        assert f"✓ table {table}" in out
    assert f"✓ model {provision.MODEL_NAME}" in out
    assert "✗" not in out and "?" not in out


def test_one_table_missing(monkeypatch, capsys, card_path):
    _patch(monkeypatch, tables=("service_metrics",), model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    assert "✓ table service_metrics" in out
    assert "✗ table service_deployments is missing" in out
    assert "✗ table answer_key is missing" in out


def test_table_check_error_prints_question_mark_not_missing(monkeypatch, capsys, card_path):
    _patch(monkeypatch, tables_error=RuntimeError("submit failed (401): Unauthorized"), model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    for table in provision.PLATFORM_TABLES:
        assert f"? could not check table {table}" in out
        assert "401" in out
        assert f"✗ table {table} is missing" not in out


def test_table_check_network_error_is_also_a_question_mark(monkeypatch, capsys, card_path):
    _patch(monkeypatch, tables_error=requests.ConnectionError("DNS fail"), model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    assert "? could not check table service_metrics" in out
    assert "DNS fail" in out


def test_model_check_error_surfaces(monkeypatch, capsys, card_path):
    _patch(
        monkeypatch,
        tables=provision.PLATFORM_TABLES,
        model_error=RuntimeError("submit failed (500): Internal Server Error"),
    )
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    assert "? could not check llm_textgen_model" in out
    assert "500" in out


def test_the_decision_tables_are_checked_and_a_missing_one_names_the_platform_team(monkeypatch, capsys, card_path):
    _patch(monkeypatch, tables=provision.SOURCE_TABLES, model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    for table in ("web_gateway_decisions", "payments_decisions", "checkout_decisions", "code_security_decisions"):
        assert f"✗ table {table} is missing — ask your platform team to run `uv run create-statements`." in out
    for table in provision.SOURCE_TABLES:
        assert f"✓ table {table}" in out


def test_source_tables_includes_the_answer_key():
    # The Phase 5 addition (service_incidents then, answer_key since D-076) is what motivated
    # discovering this bug: the old SR-based check wouldn't have caught it at all. Pin it so
    # future table additions remember the readiness check.
    assert "answer_key" in provision.SOURCE_TABLES


def test_the_ticket_cve_and_answer_key_source_tables_are_checked_too():
    # D-068: checkout's tickets; D-070: the scanner's findings; D-076: the one answer key for
    # every use case. The generator writes all three.
    assert provision.SOURCE_TABLES == (
        "service_metrics",
        "service_deployments",
        "support_tickets",
        "cve_scans",
        "answer_key",
        "web_gateway_logs",
    )


def test_the_four_decision_tables_are_checked_too():
    # Every team's architecture ends in its decision table (D-090), one per use case (D-091): the
    # section 4 agents' web_gateway_decisions and payments_decisions, checkout's checkout_decisions
    # (D-073) and code-security's code_security_decisions (D-070). Terraform creates all four in
    # every environment.
    assert provision.DECISION_TABLES == (
        "web_gateway_decisions", "payments_decisions", "checkout_decisions", "code_security_decisions",
    )  # fmt: skip


def test_the_progress_and_agent_logs_tables_are_checked_too():
    # D-076: create-statements creates progress, the running score, with the other tables and
    # starts the INSERT that fills it, so a missing one means it never finished. D-130: and
    # agent_logs, which every AI_RUN_AGENT call names.
    assert provision.PROGRESS_TABLE == "progress"
    assert provision.AGENT_LOGS_TABLE == "agent_logs"
    assert provision.PLATFORM_TABLES == (
        *provision.SOURCE_TABLES,
        *provision.DECISION_TABLES,
        "progress",
        "agent_logs",
    )
    assert len(provision.PLATFORM_TABLES) == 12


def test_the_intermediate_topics_are_the_eight_output_topics_that_are_not_decisions():
    # D-090, D-102: the tables between the inputs and the decision tables, in OUTPUT_TOPICS' order.
    assert INTERMEDIATE_TOPICS == (
        "service_error_rate",
        "web_gateway_log_windows",
        "service_health",
        "ticket_verdicts",
        "ticket_triage",
        "ticket_backlog",
        "cve_findings",
        "critical_cves",
    )
    assert INTERMEDIATE_TOPICS == tuple(t for t in OUTPUT_TOPICS if t not in DECISION_TOPICS)


def test_no_intermediate_table_is_checked():
    # D-090: Terraform creates the eight only in demo/, so no other environment would ever have them.
    assert not set(provision.PLATFORM_TABLES) & set(INTERMEDIATE_TOPICS)
    assert "hackathon_ready" not in provision.PLATFORM_TABLES  # not checked today either


def test_an_environment_without_the_intermediate_tables_is_ready(monkeypatch, capsys, card_path):
    # A participant's environment (D-090): the inputs, the decision tables and progress, nothing
    # in between.
    _patch(monkeypatch, tables=(*provision.PLATFORM_TABLES, "hackathon_ready"), model=True)
    assert provision._verify_ready(card_path.parent, card_path) is True
    out = capsys.readouterr().out
    assert "✗" not in out and "?" not in out
    for table in INTERMEDIATE_TOPICS:
        assert f"table {table}" not in out


@pytest.mark.parametrize(
    "missing",
    [
        "cve_scans",
        "answer_key",
        "web_gateway_decisions",
        "payments_decisions",
        "checkout_decisions",
        "code_security_decisions",
        "progress",
    ],
)
def test_a_missing_platform_table_names_the_platform_team(monkeypatch, capsys, card_path, missing):
    # D-070: the section 6 tables come from the same run as the others, and so do the answer key
    # and the progress table that score them (D-076).
    present = tuple(t for t in provision.PLATFORM_TABLES if t != missing)
    _patch(monkeypatch, tables=present, model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    assert f"✗ table {missing} is missing — ask your platform team to run `uv run create-statements`." in out
    assert out.count("✗") == 1
