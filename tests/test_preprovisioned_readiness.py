"""Readiness check behaviour: table check uses one Flink `SHOW TABLES`, both table and
model errors surface with `?` instead of being mistaken for "missing" (D-020)."""

from __future__ import annotations

from pathlib import Path

import pytest
import requests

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


def test_the_two_output_tables_are_checked_and_a_missing_one_names_the_platform_team(
    monkeypatch, capsys, card_path
):
    _patch(monkeypatch, tables=provision.SOURCE_TABLES, model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    for table in ("service_health", "remediation_decisions"):
        assert f"✗ table {table} is missing — ask your platform team to re-run their apply." in out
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
    )


def test_the_ticket_and_cve_output_tables_are_checked_too():
    # D-089: lab 5.1's two lanes fill ticket_verdicts and lab 5.2's router ticket_triage and
    # ticket_backlog; D-073: lab 5.3 fills ticket_decisions; D-070 and D-088: lab 6.1 fills
    # cve_findings and critical_cves and lab 6.4 patch_decisions. Terraform creates all seven.
    assert provision.OUTPUT_TABLES == (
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


def test_the_progress_table_is_checked_too():
    # D-076: Terraform creates progress, the running score, with the other tables and starts the
    # INSERT that fills it, so a missing one means the apply never finished.
    assert provision.PROGRESS_TABLE == "progress"
    assert provision.PLATFORM_TABLES == (*provision.SOURCE_TABLES, *provision.OUTPUT_TABLES, "progress")
    assert len(provision.PLATFORM_TABLES) == 16


def test_a_missing_ticket_output_table_names_the_platform_team(monkeypatch, capsys, card_path):
    present = tuple(t for t in provision.PLATFORM_TABLES if t != "ticket_triage")
    _patch(monkeypatch, tables=present, model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    assert "✗ table ticket_triage is missing — ask your platform team to re-run their apply." in out
    assert "✓ table ticket_verdicts" in out


@pytest.mark.parametrize("missing", ["cve_scans", "answer_key", "critical_cves", "patch_decisions", "progress"])
def test_a_missing_cve_table_names_the_platform_team(monkeypatch, capsys, card_path, missing):
    # D-070: the three section 6 tables come from the same apply as the others, and so do the
    # answer key and the progress table that score them (D-076).
    present = tuple(t for t in provision.PLATFORM_TABLES if t != missing)
    _patch(monkeypatch, tables=present, model=True)
    assert provision._verify_ready(card_path.parent, card_path) is False
    out = capsys.readouterr().out
    assert f"✗ table {missing} is missing — ask your platform team to re-run their apply." in out
    assert out.count("✗") == 1
