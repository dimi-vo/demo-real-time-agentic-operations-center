"""evaluate's decision scoring: validity, coverage, per-incident matching.

Section 4 has one agent per use case (D-072): the health agent answers every payments anomaly on
`service_health`, the release agent web-gateway's error-rate breaches on `service_error_rate`.
"""

from dataclasses import replace

import pytest

from scripts.common.topic_reader import iso
from scripts.evaluation.decisions import (
    AGENT_FOR_TRIGGER,
    ALLOWED_ACTIONS,
    HEALTH_AGENT,
    INVALID,
    INVESTIGATE_UPSTREAM,
    OBSERVE,
    RELEASE_AGENT,
    ROLLBACK,
    DecisionRow,
    expected_triggers,
    score_decisions,
)
from scripts.evaluation.detection import (
    ERROR_RATE_HIGH,
    LATENCY_HIGH,
    TRAFFIC_HIGH,
    TRAFFIC_LOW,
    HealthRow,
    Incident,
)
from scripts.evaluation.tickets import SCALE_OUT  # the ticket responder's action, which no metric agent has

T0 = 1_800_000_000.0  # a 10-second boundary


def _row(service, k, lat="NORMAL", trf="NORMAL", version="1.0.1", prev="1.0.0", ssd=600):
    return HealthRow(
        service_name=service, window_start=T0 + 10 * k, window_end=T0 + 10 * k + 10,
        latency_status=lat, traffic_status=trf, avg_latency_ms=100.0, expected_latency_ms=50.0,
        latency_upper_bound=70.0, traffic_count=30, expected_traffic_count=10.0,
        traffic_lower_bound=5.0, traffic_upper_bound=15.0, version=version, seconds_since_deploy=ssd,
        last_change="DEPLOY", previous_version=prev, ready_replicas=3,
    )  # fmt: skip


def _series(service, n, overrides=None):
    overrides = overrides or {}
    return [_row(service, k, **overrides.get(k, {})) for k in range(n)]


def _dec(service, k, trigger="LATENCY_HIGH", action=ROLLBACK, **kw):
    """A decision, from its service's agent: the table names none (D-094)."""
    return DecisionRow(window_end=T0 + 10 * k + 10, service_name=service, trigger=trigger, action=action, **kw)


def _inc(
    service, start_k, start_offset=3, duration=50,
    trigger="LATENCY_HIGH", typ="BAD_DEPLOY", action=ROLLBACK, **kw,
):  # fmt: skip
    start = T0 + 10 * start_k + start_offset
    return Incident(
        incident_id="i1", type=typ, service_name=service, started_at=start, ended_at=start + duration,
        expected_trigger=trigger, expected_action=action, **kw,
    )  # fmt: skip


def _score(decisions, rows, incidents, frm=T0, to=None):
    return score_decisions(decisions, rows, incidents, frm, to if to is not None else T0 + 10_000)


# --- validity ----------------------------------------------------------------------


def test_each_trigger_belongs_to_the_agent_of_its_use_case():
    """D-072: web-gateway's error-rate breach to the release agent, every payments anomaly to the
    health agent. Nothing else: the ticket responder's decisions have their own table (D-073)."""
    assert AGENT_FOR_TRIGGER == {
        ERROR_RATE_HIGH: RELEASE_AGENT,
        LATENCY_HIGH: HEALTH_AGENT,
        TRAFFIC_HIGH: HEALTH_AGENT,
        TRAFFIC_LOW: HEALTH_AGENT,
    }
    assert ALLOWED_ACTIONS[RELEASE_AGENT] == (ROLLBACK, OBSERVE)


def test_a_row_is_its_services_agents_and_a_web_gateway_row_has_its_one_trigger():
    """D-094: neither table names its agent, and web_gateway_decisions writes no trigger."""
    web = DecisionRow.from_record({"window_end": iso(T0 + 10), "service_name": "web-gateway", "action": "OBSERVE"})
    pay = DecisionRow.from_record(
        {"window_end": iso(T0 + 10), "service_name": "payments", "trigger": "TRAFFIC_LOW", "action": "OBSERVE"}
    )
    assert (web.agent_name, web.trigger) == (RELEASE_AGENT, ERROR_RATE_HIGH)
    assert (pay.agent_name, pay.trigger) == (HEALTH_AGENT, TRAFFIC_LOW)


def test_an_action_outside_the_agents_set_is_invalid():
    ok = _dec("payments", 10, action=ROLLBACK)
    # SCALE_OUT is a real action, the ticket responder's, but not one the health agent may take.
    wrong = _dec("payments", 11, action=SCALE_OUT)
    failed = _dec("payments", 12, action=INVALID)
    rep = _score([ok, wrong, failed], _series("payments", 20), [])
    assert rep.agents[HEALTH_AGENT].valid == 1
    assert rep.valid_share == 1 / 3


@pytest.mark.parametrize(
    ("service", "agent", "trigger", "action"),
    [
        ("web-gateway", RELEASE_AGENT, ERROR_RATE_HIGH, None),  # what lab 4.3 writes for a failed call (D-097)
        ("payments", HEALTH_AGENT, "LATENCY_HIGH", "MAYBE"),  # what a team's own INSERT might write
        ("payments", HEALTH_AGENT, "LATENCY_HIGH", ""),
        ("payments", HEALTH_AGENT, "LATENCY_HIGH", None),
    ],
)
def test_a_record_outside_the_vocabulary_reads_invalid_and_counts_as_invalid(service, agent, trigger, action):
    """D-093: evaluate tests the agent's allowed actions, never one value, so a lab INSERT's null for
    a failed call (D-097), any other word and a blank all read as INVALID, the word it prints, and
    none counts as a valid action."""
    d = DecisionRow.from_record(
        {"window_end": iso(T0 + 10), "service_name": service, "trigger": trigger, "action": action}
    )
    assert (d.action, d.valid, d.agent_name) == (INVALID, False, agent)
    rep = _score([d], [], [])
    assert (rep.agents[agent].decisions, rep.agents[agent].valid, rep.agents[agent].actions) == (1, 0, {INVALID: 1})


def test_the_health_agent_may_roll_back_investigate_upstream_or_observe_and_nothing_else():
    # D-072: it answers latency and traffic alike. D-068: SCALE_OUT left with the surges.
    assert ALLOWED_ACTIONS[HEALTH_AGENT] == (ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE)
    rows = _series("payments", 20, {9: {"lat": "HIGH"}, 10: {"trf": "LOW"}, 11: {"trf": "HIGH"}, 12: {"trf": "HIGH"}})
    decisions = [
        _dec("payments", 9, action=ROLLBACK, target="1.0.0"),
        _dec("payments", 10, trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM),
        _dec("payments", 11, trigger="TRAFFIC_HIGH", action=OBSERVE),
        _dec("payments", 12, trigger="TRAFFIC_HIGH", action=SCALE_OUT),
    ]
    rep = _score(decisions, rows, [])
    assert (rep.agents[HEALTH_AGENT].decisions, rep.agents[HEALTH_AGENT].valid) == (4, 3)


def test_a_payments_trigger_the_health_agent_does_not_own_is_unexpected():
    # A team's own INSERT writing web-gateway's trigger on payments: the row it answered is missing.
    wrong = _dec("payments", 10, trigger=ERROR_RATE_HIGH, action=INVESTIGATE_UPSTREAM)
    rep = _score([wrong], _series("payments", 20, {10: {"trf": "LOW"}}), [])
    assert rep.coverage.missing == [("payments", T0 + 110, HEALTH_AGENT, TRAFFIC_LOW)]
    assert rep.coverage.unexpected == [wrong]


# --- coverage ----------------------------------------------------------------------


def test_an_anomalous_health_row_expects_one_trigger_traffic_first():
    """D-072: the trigger sql/payments/05_insert_payments_decisions.sql works out, which tests/test_agent_sql.py
    holds the INSERT to; each one is the health agent's."""
    assert expected_triggers(_row("payments", 1, lat="HIGH")) == (LATENCY_HIGH,)
    assert expected_triggers(_row("payments", 1, trf="LOW")) == (TRAFFIC_LOW,)
    # Latency and traffic both anomalous is a traffic problem.
    assert expected_triggers(_row("payments", 1, lat="HIGH", trf="HIGH")) == (TRAFFIC_HIGH,)
    assert expected_triggers(_row("payments", 1, lat="HIGH", trf="LOW")) == (TRAFFIC_LOW,)
    assert expected_triggers(_row("payments", 1)) == ()
    assert expected_triggers(_row("payments", 1, lat="WARMING_UP", trf="WARMING_UP")) == ()


def test_calls_track_anomalous_rows_not_windows():
    rows = _series("payments", 100, {10: {"lat": "HIGH"}, 20: {"trf": "LOW"}})
    decisions = [
        _dec("payments", 10),
        _dec("payments", 20, trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM),
    ]
    cov = _score(decisions, rows, []).coverage
    assert (cov.expected, cov.decided) == (2, 2)
    assert cov.total_rows == 100  # counted from the first health row, not the first decision
    assert cov.missing == [] and cov.unexpected == []


def test_a_decision_with_the_wrong_trigger_for_its_row_leaves_the_row_missing():
    """D-072: one agent answers both kinds of payments anomaly, so the trigger tells them apart. A
    window flagged in latency and in traffic is a traffic problem, and LATENCY_HIGH is no answer
    to it."""
    rows = _series("payments", 100, {10: {"lat": "HIGH", "trf": "LOW"}})
    wrong = _dec("payments", 10, trigger="LATENCY_HIGH", action=OBSERVE)
    cov = _score([wrong], rows, []).coverage
    assert (cov.expected, cov.decided) == (1, 0)
    assert cov.missing == [("payments", T0 + 110, HEALTH_AGENT, TRAFFIC_LOW)]
    assert cov.unexpected == [wrong]


def test_an_anomalous_row_without_a_decision_is_missing_unless_it_is_recent():
    rows = _series("payments", 100, {5: {"lat": "HIGH"}, 10: {"lat": "HIGH"}, 98: {"lat": "HIGH"}})
    cov = _score([_dec("payments", 5)], rows, [], to=T0 + 1000).coverage
    assert cov.missing == [("payments", T0 + 110, HEALTH_AGENT, LATENCY_HIGH)]
    assert cov.in_flight == 1  # window 98 closes inside the in-flight tail


def test_anomalies_from_before_the_first_decision_are_missing():
    """D-071: the INSERTs read service_health from the earliest offset, so every row in range was
    offered to an agent, those older than the first decision too."""
    rows = _series("payments", 100, {10: {"lat": "HIGH"}, 60: {"lat": "HIGH"}})
    cov = _score([_dec("payments", 60)], rows, []).coverage
    assert cov.counted_from == T0 + 10
    assert (cov.expected, cov.decided) == (2, 1)
    assert cov.missing == [("payments", T0 + 110, HEALTH_AGENT, LATENCY_HIGH)]


def test_coverage_starts_at_the_first_health_row_inside_the_range():
    rows = _series("payments", 100, {10: {"lat": "HIGH"}, 60: {"lat": "HIGH"}})
    cov = _score([_dec("payments", 60)], rows, [], frm=T0 + 300).coverage
    assert cov.counted_from == T0 + 300
    assert (cov.expected, cov.decided) == (1, 1) and cov.missing == []


def test_coverage_is_empty_when_no_agent_ever_answered():
    rows = _series("payments", 100, {10: {"lat": "HIGH"}})
    cov = _score([], rows, []).coverage
    assert cov.counted_from is None and cov.expected == 0 and cov.missing == []


def test_a_decision_on_a_normal_row_is_unexpected():
    rows = _series("payments", 20, {10: {"lat": "HIGH"}})
    rep = _score([_dec("payments", 10), _dec("payments", 15)], rows, [])
    assert [d.window_end for d in rep.coverage.unexpected] == [T0 + 160]


# --- per incident ------------------------------------------------------------------


def test_the_headline_decision_is_the_one_on_the_first_window_of_the_span():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}, 41: {"lat": "HIGH"}})
    inc = _inc("payments", 40, duration=50)
    decisions = [
        _dec("payments", 41, action=OBSERVE),  # later window, listed first
        _dec("payments", 40, action=ROLLBACK, target="1.0.0"),
    ]
    item = _score(decisions, rows, [inc]).incidents[0]
    assert item.headline.action == ROLLBACK
    assert item.matched and item.target_ok is True
    assert item.actions[OBSERVE] == 1


def test_a_rollback_naming_the_wrong_version_fails_the_target_check():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}})
    inc = _inc("payments", 40)
    item = _score([_dec("payments", 40, target="9.9.9")], rows, [inc]).incidents[0]
    assert item.matched and item.target_ok is False


def test_a_rollback_target_is_judged_against_the_health_row_it_answered():
    """D-045: the right target is the Previous Version the agent was given, read from the
    service_health row with the decision's (service_name, window_end); no ground truth."""
    rows = _series("payments", 60, {40: {"lat": "HIGH", "version": "2.0.5", "prev": "2.0.4"}})
    incidents = [_inc("payments", 40), _inc("payments", 99)]  # inside an incident: no false alarm (D-102)
    right = _score([_dec("payments", 40, target="2.0.4")], rows, incidents)
    assert right.bad_targets == []
    wrong = _score([_dec("payments", 40, target="1.0.0")], rows, incidents)
    assert len(wrong.bad_targets) == 1
    # no health row (or no previous version): nothing to check, unless the target is missing
    assert _score([_dec("payments", 99, target="2.0.4")], rows, incidents).bad_targets == []
    assert len(_score([_dec("payments", 99)], rows, incidents).bad_targets) == 1
    no_prev = _series("payments", 60, {40: {"lat": "HIGH", "prev": None}})
    assert _score([_dec("payments", 40, target="2.0.4")], no_prev, incidents).bad_targets == []


def test_only_a_rollback_may_carry_a_target():
    # D-068: no replica count any more. Before, a SCALE_OUT carried the count lab 4.3 computed
    # (9 for 3 replicas at three times the expected load).
    rows = _series("payments", 60, {40: {"trf": "HIGH"}})
    for action in (SCALE_OUT, OBSERVE):
        with_count = _dec("payments", 40, trigger="TRAFFIC_HIGH", action=action, target="9")
        assert _score([with_count], rows, []).bad_targets == [with_count], action
        without = _dec("payments", 40, trigger="TRAFFIC_HIGH", action=action)
        assert _score([without], rows, []).bad_targets == [], action


def test_an_action_that_needs_no_target_is_not_target_checked():
    rows = _series("payments", 60, {40: {"trf": "LOW"}})
    inc = _inc("payments", 40, trigger="TRAFFIC_LOW", typ="UPSTREAM_DROP", action=INVESTIGATE_UPSTREAM)
    d = _dec("payments", 40, trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM)
    item = _score([d], rows, [inc]).incidents[0]
    assert item.matched and item.target_ok is None


def test_a_wrong_headline_still_reports_a_later_matching_window():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}, 41: {"lat": "HIGH"}})
    inc = _inc("payments", 40, duration=50)
    decisions = [_dec("payments", 40, action=OBSERVE), _dec("payments", 41, action=ROLLBACK)]
    item = _score(decisions, rows, [inc]).incidents[0]
    assert not item.matched and item.any_matched


def test_decisions_outside_every_span_are_listed_separately():
    rows = _series("payments", 60, {10: {"lat": "HIGH"}, 40: {"lat": "HIGH"}})
    inc = _inc("payments", 40, duration=50)
    rep = _score([_dec("payments", 10, action=OBSERVE), _dec("payments", 40)], rows, [inc])
    assert len(rep.incidents[0].decisions) == 1
    assert [d.action for d in rep.outside] == [OBSERVE]


def test_an_acting_decision_outside_every_incident_is_a_false_alarm():
    """D-102, progress's rule: a ROLLBACK or an INVESTIGATE_UPSTREAM on a window no incident overlaps
    is a false alarm; an OBSERVE there is right, and an INVALID counts nowhere."""
    rows = _series("payments", 60, {k: {"lat": "HIGH"} for k in (10, 11, 12, 13, 40)})
    inc = _inc("payments", 40, duration=50)
    decisions = [
        _dec("payments", 10),
        _dec("payments", 11, trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM),
        _dec("payments", 12, action=OBSERVE),
        _dec("payments", 13, action=INVALID),
        _dec("payments", 40),
    ]
    rep = _score(decisions, rows, [inc])
    assert [d.action for d in rep.outside] == [ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE, INVALID]
    assert [(d.window_end, d.action) for d in rep.false_alarms] == [
        (T0 + 110, ROLLBACK), (T0 + 120, INVESTIGATE_UPSTREAM)]  # fmt: skip


def test_a_false_alarms_target_is_not_checked():
    """D-102: a ROLLBACK on a breach with no bad release is wrong whatever version it names."""
    rows = [_err("web-gateway", k, "HIGH" if k == 40 else "NORMAL") for k in range(60)]
    for target in ("3.4.3", "9.9.9", None):
        rep = _score([_dec("web-gateway", 40, trigger="ERROR_RATE_HIGH", target=target)], rows, [])
        assert len(rep.false_alarms) == 1 and rep.bad_targets == [], target
    observe = _dec("web-gateway", 40, trigger="ERROR_RATE_HIGH", action=OBSERVE, target="3.4.3")
    assert _score([observe], rows, []).bad_targets == [observe]  # no false alarm: still checked


def test_a_decision_on_an_incident_that_started_before_the_range_is_no_false_alarm():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}, 41: {"lat": "HIGH"}})
    inc = _inc("payments", 40, duration=50)  # started at T0 + 403, before the range
    rep = _score([_dec("payments", 41)], rows, [inc], frm=T0 + 410)
    assert rep.incidents == [] and len(rep.outside) == 1
    assert rep.false_alarms == []


def test_an_incident_on_another_service_claims_nothing():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}})
    inc = _inc("web-gateway", 40, duration=50)
    rep = _score([_dec("payments", 40)], rows, [inc])
    assert rep.incidents[0].decisions == [] and len(rep.outside) == 1
    assert rep.false_alarms == rep.outside  # web-gateway's incident leaves payments' ROLLBACK a false alarm


def test_only_decisions_inside_the_scored_range_count():
    rows = _series("payments", 60, {10: {"lat": "HIGH"}})
    rep = _score([_dec("payments", 10)], rows, [], frm=T0 + 200, to=T0 + 400)
    assert rep.total_decisions == 0


def test_from_record_parses_a_metric_decisions_row():
    d = DecisionRow.from_record(
        {
            "window_end": "2027-01-15T12:00:10Z",
            "service_name": "payments",
            "trigger": "LATENCY_HIGH",
            "action": " rollback ",
            "target": " 2.9.4 ",
            "reason": "The deploy is the prime suspect.",
            "raw_response": "Action: ROLLBACK\nTarget: 2.9.4\nReason: ...",
        }
    )
    assert d.action == ROLLBACK and d.valid and d.agent_name == HEALTH_AGENT
    assert d.target == "2.9.4"
    assert d.key == ("payments", d.window_end)


def test_a_target_on_an_action_that_needs_none_is_flagged():
    """D-034: the SQL stores whatever the agent wrote, so a contradiction is visible."""
    rows = _series("payments", 60, {40: {"lat": "HIGH"}})
    inc = _inc("payments", 40)
    rep = _score([_dec("payments", 40, action=OBSERVE, target="1.0.0")], rows, [inc])
    assert len(rep.bad_targets) == 1
    assert rep.incidents[0].target_ok is False


def test_context_is_what_the_health_agent_was_given_whatever_the_trigger():
    """D-072: its input holds the latency, the request count and the last deploy for every
    trigger, so a traffic decision's context names the deploy too."""
    rows = _series("payments", 60, {40: {"lat": "HIGH"}, 41: {"trf": "LOW"}})
    rep = _score([_dec("payments", 40), _dec("payments", 41, trigger="TRAFFIC_LOW", action=ROLLBACK)], rows, [])
    given = "100ms vs 50ms expected, 30 req vs 10 expected, DEPLOY 600s ago"
    assert [rep.context(d) for d in rep.outside] == [given, given]


def test_a_decision_without_its_health_row_says_so():
    rep = _score([_dec("payments", 40)], [], [])
    assert "no matching service_health or service_error_rate row" in rep.context(rep.outside[0])


# --- the decisions table always exists now (D-050) ----------------------------------


def _main_with_tables(monkeypatch, capsys, decisions, argv=()):
    """Run `evaluate` against fake Kafka reads: real health rows, no incidents."""
    import json
    from pathlib import Path

    from scripts import evaluate

    health = [
        json.loads(line)
        for line in (Path(__file__).parent / "fixtures/dashboard/service_health.jsonl").read_text().splitlines()
        if line.strip()
    ]
    # The decisions are payments' (the fixture's); web-gateway's table is there, empty, with it.
    web_gateway, payments = evaluate.METRIC_DECISIONS
    tables = {
        evaluate.SERVICE_HEALTH: health,
        evaluate.ANSWER_KEY: [],
        web_gateway: None if decisions is None else [],
        payments: decisions,
    }
    # a table not listed doesn't exist, as `_read_table` reports it (service_error_rate here)
    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: tables.get(topic))
    evaluate.main(list(argv))
    return " ".join(capsys.readouterr().out.split())  # rich wraps long lines


def test_an_empty_decisions_topic_skips_the_decision_half(monkeypatch, capsys):
    out = _main_with_tables(monkeypatch, capsys, decisions=[])
    assert "decision half is skipped" in out
    assert "Run the agent INSERTs" in out
    assert "Create it with" not in out  # the table is the platform team's, nobody creates it in a lab


def test_a_missing_decisions_topic_skips_the_decision_half_too(monkeypatch, capsys):
    out = _main_with_tables(monkeypatch, capsys, decisions=None)
    assert "decision half is skipped" in out


def test_the_coverage_section_names_each_missing_call_by_agent_and_trigger(monkeypatch, capsys):
    """The fixture's five payments latency anomalies, 09:46:00 to 09:46:50: the health agent
    answered the first (D-072)."""
    decision = {"window_end": "2026-11-12T09:46:00.000Z", "service_name": "payments",
                "trigger": "LATENCY_HIGH", "action": "ROLLBACK", "target": "2.9.4"}  # fmt: skip
    out = _main_with_tables(monkeypatch, capsys, [decision], ["--to", "2026-11-12T09:50:00Z"])
    assert "1/5 anomalous rows have a decision with the right agent and trigger" in out
    assert "Missing decisions: 4 payments 09:46:10 health_agent LATENCY_HIGH" in out
    assert "One agent per window" not in out  # the key rules it out (D-076)


# --- the release agent: web-gateway's error-rate breaches (D-067, D-072) ---------------


def _err(service, k, status="NORMAL", prev="3.4.3"):
    errors = 200 if status == "HIGH" else 2
    return HealthRow(
        service_name=service, window_start=T0 + 10 * k, window_end=T0 + 10 * k + 10,
        latency_status=None, traffic_status=None, traffic_count=500, error_count=errors,
        error_rate=errors / 500, error_status=status, version="3.4.4", previous_version=prev,
        last_change="DEPLOY", seconds_since_deploy=10,
    )  # fmt: skip


def test_an_error_rate_decision_belongs_to_the_release_agent():
    assert _dec("web-gateway", 40, trigger="ERROR_RATE_HIGH").agent_name == RELEASE_AGENT


def test_a_high_error_rate_row_expects_one_release_agent_call():
    assert expected_triggers(_err("web-gateway", 40, "HIGH")) == (ERROR_RATE_HIGH,)
    assert AGENT_FOR_TRIGGER[ERROR_RATE_HIGH] == RELEASE_AGENT
    assert expected_triggers(_err("web-gateway", 41)) == ()


def test_a_window_found_in_both_tables_expects_one_decision_from_each_tables_agent():
    """An old service_health row for web-gateway, joined to its error-rate row (`merge_rows`):
    each table's anomaly goes to its own agent."""
    merged = replace(_row("web-gateway", 40, lat="HIGH"), error_status="HIGH")
    assert expected_triggers(merged) == (LATENCY_HIGH, ERROR_RATE_HIGH)


def test_an_error_rate_rollback_is_scored_against_the_rows_previous_version():
    rows = [_err("web-gateway", k, "HIGH" if k == 40 else "NORMAL") for k in range(60)]
    inc = _inc("web-gateway", 40, 0, 11, trigger="ERROR_RATE_HIGH", typ="BAD_DEPLOY_ERRORS")
    right = _score([_dec("web-gateway", 40, trigger="ERROR_RATE_HIGH", target="3.4.3")], rows, [inc])
    [item] = right.incidents
    assert item.matched and item.target_ok is True
    assert "error rate 40.0 %" in right.context(item.headline)
    wrong = _score([_dec("web-gateway", 40, trigger="ERROR_RATE_HIGH", target="3.4.4")], rows, [inc])
    assert wrong.incidents[0].target_ok is False
    assert right.coverage.expected == right.coverage.decided == 1


def _main_with_error_rate(monkeypatch, capsys, health, argv=(), high=(40,), decisions=()):
    """Run `evaluate` against fake Kafka reads: lab 2.2's rows for a web-gateway bad deploy
    and its ground truth, with `health` as service_health (None: the table is missing). The rows
    have no service_name, as the table has none (D-099): evaluate adds web-gateway's. Windows
    `high` breach (window 40 is the bad deploy's), and `decisions` are web_gateway_decisions'."""
    from scripts import evaluate
    from scripts.common.topic_reader import iso

    def rec(k, status):
        return {"window_start": iso(T0 + 10 * k), "window_end": iso(T0 + 10 * k + 10), "traffic_count": 500,
                "error_count": 200 if status == "HIGH" else 2,
                "error_rate": 0.4 if status == "HIGH" else 0.004, "error_status": status, "version": "3.4.4",
                "previous_version": "3.4.3", "last_change": "DEPLOY", "seconds_since_deploy": 10}  # fmt: skip

    start = T0 + 400
    # The incident's end record in answer_key (D-076), all nine columns.
    incident = {"event_time": iso(start + 11), "trace_id": "INC0001", "service_name": "web-gateway",
                "anomaly_type": "BAD_DEPLOY_ERRORS", "expected_action": "ROLLBACK",
                "expected_trigger": "ERROR_RATE_HIGH", "started_at": iso(start), "deadline": iso(start + 35),
                "ended_at": iso(start + 11)}  # fmt: skip
    tables = {
        evaluate.SERVICE_ERROR_RATE: [rec(k, "HIGH" if k in high else "NORMAL") for k in range(80)],
        evaluate.ANSWER_KEY: [incident],
        **{topic: [] for topic in evaluate.METRIC_DECISIONS},
        "web_gateway_decisions": list(decisions),
    }
    if health is not None:
        tables[evaluate.SERVICE_HEALTH] = health
    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: tables.get(topic))
    evaluate.main(["--minutes", "11", "--to", iso(T0 + 700), *argv])
    return " ".join(capsys.readouterr().out.split())


def test_evaluate_scores_the_error_rate_table_without_service_health(monkeypatch, capsys):
    out = _main_with_error_rate(monkeypatch, capsys, health=None)
    assert "`service_health` doesn't exist yet" in out and "sql/payments/02_insert_service_health.sql" in out
    assert "BAD_DEPLOY_ERRORS: 1/1 detected within 3 windows" in out


def test_evaluate_lists_breaches_with_no_bad_release_and_false_alarms(monkeypatch, capsys):
    """D-102: window 60 breaches outside every incident (a network fault, in practice): it is listed
    for information, not as a false positive, and the ROLLBACK on it is a false alarm."""
    from scripts import evaluate
    from scripts.common.topic_reader import iso

    decisions = [
        {"window_end": iso(T0 + 410), "action": "ROLLBACK", "target": "3.4.3", "reason": "exceptions"},
        {"window_end": iso(T0 + 610), "action": "ROLLBACK", "target": "3.4.3", "reason": "a release"},
    ]
    out = _main_with_error_rate(monkeypatch, capsys, health=None, high=(40, 60), decisions=decisions)
    assert "web-gateway: breaches with no bad release: 1" in out
    assert "False alarms: 1 (ROLLBACK 1) — an action on a window outside every incident" in out
    assert f"web-gateway {evaluate._t(T0 + 610)} ROLLBACK — error rate 40.0 %, DEPLOY 10s ago" in out
    assert "Action matches ground truth: 1/1 incidents" in out
    assert "Targets" not in out  # the false alarm's target is not checked
    assert "Other decisions outside" not in out


def test_evaluate_dumps_and_rereads_the_error_rate_rows(monkeypatch, capsys, tmp_path):
    import json

    dump = tmp_path / "error_rate.jsonl"
    _main_with_error_rate(monkeypatch, capsys, health=None, argv=["--dump-error-rate", str(dump)])
    rows = [json.loads(line) for line in dump.read_text().splitlines()]
    assert len(rows) == 80 and {r["service_name"] for r in rows} == {"web-gateway"}  # added on read (D-099)


def test_the_metric_half_scores_offline_against_an_answer_key_dump(monkeypatch, capsys, tmp_path):
    """D-076: --dump-answer-key keeps every answer_key record, and --answer-key-rows gives the
    offline metric half its incidents back. lab 2.2's rows read back through --rows score the
    same, since a service_error_rate record reads like a service_health one."""
    from scripts import evaluate
    from scripts.common.topic_reader import iso

    rows, key = tmp_path / "error_rate.jsonl", tmp_path / "answer_key.jsonl"
    dumps = ["--dump-error-rate", str(rows), "--dump-answer-key", str(key)]
    online = _main_with_error_rate(monkeypatch, capsys, None, dumps)
    assert "Wrote 1 rows to" in online and len(key.read_text().splitlines()) == 1

    def no_kafka(topic, creds, root, upsert=False):
        raise AssertionError(f"read {topic} over Kafka offline")

    monkeypatch.setattr(evaluate, "_read_table", no_kafka)
    evaluate.main(["--minutes", "11", "--to", iso(T0 + 700), "--rows", str(rows), "--answer-key-rows", str(key)])
    offline = " ".join(capsys.readouterr().out.split())
    assert "(1 ended incidents)" in offline
    assert "BAD_DEPLOY_ERRORS: 1/1 detected within 3 windows" in offline


# --- the metric decisions: upsert tables (D-076), one per use case read as one (D-091) -------


def _kafka(monkeypatch, topics):
    """Fake what `evaluate._read_table` reads over Kafka (the network boundary, below the upsert
    semantics): `topics` maps a topic to its records as `read_topic(..., keys=True)` returns them,
    keys and tombstones included. Read without keys, a topic gives its values and no tombstone. A
    topic not listed doesn't exist. Returns the (topic, keys) of every read."""
    from scripts.common import credentials, topic_reader
    from scripts.common.topic_reader import KAFKA_KEY, TOMBSTONE

    reads = []

    def read_topic(card, topic, *, timestamps=False, keys=False):
        reads.append((topic, keys))
        if topic not in topics:
            raise topic_reader.TopicNotFound(topic)
        if keys:
            return [dict(r) for r in topics[topic]]
        return [{k: v for k, v in r.items() if k != KAFKA_KEY} for r in topics[topic] if not r.get(TOMBSTONE)]

    monkeypatch.setattr(topic_reader, "read_topic", read_topic)
    monkeypatch.setattr(credentials, "load_card", lambda creds, root: (None, {}))
    return reads


def _keyed(window_end, action="ROLLBACK", written="09:47:00"):
    """A payments_decisions record on the fixture's payments, as read_topic(keys=True) hands it
    over: the value (every column, 'value.fields-include' = 'all'), its Avro key and its Kafka
    timestamp, times as the decoder gives them."""
    from datetime import datetime

    from scripts.common.topic_reader import KAFKA_KEY, KAFKA_TIMESTAMP

    we = datetime.fromisoformat(f"2026-11-12T{window_end}")  # naive: a TIMESTAMP(3)
    return {"window_end": we, "service_name": "payments", "trigger": "LATENCY_HIGH",
            "action": action, "target": "2.9.4" if action == "ROLLBACK" else None, "reason": "r", "raw_response": "",
            KAFKA_KEY: {"window_end": we, "service_name": "payments"},
            KAFKA_TIMESTAMP: datetime.fromisoformat(f"2026-11-12T{written}+00:00")}  # fmt: skip


def _tombstone(window_end):
    from datetime import datetime

    from scripts.common.topic_reader import KAFKA_KEY, TOMBSTONE

    we = datetime.fromisoformat(f"2026-11-12T{window_end}")
    return {TOMBSTONE: True, KAFKA_KEY: {"window_end": we, "service_name": "payments"}}


def test_the_metric_decisions_are_read_as_upsert_tables_and_their_dump_holds_the_rows(
    monkeypatch, capsys, tmp_path
):  # fmt: skip
    """The fixture's five anomalies. The health agent answers 09:46:00, and an older lab 4.3 left
    running answers it later, OBSERVE, and replaces that answer; its 09:46:10 answer is tombstoned
    by a reset; its 09:46:20 answer is written twice, OBSERVE then ROLLBACK, by an INSERT started
    again without a reset. Two rows are left, each the last one written for its key."""
    import json
    from pathlib import Path

    from scripts import evaluate

    health = [json.loads(line) for line in (Path(__file__).parent / "fixtures/dashboard/service_health.jsonl")
              .read_text().splitlines() if line.strip()]  # fmt: skip
    records = [
        _keyed("09:46:00"),
        _keyed("09:46:10"),
        _tombstone("09:46:10"),
        _keyed("09:46:00", action="OBSERVE", written="09:47:05"),
        _keyed("09:46:20", action="OBSERVE"),
        _keyed("09:46:20", written="09:48:00"),
    ]
    web_gateway, payments = evaluate.METRIC_DECISIONS
    reads = _kafka(monkeypatch, {evaluate.SERVICE_HEALTH: health, evaluate.ANSWER_KEY: [],
                                 web_gateway: [], payments: records})  # fmt: skip
    dumps = {name: tmp_path / f"{name}.jsonl" for name in ("health", "key", "decisions")}
    evaluate.main(["--to", "2026-11-12T09:50:00Z", "--dump", str(dumps["health"]),
                   "--dump-answer-key", str(dumps["key"]), "--dump-decisions", str(dumps["decisions"])])  # fmt: skip
    online = " ".join(capsys.readouterr().out.split())
    assert {topic for topic, keys in reads if keys} == {web_gateway, payments}
    assert "2 decisions in the scored range (2 read in total)" in online
    assert "2/5 anomalous rows have a decision with the right agent and trigger" in online
    assert "Missing decisions: 3 payments 09:46:10 health_agent LATENCY_HIGH" in online
    assert "Decisions no anomalous row called for" not in online
    assert "│ health_agent │ 2 │ 100% │ OBSERVE 1, ROLLBACK 1 │" in online  # the stale answer replaced the first

    rows = [json.loads(line) for line in dumps["decisions"].read_text().splitlines()]
    assert [(r["window_end"], r["action"], r["kafka_timestamp"]) for r in rows] == [
        ("2026-11-12T09:46:00.000Z", "OBSERVE", "2026-11-12T09:47:05.000Z"),
        ("2026-11-12T09:46:20.000Z", "ROLLBACK", "2026-11-12T09:48:00.000Z"),
    ]  # the rows in the order they were last written, with nothing of the key but its columns

    evaluate.main(["--to", "2026-11-12T09:50:00Z", "--rows", str(dumps["health"]),
                   "--answer-key-rows", str(dumps["key"]), "--decision-rows", str(dumps["decisions"])])  # fmt: skip
    offline = " ".join(capsys.readouterr().out.split())
    assert online[online.index("Agents") :] == offline[offline.index("Agents") :]


def test_the_decision_half_reads_every_metric_table_as_one_list(monkeypatch, capsys, tmp_path):
    """D-091: one decisions table per use case, read as one list of rows. Neither table has a
    service_name (D-098), so each row gets its table's as it is read, and the dump keeps it. By
    default both tables; --decisions-topic takes a comma-separated list, and --decision-rows
    one, a dump per file, as --dump-decisions writes every table's rows to one."""
    import json
    from pathlib import Path

    from scripts import evaluate

    health = [json.loads(line) for line in (Path(__file__).parent / "fixtures/dashboard/service_health.jsonl")
              .read_text().splitlines() if line.strip()]  # fmt: skip
    web_gateway, payments = evaluate.METRIC_DECISIONS
    rows = {
        web_gateway: {"window_end": "2026-11-12T09:46:00.000Z", "action": "OBSERVE", "target": None},
        payments: {"window_end": "2026-11-12T09:46:00.000Z", "trigger": "LATENCY_HIGH", "action": "ROLLBACK",
                   "target": "2.9.4"},
    }  # fmt: skip
    tables = {evaluate.SERVICE_HEALTH: health, evaluate.ANSWER_KEY: [], **{t: [r] for t, r in rows.items()}}
    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: tables.get(topic))

    def run(*argv):
        evaluate.main(["--to", "2026-11-12T09:50:00Z", *argv])
        return " ".join(capsys.readouterr().out.split())

    dump = tmp_path / "decisions.jsonl"
    both = run("--dump-decisions", str(dump))
    assert f"{web_gateway} + {payments}: 2 decisions in the scored range (2 read in total)" in both
    assert [r["service_name"] for r in map(json.loads, dump.read_text().splitlines())] == ["web-gateway", "payments"]
    assert f"{payments}: 1 decisions in the scored range (1 read in total)" in run("--decisions-topic", payments)
    listed = run("--decisions-topic", f"{payments}, {web_gateway}")
    assert f"{payments} + {web_gateway}: 2 decisions in the scored range (2 read in total)" in listed

    files = {topic: tmp_path / f"{topic}.jsonl" for topic in rows}
    for topic, row in rows.items():  # as --dump-decisions writes them: with the table's service
        files[topic].write_text(json.dumps({**row, "service_name": evaluate.DECISIONS_SERVICE[topic]}) + "\n")
    offline = run("--decision-rows", ",".join(str(f) for f in files.values()))
    assert "2 decisions in the scored range (2 read in total)" in offline
    assert offline[offline.index("Agents") :] == both[both.index("Agents") :]


def test_only_the_incidents_that_started_in_range_are_scored():
    """As the detection half scores them: one before the range is no incident without a decision."""
    before, inside = _inc("payments", 2), replace(_inc("payments", 40), incident_id="i2")
    rep = _score([_dec("payments", 40)], _series("payments", 60), [before, inside], frm=T0 + 300)
    assert [i.incident.incident_id for i in rep.incidents] == ["i2"]
