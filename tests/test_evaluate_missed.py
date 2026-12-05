"""evaluate's missed anomalies: each anomaly not answered with the expected action, at the step that
went wrong, as expected against received with the evidence. And `--use-case`, which scores one
use case alone."""

from scripts.common.topic_reader import iso
from scripts.evaluation.decisions import ROLLBACK, DecisionRow, score_decisions
from scripts.evaluation.detection import HealthRow, Incident, score
from scripts.evaluation.missed import (
    CLASSIFICATION,
    DECISION,
    DETECTION,
    NO_ROWS,
    RESPONSE,
    Miss,
    metric_misses,
    ticket_misses,
)
from scripts.evaluation.tickets import HIGH, LOW, SCALE_OUT, AnswerKey, Ticket, TicketDecision, TicketResult, Verdict

T0 = 1_800_000_000.0  # a 10-second boundary, 08:00:00 UTC
END = T0 + 10_000


def _health(k, lat="NORMAL", trf="NORMAL", avg=140.0, count=300):
    """A payments `service_health` window k: [T0 + 10k, T0 + 10k + 10)."""
    return HealthRow(
        service_name="payments", window_start=T0 + 10 * k, window_end=T0 + 10 * k + 10, latency_status=lat,
        traffic_status=trf, avg_latency_ms=avg, expected_latency_ms=120.0, latency_upper_bound=160.0,
        traffic_count=count, expected_traffic_count=300.0, traffic_lower_bound=240.0, traffic_upper_bound=360.0,
        version="2.9.5", previous_version="2.9.4", last_change="DEPLOY", seconds_since_deploy=10,
    )  # fmt: skip


def _error_rate(k, status="NORMAL"):
    """A web-gateway `service_error_rate` window k."""
    high = status == "HIGH"
    return HealthRow(
        service_name="web-gateway", window_start=T0 + 10 * k, window_end=T0 + 10 * k + 10, latency_status=None,
        traffic_status=None, traffic_count=500, version="3.4.4", previous_version="3.4.3", last_change="DEPLOY",
        seconds_since_deploy=10, error_status=status, error_count=200 if high else 2, error_rate=0.4 if high else 0.004,
    )  # fmt: skip


def _inc(service="payments", trigger="LATENCY_HIGH", typ="BAD_DEPLOY", action=ROLLBACK, duration=35):
    """An incident 3 s into window 0: its windows end at 08:00:10, 08:00:20, ..."""
    return Incident(
        incident_id="INC1", type=typ, service_name=service, started_at=T0 + 3, ended_at=T0 + 3 + duration,
        expected_trigger=trigger, expected_action=action,
    )  # fmt: skip


def _dec(k, action=ROLLBACK, target="3.4.3", trigger="ERROR_RATE_HIGH", service="web-gateway", agent="release_agent"):
    return DecisionRow(
        window_end=T0 + 10 * k + 10, service_name=service, agent_name=agent, trigger=trigger, action=action,
        target=target, reason="because", raw_response=f"Action: {action}",
    )  # fmt: skip


def _misses(rows, inc, decisions=None) -> list[Miss]:
    """The incident scored by both halves, then its misses; `decisions` None: the decision half didn't run."""
    detections = score(rows, [inc], T0, END).incidents
    rep = None if decisions is None else score_decisions(decisions, rows, [inc], T0, END)
    return metric_misses(detections, rows, rep)


# --- the detection step ---------------------------------------------------------------------------


def test_an_incident_its_service_has_no_row_for_is_missed_for_want_of_rows():
    [miss] = _misses([_error_rate(k) for k in range(10)], _inc())
    assert (miss.anomaly_id, miss.service_name, miss.stage) == ("INC1", "payments", NO_ROWS)
    assert miss.expected == "LATENCY_HIGH on one of its first 3 windows"
    assert miss.received == "no payments row in any of its windows"


def test_a_missed_latency_incident_shows_every_window_and_how_far_below_its_bound_it_stayed():
    [miss] = _misses([_health(k) for k in range(10)], _inc())
    assert (miss.stage, miss.what) == (DETECTION, "BAD_DEPLOY at 08:00:03, 35 s")
    assert miss.received == "no LATENCY_HIGH on any of its 4 windows"
    assert miss.evidence == tuple(
        f"window {n} (ends 08:00:{10 * n}): latency_status NORMAL, 140 ms vs expected 120 (upper 160), "
        "20 ms below the upper bound"
        for n in (1, 2, 3, 4)
    )


def test_a_missed_traffic_drop_names_the_signal_its_windows_carried_instead():
    rows = [_health(k, trf="HIGH" if k == 0 else "NORMAL", count=380 if k == 0 else 260) for k in range(10)]
    [miss] = _misses(rows, _inc(trigger="TRAFFIC_LOW", typ="UPSTREAM_DROP", action="INVESTIGATE_UPSTREAM"))
    assert miss.evidence[0] == (
        "window 1 (ends 08:00:10): traffic_status HIGH, 380 req vs expected 300 (lower 240), "
        "140 req above the lower bound; flagged TRAFFIC_HIGH"
    )
    assert miss.evidence[1].endswith("260 req vs expected 300 (lower 240), 20 req above the lower bound")


def test_a_late_detection_shows_the_windows_up_to_the_first_one_that_caught_it():
    rows = [_health(k, lat="HIGH" if k == 4 else "NORMAL", avg=200.0 if k == 4 else 140.0) for k in range(10)]
    [miss] = _misses(rows, _inc(duration=60))
    assert (miss.stage, miss.received) == (DETECTION, "LATENCY_HIGH first on window 5")
    assert len(miss.evidence) == 5
    assert miss.evidence[-1] == "window 5 (ends 08:00:50): latency_status HIGH, 200 ms vs expected 120 (upper 160)"


def test_a_detected_incident_is_no_miss_when_the_decision_half_did_not_run():
    rows = [_error_rate(k, "HIGH" if k == 0 else "NORMAL") for k in range(10)]
    assert _misses(rows, _inc("web-gateway", "ERROR_RATE_HIGH", "BAD_DEPLOY_ERRORS")) == []


# --- the decision step ----------------------------------------------------------------------------


def _bad_deploy_errors(decisions):
    rows = [_error_rate(k, "HIGH" if k in (0, 1) else "NORMAL") for k in range(10)]
    return _misses(rows, _inc("web-gateway", "ERROR_RATE_HIGH", "BAD_DEPLOY_ERRORS"), decisions)


def test_a_detected_incident_with_no_decision_is_missed_at_the_decision():
    [miss] = _bad_deploy_errors([_dec(7)])  # a decision elsewhere: the agent ran
    assert (miss.stage, miss.expected) == (DECISION, "ROLLBACK to 3.4.3 from release_agent")
    assert miss.received == "no decision on any of its windows"
    assert miss.evidence == (
        "window 1 (ends 08:00:10): error_status HIGH, error rate 40.0 % (200 of 500 requests): no decision answers it",
    )


def test_a_wrong_action_is_missed_with_what_the_agent_was_given_and_its_reason():
    [miss] = _bad_deploy_errors([_dec(0, "OBSERVE", None), _dec(1)])
    assert miss.expected == "ROLLBACK to 3.4.3 from release_agent"
    assert miss.received == "OBSERVE on window 1 (ROLLBACK only on a later window)"
    assert miss.evidence == ("given: error rate 40.0 %, DEPLOY 10s ago", "reason: because")
    assert miss.raw == "Action: OBSERVE"


def test_a_rollback_to_the_wrong_version_is_missed():
    [miss] = _bad_deploy_errors([_dec(0, target="3.4.1")])
    assert (miss.expected, miss.received) == ("ROLLBACK to 3.4.3 from release_agent", "ROLLBACK to 3.4.1 on window 1")


def test_the_right_action_and_target_on_the_first_window_is_no_miss():
    assert _bad_deploy_errors([_dec(0)]) == []


def test_an_answer_to_another_trigger_says_so():
    rows = [_health(k, lat="HIGH" if k == 0 else "NORMAL", avg=200.0) for k in range(10)]
    rows[1] = _health(1, trf="LOW", count=100)
    inc = _inc(trigger="TRAFFIC_LOW", typ="UPSTREAM_DROP", action="INVESTIGATE_UPSTREAM")
    [miss] = _misses(rows, inc, [_dec(0, target="2.9.4", trigger="LATENCY_HIGH", service="payments",
                                      agent="health_agent")])  # fmt: skip
    assert miss.received == "ROLLBACK to 2.9.4 on window 1"
    assert "answered trigger LATENCY_HIGH, not TRAFFIC_LOW" in miss.evidence


# --- tickets --------------------------------------------------------------------------------------


def _ticket(verdict=None, action=None, truth=HIGH, priority="P2"):
    t = Ticket("ZD-1", T0 + 5, priority, "Card payments failing")
    v = None if verdict is None else Verdict("ZD-1", T0 + 5, priority, verdict, "a reason", f"Severity: {verdict}")
    d = None if action is None else TicketDecision("ZD-1", T0 + 5, action, reason="why", raw_response="Action: x")
    key = AnswerKey("ZD-1", "ROLLBACK") if truth == HIGH else None
    return ticket_misses([TicketResult(t, key, v, d)])


def test_a_really_high_ticket_never_classified_is_missed_at_classification():
    [miss] = _ticket()
    assert (miss.anomaly_id, miss.stage) == ("ZD-1", CLASSIFICATION)
    assert miss.what == "P2 ticket at 08:00:05: Card payments failing"
    assert (miss.expected, miss.received, miss.evidence) == ("HIGH from the non-P1 classifier", "never classified", ())


def test_a_really_high_ticket_called_low_is_missed_with_the_classifiers_reason():
    [miss] = _ticket(LOW, priority="P1")
    assert (miss.expected, miss.received) == ("HIGH from the P1 classifier", LOW)
    assert (miss.evidence, miss.raw) == (("reason: a reason",), "Severity: LOW")


def test_a_really_high_ticket_called_high_is_missed_at_the_response_unless_answered_right():
    [unanswered] = _ticket(HIGH)
    assert (unanswered.stage, unanswered.expected, unanswered.received) == (
        RESPONSE, "ROLLBACK from the responder", "no answer"
    )  # fmt: skip
    [wrong] = _ticket(HIGH, SCALE_OUT)
    assert (wrong.received, wrong.evidence) == (SCALE_OUT, ("reason: why",))
    assert _ticket(HIGH, ROLLBACK) == []


def test_a_really_low_ticket_is_no_missed_anomaly_whatever_its_verdict():
    assert _ticket(HIGH, SCALE_OUT, truth=LOW) == [] and _ticket(truth=LOW) == []


# --- evaluate --use-case ----------------------------------------------------------------------------


def _tables():
    """Kafka-shaped records: a quiet minute of both metric tables, with one ended incident per
    metric use case and no decision; one really-HIGH ticket, never classified."""

    def window(k):
        return {"window_start": iso(T0 + 10 * k), "window_end": iso(T0 + 10 * k + 10), "version": "1.0.1",
                "previous_version": "1.0.0", "last_change": "DEPLOY", "seconds_since_deploy": 600}  # fmt: skip

    def incident(trace_id, service, typ, trigger, action):
        return {"event_time": iso(T0 + 300), "trace_id": trace_id, "service_name": service, "anomaly_type": typ,
                "expected_action": action, "expected_trigger": trigger, "started_at": iso(T0 + 300),
                "deadline": None, "ended_at": iso(T0 + 335)}  # fmt: skip

    return {
        "service_health": [{**window(k), "service_name": "payments", "latency_status": "NORMAL",
                            "traffic_status": "NORMAL", "avg_latency_ms": 230.0, "traffic_count": 300}
                           for k in range(100)],
        "service_error_rate": [{**window(k), "service_name": "web-gateway", "traffic_count": 500, "error_count": 2,
                                "error_rate": 0.004, "error_status": "NORMAL"} for k in range(100)],
        "answer_key": [
            incident("INC1", "payments", "BAD_DEPLOY", "LATENCY_HIGH", "ROLLBACK"),
            incident("INC2", "web-gateway", "BAD_DEPLOY_ERRORS", "ERROR_RATE_HIGH", "ROLLBACK"),
            {**incident("ZD-7", "checkout", "HIGH_TICKET", None, "SCALE_OUT"), "ended_at": None},
        ],
        "support_tickets": [{"event_time": iso(T0 + 300), "ticket_id": "ZD-7", "source": "ZENDESK",
                             "service_name": "checkout", "priority": "P1", "subject": "Checkout down"}],
        **{t: [] for t in ("web_gateway_decisions", "payments_decisions", "ticket_verdicts", "ticket_triage",
                           "ticket_backlog", "checkout_decisions")},
    }  # fmt: skip


def _run(monkeypatch, capsys, *argv):
    """Run `evaluate` over fake Kafka reads; the topics it read, and its report."""
    from scripts import evaluate

    tables, read = _tables(), []

    def fake_read(topic, creds, root, upsert=False):
        read.append(topic)
        return tables.get(topic)

    monkeypatch.setattr(evaluate, "_read_table", fake_read)
    evaluate.main(["--to", iso(T0 + 900), *argv])
    return set(read), " ".join(capsys.readouterr().out.split())


def test_each_use_case_reads_only_its_own_tables_and_lists_only_its_own_misses(monkeypatch, capsys):
    read, out = _run(monkeypatch, capsys, "--use-case", "payments")
    assert read == {"service_health", "payments_decisions", "answer_key"}
    assert "Missed anomalies: 1 of 1 incidents" in out and "INC1 payments BAD_DEPLOY" in out and "INC2" not in out

    read, out = _run(monkeypatch, capsys, "--use-case", "web-gateway")
    assert read == {"service_error_rate", "web_gateway_decisions", "answer_key"}
    assert "Missed anomalies: 1 of 1 incidents" in out and "INC2 web-gateway BAD_DEPLOY_ERRORS" in out
    assert "INC1" not in out

    read, out = _run(monkeypatch, capsys, "--use-case", "checkout")
    assert read == {"support_tickets", "answer_key", "ticket_verdicts", "ticket_triage", "ticket_backlog",
                    "checkout_decisions"}  # fmt: skip
    assert "Missed anomalies: 1 of 1 really HIGH tickets" in out and "ZD-7 checkout P1 ticket" in out
    assert "Incidents (detection)" not in out


def test_without_a_use_case_every_one_is_scored(monkeypatch, capsys):
    read, out = _run(monkeypatch, capsys)
    assert {"service_health", "service_error_rate", "support_tickets"} <= read
    assert "Missed anomalies: 2 of 2 incidents" in out and "Missed anomalies: 1 of 1 really HIGH tickets" in out


def test_a_use_case_with_no_rows_says_which_table_is_empty(monkeypatch, capsys):
    import pytest

    from scripts import evaluate

    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: [])
    with pytest.raises(SystemExit) as stop:
        evaluate.main(["--use-case", "payments"])
    assert str(stop.value) == "Nothing to score for payments: `service_health` has no rows yet."
