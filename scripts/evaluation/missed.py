"""What `evaluate` lists under "Missed anomalies": every anomaly in the scored range that its use
case's pipeline didn't answer with the expected action. Each one is reported once, at the first
step that went wrong, with what that step should have produced (expected), what it produced
(received) and the evidence: the numbers the detector saw in each window, or the agent's own
words.

An anomaly is an incident of a metric use case (web-gateway, payments) or a really-HIGH ticket of
checkout (D-076). The steps:

- **Incident.** No rows: its service has no row in any of its windows, so nothing could see it.
  Detection: its expected trigger on one of its first 3 windows (`detection.score_incident`); a
  late detection is a miss too, and so is none at all. Decision: the agent's decision on the
  incident's first window carries the expected action (`decisions.score_decisions`), and a
  ROLLBACK names the previous version. The decision step is judged only when the decision half
  ran: with no metric decision read at all, a detected incident is not a miss.
- **Ticket.** Classification: a HIGH verdict from its lane's classifier. Response: the
  responder's expected action.

Pure functions over the halves' reports, so they're unit-tested offline.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from scripts.evaluation.decisions import AGENT_FOR_TRIGGER, ROLLBACK, DecisionReport, IncidentDecisions
from scripts.evaluation.detection import (
    DETECT_WITHIN_WINDOWS,
    DETECTED,
    ERROR_RATE_HIGH,
    LATE,
    LATENCY_HIGH,
    MISSED,
    NO_DATA,
    TRAFFIC_HIGH,
    TRAFFIC_LOW,
    HealthRow,
    Incident,
    IncidentResult,
)
from scripts.evaluation.tickets import HIGH, TicketResult

NO_ROWS = "no rows"
DETECTION = "detection"
DECISION = "decision"
CLASSIFICATION = "classification"
RESPONSE = "response"

# The row column that carries each trigger's verdict.
STATUS_COLUMN = {
    ERROR_RATE_HIGH: "error_status",
    LATENCY_HIGH: "latency_status",
    TRAFFIC_HIGH: "traffic_status",
    TRAFFIC_LOW: "traffic_status",
}


@dataclass(frozen=True)
class Miss:
    """One anomaly not answered with the expected action, at the step that went wrong."""

    anomaly_id: str
    service_name: str
    what: str  # the anomaly in a few words: its type or ticket, and when
    stage: str
    expected: str
    received: str
    evidence: tuple[str, ...] = ()
    raw: str | None = None  # the agent's raw_response, for --details


def _hms(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%H:%M:%S")


def window_line(inc: Incident, row: HealthRow) -> str:
    """One window of an incident as its detector saw it: the expected trigger's status and the
    numbers behind it, how far from its bound the value stayed when it wasn't flagged, and any
    other signal the window carried."""
    trigger = inc.expected_trigger
    column = STATUS_COLUMN[trigger]
    text = (
        f"window {inc.window_number(row)} (ends {_hms(row.window_end)}): {column} {getattr(row, column) or '-'}, "
        f"{row.describe(trigger)}{_margin(row, trigger)}"
    )
    others = [s for s in row.signals if s != trigger]
    return text + (f"; flagged {', '.join(others)}" if others else "")


def _margin(row: HealthRow, trigger: str) -> str:
    """How far an unflagged value stayed inside its bound: why the window wasn't flagged."""
    if trigger in row.signals:
        return ""
    if trigger == LATENCY_HIGH and None not in (row.avg_latency_ms, row.latency_upper_bound):
        if row.avg_latency_ms <= row.latency_upper_bound:
            return f", {row.latency_upper_bound - row.avg_latency_ms:.0f} ms below the upper bound"
    if trigger == TRAFFIC_LOW and None not in (row.traffic_count, row.traffic_lower_bound):
        if row.traffic_count >= row.traffic_lower_bound:
            return f", {row.traffic_count - row.traffic_lower_bound:.0f} req above the lower bound"
    return ""


def metric_misses(
    detections: list[IncidentResult], rows: list[HealthRow], decisions: DecisionReport | None
) -> list[Miss]:
    """The incidents of `detections` (the scored range's, in start order) not answered with the
    expected action. `rows` are the metric rows, for each incident's windows; `decisions` is the
    decision half's report, None when it didn't run."""
    by_incident: dict[tuple[str, float], IncidentDecisions] = {
        (d.incident.incident_id, d.incident.started_at): d for d in (decisions.incidents if decisions else [])
    }
    out = []
    for result in detections:
        inc = result.incident
        miss = _detection_miss(result, rows)
        if miss is None and decisions is not None:
            miss = _decision_miss(result, by_incident.get((inc.incident_id, inc.started_at)), decisions)
        if miss is not None:
            out.append(miss)
    return out


def _what(inc: Incident) -> str:
    return f"{inc.type} at {_hms(inc.started_at)}, {inc.ended_at - inc.started_at:.0f} s"


def _detection_miss(result: IncidentResult, rows: list[HealthRow]) -> Miss | None:
    inc = result.incident
    if result.status == DETECTED:
        return None
    expected = f"{inc.expected_trigger} on one of its first {DETECT_WITHIN_WINDOWS} windows"
    if result.status == NO_DATA:
        return Miss(inc.incident_id, inc.service_name, _what(inc), NO_ROWS, expected,
                    f"no {inc.service_name} row in any of its windows")  # fmt: skip
    span = sorted({r.window_end: r for r in rows if inc.in_span(r)}.values(), key=lambda r: r.window_end)
    if result.status == MISSED:
        received = f"no {inc.expected_trigger} on any of its {len(span)} windows"
    else:
        assert result.status == LATE
        received = f"{inc.expected_trigger} first on window {result.first_window}"
        span = [r for r in span if inc.window_number(r) <= result.first_window]
    return Miss(inc.incident_id, inc.service_name, _what(inc), DETECTION, expected, received,
                tuple(window_line(inc, r) for r in span))  # fmt: skip


def _decision_miss(result: IncidentResult, item: IncidentDecisions | None, rep: DecisionReport) -> Miss | None:
    inc = result.incident
    agent = AGENT_FOR_TRIGGER.get(inc.expected_trigger, "its agent")
    d = item.headline if item is not None else None
    health = rep.health.get(d.key) if d is not None else result.detected_row
    want = inc.expected_action
    if want == ROLLBACK and health is not None and health.previous_version:
        want += f" to {health.previous_version}"
    if d is None:
        row = result.detected_row
        evidence = (f"{window_line(inc, row)}: no decision answers it",) if row is not None else ()
        return Miss(inc.incident_id, inc.service_name, _what(inc), DECISION, f"{want} from {agent}",
                    "no decision on any of its windows", evidence)  # fmt: skip
    if item.matched and item.target_ok is not False:
        return None
    received = f"{d.action}{f' to {d.target}' if d.target else ''} on window {inc.window_number_at(d.window_end)}"
    if not item.matched and item.any_matched:
        received += f" ({inc.expected_action} only on a later window)"
    if item.matched and d.action != ROLLBACK:
        want += " with no target"
    evidence = [f"given: {rep.context(d)}"]
    if d.trigger != inc.expected_trigger:
        evidence.append(f"answered trigger {d.trigger or '-'}, not {inc.expected_trigger}")
    evidence.append(f"reason: {d.reason or '-'}")
    return Miss(inc.incident_id, inc.service_name, _what(inc), DECISION, f"{want} from {agent}", received,
                tuple(evidence), d.raw_response)  # fmt: skip


def ticket_misses(results: list[TicketResult]) -> list[Miss]:
    """The really-HIGH tickets of `results` (the scored range's) not answered with the expected
    action: classified anything but HIGH, or never classified, then not answered or answered with
    another action."""
    out = []
    for r in results:
        if r.truth != HIGH:
            continue
        if r.verdict != HIGH:
            stage, expected, received = CLASSIFICATION, f"HIGH from the {r.lane} classifier", r.verdict
            answer = r.verdict_record
        elif r.answered_right:
            continue
        else:
            answer = r.decision
            stage, expected = RESPONSE, f"{r.expected_action} from the responder"
            received = None if answer is None else answer.action
        t = r.ticket
        received = received or ("never classified" if stage == CLASSIFICATION else "no answer")
        what = f"{t.priority} ticket at {_hms(t.event_time)}: {t.subject or '-'}"
        if answer is None:
            out.append(Miss(t.ticket_id, "checkout", what, stage, expected, received))
        else:
            out.append(Miss(t.ticket_id, "checkout", what, stage, expected, received,
                            (f"reason: {answer.reason or '-'}",), answer.raw_response))  # fmt: skip
    return out
