"""The answer key (D-076): the records the generator writes to the `answer_key` topic, one topic
for every use case. It holds the anomalies only: an incident gets two records (its start and its
end), a truly HIGH ticket and a critical finding one record each, and everything else none, so
a record's absence says the item is a negative. No lab and no agent reads it; the progress
statement, dashboard and `uv run evaluate` do.

Field names, order and types match sql/source_answer_key.sql and schemas/answer_key.avsc.
"""

from __future__ import annotations

from datagen.engine import Incident


def _epoch_millis(seconds: float) -> int:
    return int(seconds * 1000)


def answer_key_record(
    *,
    event_time: int,
    trace_id: str,
    service_name: str,
    anomaly_type: str,
    expected_action: str,
    started_at: int,
    expected_trigger: str | None = None,
    deadline: int | None = None,
    ended_at: int | None = None,
) -> dict:
    """One `answer_key` record, its fields in the DDL's order. Times are epoch milliseconds.
    Incidents, tickets and findings all build theirs here, so the three never drift apart.
    Only an incident has an expected trigger and a deadline, and only its end record an
    ended_at."""
    return {
        "event_time": event_time,
        "trace_id": trace_id,
        "service_name": service_name,
        "anomaly_type": anomaly_type,
        "expected_action": expected_action,
        "expected_trigger": expected_trigger,
        "started_at": started_at,
        "deadline": deadline,
        "ended_at": ended_at,
    }


def _incident_record(inc: Incident, now: float, ended_at: int | None) -> dict:
    # The deadline is the incident's scheduled end: start + the engine's max_duration (35 s,
    # D-065) in whole seconds, so it follows Config rather than a literal. resolve() moves
    # degradation_end, never scheduled_end, so a correct answer that ends the incident early
    # leaves the deadline where it was.
    return answer_key_record(
        event_time=_epoch_millis(now),
        trace_id=inc.incident_id,
        service_name=inc.service_name,
        anomaly_type=inc.type,
        expected_action=inc.expected_action,
        expected_trigger=inc.expected_trigger,
        started_at=_epoch_millis(inc.degradation_start),
        deadline=_epoch_millis(inc.scheduled_end),
        ended_at=ended_at,
    )


def start_record(inc: Incident, now: float) -> dict:
    """The first record for an incident, written when degradation starts. ended_at is
    null: a consumer reading it knows "something has started, don't know when it ends".
    The second record (end_record) carries the close."""
    return _incident_record(inc, now, ended_at=None)


def end_record(inc: Incident, now: float) -> dict:
    """The second record for an incident, written when degradation ends. It repeats every
    field of the start record, so a consumer that missed the start can still render the span."""
    return _incident_record(inc, now, ended_at=_epoch_millis(inc.degradation_end))
