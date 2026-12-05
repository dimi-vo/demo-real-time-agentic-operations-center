"""evaluate's ticket scoring (D-068, D-089): each classifier lane's verdicts against the answer
key, the non-P1 lane's outages caught, the responder's actions, the router's routing and the
two hops' times. Both lanes write `ticket_verdicts`, and the router splits it into
`ticket_triage` and `ticket_backlog`. The responder's answers are `checkout_decisions` rows, its
own table since D-073. The answer key is the checkout records of `answer_key`, which holds the
truly HIGH tickets only: a ticket without a record is LOW (D-076)."""

import pytest

from scripts.common.topic_reader import iso
from scripts.evaluation.decisions import INVALID, INVESTIGATE_UPSTREAM, ROLLBACK
from scripts.evaluation.tickets import (
    SCALE_OUT,
    AnswerKey,
    Ticket,
    TicketDecision,
    TicketTables,
    Verdict,
    answer_keys_from_records,
    score_tickets,
)

T0 = 1_800_000_000.0
HIGH, LOW = "HIGH", "LOW"
# What each lab INSERT writes for a failed call or an answer it can't use (D-093). A record holding
# it, or any other value outside the agent's answers, reads as INVALID.
P1_INVALID = "INVALID_CHECK_P1_TICKET_CLASSIFIER_OUTPUT"
NON_P1_INVALID = "INVALID_CHECK_NON_P1_TICKET_CLASSIFIER_OUTPUT"
RESPONDER_INVALID = "INVALID_CHECK_TICKET_RESPONDER_OUTPUT"


def _id(n: int) -> str:
    return f"ZD-{48215 + n}"


def _ticket(n: int, priority: str = "P1") -> Ticket:
    return Ticket(ticket_id=_id(n), event_time=T0 + 10 * n, priority=priority, subject=f"subject {n}")


def _truth(n: int, severity: str, action: str | None = None) -> list[AnswerKey]:
    """Ticket n's answer key: one record for a HIGH ticket, none for a LOW one (D-076)."""
    return [AnswerKey(ticket_id=_id(n), expected_action=action)] if severity == HIGH else []


def _verdict(n: int, severity: str, after: float | None = 4.0, priority: str = "P1") -> Verdict:
    at = None if after is None else T0 + 10 * n + after
    return Verdict(ticket_id=_id(n), event_time=T0 + 10 * n, priority=priority, severity=severity,
                   reason=f"reason {n}", raw_response=f"Severity: {severity}", written_at=at)  # fmt: skip


def _answer(n: int, action: str, after: float | None = 10.0) -> TicketDecision:
    at = None if after is None else T0 + 10 * n + after
    return TicketDecision(ticket_id=_id(n), event_time=T0 + 10 * n, action=action, source="ZENDESK",
                          subject=f"subject {n}", written_at=at)  # fmt: skip


def _score(cases, non_p1=(), extra_tickets=(), verdicts=(), triage=None, backlog=None, decisions=(), frm=T0,
           to=T0 + 10_000):  # fmt: skip
    """One P1 ticket per case, numbered from 0, then one per `non_p1` case, numbered on and filed
    P2, P3, P2 and so on: (true severity, verdict or None for never classified[, expected
    action[, the responder's action]]). The cases' verdicts come before `verdicts` in
    ticket_verdicts. Unless `triage` or `backlog` is given, the router copies every verdict to its
    queue, as lab 5.2 does."""
    tickets, keys, rows, answers = list(extra_tickets), [], [], list(decisions)
    filed = [("P1", case) for case in cases] + [(("P2", "P3")[i % 2], case) for i, case in enumerate(non_p1)]
    for n, (priority, case) in enumerate(filed):
        truth, verdict, expected, action = (*case, None, None)[:4]
        tickets.append(_ticket(n, priority))
        keys += _truth(n, truth, expected)
        if verdict is not None:
            rows.append(_verdict(n, verdict, priority=priority))
        if action is not None:
            answers.append(_answer(n, action))
    rows += verdicts
    triage = [v for v in rows if v.severity != LOW] if triage is None else list(triage)
    backlog = [v for v in rows if v.severity == LOW] if backlog is None else list(backlog)
    return score_tickets(TicketTables(tickets, keys, rows, triage, backlog, answers), frm, to)


# --- classification --------------------------------------------------------------------


def test_the_two_by_two_counts_true_severity_against_the_verdict():
    rep = _score([(HIGH, HIGH), (HIGH, HIGH), (HIGH, LOW), (LOW, LOW), (LOW, LOW), (LOW, LOW), (LOW, HIGH)])
    assert rep.p1.matrix[(HIGH, HIGH)] == 2
    assert rep.p1.matrix[(HIGH, LOW)] == 1
    assert rep.p1.matrix[(LOW, HIGH)] == 1
    assert rep.p1.matrix[(LOW, LOW)] == 3
    assert (rep.p1.classified_right, len(rep.p1.results)) == (5, 7)


def test_each_ticket_is_scored_in_the_lane_of_the_priority_it_was_filed_with():
    """D-089: the P1 lane takes the P1 tickets and the non-P1 lane the P2 and P3, as the two
    classifier INSERTs filter, and each lane has its own accuracy."""
    rep = _score([(HIGH, HIGH), (LOW, LOW), (LOW, HIGH)],
                 non_p1=[(LOW, LOW), (LOW, LOW), (HIGH, HIGH), (LOW, INVALID)])  # fmt: skip
    assert len(rep.results) == 7
    assert [r.ticket.priority for r in rep.p1.results] == ["P1"] * 3
    assert [r.ticket.priority for r in rep.non_p1.results] == ["P2", "P3", "P2", "P3"]
    assert (rep.p1.classified_right, rep.p1.invalid) == (2, 0)
    assert (rep.non_p1.classified_right, rep.non_p1.invalid, rep.non_p1.accuracy) == (3, 1, 0.75)
    assert rep.non_p1.matrix[(HIGH, HIGH)] == 1 and rep.non_p1.matrix[(LOW, INVALID)] == 1


def test_a_ticket_with_no_answer_key_record_is_scored_as_low():
    """D-076: the answer key holds the HIGH tickets only. A ticket in range with no record is
    still scored, as LOW, which is how a classifier is judged on the LOW tickets."""
    tickets = [_ticket(0), _ticket(1), _ticket(2)]
    verdicts = [_verdict(0, LOW), _verdict(1, HIGH)]
    rep = score_tickets(TicketTables(tickets, _truth(1, HIGH, ROLLBACK), verdicts, [], [], []), T0, T0 + 10_000)
    assert [(r.ticket.ticket_id, r.truth, r.verdict) for r in rep.results] == [
        (_id(0), LOW, LOW), (_id(1), HIGH, HIGH), (_id(2), LOW, None),
    ]  # fmt: skip
    assert rep.results[1].expected_action == ROLLBACK and rep.results[0].expected_action is None
    assert rep.p1.classified_right == 2
    all_low = [_verdict(n, LOW) for n in range(3)]
    no_key = score_tickets(TicketTables(tickets, [], all_low, [], all_low, []), T0, T0 + 10_000)
    assert no_key.p1.accuracy == 1.0  # no HIGH ticket at all: every ticket is LOW, and right


def test_the_answer_key_for_tickets_is_its_checkout_records():
    """D-076: one topic for every use case. A ServiceNow ticket's id shares the INC prefix with an
    incident's, so the service, not the id, says a record is a ticket's. Records written the way
    ops-sim writes them."""
    from opsgen.findings import SERVICE as FINDING_SERVICE
    from opsgen.groundtruth import answer_key_record
    from opsgen.tickets import ANOMALY_TYPE, SERVICE, NewTicket

    ms = int(T0 * 1000)
    high = NewTicket({"event_time": ms, "ticket_id": "INC0041872", "source": "SERVICENOW", "service_name": SERVICE,
                      "priority": "P1", "subject": "s", "description": "d"}, HIGH, SCALE_OUT)  # fmt: skip
    low = NewTicket({**high.ticket, "ticket_id": "ZD-48215"}, LOW, None)
    incident = answer_key_record(event_time=ms, trace_id="INC0041872", service_name="payments",
                                 anomaly_type="BAD_DEPLOY", expected_action=ROLLBACK, started_at=ms,
                                 expected_trigger="LATENCY_HIGH", deadline=ms + 35_000)  # fmt: skip
    finding = answer_key_record(event_time=ms, trace_id="SCAN-000123", service_name=FINDING_SERVICE,
                                anomaly_type="CRITICAL_FINDING", expected_action="PATCH", started_at=ms)  # fmt: skip
    assert low.answer_key is None and high.answer_key["anomaly_type"] == ANOMALY_TYPE
    keys = answer_keys_from_records([incident, finding, high.answer_key, {**incident, "ended_at": ms + 20_000}])
    assert keys == [AnswerKey(ticket_id="INC0041872", expected_action=SCALE_OUT)]


def test_invalid_and_never_classified_count_as_wrong():
    rep = _score([(HIGH, HIGH), (LOW, LOW), (HIGH, INVALID), (LOW, None)])
    assert rep.p1.invalid == 1 and rep.p1.never_classified == 1
    assert rep.p1.matrix[(HIGH, INVALID)] == 1 and rep.p1.matrix[(LOW, None)] == 1
    # never classified is no verdict at all: a verdict is HIGH, LOW or INVALID
    assert [r.verdict for r in rep.results] == [HIGH, LOW, INVALID, None]
    assert rep.p1.accuracy == 0.5


def test_a_verdict_written_more_than_30_s_after_the_span_ends_is_never_classified():
    to = T0 + 100  # tickets 0..9 are in the span
    late, on_time = _verdict(9, LOW, after=41.0), _verdict(8, LOW, after=50.0)  # 131 s and 130 s
    rep = _score([(LOW, None)] * 10, verdicts=[late, on_time], to=to)
    assert len(rep.results) == 10
    assert [r.ticket.ticket_id for r in rep.results if r.verdict is None] == [_id(n) for n in range(8)] + [_id(9)]
    unstamped = _score([(LOW, None)], verdicts=[_verdict(0, LOW, after=None)], to=T0 + 5)
    assert unstamped.p1.never_classified == 0  # no Kafka timestamp to judge it by: it counts


# --- the non-P1 lane's outages caught (D-089) ----------------------------------------------


def test_outages_caught_counts_the_really_high_p2_and_p3_tickets_called_high():
    """A missed outage is a really HIGH P2 or P3 called LOW or INVALID, or never classified. The P1
    lane's own miss (ticket 0) is the P1 classifier's accuracy, not an outage of this lane."""
    rep = _score([(HIGH, LOW)], non_p1=[(HIGH, HIGH), (HIGH, LOW), (LOW, LOW), (HIGH, INVALID), (HIGH, None)])
    lane = rep.non_p1
    assert (lane.outages_caught, len(lane.outages), lane.outages_caught_share) == (1, 4, 0.25)
    assert [(r.ticket.ticket_id, r.ticket.priority) for r in lane.missed_outages] == [
        (_id(2), "P3"), (_id(4), "P3"), (_id(5), "P2"),
    ]  # fmt: skip
    assert lane.outages_status == "FAIL"


def test_a_non_p1_classifier_that_always_says_low_is_90_percent_accurate_and_catches_no_outage():
    """Why outages caught has its own target: at a 10 % base rate, accuracy alone hides misses."""
    rep = _score([], non_p1=[(LOW, LOW)] * 18 + [(HIGH, LOW)] * 2)
    assert (rep.non_p1.accuracy, rep.non_p1.status) == (0.9, "FAIL")
    assert (rep.non_p1.outages_caught_share, rep.non_p1.outages_status) == (0.0, "FAIL")


def test_the_non_p1_lane_passes_at_95_percent_and_fails_below():
    assert _score([], non_p1=[*[(LOW, LOW)] * 19, (LOW, HIGH)]).non_p1.status == "PASS"
    assert _score([], non_p1=[*[(LOW, LOW)] * 18, (LOW, HIGH), (LOW, None)]).non_p1.status == "FAIL"
    caught = [(HIGH, HIGH)] * 19
    assert _score([], non_p1=[*caught, (HIGH, LOW)]).non_p1.outages_status == "PASS"  # 19 of 20
    assert _score([], non_p1=[*caught[:18], (HIGH, LOW), (HIGH, None)]).non_p1.outages_status == "FAIL"


def test_outages_caught_is_no_data_without_a_really_high_p2_or_p3():
    rep = _score([(HIGH, HIGH)], non_p1=[(LOW, LOW), (LOW, LOW)])
    assert rep.non_p1.outages == [] and rep.non_p1.outages_status == "NO_DATA"
    assert rep.non_p1.status == "PASS"
    p1_only = _score([(HIGH, HIGH)])
    assert (p1_only.non_p1.status, p1_only.non_p1.outages_status, p1_only.p1.status) == ("NO_DATA", "NO_DATA", "PASS")


# --- response ----------------------------------------------------------------------------


def test_response_accuracy_is_right_actions_over_answered_high_tickets():
    rep = _score([
        (HIGH, HIGH, ROLLBACK, ROLLBACK),
        (HIGH, HIGH, SCALE_OUT, SCALE_OUT),
        (HIGH, HIGH, INVESTIGATE_UPSTREAM, ROLLBACK),
        (HIGH, HIGH, SCALE_OUT, INVALID),
        (HIGH, HIGH, ROLLBACK),  # not answered (yet)
        (HIGH, LOW, ROLLBACK),  # the classifier missed it: nothing to answer
    ])  # fmt: skip
    assert len(rep.to_answer) == 5
    assert len(rep.answered) == 4
    assert rep.right_actions == 2 and rep.invalid_actions == 1
    assert rep.responder_accuracy == 0.5


def test_the_responder_answers_really_high_tickets_at_any_priority():
    """D-089: the responder reads ticket_triage, which both lanes' HIGH verdicts reach, so a P2 or
    P3 outage called HIGH is one to answer. Unexpected and routing error keep their meaning."""
    rep = _score([(HIGH, HIGH, ROLLBACK, ROLLBACK)], non_p1=[
        (HIGH, HIGH, SCALE_OUT, SCALE_OUT),  # a P2 outage the non-P1 lane caught
        (HIGH, HIGH, INVESTIGATE_UPSTREAM),  # a P3 one, not answered yet
        (LOW, HIGH, None, ROLLBACK),  # a P2 false alarm
        (LOW, LOW, None, ROLLBACK),  # an answer to a P3 with a LOW verdict
    ])  # fmt: skip
    assert [r.ticket.ticket_id for r in rep.to_answer] == [_id(0), _id(1), _id(2)]
    assert len(rep.answered) == 2 and rep.responder_accuracy == 1.0
    assert [d.ticket_id for d in rep.unexpected] == [_id(3)]
    assert [d.ticket_id for d in rep.routing_errors] == [_id(4)]


def test_a_tickets_answer_is_its_row_and_its_timing_that_rows_kafka_timestamp():
    """D-076: checkout_decisions is an upsert table keyed by (event_time, ticket_id), read with upsert
    semantics, so a ticket has one row: the latest value written for it (the upsert tests at the
    end read one from records). Its Kafka timestamp is when the responder answered."""
    rep = _score([(HIGH, HIGH, ROLLBACK)], decisions=[_answer(0, ROLLBACK, after=30.0)])
    assert rep.results[0].decision.action == ROLLBACK and rep.right_actions == 1
    assert rep.median_to_action == 26.0  # the verdict 4 s after the ticket, the answer 30 s after it


def test_were_a_ticket_to_have_two_rows_the_latest_written_would_count():
    """Only a dump made before D-076 holds two rows for one ticket. The latest written wins, as
    upsert would have it, whatever order they were read in; file order without timestamps."""
    second, first = _answer(0, SCALE_OUT, after=30.0), _answer(0, ROLLBACK, after=8.0)
    assert _score([(HIGH, HIGH, ROLLBACK)], decisions=[second, first]).results[0].decision == second
    unstamped = [_answer(0, SCALE_OUT, after=None), _answer(0, ROLLBACK, after=None)]
    assert _score([(HIGH, HIGH, ROLLBACK)], decisions=unstamped).results[0].decision == unstamped[1]


def test_from_record_reads_a_checkout_decisions_row_and_its_kafka_timestamp():
    """The table's seven columns (D-073) and the time the record was written, which is when the
    responder answered. The table never holds a null action; one read as null counts as INVALID,
    as on the ops wall, and so does any other value outside the responder's three (D-093)."""
    d = TicketDecision.from_record({
        "event_time": "2027-01-15T12:00:03.000Z", "ticket_id": "ZD-48215", "source": "ZENDESK",
        "subject": "Checkout is down", "action": " scale_out ", "reason": "Sale traffic.",
        "raw_response": "Action: SCALE_OUT\nReason: Sale traffic.", "kafka_timestamp": "2027-01-15T12:00:12.500Z",
    })  # fmt: skip
    assert (d.ticket_id, d.source, d.subject, d.action, d.reason) == (
        "ZD-48215", "ZENDESK", "Checkout is down", SCALE_OUT, "Sale traffic.",
    )  # fmt: skip
    assert d.written_at - d.event_time == 9.5
    bare = TicketDecision.from_record({"event_time": "2027-01-15T12:00:03Z", "ticket_id": "ZD-48216", "action": None})
    assert bare.action == INVALID and bare.written_at is None  # and read without a Kafka timestamp


@pytest.mark.parametrize("action", [RESPONDER_INVALID, "MAYBE", "OBSERVE", "", "   "])
def test_a_ticket_decision_outside_the_responders_three_reads_invalid_and_counts_as_invalid(action):
    """D-093: the lab's own INVALID_CHECK_TICKET_RESPONDER_OUTPUT, a word a team's own INSERT might
    write, a metric agent's OBSERVE and a blank alike: evaluate tests the responder's answers, never
    one value, and counts them in its INVALID count."""
    d = TicketDecision.from_record({"event_time": iso(T0), "ticket_id": _id(0), "action": action})
    assert d.action == INVALID
    rep = _score([(HIGH, HIGH, ROLLBACK)], decisions=[d])
    assert (len(rep.answered), rep.right_actions, rep.invalid_actions) == (1, 0, 1)


@pytest.mark.parametrize(
    ("priority", "severity"),
    [
        ("P1", P1_INVALID),
        ("P2", NON_P1_INVALID),
        ("P1", "MAYBE"),
        ("P3", "MEDIUM"),
        ("P1", ""),
        ("P2", None),
    ],
)
def test_a_verdict_outside_high_and_low_reads_invalid_and_counts_in_the_invalid_column(priority, severity):
    """D-093: either lane's own invalid value, any other word and a blank read as INVALID, so the
    lane's matrix counts them in its INVALID column and its invalid count, as wrong verdicts."""
    v = Verdict.from_record({"event_time": iso(T0), "ticket_id": _id(0), "priority": priority, "severity": severity})
    assert v.severity == INVALID
    rep = score_tickets(TicketTables([_ticket(0, priority)], [], [v], [v], [], []), T0, T0 + 10_000)
    lane = rep.p1 if priority == "P1" else rep.non_p1
    assert (lane.matrix[(LOW, INVALID)], lane.invalid, lane.classified_right) == (1, 1, 0)


def test_an_answer_to_a_really_low_ticket_called_high_is_unexpected_not_scored():
    rep = _score([(LOW, HIGH, None, SCALE_OUT), (HIGH, HIGH, ROLLBACK, ROLLBACK)])
    assert [d.ticket_id for d in rep.unexpected] == [_id(0)]
    assert len(rep.answered) == 1 and rep.responder_accuracy == 1.0
    assert rep.routing_errors == []


def test_an_answer_to_a_ticket_with_no_high_verdict_is_a_routing_error():
    rep = _score([
        (HIGH, LOW, ROLLBACK, ROLLBACK),  # the 5.3 INSERT answered a LOW verdict
        (LOW, LOW, None, SCALE_OUT),
        (HIGH, None, SCALE_OUT, SCALE_OUT),  # never classified, yet answered
        (HIGH, HIGH, ROLLBACK, ROLLBACK),
    ])  # fmt: skip
    assert [d.ticket_id for d in rep.routing_errors] == [_id(0), _id(1), _id(2)]
    assert rep.unexpected == []
    assert len(rep.answered) == 1


# --- routing (D-089) -------------------------------------------------------------------------


def test_a_ticket_with_more_than_one_verdict_is_a_duplicate():
    """A lane's filter leaks, so both classifiers judged the ticket, or an INSERT ran twice. The
    first verdict is the one scored. A ticket from before the span is not checked."""
    again = [_verdict(1, HIGH, after=6.0, priority="P2"), *[_verdict(2, HIGH, priority="P3")] * 2]
    rep = _score([(LOW, LOW)], non_p1=[(LOW, LOW), (HIGH, HIGH)], verdicts=again)
    assert rep.duplicates == [(_id(1), "P2", 2), (_id(2), "P3", 3)]
    assert rep.non_p1.results[0].verdict == LOW
    assert rep.duplicates_status == "FAIL"
    assert _score([(LOW, LOW)], non_p1=[(LOW, LOW)]).duplicates_status == "PASS"
    before = _score([(LOW, LOW), (LOW, LOW)], verdicts=[_verdict(0, LOW)], frm=T0 + 5)
    assert before.duplicates == [] and before.duplicates_status == "PASS"


def test_triage_holds_only_high_and_invalid_and_the_backlog_only_low():
    high, invalid, low, low2 = _verdict(0, HIGH), _verdict(1, INVALID), _verdict(2, LOW), _verdict(3, LOW)
    rep = _score([(HIGH, None), (HIGH, None), (LOW, None), (LOW, None)], verdicts=[high, invalid, low, low2],
                 triage=[high, invalid, low], backlog=[low2, high])  # fmt: skip
    assert rep.wrong_queue == [("ticket_triage", _id(2), LOW), ("ticket_backlog", _id(0), HIGH)]
    assert rep.wrong_queue_status == "FAIL"
    routed = _score([(LOW, LOW), (HIGH, HIGH), (HIGH, INVALID)])  # as lab 5.2 routes: INVALID to triage
    assert routed.wrong_queue == [] and routed.wrong_queue_status == "PASS"


def test_a_verdict_in_neither_queue_2_minutes_before_the_newest_record_read_is_unrouted():
    """The newest record read stands in for now: here ticket 30, filed 300 s after ticket 0. Ticket
    0's verdict (written at 4 s) and ticket 17's (at 174 s) are older than 2 minutes and in neither
    queue; ticket 18's (at 184 s, 116 s old) may still be on its way. A verdict read without a Kafka
    timestamp is dated by its ticket's event_time: ticket 1's is 290 s old, ticket 19's 110 s."""
    verdicts = [_verdict(0, LOW), _verdict(1, LOW, after=None), _verdict(2, LOW), _verdict(17, HIGH),
                _verdict(18, LOW), _verdict(19, LOW, after=None)]  # fmt: skip
    rep = _score([(LOW, None)] * 31, verdicts=verdicts, triage=[], backlog=[verdicts[2]])
    assert [v.ticket_id for v in rep.unrouted] == [_id(0), _id(1), _id(17)]
    assert rep.unrouted_status == "FAIL"
    at_400_s = [_answer(30, ROLLBACK, after=100.0)]  # a record written at 400 s: tickets 18 and 19 are due too
    later = _score([(LOW, None)] * 31, verdicts=verdicts, triage=[], backlog=[verdicts[2]], decisions=at_400_s)
    assert [v.ticket_id for v in later.unrouted] == [_id(0), _id(1), _id(17), _id(18), _id(19)]
    assert _score([(LOW, LOW), (HIGH, HIGH)]).unrouted_status == "PASS"


# --- timing -----------------------------------------------------------------------------------


def test_ticket_to_verdict_is_a_median_per_lane_and_verdict_to_action_one_over_both():
    """D-089: ticket → verdict per lane, since that is the SLA point; verdict → action stays one
    figure, from the ticket_verdicts record to the answer."""
    verdicts = [_verdict(0, HIGH, after=2.0), _verdict(1, HIGH, after=3.0), _verdict(2, LOW, after=9.0),
                _verdict(3, LOW, after=None), _verdict(5, HIGH, after=5.0, priority="P2"),
                _verdict(6, LOW, after=8.0, priority="P3")]  # fmt: skip
    answers = [_answer(0, ROLLBACK, after=7.0), _answer(1, SCALE_OUT, after=12.0), _answer(5, ROLLBACK, after=12.0)]
    rep = _score([(HIGH, None, ROLLBACK), (HIGH, None, SCALE_OUT), (LOW, None), (LOW, None), (LOW, None)],
                 non_p1=[(HIGH, None, ROLLBACK), (LOW, None)], verdicts=verdicts, decisions=answers)  # fmt: skip
    assert rep.p1.median_to_verdict == 3.0  # 2, 3 and 9 s; ticket 3 has no timestamp, ticket 4 no verdict
    assert rep.non_p1.median_to_verdict == 6.5  # 5 and 8 s
    assert rep.median_to_action == 7.0  # 7 - 2, 12 - 3 and 12 - 5


def test_no_timestamps_no_medians():
    rep = _score([(LOW, None)], verdicts=[_verdict(0, LOW, after=None)])
    assert rep.p1.median_to_verdict is None and rep.non_p1.median_to_verdict is None
    assert rep.median_to_action is None


# --- acceptance --------------------------------------------------------------------------------


def test_no_ticket_in_the_span_is_no_data_not_a_failure():
    rep = _score([(HIGH, None)], non_p1=[(LOW, LOW)], frm=T0 + 1_000)  # both tickets are from before the span
    assert rep.results == []
    statuses = (rep.p1.status, rep.non_p1.status, rep.non_p1.outages_status, rep.responder_status,
                rep.duplicates_status, rep.wrong_queue_status, rep.unrouted_status)  # fmt: skip
    assert statuses == ("NO_DATA",) * 7
    no_p1 = _score([], non_p1=[(LOW, LOW)])
    assert (no_p1.p1.status, no_p1.non_p1.status, no_p1.duplicates_status) == ("NO_DATA", "PASS", "PASS")


def test_the_p1_classifier_passes_at_95_percent_and_fails_below():
    right = [(LOW, LOW)] * 19
    assert _score([*right, (HIGH, LOW)]).p1.status == "PASS"  # 19 of 20
    assert _score([*right[:18], (HIGH, LOW), (LOW, INVALID)]).p1.status == "FAIL"  # 18 of 20
    assert _score([*right[:18], (HIGH, LOW), (LOW, None)]).p1.status == "FAIL"


def test_the_responder_passes_at_95_percent_of_its_answers_and_fails_below():
    right = [(HIGH, HIGH, ROLLBACK, ROLLBACK)] * 19
    assert _score([*right, (HIGH, HIGH, SCALE_OUT, ROLLBACK)]).responder_status == "PASS"
    assert _score([*right[:18], *[(HIGH, HIGH, SCALE_OUT, ROLLBACK)] * 2]).responder_status == "FAIL"
    unanswered = _score([*right, (HIGH, HIGH, SCALE_OUT)])  # one HIGH ticket still waiting: not counted
    assert unanswered.responder_status == "PASS" and len(unanswered.answered) == 19


def test_the_responder_has_no_data_until_it_answers():
    rep = _score([(HIGH, HIGH, ROLLBACK)])
    assert rep.p1.status == "PASS" and rep.responder_status == "NO_DATA"


# --- reading: evaluate's options, hints and report --------------------------------------------


def _answer_key_record(at: float, ticket_id: str, expected: str) -> dict:
    """A truly HIGH ticket's answer_key record, all nine columns as read over Kafka (D-076)."""
    return {"event_time": iso(at), "trace_id": ticket_id, "service_name": "checkout", "anomaly_type": "HIGH_TICKET",
            "expected_action": expected, "expected_trigger": None, "started_at": iso(at), "deadline": None,
            "ended_at": None}  # fmt: skip


def _run_tables(verdicts: dict[int, str] | None = None):
    """Kafka-shaped records of a short run: 20 P1 tickets, the first ten really HIGH, then a P2
    and a P3, the P3 a really HIGH outage. The P1 classifier calls ticket 0 LOW (one wrong verdict
    in twenty) and the non-P1 classifier gets both right, unless `verdicts` maps a ticket to
    another verdict. P1 verdicts are written 4 s after the ticket and non-P1 ones 7 s after; the
    router copies each to its queue a second later. The responder answers every HIGH verdict 6 s
    after it, with the expected action for a really HIGH ticket and SCALE_OUT for a false alarm.
    The newest record is ticket 21's answer, at 223 s."""
    actions = (ROLLBACK, SCALE_OUT, INVESTIGATE_UPSTREAM)
    tables = {name: [] for name in ("support_tickets", "answer_key", "ticket_verdicts", "ticket_triage",
                                    "ticket_backlog", "checkout_decisions")}  # fmt: skip
    for n in range(22):
        at = T0 + 10 * n
        priority = "P1" if n < 20 else "P2" if n == 20 else "P3"
        severity = HIGH if n < 10 or n == 21 else LOW
        expected = actions[n % 3] if severity == HIGH else None
        ticket = {"event_time": iso(at), "ticket_id": _id(n), "source": "ZENDESK", "service_name": "checkout",
                  "priority": priority, "subject": f"subject {n}", "description": f"description {n}"}  # fmt: skip
        tables["support_tickets"].append(ticket)
        if severity == HIGH:  # D-076: a LOW ticket has no answer_key record
            tables["answer_key"].append(_answer_key_record(at, _id(n), expected))
        verdict = (verdicts or {}).get(n, LOW if n == 0 else severity)
        written = at + (4 if priority == "P1" else 7)
        row = {**ticket, "severity": verdict, "reason": f"reason {n}",
               "raw_response": f"Severity: {verdict}\nReason: reason {n}"}  # fmt: skip
        tables["ticket_verdicts"].append({**row, "kafka_timestamp": iso(written)})
        queue = "ticket_backlog" if verdict == LOW else "ticket_triage"
        tables[queue].append({**row, "kafka_timestamp": iso(written + 1)})
        if verdict == HIGH:  # lab 5.3's seven columns (D-073): the ticket from ticket_triage, then the answer
            action = expected or SCALE_OUT
            tables["checkout_decisions"].append({
                "event_time": iso(at), "ticket_id": _id(n), "source": "ZENDESK", "subject": f"subject {n}",
                "action": action, "reason": f"because {n}",
                "raw_response": f"Action: {action}\nReason: because {n}", "kafka_timestamp": iso(written + 6),
            })  # fmt: skip
    return tables


def _health(n):
    """`service_health` records for payments, n quiet windows from T0."""
    return [{"service_name": "payments", "window_start": iso(T0 + 10 * k), "window_end": iso(T0 + 10 * k + 10),
             "latency_status": "NORMAL", "traffic_status": "NORMAL", "avg_latency_ms": 230.0, "traffic_count": 300,
             "version": "2.9.4", "last_change": "INITIAL", "seconds_since_deploy": 600} for k in range(n)]  # fmt: skip


def _main(monkeypatch, capsys, tables, argv=()):
    """Run `evaluate` against fake Kafka reads; a table not in `tables` doesn't exist."""
    from scripts import evaluate

    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: tables.get(topic))
    evaluate.main(["--to", iso(T0 + 1000), *argv])
    return " ".join(capsys.readouterr().out.split())  # rich wraps long lines


def test_evaluate_scores_the_ticket_pipeline_without_any_metric_table(monkeypatch, capsys):
    out = _main(monkeypatch, capsys, _run_tables())
    assert "`service_health` doesn't exist yet" in out and "`service_error_rate` doesn't exist yet" in out
    assert "22 tickets created in the scored range" in out and "20 P1 and 2 P2 or P3" in out
    assert "P1 classifier: 19/20 right (95%, target ≥ 95%)" in out
    assert "Non-P1 classifier: 2/2 right (100%, target ≥ 95%)" in out
    assert "Outages caught: 1/1 (100%, target ≥ 95%)" in out
    assert "Responder: 10/10 answers right (100%, target ≥ 95%)" in out  # ticket 21, a P3, among them
    assert all(f"{check}: 0 (target 0)" in out for check in ("Duplicate verdicts", "Wrong queue", "Unrouted verdicts"))
    assert "ticket → verdict 4.0 s in the P1 lane, 7.0 s in the non-P1 lane; verdict → action 6.0 s" in out


def test_evaluate_lists_a_missed_p3_outage_and_has_no_data_without_one(monkeypatch, capsys):
    missed = _main(monkeypatch, capsys, _run_tables({21: LOW}))
    # ticket 0, a P1 called LOW, and ticket 21
    assert "Missed anomalies: 2 of 11 really HIGH tickets not answered with the expected action" in missed
    assert (
        f"{_id(21)} checkout P3 ticket at 08:03:30: subject 21 — missed at classification "
        "expected: HIGH from the non-P1 classifier received: LOW reason: reason 21" in missed
    )
    assert "Non-P1 classifier: 1/2 right (50%, target ≥ 95%)" in missed
    assert "Outages caught: 0/1 (0%, target ≥ 95%)" in missed
    tables = _run_tables({21: LOW})
    tables["answer_key"].pop()  # ticket 21 is really LOW now: no outage among the P2 and P3
    none = _main(monkeypatch, capsys, tables)
    assert "Non-P1 classifier: 2/2 right" in none
    assert "Missed anomalies: 1 of 10 really HIGH tickets" in none and _id(21) not in none.split("Missed anomalies")[1]
    assert "Outages caught: no really HIGH P2 or P3 ticket in range (NO_DATA)" in none
    assert "Outages caught: NO_DATA (no really HIGH P2 or P3 tickets)" in none


def test_evaluate_reports_the_routing_problems_and_names_the_router_for_unrouted_verdicts(monkeypatch, capsys):
    """Ticket 20 judged twice, and its LOW verdict copied to triage too; ticket 0's verdict (4 s)
    and ticket 10's (104 s) missing from the backlog. The newest record is at 223 s, so ticket
    0's is 219 s old and unrouted, and ticket 10's, 119 s old, may still be on its way."""
    tables = _run_tables()
    [p2] = [r for r in tables["ticket_verdicts"] if r["ticket_id"] == _id(20)]
    tables["ticket_verdicts"].append({**p2, "kafka_timestamp": iso(T0 + 215)})
    tables["ticket_triage"].append({**p2, "kafka_timestamp": iso(T0 + 216)})
    tables["ticket_backlog"] = [r for r in tables["ticket_backlog"] if r["ticket_id"] not in (_id(0), _id(10))]
    out = _main(monkeypatch, capsys, tables)
    assert f"Duplicate verdicts (tickets with more than one ticket_verdicts record): 1 {_id(20)} P2 2 verdicts" in out
    assert f"Wrong queue (LOW in ticket_triage, HIGH or INVALID in ticket_backlog): 1 ticket_triage {_id(20)} " \
           "LOW" in out  # fmt: skip
    assert f"Unrouted verdicts (in neither queue 2 minutes after they were written): 1 {_id(0)} P1 LOW" in out
    assert f"{_id(10)} P1 LOW" not in out
    hint = "Is the router running? Run the statement set in sql/checkout/08_insert_ticket_triage_and_backlog.sql"
    assert hint in out
    assert all(f"{check}: 1 (target 0)" in out for check in ("Duplicate verdicts", "Wrong queue", "Unrouted verdicts"))
    assert hint not in _main(monkeypatch, capsys, _run_tables())


def test_read_topic_can_add_each_records_kafka_timestamp(monkeypatch):
    """Over fake Kafka and Schema Registry clients (the network boundary): the timings need
    the time each verdict and decision was written, which is not a column."""
    from types import SimpleNamespace

    import confluent_kafka
    import confluent_kafka.schema_registry
    import confluent_kafka.schema_registry.avro

    from scripts.common.topic_reader import KAFKA_TIMESTAMP, jsonable, read_topic

    eof = SimpleNamespace(code=lambda: confluent_kafka.KafkaError._PARTITION_EOF)

    def msg(value=None, ts=None):
        return SimpleNamespace(error=lambda: None if value else eof, value=lambda: value, partition=lambda: 0,
                               timestamp=lambda: (1, ts))  # fmt: skip

    class FakeConsumer:
        def __init__(self, conf):
            self.queue = [msg({"ticket_id": "ZD-48215"}, 1_800_000_004_250), msg()]

        def list_topics(self, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions={0: None})})

        def assign(self, partitions):
            pass

        def poll(self, timeout):
            return self.queue.pop(0) if self.queue else None

        def close(self):
            pass

    monkeypatch.setattr(confluent_kafka, "Consumer", FakeConsumer)
    monkeypatch.setattr(confluent_kafka.schema_registry, "SchemaRegistryClient", lambda conf: None)
    monkeypatch.setattr(confluent_kafka.schema_registry.avro, "AvroDeserializer",
                        lambda sr: lambda value, ctx: dict(value))  # fmt: skip
    card = {k: "x" for k in ("AIOPS_KAFKA_BOOTSTRAP", "AIOPS_KAFKA_API_KEY", "AIOPS_KAFKA_API_SECRET",
                             "AIOPS_SCHEMA_REGISTRY_URL", "AIOPS_SR_API_KEY", "AIOPS_SR_API_SECRET")}  # fmt: skip
    assert read_topic(card, "ticket_verdicts") == [{"ticket_id": "ZD-48215"}]
    [stamped] = [jsonable(r) for r in read_topic(card, "ticket_verdicts", timestamps=True)]
    assert stamped == {"ticket_id": "ZD-48215", KAFKA_TIMESTAMP: "2027-01-15T08:00:04.250Z"}


@pytest.mark.parametrize(
    ("table", "hint", "scored"),
    [
        ("support_tickets", "`support_tickets` doesn't exist yet. Ask your platform team to re-apply, then run "
         "ops-sim.", False),
        ("answer_key", "`answer_key` doesn't exist yet. Ask your platform team to re-apply, then run ops-sim.",
         False),
        # A stack applied before D-089, which created ticket_verdicts and ticket_backlog.
        ("ticket_verdicts", "`ticket_verdicts` doesn't exist yet. Ask your platform team to re-apply, then run the "
         "INSERTs in sql/checkout/04_insert_ticket_verdicts_p1.sql (P1 lane) and "
         "sql/checkout/05_insert_ticket_verdicts_non_p1.sql (non-P1 lane).", True),
        ("ticket_triage", "`ticket_triage` doesn't exist yet. Ask your platform team to re-apply, then run the "
         "statement set in sql/checkout/08_insert_ticket_triage_and_backlog.sql.", True),
        ("ticket_backlog", "`ticket_backlog` doesn't exist yet. Ask your platform team to re-apply, then run the "
         "statement set in sql/checkout/08_insert_ticket_triage_and_backlog.sql.", True),
        # A stack applied before D-073, which created the table.
        ("checkout_decisions", "`checkout_decisions` doesn't exist yet. Ask your platform team to re-apply, then run "
         "the INSERT in sql/checkout/11_insert_checkout_decisions.sql.", True),
    ],
)  # fmt: skip
def test_a_missing_ticket_table_names_what_fills_it(monkeypatch, capsys, table, hint, scored):
    tables = {**_run_tables(), "service_health": _health(100)}
    del tables[table]
    out = _main(monkeypatch, capsys, tables)
    assert hint in out
    assert "Pipeline checks" in out  # the metric half runs either way
    assert ("Acceptance (D-068, D-089)" in out) == scored


def test_empty_ticket_tables_name_what_fills_them(monkeypatch, capsys):
    tables = {
        **_run_tables(), "ticket_verdicts": [], "ticket_triage": [], "ticket_backlog": [], "checkout_decisions": []
    }  # fmt: skip
    out = _main(monkeypatch, capsys, tables)
    assert (
        "`ticket_verdicts` has no rows yet. Run the INSERTs in sql/checkout/04_insert_ticket_verdicts_p1.sql "
        "(P1 lane) and sql/checkout/05_insert_ticket_verdicts_non_p1.sql (non-P1 lane) to fill it." in out
    )
    for queue in ("ticket_triage", "ticket_backlog"):
        assert (
            f"`{queue}` has no rows yet. Run the statement set in sql/checkout/08_insert_ticket_triage_and_backlog.sql "
            "to fill it." in out
        )
    assert "`checkout_decisions` has no rows yet. Run the INSERT in sql/checkout/11_insert_checkout_decisions.sql " \
           "to fill it." in out  # fmt: skip
    assert "P1 classifier: 0/20 right" in out and "Non-P1 classifier: 0/2 right" in out  # every ticket never classified
    assert (
        f"{_id(0)} checkout P1 ticket at 08:00:00: subject 0 — missed at classification "
        "expected: HIGH from the P1 classifier received: never classified" in out
    )
    assert "usually because the INSERT in sql/checkout/05_insert_ticket_verdicts_non_p1.sql isn't running" in out
    assert "Responder: NO_DATA" in out and "Unrouted verdicts: 0 (target 0)" in out


def test_with_no_ticket_and_no_metric_rows_there_is_nothing_to_score(monkeypatch, capsys):
    with pytest.raises(SystemExit, match="support_tickets"):
        _main(monkeypatch, capsys, {"support_tickets": []})


def _metric_tables():
    """A payments latency anomaly at window 30 and the health agent's decision on it (D-072)."""
    health = _health(100)
    health[30]["latency_status"] = "HIGH"
    decision = {"window_end": health[30]["window_end"], "service_name": "payments", "agent_name": "health_agent",
                "trigger": "LATENCY_HIGH", "action": "OBSERVE", "target": None, "reason": "r",
                "raw_response": "Action: OBSERVE"}  # fmt: skip
    return {"service_health": health, "answer_key": [], "web_gateway_decisions": [], "payments_decisions": [decision]}


def test_the_metric_half_reads_the_same_with_or_without_the_ticket_tables(monkeypatch, capsys):
    def metric_half(out):
        start = out.index("service_health:")
        return (out[start : out.index("Tickets (")] if "Tickets (" in out else out[start:]).strip()

    alone = _main(monkeypatch, capsys, _metric_tables())
    assert "`support_tickets` doesn't exist yet" in alone and "Acceptance (D-068, D-089)" not in alone
    both = _main(monkeypatch, capsys, {**_metric_tables(), **_run_tables()})  # the tickets' answer key
    assert "1 decisions in the scored range (1 read in total)" in metric_half(both)
    assert metric_half(both) == metric_half(alone)
    assert "P1 classifier: 19/20 right" in both


def test_the_ticket_tables_dump_and_score_the_same_offline(monkeypatch, capsys, tmp_path):
    dumps = {flag: str(tmp_path / f"{name}.jsonl") for flag, name in (
        ("tickets", "support_tickets"), ("answer-key", "answer_key"), ("verdicts", "ticket_verdicts"),
        ("triage", "ticket_triage"), ("backlog", "ticket_backlog"),
        ("checkout-decisions", "checkout_decisions"))}  # fmt: skip
    tables = _run_tables()
    tables["ticket_backlog"].pop(0)  # ticket 0's verdict unrouted: the routing checks score the same offline too
    online = _main(monkeypatch, capsys, tables, [arg for flag, path in dumps.items()
                                                 for arg in (f"--dump-{flag}", path)])  # fmt: skip
    offline = _main(monkeypatch, capsys, {}, [
        "--ticket-rows", dumps["tickets"], "--answer-key-rows", dumps["answer-key"],
        "--verdict-rows", dumps["verdicts"], "--triage-rows", dumps["triage"], "--backlog-rows", dumps["backlog"],
        "--checkout-decision-rows", dumps["checkout-decisions"],
    ])  # fmt: skip
    assert online.count("Wrote 22 rows") == 2  # support_tickets and ticket_verdicts
    assert online.count("Wrote 10 rows") == 2  # ticket_triage and checkout_decisions: the ten HIGH verdicts
    # answer_key, the eleven HIGH tickets and nothing for the LOW ones, and ticket_backlog, one row short
    assert online.count("Wrote 11 rows") == 2
    assert f"Tickets ({dumps['tickets']})".replace(" ", "") in offline.replace(" ", "")  # rich may wrap the path
    assert online[online.index("P1 classifier:") :] == offline[offline.index("P1 classifier:") :]
    assert "ticket → verdict 4.0 s in the P1 lane" in offline  # the Kafka timestamps survive the dump
    assert "Unrouted verdicts: 1 (target 0)" in offline


def test_details_lists_every_wrong_verdict_and_wrong_action_with_the_raw_response(monkeypatch, capsys):
    # The ten really-LOW P1s, each with the P1 lane's own invalid value (D-093): 11 wrong verdicts with ticket 0
    tables = _run_tables({n: P1_INVALID for n in range(10, 20)})
    for rec in tables["ticket_verdicts"][10:20]:
        rec["raw_response"] = "I cannot tell."
    [one] = [d for d in tables["checkout_decisions"] if d["ticket_id"] == _id(1)]
    one["action"], one["raw_response"] = ROLLBACK, "Action: ROLLBACK\nReason: a release went out."
    brief = _main(monkeypatch, capsys, tables)
    full = _main(monkeypatch, capsys, tables, ["--details"])
    # The ten really-LOW P1s called INVALID: their wrong verdicts, ten at most without --details.
    assert f"{_id(19)} P1 expected LOW, received INVALID" in brief and "raw:" not in brief
    assert brief.count("expected LOW, received INVALID") == 10 and "--details lists them all" in brief
    assert full.count("expected LOW, received INVALID") == 10 and full.count("raw: I cannot tell.") == 10
    # The really-HIGH ones are missed anomalies: ticket 0 at classification, ticket 1 at the response.
    assert (
        f"{_id(0)} checkout P1 ticket at 08:00:00: subject 0 — missed at classification expected: HIGH from the "
        "P1 classifier received: LOW reason: reason 0 raw: Severity: LOW Reason: reason 0" in full
    )
    assert (
        f"{_id(1)} checkout P1 ticket at 08:00:10: subject 1 — missed at response expected: SCALE_OUT from the "
        "responder received: ROLLBACK reason: because 1 raw: Action: ROLLBACK Reason: a release went out." in full
    )


def test_evaluate_reports_no_data_when_no_ticket_was_created_in_the_span(monkeypatch, capsys):
    from scripts import evaluate

    tables = _run_tables()
    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: tables.get(topic))
    evaluate.main(["--to", iso(T0 - 100)])
    out = " ".join(capsys.readouterr().out.split())
    assert "0 tickets created in the scored range" in out
    assert "No tickets in the scored range: the ticket half reports NO_DATA" in out
    checks = ("P1 classifier", "Non-P1 classifier", "Outages caught", "Responder", "Duplicate verdicts", "Wrong queue",
              "Unrouted verdicts")  # fmt: skip
    assert all(f"{check}: NO_DATA" in out for check in checks)


def test_unexpected_answers_and_routing_errors_are_listed_by_ticket(monkeypatch, capsys):
    tables = _run_tables({10: HIGH})  # a false alarm on a really-LOW ticket, which the responder answers
    extra = {**tables["checkout_decisions"][0], "action": SCALE_OUT, "kafka_timestamp": iso(T0 + 120)}
    tables["checkout_decisions"].append({**extra, "ticket_id": _id(11), "event_time": iso(T0 + 110)})
    out = _main(monkeypatch, capsys, tables)
    assert f"Unexpected answers (to really-LOW tickets the classifier called HIGH): 1 ({_id(10)})" in out
    assert f"Routing errors (answers to tickets with no HIGH verdict): 1 ({_id(11)})" in out


# --- one answer key for both halves (D-076) ----------------------------------------------------


def test_one_read_of_the_answer_key_serves_both_halves(monkeypatch, capsys):
    """The metric half's incidents and the ticket half's HIGH tickets come from one read of
    answer_key, made after support_tickets, so every ticket read already has its record. Here a
    payments bad deploy at window 30 sits next to the tickets' records; the health agent's
    OBSERVE on it is the wrong action."""
    from scripts import evaluate

    start = T0 + 300
    incident = {"event_time": iso(start), "trace_id": "INC0001", "service_name": "payments",
                "anomaly_type": "BAD_DEPLOY", "expected_action": ROLLBACK, "expected_trigger": "LATENCY_HIGH",
                "started_at": iso(start), "deadline": iso(start + 35), "ended_at": None}  # fmt: skip
    tables = {**_metric_tables(), **_run_tables()}
    tables["answer_key"] += [incident, {**incident, "event_time": iso(start + 20), "ended_at": iso(start + 20)}]
    reads = []

    def read(topic, creds, root, upsert=False):
        reads.append(topic)
        return tables.get(topic)

    monkeypatch.setattr(evaluate, "_read_table", read)
    evaluate.main(["--to", iso(T0 + 1000)])
    out = " ".join(capsys.readouterr().out.split())
    assert reads.count("answer_key") == 1 and reads.index("support_tickets") < reads.index("answer_key")
    assert "Ground truth: answer_key (1 ended incidents)" in out
    assert "BAD_DEPLOY: 1/1 detected within 3 windows" in out
    assert "Action matches ground truth: 0/1 incidents" in out
    assert "P1 classifier: 19/20 right" in out and "Responder: 10/10 answers right" in out


def test_an_answer_key_with_no_checkout_record_scores_every_ticket_as_low(monkeypatch, capsys):
    """All LOW is a possible run, not a missing table: the topic has rows (an incident's here),
    just none for a ticket. In the P1 lane ticket 0 and the ten LOW verdicts are right, in the
    non-P1 lane ticket 20; the responder's ten answers went to tickets that are now really LOW."""
    tables = _run_tables()
    tables["answer_key"] = [{**_answer_key_record(T0, "INC0001", ROLLBACK), "service_name": "web-gateway",
                             "anomaly_type": "BAD_DEPLOY_ERRORS", "expected_trigger": "ERROR_RATE_HIGH"}]  # fmt: skip
    out = _main(monkeypatch, capsys, tables)
    assert "answer_key` has no rows yet" not in out
    assert "22 tickets created in the scored range" in out
    assert "P1 classifier: 11/20 right" in out and "Non-P1 classifier: 1/2 right" in out
    assert "Outages caught: NO_DATA" in out and "Responder: NO_DATA" in out
    assert "Unexpected answers (to really-LOW tickets the classifier called HIGH): 10" in out


def test_an_empty_answer_key_skips_the_ticket_half(monkeypatch, capsys):
    out = _main(monkeypatch, capsys, {**_run_tables(), "answer_key": [], "service_health": _health(100)})
    assert "`answer_key` has no rows yet. Run ops-sim to fill it." in out
    assert "Pipeline checks" in out and "Ground truth: answer_key (0 ended incidents)" in out
    assert "Acceptance (D-068, D-089)" not in out


def test_scoring_a_dump_offline_needs_the_answer_key_dump(monkeypatch, tmp_path):
    """Offline, nothing else holds the ground truth, for the metric half or the ticket half."""
    import json

    from scripts import evaluate

    def no_kafka(topic, creds, root, upsert=False):
        raise AssertionError(f"read {topic} over Kafka offline")

    monkeypatch.setattr(evaluate, "_read_table", no_kafka)
    files = {}
    for flag, records in (("--rows", _health(100)), ("--ticket-rows", _run_tables()["support_tickets"])):
        files[flag] = tmp_path / f"{flag[2:]}.jsonl"
        files[flag].write_text("".join(json.dumps(r) + "\n" for r in records))
        with pytest.raises(SystemExit, match="needs --answer-key-rows FILE as well: a dump of `answer_key` made with "
                                             "--dump-answer-key"):  # fmt: skip
            evaluate.main([flag, str(files[flag])])


def test_help_lists_the_answer_key_and_ticket_table_options_and_no_incident_or_p1_tickets_options(capsys):
    """D-089: ticket_verdicts and ticket_backlog have the options every ticket table has, and the
    p1_tickets ones went with the table."""
    from scripts import evaluate

    with pytest.raises(SystemExit):
        evaluate.main(["--help"])
    text = capsys.readouterr().out
    assert all(flag in text for flag in ("--answer-key-topic", "--answer-key-rows", "--dump-answer-key"))
    assert "--incidents" not in text and "--dump-incidents" not in text
    for table in ("verdict", "backlog"):
        plural = "verdicts" if table == "verdict" else table
        assert all(flag in text for flag in (f"--{plural}-topic", f"--{table}-rows", f"--dump-{plural}"))
    assert "p1-ticket" not in text and "p1_tickets" not in text


# --- checkout_decisions is an upsert table (D-076) ----------------------------------------------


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


def _keyed(record: dict) -> dict:
    """A checkout_decisions record as read_topic(keys=True) hands it over: the value (every column,
    'value.fields-include' = 'all') and its Avro key, (event_time, ticket_id)."""
    from scripts.common.topic_reader import KAFKA_KEY

    return {**record, KAFKA_KEY: {"event_time": record["event_time"], "ticket_id": record["ticket_id"]}}


def _tombstone(record: dict) -> dict:
    """`uv run reset`'s tombstone for a checkout_decisions record's key."""
    from scripts.common.topic_reader import KAFKA_KEY, TOMBSTONE

    return {TOMBSTONE: True, KAFKA_KEY: {"event_time": record["event_time"], "ticket_id": record["ticket_id"]}}


def test_checkout_decisions_is_read_as_an_upsert_table_and_its_dump_holds_the_rows(monkeypatch, capsys, tmp_path):
    """The short run's ten answers, then: ticket 1's answer overwritten with a wrong one by a 5.3
    INSERT started again without a reset; ticket 2's tombstoned by a reset and never written
    again; ticket 3's tombstoned and written again by the replay, 20 s later. Each ticket is
    scored on its row: the latest value, and its Kafka timestamp."""
    import json

    from scripts import evaluate

    tables = _run_tables()
    first = {r["ticket_id"]: r for r in tables["checkout_decisions"]}
    again = {**first[_id(1)], "action": ROLLBACK, "kafka_timestamp": iso(T0 + 400)}
    replay = {**first[_id(3)], "kafka_timestamp": iso(T0 + 30 + 30)}
    records = [_keyed(r) for r in tables["checkout_decisions"]]
    records += [_keyed(again), _tombstone(first[_id(2)]), _tombstone(first[_id(3)]), _keyed(replay)]
    reads = _kafka(monkeypatch, {**tables, "checkout_decisions": records})
    dump = tmp_path / "checkout_decisions.jsonl"
    online = _main_over(evaluate, capsys, ["--dump-checkout-decisions", str(dump)])
    assert {topic for topic, keys in reads if keys} == {"checkout_decisions"}
    assert "Wrote 9 rows to" in online  # ten answers, one deleted for good
    assert "10 to answer: 9 answered, 8 with the expected action" in online
    assert f"{_id(2)} checkout P1 ticket at 08:00:20: subject 2 — missed at response" in online
    assert "expected: INVESTIGATE_UPSTREAM from the responder received: no answer" in online
    assert "expected: SCALE_OUT from the responder received: ROLLBACK reason: because 1" in online
    assert "verdict → action 6.0 s" in online  # the median: ticket 1's overwrite and 3's replay took longer

    rows = [json.loads(line) for line in dump.read_text().splitlines()]
    assert [r["ticket_id"] for r in rows] == [_id(n) for n in (4, 5, 6, 7, 8, 9, 21, 1, 3)]  # as last written
    assert {k for r in rows for k in r} == {*first[_id(1)]}  # the columns and the Kafka timestamp, no key
    assert rows[-2]["action"] == ROLLBACK and rows[-1]["kafka_timestamp"] == iso(T0 + 60)


def _main_over(evaluate, capsys, argv=()):
    """Run `evaluate` over the faked Kafka reads, the short run's range."""
    evaluate.main(["--to", iso(T0 + 1000), *argv])
    return " ".join(capsys.readouterr().out.split())
