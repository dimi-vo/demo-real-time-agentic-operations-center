"""Score the ticket pipeline (D-068, D-089): the two classifier lanes' `ticket_verdicts` (both lab
5.1), the router's `ticket_triage` and `ticket_backlog` (lab 5.2) and the responder's
`checkout_decisions` (lab 5.3), against the tickets the generator filed (`support_tickets`) and its
answer key, the `checkout` records of `answer_key` (D-076; until then `ticket_answer_key`, which
held every ticket). D-068 had the responder write into the metric agents' table next to their
decisions; D-073 gave it its own table, shaped by its input (the ticket, then the decision), so no
reader has to tell a ticket row from a window row any more. D-089 gave each SLA its own classifier
lane, both writing `ticket_verdicts`, and replaced lab 5.1's table of P1 tickets with a router
after the agents.

Pure functions over plain data, so they're unit-tested offline. The definitions are:

- **True severity.** HIGH when the answer key holds a record for the ticket, LOW when it
  holds none (D-076): the answer key lists the anomalies only, so a record's absence is what
  says a ticket is LOW. The generator writes the record on the ticket's own tick, so its absence
  is reliable within a second, and the default range leaves out the last 100 s anyway. Since
  D-089 a P2 or P3 can be truly HIGH too: an outage its reporter filed low.
- **Scored tickets.** Every ticket created in the scored range (the metric half's), in the
  **lane** of the priority it was filed with, as the classifier INSERTs filter: P1 tickets in
  the P1 lane, P2 and P3 in the non-P1 lane. Until D-076 a ticket also had to be found in the
  answer key, which then held every ticket; now that it holds the HIGH ones only, a ticket with
  no record is scored as LOW, and that is how a classifier is judged on the LOW tickets.
- **Verdict.** The `severity` of the ticket's first `ticket_verdicts` record: HIGH, LOW or
  INVALID, which is how a record reads any other value, a blank or a lane's
  `INVALID_CHECK_<AGENT>_OUTPUT` included (D-093). A ticket with no verdict written by the end
  of the range plus 30 s is **never classified**, which usually means its lane's INSERT (5.1.2
  or 5.1.3) isn't running; a record read without a Kafka timestamp always counts. A verdict is
  right when it equals the true severity, so INVALID and never classified count as wrong. A
  lane's accuracy = right verdicts / the lane's scored tickets.
- **Outages caught.** The non-P1 lane's truly HIGH tickets called HIGH, out of all of them. The
  others, called LOW or INVALID or never classified, are the **missed outages**. With a 10 %
  base rate, a classifier that always says LOW is 90 % accurate, so accuracy alone hides them.
- **Answers.** A ticket's answer is its `checkout_decisions` row. The table is an upsert table
  keyed by `(event_time, ticket_id)` (D-076), and `evaluate` hands over its rows after upsert
  semantics, so a ticket has one row: the latest value written for it. A 5.3 INSERT started
  again without `uv run reset` replays `ticket_triage` from the earliest offset (D-071) and
  overwrites the first answer instead of adding a second; a reset's tombstone takes the answer
  away until the replay writes it again. The responder's timing comes from that row's Kafka
  timestamp. For really-HIGH tickets classified HIGH, at any priority: answered or not, and right
  when the action is the expected one (INVALID covers a failed call or an action outside the
  three: any value but those, the responder's `INVALID_CHECK_TICKET_RESPONDER_OUTPUT` or a
  blank included, D-093). Responder accuracy = right actions / answered.
  - An answer to a really-LOW ticket called HIGH (a classifier false alarm) is **unexpected**,
    and not scored against the responder.
  - An answer to a ticket with no HIGH verdict is a **routing error**: the 5.3 INSERT reads
    HIGH rows only.
  - Nothing else is checked on a row. `checkout_decisions` has one writer and no agent, trigger
    or target column (D-073), so unlike a metric agent's decision it cannot name the wrong
    agent or carry a stray target, and the misrouted and bad-target checks D-068 needed went
    with the shared table.
- **Routing.** Three checks on the verdicts of tickets created in the range, each with a target
  of none. They replace D-068's filter leaks, the P2 and P3 tickets that got past lab 5.1's old
  P1 filter:
  - **Duplicate verdicts:** a ticket with more than one `ticket_verdicts` record. A lane's
    filter leaks, so both classifiers judged it, or an INSERT ran twice.
  - **Wrong queue:** a LOW record in `ticket_triage`, or a HIGH or INVALID one in
    `ticket_backlog`. The router sends HIGH and INVALID to triage and LOW to the backlog.
  - **Unrouted verdicts:** a ticket whose verdict is in neither queue, written more than 2
    minutes before the newest record read, which stands in for now so that a dump scores the
    same later. A verdict read without a Kafka timestamp is dated by its ticket's `event_time`.
- **Timing.** The medians of ticket `event_time` → its `ticket_verdicts` record's Kafka
  timestamp, per lane, since that is the SLA point; and over both lanes of that → its
  `checkout_decisions` record's Kafka timestamp, the moment the responder answered, which takes
  in the router's hop. The tables keep create-time timestamps, and the ops wall reads them the
  same way.
- **Acceptance.** Each classifier at least 95 %, the non-P1 lane's outages caught at least
  95 %, the responder at least 95 %, and none of each routing problem. A lane with no scored
  ticket reports NO_DATA instead of failing, outages caught does with no truly HIGH P2 or P3,
  and the routing checks do with no scored ticket at all. The responder reports NO_DATA until
  it has answered.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from statistics import median

from opsgen.services import TICKET_SERVICES
from scripts.common.topic_reader import KAFKA_TIMESTAMP, epoch_seconds
from scripts.evaluation.decisions import INVALID, INVESTIGATE_UPSTREAM, ROLLBACK
from scripts.evaluation.detection import NO_DATA, UNLOGGED_TAIL_SECONDS

# The tables labs 5.1 to 5.3 write (D-089): both classifier lanes write ticket_verdicts, the 5.2
# router splits it into ticket_triage and ticket_backlog, and the responder writes checkout_decisions.
TICKET_VERDICTS = "ticket_verdicts"
TICKET_TRIAGE = "ticket_triage"
TICKET_BACKLOG = "ticket_backlog"
CHECKOUT_DECISIONS = "checkout_decisions"  # D-073
TICKET_RESPONDER = "ticket_responder"  # lab 5.3's agent (D-068); checkout_decisions has no agent_name
# The responder's actions (D-068): the section 4 vocabulary's ROLLBACK and INVESTIGATE_UPSTREAM,
# and SCALE_OUT, which no metric agent offers since the surges were retired. They sit here, with
# the table they are written to, since D-073 took them out of the metric agents' table.
SCALE_OUT = "SCALE_OUT"
RESPONDER_ACTIONS = (ROLLBACK, SCALE_OUT, INVESTIGATE_UPSTREAM)
HIGH = "HIGH"
LOW = "LOW"
VERDICTS = (HIGH, LOW)  # either classifier's answers (lab 5.1)
P1 = "P1"
# The two SLA lanes (D-089): the P1 lane takes the P1 tickets, the non-P1 lane every other one.
P1_LANE = "P1"
NON_P1_LANE = "non-P1"
# A verdict counts when it was written by the end of the span plus this grace.
CLASSIFY_GRACE_SECONDS = 30.0
# A verdict in neither queue this long before the newest record read is unrouted (D-089).
ROUTE_GRACE_SECONDS = 120.0
CLASSIFIER_TARGET = 0.95
OUTAGES_CAUGHT_TARGET = 0.95
RESPONDER_TARGET = 0.95
PASS = "PASS"
FAIL = "FAIL"


@dataclass(frozen=True)
class Ticket:
    """A `support_tickets` row."""

    ticket_id: str
    event_time: float
    priority: str
    subject: str | None = None

    @classmethod
    def from_record(cls, rec: dict) -> Ticket:
        return cls(
            ticket_id=rec["ticket_id"],
            event_time=epoch_seconds(rec["event_time"]),
            priority=_text(rec.get("priority")),
            subject=rec.get("subject"),
        )


def lane_of(priority: str) -> str:
    """The lane a ticket filed with this priority goes to, as the classifier INSERTs filter."""
    return P1_LANE if priority == P1 else NON_P1_LANE


@dataclass(frozen=True)
class AnswerKey:
    """A ticket's `answer_key` record (D-076): the ticket is really HIGH, and this is the action
    it calls for. There is no LOW record; a ticket without one is LOW."""

    ticket_id: str
    expected_action: str | None = None

    @classmethod
    def from_record(cls, rec: dict) -> AnswerKey:
        """The topic names its columns for every use case, so the ticket id is its `trace_id`."""
        return cls(ticket_id=rec["trace_id"], expected_action=_text(rec.get("expected_action")) or None)


def answer_keys_from_records(records: Iterable[dict]) -> list[AnswerKey]:
    """The truly HIGH tickets in a set of `answer_key` records (D-076), read from the topic or
    from a `--dump-answer-key` file: the records of the ticket service, checkout. The others
    are incidents and findings. The service tells them apart, not the id: a ServiceNow ticket id
    shares the INC prefix with an incident id. The services come from ops-sim, which writes the
    records, as on the ops wall."""
    return [AnswerKey.from_record(r) for r in records if r.get("service_name") in TICKET_SERVICES and r.get("trace_id")]


@dataclass(frozen=True)
class Verdict:
    """A `ticket_verdicts`, `ticket_triage` or `ticket_backlog` row: a classifier's verdict on one
    ticket. The router copies a verdict as it is, so the three tables share one shape (D-089)."""

    ticket_id: str
    event_time: float
    priority: str
    severity: str
    reason: str | None = None
    raw_response: str | None = None
    written_at: float | None = None  # the record's Kafka timestamp, when it was read with one

    @classmethod
    def from_record(cls, rec: dict) -> Verdict:
        return cls(
            ticket_id=rec["ticket_id"],
            event_time=epoch_seconds(rec["event_time"]),
            priority=_text(rec.get("priority")),
            severity=_answer(rec.get("severity"), VERDICTS),
            reason=rec.get("reason"),
            raw_response=rec.get("raw_response"),
            written_at=epoch_seconds(rec.get(KAFKA_TIMESTAMP)),
        )


@dataclass(frozen=True)
class TicketDecision:
    """A `checkout_decisions` row (D-073): the ticket as `ticket_triage` had it, then the
    responder's answer. Not a `DecisionRow`, whose `from_record` needs the window and the service
    a ticket decision doesn't have. The action is never null in the table; one outside the
    responder's three, a blank included, reads as INVALID, as it does on the ops wall (D-093)."""

    ticket_id: str
    event_time: float  # when the ticket was created, copied from ticket_triage
    action: str
    source: str | None = None
    subject: str | None = None
    reason: str | None = None
    raw_response: str | None = None
    written_at: float | None = None  # the record's Kafka timestamp, when the responder answered

    @classmethod
    def from_record(cls, rec: dict) -> TicketDecision:
        return cls(
            ticket_id=rec["ticket_id"],
            event_time=epoch_seconds(rec["event_time"]),
            action=_answer(rec.get("action"), RESPONDER_ACTIONS),
            source=rec.get("source"),
            subject=rec.get("subject"),
            reason=rec.get("reason"),
            raw_response=rec.get("raw_response"),
            written_at=epoch_seconds(rec.get(KAFKA_TIMESTAMP)),
        )


def _text(v: str | None) -> str:
    return v.strip() if isinstance(v, str) else ""


def _answer(value: str | None, allowed: tuple[str, ...]) -> str:
    """An agent's answer, trimmed and upper-cased, when it is one of its allowed answers, and
    INVALID for anything else, a blank or a lab INSERT's INVALID_CHECK_<AGENT>_OUTPUT included
    (D-093)."""
    answer = _text(value).upper()
    return answer if answer in allowed else INVALID


@dataclass
class TicketTables:
    """The ticket tables, parsed: what the generator filed (`support_tickets`), its answer key
    (the `checkout` records of `answer_key`, D-076), and what labs 5.1 (`ticket_verdicts`, both
    lanes), 5.2 (`ticket_triage` and `ticket_backlog`) and 5.3 (`checkout_decisions`) wrote."""

    tickets: list[Ticket]
    answer_keys: list[AnswerKey]  # the truly HIGH tickets only; every other ticket is LOW
    verdicts: list[Verdict]  # both lanes' verdicts
    triage: list[Verdict]  # the router's HIGH and INVALID verdicts
    backlog: list[Verdict]  # the router's LOW verdicts
    decisions: list[TicketDecision]


def default_range(tickets: list[Ticket], minutes: float) -> tuple[float, float]:
    """The last `minutes` of tickets, ending UNLOGGED_TAIL_SECONDS before the newest one: the
    metric half's rule, for a run that has no metric rows."""
    to = max(t.event_time for t in tickets) - UNLOGGED_TAIL_SECONDS
    return to - minutes * 60.0, to


@dataclass
class TicketResult:
    ticket: Ticket
    answer_key: AnswerKey | None  # None for a really-LOW ticket, which has no record (D-076)
    verdict_record: Verdict | None = None  # the ticket's first ticket_verdicts record, in time
    decision: TicketDecision | None = None  # the responder's answer: the ticket's checkout_decisions row

    @property
    def lane(self) -> str:
        return lane_of(self.ticket.priority)

    @property
    def truth(self) -> str:
        """The true severity: HIGH with an answer-key record, LOW without one (D-076)."""
        return LOW if self.answer_key is None else HIGH

    @property
    def expected_action(self) -> str | None:
        return None if self.answer_key is None else self.answer_key.expected_action

    @property
    def verdict(self) -> str | None:
        """HIGH, LOW or INVALID; None when the ticket was never classified."""
        return self.verdict_record.severity if self.verdict_record is not None else None

    @property
    def classified_right(self) -> bool:
        return self.verdict == self.truth

    @property
    def to_answer(self) -> bool:
        """Really HIGH and classified HIGH: the responder should answer it."""
        return self.truth == HIGH and self.verdict == HIGH

    @property
    def answered_right(self) -> bool:
        return self.decision is not None and self.decision.action == self.expected_action


@dataclass
class LaneReport:
    """One classifier lane's scored tickets (D-089): the P1 lane's P1 tickets, or the non-P1
    lane's P2 and P3 tickets."""

    lane: str
    results: list[TicketResult] = field(default_factory=list)

    @property
    def matrix(self) -> Counter:
        """(true severity, verdict) counts; the verdict is None for never classified."""
        return Counter((r.truth, r.verdict) for r in self.results)

    @property
    def classified_right(self) -> int:
        return sum(r.classified_right for r in self.results)

    @property
    def invalid(self) -> int:
        return sum(r.verdict == INVALID for r in self.results)

    @property
    def never_classified(self) -> int:
        return sum(r.verdict is None for r in self.results)

    @property
    def accuracy(self) -> float | None:
        return self.classified_right / len(self.results) if self.results else None

    @property
    def status(self) -> str:
        return _status(self.accuracy, CLASSIFIER_TARGET)

    @property
    def outages(self) -> list[TicketResult]:
        """The truly HIGH tickets."""
        return [r for r in self.results if r.truth == HIGH]

    @property
    def missed_outages(self) -> list[TicketResult]:
        """Truly HIGH tickets not called HIGH: called LOW or INVALID, or never classified."""
        return [r for r in self.outages if r.verdict != HIGH]

    @property
    def outages_caught(self) -> int:
        return len(self.outages) - len(self.missed_outages)

    @property
    def outages_caught_share(self) -> float | None:
        return self.outages_caught / len(self.outages) if self.outages else None

    @property
    def outages_status(self) -> str:
        return _status(self.outages_caught_share, OUTAGES_CAUGHT_TARGET)

    @property
    def median_to_verdict(self) -> float | None:
        """Ticket `event_time` → the ticket_verdicts record's Kafka timestamp."""
        return _median([r.verdict_record.written_at - r.ticket.event_time for r in self.results
                        if r.verdict_record is not None and r.verdict_record.written_at is not None])  # fmt: skip


@dataclass
class TicketReport:
    range_from: float
    range_to: float
    results: list[TicketResult] = field(default_factory=list)  # every ticket created in the range
    unexpected: list[TicketDecision] = field(default_factory=list)  # answers to really-LOW tickets called HIGH
    routing_errors: list[TicketDecision] = field(default_factory=list)  # answers to tickets with no HIGH verdict
    duplicates: list[tuple[str, str, int]] = field(default_factory=list)  # (ticket_id, priority, verdicts)
    wrong_queue: list[tuple[str, str, str]] = field(default_factory=list)  # (table, ticket_id, severity)
    unrouted: list[Verdict] = field(default_factory=list)  # in neither queue after ROUTE_GRACE_SECONDS

    @property
    def p1(self) -> LaneReport:
        return LaneReport(P1_LANE, [r for r in self.results if r.lane == P1_LANE])

    @property
    def non_p1(self) -> LaneReport:
        return LaneReport(NON_P1_LANE, [r for r in self.results if r.lane == NON_P1_LANE])

    @property
    def to_answer(self) -> list[TicketResult]:
        return [r for r in self.results if r.to_answer]

    @property
    def answered(self) -> list[TicketResult]:
        return [r for r in self.to_answer if r.decision is not None]

    @property
    def right_actions(self) -> int:
        return sum(r.answered_right for r in self.answered)

    @property
    def invalid_actions(self) -> int:
        return sum(r.decision.action not in RESPONDER_ACTIONS for r in self.answered)

    @property
    def responder_accuracy(self) -> float | None:
        return self.right_actions / len(self.answered) if self.answered else None

    @property
    def median_to_action(self) -> float | None:
        """The ticket_verdicts record's Kafka timestamp → the decision's, the router's hop included."""
        return _median([r.decision.written_at - r.verdict_record.written_at for r in self.results
                        if r.verdict_record is not None and r.decision is not None
                        and r.verdict_record.written_at is not None and r.decision.written_at is not None])  # fmt: skip

    @property
    def responder_status(self) -> str:
        return NO_DATA if not self.results else _status(self.responder_accuracy, RESPONDER_TARGET)

    @property
    def duplicates_status(self) -> str:
        return self._none_status(self.duplicates)

    @property
    def wrong_queue_status(self) -> str:
        return self._none_status(self.wrong_queue)

    @property
    def unrouted_status(self) -> str:
        return self._none_status(self.unrouted)

    def _none_status(self, problems: list) -> str:
        return NO_DATA if not self.results else FAIL if problems else PASS


def _status(share: float | None, target: float) -> str:
    return NO_DATA if share is None else PASS if share >= target else FAIL


def _median(values: list[float]) -> float | None:
    return median(values) if values else None


def score_tickets(tables: TicketTables, range_from: float, range_to: float) -> TicketReport:
    """Score the tickets created in `[range_from, range_to)` in both lanes, the answers to them,
    and how their verdicts were routed."""
    tickets = tables.tickets
    keys = {k.ticket_id: k for k in tables.answer_keys}
    cutoff = range_to + CLASSIFY_GRACE_SECONDS
    verdicts: dict[str, Verdict] = {}  # what the classifiers said in time, for the classification
    for v in tables.verdicts:
        if v.written_at is None or v.written_at <= cutoff:
            verdicts.setdefault(v.ticket_id, v)
    # What the responder's INSERT could have seen, for its routing: any HIGH verdict, however late.
    called_high = {v.ticket_id for v in tables.verdicts if v.severity == HIGH}
    in_span = {t.ticket_id for t in tickets if range_from <= t.event_time < range_to}
    # One row per ticket after upsert semantics (D-076), listed in the order they were written. Rows
    # that repeat a ticket can only come from a dump made before D-076: the latest written wins, as
    # upsert would have it.
    scoped = sorted((d for d in tables.decisions if d.ticket_id in in_span), key=_written)
    answers = {d.ticket_id: d for d in scoped}
    rep = TicketReport(range_from, range_to)
    rep.duplicates, rep.wrong_queue, rep.unrouted = _routing(tables, range_from, range_to)
    for tid, d in answers.items():
        if tid not in called_high:
            rep.routing_errors.append(d)
        elif tid not in keys:  # really LOW: the answer key has no record for it (D-076)
            rep.unexpected.append(d)
    for t in sorted(tickets, key=lambda t: t.event_time):
        if not (range_from <= t.event_time < range_to):
            continue
        tid = t.ticket_id
        rep.results.append(TicketResult(t, keys.get(tid), verdicts.get(tid), answers.get(tid)))
    return rep


def _routing(
    tables: TicketTables, range_from: float, range_to: float
) -> tuple[list[tuple[str, str, int]], list[tuple[str, str, str]], list[Verdict]]:
    """The duplicate verdicts, the records in the wrong queue and the unrouted verdicts, for the
    tickets created in the span (D-089)."""

    def in_span(rows: list[Verdict]) -> list[Verdict]:
        return sorted((r for r in rows if range_from <= r.event_time < range_to), key=lambda r: r.event_time)

    verdicts = in_span(tables.verdicts)
    first: dict[str, Verdict] = {}
    for v in verdicts:
        first.setdefault(v.ticket_id, v)
    counts = Counter(v.ticket_id for v in verdicts)
    duplicates = [(tid, v.priority, counts[tid]) for tid, v in first.items() if counts[tid] > 1]
    wrong_queue = [(TICKET_TRIAGE, r.ticket_id, r.severity) for r in in_span(tables.triage) if r.severity == LOW]
    wrong_queue += [(TICKET_BACKLOG, r.ticket_id, r.severity) for r in in_span(tables.backlog) if r.severity != LOW]
    routed = {r.ticket_id for r in (*tables.triage, *tables.backlog)}
    due = _newest(tables) - ROUTE_GRACE_SECONDS
    unrouted = [v for tid, v in first.items() if tid not in routed and _dated(v) <= due]
    return duplicates, wrong_queue, unrouted


def _newest(tables: TicketTables) -> float:
    """The newest record read, which stands in for now: the latest ticket, or the latest record
    any lab wrote, by its Kafka timestamp."""
    rows = (*tables.verdicts, *tables.triage, *tables.backlog, *tables.decisions)
    times = [t.event_time for t in tables.tickets] + [r.written_at for r in rows if r.written_at is not None]
    return max(times, default=float("-inf"))


def _dated(v: Verdict) -> float:
    """When a verdict was written: its Kafka timestamp, or its ticket's event_time without one."""
    return v.written_at if v.written_at is not None else v.event_time


def _written(d: TicketDecision) -> float:
    """Order a ticket's answers by when they were written (file order without timestamps)."""
    return d.written_at if d.written_at is not None else 0.0
