"""Score the metric agents' decisions, `web_gateway_decisions` and `payments_decisions`, against
the generator's ground truth (the incidents in `answer_key`, D-076) and against the
`service_health` and `service_error_rate` rows the agents were supposed to see.
The two tables hold the two lab 4.3 agents' decisions, one table per use case (D-091), in one
shape, and nothing else: since D-073 each use case has its own decisions table, so the ticket
responder (lab 5.3) writes `checkout_decisions`, which `tickets.py` scores. `evaluate` hands
over both tables' rows in one list, each with its table's service: neither table writes it, since
each holds one service (D-098). Each is an upsert table keyed by `window_end` (D-076), and
`evaluate` hands over its rows after upsert semantics: the latest value per key, the keys a reset
tombstoned left out. So each window of a service has one decision at most.

Pure functions over plain data, so they're unit-tested offline. The definitions (D-032)
are:

- **Valid action.** The parsed `action` is one of the agent's allowed actions, and anything
  else, a blank or a null included, is invalid (D-093). Each lab INSERT writes the action as it
  parsed, null for a failed agent call or an answer that did not parse (D-097), and a team's
  own INSERT may write anything, so no one value is tested. A row reads any action
  outside the section 4 vocabulary as `INVALID`, the word `evaluate` prints for it. Brief
  section 11 wants at least 95% valid.
- **Agent and trigger.** One agent per use case (D-072): `ERROR_RATE_HIGH` (D-067), web-gateway's
  error-rate breach, belongs to the release agent; `LATENCY_HIGH`, `TRAFFIC_HIGH` and
  `TRAFFIC_LOW`, the anomalies the ARIMA detector flags on payments, to the health agent. Neither
  table names its agent, and web_gateway_decisions has no trigger column (D-094): a row's agent
  is its service's (`AGENT_FOR_SERVICE`), and a web-gateway row's trigger is `ERROR_RATE_HIGH`.
  Since the table says the agent, no routing check is left: a payments trigger the health agent
  doesn't own is unexpected in coverage (below), and its row counts as missing.
  The key (D-076) rules out a window answered twice: a second write for a key replaces the
  first.
- **Coverage.** Every anomalous row should produce a decision, from its table's agent and with
  the trigger its 4.3 INSERT works out for it, and no other row should produce any: agent calls
  track anomalies, not windows. A `service_health` row flagged in latency or traffic
  *expects* a health agent decision whose trigger puts traffic first: `TRAFFIC_LOW`
  when `traffic_status` is LOW, `TRAFFIC_HIGH` when it is HIGH, and `LATENCY_HIGH` only when
  traffic is not flagged. A `service_error_rate` row whose `error_status` is HIGH expects a
  release agent decision, `ERROR_RATE_HIGH`. Since D-072 one agent answers both kinds of
  payments anomaly, so the trigger, not the agent, says which kind it was: a decision counts
  only with the right agent and the right trigger, and one with the wrong trigger for its row
  leaves that row's decision missing and is itself unexpected.
  Coverage is counted **from the first health row in range** (D-071): the INSERT statements
  read `service_health` and `service_error_rate` from the earliest offset, so every row the
  tables hold was offered to an agent, those from before the agents were created too. With
  no metric decision in range at all, coverage is left empty: the agents have not been
  started. While they still work through their replay, the anomalies they have not reached
  yet count as missing; run `evaluate` again once they have caught up. Missing decisions at
  the very end of the range are usually in flight.
- **Per incident.** The decisions on that service's windows inside the incident span.
  The **headline** decision is the one on the earliest such window: the first
  recommendation the on-call team would see. It matches when its action equals the
  incident's `expected_action`.
- **Target.** One free-text column (D-034). Only a `ROLLBACK` carries one, checked against
  the joined `service_health` (or `service_error_rate`) row, the input the agent answered
  (D-045): it should name that row's `previous_version`. Any other action should carry none:
  both metric agents answer a null target unless they roll back (D-092), since D-068 retired
  the surges, and with them the scale-out and the replica count it carried. A false alarm's
  target is not checked (below): the action itself is the mistake (D-102).
- **Context.** The decision rows hold no metrics, so the numbers the agent was given are read
  from the `service_health` (or `service_error_rate`) row with the same (service_name,
  window_end): the error rate for the release agent, the latency and the request count for the
  health agent (its input holds both whatever the trigger, D-072), each with the last deploy.
- **Outside incidents.** Decisions on rows outside every incident span of their service.
  These follow the detector's false positives and, on web-gateway, the breaches with no bad
  release (D-102). `OBSERVE` is the right answer there. An acting decision (`ROLLBACK`, or
  `INVESTIGATE_UPSTREAM` on payments) on a window outside every incident of its service, those
  that started before the range included, is a **false alarm**, the rule `progress` counts
  (sql/insert_progress.sql) and `debug-agent` shows (D-102). `evaluate`'s spans end at
  `ended_at`, `progress`'s at the deadline, so the two differ only on a window after an incident
  that ended early, before its deadline.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

from scripts.common.topic_reader import KAFKA_TIMESTAMP, epoch_seconds
from scripts.evaluation.detection import (
    ERROR_RATE_HIGH,
    LATENCY_HIGH,
    TRAFFIC_HIGH,
    TRAFFIC_LOW,
    HealthRow,
    Incident,
    error_rate_text,
)

RELEASE_AGENT = "release_agent"  # web-gateway's error-rate breaches (D-067, D-072)
HEALTH_AGENT = "health_agent"  # every payments anomaly (D-072)
# Each service's table is one agent's (D-091), and names neither the agent nor, on web-gateway,
# the one trigger (D-094).
AGENT_FOR_SERVICE = {"web-gateway": RELEASE_AGENT, "payments": HEALTH_AGENT}
FIXED_TRIGGERS = {"web-gateway": ERROR_RATE_HIGH}

ROLLBACK = "ROLLBACK"
INVESTIGATE_UPSTREAM = "INVESTIGATE_UPSTREAM"
OBSERVE = "OBSERVE"
INVALID = "INVALID"  # how a row reads an action outside the vocabulary, a blank included (D-093)

# The section 4 vocabulary (D-034, D-043); each agent is offered its own subset in its
# prompt. Every incident type has exactly one correct action; OBSERVE answers a false alarm.
# The health agent rolls back a latency anomaly right after a deploy and sends a traffic drop
# upstream (D-072). No metric agent scales out since D-068 retired the surges: only the ticket
# responder does, and its actions live in `tickets.py`, next to its table (D-073).
ACTIONS = (ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE)
# The actions that change something: one on a window outside every incident is a false alarm, as
# progress counts one (D-102).
ACTING = (ROLLBACK, INVESTIGATE_UPSTREAM)
ALLOWED_ACTIONS = {
    RELEASE_AGENT: (ROLLBACK, OBSERVE),
    HEALTH_AGENT: (ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE),
}
# One agent per use case (D-072): web-gateway's trigger to the release agent, the three payments
# triggers to the health agent.
AGENT_FOR_TRIGGER = {
    ERROR_RATE_HIGH: RELEASE_AGENT,  # D-067
    LATENCY_HIGH: HEALTH_AGENT,
    TRAFFIC_HIGH: HEALTH_AGENT,
    TRAFFIC_LOW: HEALTH_AGENT,
}

VALID_ACTION_TARGET = 0.95
# A decision is written a few seconds after its window closes (the model call). Rows in
# this tail of the range may legitimately have no decision yet.
IN_FLIGHT_SECONDS = 60.0

Key = tuple[str, float]
Call = tuple[str, float, str, str]  # an expected decision: service, window_end, agent, trigger


def _num(v: float | int | None) -> str:
    return "?" if v is None else f"{v:.0f}"


@dataclass(frozen=True)
class DecisionRow:
    """One row of `web_gateway_decisions` or `payments_decisions`: what happened and what to do.
    Its service is its table's, added as `evaluate` reads it (D-098), and who answered is the
    service's agent."""

    window_end: float
    service_name: str
    trigger: str
    action: str
    target: str | None = None
    reason: str | None = None
    raw_response: str | None = None
    written_at: float | None = None  # the record's Kafka timestamp, when it was read with one

    @classmethod
    def from_record(cls, rec: dict) -> DecisionRow:
        target = rec.get("target")
        return cls(
            window_end=epoch_seconds(rec["window_end"]),
            service_name=rec["service_name"],
            trigger=rec.get("trigger") or FIXED_TRIGGERS.get(rec["service_name"], ""),
            action=_action(rec.get("action")),
            target=target.strip() if isinstance(target, str) else target,
            reason=rec.get("reason"),
            raw_response=rec.get("raw_response"),
            written_at=epoch_seconds(rec.get(KAFKA_TIMESTAMP)),
        )

    @property
    def agent_name(self) -> str:
        return AGENT_FOR_SERVICE.get(self.service_name, "")

    @property
    def key(self) -> Key:
        return (self.service_name, self.window_end)

    @property
    def valid(self) -> bool:
        """One of its own agent's allowed actions: an action of the vocabulary can still be
        outside them, and INVALID always is (D-093)."""
        return self.action in ALLOWED_ACTIONS.get(self.agent_name, ())


def _action(value: str | None) -> str:
    """A decision's action, trimmed and upper-cased, when it is one of the section 4 vocabulary,
    and INVALID for anything else, a blank or a null included (D-093, D-097)."""
    action = value.strip().upper() if isinstance(value, str) else ""
    return action if action in ACTIONS else INVALID


def expected_triggers(row: HealthRow) -> tuple[str, ...]:
    """The triggers of the decisions a row should produce, one for each table that flagged it,
    each answered by that table's agent (`AGENT_FOR_TRIGGER`, D-072). A `service_health` row
    flagged in traffic or latency gets the trigger sql/payments/05_insert_payments_decisions.sql works out
    for it: traffic comes first, so `TRAFFIC_LOW` or `TRAFFIC_HIGH` whatever latency does, and
    `LATENCY_HIGH` only when traffic is not flagged. A HIGH `service_error_rate` row gets
    `ERROR_RATE_HIGH`. The two tables hold different services, so a row has one trigger at most,
    unless it is a window found in both (an old `service_health` row for web-gateway, which
    `merge_rows` joins to its error-rate row)."""
    found = []
    if row.traffic_status == "LOW":
        found.append(TRAFFIC_LOW)
    elif row.traffic_status == "HIGH":
        found.append(TRAFFIC_HIGH)
    elif row.latency_status == "HIGH":
        found.append(LATENCY_HIGH)
    if row.error_status == "HIGH":
        found.append(ERROR_RATE_HIGH)
    return tuple(found)


def describe(d: DecisionRow, health: HealthRow | None) -> str:
    """The numbers behind a decision, as its agent was given them, read from its row: the error
    rate for the release agent's trigger; the latency and the request count, each against its
    forecast, for the health agent's, whose input holds both whatever the trigger (D-072); then
    the last deploy."""
    if health is None:
        return "no matching service_health or service_error_rate row in range"
    if d.trigger == ERROR_RATE_HIGH:
        body = error_rate_text(health)
    else:
        body = (
            f"{_num(health.avg_latency_ms)}ms vs {_num(health.expected_latency_ms)}ms expected, "
            f"{_num(health.traffic_count)} req vs {_num(health.expected_traffic_count)} expected"
        )
    if health.seconds_since_deploy is not None:
        body += f", {health.last_change or 'no change'} {health.seconds_since_deploy}s ago"
    return body


def check_target(d: DecisionRow, health: HealthRow | None) -> bool | None:
    """True when the target is right, False when wrong or where none belongs, None when
    there is nothing to check. Judged against the health row the agent answered (D-045)."""
    if d.action == ROLLBACK:
        if health is None or health.previous_version is None:
            return None if d.target else False
        return d.target == health.previous_version
    return False if d.target else None


@dataclass
class IncidentDecisions:
    incident: Incident
    decisions: list[DecisionRow] = field(default_factory=list)
    target_ok: bool | None = None  # of the headline decision

    @property
    def headline(self) -> DecisionRow | None:
        """The decision on the earliest window of the span."""
        return self.decisions[0] if self.decisions else None

    @property
    def matched(self) -> bool:
        d = self.headline
        return d is not None and d.action == self.incident.expected_action

    @property
    def any_matched(self) -> bool:
        return any(d.action == self.incident.expected_action for d in self.decisions)

    @property
    def actions(self) -> Counter:
        return Counter(d.action for d in self.decisions)


@dataclass
class AgentSummary:
    agent_name: str
    decisions: int = 0
    valid: int = 0
    actions: Counter = field(default_factory=Counter)

    @property
    def valid_share(self) -> float | None:
        return self.valid / self.decisions if self.decisions else None


@dataclass
class Coverage:
    """Anomalous `service_health` and `service_error_rate` rows against the decisions they
    should have produced, each from its table's agent with its trigger (`expected_triggers`)."""

    counted_from: float | None = None  # the first health row in range; see the module docstring
    expected: int = 0
    decided: int = 0
    missing: list[Call] = field(default_factory=list)
    in_flight: int = 0
    # Decisions no anomalous row called for: on a row that was not anomalous, or with the wrong
    # agent or the wrong trigger for the row.
    unexpected: list[DecisionRow] = field(default_factory=list)
    total_rows: int = 0  # all health rows in range, to contrast calls with windows


@dataclass
class DecisionReport:
    range_from: float
    range_to: float
    read: int  # the decisions given, in any range
    total_decisions: int  # those in range
    agents: dict[str, AgentSummary]
    incidents: list[IncidentDecisions]
    outside: list[DecisionRow]
    false_alarms: list[DecisionRow]  # the acting ones of `outside` that no incident overlaps (D-102)
    coverage: Coverage
    bad_targets: list[DecisionRow]  # wrong version, or a target that shouldn't be there
    health: dict[Key, HealthRow] = field(default_factory=dict)

    @property
    def valid_share(self) -> float | None:
        valid = sum(a.valid for a in self.agents.values())
        return valid / self.total_decisions if self.total_decisions else None

    def context(self, d: DecisionRow) -> str:
        return describe(d, self.health.get(d.key))


def score_decisions(
    decisions: list[DecisionRow],
    health_rows: list[HealthRow],
    incidents: list[Incident],
    range_from: float,
    range_to: float,
) -> DecisionReport:
    """Score the decisions in `[range_from, range_to)` against the incidents that started in the
    range, as the detection half scores them, and the health rows that should have triggered them."""
    scoped = sorted(
        (d for d in decisions if range_from <= d.window_end < range_to),
        key=lambda d: (d.window_end, d.service_name, d.agent_name),
    )
    health = {(r.service_name, r.window_end): r for r in health_rows}

    agents: dict[str, AgentSummary] = {}
    for d in scoped:
        a = agents.setdefault(d.agent_name, AgentSummary(d.agent_name))
        a.decisions += 1
        a.valid += int(d.valid)
        a.actions[d.action] += 1

    per_incident = []
    claimed: set[int] = set()
    for inc in incidents:
        if not (range_from <= inc.started_at <= range_to):  # the detection half's rule
            continue
        item = IncidentDecisions(inc)
        for d in scoped:
            if d.service_name == inc.service_name and inc.in_span_at(d.window_end):
                item.decisions.append(d)
                claimed.add(id(d))
        if item.headline is not None:
            item.target_ok = check_target(item.headline, health.get(item.headline.key))
        per_incident.append(item)
    outside = [d for d in scoped if id(d) not in claimed]
    # Outside every incident, not only those that started in range: progress's rule (D-102).
    false_alarms = [
        d
        for d in outside
        if d.action in ACTING
        and not any(inc.service_name == d.service_name and inc.in_span_at(d.window_end) for inc in incidents)
    ]
    alarm_ids = {id(d) for d in false_alarms}

    # A false alarm's target is not checked: the action itself is the mistake (D-102).
    bad_targets = [d for d in scoped if id(d) not in alarm_ids and check_target(d, health.get(d.key)) is False]

    coverage = _coverage(scoped, health_rows, range_from, range_to)
    return DecisionReport(
        range_from=range_from,
        range_to=range_to,
        read=len(decisions),
        total_decisions=len(scoped),
        agents=agents,
        incidents=per_incident,
        outside=outside,
        false_alarms=false_alarms,
        coverage=coverage,
        bad_targets=bad_targets,
        health=health,
    )


def _coverage(scoped: list[DecisionRow], health_rows: list[HealthRow], range_from: float, range_to: float) -> Coverage:
    cov = Coverage()
    in_range = [row.window_end for row in health_rows if range_from <= row.window_end < range_to]
    if not scoped or not in_range:
        return cov
    # The agents read their tables from the earliest offset (D-071), so every row in range was
    # offered to them, from before their creation too.
    cov.counted_from = min(in_range)
    # A decision answers a row only with the agent and the trigger the row calls for: since one
    # agent answers every payments anomaly (D-072), the trigger is what tells them apart.
    seen = {_call(d) for d in scoped}

    wanted: set[Call] = set()
    for row in health_rows:
        if not (cov.counted_from <= row.window_end < range_to):
            continue
        cov.total_rows += 1
        for trigger in expected_triggers(row):
            cov.expected += 1
            call = (row.service_name, row.window_end, AGENT_FOR_TRIGGER[trigger], trigger)
            wanted.add(call)
            if call in seen:
                cov.decided += 1
            elif row.window_end >= range_to - IN_FLIGHT_SECONDS:
                cov.in_flight += 1
            else:
                cov.missing.append(call)
    if wanted:
        cov.unexpected = [d for d in scoped if _call(d) not in wanted]
    cov.missing.sort()
    return cov


def _call(d: DecisionRow) -> Call:
    return (d.service_name, d.window_end, d.agent_name, d.trigger)
