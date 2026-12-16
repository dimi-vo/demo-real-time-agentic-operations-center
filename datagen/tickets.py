"""The ticket clock: checkout's support tickets and their answer key (D-068).

checkout produces no metrics. Instead, tickets arrive as if from Zendesk and ServiceNow, each
with the priority its reporter picked. Each 1-second tick draws Poisson(1/15) tickets, about 4
a minute, from the first tick on (no quiet period). For each one, in this order:
- its priority: P1 30 %, P2 30 %, P3 40 %;
- its true severity: HIGH with probability 1/2 for a P1 and 1/10 for a P2 or P3, so some real
  outages are filed low and only a lane that reads P2 and P3 catches them (D-089);
- for a HIGH one, its expected action, one of the three with equal odds, at any priority;
- its source, Zendesk or ServiceNow with equal odds;
- a template with that priority, severity and action, and the values for its placeholders
  (`datagen/ticket_templates.py`).

The clock draws from its own generator, `Random(seed + 3)`, and nothing else draws from it, so
tickets never move another service's schedule for a seed. Ids look native, one counter per
source: `ZD-48215`, `ZD-48216`, ... and `INC0041872`, ... (seven digits). The counters are in
the generator state file (D-046), so a restart never reuses an id.

Each ticket is a `support_tickets` record: the seven columns the agents read. A truly HIGH one
also gets an `answer_key` record on the same tick (`HIGH_TICKET`, with its expected action),
which the agents never read (D-076). A LOW one gets none: its absence from the topic says it is
LOW. The clock still keeps every ticket's true severity, for data-gen's console line and its
`--simulate` counts.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import NamedTuple

from datagen.distributions import poisson
from datagen.groundtruth import answer_key_record
from datagen.services import TICKET_SERVICES
from datagen.ticket_templates import ACTIONS, HIGH, LOW, TEMPLATES, Template, fill

SERVICE = TICKET_SERVICES[0]  # checkout
ANOMALY_TYPE = "HIGH_TICKET"  # a truly HIGH ticket's anomaly_type in answer_key (D-076)
RATE = 1 / 15  # tickets a second, the Poisson mean of each tick
PRIORITIES = ("P1", "P2", "P3")
PRIORITY_WEIGHTS = (0.30, 0.30, 0.40)
P1_HIGH_SHARE = 0.5
# A P2 or P3 is truly HIGH this often: a real outage its reporter filed low (D-089). About 0.28
# a minute, so roughly 3 in the dashboard's 10-minute window.
NON_P1_HIGH_SHARE = 0.1


@dataclass(frozen=True)
class Source:
    """Where a ticket was filed: everything the simulator, its console and the dashboard say about it."""

    code: str  # support_tickets.source
    name: str  # how a person reads it
    first_number: int  # the number of its first ticket on a fresh start: the design's next id
    id_format: str  # its ids, from the number

    def ticket_id(self, number: int) -> str:
        return self.id_format.format(number)


SOURCES = (
    Source("ZENDESK", "Zendesk", 48215, "ZD-{}"),  # ZD-48215
    Source("SERVICENOW", "ServiceNow", 41872, "INC{:07d}"),  # INC0041872, seven digits
)
SOURCES_BY_CODE = {s.code: s for s in SOURCES}


class NewTicket(NamedTuple):
    """One ticket as the simulator draws it: the `support_tickets` record and what the ticket
    really is. The truth stays here, never read back from a published record, because only a
    truly HIGH ticket publishes it (D-076)."""

    ticket: dict
    true_severity: str  # HIGH | LOW
    expected_action: str | None  # one of ACTIONS for HIGH, None for LOW

    @property
    def answer_key(self) -> dict | None:
        """Its `answer_key` record, on the ticket's own tick: a HIGH ticket's expected action,
        keyed by its ticket id. None for a LOW ticket, which publishes nothing."""
        if self.true_severity != HIGH:
            return None
        return answer_key_record(
            event_time=self.ticket["event_time"],
            trace_id=self.ticket["ticket_id"],
            service_name=self.ticket["service_name"],
            anomaly_type=ANOMALY_TYPE,
            expected_action=self.expected_action,
            started_at=self.ticket["event_time"],
        )


def _by_category() -> dict[tuple[str, str, str | None], tuple[Template, ...]]:
    out: dict[tuple[str, str, str | None], list[Template]] = {}
    for t in TEMPLATES:
        out.setdefault((t.priority, t.true_severity, t.expected_action), []).append(t)
    return {k: tuple(v) for k, v in out.items()}


TEMPLATES_BY_CATEGORY = _by_category()


@dataclass
class TicketClock:
    """When tickets arrive, and what they are. `tick(event_time_ms)` returns the tickets
    created on that tick. `next_numbers` is the next id number per source; `on` is False with
    `--no-incidents`, and the clock then produces nothing and draws nothing."""

    rng: random.Random
    next_numbers: dict[str, int] = field(default_factory=lambda: {s.code: s.first_number for s in SOURCES})
    on: bool = True

    def tick(self, event_time_ms: int) -> list[NewTicket]:
        if not self.on:
            return []
        return [self._ticket(event_time_ms) for _ in range(poisson(RATE, self.rng))]

    def _ticket(self, event_time_ms: int) -> NewTicket:
        rng = self.rng
        priority = rng.choices(PRIORITIES, weights=PRIORITY_WEIGHTS, k=1)[0]
        high_share = P1_HIGH_SHARE if priority == "P1" else NON_P1_HIGH_SHARE
        severity = HIGH if rng.random() < high_share else LOW  # drawn for every ticket
        action = rng.choice(ACTIONS) if severity == HIGH else None
        source = rng.choice(SOURCES)
        template = rng.choice(TEMPLATES_BY_CATEGORY[(priority, severity, action)])
        subject, description = fill(template, rng)
        tid = source.ticket_id(self.next_numbers[source.code])
        self.next_numbers[source.code] += 1
        ticket = {
            "event_time": event_time_ms,
            "ticket_id": tid,
            "source": source.code,
            "service_name": SERVICE,
            "priority": priority,
            "subject": subject,
            "description": description,
        }
        return NewTicket(ticket, severity, action)
