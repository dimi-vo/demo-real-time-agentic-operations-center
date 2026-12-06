"""Thread-safe in-memory snapshot of the dashboard.

One ``OpsWallState`` is shared between the Kafka consumer threads, which call
``apply_*()``, and the FastAPI websocket loop, which calls
``snapshot(now)`` and pushes it to every browser at ~4 Hz. All access is guarded
by one lock; the write methods are tiny so contention is negligible.

The appliers keep the raw facts: one health row and one error-rate row per window, one
decision per window (the key of ``web_gateway_decisions`` and ``payments_decisions``, D-076), one
incident per id, one ``service_metrics`` sample per second, and each version change.
``snapshot(now)`` derives everything the page shows from them, so the page only draws
and the counting is tested here (D-054). Deriving
at snapshot time also lets a late row or decision reshape what is drawn (records can land
out of order, and the consumer reads ``read_uncommitted``, so a row an aborted Flink
transaction wrote comes again when the statement replays, D-063).

The four decision tables are upsert tables (D-076), and ``uv run reset`` deletes every
decision with a tombstone. The consumer hands each tombstone's key to ``delete_decision``,
``delete_ticket_decision`` or ``delete_patch_decision``, which forget that decision: a metric
decision by its service and ``window_end``, a ticket's answer by ``ticket_id``, a finding's
decision by ``finding_id``. What the decision closed opens again, since the snapshot derives it,
and the replay's record for the same key counts like a first one. Between two live records for
one key, the first write time is kept and the newer content wins, as before (D-063).

An agent's answer (a verdict or an action) is kept as it came when it is one of that agent's
allowed answers, and as ``INVALID`` otherwise, a blank or a null included (D-093): a lab INSERT
writes null for a failed call or an answer that did not parse (D-097), and a team's own INSERT
may write anything. The page reads every ``INVALID`` as "Invalid".

- The **answer key** is one topic for every use case, ``answer_key`` (D-076), with one record
  per anomaly and nothing for a negative. ``apply_answer_key`` sends each record on by its
  ``service_name``: for web-gateway and payments it is an injected incident (two records, its
  start and its end, tied by ``trace_id``), for checkout a truly HIGH ticket, for
  ``code-security`` a critical finding. A ticket with no record is LOW, and a finding with no
  record isn't critical.
- A **run** is consecutive flagged windows of one service for one trigger (latency
  high, traffic high, traffic low from ``service_health``; error rate high from
  ``service_error_rate``, D-067), counting only windows whose ``window_end`` is in the
  history (the last 10 minutes). One window without that flag ends the run.
- Its **block** opens at the ``detected_at`` of the run's first window and closes at
  the Kafka write time of the first decision for any window of the run, whatever the
  action. Still unanswered 30 s after the run's last ``detected_at``, it is removed.
- A block **belongs** to an incident on the same metric when the run's first window
  overlaps the incident, counting up to 30 s after it ended, but never to one that ended before
  the service's latest DEPLOY up to that window (D-102): with a 60 s deploy gap, the grace of a
  bad release that ran its full 35 s reaches into the next release, and a breach there (a network
  fault, in practice) is that release's. Otherwise it is a false alarm, and an acting answer to
  it (``FIX_ACTIONS``) is one too, as ``progress`` counts it: the block says so (``falseAlarm``), and
  the page reads its answer "False alarm" rather than "Mitigated" (D-102). An incident can own
  several blocks.
- An incident is **answered** once one of its blocks closed, **missed** when it ended
  more than 30 s ago with none closed, and **pending** until then. Time to detect and
  time to answer are measured on its first block.
- The tile: a block open → ``anomaly``; a fix within the last 120 s → ``remediated``;
  otherwise ``healthy``. A fix is a ROLLBACK record in ``service_deployments`` ("Rolled back to
  v2.9.4", the version it went to) or an INVESTIGATE_UPSTREAM decision ("Traced to upstream"). A
  ROLLBACK decision is none by itself (D-102): on a window outside every incident, a network
  fault's, it does nothing on the platform, so only the record says a rollback happened.
- The **medians** of a metric service (D-081), over the answered incidents that started in the
  last 10 minutes: the median time to detect (start → the first block's start) and the median
  time to remediate (start → the first block's answer, time to detect plus time to answer;
  while that block waits unanswered, start → the first answer). Checkout and the security row
  have their own, from tickets and findings (below). They go on the use case's row of the
  score, in seconds and in the words the page shows ("6s", "1m 05s", "—" with none), not on
  the service's row: the rows have no Issues panel any more.
- The **samples** are the raw ``service_metrics`` records, one per metric service per
  second (D-058, D-068), kept for the history plus a margin (``trim()``). The snapshot
  carries the ones on the chart; the page draws them as the latency and traffic lines
  (D-061), and, for a row with the errors chart, the share of each second's requests
  that failed (null for a second without requests, D-067).
- The **charts** of a row: web-gateway's is the errors chart alone (lab 2.2's threshold,
  D-067), payments' are latency and traffic, and checkout, which produces tickets and no
  metrics, has none (D-068). A metric row also gets a **deploy mark** per DEPLOY and
  ROLLBACK of its service, good deploys included, keyed by ``deployed_at`` so the 5-s
  heartbeat adds nothing.
- The **chart** of every row shows the last 2 minutes (``CHART_SECONDS``, the design's, D-068);
  what has left it still counts in the medians and the status, worked out over the
  history.
- A **releases** row (web-gateway, the design's deploy row, D-068) also carries its running
  version (the latest ``service_deployments`` record's, heartbeat included) and its Releases
  list: the newest 5 DEPLOYs of the last 10 minutes, each with how long it ran before the
  ROLLBACK that left its version, and their count.
- A **windows** row (payments, the design's aggregate row, D-068) also carries its window (10 s,
  Flink's) and its "Aggregated records": the newest 7 ``service_health`` windows, each with its
  whole record (one per window, the newer record winning, the first detection kept) and the
  status columns that flag it, and the count of flagged windows of the last 10 minutes.
- The **row kind** (``row``): ``"tickets"`` for the ticket services of ``opsgen.services``
  (checkout), ``"releases"`` for a row with the errors chart (web-gateway), ``"windows"`` for
  the others (payments; ``"metrics"`` in the hackathon view, below), so the page holds no service
  names (D-068). Each kind carries only what the page draws for it: a metric row its charts,
  samples, deploys, blocks and incidents, a releases row its version and Releases list as well, a
  windows row its window and newest windows; a ticket row its sources, list and timeline. The words the page shows
  come with the snapshot too: ``actionWords`` for every action, a ticket source's name, a
  lane's state.
- A **ticket** is one record per ``ticket_id``, filled in from four topics in any order: its
  fields and when it arrived (``support_tickets`` and its Kafka timestamp), its classifier's
  verdict and reason and when it gave them (``ticket_verdicts``, which lab 5.1's two classifier
  lanes write, one for P1 and one for P2 and P3, D-089), for a truly HIGH one its expected
  action (``answer_key``; a ticket without a record there is LOW, D-076), and the responder's
  action and reason and when it gave them (a ``checkout_decisions`` record, lab 5.3, and its
  Kafka timestamp). The wall reads neither ``ticket_triage`` nor ``ticket_backlog``: lab 5.2's
  router only splits ``ticket_verdicts`` by severity (D-089). The responder has its own
  table, one per use case (D-073), so its decisions come in on their own topic, through
  ``apply_ticket_decision``, and never reach ``apply_decision``: a ticket decision can't close
  a metric block, count as a false alarm or set a metric row's status. Until D-073 the
  responder wrote the section 4 agents' table (D-068), and ``apply_decision`` had to send every
  record with a ``ticket_id`` to its ticket instead.
- A ticket row's **runs** (the chart's last 2 minutes), in three lanes, top to bottom (D-089):
  the classifier's, from the ``support_tickets`` record to the verdict ("High in 4s"), in the
  "P1 classifier" lane for a P1 and the "Non-P1 classifier" lane for a P2 or P3, as each
  classifier's INSERT filters on the priority; and for a HIGH verdict in either, the
  responder's, from the verdict to the decision ("Scale out in 6s"), in the "Responder" lane.
  A run with no answer is open ("Working 3s")
  until 30 s after it started, then ends there ("No answer"). Each run also carries the
  ``tone`` of its words ("good" for a HIGH verdict or any action but INVALID, "muted" for LOW,
  "bad" for INVALID and "No answer", null while open: the outcome, not whether it was right),
  and its ``track`` and ``split`` in its lane, by the security row's rule, each lane on its own
  and over every run the state holds (checkout's issue 13). The row is "Agents on tickets"
  while a run in any lane is open; ``openTickets`` counts the open runs' tickets, and each lane
  says whether it is Working or Idle. Its **medians** are over every truly HIGH ticket created
  in the last 10 minutes, whatever its priority (D-090; D-089 took the P1s alone): ticket -> HIGH
  verdict, ticket -> action. Its list is the
  newest 5 tickets, each with its source's name, and the count of the last 10 minutes; its
  marks are the tickets of the last 2 minutes, each with its subject and its source's name.
- The **"Code security incidents" row** (``row: "security"``, D-070) comes after the services'
  rows. It is no service, so it is built by its own function, not from ``opsgen.services``. A
  **finding** is one record per ``finding_id``, filled in from four topics in any order, as a
  ticket is: its fields (``cve_scans``), when lab 6.1 routed it (the ``critical_cves`` record's
  Kafka timestamp), what it should get if it is critical (``answer_key``, D-076), and the
  security agent's decision with the patch agent's commit, start and finish and the reply they
  came in (a ``code_security_decisions`` record, lab 6.4, and its Kafka timestamp).
  ``code_security_decisions`` never goes through ``apply_decision`` either: only the section 4
  agents' two tables, ``web_gateway_decisions`` and ``payments_decisions``, do (D-070, D-073, D-091).
- Its **runs**: the security agent's, from the ``critical_cves`` record (the finding's
  ``event_time`` if only the decision has come) to the decision: "Patched in 12s", "Dismissed
  in 8s", "Patch agent unreachable" (a PATCH with no commit, and an ``INVALID`` whose answer is Flink's
  error for a patch agent it could not reach: a stopped one fails the whole call at its agent
  card, before the model answers, issue 02) or "Invalid answer" (any other ``INVALID``). Open
  ("Working 3s") until 60 s after it started, then "No answer". The external lane's, from the
  patch's start to its finish, once the decision has brought both (spec decision 24: the
  external bar appears when our agent answers, not while the patch runs); our run carries the
  part of its bar that span covers, the hatch. The row is "Agent on critical CVE" while a run
  of ours is open, and ``openCriticals`` counts their findings. Its
  **medians** are over the critical findings reported in the last 10 minutes that have an
  answer key: finding -> decision, and finding -> the patch's finish for the patched ones.
  Its list is
  the newest 5 findings and the count of the last 10 minutes; its marks are the findings of the
  last 2 minutes, critical or not.

The **score** (``score``, D-076) holds the counts the wall doesn't count. Flink keeps
them in ``progress``, one row per use case, as ``answer_key`` names them (web-gateway, payments,
checkout and ``code-security``), each with its anomalies, correct answers, wrong actions and false
alarms over everything the topics hold. ``apply_progress`` keeps the latest record per
``service_name``, and ``delete_progress`` zeroes a use case on its tombstone. The snapshot carries
the four rows in that order, each with the name the page shows (the security row's is
``SECURITY_NAME``), and their Total, which the wall adds up because ``progress`` has no Total
row. A use case with no record yet shows zeros. The counts are a running total, not the last 10
minutes, so ``trim()`` leaves them alone. Each row also carries its use case's two medians, which
the wall works out over the last 10 minutes (D-081); the Total carries the medians of every use
case's times pooled, for the scoreboard's headline tiles (D-083).

The **view** (D-090): the hackathon view is the wall's default, ``OpsWallState(demo=True)`` today's
wall, the demo view, and the snapshot says which (``view``: ``"hackathon"`` or ``"demo"``) so the
page knows. Everything above is the demo view's. The hackathon view draws only what is produced,
the inputs and the teams' decisions: its consumer reads none of the four intermediate topics
(``service_health``, ``service_error_rate``, ``ticket_verdicts``, ``critical_cves``), so its metric
rows have no blocks, and it draws nothing from ``answer_key``, so they have no incident boxes. A
**metric row in the hackathon view** keeps its charts, samples and deploy marks, and web-gateway
its running version, Releases list and threshold line; it adds a **decision mark** per
``web_gateway_decisions`` or ``payments_decisions`` record at its ``window_end`` (a tombstone
removes it), with the action, target, reason and agent for its tooltip. Its status is the latest
fix's, as the demo view words it and from the same records, for 120 s, and otherwise
``NEUTRAL_STATUS``: never "Healthy" or "Anomaly detected", which the wall can't know. Payments is a
``"metrics"`` row there: no windows, no "Window 10s", but its newest raw ``service_metrics`` records
in their place, every 5th second's. **Checkout's row** keeps its list and marks, and has one
"Decisions" lane: a bar per ``checkout_decisions`` record, drawn once it has landed, from the ticket's arrival to the
decision's Kafka timestamp, read and toned as the responder's. **The security row** keeps its list,
marks and external lane; our agent's bar runs from the finding's ``event_time`` to the
``code_security_decisions`` record's Kafka timestamp, drawn once it has landed. Neither has an open run, a
"No answer", an open count or a lane's Working or Idle, and both are ``NEUTRAL_STATUS``. **The
score** is the demo view's but for its timing: no time to detect, and the metric services' time to
remediate runs from the incident's start to the decision ``progress`` matches to it (the earliest
window that overlaps ``[started_at, deadline)``, any action), not to a block's answer.

State stores absolute epoch seconds everywhere. The snapshot turns positions into the
axis-relative seconds the page draws with: ``t - (now - CHART_SECONDS)``, clipped to
``[0, CHART_SECONDS]``. Durations stay plain seconds; the Releases list's dates stay absolute.
"""

from __future__ import annotations

import bisect
import json
import statistics
import threading
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from itertools import islice

from opsgen.finding_templates import DISMISS, PATCH
from opsgen.findings import SERVICE as FINDING_SERVICE
from opsgen.services import SERVICES, TICKET_SERVICES, metric_service_names
from opsgen.tickets import HIGH, LOW, SOURCES, SOURCES_BY_CODE

HISTORY_SECONDS = 600  # what the state keeps and the medians are taken over: the last 10 minutes
CHART_SECONDS = 120    # every row's chart, checkout's timeline included: the last 2 minutes (D-068)
WINDOW_SECONDS = 10.0
ANSWER_WAIT_SECONDS = 30.0      # an unanswered block goes this long after its run's last detection
OWNERSHIP_GRACE_SECONDS = 30.0  # a run starting this long after its incident ended still belongs to it
MISSED_AFTER_SECONDS = 30.0     # an incident nobody answered is missed this long after it ended
FIX_RECENT_SECONDS = 120.0      # the tile shows a fix this long
# The snapshot's view (D-090): the hackathon view, the default, or today's wall, the demo view.
HACKATHON_VIEW, DEMO_VIEW = "hackathon", "demo"
# A hackathon view metric row's status with no recent fix: it can't know healthy from anomalous.
NEUTRAL_STATUS = ("neutral", "Watching")
# The section 4 agents' answers that change something: an answer to a block no incident owns is a
# false alarm (D-102). OBSERVE is none. The tile's fix is an INVESTIGATE_UPSTREAM decision or a
# ROLLBACK record, not the ROLLBACK decision (D-102). The ticket responder's actions never reach a
# metric row (D-073).
FIX_ACTIONS = ("ROLLBACK", "INVESTIGATE_UPSTREAM")
# Keep this long past the history: a run straddling its start stays whole, and a sample stays
# until well after it left.
RETAIN_MARGIN_SECONDS = 60.0


@dataclass(frozen=True)
class Trigger:
    name: str        # as payments_decisions' trigger column says it (FIXED_TRIGGERS for web-gateway)
    metric: str      # the chart it is drawn on
    direction: str
    source: str      # the ServiceState rows it reads: "health" or "error_rates"
    column: str      # the row's status field it reads
    flag: str        # the status value that flags it
    words: str       # how the tile says it


TRIGGERS = (
    Trigger("LATENCY_HIGH", "latency", "up", "health", "latency_status", "HIGH", "latency high"),
    Trigger("TRAFFIC_HIGH", "traffic", "up", "health", "traffic_status", "HIGH", "traffic high"),
    Trigger("TRAFFIC_LOW", "traffic", "down", "health", "traffic_status", "LOW", "traffic low"),
    Trigger("ERROR_RATE_HIGH", "errors", "up", "error_rates", "error_status", "HIGH", "error rate high"),
)
# web_gateway_decisions has no trigger column: web-gateway has one trigger (D-094).
FIXED_TRIGGERS = {"web-gateway": "ERROR_RATE_HIGH"}
INCIDENT_METRIC = {  # no TRAFFIC_SURGE: surges are retired (D-068)
    "BAD_DEPLOY": "latency",
    "UPSTREAM_DROP": "traffic",
    "BAD_DEPLOY_ERRORS": "errors",
}
# The rows whose only chart is the errors chart: the services lab 2.2 reads (D-067). Each is a
# "releases" row: the design's deploy row, with its running version and Releases list (D-068).
ERRORS_CHART_SERVICES = ("web-gateway",)
RELEASES_LISTED = 5  # the newest deploys a Releases list shows
WINDOWS_LISTED = 7   # the newest service_health windows a windows row's "Aggregated records" shows
RECORDS_LISTED = 7   # the newest service_metrics records a metrics row's "Metrics" shows (D-090)
RECORD_EVERY_SECONDS = 5  # it lists the record of every 5th second only, so a new one comes every 5 s
# The service_health column each status column judges: a flagged window's line marks both.
JUDGED = {"latency_status": "avg_latency_ms", "traffic_status": "traffic_count"}
# Lab 2.2's rule (sql/web-gateway/02_insert_service_error_rate.sql), drawn as a line on the errors chart; a test
# keeps the two in step.
ERROR_RATE_THRESHOLD_PCT = 25.0
DEPLOY_CHANGES = ("DEPLOY", "ROLLBACK")
# Each agent's allowed answers (D-093). The wall keeps any other value, a blank included, as
# INVALID, which the page reads "Invalid" (the module docstring says why no one value is tested).
INVALID = "INVALID"
VERDICTS = (HIGH, LOW)  # either classifier's (lab 5.1, D-089)
RESPONDER_ACTIONS = ("ROLLBACK", "SCALE_OUT", "INVESTIGATE_UPSTREAM")  # the ticket responder's (lab 5.3)
SECURITY_ACTIONS = (PATCH, DISMISS)  # the security agent's (lab 6.4)
METRIC_ACTIONS = {  # by service, its use case's agent's (lab 4.3, D-072)
    "web-gateway": ("ROLLBACK", "OBSERVE"),  # the release agent's
    "payments": ("ROLLBACK", "INVESTIGATE_UPSTREAM", "OBSERVE"),  # the health agent's
}
# Lab 6.1's rule (sql/code-security/04_insert_critical_cves.sql), CVSS's Critical band; a test keeps them in
# step.
CRITICAL_CVSS = 9.0


@dataclass
class HealthRow:
    window_end: float  # epoch seconds
    latency_status: str
    traffic_status: str
    detected_at: float | None = None  # when the detector produced the verdict; None on older rows
    record: dict = field(default_factory=dict)  # every column, times in epoch seconds: the record line


@dataclass
class ErrorRateRow:
    """One ``service_error_rate`` row: one web-gateway window of lab 2.2 (D-067)."""
    window_end: float  # epoch seconds
    error_status: str
    detected_at: float | None = None


@dataclass
class MetricSample:
    """One ``service_metrics`` record: one second of one service (D-058)."""
    event_time: float  # epoch seconds; the end of the second it covers
    traffic_count: int
    latency_ms: float
    error_count: int = 0


@dataclass
class DeployMark:
    """A version change of one service, from ``service_deployments`` (D-067)."""
    at: float                     # deployed_at, epoch seconds
    kind: str                     # DEPLOY or ROLLBACK
    version: str | None           # the version it went to
    previous_version: str | None  # the version it left


@dataclass
class IncidentEvent:
    event_time: float  # epoch seconds
    incident_id: str
    incident_type: str
    started_at: float
    ended_at: float | None
    expected_trigger: str
    expected_action: str
    # started_at plus the incident cap, fixed at the start: the end of the span progress matches a
    # decision's window against, which the hackathon view's time to remediate follows (D-090)
    deadline: float | None = None


@dataclass
class DecisionMark:
    at: float            # epoch seconds — Kafka record timestamp, the write time
    window_end: float    # the health window the agent reasoned about
    action: str
    trigger: str
    target: str | None
    reason: str | None


@dataclass
class Ticket:
    """One support ticket, filled in from whichever of its records have arrived (D-068)."""
    ticket_id: str
    event_time: float | None = None  # when it was created
    source: str | None = None        # ZENDESK or SERVICENOW
    service_name: str | None = None
    priority: str | None = None      # P1, P2 or P3
    subject: str | None = None
    arrived_at: float | None = None     # the support_tickets record's Kafka timestamp: its classifier starts (D-089)
    verdict: str | None = None          # ticket_verdicts.severity: HIGH, LOW or INVALID (lab 5.1, either lane, D-089)
    verdict_reason: str | None = None
    classified_at: float | None = None  # the ticket_verdicts record's Kafka timestamp
    # HIGH once its answer_key record has come, LOW without one: only a truly HIGH ticket has a
    # record (D-076). ops-sim writes it on the ticket's own tick, so a HIGH ticket reads LOW for
    # a moment at most. Nothing on the page shows this field (the medians only count the
    # HIGH ones), so the wall takes absence as LOW at once rather than waiting a few seconds.
    true_severity: str = LOW
    expected_action: str | None = None  # answer_key's, for a truly HIGH ticket
    action: str | None = None           # checkout_decisions.action: the responder's (lab 5.3, D-073)
    action_reason: str | None = None
    answered_at: float | None = None    # the checkout_decisions record's Kafka timestamp


@dataclass
class Finding:
    """One CVE scan finding, filled in from whichever of its records have arrived (D-070)."""
    finding_id: str
    event_time: float | None = None  # when the scanner reported it
    repository: str | None = None
    cve_id: str | None = None
    package: str | None = None
    installed_version: str | None = None
    fixed_version: str | None = None
    cvss_score: float | None = None
    critical_at: float | None = None       # the critical_cves record's Kafka timestamp (lab 6.1)
    expected_action: str | None = None     # answer_key's: PATCH or DISMISS; None when not critical (D-076)
    action: str | None = None              # the security agent's (lab 6.4): PATCH, DISMISS or INVALID
    reason: str | None = None
    commit_sha: str | None = None          # a PATCH without one failed (D-094)
    patch_started_at: float | None = None  # the patch's start and finish, from the patch agent's reply
    patch_finished_at: float | None = None
    reply: str | None = None               # the patch agent's reply's summary, or FAILED: and why (D-092)
    card_failed: bool = False              # the answer is Flink's error for the patch agent's card (issue 02)
    decided_at: float | None = None        # the code_security_decisions record's Kafka timestamp

    @property
    def critical(self) -> bool:
        return self.cvss_score is not None and self.cvss_score >= CRITICAL_CVSS

    @property
    def patched(self) -> bool:
        return self.action == PATCH and self.commit_sha is not None

    @property
    def patch_failed(self) -> bool:
        """A PATCH that brought no commit back: the patch agent failed or was not reached (D-094)."""
        return self.action == PATCH and self.commit_sha is None


@dataclass(frozen=True)
class Lane:
    """One lane of a timeline (checkout's, D-068, and the security row's, D-070): its key in the
    snapshot, its name above the chart, whether the page says its agent is Working or Idle, and a
    line the page writes under the name, if it has one (the security row's gutter, issue 13)."""
    key: str
    name: str
    has_state: bool = True
    detail: str | None = None


@dataclass
class ServiceState:
    name: str
    version: str | None = None  # the running version, from the latest service_deployments record
    health: list[HealthRow] = field(default_factory=list)
    error_rates: list[ErrorRateRow] = field(default_factory=list)
    deploys: list[DeployMark] = field(default_factory=list)  # by at
    incidents: list[IncidentEvent] = field(default_factory=list)
    decisions: list[DecisionMark] = field(default_factory=list)
    samples: list[MetricSample] = field(default_factory=list)  # by event_time


@dataclass
class _Block:
    """One run as the snapshot draws it."""
    trigger: Trigger
    start: float                  # detected_at of the run's first window
    first_window_end: float
    decisions: list[DecisionMark]  # every decision for the run's windows, by write time
    incident: IncidentEvent | None = None

    @property
    def closer(self) -> DecisionMark | None:
        return self.decisions[0] if self.decisions else None

    @property
    def end(self) -> float | None:
        """The write time of the first decision, never before the block opened."""
        return max(self.start, self.closer.at) if self.closer else None


class OpsWallState:
    """Thread-safe collector + snapshotter for the dashboard."""

    def __init__(self, history_seconds: int = HISTORY_SECONDS, demo: bool = False, diagram: bool = False) -> None:
        self.history_seconds = history_seconds
        # The demo view (D-090): today's wall over the reference pipeline's intermediate tables.
        # The consumer reads it too, to know which topics to tail.
        self.demo = demo
        # The data-flow diagram, the presenter's wall's only (`--presenter` and its password,
        # D-104), in either view: it draws the reference pipeline, which a team shouldn't be handed.
        self.diagram = diagram
        self._lock = threading.RLock()
        self._services = _seeded_services()
        self._tickets: dict[str, Ticket] = {}  # by ticket_id
        self._findings: dict[str, Finding] = {}  # by finding_id (D-070)
        # progress's counts by service_name, under the snapshot's names for them (D-076)
        self._progress: dict[str, dict[str, int]] = {}
        self._connection_errors: dict[str, dict] = {}  # topic -> {code, detail, ts}

    # ---- writes ---------------------------------------------------------------

    def apply_deployment(self, record: dict) -> None:
        name = record.get("service_name")
        if not name or name not in self._services:
            return
        with self._lock:
            s = self._services[name]
            s.version = record.get("version") or s.version
            # A version change is a mark, once: the heartbeat repeats the record every 5 s.
            at = _to_seconds(record.get("deployed_at"))
            change = record.get("last_change")
            if change in DEPLOY_CHANGES and at is not None and all(_ms(d.at) != _ms(at) for d in s.deploys):
                s.deploys.append(DeployMark(at, change, record.get("version"), record.get("previous_version")))
                s.deploys.sort(key=lambda d: d.at)

    def apply_health(self, record: dict) -> None:
        name = record.get("service_name")
        if not name or name not in self._services:
            return
        w = _to_seconds(record.get("window_end"))
        if w is None:
            return
        row = HealthRow(
            window_end=w,
            latency_status=record.get("latency_status") or "NORMAL",
            traffic_status=record.get("traffic_status") or "NORMAL",
            detected_at=_to_seconds(record.get("detected_at")),
            record={k: _to_seconds(v) if isinstance(v, datetime) else v for k, v in record.items()},
        )
        with self._lock:
            s = self._services[name]
            # One row per window (the consumer may replay; an INSERT run twice writes every
            # window twice). The newer record wins, but the window keeps the first moment
            # it was detected.
            for i, prior in enumerate(s.health):
                if prior.window_end == w:
                    row.detected_at = _earliest(prior.detected_at, row.detected_at)
                    if "detected_at" in row.record:
                        row.record["detected_at"] = row.detected_at
                    s.health[i] = row
                    return
            s.health.append(row)

    def apply_error_rate(self, record: dict) -> None:
        """One ``service_error_rate`` row (lab 2.2, D-067), its ``service_name`` added by the
        consumer, since the table holds web-gateway alone (D-099): kept like a health row, one per
        window, the newer status winning and the first detection kept."""
        name = record.get("service_name")
        if not name or name not in self._services:
            return
        w = _to_seconds(record.get("window_end"))
        if w is None:
            return
        row = ErrorRateRow(
            window_end=w,
            error_status=record.get("error_status") or "NORMAL",
            detected_at=_to_seconds(record.get("detected_at")),
        )
        with self._lock:
            rows = self._services[name].error_rates
            for i, prior in enumerate(rows):
                if prior.window_end == w:
                    row.detected_at = _earliest(prior.detected_at, row.detected_at)
                    rows[i] = row
                    return
            rows.append(row)

    def apply_decision(self, record: dict, kafka_ts: float | None = None) -> None:
        """One ``web_gateway_decisions`` or ``payments_decisions`` record: a section 4 agent's
        decision on one window of a metric service (the release agent's on web-gateway, the health
        agent's on payments, D-072), each in its use case's own table (D-091). The two tables have
        one shape, so both consumer threads call this, and the record's ``service_name``, which
        the consumer adds from its topic (D-098), says which row it is for. Every record here is
        about a window. The ticket responder writes ``checkout_decisions``
        (``apply_ticket_decision``) and the security agent ``code_security_decisions``
        (``apply_patch_decision``), one table per use case (D-070, D-073), so nothing here needs
        telling apart. Until D-073 the responder's decisions came here too,
        and this method had to send them on to their tickets (D-068)."""
        name = record.get("service_name")
        if not name or name not in self._services:
            return
        we = _to_seconds(record.get("window_end"))
        at = kafka_ts if kafka_ts is not None else we
        if at is None:
            return
        mark = _decision(record, we, at)
        with self._lock:
            s = self._services[name]
            # One decision per window, the tables' key (window_end, D-076, D-098): a second
            # record for it replaces the first, whichever agent wrote it. The newer record wins,
            # but the answer keeps the moment it was first written.
            for i, d in enumerate(s.decisions):
                if _ms(d.window_end) == _ms(mark.window_end):
                    mark.at = min(d.at, mark.at)
                    s.decisions[i] = mark
                    return
            s.decisions.append(mark)

    def delete_decision(self, key: dict) -> None:
        """A ``web_gateway_decisions`` or ``payments_decisions`` tombstone's key, ``window_end``
        (D-076), with the ``service_name`` the consumer adds from its topic (D-098): ``uv run
        reset`` deleted that window's decision, so the wall forgets it. The block it closed opens
        again, or goes once its wait is over, and the tile and the medians follow, all derived at
        snapshot time (D-054). The replay's decision on the window then counts like a first one,
        written when the replay wrote it."""
        name, we = key.get("service_name"), _to_seconds(key.get("window_end"))
        if name not in self._services or we is None:
            return
        with self._lock:
            s = self._services[name]
            s.decisions = [d for d in s.decisions if _ms(d.window_end) != _ms(we)]

    def apply_answer_key(self, record: dict) -> None:
        """One ``answer_key`` record (D-076): the ground truth of one anomaly, sent on by its
        ``service_name``, its id the ``trace_id``. A web-gateway or payments record is an
        incident's start or end; a checkout record says its ticket is truly HIGH, with the
        action it should get; a ``code-security`` record says what its critical finding should
        get. Incident ids and ServiceNow ticket ids share the INC prefix, so an id is only ever
        looked up within its own kind. Another service_name is nothing the wall draws."""
        name, trace_id = record.get("service_name"), record.get("trace_id")
        if not name or not trace_id:
            return
        with self._lock:
            if name in TICKET_SERVICES:
                self._ticket_truth(trace_id, record)
            elif name == FINDING_SERVICE:
                self._finding_truth(trace_id, record)
            elif name in self._services:
                self._incident_truth(self._services[name], trace_id, record)

    def _incident_truth(self, s: ServiceState, iid: str, record: dict) -> None:
        """An incident's start or end record, as ``answer_key`` names its columns: the
        ``trace_id`` is its id and the ``anomaly_type`` its type. Call under the lock."""
        ev = IncidentEvent(
            event_time=_to_seconds(record.get("event_time")) or 0.0,
            incident_id=iid,
            incident_type=record.get("anomaly_type") or "UNKNOWN",
            started_at=_to_seconds(record.get("started_at")) or 0.0,
            ended_at=_to_seconds(record.get("ended_at")),
            expected_trigger=record.get("expected_trigger") or "",
            expected_action=record.get("expected_action") or "",
            deadline=_to_seconds(record.get("deadline")),
        )
        for i, prior in enumerate(s.incidents):
            if prior.incident_id == iid:
                # End record arriving after start; keep the later ended_at. The end record repeats
                # the deadline; one without keeps the start's.
                if ev.ended_at is not None:
                    ev.deadline = ev.deadline if ev.deadline is not None else prior.deadline
                    s.incidents[i] = ev
                return
        s.incidents.append(ev)

    def apply_metric(self, record: dict) -> None:
        """One ``service_metrics`` sample. Samples stay in ``event_time`` order (a late one is
        put in its place; the same second twice keeps the newer)."""
        name = record.get("service_name")
        if not name or name not in self._services:
            return
        t = _to_seconds(record.get("event_time"))
        traffic, latency = record.get("traffic_count"), record.get("latency_ms")
        if t is None or traffic is None or latency is None:
            return
        sample = MetricSample(t, traffic, latency, record.get("error_count") or 0)
        with self._lock:
            samples = self._services[name].samples
            if not samples or t > samples[-1].event_time:
                samples.append(sample)
            else:
                i = bisect.bisect_left(samples, t, key=lambda m: m.event_time)
                if i < len(samples) and samples[i].event_time == t:
                    samples[i] = sample
                else:
                    samples.insert(i, sample)

    # A ticket (D-068) fills in from four topics, in whatever order their records arrive. As
    # for decisions, a record written twice keeps its first Kafka timestamp and the newer
    # content (D-063). A record without a timestamp falls back to the ticket's event_time.

    def apply_ticket(self, record: dict, kafka_ts: float | None = None) -> None:
        """One ``support_tickets`` record: the ticket's fields, and its Kafka timestamp as the
        moment its classifier's run starts. Each classifier reads ``support_tickets`` itself, the
        P1 lane's and the non-P1 lane's alike, so that is where both lanes start (D-089)."""
        with self._lock:
            ticket = self._ticket(record)
            if ticket is not None:
                _fill(ticket, record, TICKET_FIELDS)
                ticket.arrived_at = _earliest(ticket.arrived_at, _written(kafka_ts, ticket))

    def apply_verdict(self, record: dict, kafka_ts: float | None = None) -> None:
        """One ``ticket_verdicts`` record (lab 5.1's P1 classifier or its non-P1 one,
        D-089): the classifier's verdict and reason. Every verdict lands here, so the wall reads
        no ``ticket_triage`` or ``ticket_backlog``, which only split these by severity."""
        with self._lock:
            ticket = self._ticket(record)
            if ticket is not None:
                _fill(ticket, record, TICKET_FIELDS)
                ticket.verdict = _answer(record.get("severity"), VERDICTS)
                ticket.verdict_reason = record.get("reason")
                ticket.classified_at = _earliest(ticket.classified_at, _written(kafka_ts, ticket))

    def _ticket_truth(self, tid: str, record: dict) -> None:
        """A ticket's ``answer_key`` record, from ``apply_answer_key``: the ticket is truly HIGH,
        and should get the record's action, for the medians. A LOW ticket has no record
        (D-076). Its ``started_at`` is the ticket's ``event_time``. Call under the lock."""
        ticket = self._tickets.setdefault(tid, Ticket(tid))
        if ticket.event_time is None:
            ticket.event_time = _to_seconds(record.get("started_at"))
        ticket.true_severity = HIGH
        ticket.expected_action = record.get("expected_action")

    def apply_ticket_decision(self, record: dict, kafka_ts: float | None = None) -> None:
        """One ``checkout_decisions`` record (lab 5.3): the responder's action and reason, kept on
        its ticket, and its Kafka timestamp as the moment the responder answered. Its own topic
        since D-073, so it never goes near ``apply_decision`` or a metric row. The record also
        copies the ticket's source and subject, for readers without a join; the wall leaves them
        to the ticket's own records (``support_tickets``, ``ticket_verdicts``), as it did before
        D-073, so nothing on the page changes."""
        with self._lock:
            ticket = self._ticket(record)
            if ticket is not None:
                if ticket.event_time is None:
                    ticket.event_time = _to_seconds(record.get("event_time"))
                ticket.action = _answer(record.get("action"), RESPONDER_ACTIONS)
                ticket.action_reason = record.get("reason")
                ticket.answered_at = _earliest(ticket.answered_at, _written(kafka_ts, ticket))

    def delete_ticket_decision(self, key: dict) -> None:
        """A ``checkout_decisions`` tombstone's key, ``(event_time, ticket_id)`` (D-076): ``uv run
        reset`` deleted the responder's answer, so the ticket forgets its action, its reason and
        when it came. The ticket keeps the rest: its fields, the classifier's verdict and its
        answer key. Its responder run is open again until the replay's answer comes, which counts
        like a first one."""
        with self._lock:
            ticket = self._tickets.get(key.get("ticket_id"))
            if ticket is not None:
                ticket.action = ticket.action_reason = ticket.answered_at = None

    def _ticket(self, record: dict) -> Ticket | None:
        """The ticket a record is about, made on its first record. Call under the lock."""
        tid = record.get("ticket_id")
        if not tid:
            return None
        return self._tickets.setdefault(tid, Ticket(tid))

    # A finding (D-070) fills in from four topics the same way: its fields from the first record
    # that carries them, a record written twice keeping its first Kafka timestamp and the newer
    # content, and a record without a timestamp falling back to the finding's event_time.

    def apply_finding(self, record: dict) -> None:
        """One ``cve_scans`` record: the finding's fields."""
        with self._lock:
            finding = self._finding(record)
            if finding is not None:
                _fill(finding, record, FINDING_FIELDS)

    def apply_critical_cve(self, record: dict, kafka_ts: float | None = None) -> None:
        """One ``critical_cves`` record (lab 6.1): the moment the security agent's run starts."""
        with self._lock:
            finding = self._finding(record)
            if finding is not None:
                _fill(finding, record, FINDING_FIELDS)
                finding.critical_at = _earliest(finding.critical_at, _written(kafka_ts, finding))

    def _finding_truth(self, fid: str, record: dict) -> None:
        """A finding's ``answer_key`` record, from ``apply_answer_key``: what the critical finding
        should get, for the medians. A finding that isn't critical has no record (D-076).
        Its ``started_at`` is the finding's ``event_time``. Call under the lock."""
        finding = self._findings.setdefault(fid, Finding(fid))
        if finding.event_time is None:
            finding.event_time = _to_seconds(record.get("started_at"))
        finding.expected_action = record.get("expected_action")

    def apply_patch_decision(self, record: dict, kafka_ts: float | None = None) -> None:
        """One ``code_security_decisions`` record (lab 6.4): the security agent's decision and the
        patch agent's answer, kept on its finding. It is no section 4 decision and never goes near
        ``apply_decision``."""
        with self._lock:
            finding = self._finding(record)
            if finding is not None:
                _fill(finding, record, FINDING_FIELDS)
                finding.action = _answer(record.get("action"), SECURITY_ACTIONS)
                finding.reason = record.get("reason")
                finding.commit_sha = record.get("commit_sha")
                finding.patch_started_at = _to_seconds(record.get("patch_started_at"))
                finding.patch_finished_at = _to_seconds(record.get("patch_finished_at"))
                finding.reply = _patch_reply(record.get("raw_response"))
                finding.card_failed = str(record.get("raw_response") or "").startswith(CARD_FAILED_ANSWER)
                finding.decided_at = _earliest(finding.decided_at, _written(kafka_ts, finding))

    def delete_patch_decision(self, key: dict) -> None:
        """A ``code_security_decisions`` tombstone's key, ``(event_time, finding_id)`` (D-076): ``uv run
        reset`` deleted the security agent's decision, so the finding forgets it and all it
        brought: the action and reason, the patch's commit, times and reply, and when it
        came. The finding keeps its fields, lab 6.1's routing and its answer key. Our run is open
        again and the external bar goes until the replay's decision comes, which counts like a
        first one."""
        with self._lock:
            finding = self._findings.get(key.get("finding_id"))
            if finding is not None:
                finding.action = finding.reason = finding.commit_sha = None
                finding.patch_started_at = finding.patch_finished_at = finding.reply = None
                finding.card_failed = False
                finding.decided_at = None

    def _finding(self, record: dict) -> Finding | None:
        """The finding a record is about, made on its first record. Call under the lock."""
        fid = record.get("finding_id")
        if not fid:
            return None
        return self._findings.setdefault(fid, Finding(fid))

    # The score (D-076): progress's rows, one per use case, which Flink's progress INSERT keeps
    # counting over everything in the topics. The wall only shows them.

    def apply_progress(self, record: dict) -> None:
        """One ``progress`` record: a use case's four counts, which replace the ones before. The
        latest record wins, with no first write time kept as a decision keeps one (D-063): the
        INSERT rewrites the row on every change, so the newest is the score, and a count an
        aborted transaction wrote is overwritten by the replay's next one. A service_name that
        isn't one of the four is nothing the table shows."""
        name = record.get("service_name")
        if name not in SCORE_SERVICES:
            return
        counts = {key: int(record.get(column) or 0) for column, key in SCORE_COUNTS.items()}
        with self._lock:
            self._progress[name] = counts

    def delete_progress(self, key: dict) -> None:
        """A ``progress`` tombstone's key, ``service_name``: Flink deleted the use case's row, so
        it shows zeros again. That happens only when every scored row of that use case is
        retracted, which a reset never does (its anomalies stay); ``reset-all`` empties the topic
        with delete-records, which writes no tombstone."""
        with self._lock:
            self._progress.pop(key.get("service_name"), None)

    def record_error(self, topic: str, code: str, detail: str) -> None:
        with self._lock:
            self._connection_errors[topic] = {"code": code, "detail": detail, "ts": time.time()}

    def clear_error(self, topic: str) -> None:
        with self._lock:
            self._connection_errors.pop(topic, None)

    # ---- housekeeping ---------------------------------------------------------

    def trim(self, now: float) -> None:
        """Drop entries whose anchor time is older than ``now - history_seconds - margin``: an
        incident by its end, or by its start while it is open (an incident whose end record
        never came leaves the wall here). The feed calls this every 10 s. The score is left
        alone: it is a running total over everything in the topics, not the last 10 minutes
        (D-076)."""
        cutoff = now - self.history_seconds - RETAIN_MARGIN_SECONDS
        with self._lock:
            for s in self._services.values():
                s.health = [h for h in s.health if h.window_end >= cutoff]
                s.error_rates = [r for r in s.error_rates if r.window_end >= cutoff]
                s.deploys = [d for d in s.deploys if d.at >= cutoff]
                s.samples = [m for m in s.samples if m.event_time >= cutoff]
                s.decisions = [d for d in s.decisions if d.at >= cutoff]
                s.incidents = [i for i in s.incidents
                               if (i.ended_at or i.started_at) >= cutoff]
            # A ticket or a finding goes once the last thing that happened to it is that old.
            self._tickets = {tid: t for tid, t in self._tickets.items()
                             if _latest(t.event_time, t.arrived_at, t.classified_at, t.answered_at) >= cutoff}
            self._findings = {fid: f for fid, f in self._findings.items()
                              if _latest(f.event_time, f.critical_at, f.decided_at, f.patch_finished_at) >= cutoff}

    # ---- snapshot -------------------------------------------------------------

    def snapshot(self, now: float | None = None) -> dict:
        now = now if now is not None else time.time()
        left = now - self.history_seconds
        chart_left = now - CHART_SECONDS

        def rel(t: float) -> float:
            return _axis(t, chart_left)

        with self._lock:
            services, times = [], {}  # the rows, and each use case's times for the score's medians (D-081)
            # The metric services first, then the ticket service: the page's 2x2 grid puts
            # web-gateway and payments on top, checkout and the security row under them (D-081),
            # the score table's order.
            for s in sorted(self._services.values(), key=lambda s: s.name in TICKET_SERVICES):
                if s.name in TICKET_SERVICES:
                    tickets = [t for t in self._tickets.values() if t.service_name in (None, s.name)]
                    row = _ticket_row if self.demo else _hackathon_ticket_row
                    services.append(row(s.name, tickets, now))
                    times[s.name] = _ticket_times(tickets, now)
                elif self.demo:
                    incidents, blocks = _incidents_and_blocks(s, now, left)
                    services.append(_metric_row(s, incidents, blocks, now, left, chart_left, rel))
                    times[s.name] = _incident_times(incidents, blocks, left, now)
                else:
                    services.append(_hackathon_metric_row(s, now, left, chart_left, rel))
                    times[s.name] = _hackathon_incident_times(s, left)
            findings = list(self._findings.values())
            row = _security_row if self.demo else _hackathon_security_row
            services.append(row(findings, now))  # no service: beside them (D-070)
            times[FINDING_SERVICE] = _finding_times(findings, now)
            if not self.demo:  # the hackathon view times remediation alone: no time to detect (D-090)
                times = {name: ([], to_remediate) for name, (_, to_remediate) in times.items()}
            return {
                "view": DEMO_VIEW if self.demo else HACKATHON_VIEW,  # which wall the page draws (D-090)
                "diagram": self.diagram,  # whether the page shows the data-flow link (D-104)
                "chartSeconds": CHART_SECONDS,  # every row's time axis
                "errorThresholdPct": ERROR_RATE_THRESHOLD_PCT,
                "actionWords": dict(ACTION_WORDS),  # how the page names an action, in every tooltip
                "updatedAt": now,
                "connectionErrors": dict(self._connection_errors),
                "services": services,
                "score": _score_json(self._progress, times),  # the scoreboard over the rows (D-076, D-081, D-083)
            }


# ---- snapshot helpers ---------------------------------------------------------

def _incidents_and_blocks(s: ServiceState, now: float, left: float) -> tuple[list[IncidentEvent], list[_Block]]:
    """A metric service's incidents and blocks over the history (``left``), each block with its
    owner: what its row and its medians are both worked out from."""
    rows = {source: sorted((r for r in getattr(s, source) if r.window_end >= left), key=lambda r: r.window_end)
            for source in ("health", "error_rates")}
    incidents = sorted((i for i in s.incidents if _incident_end(i, now) >= left),
                       key=lambda i: i.started_at)
    blocks = _blocks(rows, s.decisions, now)
    for b in blocks:
        b.incident = _owner(b, incidents, s.deploys, now)
    return incidents, blocks


def _metric_row(s: ServiceState, incidents: list[IncidentEvent], blocks: list[_Block],
                now: float, left: float, chart_left: float, rel) -> dict:
    """A metric service's row: its charts and what they draw, and its status. The blocks, the
    incidents and the status are worked out over the history (``left``), the chart shows what
    reaches its last 2 minutes (``chart_left``). A "releases" row adds its running version and
    its Releases list, a "windows" row its window and its newest windows."""
    charts = _charts(s.name)
    status, status_text = _status(blocks, s.deploys, now)
    kind = "releases" if s.name in ERRORS_CHART_SERVICES else "windows"
    row = {
        "name": s.name,
        "row": kind,  # which kind of row the page builds (D-068)
        "status": status,
        "statusText": status_text,
        "groundTruth": [_incident_json(i, [b for b in blocks if b.incident is i], now, rel)
                        for i in incidents if _incident_end(i, now) >= chart_left],
        "blocks": [_block_json(b, now, rel) for b in blocks if (b.end if b.closer else now) >= chart_left],
        "charts": charts,
        "metrics": _samples_json(s.samples, chart_left, now, errors="errors" in charts),
        "deploys": [_deploy_json(d, rel) for d in s.deploys if d.at >= chart_left],
    }
    if kind == "releases":
        row["version"] = s.version
        row["releases"] = _releases_json(s.deploys, left, now)
    else:
        row["windowSeconds"] = int(WINDOW_SECONDS)
        row["windows"] = _windows_json(s.health, left, now)
    return row


def _hackathon_metric_row(s: ServiceState, now: float, left: float, chart_left: float, rel) -> dict:
    """A metric service's row in the hackathon view (D-090): its charts, their samples and deploy
    marks, and a decision mark per record of its decisions table (``web_gateway_decisions`` or
    ``payments_decisions``) on the chart, at its ``window_end``; its status the latest fix's for
    120 s, else neutral. No blocks, no incident boxes. A "releases" row adds its running version
    and Releases list; payments is a "metrics" row, with no windows: its newest raw records
    instead, every 5th second's."""
    charts = _charts(s.name)
    status, status_text = _fix_status(s.decisions, s.deploys, now) or NEUTRAL_STATUS
    kind = "releases" if s.name in ERRORS_CHART_SERVICES else "metrics"
    row = {
        "name": s.name,
        "row": kind,
        "status": status,
        "statusText": status_text,
        "charts": charts,
        "metrics": _samples_json(s.samples, chart_left, now, errors="errors" in charts),
        "deploys": [_deploy_json(d, rel) for d in s.deploys if d.at >= chart_left],
        "decisions": [_decision_json(d, rel) for d in sorted(s.decisions, key=lambda d: d.window_end)
                      if chart_left <= d.window_end <= now],
    }
    if kind == "releases":
        row["version"] = s.version
        row["releases"] = _releases_json(s.deploys, left, now)
    else:
        row["records"] = _records_json(s.name, s.samples, left, now)
    return row


def _records_json(name: str, samples: list[MetricSample], left: float, now: float) -> dict:
    """A metrics row's "Metrics" list (D-090): the newest ``service_metrics`` records up to ``now``
    whose second is a multiple of ``RECORD_EVERY_SECONDS``, newest first, each keyed by its second
    and as the topic holds it; and how many records came in the last 10 minutes (since ``left``),
    every one counted: the topic's rate, not the list's."""

    def at(m: MetricSample) -> float:
        return m.event_time

    rows = samples[:bisect.bisect_right(samples, now, key=at)]
    listed = islice((m for m in reversed(rows) if int(m.event_time) % RECORD_EVERY_SECONDS == 0), RECORDS_LISTED)
    return {
        "count": len(rows) - bisect.bisect_left(rows, left, key=at),
        "newest": [{"key": f"M@{_ms(m.event_time)}", "eventTime": m.event_time,
                    "record": {"event_time": m.event_time, "service_name": name, "traffic_count": m.traffic_count,
                               "latency_ms": m.latency_ms, "error_count": m.error_count}}
                   for m in listed],
    }


def _decision_json(d: DecisionMark, rel) -> dict:
    """A decision mark of the hackathon view: one ``web_gateway_decisions`` or
    ``payments_decisions`` record, at its ``window_end``, keyed by it as the table is (one decision
    per window, D-076), with what its tooltip shows."""
    return {"key": f"DEC@{_ms(d.window_end)}", "t": rel(d.window_end), "action": d.action,
            "target": d.target, "reason": d.reason}


def _charts(name: str) -> list[str]:
    """The charts a metric row shows, top to bottom (D-067)."""
    return ["errors"] if name in ERRORS_CHART_SERVICES else ["latency", "traffic"]


def _samples_json(samples: list[MetricSample], left: float, now: float, errors: bool = False) -> list[dict]:
    """The samples on the chart, oldest first: ``t`` is the axis position of ``event_time``.
    A sample stamped after ``now`` (it covers the second still running) waits for the next
    snapshot. Latency is rounded to 0.1 ms, which is all the page shows. With ``errors``,
    ``errorPct`` is the share of the second's requests that failed, in %, to 0.1; a second
    without requests has none (the page leaves a gap)."""
    start = bisect.bisect_left(samples, left, key=lambda m: m.event_time)
    out = []
    for m in samples[start:]:
        if m.event_time > now:
            continue
        sample = {"t": round(m.event_time - left, 3), "traffic": m.traffic_count, "latency": round(m.latency_ms, 1)}
        if errors:
            sample["errorPct"] = round(100 * m.error_count / m.traffic_count, 1) if m.traffic_count else None
        out.append(sample)
    return out


def _deploy_json(d: DeployMark, rel) -> dict:
    return {"key": f"{d.kind}@{_ms(d.at)}", "t": rel(d.at), "kind": d.kind,
            "version": d.version, "previousVersion": d.previous_version}


def _releases_json(deploys: list[DeployMark], left: float, now: float) -> dict:
    """A Releases list (D-068): the newest DEPLOYs of the last 10 minutes, newest first, and
    their count. A deploy's rollback is the first ROLLBACK after it that leaves its version
    (versions are never reused); the list says how long the deploy ran before it, in seconds
    and in the words the page shows."""
    recent = [d for d in deploys if d.kind == "DEPLOY" and left <= d.at <= now]

    def rolled_back_after(d: DeployMark) -> float | None:
        back = next((r for r in deploys if r.kind == "ROLLBACK" and r.at >= d.at
                     and r.previous_version == d.version), None)
        return back.at - d.at if back else None

    newest = []
    for d in reversed(recent[-RELEASES_LISTED:]):
        after = rolled_back_after(d)
        newest.append({"key": f"{d.kind}@{_ms(d.at)}", "version": d.version, "deployedAt": d.at,
                       "rolledBackAfter": after, "rolledBackAfterText": None if after is None else _dur_words(after)})
    return {"count": len(recent), "newest": newest}


def _windows_json(health: list[HealthRow], left: float, now: float) -> dict:
    """A windows row's "Aggregated records" (D-068): the newest service_health windows, newest
    first, each with its whole record and the columns that flag it: each status column that
    flags it (a latency HIGH, a traffic HIGH or LOW) after the column it judges, which the line
    shows first; and the count of flagged windows of the last 10 minutes."""
    def flags(h: HealthRow) -> list[str]:
        statuses = dict.fromkeys(t.column for t in TRIGGERS if t.source == "health" and getattr(h, t.column) == t.flag)
        return [c for status in statuses for c in (JUDGED[status], status)]

    rows = sorted((h for h in health if h.window_end <= now), key=lambda h: h.window_end)
    return {
        "flagged": sum(1 for h in rows if h.window_end >= left and flags(h)),
        "newest": [{"key": f"W@{_ms(h.window_end)}", "windowEnd": h.window_end, "record": h.record, "flags": flags(h)}
                   for h in reversed(rows[-WINDOWS_LISTED:])],
    }


def _blocks(rows: dict[str, list], decisions: list[DecisionMark], now: float) -> list[_Block]:
    """The blocks still on the wall, by start: answered ones, and unanswered ones until
    ``ANSWER_WAIT_SECONDS`` after their run's last detection. ``rows`` holds each source's
    rows on the chart, by window (``Trigger.source``)."""
    blocks = []
    for trigger in TRIGGERS:
        for run in _runs(rows[trigger.source], trigger):
            if run[0].detected_at is None:
                continue  # a row from before detected_at existed: no block
            windows = {_ms(r.window_end) for r in run}
            answers = sorted((d for d in decisions
                              if d.trigger == trigger.name and _ms(d.window_end) in windows),
                             key=lambda d: d.at)
            last_detected = max(r.detected_at for r in run if r.detected_at is not None)
            if not answers and now - last_detected > ANSWER_WAIT_SECONDS:
                continue
            blocks.append(_Block(trigger, run[0].detected_at, run[0].window_end, answers))
    return sorted(blocks, key=lambda b: b.start)


def _runs(rows: list, trigger: Trigger) -> list[list]:
    """Consecutive rows flagged for ``trigger``; any other row ends a run."""
    runs: list[list] = []
    current: list = []
    for row in rows:
        if getattr(row, trigger.column) == trigger.flag:
            current.append(row)
        elif current:
            runs.append(current)
            current = []
    if current:
        runs.append(current)
    return runs


def _owner(block: _Block, incidents: list[IncidentEvent], deploys: list[DeployMark],
           now: float) -> IncidentEvent | None:
    """The incident on the block's metric whose span, extended by the grace period,
    overlaps the run's first window, unless it ended before the latest DEPLOY that window
    could hold (D-102): a breach on the next release is never the previous bad release's."""
    window_start = block.first_window_end - WINDOW_SECONDS
    latest = max((d.at for d in deploys if d.kind == "DEPLOY" and d.at < block.first_window_end), default=None)
    for inc in incidents:
        if INCIDENT_METRIC.get(inc.incident_type) != block.trigger.metric:
            continue
        end = _incident_end(inc, now)
        if latest is not None and end <= latest:
            continue
        if window_start < end + OWNERSHIP_GRACE_SECONDS and block.first_window_end > inc.started_at:
            return inc
    return None


def _verdict(inc: IncidentEvent, owned: list[_Block], now: float) -> str:
    if any(b.closer for b in owned):
        return "answered"
    if inc.ended_at is not None and now - inc.ended_at > MISSED_AFTER_SECONDS:
        return "missed"
    return "pending"


def _incident_json(inc: IncidentEvent, owned: list[_Block], now: float, rel) -> dict:
    first = owned[0] if owned else None
    verdict = _verdict(inc, owned, now)
    return {
        "incidentId": inc.incident_id,
        "type": inc.incident_type,
        "metric": INCIDENT_METRIC.get(inc.incident_type),
        "start": rel(inc.started_at),
        "end": rel(_incident_end(inc, now)),
        "open": inc.ended_at is None,
        "verdict": verdict,
        "detectedAt": rel(first.start) if first else None,
        "timeToDetect": first.start - inc.started_at if first else None,
        "timeToAnswer": first.end - first.start if first and first.closer else None,
    }


# A use case's times over the last 10 minutes, for its medians (D-081): to detect, to remediate.
Times = tuple[list[float], list[float]]


def _medians_json(to_detect: list[float], to_remediate: list[float]) -> dict:
    """Two medians for the score, a use case's (D-081) or the Total's (D-083): in seconds (None
    with nothing to take one over) and in the words the page shows."""
    to_detect_median, to_remediate_median = _median(to_detect), _median(to_remediate)
    return {
        "medianTimeToDetect": to_detect_median,
        "medianTimeToRemediate": to_remediate_median,
        "medianTimeToDetectText": _dur_text(to_detect_median),
        "medianTimeToRemediateText": _dur_text(to_remediate_median),
    }


def _incident_times(incidents: list[IncidentEvent], blocks: list[_Block], left: float, now: float) -> Times:
    """A metric service's times for its medians: over the answered incidents that started in the
    last 10 minutes (one cut by the chart's left edge started earlier), and their blocks."""
    to_detect, to_remediate = [], []
    for inc in incidents:
        if inc.started_at < left:
            continue
        owned = [b for b in blocks if b.incident is inc]
        if _verdict(inc, owned, now) == "answered":
            # Spec decision 29: timeToDetect + timeToAnswer, the first block's start to its answer.
            # While the first block is still drawn unanswered that sum is undefined, so it runs
            # to the first answer of a later block instead.
            first = owned[0]
            answered = first if first.closer else min((b for b in owned if b.closer), key=lambda b: b.end)
            to_detect.append(first.start - inc.started_at)
            to_remediate.append(answered.end - inc.started_at)
    return to_detect, to_remediate


def _hackathon_incident_times(s: ServiceState, left: float) -> Times:
    """A metric service's times in the hackathon view (D-090), which has no blocks: over the incidents
    that started in the last 10 minutes, the incident's start -> the Kafka timestamp of the decision
    ``progress`` matches to it (sql/insert_progress.sql): the service's decisions record
    (``web_gateway_decisions`` or ``payments_decisions``) on the earliest window that overlaps
    ``[started_at, deadline)``, ``window_end > started_at`` and ``window_end - 10 s < deadline``,
    whatever its action. No time to detect."""
    to_remediate = []
    for inc in s.incidents:
        if inc.started_at < left or inc.deadline is None:
            continue
        matched = [d for d in s.decisions
                   if d.window_end > inc.started_at and d.window_end - WINDOW_SECONDS < inc.deadline]
        if matched:
            to_remediate.append(min(matched, key=lambda d: d.window_end).at - inc.started_at)
    return [], to_remediate


# ---- a timeline's runs: checkout's (D-068) and the security row's (D-070) --------------------

@dataclass
class _Run:
    """One agent's work on one ticket or one finding, as a timeline draws it (spec decision 34;
    spec decision 24 for a finding)."""
    lane: Lane
    item: Ticket | Finding
    start: float
    end: float                  # the answer; now while open; the row's wait after the start with no answer
    open: bool
    label: str
    outcome: str | None = None  # a ticket run's verdict or action, in words; None with no answer
    reason: str | None = None   # the reason given with it


def _run(lane: Lane, item: Ticket | Finding, start: float, answered: float | None, wait: float, now: float,
         label: Callable[[float], str], outcome: str | None = None, reason: str | None = None) -> _Run:
    """An answered run reads ``label`` of how long it took ("High in 4s"); an unanswered one is open
    and reads "Working 3s" until ``wait`` after its start, then ends there and reads "No answer"."""
    if answered is not None:
        end = max(start, answered)
        return _Run(lane, item, start, end, False, label(end - start), outcome, reason)
    if now - start <= wait:
        return _Run(lane, item, start, now, True, f"Working {_dur_words(now - start)}")
    return _Run(lane, item, start, start + wait, False, "No answer")


def _run_json(run: _Run, left: float, item_id: str, about: dict, tip: dict) -> dict:
    """A bar as the page draws it: its key and lane, ``about`` (the ticket's or the finding's
    fields), where it starts and ends on the timeline whose left edge is ``left``, whether it is
    open, its label, and ``tip``, the rest of its tooltip, in that order."""
    return {
        "key": f"{run.lane.key}@{item_id}",  # who the bar is from one snapshot to the next (D-062)
        "lane": run.lane.key,
        **about,
        "start": _axis(run.start, left),
        "end": _axis(run.end, left),
        "open": run.open,
        "label": run.label,
        **tip,
    }


def _lanes_json(lanes: tuple[Lane, ...], busy: set[Lane], states: bool = True) -> list[dict]:
    """The lanes, top to bottom, each with its name, the line under it if it has one, whether its
    agent is working, and that in words ("Working" or "Idle") unless the lane has no state. Without
    ``states`` no lane has one: the hackathon view draws no open run, so it never knows (D-090)."""
    return [{"key": lane.key, "name": lane.name, **({"detail": lane.detail} if lane.detail is not None else {}),
             "working": lane in busy,
             "state": ("Working" if lane in busy else "Idle") if lane.has_state and states else None}
            for lane in lanes]


# ---- a ticket row (D-068) ---------------------------------------------------------

LIST_LENGTH = 5           # the newest tickets the list shows
RECEIVED_SECONDS = 600.0  # "N received" counts the tickets created this long ago or since
TICKET_WAIT_SECONDS = 30.0  # a run nobody answered ends this long after it started
# The two SLA lanes' classifiers (D-089), both lab 5.1's: one on the P1 tickets, one on the P2 and P3.
P1_CLASSIFIER_LANE = Lane("p1_classifier", "P1 classifier")
NON_P1_CLASSIFIER_LANE = Lane("non_p1_classifier", "Non-P1 classifier")
RESPONDER_LANE = Lane("responder", "Responder")
CLASSIFIER_LANES = (P1_CLASSIFIER_LANE, NON_P1_CLASSIFIER_LANE)
TICKET_LANES = (*CLASSIFIER_LANES, RESPONDER_LANE)  # the timeline's, top to bottom
# The hackathon view's one lane (D-090): the teams' checkout_decisions, whatever reads the tickets before.
DECISIONS_LANE = Lane("decisions", "Decisions", has_state=False)
TICKET_FIELDS = ("source", "service_name", "priority", "subject")  # what ticket_verdicts copies


def _ticket_list_json(tickets: list[Ticket], now: float, left: float) -> dict:
    """What a ticket row shows in both views: its two sources, the list (the newest 5 and the count
    of the last 10 minutes) and the marks of the timeline whose left edge is ``left``."""
    listed = sorted((t for t in tickets if t.event_time is not None and t.priority is not None),
                    key=lambda t: t.event_time, reverse=True)
    return {
        "sources": [{"key": s.code, "name": s.name} for s in SOURCES],
        "tickets": {
            "received": sum(1 for t in listed if now - RECEIVED_SECONDS <= t.event_time <= now),
            "newest": [{"id": t.ticket_id, "source": t.source, "sourceName": _source_name(t.source),
                        "priority": t.priority, "subject": t.subject, "eventTime": t.event_time}
                       for t in listed[:LIST_LENGTH]],
        },
        "marks": [{"id": t.ticket_id, "priority": t.priority, "subject": t.subject,
                   "sourceName": _source_name(t.source), "t": t.event_time - left}
                  for t in reversed(listed) if left <= t.event_time <= now],
    }


def _ticket_row(name: str, tickets: list[Ticket], now: float) -> dict:
    """A ticket service's row: its status, its two sources, the list, and the
    timeline with each lane's state and each run's tone and track. Timeline positions are
    seconds from its left edge, ``now - CHART_SECONDS``. The status and ``openTickets`` take an
    open run in any of the three lanes (D-089)."""
    left = now - CHART_SECONDS
    every_run = sorted((r for t in tickets for r in _agent_runs(t, now)), key=lambda r: r.start)
    # Each lane on its own, over every run the state holds, so a run's track never changes as an
    # earlier one scrolls out (issue 13).
    tracks = {lane: _tracks([r for r in every_run if r.lane is lane], lambda r: r.item.ticket_id)
              for lane in TICKET_LANES}
    runs = [r for r in every_run if r.end >= left]
    working = [r for r in runs if r.open]
    busy = {r.lane for r in working}
    return {
        "name": name,
        "row": "tickets",  # which kind of row the page builds (D-068)
        "status": "working" if working else "healthy",
        "statusText": "Agents on tickets" if working else "Healthy",
        **_ticket_list_json(tickets, now, left),
        "runs": [_ticket_run_json(r, left, tracks[r.lane]) for r in runs],
        "lanes": _lanes_json(TICKET_LANES, busy),
        "openTickets": len({r.item.ticket_id for r in working}),
    }


def _hackathon_ticket_row(name: str, tickets: list[Ticket], now: float) -> dict:
    """A ticket service's row in the hackathon view (D-090): the sources, the list and the marks as in
    the demo view, and one "Decisions" lane, a closed bar per ``checkout_decisions`` record
    (``_decision_run``), with its tone and its track. No open runs, so no "No answer", no "Agents on
    tickets" and no ``openTickets``: the status is neutral, as a metric row's is there."""
    left = now - CHART_SECONDS
    every_run = sorted((r for t in tickets if (r := _decision_run(t, now)) is not None), key=lambda r: r.start)
    tracks = _tracks(every_run, lambda r: r.item.ticket_id)
    status, status_text = NEUTRAL_STATUS
    return {
        "name": name,
        "row": "tickets",
        "status": status,
        "statusText": status_text,
        **_ticket_list_json(tickets, now, left),
        "runs": [_ticket_run_json(r, left, tracks) for r in every_run if r.end >= left],
        "lanes": _lanes_json((DECISIONS_LANE,), set(), states=False),
    }


def _decision_run(ticket: Ticket, now: float) -> _Run | None:
    """The hackathon view's bar for a ticket's ``checkout_decisions`` record, drawn once it has landed:
    from the ticket's arrival (its ``support_tickets`` record's Kafka timestamp, or its event_time, the
    decision's key, when the wall doesn't hold that record) to the decision's Kafka timestamp. It
    reads as the responder's does ("Scale out in 6s"). None before the decision."""
    start = ticket.arrived_at if ticket.arrived_at is not None else ticket.event_time
    if ticket.answered_at is None or start is None:
        return None
    return _ticket_run(DECISIONS_LANE, ticket, start, ticket.answered_at, _words(ticket.action, ACTION_WORDS),
                       ticket.action_reason, now)


def _source_name(code: str | None) -> str | None:
    """A ticket source as a person reads it: "Zendesk" for ZENDESK."""
    return SOURCES_BY_CODE[code].name if code in SOURCES_BY_CODE else code


def _ticket_times(tickets: list[Ticket], now: float) -> Times:
    """A ticket service's times for its medians (spec decision 36, D-081), over every truly HIGH ticket
    created in the last 10 minutes (an ``answer_key`` record; a ticket without one is LOW, D-076),
    whatever its priority (D-090; D-089 took the P1s alone): ticket -> the classifier's HIGH verdict,
    and ticket -> its ``checkout_decisions`` record, whatever the action. The hackathon view keeps the
    second alone (``snapshot``): it has no time to detect."""
    injected = [t for t in tickets if t.true_severity == HIGH
                and t.event_time is not None and now - RECEIVED_SECONDS <= t.event_time <= now]
    return (
        [t.classified_at - t.event_time for t in injected if t.verdict == HIGH and t.classified_at is not None],
        [t.answered_at - t.event_time for t in injected if t.answered_at is not None],
    )


def _agent_runs(ticket: Ticket, now: float) -> list[_Run]:
    """The classifier's run, from the support_tickets record to the verdict, in its priority's
    lane, and for a HIGH verdict in either lane the responder's, from the verdict to the decision
    (D-089). A ticket with no priority gets no classifier run: neither INSERT's filter takes it."""
    runs = []
    lane = _classifier_lane(ticket.priority)
    if ticket.arrived_at is not None and lane is not None:
        runs.append(_ticket_run(lane, ticket, ticket.arrived_at, ticket.classified_at,
                                _words(ticket.verdict, VERDICT_WORDS), ticket.verdict_reason, now))
    if ticket.verdict == HIGH and ticket.classified_at is not None:
        runs.append(_ticket_run(RESPONDER_LANE, ticket, ticket.classified_at, ticket.answered_at,
                                _words(ticket.action, ACTION_WORDS), ticket.action_reason, now))
    return runs


def _classifier_lane(priority: str | None) -> Lane | None:
    """The lane whose classifier reads a ticket of this priority, by the two INSERTs' filters
    (D-089): ``priority = 'P1'`` the P1 lane's, ``priority <> 'P1'`` the non-P1 lane's. A null
    priority passes neither."""
    if priority is None:
        return None
    return P1_CLASSIFIER_LANE if priority == "P1" else NON_P1_CLASSIFIER_LANE


def _ticket_run(lane: Lane, ticket: Ticket, start: float, answered: float | None, outcome: str | None,
                reason: str | None, now: float) -> _Run:
    """An answered run reads its outcome and how long it took ("High in 4s"), and carries both
    for its tooltip."""
    return _run(lane, ticket, start, answered, TICKET_WAIT_SECONDS, now,
                lambda took: f"{outcome} in {_dur_words(took)}", outcome, reason)


def _ticket_tone(run: _Run) -> str | None:
    """The colour of what a ticket run reads, by name, for the page (issue 13), as
    ``_security_tone`` names our security agent's: either classifier's "good" for a HIGH verdict,
    "muted" for LOW, "bad" for INVALID and "No answer" (both lanes alike, D-089); the
    responder's, and the hackathon view's Decisions lane's (D-090), "good" for any action but
    INVALID, "bad" for INVALID and "No answer"; None while the run is open, which the page draws in
    the text colour. It says the outcome, not whether it was right: that is the score's and
    evaluate's (spec decision 36)."""
    if run.open:
        return None
    t = run.item
    if run.lane in CLASSIFIER_LANES:
        return VERDICT_TONES.get(t.verdict, "bad")
    return "bad" if t.action in (None, INVALID) else "good"


VERDICT_WORDS = {HIGH: "High", LOW: "Low", INVALID: "Invalid"}
VERDICT_TONES = {HIGH: "good", LOW: "muted"}  # and the colour the page draws those words in
# Every action in words: the responder's bars, and the snapshot's actionWords for the page's
# tooltips, so an action reads the same everywhere.
ACTION_WORDS = {"ROLLBACK": "Roll back", "SCALE_OUT": "Scale out", "INVESTIGATE_UPSTREAM": "Investigate upstream",
                "OBSERVE": "Observe", INVALID: "Invalid"}


def _words(code: str | None, words: dict[str, str]) -> str | None:
    if code is None:
        return None
    return words.get(code) or code.replace("_", " ").capitalize()


def _ticket_run_json(run: _Run, left: float, tracks: dict[str, tuple[int, bool]]) -> dict:
    t = run.item
    track, split = tracks.get(t.ticket_id, (0, False))
    return _run_json(run, left, t.ticket_id, {"ticketId": t.ticket_id, "priority": t.priority, "subject": t.subject},
                     {"outcome": run.outcome, "reason": run.reason, "tone": _ticket_tone(run),
                      "track": track, "split": split})


def _dur_words(sec: float) -> str:
    """A duration as the design writes it: "6s", "1m 05s", to the nearest second (a half up)."""
    sec = int(max(0.0, sec) + 0.5)
    return f"{sec}s" if sec < 60 else f"{sec // 60}m {sec % 60:02d}s"


def _dur_text(sec: float | None) -> str:
    """A median's duration: "6s", or "—" with nothing to show."""
    return "—" if sec is None else _dur_words(sec)


def _latest(*times: float | None) -> float:
    """The latest of the moments known about a ticket or a finding (0 with none), the anchor
    ``trim()`` drops it by."""
    return max((t for t in times if t is not None), default=0.0)


def _written(kafka_ts: float | None, item: Ticket | Finding) -> float | None:
    """When a ticket's or a finding's record was written: its Kafka timestamp, else the ticket's
    creation or the finding's report."""
    return kafka_ts if kafka_ts is not None else item.event_time


def _fill(item: Ticket | Finding, record: dict, fields: tuple[str, ...]) -> None:
    """A ticket's or a finding's own fields from any record that carries them (support_tickets or
    cve_scans, and the records that copy them: ticket_verdicts, critical_cves and
    code_security_decisions). A field already known stays; one a record leaves empty (None or "") waits
    for a record that carries it."""
    if item.event_time is None:
        item.event_time = _to_seconds(record.get("event_time"))
    for name in fields:
        if getattr(item, name) is None and record.get(name) not in (None, ""):
            setattr(item, name, record[name])


# ---- the "Code security incidents" row (D-070) -----------------------------------------

SECURITY_ROW = "security"  # the row kind; the services' rows are "releases", "tickets" and "windows"
SECURITY_NAME = "Code security incidents"
SECURITY_WAIT_SECONDS = 60.0  # our agent's run gives up this long after it started; checkout's 30 s is too short
SCANNED_SECONDS = 600.0       # "N scanned" and the medians count the findings reported this long ago or since
FINDINGS_LISTED = 5           # the newest findings the list shows
# The timeline's lanes, top to bottom: our agent's, and the patch agent's. The patch agent is always
# "external" on the wall (spec Terms), and the wall hears of its call only when our agent answers (spec
# decision 24), so its lane never says it is working. Its gutter names it, with what it is under the
# name (issue 13).
SECURITY_AGENT_LANE = Lane("security-agent", "Security agent")
EXTERNAL_LANE = Lane("external", "External agent", has_state=False, detail="LangGraph · A2A")
SECURITY_LANES = (SECURITY_AGENT_LANE, EXTERNAL_LANE)
FINDING_FIELDS = ("repository", "cve_id", "package", "installed_version", "fixed_version", "cvss_score")
SECURITY_ACTION_WORDS = {PATCH: "Patch", DISMISS: "Dismiss", INVALID: "Invalid"}
DECIDED_WORDS = {PATCH: "Patched", DISMISS: "Dismissed"}  # our closed bar: "Patched in 12s"
DECIDED_TONES = {PATCH: "good", DISMISS: "muted"}         # and the colour the page draws those words in
# How Flink's answer starts when it can't fetch the patch agent's card: the whole agent call
# fails before the model answers, so lab 6.4 writes a null action, an INVALID here (issue 02's
# step 5, a stopped patch agent).
CARD_FAILED_ANSWER = "Exception while initializing A2A client"


def _security_row(findings: list[Finding], now: float) -> dict:
    """The "Code security incidents" row: its status, the list of findings,
    and the timeline with its two lanes. Timeline positions are seconds from its left edge,
    ``now - CHART_SECONDS``."""
    left = now - CHART_SECONDS
    every_run = sorted((r for f in findings for r in _finding_runs(f, now)), key=lambda r: r.start)
    # Our agent's runs, over every run, so a run's track never changes as an earlier one scrolls
    # out; the patch agent's take their caller's (_finding_run_json).
    tracks = _tracks([r for r in every_run if r.lane is SECURITY_AGENT_LANE], lambda r: r.item.finding_id)
    runs = [r for r in every_run if r.end >= left]
    working = [r for r in runs if r.open]
    busy = {r.lane for r in working}
    return {
        "name": SECURITY_NAME,
        "row": SECURITY_ROW,  # which kind of row the page builds
        "status": "working" if working else "healthy",
        "statusText": "Agent on critical CVE" if working else "Healthy",
        **_finding_list_json(findings, now, left),
        "runs": [_finding_run_json(r, left, tracks) for r in runs],
        "lanes": _lanes_json(SECURITY_LANES, busy),
        "openCriticals": len({r.item.finding_id for r in working}),
    }


def _hackathon_security_row(findings: list[Finding], now: float) -> dict:
    """The "Code security incidents" row in the hackathon view (D-090): the list and the marks as in
    the demo view, and the two lanes with the bars of the decisions that have landed
    (``_hackathon_finding_runs``). No open runs, so no "Working" bar, no "No answer", no "Agent on
    critical CVE" and no ``openCriticals``, and no lane says Working or Idle: the status is neutral,
    as a metric row's is there."""
    left = now - CHART_SECONDS
    every_run = sorted((r for f in findings for r in _hackathon_finding_runs(f, now)), key=lambda r: r.start)
    tracks = _tracks([r for r in every_run if r.lane is SECURITY_AGENT_LANE], lambda r: r.item.finding_id)
    status, status_text = NEUTRAL_STATUS
    return {
        "name": SECURITY_NAME,
        "row": SECURITY_ROW,
        "status": status,
        "statusText": status_text,
        **_finding_list_json(findings, now, left),
        "runs": [_finding_run_json(r, left, tracks) for r in every_run if r.end >= left],
        "lanes": _lanes_json(SECURITY_LANES, set(), states=False),
    }


def _finding_list_json(findings: list[Finding], now: float, left: float) -> dict:
    """What the security row shows in both views: the list of findings (the newest 5 and the count of
    the last 10 minutes) and the marks of the timeline whose left edge is ``left``."""
    listed = sorted((f for f in findings if f.event_time is not None and f.cvss_score is not None),
                    key=lambda f: f.event_time, reverse=True)
    return {
        "findings": {
            "scanned": sum(1 for f in listed if now - SCANNED_SECONDS <= f.event_time <= now),
            "newest": [{"id": f.finding_id, "repository": f.repository, "cveId": f.cve_id, "cvssScore": f.cvss_score,
                        "critical": f.critical, "eventTime": f.event_time} for f in listed[:FINDINGS_LISTED]],
        },
        "marks": [{"id": f.finding_id, "cveId": f.cve_id, "critical": f.critical, "t": f.event_time - left}
                  for f in reversed(listed) if left <= f.event_time <= now],
    }


def _finding_runs(finding: Finding, now: float) -> list[_Run]:
    """Our agent's run, from lab 6.1's record (the finding's event_time when only the decision
    has come) to the decision, and the patch agent's (``_external_run``)."""
    runs = []
    start = finding.critical_at
    if start is None and finding.decided_at is not None:
        start = finding.event_time
    if start is not None:
        runs.append(_run(SECURITY_AGENT_LANE, finding, start, finding.decided_at, SECURITY_WAIT_SECONDS, now,
                         lambda took: _security_label(finding, took)))
    external = _external_run(finding)
    return [*runs, external] if external else runs


def _hackathon_finding_runs(finding: Finding, now: float) -> list[_Run]:
    """The hackathon view's runs of a finding (D-090), once its ``code_security_decisions`` record has landed:
    our agent's, from the finding's event_time to the record's Kafka timestamp, read as the demo
    view's ("Patched in 12s"), and the patch agent's (``_external_run``). None before."""
    if finding.decided_at is None or finding.event_time is None:
        return []
    ours = _run(SECURITY_AGENT_LANE, finding, finding.event_time, finding.decided_at, SECURITY_WAIT_SECONDS, now,
                lambda took: _security_label(finding, took))
    external = _external_run(finding)
    return [ours, external] if external else [ours]


def _external_run(finding: Finding) -> _Run | None:
    """The patch agent's run, from the patch's start to its finish, once the decision has brought
    both."""
    began, ended = finding.patch_started_at, finding.patch_finished_at
    if began is None or ended is None:
        return None
    took = _dur_words(max(began, ended) - began)
    label = f"{finding.commit_sha} in {took}" if finding.commit_sha else took
    return _Run(EXTERNAL_LANE, finding, began, max(began, ended), False, label)


def _overlap(a: _Run, b: _Run) -> bool:
    """Whether two runs share a moment; one that starts as the other ends does not. An open run
    ends now."""
    return a.start < b.end and b.start < a.end


def _tracks(runs: list[_Run], id_of: Callable[[_Run], str]) -> dict[str, tuple[int, bool]]:
    """Where each run of one lane is drawn in it, by the id of its finding or ticket (``id_of``):
    its track, 0 (the top half) or 1 (the bottom half), and whether it is split, drawn half
    height on that track for its whole length because it overlaps another run of the lane. In
    start order, a run takes track 0 unless a run it overlaps has it, else track 1; with both
    taken, the track whose run ends first, though those two bars may then overlap. The security
    row's issue 13 drew our security agent's lane this way, and checkout's issue 13 draws each of
    its lanes so, each on its own (three since D-089)."""
    lane = sorted(runs, key=lambda r: (r.start, id_of(r)))
    placed: list[tuple[_Run, int]] = []
    for run in lane:
        taken = [(other, track) for other, track in placed if _overlap(run, other)]
        held = {track for _, track in taken}
        track = 0 if 0 not in held else 1 if 1 not in held else min(taken, key=lambda p: p[0].end)[1]
        placed.append((run, track))
    return {id_of(run): (track, any(_overlap(run, other) for other in lane if other is not run))
            for run, track in placed}


def _security_label(finding: Finding, took: float) -> str:
    """What our closed bar reads: the outcome, and how long it took when it is an answer."""
    if _unreachable(finding):
        return "Patch agent unreachable"
    decided = DECIDED_WORDS.get(finding.action)
    return f"{decided} in {_dur_words(took)}" if decided else "Invalid answer"


def _security_tone(run: _Run) -> str | None:
    """The colour of what our bar reads, by name, for the page (issue 13): "good" for "Patched in",
    "muted" for "Dismissed in", "bad" for "Patch agent unreachable", "Invalid answer" and "No
    answer", and None while the run is open, which the page draws in the text colour."""
    if run.open:
        return None
    f = run.item
    return "bad" if _unreachable(f) else DECIDED_TONES.get(f.action, "bad")


def _unreachable(finding: Finding) -> bool:
    """A PATCH that brought no commit back, or an INVALID that is Flink's error for a
    patch agent it could not reach, which is what a stopped one gives (the user's decision, the
    code review's S-c1). Our bar reads "Patch agent unreachable", in red, for both."""
    return finding.patch_failed or (finding.action == INVALID and finding.card_failed)


def _hatch(run: _Run) -> tuple[float, float] | None:
    """The part of our bar the patch covers, hatched while our agent waited on the patch agent.
    The patch's times are the laptop's clock and our bar's are Kafka's, so the span is clipped
    to the bar."""
    f = run.item
    if f.patch_started_at is None or f.patch_finished_at is None:
        return None
    began, ended = max(run.start, f.patch_started_at), min(run.end, f.patch_finished_at)
    return (began, ended) if began < ended else None


def _finding_run_json(run: _Run, left: float, tracks: dict[str, tuple[int, bool]]) -> dict:
    f = run.item
    about = {"findingId": f.finding_id, "repository": f.repository, "cveId": f.cve_id, "cvssScore": f.cvss_score}
    tip = _decision_tip(run, left) if run.lane is SECURITY_AGENT_LANE else _patch_tip(run)
    track, split = tracks.get(f.finding_id, (0, False))
    return _run_json(run, left, f.finding_id, about, {**tip, "track": track, "split": split})


def _decision_tip(run: _Run, left: float) -> dict:
    """Our bar's tooltip: the action, its outcome in the tooltip's words, the reason and the
    commit, and where the hatch is."""
    f = run.item
    hatch = _hatch(run)
    return {
        "action": f.action,
        "outcome": _words(f.action, SECURITY_ACTION_WORDS),
        "outcomeText": _outcome_text(run),  # the page writes it as it comes (the code review's M5)
        "reason": f.reason,
        "commit": f.commit_sha,
        "unreachable": _unreachable(f),
        "tone": _security_tone(run),  # the colour of the label, so the page tests no action
        "waitFrom": _axis(hatch[0], left) if hatch else None,
        "waitTo": _axis(hatch[1], left) if hatch else None,
    }


def _outcome_text(run: _Run) -> str:
    """What our agent's run came to, as its tooltip says it: the action and the commit, or what
    a stopped patch agent, an answer with no action, a failed patch or no answer at all left."""
    f = run.item
    lost = f.action == INVALID and _unreachable(f)  # a stopped patch agent: Flink's agent card error
    if lost:
        said = "The patch agent could not be reached, so no decision came back."
    elif f.action == INVALID:
        said = "No PATCH or DISMISS came back."
    elif f.action is not None:
        said = f"Action: {_words(f.action, SECURITY_ACTION_WORDS)}."
    else:
        said = "Waiting for the security agent." if run.open else "The security agent gave no answer."
    if f.commit_sha:
        return f"{said} Commit {f.commit_sha}."
    return f"{said} No commit came back." if _unreachable(f) and not lost else said


def _patch_tip(run: _Run) -> dict:
    """The external bar's tooltip: the patch agent's reply, its times and how long it took."""
    f = run.item
    return {
        "commit": f.commit_sha,
        "reply": f.reply,
        "startedAt": f.patch_started_at,
        "finishedAt": f.patch_finished_at,
        "duration": run.end - run.start,
        "durationText": _dur_words(run.end - run.start),
    }


def _finding_times(findings: list[Finding], now: float) -> Times:
    """The security row's times for its medians (spec decision 26, D-081), over the critical findings reported
    in the last 10 minutes that have an answer key: finding -> decision, whatever the action and
    however late, and finding -> the patch's finish, patched only."""
    scored = [f for f in findings if f.critical and f.expected_action is not None
              and f.event_time is not None and now - SCANNED_SECONDS <= f.event_time <= now]
    return (
        [f.decided_at - f.event_time for f in scored if f.decided_at is not None],
        [f.patch_finished_at - f.event_time for f in scored
         if f.patched and f.patch_finished_at is not None],
    )


def _patch_reply(answer) -> str | None:
    """What the patch agent replied, from the security agent's JSON answer (D-092): its patch's
    summary, or "FAILED: <error>" when the summary is null and the agent put why the call failed
    in error, or None (DISMISS's null patch, an answer that is no JSON object, Flink's error).
    A ```json code fence around the answer is stripped first, as lab 6.4 strips it."""
    try:
        answer = answer.replace("```json", "").replace("```", "") if isinstance(answer, str) else None
        patch = json.loads(answer).get("patch") if answer is not None else None
    except (ValueError, AttributeError):  # no JSON, or JSON that is no object
        return None
    if not isinstance(patch, dict):
        return None
    if patch.get("summary") is not None:
        return str(patch["summary"])
    return f"FAILED: {patch['error']}" if patch.get("error") is not None else None


# ---- the score table (D-076) ----------------------------------------------------------

# progress's four service_names, the table's rows top to bottom: the metric services, the ticket
# service, then the findings' code-security, from the same lists the progress INSERT is tested
# against (tests/test_progress_sql.py), so no name is spelt here.
SCORE_SERVICES = (*metric_service_names(), *TICKET_SERVICES, FINDING_SERVICE)
# The name the page shows for each, as the rows name themselves: a service its service_name, the
# security row "Code security incidents". The page holds no service names (D-068).
SCORE_NAMES = {FINDING_SERVICE: SECURITY_NAME}
# progress's count columns, in its order, and the snapshot's names for them.
SCORE_COUNTS = {"anomalies": "anomalies", "correct": "correct", "wrong_action": "wrongAction",
                "false_alarms": "falseAlarms"}


def _score_json(progress: dict[str, dict[str, int]], times: dict[str, Times]) -> dict:
    """The score: a row per use case, its counts zeros until its first ``progress`` record, then
    its two medians (D-081, none for a use case with no row on the wall); then the Total, which
    the wall adds up because ``progress`` has none. The Total's medians pool every use case's
    times (D-083): each use case times something else, but the scoreboard's headline tiles want
    one number for the whole wall."""
    zeros = dict.fromkeys(SCORE_COUNTS.values(), 0)
    none: Times = ([], [])
    rows = [{"name": SCORE_NAMES.get(name, name), **progress.get(name, zeros),
             **_medians_json(*times.get(name, none))} for name in SCORE_SERVICES]
    pooled = [[t for name in SCORE_SERVICES for t in times.get(name, none)[k]] for k in (0, 1)]
    return {"rows": rows,
            "total": {**{key: sum(r[key] for r in rows) for key in zeros}, **_medians_json(*pooled)}}


def _block_json(b: _Block, now: float, rel) -> dict:
    closer = b.closer
    return {
        # Who the block is from one snapshot to the next, so the page keeps its node (D-062).
        "key": f"{b.trigger.name}@{_ms(b.first_window_end)}",
        "start": rel(b.start),
        "end": rel(b.end if closer else now),
        "open": closer is None,
        "metric": b.trigger.metric,
        "direction": b.trigger.direction,
        "trigger": b.trigger.name,
        "incidentId": b.incident.incident_id if b.incident else None,
        # An acting answer to a block no incident owns, which progress counts as one (D-102).
        "falseAlarm": b.incident is None and closer is not None and closer.action in FIX_ACTIONS,
        "action": closer.action if closer else None,
        "target": closer.target if closer else None,
        "reason": closer.reason if closer else None,
        "decisions": dict(Counter(d.action for d in b.decisions)),
        "decisionCount": len(b.decisions),
        "timeToDetect": b.start - b.incident.started_at if b.incident else None,
        "timeToAnswer": b.end - b.start if closer else None,
    }


def _status(blocks: list[_Block], deploys: list[DeployMark], now: float) -> tuple[str, str]:
    waiting = [t.words for t in TRIGGERS if any(b.trigger is t and not b.closer for b in blocks)]
    if waiting:
        return "anomaly", f"Anomaly detected: {' and '.join(waiting)}, waiting for the agent"
    return _fix_status([d for b in blocks for d in b.decisions], deploys, now) or ("healthy", "Healthy")


def _fix_status(decisions: list[DecisionMark], deploys: list[DeployMark], now: float) -> tuple[str, str] | None:
    """The status of the latest fix of the last 120 s, or None with none: an INVESTIGATE_UPSTREAM
    among ``decisions`` ("Traced to upstream", from its write time), or a ROLLBACK record among
    ``deploys`` ("Rolled back to v2.9.4", the version it went to, from its ``deployed_at``). A
    ROLLBACK decision is no fix by itself: the record is the rollback (D-102). An OBSERVE is no fix."""
    fixes = [(d.at, "Traced to upstream") for d in decisions
             if d.action == "INVESTIGATE_UPSTREAM" and now - d.at <= FIX_RECENT_SECONDS]
    fixes += [(r.at, f"Rolled back to v{r.version}" if r.version else "Rolled back") for r in deploys
              if r.kind == "ROLLBACK" and now - r.at <= FIX_RECENT_SECONDS]
    if not fixes:
        return None
    return "remediated", max(fixes, key=lambda f: f[0])[1]


# ---- helpers ------------------------------------------------------------------

def _axis(t: float, left: float) -> float:
    """Where absolute time ``t`` sits on a chart or a timeline whose left edge is ``left``: the
    seconds from that edge, clipped to ``[0, CHART_SECONDS]``."""
    return max(0.0, min(CHART_SECONDS, t - left))


def _seeded_services() -> dict[str, ServiceState]:
    """Every service, so the wall shows its rows before the first record arrives."""
    return {name: ServiceState(name=name) for name in SERVICES}


def _to_seconds(value) -> float | None:
    """Epoch seconds from a record's timestamp, which the Avro decoder hands over as a
    `datetime`: naive for Flink's TIMESTAMP(3) (registered as local-timestamp-millis, read
    as UTC wall-clock, D-048), aware for a TIMESTAMP_LTZ. Anything else is no time."""
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.timestamp()


def _decision(record: dict, window_end: float | None, at: float) -> DecisionMark:
    name = record.get("service_name")
    return DecisionMark(
        at=at,
        window_end=window_end or at,
        action=_answer(record.get("action"), METRIC_ACTIONS.get(name, ())),
        trigger=record.get("trigger") or FIXED_TRIGGERS.get(name, ""),
        target=record.get("target"),
        reason=record.get("reason"),
    )


def _answer(value, allowed: tuple[str, ...]) -> str:
    """An agent's answer as the wall keeps it: the value when it is one of the agent's allowed
    answers, INVALID for anything else, a blank included (D-093)."""
    return value if value in allowed else INVALID


def _incident_end(inc: IncidentEvent, now: float) -> float:
    return inc.ended_at if inc.ended_at is not None else now


def _earliest(a: float | None, b: float | None) -> float | None:
    return min(a, b) if a is not None and b is not None else (a if b is None else b)


def _ms(t: float) -> int:
    """A window time as a match key: whole milliseconds, so float noise never splits a
    window."""
    return round(t * 1000)


def _median(values) -> float | None:
    xs = [v for v in values if v is not None]
    return statistics.median(xs) if xs else None
