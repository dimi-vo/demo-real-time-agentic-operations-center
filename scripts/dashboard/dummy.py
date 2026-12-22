"""`dashboard --dummy`: the dashboard fed in-process, with no Kafka, Schema Registry or credential card.

One thread stands in for the consumer threads of ``consumer.py`` and calls the same
``DashboardState`` appliers with the dicts they would get: each record as the Avro decoder hands
it over, a Flink TIMESTAMP(3) as a naive UTC ``datetime`` and a TIMESTAMP_LTZ as an aware one
(D-048), ``service_name`` added where the consumer adds it (``TOPIC_SERVICES``), and the Kafka
timestamp passed as ``kafka_ts`` where the consumer passes it.

The inputs come from data-gen's own ``Simulation``: ``service_deployments``, ``service_metrics``,
``support_tickets``, ``cve_scans`` and ``answer_key``. The rest is a fake of the reference
pipeline, following each lab INSERT's rules:
- ``service_health`` (payments) and ``service_error_rate`` (web-gateway), one row per 10 s window,
  written about a second after the window closes. Error rate is lab 2.2's rule (HIGH at 25 %);
  health uses a forecast band in place of ML_DETECT_ANOMALIES, warming up for 12 windows;
- the agents. The release and health agents answer every anomalous window; the classifiers
  answer every ticket, and the responder every HIGH verdict. The security agent answers every
  first report of a critical CVE (lab 6.1's dedup). Each answers in a few seconds, mostly right.
  A metric agent's answer goes back to the simulation, as live data-gen reads it, so a correct
  ROLLBACK ends its incident;
- ``progress``, scored as sql/insert_progress.sql scores it.
The hackathon view gets no intermediate topics (``INTERMEDIATE_TOPICS``), as with Kafka (D-090).

On start it runs the simulation fast over the history the consumers read on connect (about 11
minutes), then in real time.
"""

from __future__ import annotations

import heapq
import itertools
import json
import logging
import random
import statistics
import threading
import time
from collections import deque
from collections.abc import Callable
from datetime import datetime, timezone

from datagen.engine import DEPLOY_CLOCK_SERVICE, ERROR_RATE_THRESHOLD, WINDOW_SECONDS, Decision, next_window_boundary
from datagen.finding_templates import DISMISS, PATCH
from datagen.groundtruth import end_record, start_record
from datagen.services import metric_service_names
from datagen.simulation import Simulation
from datagen.ticket_templates import ACTIONS as RESPONDER_ACTIONS
from datagen.ticket_templates import HIGH, LOW
from scripts.common.topics import INTERMEDIATE_TOPICS
from scripts.dashboard.state import HISTORY_SECONDS, RETAIN_MARGIN_SECONDS, DashboardState

logger = logging.getLogger("dashboard.dummy")

BACKFILL_SECONDS = HISTORY_SECONDS + RETAIN_MARGIN_SECONDS  # what the metrics consumer reads on connect
HEALTH_SERVICE = "payments"  # lab 2.5's service_health holds payments only
WARMUP_WINDOWS = 12  # ML_DETECT_ANOMALIES' minTrainingSize
TRAINING_WINDOWS = 360  # and its maxTrainingSize
CRITICAL_CVSS = 9.0  # lab 6.1's filter

# How right the fake agents are, and how long they take (seconds).
AGENT_RIGHT = 0.85
CLASSIFIER_RIGHT = 0.9
PATCH_SUCCEEDS = 0.9
INVALID_ANSWER = 0.02  # an answer that doesn't parse: null action, as the INSERT writes it (D-097)
FLINK_DELAY = (0.8, 1.6)  # a window's row after its close; a routed row after its input
AGENT_DELAY = (3.0, 9.0)
CLASSIFIER_DELAY = (2.0, 6.0)

METRIC_ACTIONS = {"web-gateway": ("ROLLBACK", "OBSERVE"), "payments": ("ROLLBACK", "INVESTIGATE_UPSTREAM", "OBSERVE")}
AGENTS = {"web-gateway": "release_agent", "payments": "health_agent"}
TOPICS = {"web-gateway": "web_gateway_decisions", "payments": "payments_decisions"}

REASONS = {
    "ROLLBACK": "The {trigger} started right after the deploy of {version}; rolling back to {target} undoes it.",
    "INVESTIGATE_UPSTREAM": "Traffic fell without a recent deploy, so the cause is upstream of {service}.",
    "OBSERVE": "The signal does not point at the release; nothing to undo, keep watching {service}.",
    "SCALE_OUT": "Customers report slowness under load at checkout; more replicas take the pressure off.",
    PATCH: "{package} ships in the deployed {repository} service and the vulnerable code is reachable.",
    DISMISS: "The vulnerable code in {package} never runs in production for {repository}.",
}
TICKET_REASONS = {
    "ROLLBACK": "The errors began with the last checkout release; rolling it back is the fastest fix.",
    "SCALE_OUT": "Checkout slows down under peak load; scaling out restores response times.",
    "INVESTIGATE_UPSTREAM": "The failures come from a payment provider, not checkout itself.",
}
VERDICT_REASONS = {
    HIGH: "Customers cannot complete checkout, which costs revenue right now.",
    LOW: "A cosmetic or single-user issue that does not block purchases.",
}
UNPARSED = "I'm sorry, I could not reach a decision for this input."

INPUT_TIMES = ("event_time", "deployed_at", "started_at", "deadline", "ended_at")


def naive(epoch_seconds: float | None) -> datetime | None:
    """A Flink TIMESTAMP(3) as the decoder gives it: a naive datetime, UTC wall-clock (D-048)."""
    if epoch_seconds is None:
        return None
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).replace(tzinfo=None)


def aware(epoch_seconds: float) -> datetime:
    """A TIMESTAMP_LTZ as the decoder gives it: an aware datetime."""
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)


def decoded(record: dict) -> dict:
    """A data-gen record, its times in epoch milliseconds, as the consumer decodes it from Kafka."""
    return {k: naive(v / 1000) if k in INPUT_TIMES and v is not None else v for k, v in record.items()}


def _iso(epoch_seconds: float) -> str:
    return aware(epoch_seconds).strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(epoch_seconds * 1000) % 1000:03d}Z"


class Score:
    """The progress INSERT's counts (sql/insert_progress.sql), recomputed in Python from what the
    fake pipeline wrote: answer_key's anomalies against the four decision tables."""

    def __init__(self) -> None:
        # (service, trace_id) -> expected action, started_at, deadline
        self.anomalies: dict[tuple[str, str], tuple[str, float, float | None]] = {}
        self.metric: list[tuple[str, float, str | None]] = []  # (service, window_end, action)
        self.tickets: dict[str, str | None] = {}  # ticket_id -> action
        self.findings: dict[str, tuple[str | None, str | None]] = {}  # finding_id -> action, commit_sha

    def row(self, service: str) -> dict:
        mine = {tid: a for (svc, tid), a in self.anomalies.items() if svc == service}
        correct = wrong = false_alarms = 0
        if service in METRIC_ACTIONS:
            decisions = sorted((we, a) for svc, we, a in self.metric if svc == service)

            def overlaps(we: float, start: float, deadline: float | None) -> bool:
                return we > start and (deadline is None or we - WINDOW_SECONDS < deadline)

            for expected, start, deadline in mine.values():
                hit = next(((we, a) for we, a in decisions if overlaps(we, start, deadline)), None)
                if hit is not None:
                    correct += hit[1] == expected
                    wrong += hit[1] != expected
            false_alarms = sum(
                1 for we, a in decisions
                if a in ("ROLLBACK", "INVESTIGATE_UPSTREAM")
                and not any(overlaps(we, s, d) for _, s, d in mine.values())
            )
        elif service == "checkout":
            for tid, (expected, _, _) in mine.items():
                if tid in self.tickets:
                    correct += self.tickets[tid] == expected
                    wrong += self.tickets[tid] != expected
            false_alarms = sum(1 for tid, a in self.tickets.items() if a in RESPONDER_ACTIONS and tid not in mine)
        else:
            for fid, (expected, _, _) in mine.items():
                if fid in self.findings:
                    action, sha = self.findings[fid]
                    ok = action == expected and (action != PATCH or sha is not None)
                    correct += ok
                    wrong += not ok
            false_alarms = sum(1 for fid, (a, _) in self.findings.items() if a == PATCH and fid not in mine)
        return {"service_name": service, "anomalies": len(mine), "correct": correct,
                "wrong_action": wrong, "false_alarms": false_alarms}


class DummyFeed:
    """The simulation, the fake pipeline and the score, writing into a DashboardState."""

    def __init__(self, state: DashboardState, seed: int | None = None, now: float | None = None) -> None:
        now = time.time() if now is None else now
        self.state = state
        self.sim = Simulation(seed, start=next_window_boundary(now - BACKFILL_SECONDS))
        self.rng = random.Random(None if seed is None else seed + 100)
        self.score = Score()
        self._k = 0
        self._jobs: list[tuple[float, int, Callable[[float], None]]] = []
        self._seq = itertools.count()
        self._decisions: list[Decision] = []  # for the simulation's next tick
        self._window: dict[str, list[dict]] = {svc: [] for svc in metric_service_names()}
        self._logs: list[str] = []  # web-gateway's log lines of the open window
        self._training: deque[tuple[float, float]] = deque(maxlen=TRAINING_WINDOWS)
        self._cve_keys: set[tuple[str, str, str]] = set()

    # ---- driving ---------------------------------------------------------------------

    def run(self, stop: threading.Event) -> None:
        """Backfill up to now, then one tick a second until `stop`."""
        for r in self.sim.bootstrap():
            self.state.apply_deployment(decoded(r))
        while self.sim.start + self._k <= time.time() and not stop.is_set():
            self.step()
        logger.info("dummy feed: backfilled %d s of history, now live", self._k)
        while not stop.is_set():
            if stop.wait(max(0.0, self.sim.start + self._k - time.time())):
                break
            self.step()

    def step(self) -> None:
        now = self.sim.start + self._k
        self._run_jobs(now)
        if self._k and self._k % WINDOW_SECONDS == 0:
            self._close_windows(now)
        metrics, deps, events, tickets, findings, logs = self.sim.tick(now, self._decisions)
        self._decisions = []
        for r in deps:
            self.state.apply_deployment(decoded(r))
        for r in metrics:
            self.state.apply_metric(decoded(r))
            self._window[r["service_name"]].append(r)
        self._logs += [r["message"] for r in logs]
        for ev in events:
            if ev.incident is not None and ev.kind == "incident_start":
                self._answer_key(start_record(ev.incident, ev.now))
            elif ev.incident is not None and ev.kind == "incident_end":
                self._answer_key(end_record(ev.incident, ev.now))
        for t in tickets:
            self.state.apply_ticket(decoded(t.ticket), kafka_ts=now)
            if t.answer_key is not None:
                self._answer_key(t.answer_key)
            self._later(now + self._between(CLASSIFIER_DELAY), lambda at, t=t: self._classify(t, at))
        for f in findings:
            self.state.apply_finding(decoded(f.scan))
            if f.answer_key is not None:
                self._answer_key(f.answer_key)
            self._route_finding(f, now)
        self._k += 1

    def _later(self, at: float, job: Callable[[float], None]) -> None:
        heapq.heappush(self._jobs, (at, next(self._seq), job))

    def _run_jobs(self, now: float) -> None:
        while self._jobs and self._jobs[0][0] <= now:
            at, _, job = heapq.heappop(self._jobs)
            job(at)

    def _between(self, span: tuple[float, float]) -> float:
        return self.rng.uniform(*span)

    def _shows(self, topic: str) -> bool:
        return self.state.demo or topic not in INTERMEDIATE_TOPICS

    def _publish_score(self, service: str) -> None:
        self.state.apply_progress(self.score.row(service))

    def _answer_key(self, record: dict) -> None:
        self.state.apply_answer_key(decoded(record))
        if record["ended_at"] is None:  # an anomaly counts once, by its first record
            svc = record["service_name"]
            deadline = record["deadline"] / 1000 if record["deadline"] is not None else None
            self.score.anomalies[(svc, record["trace_id"])] = (
                record["expected_action"], record["started_at"] / 1000, deadline)
            self._publish_score(svc)

    # ---- sections 2 and 4: the metric services ---------------------------------------

    def _close_windows(self, window_end: float) -> None:
        window_start = window_end - WINDOW_SECONDS
        for svc, rows in self._window.items():
            if not rows:
                continue
            dep = self.sim.deployments[svc]
            inc = self.sim.engine.active.get(svc)
            if inc is not None and not (inc.degradation_start < window_end and inc.degradation_end > window_start):
                inc = None
            base = {
                "window_start": naive(window_start),
                "window_end": naive(window_end),
                "traffic_count": sum(r["traffic_count"] for r in rows),
            }
            deploy = {
                "version": dep.version,
                "previous_version": dep.previous_version,
                "last_change": dep.last_change,
                "seconds_since_deploy": int(window_end - dep.deployed_at),
            }
            at = window_end + self._between(FLINK_DELAY)
            if svc == HEALTH_SERVICE:
                record, trigger = self._health(svc, base, deploy, rows, dep, at)
                topic = "service_health"
            else:
                record, trigger = self._error_rate(base, deploy, rows, at)
                topic = "service_error_rate"
            self._later(at, lambda _, r=record, t=topic: self._emit_window(t, r))
            if trigger is not None:
                agent_input = self._agent_input(svc, trigger, record, dep)
                self._later(at + self._between(AGENT_DELAY),
                            lambda when, s=svc, t=trigger, i=inc, a=agent_input, w=window_end, v=dep.version,
                            p=dep.previous_version: self._metric_decision(when, s, w, t, i, a, v, p))
            rows.clear()
        self._logs = []

    def _emit_window(self, topic: str, record: dict) -> None:
        if not self._shows(topic):
            return
        if topic == "service_health":
            self.state.apply_health(record)
        else:
            self.state.apply_error_rate({**record, "service_name": DEPLOY_CLOCK_SERVICE})

    def _health(self, svc, base, deploy, rows, dep, at) -> tuple[dict, str | None]:
        traffic = float(base["traffic_count"])
        latency = statistics.fmean(r["latency_ms"] for r in rows)
        band = {"expected_latency_ms": None, "latency_upper_bound": None, "expected_traffic_count": None,
                "traffic_lower_bound": None, "traffic_upper_bound": None}
        if len(self._training) < WARMUP_WINDOWS:
            latency_status = traffic_status = "WARMING_UP"
        else:
            traffics, latencies = zip(*self._training, strict=True)
            t_mean, l_mean = statistics.fmean(traffics), statistics.fmean(latencies)
            t_gap = max(4 * statistics.pstdev(traffics), 0.2 * t_mean)
            l_gap = max(4 * statistics.pstdev(latencies), 0.15 * l_mean)
            band = {"expected_latency_ms": l_mean, "latency_upper_bound": l_mean + l_gap,
                    "expected_traffic_count": t_mean, "traffic_lower_bound": t_mean - t_gap,
                    "traffic_upper_bound": t_mean + t_gap}
            latency_status = "HIGH" if latency > band["latency_upper_bound"] else "NORMAL"
            traffic_status = ("HIGH" if traffic > band["traffic_upper_bound"]
                              else "LOW" if traffic < band["traffic_lower_bound"] else "NORMAL")
        if latency_status != "HIGH" and traffic_status in ("NORMAL", "WARMING_UP"):
            self._training.append((traffic, latency))  # anomalous windows stay out of the band
        record = {"service_name": svc, **base, "avg_latency_ms": latency, **deploy,
                  "ready_replicas": dep.ready_replicas, "tier": dep.tier, "latency_status": latency_status,
                  "expected_latency_ms": band["expected_latency_ms"],
                  "latency_upper_bound": band["latency_upper_bound"], "traffic_status": traffic_status,
                  "expected_traffic_count": band["expected_traffic_count"],
                  "traffic_lower_bound": band["traffic_lower_bound"],
                  "traffic_upper_bound": band["traffic_upper_bound"], "detected_at": aware(at)}
        # The trigger as lab 4.3's INSERT names it.
        if traffic_status == "LOW":
            return record, "TRAFFIC_LOW"
        if traffic_status == "HIGH":
            return record, "TRAFFIC_HIGH"
        return record, "LATENCY_HIGH" if latency_status == "HIGH" else None

    def _error_rate(self, base, deploy, rows, at) -> tuple[dict, str | None]:
        errors = sum(r["error_count"] for r in rows)
        rate = errors / base["traffic_count"] if base["traffic_count"] else None
        status = "HIGH" if rate is not None and rate >= ERROR_RATE_THRESHOLD else "NORMAL"
        record = {**base, "error_count": errors, "error_rate": rate, "error_status": status, **deploy,
                  "detected_at": aware(at)}
        return record, "ERROR_RATE_HIGH" if status == "HIGH" else None

    def _agent_input(self, svc: str, trigger: str, record: dict, dep) -> str:
        if svc == DEPLOY_CLOCK_SERVICE:
            fields = {"service_name": svc, "trigger": trigger,
                      "error_rate_pct": round(record["error_rate"] * 100, 1), "threshold_pct": 25,
                      "error_count": record["error_count"], "traffic_count": record["traffic_count"],
                      "last_change": record["last_change"], "previous_version": record["previous_version"],
                      "log_lines": " | ".join(self._logs)}
        else:
            def r(key, digits):
                return None if record[key] is None else round(record[key], digits)
            fields = {"service_name": svc, "tier": dep.tier, "trigger": trigger,
                      "avg_latency_ms": r("avg_latency_ms", 1), "expected_latency_ms": r("expected_latency_ms", 1),
                      "latency_upper_bound": r("latency_upper_bound", 1), "traffic_count": record["traffic_count"],
                      "expected_traffic_count": r("expected_traffic_count", 0),
                      "traffic_lower_bound": r("traffic_lower_bound", 0),
                      "traffic_upper_bound": r("traffic_upper_bound", 0), "last_change": record["last_change"],
                      "seconds_since_deploy": record["seconds_since_deploy"],
                      "previous_version": record["previous_version"]}
        return json.dumps(fields, separators=(",", ":"))

    def _metric_decision(self, at, svc, window_end, trigger, inc, agent_input, version, previous) -> None:
        actions = METRIC_ACTIONS[svc]
        if inc is not None and inc.expected_trigger == trigger:
            right = inc.expected_action
        else:
            right = "OBSERVE"  # the detector's own false alarm, a network fault or a blip (D-032, D-102)
        if self.rng.random() < INVALID_ANSWER:
            action = target = reason = None
            raw = UNPARSED
        else:
            action = right if self.rng.random() < AGENT_RIGHT else self.rng.choice([a for a in actions if a != right])
            target = previous if action == "ROLLBACK" else None
            reason = REASONS[action].format(trigger=trigger, version=version, target=target, service=svc)
            raw = json.dumps({"action": action, "target": target or "N/A", "reason": reason})
        record = {"window_end": naive(window_end), "action": action, "target": target, "reason": reason,
                  "agent_input": agent_input, "raw_response": raw}
        if svc != DEPLOY_CLOCK_SERVICE:  # web_gateway_decisions has no trigger column (D-098)
            record = {"window_end": record.pop("window_end"), "trigger": trigger, **record}
        self.state.apply_decision({**record, "service_name": svc}, kafka_ts=at)
        self._decisions.append(Decision(svc, window_end, AGENTS[svc], trigger, action))
        self.score.metric.append((svc, window_end, action))
        self._publish_score(svc)

    # ---- section 5: checkout's tickets -----------------------------------------------

    def _classify(self, t, at: float) -> None:
        if self.rng.random() < INVALID_ANSWER:
            severity = reason = None
            raw = UNPARSED
        else:
            severity = t.true_severity
            if self.rng.random() >= CLASSIFIER_RIGHT:
                severity = LOW if severity == HIGH else HIGH
            reason = VERDICT_REASONS[severity]
            raw = json.dumps({"severity": severity, "reason": reason})
        ticket = decoded(t.ticket)
        if self._shows("ticket_verdicts"):
            self.state.apply_verdict({**ticket, "severity": severity, "reason": reason, "raw_response": raw},
                                     kafka_ts=at)
        if severity == HIGH:  # lab 5.3 answers ticket_triage's HIGH rows only
            self._later(at + self._between(AGENT_DELAY), lambda when: self._respond(t, ticket, reason, when))

    def _respond(self, t, ticket: dict, classifier_said: str, at: float) -> None:
        agent_input = json.dumps({k: ticket[k] for k in ("ticket_id", "source", "priority", "subject", "description")}
                                 | {"classifier_said": classifier_said}, separators=(",", ":"))
        if self.rng.random() < INVALID_ANSWER:
            action = reason = None
            raw = UNPARSED
        else:
            right = t.expected_action
            if right is not None and self.rng.random() < AGENT_RIGHT:
                action = right
            else:
                action = self.rng.choice([a for a in RESPONDER_ACTIONS if a != right])
            reason = TICKET_REASONS[action]
            raw = json.dumps({"action": action, "reason": reason})
        self.state.apply_ticket_decision(
            {"event_time": ticket["event_time"], "ticket_id": ticket["ticket_id"], "source": ticket["source"],
             "subject": ticket["subject"], "action": action, "reason": reason, "agent_input": agent_input,
             "raw_response": raw},
            kafka_ts=at,
        )
        self.score.tickets.setdefault(ticket["ticket_id"], action)
        self._publish_score("checkout")

    # ---- section 6: the code security incidents --------------------------------------

    def _route_finding(self, f, now: float) -> None:
        """Lab 6.1: the first report per repository, CVE and package, if critical."""
        scan = f.scan
        key = (scan["repository"], scan["cve_id"], scan["package"])
        if key in self._cve_keys:
            return
        self._cve_keys.add(key)
        if scan["cvss_score"] < CRITICAL_CVSS:
            return
        at = now + self._between(FLINK_DELAY)
        record = decoded({k: scan[k] for k in ("event_time", "finding_id", "repository", "cve_id", "package",
                                               "installed_version", "fixed_version", "cvss_score", "finding")})

        def critical(_: float) -> None:
            if self._shows("critical_cves"):
                self.state.apply_critical_cve(record, kafka_ts=at)

        self._later(at, critical)
        right = f.expected_action or DISMISS
        action = right if self.rng.random() < AGENT_RIGHT else (DISMISS if right == PATCH else PATCH)
        decide_at = at + self._between(AGENT_DELAY)
        if action == PATCH:  # the patch agent's call sits inside the security agent's run
            started = decide_at
            finished = started + self.rng.uniform(5.0, 12.0)
            decide_at = finished + self.rng.uniform(0.5, 2.0)
            self._later(decide_at, lambda when: self._security_decision(record, action, when, started, finished))
        else:
            self._later(decide_at, lambda when: self._security_decision(record, action, when, None, None))

    def _security_decision(self, finding: dict, action: str, at: float, started, finished) -> None:
        agent_input = json.dumps(
            {k: finding[k] for k in ("finding_id", "repository", "cve_id", "cvss_score", "package",
                                     "installed_version", "fixed_version")} | {"scanner_said": finding["finding"]},
            separators=(",", ":"))
        reason = REASONS[action].format(package=finding["package"], repository=finding["repository"])
        sha = None
        if action == PATCH and self.rng.random() < PATCH_SUCCEEDS:
            sha = f"{self.rng.getrandbits(28):07x}"
            patch = {"summary": f"Patched {finding['cve_id']} in {finding['repository']}: bumped {finding['package']} "
                                f"{finding['installed_version']} → {finding['fixed_version']}",
                     "commit": sha, "started_at": _iso(started), "finished_at": _iso(finished), "error": None}
        elif action == PATCH:
            started = finished = None
            patch = {"summary": None, "commit": None, "started_at": None, "finished_at": None,
                     "error": "the patch agent timed out"}
        else:
            patch = None
        raw = json.dumps({"action": action, "reason": reason, "patch": patch}, ensure_ascii=False)
        self.state.apply_patch_decision(
            {"event_time": finding["event_time"], "finding_id": finding["finding_id"],
             "repository": finding["repository"], "cve_id": finding["cve_id"], "cvss_score": finding["cvss_score"],
             "action": action, "reason": reason, "commit_sha": sha, "patch_started_at": naive(started),
             "patch_finished_at": naive(finished), "agent_input": agent_input, "raw_response": raw},
            kafka_ts=at,
        )
        self.score.findings.setdefault(finding["finding_id"], (action, sha))
        self._publish_score("code-security")


def start_dummy_thread(state: DashboardState, stop: threading.Event, seed: int | None = None) -> list[threading.Thread]:
    """The `Feed` starter for `--dummy`: one daemon thread in place of the consumer threads."""
    feed = DummyFeed(state, seed=seed)
    t = threading.Thread(target=feed.run, args=(stop,), name="dashboard-dummy", daemon=True)
    t.start()
    return [t]
