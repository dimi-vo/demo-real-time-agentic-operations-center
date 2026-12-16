"""start_record and end_record, an incident's two answer_key records (D-076), + the driver's
hand-off to the sink."""

from __future__ import annotations

import json
import math
import re
from pathlib import Path

from datagen.driver import run_realtime
from datagen.engine import BAD_DEPLOY, UPSTREAM_DROP, Config, Decision, Engine, Incident
from datagen.groundtruth import end_record, start_record
from datagen.simulation import Simulation

ROOT = Path(__file__).resolve().parents[2]

_TRIGGER = {BAD_DEPLOY: "LATENCY_HIGH", UPSTREAM_DROP: "TRAFFIC_LOW"}
_ACTION = {BAD_DEPLOY: "ROLLBACK", UPSTREAM_DROP: "INVESTIGATE_UPSTREAM"}


def _inc(itype=BAD_DEPLOY):
    return Incident(
        incident_id="INC0007",
        type=itype,
        service_name="payments",
        degradation_start=1010.0,
        degradation_end=1070.0,
        expected_trigger=_TRIGGER[itype],
        expected_action=_ACTION[itype],
        scheduled_end=1070.0,
    )


def test_start_record_has_null_end_and_the_incident_as_its_trace():
    inc = _inc()
    r = start_record(inc, now=1010.5)
    assert r["trace_id"] == "INC0007"
    assert r["service_name"] == "payments"
    assert r["anomaly_type"] == "BAD_DEPLOY"
    assert r["started_at"] == 1_010_000  # inc.degradation_start in ms
    assert r["deadline"] == 1_070_000  # inc.scheduled_end in ms
    assert r["ended_at"] is None
    assert r["expected_trigger"] == "LATENCY_HIGH"
    assert r["expected_action"] == "ROLLBACK"
    assert r["event_time"] == 1_010_500


def test_end_record_carries_both_timestamps():
    r = end_record(_inc(), now=1070.0)
    assert r["started_at"] == 1_010_000
    assert r["ended_at"] == 1_070_000
    assert r["event_time"] == 1_070_000


def test_the_deadline_is_the_engines_cap_and_an_early_answer_does_not_move_it():
    # D-076: deadline = started_at + max_duration, from the engine's Config, set at the start.
    for max_duration in (35.0, 50.0):
        eng = Engine(rng=None, start=0.0, config=Config(max_duration=max_duration))
        eng._start_incident(UPSTREAM_DROP, "payments", 10.0, {}, [])
        inc = eng.active["payments"]
        start = start_record(inc, now=10.0)
        assert start["deadline"] - start["started_at"] == math.ceil(max_duration) * 1000
        assert eng.resolve(Decision("payments", 20.0, "health_agent", "TRAFFIC_LOW", "INVESTIGATE_UPSTREAM"), 21.0)
        end = end_record(inc, now=21.0)
        assert (end["ended_at"], end["deadline"]) == (21_000, start["deadline"])


def test_ground_truth_carries_no_versions():
    # D-045: a ROLLBACK target is judged against service_health, so the answer key
    # holds only what happened and what the right action is.
    for itype in (BAD_DEPLOY, UPSTREAM_DROP):
        for rec in (start_record(_inc(itype), now=1010.0), end_record(_inc(itype), now=1070.0)):
            assert not any("version" in key for key in rec)


def test_the_records_have_the_avscs_and_the_ddls_fields_in_order():
    """The dict keys must be schemas/answer_key.avsc's fields and sql/source_answer_key.sql's
    columns, in order."""
    avsc = json.loads((ROOT / "schemas/answer_key.avsc").read_text())
    sql = (ROOT / "sql/source_answer_key.sql").read_text()
    columns = re.findall(r"^\s*`(\w+)` [A-Z]", sql[sql.index("CREATE TABLE") :], re.MULTILINE)
    assert [f["name"] for f in avsc["fields"]] == columns
    assert list(start_record(_inc(), now=1010.0)) == columns
    assert list(end_record(_inc(), now=1070.0)) == columns


class _RecordingSink:
    def __init__(self):
        self.events, self.incidents = [], []

    def emit_deployments(self, rs): pass
    def emit_metrics(self, rs): pass
    def emit_logs(self, rs): pass
    def emit_event(self, ev): self.events.append(ev)
    def emit_incident(self, r): self.incidents.append(r)
    def emit_tickets(self, ts): pass
    def emit_findings(self, fs): pass
    def flush(self): pass
    def close(self): pass


def test_driver_emits_two_records_per_incident(monkeypatch):
    """Every incident_start/incident_end event feeds through sink.emit_incident."""
    monkeypatch.setattr("datagen.driver.wait_until", lambda _: None)
    monkeypatch.setattr("datagen.driver.time.time", lambda: 10**12)  # trip the no-sleep path
    sim = Simulation(seed=3, start=0.0)
    sim.bootstrap()
    sink = _RecordingSink()

    # Drive the loop by hand with a KeyboardInterrupt stop-gap after enough ticks
    # to guarantee incidents: the first ones start at 150 s (D-060).
    k_counter = {"k": 0}
    real_tick = sim.tick

    def stopping_tick(now, decisions=()):
        k_counter["k"] += 1
        if k_counter["k"] > 600:  # 10 simulated minutes
            raise KeyboardInterrupt
        return real_tick(now, decisions)

    sim.tick = stopping_tick
    run_realtime(sim, sink, root=None)

    starts_sent = [r for r in sink.incidents if r["ended_at"] is None]
    ends_sent = [r for r in sink.incidents if r["ended_at"] is not None]
    starts_seen = [e for e in sink.events if e.kind == "incident_start"]
    ends_seen = [e for e in sink.events if e.kind == "incident_end"]
    assert len(starts_sent) == len(starts_seen)
    assert len(ends_sent) == len(ends_seen)
    # Every ended record pairs with a started one by its trace id, and repeats its deadline.
    deadlines = {r["trace_id"]: r["deadline"] for r in starts_sent}
    for r in ends_sent:
        assert deadlines[r["trace_id"]] == r["deadline"]
