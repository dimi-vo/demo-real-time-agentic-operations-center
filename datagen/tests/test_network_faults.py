"""web-gateway's network faults (D-102): a bad release in the metrics, right after a good one, but
no incident, no answer-key record and nothing for a ROLLBACK to undo."""

import io
import json
import random
import statistics

import pytest

from datagen.deployments import DeploymentState
from datagen.driver import tick_once
from datagen.engine import (
    BAD_DEPLOY_ERRORS_ERROR_RATE,
    WINDOW_SECONDS,
    Config,
    Decision,
    Engine,
    Event,
    NetworkFault,
)
from datagen.services import METRIC_SERVICES
from datagen.simulation import Simulation
from datagen.sinks import DryRunSink, event_json, format_event

GATEWAY = "web-gateway"


def _deployments():
    return {s.name: DeploymentState.initial(s, 0.0) for s in METRIC_SERVICES}


def _faults(seed, hours, **config):
    """Every network fault of a Simulation run, and the events of the ticks they started on."""
    sim = Simulation(seed, start=0.0, config=Config(**config))
    out = []
    for k in range(int(hours * 3600)):
        events = sim.tick(float(k)).events
        out += [(e.fault, events) for e in events if e.kind == "network_fault"]
    return out


@pytest.mark.parametrize("seed", range(3))
def test_a_fault_starts_on_a_good_deploys_tick_and_lasts_35_s(seed):
    faults = _faults(seed, 1)
    assert len(faults) > 5
    for fault, events in faults:
        kinds = [(e.kind, e.service_name) for e in events if e.service_name == GATEWAY]
        assert ("deploy", GATEWAY) in kinds  # a good deploy, on the same tick
        assert ("bad_deploy", GATEWAY) not in kinds and ("incident_start", GATEWAY) not in kinds
        [deploy] = [e for e in events if e.kind == "deploy" and e.service_name == GATEWAY]
        assert fault.start == deploy.now  # so seconds_since_deploy reads as a bad release's would
        assert fault.end - fault.start == 35 == Config().max_duration
        assert fault.start % WINDOW_SECONDS == 0


def test_a_fault_fails_40_percent_and_leaves_traffic_and_latency_alone():
    # Without blips (D-082), so "outside" is the baseline: no fault, no incident.
    sim = Simulation(4, start=0.0, config=Config(blip_share=0.0))
    during, outside = [], []
    for k in range(3600):
        metrics = sim.tick(float(k)).metrics
        [rec] = [m for m in metrics if m["service_name"] == GATEWAY]
        f = sim.engine.fault
        if f is not None and f.start <= k < f.end:
            during.append(rec)
        elif sim.engine.degrading(GATEWAY, float(k)) is None:
            outside.append(rec)

    def error_rate(recs):
        return sum(r["error_count"] for r in recs) / sum(r["traffic_count"] for r in recs)

    assert len(during) > 300
    assert error_rate(during) == pytest.approx(BAD_DEPLOY_ERRORS_ERROR_RATE, abs=0.015)
    assert error_rate(outside) < 0.01
    for field in ("traffic_count", "latency_ms"):
        a = statistics.mean(r[field] for r in during)
        b = statistics.mean(r[field] for r in outside)
        assert a == pytest.approx(b, rel=0.03), field


def test_a_fault_writes_no_answer_key_record_but_an_event_and_a_console_line():
    # The opening's third deploy is good + network fault (D-102), so 4 minutes hold one.
    sim = Simulation(1, start=1_800_000_000.0)
    out, log = io.StringIO(), io.StringIO()
    sink = DryRunSink(out=out, log=log)
    for k in range(240):
        tick_once(sim, sink, sim.start + k)
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    [fault] = [x for x in lines if x.get("_event") == "network_fault"]
    assert fault == {
        "_event": "network_fault",
        "service_name": GATEWAY,
        "event_time": fault["event_time"],
        "fault_error_rate": 0.4,
        "fault_seconds": 35,
    }
    keys = [x for x in lines if x.get("_stream") == "answer_key"]
    assert keys and all(k["anomaly_type"] != "NETWORK_FAULT" for k in keys)
    assert all(k["started_at"] != fault["event_time"] for k in keys)
    incidents = [x for x in lines if x.get("_event") in ("incident_start", "incident_end")]
    assert len([k for k in keys if k["service_name"] in (GATEWAY, "payments")]) == len(incidents)
    assert sum(" NETWORK FAULT " in line for line in log.getvalue().splitlines()) == 1


def test_the_console_line_and_the_dry_run_json():
    ev = Event("network_fault", 220.0, GATEWAY, fault=NetworkFault(220.0, 255.0))
    assert format_event(ev, clock="03:40") == (
        "[03:40] NETWORK FAULT   web-gateway  40 % of requests lost for 35 s, logs all INFO: "
        "not the release, no answer key"
    )
    assert event_json(ev) == {
        "_event": "network_fault",
        "service_name": GATEWAY,
        "event_time": 220_000,
        "fault_error_rate": 0.4,
        "fault_seconds": 35,
    }


def test_a_rollback_during_a_fault_does_nothing_and_the_fault_runs_its_35_s():
    eng = Engine(rng=random.Random(1), start=0.0, deploy_rng=random.Random(3))
    deployments = _deployments()
    k = 0
    while eng.fault is None:
        eng.tick(float(k), deployments)
        k += 1
    fault, version = eng.fault, deployments[GATEWAY].version
    rollback = Decision(GATEWAY, fault.start + 10, "release_agent", "ERROR_RATE_HIGH", "ROLLBACK")
    assert eng.resolve(rollback, fault.start + 11) is False
    for now in range(k, int(fault.end)):
        # no end, no rollback, nothing printed (payments' incidents go on as ever)
        assert [e for e in eng.tick(float(now), deployments) if e.service_name == GATEWAY] == []
        assert eng.effect_for(GATEWAY, float(now)).error_rate == BAD_DEPLOY_ERRORS_ERROR_RATE
    assert deployments[GATEWAY].version == version
    assert eng.effect_for(GATEWAY, fault.end).error_rate < BAD_DEPLOY_ERRORS_ERROR_RATE
    assert eng.effect_for("payments", fault.start).error_rate != BAD_DEPLOY_ERRORS_ERROR_RATE


@pytest.mark.parametrize("seed", range(3))
def test_a_fault_never_shares_a_window_with_a_blip(seed):
    # Blips keep their slots, from the first boundary 40 s after a deploy (D-082), and a fault
    # ends 35 s after its deploy.
    sim = Simulation(seed, start=0.0, config=Config(blip_share=1.0))
    fault_windows, blip_windows = set(), set()
    for k in range(2 * 3600):
        for ev in sim.tick(float(k)).events:
            if ev.kind == "network_fault":
                fault_windows |= {int(t) // WINDOW_SECONDS for t in range(int(ev.fault.start), int(ev.fault.end))}
            if ev.kind == "blip":
                blip_windows |= {int(t) // WINDOW_SECONDS for t in range(int(ev.blip.start), int(ev.blip.end))}
    assert fault_windows and blip_windows
    assert not fault_windows & blip_windows


def test_no_incidents_means_no_faults():
    assert _faults(0, 0.5, no_incidents=True) == []
