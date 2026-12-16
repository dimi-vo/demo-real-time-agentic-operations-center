"""web-gateway's error blips (D-082): errors that rise without a bad deploy, shaped so that lab
2.2's rule (a 10-second window at or over 25 % failed) never flags them."""

import random
import re
from pathlib import Path

import pytest

from datagen.distributions import ERROR_RATE
from datagen.engine import (
    BLIP_KINDS,
    BLIP_MAX_WINDOW_RATE,
    BLIP_SPIKE_MIN_RATE,
    BLIP_SPLIT_WHOLE_RATE,
    BURST,
    ELEVATED,
    ERROR_RATE_THRESHOLD,
    SPLIT,
    WINDOW_SECONDS,
    Config,
    ErrorBlip,
    plan_blip,
)
from datagen.simulation import Simulation
from datagen.sinks import event_json, format_event

GATEWAY = "web-gateway"
ROOT = Path(__file__).resolve().parents[2]
# The most a blip's window can fail on average: the blip's share plus the normal 0.5 % of the
# seconds it leaves alone.
CAP = BLIP_MAX_WINDOW_RATE + ERROR_RATE


def _plans(n=3000):
    """Blips planned in slots of every size the deploy clock gives (20-50 s, from +40 s to the
    next deploy 60-90 s after the last one)."""
    rng = random.Random(0)
    out = []
    for i in range(n):
        start = 1000.0 + 100 * i
        end = start + rng.choice((20, 30, 40, 50))
        out.append((start, end, plan_blip(rng, start, end, share=1.0)))
    return out


def _windows(b):
    """The 10-second windows a blip touches, as (window start, its blip seconds)."""
    w = b.start // WINDOW_SECONDS * WINDOW_SECONDS
    out = []
    while w < b.end:
        out.append((w, min(b.end, w + WINDOW_SECONDS) - max(b.start, w)))
        w += WINDOW_SECONDS
    return out


def test_the_threshold_is_lab_2_2s_rule():
    sql = (ROOT / "sql/web-gateway/02_insert_service_error_rate.sql").read_text()
    (share,) = re.findall(r"error_count >= ([\d.]+) \* traffic_count", sql)
    assert ERROR_RATE_THRESHOLD == float(share)


def test_every_blip_stays_in_its_slot_and_under_the_cap_in_every_window():
    plans = _plans()
    assert {b.kind for _, _, b in plans} == set(BLIP_KINDS)
    for start, end, b in plans:
        assert start <= b.start < b.end <= end and b.start == int(b.start) and b.end == int(b.end)
        assert max(b.window_rates()) <= CAP + 1e-9
        assert len(b.window_rates()) == len(_windows(b))


def test_an_elevated_blip_is_a_band_under_the_line():
    for _, _, b in (p for p in _plans() if p[2].kind == ELEVATED):
        assert 15 <= b.end - b.start <= 40
        assert 0.06 <= b.error_rate <= BLIP_MAX_WINDOW_RATE


def test_a_burst_crosses_the_line_each_second_inside_one_window():
    for _, _, b in (p for p in _plans() if p[2].kind == BURST):
        assert b.end - b.start in (1, 2, 3)
        assert len(_windows(b)) == 1
        assert b.error_rate >= BLIP_SPIKE_MIN_RATE > ERROR_RATE_THRESHOLD


def test_a_split_would_be_flagged_in_one_window_but_is_halved_by_a_boundary():
    for _, _, b in (p for p in _plans() if p[2].kind == SPLIT):
        seconds = b.end - b.start
        assert seconds in (4, 6)
        (_, left), (_, right) = _windows(b)
        assert left == right == seconds / 2
        assert b.error_rate > ERROR_RATE_THRESHOLD
        # unsplit, its errors would fill one window past the threshold
        whole = seconds * b.error_rate / WINDOW_SECONDS
        assert BLIP_SPLIT_WHOLE_RATE[0] - 1e-9 <= whole <= BLIP_SPLIT_WHOLE_RATE[1] + 1e-9
        assert whole > ERROR_RATE_THRESHOLD


def test_no_blip_without_room_for_one_or_at_share_zero():
    rng = random.Random(0)
    assert plan_blip(rng, 0.0, 10.0, share=1.0) is None
    assert all(plan_blip(rng, 0.0, 50.0, share=0.0) is None for _ in range(100))


def _run(seed, hours, **config):
    """The real Simulation (nothing resolves, so every bad deploy runs its 35 s): web-gateway's
    records, the bad deploys' start times, the deploys' times, the blips and the network faults'
    start times (D-102)."""
    sim = Simulation(seed, start=0.0, config=Config(**config))
    metrics, bad, deploys, blips, faults = [], [], [], [], []
    for k in range(int(hours * 3600)):
        tick = sim.tick(float(k))
        metrics += [r for r in tick.metrics if r["service_name"] == GATEWAY]
        for ev in tick.events:
            if ev.service_name == GATEWAY and ev.kind in ("deploy", "bad_deploy"):
                deploys.append(ev.now)
            if ev.service_name == GATEWAY and ev.kind == "bad_deploy":
                bad.append(ev.now)
            if ev.kind == "blip":
                blips.append(ev.blip)
            if ev.kind == "network_fault":
                faults.append(ev.now)
    return metrics, bad, deploys, blips, faults


@pytest.mark.parametrize("seed", range(3))
def test_lab_2_2_flags_only_bad_releases_and_network_faults(seed):
    # Every interval between two deploys gets a blip here (share 1, ~48 an hour): none of them
    # is flagged, and every bad deploy and every network fault (D-102) still is: in the metrics
    # the two look the same, only web-gateway's logs tell them apart.
    metrics, bad, _, blips, faults = _run(seed, 2, blip_share=1.0)
    assert {b.kind for b in blips} == set(BLIP_KINDS)
    assert len(faults) > 10  # about 11 an hour
    windows = {}
    for r in metrics:
        w = (r["event_time"] // 1000) // WINDOW_SECONDS * WINDOW_SECONDS
        t, e = windows.get(w, (0, 0))
        windows[w] = (t + r["traffic_count"], e + r["error_count"])
    high = {w for w, (t, e) in windows.items() if t > 0 and e >= ERROR_RATE_THRESHOLD * t}
    assert high <= {s + j for s in bad + faults for j in (0, 10, 20, 30)}
    assert {s + j for s in bad + faults for j in (0, 10, 20)} & windows.keys() <= high


def test_a_blip_starts_40_s_after_a_deploy_and_ends_by_the_next():
    _, _, deploys, blips, _ = _run(1, 2, blip_share=1.0)
    assert len(blips) == len(deploys) - 1 or len(blips) == len(deploys)
    for b in blips:
        last = max(d for d in deploys if d <= b.start)
        assert b.start >= last + 40  # past a bad deploy's last window, [+30, +40)
        later = [d for d in deploys if d > b.start]
        assert not later or b.end <= later[0]


def test_a_blip_fails_requests_and_changes_nothing_else():
    # Blips draw from their own rng, so the deploys, the bad deploys and the traffic and latency
    # are the same with and without them; only errors differ, and only inside a blip. The network
    # faults (D-102) are the same in both runs, so they make no difference either.
    quiet = _run(4, 1, blip_share=0.0)
    noisy = _run(4, 1, blip_share=1.0)
    assert quiet[1:3] == noisy[1:3] and quiet[4] == noisy[4] and quiet[3] == [] and noisy[3]
    inside = {s for b in noisy[3] for s in range(int(b.start), int(b.end))}
    for q, n in zip(quiet[0], noisy[0], strict=True):
        assert (q["traffic_count"], q["latency_ms"]) == (n["traffic_count"], n["latency_ms"])
        if q["error_count"] != n["error_count"]:
            assert q["event_time"] // 1000 in inside


def test_no_incidents_means_no_blips():
    assert _run(0, 0.5, no_incidents=True, blip_share=1.0)[3] == []


def test_a_blip_has_a_console_line_and_no_answer_key_record():
    from datagen.engine import Event

    b = ErrorBlip(SPLIT, 47.0, 53.0, 0.5)
    line = format_event(Event("blip", 47.0, GATEWAY, blip=b), clock="00:47")
    assert line.startswith("[00:47] ERROR BLIP      SPLIT")
    assert "50 % for 6 s, windows 15.3 %, 15.3 %: under 25 %, no alert" in line
    j = event_json(Event("blip", 47.0, GATEWAY, blip=b))
    assert (j["_event"], j["blip_kind"], j["blip_seconds"]) == ("blip", SPLIT, 6)
    assert "incident_id" not in j
