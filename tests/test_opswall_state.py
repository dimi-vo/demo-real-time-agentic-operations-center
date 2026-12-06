"""OpsWallState: what the wall shows, read from snapshot(now) after feeding it records the way
the Kafka consumer delivers them (D-048, D-054).

Health rows and incidents carry naive UTC datetimes (Flink's TIMESTAMP(3) through the Avro
decoder), except `detected_at`, a TIMESTAMP_LTZ, which arrives as an aware UTC datetime; a
decision's moment is its Kafka write time, passed as `kafka_ts`. Every scenario
places an incident at T0 on a window boundary, flags windows the way the detector would and
detects each one `DETECT` seconds after it closed.

Today's wall is the demo view (D-090): every test builds its state in demo mode through
`OpsWallState` below, but the hackathon view's, at the end, which build theirs with `_hackathon`.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone

import pytest

from scripts.opswall import state as wall
from scripts.opswall.state import CHART_SECONDS, ERROR_RATE_THRESHOLD_PCT, HISTORY_SECONDS
from scripts.patchagent.reply import commit_for, format_reply

NOW = 1_800_000_000.0  # fixed epoch so snapshots are deterministic; a multiple of 10
T0 = NOW - 100         # incidents start here, on a window boundary, on the 2-minute chart
DETECT = 6.0           # a window's verdict lands this long after window_end
ANSWER = 8.0           # an agent's decision is written this long after the detection
# What every lab INSERT writes for a failed call or an answer that did not parse: a null (D-097).
# The wall keeps any value outside the agent's answers as INVALID and reads it "Invalid",
# whatever it is: ANY_WORD stands for what an agent or a team's own INSERT might write.
FAILED = None
ANY_WORD = "MAYBE"


def OpsWallState(**kwargs) -> wall.OpsWallState:
    """A state in the demo view, today's wall (D-090), which every test here but the hackathon
    view's is about."""
    return wall.OpsWallState(demo=True, **kwargs)


def _hackathon(**kwargs) -> wall.OpsWallState:
    """A state in the hackathon view, the wall's default (D-090)."""
    return wall.OpsWallState(**kwargs)


def _dt(t: float) -> datetime:
    """Epoch seconds as the Avro decoder hands over a TIMESTAMP(3): a naive UTC datetime."""
    return datetime.fromtimestamp(t, tz=timezone.utc).replace(tzinfo=None)


def _health(st, service, window_end, lat="NORMAL", trf="NORMAL", detected_at="default", **extra):
    record = {"service_name": service, "window_start": _dt(window_end - 10), "window_end": _dt(window_end),
              "latency_status": lat, "traffic_status": trf, **extra}
    if detected_at == "default":
        detected_at = window_end + DETECT
    if detected_at is not None:
        record["detected_at"] = datetime.fromtimestamp(detected_at, tz=timezone.utc)  # timestamp-millis
    st.apply_health(record)


def _decide(st, service, window_end, at, action="ROLLBACK", trigger="LATENCY_HIGH", target="2.9.4"):
    # Neither table names its agent, and web_gateway_decisions has no trigger column (D-094).
    # Nor its service: the consumer adds the topic's to the record (D-098), as here.
    record = {"service_name": service, "window_end": _dt(window_end), "action": action, "target": target,
              "reason": "because"}
    if service != "web-gateway":
        record["trigger"] = trigger
    st.apply_decision(record, kafka_ts=at)


def _answer_key(trace_id, service, anomaly_type, t, **columns):
    """One answer_key record (D-076) as the decoder hands it over: all nine columns, the
    anomaly's id, service and type, `t` as its event_time and started_at, and the rest None
    unless given."""
    return {"event_time": _dt(t), "trace_id": trace_id, "service_name": service, "anomaly_type": anomaly_type,
            "expected_action": None, "expected_trigger": None, "started_at": _dt(t), "deadline": None,
            "ended_at": None, **columns}


def _incident(st, service, start, end=None, incident_type="BAD_DEPLOY", iid="INC0001"):
    """An incident's answer_key records: its start, and its end if `end` is given."""
    record = _answer_key(iid, service, incident_type, start, deadline=_dt(start + 35))
    st.apply_answer_key(record)
    if end is not None:
        st.apply_answer_key({**record, "event_time": _dt(end), "ended_at": _dt(end)})


def _sample(st, service, event_time, traffic=50, latency=35.0):
    """One service_metrics record: one second of one service, stamped at its end (D-058)."""
    st.apply_metric({"service_name": service, "event_time": _dt(event_time), "traffic_count": traffic,
                     "latency_ms": latency, "error_count": 0})


def _svc(st, name, now=NOW):
    return next(s for s in st.snapshot(now=now)["services"] if s["name"] == name)


def _pos(t, now=NOW):
    """Where absolute time `t` sits on the chart of a snapshot taken at `now`."""
    return t - (now - CHART_SECONDS)


MEDIAN_KEYS = ("medianTimeToDetect", "medianTimeToRemediate", "medianTimeToDetectText", "medianTimeToRemediateText")
NO_MEDIANS = {"medianTimeToDetect": None, "medianTimeToRemediate": None,
              "medianTimeToDetectText": "—", "medianTimeToRemediateText": "—"}


def _medians(st, name, now=NOW):
    """A use case's two medians, from its row of the score (D-081), by the name the page shows."""
    row = next(r for r in st.snapshot(now=now)["score"]["rows"] if r["name"] == name)
    return {k: row[k] for k in MEDIAN_KEYS}


# --- plumbing -----------------------------------------------------------------


def test_services_are_preseeded():
    snap = OpsWallState().snapshot(now=NOW)
    # the metric services, then the ticket service, then the "Code security incidents" row, which is
    # no service (D-070): the page's 2x2 grid, in the score's order (D-081)
    assert [s["name"] for s in snap["services"]] == ["web-gateway", "payments", "checkout", "Code security incidents"]
    names = {s["name"]: s for s in snap["services"]}
    assert names["checkout"]["status"] == "healthy"
    assert "maxReplicas" not in names["payments"]  # D-043: no ceiling


def test_the_running_version_is_the_latest_deployment_records_the_heartbeat_included():
    st = OpsWallState()
    assert _svc(st, "web-gateway")["version"] is None  # before the first record
    # The wall started after the last deploy: the 5-s heartbeat alone says what runs.
    st.apply_deployment({"service_name": "web-gateway", "version": "3.4.2", "previous_version": None,
                         "last_change": "INITIAL", "deployed_at": _dt(NOW - 500)})
    assert _svc(st, "web-gateway")["version"] == "3.4.2"
    _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.3", "3.4.2")
    assert _svc(st, "web-gateway")["version"] == "3.4.3"
    _deployment(st, "web-gateway", T0 + 11, "ROLLBACK", "3.4.2", "3.4.3")
    _deployment(st, "web-gateway", T0 + 11, "ROLLBACK", "3.4.2", "3.4.3")  # its heartbeat
    assert _svc(st, "web-gateway")["version"] == "3.4.2"


def test_a_metric_row_carries_none_of_the_deployment_leftovers():
    # Nothing on the page read them (opswall-redesign issue 01); the version and the Releases
    # list are what the design shows, on the releases row alone.
    st = OpsWallState()
    _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.3", "3.4.2")
    _deployment(st, "payments", T0, "DEPLOY", "2.9.5", "2.9.4")
    for name in ("web-gateway", "payments"):
        assert not {"previousVersion", "lastChange", "secondsSinceDeploy"} & set(_svc(st, name))
    assert not {"version", "releases"} & set(_svc(st, "payments"))


def test_unknown_service_is_silently_ignored():
    st = OpsWallState()
    st.apply_deployment({"service_name": "not-a-real-service", "version": "1.0.0"})
    st.apply_health({"service_name": "nope", "window_end": _dt(NOW)})
    st.apply_decision({"service_name": "nope"})
    st.apply_answer_key({"service_name": "nope", "trace_id": "X"})
    _sample(st, "nope", NOW - 1)
    assert [s["name"] for s in st.snapshot(now=NOW)["services"]] == [
        "web-gateway", "payments", "checkout", "Code security incidents"]


# --- service_metrics samples (D-061) -------------------------------------------


def test_the_samples_on_the_chart_reach_the_snapshot_oldest_first():
    st = OpsWallState()
    _sample(st, "payments", NOW - 630.001)                 # kept, but left of the chart
    _sample(st, "payments", NOW - 2.001, traffic=31, latency=140.04)
    _sample(st, "payments", NOW - 4.001, traffic=29)        # late: put in its place
    _sample(st, "payments", NOW - 3.001, traffic=1)
    _sample(st, "payments", NOW - 3.001, traffic=30)        # the same second again: newer wins
    _sample(st, "payments", NOW + 0.999)                    # covers the running second: waits
    _sample(st, "web-gateway", NOW - 1.001, traffic=7)
    metrics = _svc(st, "payments")["metrics"]
    assert [m["t"] for m in metrics] == pytest.approx([_pos(NOW - 4.001), _pos(NOW - 3.001), _pos(NOW - 2.001)])
    assert [m["traffic"] for m in metrics] == [29, 30, 31]
    assert metrics[-1] == {"t": pytest.approx(_pos(NOW - 2.001)), "traffic": 31, "latency": 140.0}
    assert [m["traffic"] for m in _svc(st, "web-gateway")["metrics"]] == [7]


def test_a_sample_in_the_future_shows_once_its_second_is_over():
    st = OpsWallState()
    _sample(st, "payments", NOW + 0.999)
    assert _svc(st, "payments")["metrics"] == []
    assert len(_svc(st, "payments", now=NOW + 1)["metrics"]) == 1


def test_trim_drops_the_samples_older_than_the_history_plus_the_margin():
    st = OpsWallState()
    _sample(st, "payments", NOW - 670, traffic=1)
    _sample(st, "payments", NOW - 650, traffic=2)
    st.trim(NOW)  # keeps the last 600 + 60 s
    # A snapshot whose chart still reaches back 680 s would show the dropped one.
    assert [m["traffic"] for m in _svc(st, "payments", now=NOW - 560)["metrics"]] == [2]


def test_health_rows_alone_draw_no_line():
    st = OpsWallState()
    _health(st, "payments", NOW - 10, traffic_count=800)
    assert _svc(st, "payments")["metrics"] == []  # the lines come from service_metrics (D-061)


# --- incidents ----------------------------------------------------------------


def test_the_wall_knows_the_chart_of_every_incident_type_the_simulator_starts_and_no_other():
    # D-068: surges are retired, so TRAFFIC_SURGE leaves the map with the engine's types.
    from opsgen import engine
    from scripts.opswall.state import INCIDENT_METRIC

    assert set(INCIDENT_METRIC) == {*engine.INCIDENT_TYPES, engine.BAD_DEPLOY_ERRORS}
    assert INCIDENT_METRIC[engine.UPSTREAM_DROP] == "traffic"


def test_start_record_opens_the_box_end_record_closes_it():
    st = OpsWallState()
    _incident(st, "payments", NOW - 100)
    [gt] = _svc(st, "payments")["groundTruth"]
    assert gt["open"] is True and gt["metric"] == "latency"

    _incident(st, "payments", NOW - 100, NOW - 60)
    [gt] = _svc(st, "payments")["groundTruth"]
    assert gt["open"] is False
    assert gt["start"] == pytest.approx(CHART_SECONDS - 100)
    assert gt["end"] == pytest.approx(CHART_SECONDS - 60)


def test_start_record_after_end_is_ignored():
    st = OpsWallState()
    end = _answer_key("INC0001", "payments", "UPSTREAM_DROP", NOW - 100,
                      started_at=_dt(NOW - 140), ended_at=_dt(NOW - 100))
    st.apply_answer_key(end)
    st.apply_answer_key({**end, "ended_at": None, "event_time": _dt(NOW - 140)})
    [gt] = _svc(st, "payments")["groundTruth"]
    assert gt["open"] is False and gt["metric"] == "traffic"


# --- the block: detected → answered ------------------------------------------


def _phase4_payments(st):
    """The real Phase 4 shape: a 40 s bad deploy flags 4 windows, one normal, one more flag,
    and the health agent answers all 5 flagged windows."""
    _incident(st, "payments", T0, T0 + 40)
    statuses = ["HIGH", "HIGH", "HIGH", "HIGH", "NORMAL", "HIGH", "NORMAL"]
    for k, status in enumerate(statuses, start=1):
        we = T0 + 10 * k
        _health(st, "payments", we, lat=status)
        if status == "HIGH":
            _decide(st, "payments", we, at=we + DETECT + ANSWER, target="2.9.4")


def test_phase4_payments_draws_two_answered_blocks_owned_by_the_incident():
    st = OpsWallState()
    _phase4_payments(st)
    s = _svc(st, "payments")

    first, second = s["blocks"]
    assert first["incidentId"] == second["incidentId"] == "INC0001"
    # opens at the first window's detected_at, closes at the first decision's write time
    assert first["start"] == pytest.approx(_pos(T0 + 10 + DETECT))
    assert first["end"] == pytest.approx(_pos(T0 + 10 + DETECT + ANSWER))
    assert first["open"] is False
    assert (first["action"], first["target"]) == ("ROLLBACK", "2.9.4")
    assert first["timeToAnswer"] == pytest.approx(ANSWER)
    assert (first["metric"], first["direction"], first["trigger"]) == ("latency", "up", "LATENCY_HIGH")
    # the tooltip counts: every decision of the run, 5 across the two blocks
    assert first["decisions"] == {"ROLLBACK": 4} and second["decisions"] == {"ROLLBACK": 1}
    assert first["decisionCount"] + second["decisionCount"] == 5
    assert second["start"] == pytest.approx(_pos(T0 + 60 + DETECT))
    assert (first["timeToDetect"], second["timeToDetect"]) == (pytest.approx(10 + DETECT), pytest.approx(60 + DETECT))

    [gt] = s["groundTruth"]
    assert gt["verdict"] == "answered"
    assert gt["timeToDetect"] == pytest.approx(10 + DETECT)  # measured on the first block
    assert gt["timeToAnswer"] == pytest.approx(ANSWER)
    assert gt["detectedAt"] == pytest.approx(first["start"])


def test_a_block_keeps_its_key_as_the_wall_moves_and_no_two_blocks_share_one():
    st = OpsWallState()
    _phase4_payments(st)
    first, second = _svc(st, "payments")["blocks"]
    assert first["key"] != second["key"]
    later = _svc(st, "payments", NOW + 30)["blocks"]
    assert [b["key"] for b in later] == [first["key"], second["key"]]
    assert later[0]["start"] != first["start"]  # the positions moved, the keys didn't

def test_a_block_before_its_answer_is_open_and_grows_with_now():
    st = OpsWallState()
    _incident(st, "payments", T0)
    _health(st, "payments", T0 + 10, lat="HIGH")  # detected at T0 + 16

    [early], [later] = (_svc(st, "payments", now)["blocks"] for now in (T0 + 18, T0 + 25))
    for block, now in ((early, T0 + 18), (later, T0 + 25)):
        assert block["open"] is True and block["action"] is None and block["timeToAnswer"] is None
        assert block["end"] == CHART_SECONDS  # at the right edge, i.e. now
        assert block["start"] == pytest.approx(_pos(T0 + 16, now))
    assert later["end"] - later["start"] == pytest.approx(9.0)
    assert early["end"] - early["start"] == pytest.approx(2.0)
    assert _svc(st, "payments", T0 + 25)["groundTruth"][0]["verdict"] == "pending"


def test_with_no_answer_the_block_goes_30_s_after_the_last_detection_and_the_incident_is_missed():
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)
    for k in range(1, 5):
        _health(st, "payments", T0 + 10 * k, lat="HIGH")  # last detection at T0 + 46
    _health(st, "payments", T0 + 50)

    assert [b["open"] for b in _svc(st, "payments", T0 + 76)["blocks"]] == [True]
    assert _svc(st, "payments", T0 + 77)["blocks"] == []

    def verdict(now):
        return _svc(st, "payments", now)["groundTruth"][0]["verdict"]

    assert verdict(T0 + 30) == "pending"   # during the incident
    assert verdict(T0 + 70) == "pending"   # not yet more than 30 s after it ended
    assert verdict(T0 + 71) == "missed"
    assert _svc(st, "payments", T0 + 71)["groundTruth"][0]["timeToAnswer"] is None


@pytest.mark.parametrize(("action", "kept"), [
    ("OBSERVE", "OBSERVE"),
    (FAILED, "INVALID"),  # D-093: kept as INVALID, whatever the value
    (ANY_WORD, "INVALID"),
    ("SCALE_OUT", "INVALID"),     # an action, but not the health agent's
    ("", "INVALID"),
])
def test_any_answer_closes_the_block(action, kept):
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)
    _health(st, "payments", T0 + 10, lat="HIGH")
    _health(st, "payments", T0 + 20)
    _decide(st, "payments", T0 + 10, at=T0 + 30, action=action, target=None)

    s = _svc(st, "payments")
    [block] = s["blocks"]
    assert (block["open"], block["action"], block["decisions"]) == (False, kept, {kept: 1})
    assert block["end"] == pytest.approx(_pos(T0 + 30))
    assert s["groundTruth"][0]["verdict"] == "answered"


def test_agents_starting_mid_run_still_close_the_block():
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)
    for k in range(1, 5):
        _health(st, "payments", T0 + 10 * k, lat="HIGH")
    _decide(st, "payments", T0 + 30, at=T0 + 50)  # the third window is the first one answered

    s = _svc(st, "payments")
    [block] = s["blocks"]
    assert block["start"] == pytest.approx(_pos(T0 + 16))
    assert block["end"] == pytest.approx(_pos(T0 + 50))
    assert s["groundTruth"][0]["verdict"] == "answered"
    assert s["groundTruth"][0]["timeToAnswer"] == pytest.approx(34.0)


def test_a_decision_for_another_trigger_or_no_run_is_ignored():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 20, action="INVESTIGATE_UPSTREAM", trigger="TRAFFIC_HIGH")
    _decide(st, "payments", T0 + 100, at=T0 + 110)  # a window that was never flagged
    [block] = _svc(st, "payments", T0 + 30)["blocks"]
    assert block["open"] is True and block["decisionCount"] == 0


def test_traffic_high_and_low_are_separate_blocks_with_their_direction():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, trf="HIGH")
    _health(st, "payments", T0 + 20, trf="LOW")
    blocks = _svc(st, "payments", T0 + 30)["blocks"]
    assert [(b["metric"], b["direction"], b["trigger"]) for b in blocks] == [
        ("traffic", "up", "TRAFFIC_HIGH"), ("traffic", "down", "TRAFFIC_LOW")]


def test_a_row_without_detected_at_opens_no_block():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH", detected_at=None)
    s = _svc(st, "payments", T0 + 20)
    assert s["blocks"] == [] and s["status"] == "healthy"


def test_a_replayed_window_off_the_chart_opens_no_block():
    """A restarted INSERT replays old windows with detected_at = now; only windows whose
    window_end is in the history count."""
    st = OpsWallState()
    old = NOW - HISTORY_SECONDS - 60
    for k in range(4):
        _health(st, "payments", old + 10 * k, lat="HIGH", detected_at=NOW - 2)
        _decide(st, "payments", old + 10 * k, at=NOW - 1)
    s = _svc(st, "payments")
    assert s["blocks"] == [] and s["status"] == "healthy"


def test_a_window_written_twice_keeps_its_first_detection_and_the_newest_status():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH", detected_at=T0 + 16)
    _health(st, "payments", T0 + 10, lat="HIGH", detected_at=T0 + 25)
    [block] = _svc(st, "payments", T0 + 30)["blocks"]
    assert block["start"] == pytest.approx(_pos(T0 + 16, T0 + 30))

    _health(st, "payments", T0 + 10, lat="NORMAL", detected_at=T0 + 26)
    assert _svc(st, "payments", T0 + 30)["blocks"] == []


def test_a_decision_written_twice_counts_once_and_keeps_its_first_write_time():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24, action="OBSERVE", target=None)
    _decide(st, "payments", T0 + 10, at=T0 + 40, action="ROLLBACK")
    [block] = _svc(st, "payments")["blocks"]
    assert block["decisionCount"] == 1
    assert block["end"] == pytest.approx(_pos(T0 + 24))
    assert block["action"] == "ROLLBACK"


# --- ownership ------------------------------------------------------------------


def test_a_block_with_no_incident_is_a_false_alarm():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24, action="OBSERVE", target=None)
    s = _svc(st, "payments")
    [block] = s["blocks"]
    assert block["incidentId"] is None
    assert _medians(st, "payments") == NO_MEDIANS  # in no median


@pytest.mark.parametrize(("first_window_end", "owned"), [
    (T0 + 70, True),    # window [T0+60, T0+70]: starts 20 s after the incident ended
    (T0 + 80, False),   # window [T0+70, T0+80]: starts 30 s after, outside the grace
])
def test_a_block_starting_shortly_after_its_incident_still_belongs_to_it(first_window_end, owned):
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)
    _health(st, "payments", first_window_end, lat="HIGH")
    _decide(st, "payments", first_window_end, at=first_window_end + DETECT + ANSWER)
    s = _svc(st, "payments")
    [block] = s["blocks"]
    assert (block["incidentId"] == "INC0001") is owned
    assert s["groundTruth"][0]["verdict"] == ("answered" if owned else "missed")


@pytest.mark.parametrize(("next_deploy", "owned"), [
    (True, False),  # the next release went live before the breach: it is that release's (D-102)
    (False, True),  # no deploy since: the old grace still hands it to the bad release
])
def test_a_breach_on_the_next_release_never_belongs_to_the_previous_bad_release(next_deploy, owned):
    """D-102: a bad release that ran its full 35 s, then the next release 60 s after it, with a
    breach in its first window (a network fault, in practice): the breach starts 25 s after the bad
    release ended, inside the 30 s grace, but the deploy between them ends the bad release's story."""
    st = OpsWallState()
    _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.4", "3.4.3")
    _incident(st, "web-gateway", T0, T0 + 35, incident_type="BAD_DEPLOY_ERRORS")
    _error_rate(st, T0 + 10, status="HIGH")
    _decide(st, "web-gateway", T0 + 10, at=T0 + 10 + DETECT + ANSWER, target="3.4.3")
    _deployment(st, "web-gateway", T0 + 35, "ROLLBACK", "3.4.3", "3.4.4")
    if next_deploy:
        _deployment(st, "web-gateway", T0 + 60, "DEPLOY", "3.4.5", "3.4.3")
    for w in (T0 + 20, T0 + 30, T0 + 40, T0 + 50):
        _error_rate(st, w)
    _error_rate(st, T0 + 70, status="HIGH")
    _decide(st, "web-gateway", T0 + 70, at=T0 + 70 + DETECT + ANSWER, target="3.4.3")
    first, breach = _svc(st, "web-gateway")["blocks"]
    assert first["incidentId"] == "INC0001" and not first["falseAlarm"]  # its own DEPLOY doesn't disown it
    assert (breach["incidentId"] == "INC0001") is owned
    assert breach["falseAlarm"] is not owned


def test_an_acting_answer_to_a_block_no_incident_owns_is_a_false_alarm_an_observe_is_not():
    """D-102: the page reads a ROLLBACK (or an INVESTIGATE_UPSTREAM) on a false-alarm block "False
    alarm", as progress counts it, and an OBSERVE "Answered"; an open block is neither yet."""
    st = OpsWallState()
    for w, action, trigger, lat, trf in (
        (T0 + 10, "ROLLBACK", "LATENCY_HIGH", "HIGH", "NORMAL"),
        (T0 + 30, "INVESTIGATE_UPSTREAM", "TRAFFIC_LOW", "NORMAL", "LOW"),
        (T0 + 50, "OBSERVE", "LATENCY_HIGH", "HIGH", "NORMAL"),
    ):
        _health(st, "payments", w, lat=lat, trf=trf)
        _health(st, "payments", w + 10)
        _decide(st, "payments", w, at=w + DETECT + ANSWER, action=action, trigger=trigger)
    _health(st, "payments", T0 + 70, lat="HIGH")
    blocks = _svc(st, "payments", T0 + 80)["blocks"]
    assert [(b["action"], b["falseAlarm"]) for b in blocks] == [
        ("ROLLBACK", True), ("INVESTIGATE_UPSTREAM", True), ("OBSERVE", False), (None, False)]


def test_a_block_on_the_other_metric_does_not_belong_to_the_incident():
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)  # a bad deploy is latency
    _health(st, "payments", T0 + 10, trf="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24, action="OBSERVE", trigger="TRAFFIC_HIGH", target=None)
    s = _svc(st, "payments")
    assert s["blocks"][0]["incidentId"] is None
    assert s["groundTruth"][0]["verdict"] == "missed"


# --- tile status ------------------------------------------------------------------


def test_the_tile_says_healthy_with_nothing_open_or_fixed():
    st = OpsWallState()
    _health(st, "payments", NOW - 10)
    assert (_svc(st, "payments")["status"], _svc(st, "payments")["statusText"]) == ("healthy", "Healthy")


def test_the_tile_waits_for_the_agent_while_a_block_is_open():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH")
    _health(st, "payments", T0 + 20, trf="LOW")
    s = _svc(st, "payments", T0 + 30)
    assert s["status"] == "anomaly"
    assert s["statusText"] == "Anomaly detected: latency high and traffic low, waiting for the agent"


@pytest.mark.parametrize(("action", "trigger", "target", "text"), [
    ("ROLLBACK", "LATENCY_HIGH", "2.9.4", "Rolled back to v2.9.4"),
    ("INVESTIGATE_UPSTREAM", "TRAFFIC_LOW", None, "Traced to upstream"),
])
def test_the_tile_shows_the_fix_for_two_minutes(action, trigger, target, text):
    st = OpsWallState()
    lat, trf = ("HIGH", "NORMAL") if trigger == "LATENCY_HIGH" else ("NORMAL", trigger.split("_")[1])
    _health(st, "payments", T0 + 10, lat=lat, trf=trf)
    _health(st, "payments", T0 + 20)
    _decide(st, "payments", T0 + 10, at=T0 + 24, action=action, trigger=trigger, target=target)
    if action == "ROLLBACK":  # the platform's rollback, which the tile follows (D-102)
        _deployment(st, "payments", T0 + 24, "ROLLBACK", "2.9.4", "2.9.5")

    s = _svc(st, "payments", T0 + 24 + 120)
    assert (s["status"], s["statusText"]) == ("remediated", text)
    assert _svc(st, "payments", T0 + 24 + 121)["status"] == "healthy"


def test_a_rollback_decision_with_no_rollback_record_leaves_the_tile_healthy():
    """D-102: a ROLLBACK on a breach no incident owns (a network fault, in practice) does nothing on
    the platform, so service_deployments has no ROLLBACK record and the tile says no "Rolled back"."""
    st = OpsWallState()
    _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.4", "3.4.3")
    _error_rate(st, T0 + 10, status="HIGH")
    _error_rate(st, T0 + 20)
    _decide(st, "web-gateway", T0 + 10, at=T0 + 24, target="3.4.3")
    assert _status(_svc(st, "web-gateway", T0 + 30)) == ("healthy", "Healthy")


def test_the_tile_names_the_version_the_rollback_record_went_to_and_the_latest_fix_wins():
    """D-102: the record says where the rollback went, whatever the decision's target; and the
    newest of a ROLLBACK record and an INVESTIGATE_UPSTREAM is the fix the tile shows."""
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH")
    _health(st, "payments", T0 + 20)
    _decide(st, "payments", T0 + 10, at=T0 + 24, target="9.9.9")
    _deployment(st, "payments", T0 + 25, "ROLLBACK", "2.9.4", "2.9.5")
    assert _status(_svc(st, "payments", T0 + 30)) == ("remediated", "Rolled back to v2.9.4")
    _health(st, "payments", T0 + 30, trf="LOW")
    _health(st, "payments", T0 + 40)
    _decide(st, "payments", T0 + 30, at=T0 + 44, action="INVESTIGATE_UPSTREAM", trigger="TRAFFIC_LOW", target=None)
    assert _status(_svc(st, "payments", T0 + 50)) == ("remediated", "Traced to upstream")
    _deployment(st, "payments", T0 + 55, "ROLLBACK", "2.9.3", "2.9.4")
    assert _status(_svc(st, "payments", T0 + 60)) == ("remediated", "Rolled back to v2.9.3")


def test_an_observe_answer_leaves_the_tile_healthy():
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24, action="OBSERVE", target=None)
    assert _svc(st, "payments", T0 + 30)["status"] == "healthy"


# --- the medians on the score (D-081) ---------------------------------------------


def test_each_use_case_takes_its_own_medians_over_the_last_10_minutes():
    st = OpsWallState()
    # payments: a bad deploy detected 16 s after it started, answered 8 s later
    _incident(st, "payments", T0, T0 + 40)
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24)
    assert _medians(st, "payments") == {
        "medianTimeToDetect": pytest.approx(16.0), "medianTimeToRemediate": pytest.approx(24.0),
        "medianTimeToDetectText": "16s", "medianTimeToRemediateText": "24s",
    }
    assert _medians(st, "web-gateway") == NO_MEDIANS
    assert _medians(st, "checkout") == NO_MEDIANS


def test_time_to_remediate_runs_from_the_incidents_start_to_its_answer():
    # The old summary measured detection -> answer (8 s and 12 s here); remediation is start -> answer.
    st = OpsWallState()
    # detected 16 s after the start, answered 8 s later: 24 s
    _incident(st, "payments", T0, T0 + 40, iid="INC-A")
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24)
    # a drop detected 26 s after the start, answered 12 s later: 38 s
    _incident(st, "payments", T0 + 50, T0 + 90, incident_type="UPSTREAM_DROP", iid="INC-B")
    _health(st, "payments", T0 + 70, trf="LOW")
    _decide(st, "payments", T0 + 70, at=T0 + 88, action="INVESTIGATE_UPSTREAM", trigger="TRAFFIC_LOW",
            target=None)
    # detected, not answered yet: in neither median
    _incident(st, "payments", NOW - 20, iid="INC-C")
    _health(st, "payments", NOW - 10, lat="HIGH")
    medians = _medians(st, "payments")
    assert medians["medianTimeToDetect"] == pytest.approx(21.0)
    assert medians["medianTimeToRemediate"] == pytest.approx(31.0)


def _two_runs_on_one_incident(st):
    """A bad deploy flagged in two runs, its first detected at T0 + 16 and its second at T0 + 36;
    the second run is answered at T0 + 38."""
    _incident(st, "payments", T0, T0 + 40)
    _health(st, "payments", T0 + 10, lat="HIGH")
    _health(st, "payments", T0 + 20)  # a normal window ends the first run
    _health(st, "payments", T0 + 30, lat="HIGH")
    _decide(st, "payments", T0 + 30, at=T0 + 38)


def test_time_to_remediate_is_the_first_blocks_time_to_detect_plus_its_time_to_answer():
    # Spec decision 29: incident start -> its answer, timeToDetect + timeToAnswer, which are both
    # the first block's. A later block answered sooner doesn't shorten it.
    st = OpsWallState()
    _two_runs_on_one_incident(st)
    _decide(st, "payments", T0 + 10, at=T0 + 45)  # the first run is answered last
    s = _svc(st, "payments")
    [gt] = s["groundTruth"]
    assert gt["timeToDetect"] + gt["timeToAnswer"] == pytest.approx(45.0)
    assert _medians(st, "payments")["medianTimeToRemediate"] == pytest.approx(45.0)


def test_while_the_first_block_waits_unanswered_time_to_remediate_runs_to_the_first_answer():
    # The first block has no timeToAnswer until it is answered or removed (30 s after its last
    # detection), so the spec's sum is undefined: start -> the first answer, the second run's.
    st = OpsWallState()
    _two_runs_on_one_incident(st)
    s = _svc(st, "payments", now=T0 + 40)
    [gt] = s["groundTruth"]
    assert (gt["verdict"], gt["timeToDetect"], gt["timeToAnswer"]) == ("answered", pytest.approx(16.0), None)
    assert _medians(st, "payments", now=T0 + 40)["medianTimeToRemediate"] == pytest.approx(38.0)


def test_a_missed_incident_is_in_no_median():
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)
    # Flagged from the first window on and never answered. The run outlasts the incident, so at
    # T0 + 80 its block is still drawn (last detection T0 + 76) while the incident is missed.
    for w in range(10, 80, 10):
        _health(st, "payments", T0 + w, lat="HIGH")
    s = _svc(st, "payments", now=T0 + 80)
    assert s["groundTruth"][0]["verdict"] == "missed" and s["blocks"][0]["incidentId"] == "INC0001"
    assert _medians(st, "payments", now=T0 + 80) == NO_MEDIANS


def test_only_incidents_that_started_in_the_last_10_minutes_count_in_the_medians():
    st = OpsWallState()
    # ended before the window
    _incident(st, "payments", NOW - 700, NOW - 660, iid="OLD")
    # started 10 s before the window and ended in it, answered: not in the last 10 minutes
    _incident(st, "payments", NOW - 610, NOW - 575, iid="EDGE")
    _health(st, "payments", NOW - 590, lat="HIGH")
    _decide(st, "payments", NOW - 590, at=NOW - 580)
    # started in the window, but missed
    _incident(st, "payments", T0, T0 + 40, incident_type="UPSTREAM_DROP", iid="IN")
    s = _svc(st, "payments")
    assert [g["incidentId"] for g in s["groundTruth"]] == ["IN"]  # the one on the 2-minute chart
    assert _medians(st, "payments") == NO_MEDIANS  # EDGE was answered, but started too early


def test_the_snapshot_has_no_global_summary():
    # No summary table (D-068). The score under the rows, false alarms included, is progress's
    # count, which Flink keeps, not the wall's (D-076); only its medians are the wall's (D-081).
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24)
    assert "summary" not in st.snapshot(now=NOW)


def test_checkouts_medians_come_from_tickets_and_never_incidents():
    st = OpsWallState()
    _incident(st, "checkout", T0, T0 + 40)  # never happens (D-068): checkout's numbers come from tickets
    assert _medians(st, "checkout") == NO_MEDIANS


def test_the_medians_come_in_words_as_the_design_writes_them():
    st = OpsWallState()
    _story(st, "A", NOW - 300, verdict="HIGH", verdict_after=65, answer_after=130)
    medians = _medians(st, "checkout")
    assert (medians["medianTimeToDetectText"], medians["medianTimeToRemediateText"]) == ("1m 05s", "2m 10s")
    _story(st, "B", NOW - 200, verdict="HIGH", verdict_after=4, answer_after=10)
    medians = _medians(st, "checkout")  # medians of 65 and 4, 130 and 10: a half rounds up, as the page did
    assert (medians["medianTimeToDetectText"], medians["medianTimeToRemediateText"]) == ("35s", "1m 10s")
    _story(st, "C", NOW - 100, verdict="HIGH", verdict_after=4.5)
    assert _medians(st, "checkout")["medianTimeToDetectText"] == "5s"  # 4.5, the middle of 4, 4.5 and 65


def test_the_totals_medians_pool_every_use_cases_times():
    # The scoreboard's headline tiles (D-083): one median over all the use cases' times, not a
    # median of their medians.
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)  # detected after 16 s, remediated after 24 s
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24)
    _story(st, "A", NOW - 300, verdict="HIGH", verdict_after=4, answer_after=10)
    _story(st, "B", NOW - 200, verdict="HIGH", verdict_after=6, answer_after=90)
    assert _medians(st, "checkout")["medianTimeToDetect"] == pytest.approx(5.0)
    assert {k: _score(st)["total"][k] for k in MEDIAN_KEYS} == {
        # of 16, 4, 6 and 24, 10, 90
        "medianTimeToDetect": pytest.approx(6.0), "medianTimeToRemediate": pytest.approx(24.0),
        "medianTimeToDetectText": "6s", "medianTimeToRemediateText": "24s",
    }


# --- trim --------------------------------------------------------------------


def test_trim_drops_entries_older_than_the_history():
    st = OpsWallState()
    old = NOW - HISTORY_SECONDS * 2
    _incident(st, "payments", old, old + 40, incident_type="UPSTREAM_DROP")
    _health(st, "payments", old, trf="LOW")
    _decide(st, "payments", old, at=old + 10, action="INVESTIGATE_UPSTREAM", trigger="TRAFFIC_LOW")
    _health(st, "payments", NOW - 10)
    _sample(st, "payments", old)
    st.trim(NOW)
    s = _svc(st, "payments")
    assert s["blocks"] == [] and s["groundTruth"] == []
    assert _svc(st, "payments", now=old + 10)["metrics"] == []


def test_trim_takes_an_incident_that_never_ended_off_the_wall_after_11_minutes():
    # The simulator restarted mid-incident: no end record ever comes (D-060). Untrimmed, the
    # incident stays open, pending and drawn across the whole lane for as long as the wall runs.
    st = OpsWallState()
    _incident(st, "web-gateway", NOW - 670, iid="ORPHAN", incident_type="BAD_DEPLOY_ERRORS")
    _incident(st, "payments", NOW - 650, iid="RECENT", incident_type="UPSTREAM_DROP")
    assert _svc(st, "web-gateway")["groundTruth"][0]["verdict"] == "pending"
    st.trim(NOW)
    assert _svc(st, "web-gateway")["groundTruth"] == []
    assert [g["incidentId"] for g in _svc(st, "payments")["groundTruth"]] == ["RECENT"]


# --- thread safety -----------------------------------------------------------


def test_concurrent_writes_do_not_raise():
    st = OpsWallState()

    def writer():
        for _ in range(200):
            t = time.time()
            _health(st, "payments", t, lat="HIGH", detected_at=t)

    threads = [threading.Thread(target=writer) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    st.snapshot()  # no exception


# --- web-gateway: the error-rate chart and deploy marks (D-067) ------------------------


def _error_rate(st, window_end, status="NORMAL", detected_at="default", service="web-gateway"):
    """One service_error_rate row (lab 2.2), as the consumer delivers it."""
    errors = 200 if status == "HIGH" else 2
    record = {"service_name": service, "window_start": _dt(window_end - 10), "window_end": _dt(window_end),
              "traffic_count": 500, "error_count": errors, "error_rate": errors / 500, "error_status": status}
    if detected_at == "default":
        detected_at = window_end + DETECT
    if detected_at is not None:
        record["detected_at"] = datetime.fromtimestamp(detected_at, tz=timezone.utc)
    st.apply_error_rate(record)


def _deployment(st, service, deployed_at, last_change, version, previous_version):
    st.apply_deployment({"service_name": service, "version": version, "previous_version": previous_version,
                         "last_change": last_change, "deployed_at": _dt(deployed_at)})


def test_each_metric_row_names_its_charts():
    charts = {s["name"]: s["charts"] for s in OpsWallState().snapshot(now=NOW)["services"]
              if s["row"] not in ("tickets", "security")}
    assert charts == {"web-gateway": ["errors"], "payments": ["latency", "traffic"]}


def test_checkouts_row_carries_what_a_ticket_row_draws_and_nothing_of_a_metric_row():
    # D-068: checkout produces tickets, not metrics: no charts, samples, deploys, blocks or
    # incidents, only its header, the sources, the list and the timeline.
    st = OpsWallState()
    _health(st, "payments", NOW - 10, lat="HIGH")
    s = _svc(st, "checkout")
    assert set(s) == {"name", "row", "status", "statusText", "sources", "tickets",
                      "marks", "runs", "lanes", "openTickets"}
    assert (s["status"], s["statusText"]) == ("healthy", "Healthy")


def test_an_error_rate_breach_is_a_block_on_the_errors_chart_owned_by_its_bad_deploy():
    st = OpsWallState()
    _incident(st, "web-gateway", T0, T0 + 11, incident_type="BAD_DEPLOY_ERRORS")
    _error_rate(st, T0 + 10, "HIGH")
    _error_rate(st, T0 + 20)
    _decide(st, "web-gateway", T0 + 10, at=T0 + 10 + DETECT + ANSWER, trigger="ERROR_RATE_HIGH", target="3.4.3")
    s = _svc(st, "web-gateway")
    [block] = s["blocks"]
    assert (block["metric"], block["trigger"], block["direction"]) == ("errors", "ERROR_RATE_HIGH", "up")
    assert (block["incidentId"], block["open"], block["action"]) == ("INC0001", False, "ROLLBACK")
    assert block["timeToDetect"] == pytest.approx(10 + DETECT)
    [truth] = s["groundTruth"]
    assert (truth["metric"], truth["verdict"]) == ("errors", "answered")


@pytest.mark.parametrize(("action", "kept"), [
    ("OBSERVE", "OBSERVE"),
    (FAILED, "INVALID"),
    (ANY_WORD, "INVALID"),
    ("INVESTIGATE_UPSTREAM", "INVALID"),  # the health agent's, never the release agent's
])
def test_a_web_gateway_decision_outside_the_release_agents_actions_is_invalid(action, kept):
    # D-093: the wall tests the agent's allowed answers, ROLLBACK and OBSERVE here, never one word.
    st = OpsWallState()
    _error_rate(st, T0 + 10, "HIGH")
    _error_rate(st, T0 + 20)
    _decide(st, "web-gateway", T0 + 10, at=T0 + 20, trigger="ERROR_RATE_HIGH", action=action, target=None)
    [block] = _svc(st, "web-gateway")["blocks"]
    assert (block["open"], block["action"]) == (False, kept)


def test_the_tile_waits_for_the_agent_on_an_error_rate_breach():
    st = OpsWallState()
    _error_rate(st, NOW - 10, "HIGH", detected_at=NOW - 4)
    s = _svc(st, "web-gateway")
    assert s["status"] == "anomaly"
    assert s["statusText"] == "Anomaly detected: error rate high, waiting for the agent"


def test_a_web_gateway_decision_closes_its_error_rate_block_without_a_trigger_column():
    # D-094: web_gateway_decisions writes no trigger; its one trigger is ERROR_RATE_HIGH.
    st = OpsWallState()
    _error_rate(st, NOW - 10, "HIGH", detected_at=NOW - 4)
    _decide(st, "web-gateway", NOW - 10, at=NOW - 1)
    [block] = _svc(st, "web-gateway")["blocks"]
    assert (block["trigger"], block["open"]) == ("ERROR_RATE_HIGH", False)


def test_error_rate_rows_and_health_rows_do_not_overwrite_each_other():
    # Two tables, two row sources: the same window in both keeps both verdicts.
    st = OpsWallState()
    _error_rate(st, T0 + 10, "HIGH")
    _health(st, "web-gateway", T0 + 10)  # an old service_health row for the same window
    _decide(st, "web-gateway", T0 + 10, at=T0 + 20, trigger="ERROR_RATE_HIGH")
    assert [b["trigger"] for b in _svc(st, "web-gateway")["blocks"]] == ["ERROR_RATE_HIGH"]


def test_an_error_rate_window_written_twice_keeps_its_first_detection_and_the_newest_status():
    st = OpsWallState()
    _error_rate(st, T0 + 10, "HIGH", detected_at=T0 + 16)
    _error_rate(st, T0 + 10, "HIGH", detected_at=T0 + 40)  # the INSERT ran again
    _decide(st, "web-gateway", T0 + 10, at=T0 + 50, trigger="ERROR_RATE_HIGH")
    [block] = _svc(st, "web-gateway")["blocks"]
    assert block["start"] == pytest.approx(_pos(T0 + 16))
    _error_rate(st, T0 + 10, "NORMAL", detected_at=T0 + 60)
    assert _svc(st, "web-gateway")["blocks"] == []


def test_the_errors_chart_gets_the_error_share_of_each_second():
    st = OpsWallState()
    st.apply_metric({"service_name": "web-gateway", "event_time": _dt(NOW - 3.001), "traffic_count": 50,
                     "latency_ms": 35.0, "error_count": 20})
    st.apply_metric({"service_name": "web-gateway", "event_time": _dt(NOW - 2.001), "traffic_count": 0,
                     "latency_ms": 35.0, "error_count": 0})
    st.apply_metric({"service_name": "web-gateway", "event_time": _dt(NOW - 1.001), "traffic_count": 48,
                     "latency_ms": 35.0, "error_count": None})
    _sample(st, "payments", NOW - 1.001)
    shares = [m["errorPct"] for m in _svc(st, "web-gateway")["metrics"]]
    assert shares == [40.0, None, 0.0]  # a second with no requests is a gap, not 0 %
    assert "errorPct" not in _svc(st, "payments")["metrics"][0]  # only where a chart reads it


def test_deploys_and_rollbacks_become_marks_and_heartbeats_do_not():
    st = OpsWallState()
    _deployment(st, "web-gateway", NOW - 500, "INITIAL", "3.4.2", None)  # the bootstrap record
    _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.3", "3.4.2")
    _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.3", "3.4.2")  # its 5-s heartbeat
    _deployment(st, "web-gateway", T0 + 11, "ROLLBACK", "3.4.2", "3.4.3")
    _deployment(st, "payments", T0, "DEPLOY", "2.9.5", "2.9.4")
    marks = _svc(st, "web-gateway")["deploys"]
    assert [(m["kind"], m["previousVersion"], m["version"]) for m in marks] == [
        ("DEPLOY", "3.4.2", "3.4.3"),
        ("ROLLBACK", "3.4.3", "3.4.2"),
    ]
    assert [m["t"] for m in marks] == pytest.approx([_pos(T0), _pos(T0 + 11)])
    assert len({m["key"] for m in marks}) == 2
    # payments' charts draw its own: its bad deploys and their rollbacks (opswall-redesign 03).
    assert [(m["kind"], m["version"]) for m in _svc(st, "payments")["deploys"]] == [("DEPLOY", "2.9.5")]


def test_trim_drops_old_error_rate_rows_and_deploy_marks():
    st = OpsWallState()
    old = NOW - HISTORY_SECONDS - 120
    _error_rate(st, old, "HIGH")
    _deployment(st, "web-gateway", old, "DEPLOY", "3.4.3", "3.4.2")
    st.trim(NOW)
    with st._lock:
        s = st._services["web-gateway"]
        assert s.error_rates == [] and s.deploys == []


def test_the_threshold_line_is_lab_2_2s_rule():
    import re
    from pathlib import Path

    sql = (Path(__file__).resolve().parents[1] / "sql/web-gateway/02_insert_service_error_rate.sql").read_text()
    (share,) = re.findall(r"error_count >= ([\d.]+) \* traffic_count", sql)
    assert ERROR_RATE_THRESHOLD_PCT == pytest.approx(100 * float(share))
    assert OpsWallState().snapshot(now=NOW)["errorThresholdPct"] == ERROR_RATE_THRESHOLD_PCT


# --- the 2-minute charts and web-gateway's Releases list (D-068) -----------------------


def test_the_charts_show_the_last_2_minutes_and_the_medians_the_last_10():
    st = OpsWallState()
    assert st.snapshot(now=NOW)["chartSeconds"] == CHART_SECONDS == 120
    # both answered, one off the chart; NEW 10 s more slowly
    for iid, start, answer in (("OLD", NOW - 300, ANSWER), ("NEW", NOW - 60, ANSWER + 10)):
        _incident(st, "payments", start, start + 35, incident_type="UPSTREAM_DROP", iid=iid)
        _health(st, "payments", start + 10, trf="LOW")
        _health(st, "payments", start + 20)  # back to normal: the run ends
        _decide(st, "payments", start + 10, at=start + 10 + DETECT + answer, action="INVESTIGATE_UPSTREAM",
                trigger="TRAFFIC_LOW")
    _sample(st, "payments", NOW - 130.001, traffic=1)
    _sample(st, "payments", NOW - 1.001, traffic=2)
    _deployment(st, "web-gateway", NOW - 130, "DEPLOY", "3.4.3", "3.4.2")
    _deployment(st, "web-gateway", NOW - 50, "DEPLOY", "3.4.4", "3.4.3")

    s = _svc(st, "payments")
    assert [g["incidentId"] for g in s["groundTruth"]] == ["NEW"]
    assert [b["incidentId"] for b in s["blocks"]] == ["NEW"]
    assert s["groundTruth"][0]["start"] == pytest.approx(60)
    assert [m["traffic"] for m in s["metrics"]] == [2]
    assert _medians(st, "payments")["medianTimeToRemediate"] == pytest.approx(29.0)  # 24 and 34: both count
    assert [(d["version"], d["t"]) for d in _svc(st, "web-gateway")["deploys"]] == [("3.4.4", pytest.approx(70))]


def test_a_block_open_since_before_the_chart_stays_on_it():
    st = OpsWallState()
    for w in range(int(NOW) - 150, int(NOW) + 1, 10):  # flagged for 2.5 minutes, unanswered
        _health(st, "payments", w, lat="HIGH", detected_at=w + DETECT if w + DETECT <= NOW else None)
    [block] = _svc(st, "payments")["blocks"]
    assert block["open"] and (block["start"], block["end"]) == (0.0, CHART_SECONDS)


def test_the_releases_list_has_the_newest_5_deploys_of_the_last_10_minutes_and_their_count():
    st = OpsWallState()
    _deployment(st, "web-gateway", NOW - 610, "DEPLOY", "3.4.3", "3.4.2")  # before the last 10 minutes
    for i, t in enumerate((NOW - 590, NOW - 500, NOW - 420, NOW - 340, NOW - 260, NOW - 180)):
        _deployment(st, "web-gateway", t, "DEPLOY", f"3.4.{4 + i}", f"3.4.{3 + i}")
    releases = _svc(st, "web-gateway")["releases"]
    assert releases["count"] == 6
    assert [r["version"] for r in releases["newest"]] == ["3.4.9", "3.4.8", "3.4.7", "3.4.6", "3.4.5"]
    assert releases["newest"][0]["deployedAt"] == NOW - 180  # absolute: the list prints the date
    assert len({r["key"] for r in releases["newest"]}) == 5


def test_a_rolled_back_release_says_how_long_it_ran_and_the_version_it_went_back_to_says_nothing():
    st = OpsWallState()
    _deployment(st, "web-gateway", NOW - 200, "DEPLOY", "3.4.3", "3.4.2")
    _deployment(st, "web-gateway", NOW - 120, "DEPLOY", "3.4.4", "3.4.3")
    _deployment(st, "web-gateway", NOW - 98, "ROLLBACK", "3.4.3", "3.4.4")
    _deployment(st, "web-gateway", NOW - 98, "ROLLBACK", "3.4.3", "3.4.4")  # its heartbeat
    releases = _svc(st, "web-gateway")["releases"]
    assert [(r["version"], r["rolledBackAfter"], r["rolledBackAfterText"]) for r in releases["newest"]] == [
        ("3.4.4", 22.0, "22s"),
        ("3.4.3", None, None),  # 3.4.4's rollback went back to it: it was never rolled back
    ]
    assert releases["count"] == 2  # a rollback is no release


def test_a_rollback_whose_deploy_is_older_than_the_list_marks_nothing():
    st = OpsWallState()
    _deployment(st, "web-gateway", NOW - 590, "ROLLBACK", "3.4.2", "3.4.3")  # 3.4.3 was deployed before
    _deployment(st, "web-gateway", NOW - 100, "DEPLOY", "3.4.4", "3.4.2")
    releases = _svc(st, "web-gateway")["releases"]
    assert [(r["version"], r["rolledBackAfter"]) for r in releases["newest"]] == [("3.4.4", None)]


# --- payments' aggregated records: the service_health windows (D-068) ---------------------


def _window(st, window_end, lat="NORMAL", trf="NORMAL", **extra):
    """One service_health row with the columns the record line shows."""
    fields = {"traffic_count": 300, "avg_latency_ms": 231.44, "version": "2.9.4", "previous_version": None,
              "last_change": "INITIAL", **extra}
    _health(st, "payments", window_end, lat=lat, trf=trf, **fields)


def test_payments_row_says_its_window_and_carries_the_newest_7_windows_newest_first():
    st = OpsWallState()
    for k in range(9):
        _window(st, NOW - 90 + 10 * k, traffic_count=300 + k)
    row = _svc(st, "payments")
    assert row["windowSeconds"] == 10
    newest = row["windows"]["newest"]
    assert [w["windowEnd"] for w in newest] == [NOW - 10 * k for k in range(1, 8)]
    assert [w["record"]["traffic_count"] for w in newest] == [308, 307, 306, 305, 304, 303, 302]
    assert len({w["key"] for w in newest}) == 7


def test_a_window_keeps_its_whole_record_with_its_times_in_epoch_seconds():
    st = OpsWallState()
    _window(st, NOW - 10, version="2.9.5", previous_version="2.9.4", last_change="DEPLOY")
    [w] = _svc(st, "payments")["windows"]["newest"]
    record = w["record"]
    assert record["service_name"] == "payments"
    assert (record["window_start"], record["window_end"]) == (NOW - 20, NOW - 10)
    assert record["detected_at"] == NOW - 10 + DETECT
    assert (record["avg_latency_ms"], record["traffic_count"], record["version"]) == (231.44, 300, "2.9.5")
    assert (record["latency_status"], record["traffic_status"]) == ("NORMAL", "NORMAL")
    assert record["previous_version"] == "2.9.4"
    assert list(record)[:3] == ["service_name", "window_start", "window_end"]  # in the record's order


def test_a_window_written_twice_shows_the_newer_record_and_its_first_detection():
    st = OpsWallState()
    _window(st, NOW - 10, avg_latency_ms=230.0, detected_at=NOW - 4)
    _window(st, NOW - 10, avg_latency_ms=990.0, lat="HIGH", detected_at=NOW - 1)
    [w] = _svc(st, "payments")["windows"]["newest"]
    assert (w["record"]["avg_latency_ms"], w["record"]["latency_status"]) == (990.0, "HIGH")
    assert w["record"]["detected_at"] == NOW - 4


def test_a_window_flagged_high_or_low_names_its_statuses_and_their_values_and_counts_over_10_minutes():
    st = OpsWallState()
    _window(st, NOW - 620, lat="HIGH")                # before the last 10 minutes
    _window(st, NOW - 300, lat="HIGH", trf="HIGH")
    _window(st, NOW - 30, trf="LOW")
    _window(st, NOW - 20, lat="WARMING_UP", trf="WARMING_UP")
    _window(st, NOW - 10)
    windows = _svc(st, "payments")["windows"]
    assert windows["flagged"] == 2
    assert [(w["windowEnd"], w["flags"]) for w in windows["newest"]][:4] == [
        (NOW - 10, []), (NOW - 20, []), (NOW - 30, ["traffic_count", "traffic_status"]),
        (NOW - 300, ["avg_latency_ms", "latency_status", "traffic_count", "traffic_status"])]


def test_only_the_windows_row_carries_windows():
    snap = OpsWallState().snapshot(now=NOW)
    assert [s["name"] for s in snap["services"] if "windows" in s] == ["payments"]
    assert _svc(OpsWallState(), "payments")["windows"] == {"flagged": 0, "newest": []}


# --- checkout's row: tickets and agent runs (D-068) ------------------------------------

ZD = "ZENDESK"
SN = "SERVICENOW"


def _ticket(st, tid, t, priority="P1", source=ZD, subject=None):
    """One support_tickets record, as ops-sim writes it (event_time a TIMESTAMP(3)), with no Kafka
    timestamp: its classifier's run starts at its creation (see _arrive)."""
    st.apply_ticket({"event_time": _dt(t), "ticket_id": tid, "source": source, "service_name": "checkout",
                     "priority": priority, "subject": subject or f"Subject of {tid}", "description": "Text."})


def _row(st, now=NOW):
    return _svc(st, "checkout", now)


def test_the_snapshot_says_which_kind_of_row_each_service_gets():
    # From opsgen.services' split (issue 02), so the page holds no service names.
    rows = {s["name"]: s["row"] for s in OpsWallState().snapshot(now=NOW)["services"]}
    assert rows == {"web-gateway": "releases", "checkout": "tickets", "payments": "windows",
                    "Code security incidents": "security"}  # D-070: beside the services, not one of them


def test_the_list_has_the_newest_5_tickets_and_the_count_of_the_last_10_minutes():
    st = OpsWallState()
    _ticket(st, "ZD-48200", NOW - 601)                       # 10 minutes and a second ago: not received
    _ticket(st, "ZD-48201", NOW - 599, priority="P3")
    for k, tid in enumerate(["INC0041872", "ZD-48202", "INC0041873", "ZD-48203", "ZD-48204"]):
        _ticket(st, tid, NOW - 50 + 10 * k, priority=("P1", "P2", "P3")[k % 3], source=SN if tid[0] == "I" else ZD)
    tickets = _row(st)["tickets"]
    assert tickets["received"] == 6
    assert [t["id"] for t in tickets["newest"]] == ["ZD-48204", "ZD-48203", "INC0041873", "ZD-48202", "INC0041872"]
    assert tickets["newest"][2] == {"id": "INC0041873", "source": SN, "sourceName": "ServiceNow", "priority": "P3",
                                    "subject": "Subject of INC0041873", "eventTime": pytest.approx(NOW - 30)}


def test_the_ticket_row_names_its_two_sources_in_the_order_the_page_draws_them():
    # opsgen's table of sources, so the page holds no source names (D-068).
    assert _row(OpsWallState())["sources"] == [{"key": ZD, "name": "Zendesk"}, {"key": SN, "name": "ServiceNow"}]


def test_every_ticket_of_the_last_2_minutes_is_a_mark_on_the_timeline():
    st = OpsWallState()
    _ticket(st, "ZD-48201", NOW - 121)                      # just off the timeline
    _ticket(st, "ZD-48202", NOW - 120, priority="P2")
    _ticket(st, "INC0041872", NOW - 30, priority="P3", source=SN)
    _ticket(st, "ZD-48203", NOW - 5)
    row = _row(st)
    assert st.snapshot(now=NOW)["chartSeconds"] == 120  # the timeline is the charts' 2 minutes
    # t is the position on the timeline: 0 at its left edge, 120 at now. Each mark has the
    # ticket's subject and its source's name, for a tooltip, a P1 with no run yet included
    # (issue 13).
    assert row["marks"] == [
        {"id": "ZD-48202", "priority": "P2", "subject": "Subject of ZD-48202", "sourceName": "Zendesk",
         "t": pytest.approx(0.0)},
        {"id": "INC0041872", "priority": "P3", "subject": "Subject of INC0041872", "sourceName": "ServiceNow",
         "t": pytest.approx(90.0)},
        {"id": "ZD-48203", "priority": "P1", "subject": "Subject of ZD-48203", "sourceName": "Zendesk",
         "t": pytest.approx(115.0)},
    ]


TK = NOW - 60  # a ticket created a minute ago


def _fields(tid, t, priority="P1", source=ZD):
    """The seven ticket columns, which ticket_verdicts copies from support_tickets."""
    return {"event_time": _dt(t), "ticket_id": tid, "source": source, "service_name": "checkout",
            "priority": priority, "subject": f"Subject of {tid}", "description": "Text."}


def _arrive(st, tid, at, t=TK, priority="P1", source=ZD):
    """The support_tickets record; `at` is its Kafka timestamp, where the classifier's run starts,
    in the lane of the ticket's priority (D-089)."""
    st.apply_ticket(_fields(tid, t, priority, source), kafka_ts=at)


def _verdict(st, tid, at, severity="HIGH", reason="Many customers cannot pay.", t=TK, priority="P1"):
    """A ticket_verdicts record, from lab 5.1's P1 lane for a P1 or its non-P1 lane for a P2 or P3
    (D-089); `at` is its Kafka timestamp."""
    st.apply_verdict({**_fields(tid, t, priority), "severity": severity, "reason": reason,
                      "raw_response": f"Severity: {severity}\nReason: {reason}"}, kafka_ts=at)


def _truth(st, tid, severity="HIGH", action="SCALE_OUT", t=TK):
    """The simulator's answer_key record for a truly HIGH ticket. A LOW ticket has none, so
    nothing is applied: its absence says it is LOW (D-076)."""
    if severity == "HIGH":
        st.apply_answer_key(_answer_key(tid, "checkout", "HIGH_TICKET", t, expected_action=action))


def _respond(st, tid, at, action="SCALE_OUT", reason="Checkout times out under the sale.", t=TK):
    """Lab 5.3's checkout_decisions record (D-073): the ticket's event_time, id, source and subject
    copied from ticket_triage, then the decision; `at` is its Kafka timestamp."""
    ticket = _fields(tid, t)
    st.apply_ticket_decision({**{k: ticket[k] for k in ("event_time", "ticket_id", "source", "subject")},
                              "action": action, "reason": reason,
                              "raw_response": f"Action: {action}\nReason: {reason}"}, kafka_ts=at)


def _tpos(t, now=NOW):
    """Where absolute time `t` sits on the 2-minute timeline of a snapshot taken at `now`."""
    return t - (now - 120)


def test_a_p1_gets_a_classifier_run_and_a_high_verdict_a_responder_run():
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1)  # the support_tickets record, written a second after its creation
    _verdict(st, "ZD-48215", at=TK + 5)
    _respond(st, "ZD-48215", at=TK + 11)
    classifier, responder = _row(st)["runs"]
    assert classifier == {
        "key": "p1_classifier@ZD-48215", "lane": "p1_classifier", "ticketId": "ZD-48215", "priority": "P1",
        "subject": "Subject of ZD-48215", "start": pytest.approx(_tpos(TK + 1)), "end": pytest.approx(_tpos(TK + 5)),
        "open": False, "label": "High in 4s", "outcome": "High", "reason": "Many customers cannot pay.",
        "tone": "good", "track": 0, "split": False,  # issue 13
    }
    assert responder == {
        "key": "responder@ZD-48215", "lane": "responder", "ticketId": "ZD-48215", "priority": "P1",
        "subject": "Subject of ZD-48215", "start": pytest.approx(_tpos(TK + 5)), "end": pytest.approx(_tpos(TK + 11)),
        "open": False, "label": "Scale out in 6s", "outcome": "Scale out",
        "reason": "Checkout times out under the sale.", "tone": "good", "track": 0, "split": False,
    }


@pytest.mark.parametrize("priority", ["P2", "P3"])
def test_a_p2_or_p3_runs_in_the_non_p1_lane_from_its_support_tickets_record_and_a_high_goes_to_the_responder(
        priority):
    # D-089: the non-P1 classifier reads support_tickets itself, as the P1 one does, so the run starts
    # at the ticket's own Kafka timestamp, in the lane under the P1 one; its HIGH verdict hands off
    # to the same responder.
    st = OpsWallState()
    _arrive(st, "INC0041872", at=TK + 1, priority=priority, source=SN)
    _verdict(st, "INC0041872", at=TK + 5, priority=priority)
    _respond(st, "INC0041872", at=TK + 11)
    classifier, responder = _row(st)["runs"]
    assert classifier == {
        "key": "non_p1_classifier@INC0041872", "lane": "non_p1_classifier", "ticketId": "INC0041872",
        "priority": priority, "subject": "Subject of INC0041872", "start": pytest.approx(_tpos(TK + 1)),
        "end": pytest.approx(_tpos(TK + 5)), "open": False, "label": "High in 4s", "outcome": "High",
        "reason": "Many customers cannot pay.", "tone": "good", "track": 0, "split": False,
    }
    assert (responder["key"], responder["lane"]) == ("responder@INC0041872", "responder")
    assert responder["priority"] == priority
    assert (responder["start"], responder["end"]) == (pytest.approx(_tpos(TK + 5)), pytest.approx(_tpos(TK + 11)))
    assert (responder["label"], responder["tone"]) == ("Scale out in 6s", "good")


def test_a_ticket_with_no_priority_gets_no_classifier_run():
    # Neither INSERT's filter takes a null priority (`= 'P1'`, `<> 'P1'`), so neither lane runs.
    st = OpsWallState()
    st.apply_ticket({**_fields("ZD-48215", TK), "priority": None}, kafka_ts=TK + 1)
    assert _row(st)["runs"] == []


@pytest.mark.parametrize(("priority", "lane"), [("P1", "p1_classifier"), ("P3", "non_p1_classifier")])
@pytest.mark.parametrize(("severity", "label"), [("LOW", "Low in 3s"), ("lane's invalid", "Invalid in 3s"),
                                                 (ANY_WORD, "Invalid in 3s")])
def test_a_low_or_invalid_verdict_stops_after_the_classifier(severity, label, priority, lane):
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1, priority=priority)
    severity = FAILED if severity == "lane's invalid" else severity
    _verdict(st, "ZD-48215", at=TK + 4, severity=severity, priority=priority)
    [run] = _row(st)["runs"]
    assert (run["lane"], run["label"]) == (lane, label)


def test_the_snapshot_carries_the_action_words_for_every_tooltip_on_the_page():
    # One table for the responder's bars and the metric rows' tooltips, so "Roll back" reads the
    # same everywhere (the bars' "Roll back in 5s", issue 09).
    assert OpsWallState().snapshot(now=NOW)["actionWords"] == {
        "ROLLBACK": "Roll back", "SCALE_OUT": "Scale out", "INVESTIGATE_UPSTREAM": "Investigate upstream",
        "OBSERVE": "Observe", "INVALID": "Invalid",
    }


@pytest.mark.parametrize(("action", "label"), [
    ("ROLLBACK", "Roll back in 5s"),
    ("SCALE_OUT", "Scale out in 5s"),
    ("INVESTIGATE_UPSTREAM", "Investigate upstream in 5s"),
    (FAILED, "Invalid in 5s"),
])
def test_a_responder_bar_reads_its_action_in_words(action, label):
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1)
    _verdict(st, "ZD-48215", at=TK + 4)
    _respond(st, "ZD-48215", at=TK + 9.4, action=action)
    assert _row(st)["runs"][1]["label"] == label


def test_an_open_run_reads_working_and_after_30_s_no_answer_and_is_no_longer_open():
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1)
    [run] = _row(st, now=TK + 4.2)["runs"]
    assert (run["open"], run["label"], run["outcome"]) == (True, "Working 3s", None)
    assert run["end"] == 120  # at now, the right edge
    [run] = _row(st, now=TK + 31)["runs"]
    assert (run["open"], run["label"]) == (True, "Working 30s")
    [run] = _row(st, now=TK + 31.5)["runs"]
    assert (run["open"], run["label"], run["outcome"]) == (False, "No answer", None)
    assert run["end"] == pytest.approx(_tpos(TK + 31, now=TK + 31.5))  # it ends 30 s after it started

    # The verdict comes, then the responder works on it, and gives up the same way.
    _verdict(st, "ZD-48215", at=TK + 40)
    classifier, responder = _row(st, now=TK + 45)["runs"]
    assert (classifier["open"], classifier["label"]) == (False, "High in 39s")
    assert (responder["open"], responder["label"]) == (True, "Working 5s")
    assert _row(st, now=TK + 71)["runs"][1]["label"] == "No answer"


def test_two_runs_overlapping_in_one_lane_are_both_drawn():
    # Flink calls the agent per row, with no queue: the second ticket's run starts while the
    # first one's is still going, and the two bars draw over each other.
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1)
    _arrive(st, "INC0041872", at=TK + 3, t=TK + 2)
    _verdict(st, "ZD-48215", at=TK + 7, severity="LOW")
    _verdict(st, "INC0041872", at=TK + 6, severity="LOW", t=TK + 2)
    runs = _row(st)["runs"]
    assert [(r["key"], r["lane"], r["label"]) for r in runs] == [
        ("p1_classifier@ZD-48215", "p1_classifier", "Low in 6s"),
        ("p1_classifier@INC0041872", "p1_classifier", "Low in 3s"),
    ]
    assert runs[1]["start"] < runs[0]["end"]


def test_a_run_that_ended_before_the_timeline_is_left_out():
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=NOW - 130, t=NOW - 131)
    _verdict(st, "ZD-48215", at=NOW - 121, t=NOW - 131)
    _respond(st, "ZD-48215", at=NOW - 110, t=NOW - 131)
    [responder] = _row(st)["runs"]
    assert (responder["lane"], responder["start"], responder["end"]) == ("responder", 0.0, pytest.approx(10.0))


def test_the_status_and_the_counters_follow_the_open_runs():
    st = OpsWallState()
    row = _row(st)
    assert (row["status"], row["statusText"], row["openTickets"]) == ("healthy", "Healthy", 0)

    _arrive(st, "ZD-48215", at=NOW - 20)                 # the classifier works on it
    _arrive(st, "INC0041872", at=NOW - 10, t=NOW - 11)   # and on this one
    row = _row(st)
    assert (row["status"], row["statusText"]) == ("working", "Agents on tickets")
    assert row["openTickets"] == 2

    _verdict(st, "ZD-48215", at=NOW - 5)              # HIGH: the responder takes it over
    row = _row(st)
    assert row["openTickets"] == 2

    _verdict(st, "INC0041872", at=NOW - 4, severity="LOW", t=NOW - 11)
    _respond(st, "ZD-48215", at=NOW - 1)
    row = _row(st)
    assert (row["status"], row["statusText"], row["openTickets"]) == ("healthy", "Healthy", 0)


def test_open_tickets_and_the_status_count_an_open_run_in_any_lane():
    # D-089: "Open tickets" and "Agents on tickets" take both classifier lanes and the responder.
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=NOW - 20)                                    # the P1 classifier works on it
    _arrive(st, "INC0041872", at=NOW - 10, t=NOW - 11, priority="P3")       # the non-P1 one on this
    _arrive(st, "ZD-48216", at=NOW - 30, t=NOW - 31, priority="P2")
    _verdict(st, "ZD-48216", at=NOW - 6, t=NOW - 31, priority="P2")          # HIGH: the responder on this
    row = _row(st)
    assert (row["status"], row["statusText"], row["openTickets"]) == ("working", "Agents on tickets", 3)
    assert [(lane["key"], lane["working"]) for lane in row["lanes"]] == [
        ("p1_classifier", True), ("non_p1_classifier", True), ("responder", True)]

    _verdict(st, "ZD-48215", at=NOW - 2, severity="LOW")
    _respond(st, "ZD-48216", at=NOW - 1, t=NOW - 31)
    row = _row(st)
    assert (row["status"], row["statusText"], row["openTickets"]) == ("working", "Agents on tickets", 1)  # the P3
    _verdict(st, "INC0041872", at=NOW - 1, severity="LOW", t=NOW - 11, priority="P3")
    assert (_row(st)["status"], _row(st)["openTickets"]) == ("healthy", 0)


def test_each_lane_says_whether_its_agent_works_and_nothing_sums_them_up():
    # The chips under the lane names say each lane's state, so the words above the chart that
    # counted them ("Both agents idle", "1 of 2 agents working") are gone (issue 13).
    st = OpsWallState()
    row = _row(st)
    # Three lanes, top to bottom: the P1 classifier, the non-P1 one under it, the responder (D-089).
    assert row["lanes"] == [
        {"key": "p1_classifier", "name": "P1 classifier", "working": False, "state": "Idle"},
        {"key": "non_p1_classifier", "name": "Non-P1 classifier", "working": False, "state": "Idle"},
        {"key": "responder", "name": "Responder", "working": False, "state": "Idle"},
    ]

    _arrive(st, "ZD-48215", at=NOW - 20)                 # the P1 classifier works on it
    row = _row(st)
    assert [(lane["working"], lane["state"]) for lane in row["lanes"]] == [
        (True, "Working"), (False, "Idle"), (False, "Idle")]

    _verdict(st, "ZD-48215", at=NOW - 5)              # HIGH: the responder takes it over
    _arrive(st, "INC0041872", at=NOW - 3, t=NOW - 4, priority="P2")  # and the non-P1 classifier has one
    row = _row(st)
    assert [(lane["working"], lane["state"]) for lane in row["lanes"]] == [
        (False, "Idle"), (True, "Working"), (True, "Working")]
    assert not {"agentsText", "agentsWorking"} & set(row)


def test_a_run_that_got_no_answer_no_longer_counts_as_open():
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=NOW - 31)
    row = _row(st)
    assert (row["status"], row["openTickets"]) == ("healthy", 0)


def _story(st, tid, t, truth="HIGH", priority="P1", verdict=None, verdict_after=None, answer_after=None):
    """A ticket created at `t` and written a second later: its answer key, and the agents' answers
    that many seconds after its creation."""
    _arrive(st, tid, at=t + 1, t=t, priority=priority)
    _truth(st, tid, severity=truth, t=t)
    if verdict_after is not None:  # a verdict may be null, a failed call (D-097)
        _verdict(st, tid, at=t + verdict_after, severity=verdict, t=t, priority=priority)
    if answer_after is not None:
        _respond(st, tid, at=t + answer_after, t=t)


def test_checkouts_medians_take_every_truly_high_ticket_of_the_last_10_minutes():
    st = OpsWallState()
    _story(st, "A", NOW - 300, verdict="HIGH", verdict_after=4, answer_after=10)
    _story(st, "B", NOW - 250, verdict="HIGH", verdict_after=6, answer_after=20)
    _story(st, "J", NOW - 200, verdict="HIGH", verdict_after=8)                 # detected, not answered yet
    _story(st, "K", NOW - 50, verdict="HIGH", verdict_after=40)                 # detected late: still detected
    _story(st, "C", NOW - 150, verdict="LOW", verdict_after=3)                  # missed: in neither median
    _story(st, "D", NOW - 140, verdict=FAILED, verdict_after=3)  # missed: in neither median
    _story(st, "E", NOW - 31)                                                   # no verdict after 30 s
    _story(st, "F", NOW - 29)                                                   # no verdict yet
    _story(st, "G", NOW - 100, truth="LOW", verdict="HIGH", verdict_after=3, answer_after=9)  # left to evaluate
    _story(st, "H", NOW - 90, truth="LOW", priority="P2")
    _story(st, "I", NOW - 601, verdict="HIGH", verdict_after=4, answer_after=10)  # created before the window
    # A truly HIGH P3 and P2 the non-P1 lane caught and the responder answered: in both medians, as
    # every truly HIGH ticket is, whatever its priority (D-090; D-089 took the P1s alone).
    _story(st, "L", NOW - 80, truth="HIGH", priority="P3", verdict="HIGH", verdict_after=2, answer_after=5)
    _story(st, "M", NOW - 70, truth="HIGH", priority="P2", verdict="HIGH", verdict_after=3, answer_after=6)
    assert _medians(st, "checkout") == {
        "medianTimeToDetect": pytest.approx(5.0),      # 2, 3, 4, 6, 8, 40: ticket -> HIGH verdict
        "medianTimeToRemediate": pytest.approx(8.0),   # 5, 6, 10, 20: ticket -> the responder's action
        "medianTimeToDetectText": "5s", "medianTimeToRemediateText": "8s",
    }


def test_a_ticket_fills_in_from_its_four_records_in_any_order():
    import itertools

    records = [
        lambda st: _arrive(st, "ZD-48215", at=TK + 1),
        lambda st: _verdict(st, "ZD-48215", at=TK + 5),
        lambda st: _truth(st, "ZD-48215"),
        lambda st: _respond(st, "ZD-48215", at=TK + 11),
    ]
    for order in itertools.permutations(records):
        st = OpsWallState()
        for apply in order:
            apply(st)
        row = _row(st)
        assert row["tickets"]["newest"] == [{"id": "ZD-48215", "source": ZD, "sourceName": "Zendesk", "priority": "P1",
                                             "subject": "Subject of ZD-48215", "eventTime": pytest.approx(TK)}]
        assert [(r["label"], r["reason"]) for r in row["runs"]] == [
            ("High in 4s", "Many customers cannot pay."), ("Scale out in 6s", "Checkout times out under the sale.")]
        assert _medians(st, "checkout") == {
            "medianTimeToDetect": pytest.approx(5.0), "medianTimeToRemediate": pytest.approx(11.0),
            "medianTimeToDetectText": "5s", "medianTimeToRemediateText": "11s"}


def test_p2_and_p3_tickets_are_listed_and_marked_and_each_runs_in_the_non_p1_lane():
    # Until D-089 nothing read a P2 or P3; now lab 5.1's non-P1 classifier does, from its support_tickets
    # record on.
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 0.5, priority="P2")
    _truth(st, "ZD-48215", severity="LOW")
    _arrive(st, "INC0041872", at=TK + 1.5, t=TK + 1, priority="P3", source=SN)
    row = _row(st, now=TK + 10)
    assert [t["priority"] for t in row["tickets"]["newest"]] == ["P3", "P2"]
    assert [m["priority"] for m in row["marks"]] == ["P2", "P3"]
    assert [(r["key"], r["lane"], r["open"], r["label"]) for r in row["runs"]] == [
        ("non_p1_classifier@ZD-48215", "non_p1_classifier", True, "Working 10s"),
        ("non_p1_classifier@INC0041872", "non_p1_classifier", True, "Working 9s"),
    ]
    assert [r["start"] for r in row["runs"]] == [pytest.approx(_tpos(TK + 0.5, now=TK + 10)),
                                                 pytest.approx(_tpos(TK + 1.5, now=TK + 10))]


def test_a_p1_without_an_answer_key_record_is_low_until_its_record_comes():
    # D-076: only a truly HIGH ticket has an answer_key record, so the wall reads a ticket without
    # one as LOW at once. ops-sim writes the record on the ticket's own tick, and nothing on the
    # page shows LOW, so the medians simply take the ticket once its record has come.
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1)
    _verdict(st, "ZD-48215", at=TK + 4)
    assert _medians(st, "checkout")["medianTimeToDetect"] is None
    _truth(st, "ZD-48215")
    assert _medians(st, "checkout")["medianTimeToDetect"] == pytest.approx(4.0)


def test_a_ticket_decision_stays_out_of_the_metric_rows():
    st = OpsWallState()
    # payments waits for an agent on a latency breach
    _incident(st, "payments", T0, T0 + 40)
    _health(st, "payments", T0 + 10, lat="HIGH")
    before = _svc(st, "payments", T0 + 20)
    # The responder's decisions have their own topic and applier (D-073). One on a ticket created
    # at the very end of payments' flagged window, a ROLLBACK even, must not close the block,
    # count anywhere, or turn the tile to "Rolled back".
    _respond(st, "ZD-48215", at=T0 + 18, action="ROLLBACK", t=T0 + 10)
    _respond(st, "INC0041872", at=T0 + 19, action="SCALE_OUT", t=T0 + 10)
    after = _svc(st, "payments", T0 + 20)
    assert after["blocks"] == before["blocks"] and after["blocks"][0]["open"] is True
    assert after["status"] == "anomaly" and _medians(st, "payments", T0 + 20) == NO_MEDIANS
    assert _svc(st, "payments", T0 + 140)["status"] == "healthy"  # no fix shown, even once the block is gone
    checkout = _svc(st, "checkout", T0 + 20)
    assert "blocks" not in checkout and checkout["status"] == "healthy"  # a ticket row draws no metric block


def test_a_ticket_decision_without_a_ticket_id_is_ignored():
    st = OpsWallState()
    st.apply_ticket_decision({"event_time": _dt(TK), "action": "ROLLBACK", "reason": "r"}, kafka_ts=TK + 5)
    row = _row(st)
    assert row["tickets"]["newest"] == [] and row["runs"] == []


def test_trim_drops_the_tickets_older_than_the_axis_plus_the_margin():
    st = OpsWallState()
    _story(st, "OLD", NOW - 680, verdict="HIGH", verdict_after=4, answer_after=19)  # last record at NOW - 661
    _story(st, "KEPT", NOW - 650)
    st.trim(NOW)  # keeps the last 600 + 60 s
    # A snapshot whose window still reaches back 700 s would count the dropped one.
    row = _row(st, now=NOW - 100)
    assert [t["id"] for t in row["tickets"]["newest"]] == ["KEPT"]
    assert row["tickets"]["received"] == 1


def test_time_to_remediate_counts_any_action():
    st = OpsWallState()
    _story(st, "A", NOW - 100, verdict="HIGH", verdict_after=4)
    _respond(st, "A", at=NOW - 100 + 9, action=FAILED, t=NOW - 100)
    assert _medians(st, "checkout")["medianTimeToRemediate"] == pytest.approx(9.0)


# --- checkout's timeline on the security row's design (checkout's issue 13): each run says the
# tone of its words, and the track it is drawn on in its lane.


@pytest.mark.parametrize(("priority", "lane"), [("P1", "p1_classifier"), ("P2", "non_p1_classifier")])
@pytest.mark.parametrize(("severity", "label", "tone"), [
    ("HIGH", "High in 3s", "good"),
    ("LOW", "Low in 3s", "muted"),
    ("lane's invalid", "Invalid in 3s", "bad"),  # D-093
    (ANY_WORD, "Invalid in 3s", "bad"),
    ("", "Invalid in 3s", "bad"),
])
def test_a_classifier_runs_tone_is_its_verdicts(severity, label, tone, priority, lane):
    # Both classifier lanes alike (D-089).
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1, priority=priority)
    severity = FAILED if severity == "lane's invalid" else severity
    _verdict(st, "ZD-48215", at=TK + 4, severity=severity, priority=priority)
    classifier = _row(st)["runs"][0]
    assert (classifier["lane"], classifier["label"], classifier["tone"]) == (lane, label, tone)


@pytest.mark.parametrize(("action", "label", "tone"), [
    ("ROLLBACK", "Roll back in 5s", "good"),
    ("SCALE_OUT", "Scale out in 5s", "good"),
    ("INVESTIGATE_UPSTREAM", "Investigate upstream in 5s", "good"),
    # D-093: anything outside the responder's three is invalid, a metric agent's OBSERVE too
    (FAILED, "Invalid in 5s", "bad"),
    (ANY_WORD, "Invalid in 5s", "bad"),
    ("OBSERVE", "Invalid in 5s", "bad"),
    ("", "Invalid in 5s", "bad"),
])
def test_a_responder_runs_tone_is_good_for_its_actions_and_bad_for_anything_else(action, label, tone):
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1)
    _verdict(st, "ZD-48215", at=TK + 4)
    _respond(st, "ZD-48215", at=TK + 9.4, action=action)
    responder = _row(st)["runs"][1]
    assert (responder["lane"], responder["label"], responder["tone"]) == ("responder", label, tone)


def test_an_open_run_has_no_tone_and_one_that_got_no_answer_is_bad():
    st = OpsWallState()
    _arrive(st, "ZD-48215", at=TK + 1)
    [run] = _row(st, now=TK + 4.2)["runs"]
    assert (run["label"], run["tone"]) == ("Working 3s", None)
    [run] = _row(st, now=TK + 31.5)["runs"]
    assert (run["label"], run["tone"]) == ("No answer", "bad")

    _verdict(st, "ZD-48215", at=TK + 40)  # HIGH, late: the classifier's run reads it anyway
    classifier, responder = _row(st, now=TK + 45)["runs"]
    assert (classifier["label"], classifier["tone"]) == ("High in 39s", "good")
    assert (responder["label"], responder["tone"]) == ("Working 5s", None)
    responder = _row(st, now=TK + 71)["runs"][1]
    assert (responder["label"], responder["tone"]) == ("No answer", "bad")


def test_the_tone_says_the_outcome_not_whether_it_was_right():
    # A really-LOW ticket the classifier called HIGH, and a wrong action: both still read green.
    # Right and wrong are the score's and evaluate's (spec decision 36).
    st = OpsWallState()
    _story(st, "ZD-48215", TK, truth="LOW", verdict="HIGH", verdict_after=4)
    _respond(st, "ZD-48215", at=TK + 9, action="ROLLBACK")
    assert [(r["label"], r["tone"]) for r in _row(st)["runs"]] == [("High in 3s", "good"), ("Roll back in 5s", "good")]


CLASSIFIER, NON_P1, RESPONDER = "p1_classifier", "non_p1_classifier", "responder"
LANE_PRIORITY = {CLASSIFIER: "P1", NON_P1: "P3"}  # a ticket each classifier lane takes (D-089)


def _ticket_tracks(row, lane):
    """Each of one lane's bars' track and split, by ticket."""
    return {r["ticketId"]: (r["track"], r["split"]) for r in row["runs"] if r["lane"] == lane}


def _working_in(st, lane, tid, start):
    """A run in `lane` on ticket tid, open from `start`: a classifier's from the ticket's
    support_tickets record, a P1 in the P1 lane and a P3 in the non-P1 lane, or the responder's
    from a HIGH verdict, after a P1 classifier's run of a second."""
    if lane in LANE_PRIORITY:
        _arrive(st, tid, at=start, t=start - 1, priority=LANE_PRIORITY[lane])
    else:
        _arrive(st, tid, at=start - 1, t=start - 2)
        _verdict(st, tid, at=start, t=start - 2)


def _answered_in(st, lane, tid, end):
    """The answer that ends tid's run in `lane` at `end`: a LOW verdict, or the responder's action."""
    if lane in LANE_PRIORITY:
        _verdict(st, tid, at=end, severity="LOW")
    else:
        _respond(st, tid, at=end)


def _ran_in(st, lane, tid, start, end):
    _working_in(st, lane, tid, start)
    _answered_in(st, lane, tid, end)


@pytest.mark.parametrize("lane", [CLASSIFIER, NON_P1, RESPONDER])
def test_ticket_runs_that_overlap_nothing_are_full_height_on_track_0(lane):
    st = OpsWallState()
    _ran_in(st, lane, "A", NOW - 100, NOW - 90)
    _ran_in(st, lane, "B", NOW - 90, NOW - 80)  # it starts as A ends: touching is no overlap
    _working_in(st, lane, "C", NOW - 20)  # open
    assert _ticket_tracks(_row(st), lane) == {"A": (0, False), "B": (0, False), "C": (0, False)}


@pytest.mark.parametrize("lane", [CLASSIFIER, NON_P1, RESPONDER])
def test_two_ticket_runs_that_overlap_are_split_the_first_on_track_0_and_the_second_on_track_1(lane):
    st = OpsWallState()
    _ran_in(st, lane, "A", NOW - 60, NOW - 40)
    _ran_in(st, lane, "B", NOW - 50, NOW - 45)
    _ran_in(st, lane, "C", NOW - 30, NOW - 25)  # after both: full height again
    assert _ticket_tracks(_row(st), lane) == {"A": (0, True), "B": (1, True), "C": (0, False)}


@pytest.mark.parametrize("lane", [CLASSIFIER, NON_P1, RESPONDER])
def test_three_ticket_runs_that_overlap_take_track_0_then_1_then_the_track_whose_run_ends_first(lane):
    st = OpsWallState()
    _ran_in(st, lane, "A", NOW - 90, NOW - 60)
    _ran_in(st, lane, "B", NOW - 85, NOW - 70)  # A has track 0
    _ran_in(st, lane, "C", NOW - 80, NOW - 50)  # A and B have both tracks; B ends first, so track 1
    _ran_in(st, lane, "D", NOW - 68, NOW - 62)  # B has ended; A (track 0) ends before C (track 1), so track 0
    assert _ticket_tracks(_row(st), lane) == {"A": (0, True), "B": (1, True), "C": (1, True), "D": (0, True)}


@pytest.mark.parametrize("lane", [CLASSIFIER, NON_P1, RESPONDER])
def test_a_live_ticket_run_is_split_the_moment_a_second_run_starts_during_it(lane):
    st = OpsWallState()
    _working_in(st, lane, "A", NOW - 20)
    assert _ticket_tracks(_row(st, now=NOW - 10), lane) == {"A": (0, False)}
    _working_in(st, lane, "B", NOW - 5)
    assert _ticket_tracks(_row(st, now=NOW - 4.5), lane) == {"A": (0, True), "B": (1, True)}
    # B ends: the two still overlapped, so both stay split for their whole length.
    _answered_in(st, lane, "B", NOW - 3)
    assert _ticket_tracks(_row(st), lane) == {"A": (0, True), "B": (1, True)}


def test_a_ticket_runs_track_stays_as_an_earlier_run_leaves_the_timeline():
    st = OpsWallState()
    _ran_in(st, CLASSIFIER, "A", NOW - 170, NOW - 125)  # a late verdict: the run lasts 45 s
    _ran_in(st, CLASSIFIER, "B", NOW - 130, NOW - 110)
    assert _ticket_tracks(_row(st, now=NOW - 20), CLASSIFIER) == {"A": (0, True), "B": (1, True)}
    # A ended before the timeline's left edge, but the tracks are assigned over every run the
    # state holds, so B keeps its track and its half height.
    assert _ticket_tracks(_row(st), CLASSIFIER) == {"B": (1, True)}


def test_the_responders_tracks_are_assigned_apart_from_the_classifiers():
    st = OpsWallState()
    # Two classifier runs that overlap; only the second, on track 1, goes on to the responder,
    # which has its lane to itself, so its run is full height on track 0, not its classifier
    # run's track (the security row's external runs copy their caller's; these don't nest).
    _ran_in(st, CLASSIFIER, "A", NOW - 100, NOW - 95)
    _working_in(st, CLASSIFIER, "B", NOW - 98)
    _verdict(st, "B", at=NOW - 90)  # HIGH
    _respond(st, "B", at=NOW - 80)
    # Two responder runs that overlap, after classifier runs that don't.
    _ran_in(st, RESPONDER, "C", NOW - 60, NOW - 40)
    _ran_in(st, RESPONDER, "D", NOW - 50, NOW - 45)
    row = _row(st)
    assert _ticket_tracks(row, CLASSIFIER) == {"A": (0, True), "B": (1, True), "C": (0, False), "D": (0, False)}
    assert _ticket_tracks(row, RESPONDER) == {"B": (0, False), "C": (0, True), "D": (1, True)}


def test_the_two_classifier_lanes_tracks_are_assigned_apart():
    # A P1 and a P3 classified at the same time are in two lanes (D-089), so neither splits the other.
    st = OpsWallState()
    _ran_in(st, CLASSIFIER, "ZD-48215", NOW - 60, NOW - 40)
    _ran_in(st, NON_P1, "INC0041872", NOW - 55, NOW - 45)
    _ran_in(st, NON_P1, "INC0041873", NOW - 50, NOW - 42)
    row = _row(st)
    assert _ticket_tracks(row, CLASSIFIER) == {"ZD-48215": (0, False)}
    assert _ticket_tracks(row, NON_P1) == {"INC0041872": (0, True), "INC0041873": (1, True)}


# --- the "Code security incidents" row: findings and agent runs (D-070) -------------------


SECURITY = "Code security incidents"
FT = NOW - 60  # a finding reported a minute ago
# The security agent's request to the patch agent: one JSON object (D-092).
REQUEST = ('{"repository":"checkout","cve_id":"CVE-2026-41234","package":"urllib3",'
           '"installed_version":"1.26.4","fixed_version":"1.26.18"}')
SUMMARY = "Patched CVE-2026-41234 in checkout: bumped urllib3 1.26.4 → 1.26.18"  # its reply's summary
COMMIT = commit_for(REQUEST)
PATCH_REASON = "urllib3 ships in the checkout runtime and the vulnerable code is called."
# What lab 6.4 writes for a stopped patch agent (issue 02's step 5): the agent card fetch fails
# before the model runs, so the answer is Flink's error alone, the security agent's invalid value
# and N/A (issue 07, D-093).
A2A_ERROR = ("Exception while initializing A2A client for agent: `env-mny3mw`.`lkc-9ko79yv`.`security_agent` "
             "with URL: https://story-josh-dishes-ontario.trycloudflare.com. ERROR: Failed to obtain agent card: 502")


def _scan_fields(fid, t=FT, score=9.8, repository="checkout", cve="CVE-2026-41234"):
    """The nine columns of a finding, which critical_cves copies from cve_scans."""
    return {"event_time": _dt(t), "finding_id": fid, "repository": repository, "cve_id": cve,
            "package": "urllib3", "installed_version": "1.26.4", "fixed_version": "1.26.18",
            "cvss_score": score, "finding": "urllib3 1.26.4 is a runtime dependency of checkout."}


def _scan(st, fid, t=FT, score=9.8, repository="checkout", cve="CVE-2026-41234"):
    """One cve_scans record, as ops-sim writes it (event_time a TIMESTAMP(3))."""
    st.apply_finding(_scan_fields(fid, t, score, repository, cve))


def _cve_truth(st, fid, action="PATCH", t=FT):
    """The simulator's answer_key record for a critical finding. One that isn't critical
    (`action` None) has none, so nothing is applied (D-076)."""
    if action is not None:
        st.apply_answer_key(_answer_key(fid, "code-security", "CRITICAL_FINDING", t, expected_action=action))


def _critical(st, fid, at, t=FT, score=9.8):
    """Lab 6.1's critical_cves record; `at` is its Kafka timestamp."""
    st.apply_critical_cve(_scan_fields(fid, t, score), kafka_ts=at)


def _decision_record(fid, action="PATCH", status="PATCHED", reason=PATCH_REASON, started=None, finished=None,
                     commit="default", raw=None, t=FT):
    """Lab 6.4's code_security_decisions record. `status` says what the patch came to: a PATCHED
    one's JSON answer carries the patch agent's JSON reply as its patch, and the commit and times
    lab 6.4 read out of it (D-092); FAILED and N/A bring no commit. The record holds no status
    column (D-094)."""
    if commit == "default":
        commit = COMMIT if status == "PATCHED" else None
    if raw is None:
        patch = None
        if status == "PATCHED":
            patch = json.loads(format_reply(REQUEST, datetime.fromtimestamp(started, tz=timezone.utc),
                                            datetime.fromtimestamp(finished, tz=timezone.utc)))
        raw = _answer(action, reason, patch)
    return {"event_time": _dt(t), "finding_id": fid, "repository": "checkout", "cve_id": "CVE-2026-41234",
            "cvss_score": 9.8, "action": action, "reason": reason, "commit_sha": commit,
            "patch_started_at": None if started is None else _dt(started),
            "patch_finished_at": None if finished is None else _dt(finished), "raw_response": raw}


def _answer(action, reason, patch):
    """The security agent's answer: one JSON object on one line (D-092)."""
    return json.dumps({"action": action, "reason": reason, "patch": patch}, ensure_ascii=False, separators=(",", ":"))


def _failed_call(error):
    """The patch the security agent writes when its call to the patch agent fails (D-092)."""
    return {"summary": None, "commit": None, "started_at": None, "finished_at": None, "error": error}


def _patch_decision(st, fid, at, **kw):
    """Lab 6.4's code_security_decisions record; `at` is its Kafka timestamp."""
    st.apply_patch_decision(_decision_record(fid, **kw), kafka_ts=at)


def _patched(st, fid, at, started, finished, t=FT):
    _patch_decision(st, fid, at=at, started=started, finished=finished, t=t)


def _dismissed(st, fid, at, reason="Only a dev dependency of the test suite.", t=FT):
    _patch_decision(st, fid, at=at, action="DISMISS", status="N/A", reason=reason, t=t)


def _sec(st, now=NOW):
    return next(s for s in st.snapshot(now=now)["services"] if s["row"] == "security")


def test_the_security_row_comes_after_the_three_services_and_is_no_service():
    snap = OpsWallState().snapshot(now=NOW)
    assert [(s["name"], s["row"]) for s in snap["services"]] == [
        ("web-gateway", "releases"), ("payments", "windows"), ("checkout", "tickets"), (SECURITY, "security")]
    row = snap["services"][-1]
    assert set(row) == {"name", "row", "status", "statusText", "findings", "marks", "runs", "lanes",
                        "openCriticals"}
    assert (row["status"], row["statusText"], row["openCriticals"]) == ("healthy", "Healthy", 0)
    assert (row["findings"], row["marks"], row["runs"]) == ({"scanned": 0, "newest": []}, [], [])
    assert {k: snap["score"]["rows"][-1][k] for k in MEDIAN_KEYS} == NO_MEDIANS  # its score row, last too


def test_a_patch_is_our_closed_bar_hatched_while_it_waits_with_the_external_bar_inside_it():
    st = OpsWallState()
    _scan(st, "SCAN-000123")
    _critical(st, "SCAN-000123", at=FT + 0.6)
    _patched(st, "SCAN-000123", at=FT + 12.6, started=FT + 3.1, finished=FT + 9.1)
    security, external = _sec(st)["runs"]
    assert security == {
        "key": "security-agent@SCAN-000123", "lane": "security-agent", "findingId": "SCAN-000123",
        "repository": "checkout", "cveId": "CVE-2026-41234", "cvssScore": 9.8, "start": pytest.approx(_tpos(FT + 0.6)),
        "end": pytest.approx(_tpos(FT + 12.6)), "open": False, "label": "Patched in 12s",
        "action": "PATCH", "outcome": "Patch",
        "outcomeText": f"Action: Patch. Commit {COMMIT}.",  # the tooltip's sentence (the code review's M5)
        "reason": PATCH_REASON, "commit": COMMIT, "unreachable": False,
        # the hatch: the external run's span, on our bar
        "waitFrom": pytest.approx(_tpos(FT + 3.1)), "waitTo": pytest.approx(_tpos(FT + 9.1)),
        "track": 0, "split": False,  # it overlaps no other run (issue 13)
        "tone": "good",  # the label's colour, which the page no longer works out from the action (issue 13)
    }
    assert external == {
        "key": "external@SCAN-000123", "lane": "external", "findingId": "SCAN-000123", "repository": "checkout",
        "cveId": "CVE-2026-41234", "cvssScore": 9.8, "start": pytest.approx(_tpos(FT + 3.1)),
        "end": pytest.approx(_tpos(FT + 9.1)), "open": False, "label": f"{COMMIT} in 6s",
        "commit": COMMIT, "reply": SUMMARY,  # the patch agent's reply's summary, from the answer's patch
        "startedAt": pytest.approx(FT + 3.1), "finishedAt": pytest.approx(FT + 9.1),
        "duration": pytest.approx(6.0), "durationText": "6s",
        "track": 0, "split": False,  # our run's
    }
    assert security["start"] < external["start"] < external["end"] < security["end"]
    assert "outcomeText" not in external  # its tooltip is the reply and the times, which the page writes
    assert "tone" not in external  # only our agent's bars carry a label the page colours


def test_a_dismiss_is_one_bar_and_no_external_one():
    st = OpsWallState()
    _critical(st, "SCAN-000124", at=FT + 1)
    _dismissed(st, "SCAN-000124", at=FT + 9.4, reason="Only a dev dependency of the test suite.")
    [run] = _sec(st)["runs"]
    assert (run["lane"], run["open"], run["label"]) == ("security-agent", False, "Dismissed in 8s")
    assert (run["action"], run["outcome"], run["reason"]) == (
        "DISMISS", "Dismiss", "Only a dev dependency of the test suite.")
    assert run["outcomeText"] == "Action: Dismiss."
    assert run["tone"] == "muted"
    assert (run["commit"], run["unreachable"]) == (None, False)
    assert (run["waitFrom"], run["waitTo"]) == (None, None)


@pytest.mark.parametrize(("action", "status", "raw", "label", "outcome", "unreachable", "text"), [
    # lab 6.4: a PATCH whose patch holds no commit
    ("PATCH", "FAILED", _answer("PATCH", "r", _failed_call("the call timed out")), "Patch agent unreachable",
     "Patch", True, "Action: Patch. No commit came back."),
    (FAILED, "N/A", "I am not sure.", "Invalid answer", "Invalid", False,
     "No PATCH or DISMISS came back."),
    # Flink's error for a patch agent it could not reach, but not the whole answer: the agent answered
    (FAILED, "N/A", _answer("UNSURE", None, _failed_call(A2A_ERROR)), "Invalid answer", "Invalid", False,
     "No PATCH or DISMISS came back."),
    # D-093: any value outside PATCH and DISMISS, whatever wrote it
    (ANY_WORD, "N/A", _answer(ANY_WORD, "r", None), "Invalid answer", "Invalid", False,
     "No PATCH or DISMISS came back."),
])
def test_a_failed_patch_and_an_invalid_answer_read_their_words(action, status, raw, label, outcome, unreachable,
                                                               text):
    st = OpsWallState()
    _critical(st, "SCAN-000125", at=FT + 1)
    _patch_decision(st, "SCAN-000125", at=FT + 31, action=action, status=status, reason=None, raw=raw)
    [run] = _sec(st)["runs"]
    assert (run["open"], run["label"], run["outcome"], run["unreachable"]) == (False, label, outcome, unreachable)
    assert run["outcomeText"] == text
    assert run["tone"] == "bad"  # "Patch agent unreachable" and "Invalid answer" alike
    assert run["end"] == pytest.approx(_tpos(FT + 31))


@pytest.mark.parametrize("truth", ["PATCH", "DISMISS"])
def test_a_stopped_patch_agent_reads_patch_agent_unreachable_in_red(truth):
    # Issue 02's step 5: Flink fetches the agent card on every call, so a stopped patch agent
    # fails the whole agent call before the model answers, and lab 6.4 writes the security agent's
    # invalid value and N/A (D-093), not FAILED (issue 07), whatever the finding called for. The
    # user's decision (the code review, S-c1): such an answer reads "Patch agent unreachable", red
    # like FAILED. It draws no
    # external bar, and nothing was patched, so it has no time to patch.
    st = OpsWallState()
    _scan(st, "SCAN-000126")
    _cve_truth(st, "SCAN-000126", truth)
    _critical(st, "SCAN-000126", at=FT + 1)
    _patch_decision(st, "SCAN-000126", at=FT + 2, action=FAILED, status="N/A", reason=None, raw=A2A_ERROR)
    row = _sec(st)
    [run] = row["runs"]
    assert (run["label"], run["unreachable"], run["action"], run["outcome"]) == (
        "Patch agent unreachable", True, "INVALID", "Invalid")
    assert run["outcomeText"] == "The patch agent could not be reached, so no decision came back."
    assert run["tone"] == "bad"
    assert (run["commit"], run["waitFrom"], run["waitTo"]) == (None, None, None)
    assert _medians(st, SECURITY)["medianTimeToRemediate"] is None


def test_a_patch_agent_behind_a_dead_tunnel_reads_patch_agent_unreachable():
    # Issue 12's live run (2026-11-27): with the tunnel gone, the running lab 6.4 INSERT did not
    # fail at the agent card as issue 02's one-off SELECT did. The model got the tool's error and
    # answered PATCH with no commit, so lab 6.4 wrote PATCH and FAILED. The decision was the one
    # expected, but nothing was patched: a miss (the user's decision), red like the invalid one above.
    st = OpsWallState()
    _scan(st, "SCAN-000121")
    _cve_truth(st, "SCAN-000121", "PATCH")
    _critical(st, "SCAN-000121", at=FT + 1)
    _patch_decision(st, "SCAN-000121", at=FT + 3, action="PATCH", status="FAILED", reason="r",
                    raw=_answer("PATCH", "r", _failed_call("the patch agent could not be reached")))
    row = _sec(st)
    [run] = row["runs"]
    assert (run["label"], run["unreachable"], run["action"]) == ("Patch agent unreachable", True, "PATCH")
    assert run["outcomeText"] == "Action: Patch. No commit came back."
    assert run["tone"] == "bad"  # the action was PATCH, but nothing was patched
    assert _medians(st, SECURITY)["medianTimeToRemediate"] is None  # so it has no time to patch


def test_with_no_decision_our_bar_works_for_60_s_then_reads_no_answer():
    st = OpsWallState()
    _critical(st, "SCAN-000127", at=FT + 1)
    [run] = _sec(st, now=FT + 4.2)["runs"]
    assert (run["open"], run["label"], run["outcome"], run["end"]) == (True, "Working 3s", None, 120)
    assert run["outcomeText"] == "Waiting for the security agent."
    assert run["tone"] is None  # open: the page draws it in the text colour
    [run] = _sec(st, now=FT + 61)["runs"]
    assert (run["open"], run["label"]) == (True, "Working 1m 00s")  # checkout gives up after 30 s; ours after 60
    [run] = _sec(st, now=FT + 61.5)["runs"]
    assert (run["open"], run["label"], run["outcome"]) == (False, "No answer", None)
    assert run["outcomeText"] == "The security agent gave no answer."
    assert run["tone"] == "bad"
    assert run["end"] == pytest.approx(_tpos(FT + 61, now=FT + 61.5))  # it ends 60 s after it started
    # A late decision still closes it, as a ticket's does.
    _dismissed(st, "SCAN-000127", at=FT + 76)
    [run] = _sec(st, now=FT + 80)["runs"]
    assert (run["open"], run["label"], run["tone"]) == (False, "Dismissed in 1m 15s", "muted")


def test_the_external_bar_appears_only_once_our_agent_has_answered():
    # Spec 24: the patch's times come with the patch decision, so while the patch runs our bar
    # reads Working and the external lane is empty (D-070, option a).
    st = OpsWallState()
    _critical(st, "SCAN-000128", at=FT + 0.6)
    [run] = _sec(st, now=FT + 6)["runs"]  # the patch agent is patching right now
    assert (run["lane"], run["open"], run["label"], run["waitFrom"], run["waitTo"]) == (
        "security-agent", True, "Working 5s", None, None)
    _patched(st, "SCAN-000128", at=FT + 12.6, started=FT + 3.1, finished=FT + 9.1)
    assert [(r["lane"], r["open"]) for r in _sec(st, now=FT + 13)["runs"]] == [("security-agent", False),
                                                                           ("external", False)]


def test_an_external_bar_needs_both_times():
    st = OpsWallState()
    _critical(st, "SCAN-000129", at=FT + 1)
    _patch_decision(st, "SCAN-000129", at=FT + 12, started=FT + 3, finished=None,
                    raw=_answer("PATCH", None, {"summary": "odd"}))
    [run] = _sec(st)["runs"]
    assert (run["lane"], run["label"], run["waitFrom"]) == ("security-agent", "Patched in 11s", None)


@pytest.mark.parametrize(("raw", "reply"), [
    (_answer("PATCH", "r", {"summary": SUMMARY, "commit": COMMIT, "error": None}), SUMMARY),
    (_answer("PATCH", "r", _failed_call("the call timed out")), "FAILED: the call timed out"),
    (_answer("PATCH", "r", None), None),
    (_answer("PATCH", "r", _failed_call(None)), None),
    ("```json\n" + _answer("PATCH", "r", {"summary": SUMMARY}) + "\n```", SUMMARY),  # fence stripped, as 6.4
    ('["PATCH"]', None),
    (A2A_ERROR, None),
], ids=["a reply", "a failed call", "no patch", "a failure without why", "fenced", "no object", "flink error"])
def test_the_external_bar_shows_the_patch_agents_summary_or_why_the_call_failed(raw, reply):
    # D-092: the reply on the external bar is the answer's patch's summary, or FAILED and its error
    # when the summary is null, or nothing. The bar itself comes from lab 6.4's columns.
    st = OpsWallState()
    _critical(st, "SCAN-000131", at=FT + 1)
    _patch_decision(st, "SCAN-000131", at=FT + 12, started=FT + 3, finished=FT + 9, raw=raw)
    _, external = _sec(st)["runs"]
    assert external["reply"] == reply


def test_the_hatch_is_the_part_of_our_bar_the_patch_covers():
    # The patch's times are the laptop's clock, our bar's are Kafka's: a laptop running ahead
    # puts the finish after our answer. The hatch stays on our bar; the external bar is drawn as
    # it came.
    st = OpsWallState()
    _critical(st, "SCAN-000130", at=FT + 1)
    _patched(st, "SCAN-000130", at=FT + 10, started=FT + 4, finished=FT + 11.5)
    security, external = _sec(st)["runs"]
    assert (security["waitFrom"], security["waitTo"]) == (pytest.approx(_tpos(FT + 4)), pytest.approx(_tpos(FT + 10)))
    assert external["end"] == pytest.approx(_tpos(FT + 11.5))


def test_a_decision_without_its_critical_cves_record_starts_our_bar_at_the_finding():
    # The wall reads each topic from 10 minutes back: the cut can fall between a finding's
    # critical_cves record and its decision.
    st = OpsWallState()
    _dismissed(st, "SCAN-000131", at=FT + 7)
    [run] = _sec(st)["runs"]
    assert (run["start"], run["label"]) == (pytest.approx(_tpos(FT)), "Dismissed in 7s")
    _critical(st, "SCAN-000131", at=FT + 0.5)  # its critical_cves record arrives after all
    assert _sec(st)["runs"][0]["start"] == pytest.approx(_tpos(FT + 0.5))


def test_a_critical_finding_nobody_routed_gets_no_bar():
    # Like a ticket before lab 5.1: no critical_cves record, no agent working on it.
    st = OpsWallState()
    _scan(st, "SCAN-000132", score=9.9)
    _cve_truth(st, "SCAN-000132", "DISMISS")
    row = _sec(st)
    assert (row["runs"], row["status"], row["openCriticals"]) == ([], "healthy", 0)


def test_every_finding_of_the_last_2_minutes_is_a_mark_with_its_cve_id():
    st = OpsWallState()
    _scan(st, "SCAN-000140", t=NOW - 121, score=9.5)                          # just off the timeline
    _scan(st, "SCAN-000141", t=NOW - 120, score=6.1, cve="CVE-2026-40007")
    _scan(st, "SCAN-000142", t=NOW - 30, score=9.0, cve="CVE-2026-46471")     # 9.0 is critical: lab 6.1's >=
    _scan(st, "SCAN-000143", t=NOW - 5, score=8.9, cve="CVE-2026-40311")
    assert _sec(st)["marks"] == [
        {"id": "SCAN-000141", "cveId": "CVE-2026-40007", "critical": False, "t": pytest.approx(0.0)},
        {"id": "SCAN-000142", "cveId": "CVE-2026-46471", "critical": True, "t": pytest.approx(90.0)},
        {"id": "SCAN-000143", "cveId": "CVE-2026-40311", "critical": False, "t": pytest.approx(115.0)},
    ]


def test_the_list_has_the_newest_5_findings_and_the_count_of_the_last_10_minutes():
    st = OpsWallState()
    _scan(st, "SCAN-000150", t=NOW - 601)                       # 10 minutes and a second ago: not scanned
    _scan(st, "SCAN-000151", t=NOW - 599, score=5.0)
    for k, (repo, score) in enumerate([("payments", 9.1), ("ci-tools", 4.3), ("storefront-legacy", 9.7),
                                       ("web-gateway", 7.2), ("checkout", 10.0)]):
        _scan(st, f"SCAN-00016{k}", t=NOW - 50 + 10 * k, score=score, repository=repo)
    findings = _sec(st)["findings"]
    assert findings["scanned"] == 6
    assert [f["id"] for f in findings["newest"]] == [
        "SCAN-000164", "SCAN-000163", "SCAN-000162", "SCAN-000161", "SCAN-000160"]
    # what a row shows, and what the page's dot rule reads: a new id, at most 10 s old
    assert findings["newest"][2] == {"id": "SCAN-000162", "repository": "storefront-legacy", "cveId": "CVE-2026-41234",
                                     "cvssScore": 9.7, "critical": True, "eventTime": pytest.approx(NOW - 30)}
    assert [f["critical"] for f in findings["newest"]] == [True, False, True, False, True]


def test_the_header_counts_the_critical_findings_our_agent_works_on_and_the_lane_says_so():
    st = OpsWallState()
    row = _sec(st)
    assert row["lanes"] == [
        {"key": "security-agent", "name": "Security agent", "working": False, "state": "Idle"},
        # the wall learns of the external call only when our agent answers (spec 24): no state. Its
        # name and the line under it in the timeline's gutter (issue 13).
        {"key": "external", "name": "External agent", "detail": "LangGraph · A2A", "working": False, "state": None},
    ]
    _critical(st, "SCAN-000170", at=NOW - 20)
    _critical(st, "SCAN-000171", at=NOW - 10, t=NOW - 11)
    _critical(st, "SCAN-000172", at=NOW - 70, t=NOW - 71)   # gave up 10 s ago
    _critical(st, "SCAN-000173", at=NOW - 30, t=NOW - 31)
    _dismissed(st, "SCAN-000173", at=NOW - 25, t=NOW - 31)  # answered
    row = _sec(st)
    assert (row["status"], row["statusText"], row["openCriticals"]) == ("working", "Agent on critical CVE", 2)
    assert [(lane["working"], lane["state"]) for lane in row["lanes"]] == [(True, "Working"), (False, None)]
    _patched(st, "SCAN-000170", at=NOW - 1, started=NOW - 15, finished=NOW - 5)
    _dismissed(st, "SCAN-000171", at=NOW - 2, t=NOW - 11)
    row = _sec(st)
    assert (row["status"], row["statusText"], row["openCriticals"]) == ("healthy", "Healthy", 0)
    assert row["lanes"][0]["state"] == "Idle"


# --- the timeline's tracks (issue 13): a run that overlaps another in its lane is drawn half
# height, on track 0 (the top half) or track 1 (the bottom half), for its whole length.


def _tracks(row):
    """Each bar's track and split, by lane and finding."""
    return {(r["lane"], r["findingId"]): (r["track"], r["split"]) for r in row["runs"]}


OURS = "security-agent"


def _closed(st, fid, start, end):
    """Our agent's run on finding `fid`, from lab 6.1's record at `start` to a DISMISS at `end`."""
    _critical(st, fid, at=start, t=start - 1)
    _dismissed(st, fid, at=end, t=start - 1)


def test_runs_that_overlap_nothing_are_full_height_on_track_0():
    st = OpsWallState()
    _closed(st, "A", NOW - 100, NOW - 90)
    _closed(st, "B", NOW - 90, NOW - 80)  # it starts as A ends: touching is no overlap
    _critical(st, "C", at=NOW - 50, t=NOW - 51)  # open
    assert _tracks(_sec(st)) == {(OURS, "A"): (0, False), (OURS, "B"): (0, False), (OURS, "C"): (0, False)}


def test_two_runs_that_overlap_are_split_the_first_on_track_0_and_the_second_on_track_1():
    st = OpsWallState()
    _closed(st, "A", NOW - 60, NOW - 40)
    _closed(st, "B", NOW - 50, NOW - 45)
    _closed(st, "C", NOW - 30, NOW - 25)  # after both: full height again
    assert _tracks(_sec(st)) == {(OURS, "A"): (0, True), (OURS, "B"): (1, True), (OURS, "C"): (0, False)}


def test_three_runs_that_overlap_take_track_0_then_1_then_the_track_whose_run_ends_first():
    st = OpsWallState()
    _closed(st, "A", NOW - 90, NOW - 60)
    _closed(st, "B", NOW - 85, NOW - 70)  # A has track 0
    _closed(st, "C", NOW - 80, NOW - 50)  # A and B have both tracks; B ends first, so track 1
    _closed(st, "D", NOW - 68, NOW - 62)  # B has ended; A (track 0) ends before C (track 1), so track 0
    assert _tracks(_sec(st)) == {(OURS, "A"): (0, True), (OURS, "B"): (1, True), (OURS, "C"): (1, True),
                                 (OURS, "D"): (0, True)}
    # Track 1 is free again once the run on it has ended, while track 0 is still taken.
    st = OpsWallState()
    _closed(st, "A", NOW - 90, NOW - 50)
    _closed(st, "B", NOW - 85, NOW - 80)
    _closed(st, "C", NOW - 75, NOW - 70)
    assert _tracks(_sec(st)) == {(OURS, "A"): (0, True), (OURS, "B"): (1, True), (OURS, "C"): (1, True)}


def test_a_live_run_is_split_the_moment_a_second_run_starts_during_it():
    st = OpsWallState()
    _critical(st, "A", at=NOW - 20, t=NOW - 21)
    assert _tracks(_sec(st, now=NOW - 10)) == {(OURS, "A"): (0, False)}
    _critical(st, "B", at=NOW - 5, t=NOW - 6)
    assert _tracks(_sec(st, now=NOW - 4.5)) == {(OURS, "A"): (0, True), (OURS, "B"): (1, True)}
    # B ends: the two still overlapped, so both stay split for their whole length.
    _dismissed(st, "B", at=NOW - 3, t=NOW - 6)
    assert _tracks(_sec(st)) == {(OURS, "A"): (0, True), (OURS, "B"): (1, True)}


def test_a_runs_track_stays_as_an_earlier_run_leaves_the_timeline():
    st = OpsWallState()
    _closed(st, "A", NOW - 170, NOW - 125)
    _closed(st, "B", NOW - 130, NOW - 110)
    assert _tracks(_sec(st, now=NOW - 20)) == {(OURS, "A"): (0, True), (OURS, "B"): (1, True)}
    # A ended before the timeline's left edge, but the tracks are assigned over every run the
    # state holds, so B keeps its track and its half height.
    assert _tracks(_sec(st)) == {(OURS, "B"): (1, True)}


def test_an_external_run_takes_the_track_and_the_split_of_the_run_that_called_it():
    st = OpsWallState()
    _closed(st, "A", NOW - 60, NOW - 40)
    _critical(st, "B", at=NOW - 50, t=NOW - 51)
    _patched(st, "B", at=NOW - 30, started=NOW - 45, finished=NOW - 38, t=NOW - 51)
    _critical(st, "C", at=NOW - 20, t=NOW - 21)
    _patched(st, "C", at=NOW - 5, started=NOW - 17, finished=NOW - 10, t=NOW - 21)
    assert _tracks(_sec(st)) == {
        (OURS, "A"): (0, True), (OURS, "B"): (1, True), ("external", "B"): (1, True),
        (OURS, "C"): (0, False), ("external", "C"): (0, False),
    }


def test_the_lane_detail_is_the_security_rows_alone_and_checkouts_runs_gain_tone_and_tracks():
    # checkout's lanes gain no field. Its runs gain tone, track and split, since checkout's
    # timeline is drawn on the security row's design (checkout's issue 13).
    st = OpsWallState()
    _story(st, "ZD-48215", NOW - 100, verdict="HIGH", verdict_after=4, answer_after=10)
    row = _row(st)
    assert [set(lane) for lane in row["lanes"]] == [{"key", "name", "working", "state"}] * 3  # D-089
    assert row["runs"] and all({"tone", "track", "split"} <= set(r) for r in row["runs"])
    # Our agent's lane keeps its fields too: only the external lane has a detail.
    assert set(_sec(st)["lanes"][0]) == {"key", "name", "working", "state"}


def _cve_story(st, fid, t, truth="PATCH", score=9.6, action=None, decided_after=None, status=None,
               finished_after=None, routed=True):
    """A finding reported at `t`: its answer key, lab 6.1's record a second later, and lab 6.4's
    decision that many seconds after the finding."""
    _scan(st, fid, t=t, score=score)
    _cve_truth(st, fid, truth, t=t)
    if routed and score >= 9.0:
        _critical(st, fid, at=t + 1, t=t, score=score)
    if decided_after is not None:  # an action may be null, a failed call (D-097)
        status = status or ("PATCHED" if action == "PATCH" else "N/A")
        started = t + finished_after - 5 if finished_after is not None else None
        finished = t + finished_after if finished_after is not None else None
        _patch_decision(st, fid, at=t + decided_after, action=action, status=status,
                        started=started, finished=finished, t=t)


def test_the_security_medians_take_the_critical_findings_of_the_last_10_minutes_with_an_answer_key():
    st = OpsWallState()
    _cve_story(st, "A", NOW - 300, action="PATCH", decided_after=12, finished_after=9)      # right
    _cve_story(st, "B", NOW - 280, truth="DISMISS", action="DISMISS", decided_after=6)      # right
    _cve_story(st, "C", NOW - 260, action="DISMISS", decided_after=8)                       # wrong: missed
    _cve_story(st, "D", NOW - 240, truth="DISMISS", action=FAILED, decided_after=2)  # missed
    _cve_story(st, "E", NOW - 220, action="PATCH", status="FAILED", decided_after=40)       # not patched: missed
    _cve_story(st, "J", NOW - 200, action="PATCH", decided_after=20, finished_after=15)     # right
    # right, and it called the tool anyway: lab 6.4 keeps the times, but it is no patch (N/A)
    _cve_story(st, "L", NOW - 180, truth="DISMISS", action="DISMISS", decided_after=10, finished_after=7)
    _cve_story(st, "F", NOW - 62)                       # no decision 60 s after lab 6.1's record: missed
    _cve_story(st, "G", NOW - 60.5)                     # 59.5 s after its record: still waiting
    _cve_story(st, "K", NOW - 61, routed=False)         # never routed: missed 60 s after the finding
    _cve_story(st, "H", NOW - 100, truth=None, score=7.5)                                   # not critical
    _cve_story(st, "I", NOW - 601, action="PATCH", decided_after=12, finished_after=9)      # before the window
    assert _medians(st, SECURITY) == {
        "medianTimeToDetect": pytest.approx(10.0),      # 2, 6, 8, 10, 12, 20, 40: the finding -> the decision
        "medianTimeToRemediate": pytest.approx(12.0),   # 9, 15: the finding -> the patch's finish, PATCHED only
        "medianTimeToDetectText": "10s", "medianTimeToRemediateText": "12s",
    }


def test_the_security_medians_count_the_late_decisions_too():
    # Our bar gives up 60 s after lab 6.1's record, but the medians still time a decision that
    # comes after that: that is how long it took.
    st = OpsWallState()
    _cve_story(st, "A", NOW - 300, action="PATCH", decided_after=61, finished_after=9)    # 60 s after 6.1: in time
    _cve_story(st, "B", NOW - 280, truth="DISMISS", action="DISMISS", decided_after=61.5)  # 60.5 s after it: late
    _cve_story(st, "C", NOW - 260, action="PATCH", decided_after=90, finished_after=9)    # late
    _cve_story(st, "D", NOW - 240, action="DISMISS", decided_after=70)                    # wrong and late: one miss
    # never routed: the 60 s run from the finding, as for one never decided
    _cve_story(st, "E", NOW - 220, truth="DISMISS", action="DISMISS", decided_after=60.5, routed=False)
    medians = _medians(st, SECURITY)
    assert medians["medianTimeToDetect"] == pytest.approx(61.5)     # 60.5, 61, 61.5, 70, 90
    assert medians["medianTimeToRemediate"] == pytest.approx(9.0)   # A and C, both patched


def test_a_finding_fills_in_from_its_four_records_in_any_order():
    import itertools

    records = [
        lambda st: _scan(st, "SCAN-000180"),
        lambda st: _cve_truth(st, "SCAN-000180", "PATCH"),
        lambda st: _critical(st, "SCAN-000180", at=FT + 1),
        lambda st: _patched(st, "SCAN-000180", at=FT + 12, started=FT + 3, finished=FT + 9),
    ]
    for order in itertools.permutations(records):
        st = OpsWallState()
        for apply in order:
            apply(st)
        row = _sec(st)
        assert [f["id"] for f in row["findings"]["newest"]] == ["SCAN-000180"]
        assert [(r["lane"], r["label"]) for r in row["runs"]] == [("security-agent", "Patched in 11s"),
                                                                  ("external", f"{COMMIT} in 6s")]
        medians = _medians(st, SECURITY)
        assert (medians["medianTimeToDetect"], medians["medianTimeToRemediate"]) == (
            pytest.approx(12.0), pytest.approx(9.0))


def test_a_record_written_twice_keeps_its_first_kafka_timestamp_and_the_scan_its_first_fields():
    st = OpsWallState()
    _scan(st, "SCAN-000181", repository="payments")
    _critical(st, "SCAN-000181", at=FT + 1)
    _critical(st, "SCAN-000181", at=FT + 30)  # lab 6.1 ran again
    _dismissed(st, "SCAN-000181", at=FT + 9)
    _dismissed(st, "SCAN-000181", at=FT + 40, reason="Archived.")  # an aborted transaction's replay
    [run] = _sec(st)["runs"]
    assert (run["start"], run["end"]) == (pytest.approx(_tpos(FT + 1)), pytest.approx(_tpos(FT + 9)))
    assert (run["repository"], run["reason"]) == ("payments", "Archived.")  # the newer decision's words


def test_a_field_a_record_leaves_empty_waits_for_a_record_that_carries_it():
    # One rule for a ticket's fields and a finding's (the code review's M1): None or "" is no
    # value, so a later record that copies the field fills it in; a CVSS of 0.0 is a score.
    st = OpsWallState()
    st.apply_ticket({**_fields("ZD-48216", TK), "subject": ""})
    _verdict(st, "ZD-48216", at=TK + 4)  # ticket_verdicts copies the subject
    assert _row(st)["tickets"]["newest"][0]["subject"] == "Subject of ZD-48216"
    st.apply_finding({**_scan_fields("SCAN-000182"), "repository": ""})
    _critical(st, "SCAN-000182", at=FT + 1)  # critical_cves copies the repository
    st.apply_finding({**_scan_fields("SCAN-000183", t=FT + 2), "cvss_score": 0.0})
    newest = {f["id"]: f for f in _sec(st)["findings"]["newest"]}
    assert newest["SCAN-000182"]["repository"] == "checkout"
    assert (newest["SCAN-000183"]["cvssScore"], newest["SCAN-000183"]["critical"]) == (0.0, False)


def test_trim_drops_the_findings_older_than_the_history_plus_the_margin():
    st = OpsWallState()
    _cve_story(st, "OLD", NOW - 680, action="DISMISS", truth="DISMISS", decided_after=19)  # last at NOW - 661
    _cve_story(st, "KEPT", NOW - 650)
    st.trim(NOW)  # keeps the last 600 + 60 s
    row = _sec(st, now=NOW - 100)
    assert [f["id"] for f in row["findings"]["newest"]] == ["KEPT"]
    assert row["findings"]["scanned"] == 1


def test_trim_keeps_a_ticket_or_a_finding_while_the_last_thing_that_happened_to_it_is_recent():
    # Each is 700 s old; trim keeps the last 660 s, and what kept each one happened 659 s ago.
    st = OpsWallState()
    _arrive(st, "ARRIVED", at=NOW - 659, t=NOW - 700)                                    # its support_tickets record
    _story(st, "CLASSIFIED", NOW - 700, truth="LOW", verdict="LOW", verdict_after=41)     # the verdict
    _story(st, "ANSWERED", NOW - 700, verdict="HIGH", verdict_after=4, answer_after=41)   # the responder's action
    _story(st, "DROPPED", NOW - 700, verdict="HIGH", verdict_after=4, answer_after=39)
    _scan(st, "ROUTED", t=NOW - 700)
    _critical(st, "ROUTED", at=NOW - 659, t=NOW - 700)                                   # lab 6.1's record
    _cve_story(st, "DECIDED", NOW - 700, truth="DISMISS", action="DISMISS", decided_after=41)  # lab 6.4's
    _cve_story(st, "PATCHED", NOW - 700, action="PATCH", decided_after=30, finished_after=41)  # the patch's finish
    _cve_story(st, "GONE", NOW - 700, action="PATCH", decided_after=39, finished_after=35)
    st.trim(NOW)
    assert {t["id"] for t in _row(st, now=NOW - 100)["tickets"]["newest"]} == {"ARRIVED", "CLASSIFIED", "ANSWERED"}
    assert {f["id"] for f in _sec(st, now=NOW - 100)["findings"]["newest"]} == {"ROUTED", "DECIDED", "PATCHED"}


def test_a_run_that_ended_before_the_timeline_is_left_out_and_one_open_since_before_it_starts_at_its_edge():
    st = OpsWallState()
    _critical(st, "SCAN-000190", at=NOW - 140, t=NOW - 141)
    _dismissed(st, "SCAN-000190", at=NOW - 121, t=NOW - 141)
    _critical(st, "SCAN-000191", at=NOW - 130, t=NOW - 131)
    _dismissed(st, "SCAN-000191", at=NOW - 100, t=NOW - 131)
    [run] = _sec(st)["runs"]
    assert (run["findingId"], run["start"], run["end"]) == ("SCAN-000191", 0.0, pytest.approx(20.0))


def test_the_critical_line_is_lab_6_1s_rule():
    import re
    from pathlib import Path

    from scripts.opswall.state import CRITICAL_CVSS

    sql = (Path(__file__).resolve().parents[1] / "sql/code-security/04_insert_critical_cves.sql").read_text()
    (score,) = re.findall(r"`cvss_score` >= ([\d.]+)", sql)
    assert CRITICAL_CVSS == float(score)


def test_the_security_row_leaves_the_three_service_rows_as_they_were():
    def services(st):
        _phase4_payments(st)
        _story(st, "ZD-48215", NOW - 100, verdict="HIGH", verdict_after=4, answer_after=10)
        _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.3", "3.4.2")
        return st

    before = services(OpsWallState()).snapshot(now=NOW)
    st = services(OpsWallState())
    _cve_story(st, "SCAN-000200", NOW - 90, action="PATCH", decided_after=12, finished_after=9)
    _cve_story(st, "SCAN-000201", NOW - 40)
    after = st.snapshot(now=NOW)
    assert after["services"][:3] == before["services"][:3]
    assert after["score"]["rows"][:3] == before["score"]["rows"][:3]  # only the security row's medians move
    rest = ("services", "score")
    assert {k: v for k, v in after.items() if k not in rest} == {k: v for k, v in before.items() if k not in rest}


def test_checkouts_new_fields_leave_the_security_row_and_the_service_rows_as_they_were():
    # checkout's issue 13: the ticket runs' tones and tracks, and the shared track rule, change
    # nothing in the other three rows.
    def others(st):
        return [s for s in st.snapshot(now=NOW)["services"] if s["row"] != "tickets"]

    def rows(st):
        _phase4_payments(st)
        _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.3", "3.4.2")
        _cve_story(st, "SCAN-000200", NOW - 90, action="PATCH", decided_after=12, finished_after=9)
        _closed(st, "A", NOW - 60, NOW - 40)
        _closed(st, "B", NOW - 50, NOW - 45)  # split on track 1
        return st

    before = others(rows(OpsWallState()))
    st = rows(OpsWallState())
    _ran_in(st, CLASSIFIER, "ZD-48215", NOW - 60, NOW - 40)
    _ran_in(st, CLASSIFIER, "ZD-48216", NOW - 50, NOW - 45)
    _ran_in(st, RESPONDER, "ZD-48217", NOW - 30, NOW - 20)
    assert _ticket_tracks(_row(st), CLASSIFIER)["ZD-48216"] == (1, True)
    assert others(st) == before


# --- the answer key: one topic for every use case (D-076) ---------------------------------


def test_each_answer_key_record_reaches_its_incident_ticket_or_finding_by_its_service_name():
    # An incident id and a ServiceNow ticket id can be the same string (both start with INC), so
    # the wall looks a trace_id up only within its service: here they are two anomalies.
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40, incident_type="UPSTREAM_DROP", iid="INC0041872")
    _ticket(st, "INC0041872", TK, source=SN)
    _truth(st, "INC0041872")
    _verdict(st, "INC0041872", at=TK + 4)
    _scan(st, "SCAN-000001")
    _cve_truth(st, "SCAN-000001", "DISMISS")
    _dismissed(st, "SCAN-000001", at=FT + 8)
    payments = _svc(st, "payments")
    [gt] = payments["groundTruth"]
    assert (gt["incidentId"], gt["type"], gt["metric"], gt["open"]) == ("INC0041872", "UPSTREAM_DROP", "traffic", False)
    assert _svc(st, "web-gateway")["groundTruth"] == []
    # the ticket is truly HIGH, so its verdict is timed, and so is the decision on the finding
    assert _medians(st, "checkout")["medianTimeToDetect"] == pytest.approx(4.0)
    assert _medians(st, SECURITY)["medianTimeToDetect"] == pytest.approx(8.0)


# --- a reset deletes decisions: the four decision tables are upsert tables (D-076) ------------


def test_a_deleted_decision_reopens_its_block_and_the_replay_closes_it_like_a_first_one():
    """`uv run reset` tombstones payments_decisions' keys, (window_end, service_name). The wall
    forgets the decision, so its block, the tile and the incident go back to waiting; the replayed
    decision then closes the block at its own write time, not the deleted one's (D-063's first
    write time is kept only between two live records)."""
    st = OpsWallState()
    _incident(st, "payments", T0, T0 + 40)
    _health(st, "payments", T0 + 10, lat="HIGH")  # detected at T0 + 16
    _health(st, "payments", T0 + 20)
    _decide(st, "payments", T0 + 10, at=T0 + 24)
    _deployment(st, "payments", T0 + 25, "ROLLBACK", "2.9.4", "2.9.5")  # ops-sim's, on the right answer
    s = _svc(st, "payments", T0 + 30)
    [block] = s["blocks"]
    assert (block["open"], block["end"], s["status"]) == (False, pytest.approx(_pos(T0 + 24, T0 + 30)), "remediated")
    assert s["groundTruth"][0]["verdict"] == "answered"
    assert _medians(st, "payments", T0 + 30)["medianTimeToRemediate"] == pytest.approx(24)

    st.delete_decision({"window_end": _dt(T0 + 10), "service_name": "payments"})  # a decoded key
    s = _svc(st, "payments", T0 + 30)
    [block] = s["blocks"]
    assert (block["open"], block["action"], block["decisionCount"], s["status"]) == (True, None, 0, "anomaly")
    assert s["groundTruth"][0]["verdict"] == "pending"
    assert _medians(st, "payments", T0 + 30)["medianTimeToRemediate"] is None

    _decide(st, "payments", T0 + 10, at=T0 + 45, action="OBSERVE", target=None)  # the replay
    s = _svc(st, "payments", T0 + 50)
    [block] = s["blocks"]
    assert (block["open"], block["action"], block["end"]) == (False, "OBSERVE", pytest.approx(_pos(T0 + 45, T0 + 50)))
    assert s["groundTruth"][0]["timeToAnswer"] == pytest.approx(45 - 16)


def test_a_second_decision_on_a_window_replaces_the_first_whichever_agent_wrote_it():
    """The table's key is (window_end, service_name), so an older lab 4.3 still running and
    answering a window after the health agent replaces its answer there, as on the wall: one
    decision, the newer content, the first write time."""
    st = OpsWallState()
    _health(st, "payments", T0 + 10, lat="HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 24)
    _decide(st, "payments", T0 + 10, at=T0 + 30, action="OBSERVE", target=None)
    [block] = _svc(st, "payments", T0 + 40)["blocks"]
    assert (block["decisionCount"], block["action"]) == (1, "OBSERVE")
    assert block["end"] == pytest.approx(_pos(T0 + 24, T0 + 40))


def test_deleting_one_windows_decision_leaves_the_others_and_the_other_services():
    st = OpsWallState()
    for k in (1, 2):
        _health(st, "payments", T0 + 10 * k, lat="HIGH")
        _decide(st, "payments", T0 + 10 * k, at=T0 + 10 * k + 14)
    _error_rate(st, T0 + 10, status="HIGH")
    _decide(st, "web-gateway", T0 + 10, at=T0 + 24, trigger="ERROR_RATE_HIGH", target="3.4.3")
    st.delete_decision({"window_end": _dt(T0 + 10), "service_name": "payments"})
    [block] = _svc(st, "payments", T0 + 40)["blocks"]
    assert (block["open"], block["decisionCount"]) == (False, 1)  # closed by the second window's decision
    assert block["end"] == pytest.approx(_pos(T0 + 34, T0 + 40))
    assert _svc(st, "web-gateway", T0 + 40)["blocks"][0]["open"] is False


def test_a_deleted_ticket_answer_reopens_the_responder_run_and_the_replay_counts_like_a_first_one():
    """checkout_decisions' key is (event_time, ticket_id): the ticket forgets the responder's answer
    and keeps the rest, so the responder's run is open again until the replay's answer, which is
    timed from its own write."""
    st = OpsWallState()
    _story(st, "ZD-48215", TK, verdict="HIGH", verdict_after=5, answer_after=11)
    row = _row(st, now=TK + 20)
    assert [r["label"] for r in row["runs"]] == ["High in 4s", "Scale out in 6s"]  # support_tickets' at TK + 1
    assert _medians(st, "checkout", TK + 20)["medianTimeToRemediate"] == pytest.approx(11.0)

    st.delete_ticket_decision({"event_time": _dt(TK), "ticket_id": "ZD-48215"})  # a decoded key
    row = _row(st, now=TK + 20)
    classifier, responder = row["runs"]
    assert classifier["label"] == "High in 4s" and [t["id"] for t in row["tickets"]["newest"]] == ["ZD-48215"]
    assert (responder["open"], responder["label"], responder["reason"]) == (True, "Working 15s", None)
    assert row["openTickets"] == 1
    medians = _medians(st, "checkout", TK + 20)
    assert (medians["medianTimeToDetect"], medians["medianTimeToRemediate"]) == (pytest.approx(5.0), None)
    assert _row(st, now=TK + 36)["runs"][1]["label"] == "No answer"  # 30 s after the verdict

    _respond(st, "ZD-48215", at=TK + 40, action="ROLLBACK", reason="A release went out.")  # the replay
    responder = _row(st, now=TK + 50)["runs"][1]
    assert (responder["open"], responder["label"], responder["reason"]) == (False, "Roll back in 35s",
                                                                            "A release went out.")
    assert _medians(st, "checkout", TK + 50)["medianTimeToRemediate"] == pytest.approx(40.0)


def test_a_deleted_patch_decision_reopens_our_run_drops_the_external_bar_and_the_replay_counts_afresh():
    """code_security_decisions' key is (event_time, finding_id): the finding forgets the decision and all
    it brought (the patch's status, commit, times and reply), and keeps its scan, its routing and
    its answer key."""
    st = OpsWallState()
    _scan(st, "SCAN-000180")
    _cve_truth(st, "SCAN-000180", "PATCH")
    _critical(st, "SCAN-000180", at=FT + 1)
    _patched(st, "SCAN-000180", at=FT + 12, started=FT + 3, finished=FT + 9)
    assert [r["label"] for r in _sec(st, now=FT + 20)["runs"]] == ["Patched in 11s", f"{COMMIT} in 6s"]

    st.delete_patch_decision({"event_time": _dt(FT), "finding_id": "SCAN-000180"})  # a decoded key
    row = _sec(st, now=FT + 20)
    [ours] = row["runs"]  # the external bar is gone with the patch it came from
    assert (ours["open"], ours["label"], ours["commit"]) == (True, "Working 19s", None)
    assert (row["status"], row["openCriticals"]) == ("working", 1)
    assert _medians(st, SECURITY, FT + 20) == NO_MEDIANS  # waiting again, within its 60 s
    assert [f["id"] for f in row["findings"]["newest"]] == ["SCAN-000180"]

    _patched(st, "SCAN-000180", at=FT + 30, started=FT + 20, finished=FT + 27)  # the replay
    row = _sec(st, now=FT + 40)
    assert [r["label"] for r in row["runs"]] == ["Patched in 29s", f"{COMMIT} in 7s"]
    assert _medians(st, SECURITY, FT + 40)["medianTimeToDetect"] == pytest.approx(30.0)


def test_a_tombstone_for_a_decision_the_wall_never_had_changes_nothing():
    """The wall reads ~10 minutes back, so a reset tombstones keys whose records it never read."""
    st = OpsWallState()
    _story(st, "ZD-48215", TK, verdict="HIGH", verdict_after=5)
    before = st.snapshot(now=NOW)
    st.delete_decision({"window_end": _dt(T0), "service_name": "payments"})
    st.delete_decision({"window_end": _dt(T0), "service_name": "not-a-real-service"})
    st.delete_decision({"service_name": "payments"})  # no window_end
    st.delete_ticket_decision({"event_time": _dt(TK), "ticket_id": "ZD-00000"})
    st.delete_patch_decision({"event_time": _dt(FT), "finding_id": "SCAN-999999"})
    assert st.snapshot(now=NOW) == before


# --- the score: progress's running counts per use case (D-076) -------------------------------


def _progress(st, service, anomalies, correct=0, wrong_action=0, false_alarms=0):
    """One progress record as the decoder hands it over: every column ('value.fields-include' =
    'all'), the counts INT NOT NULL."""
    st.apply_progress({"service_name": service, "anomalies": anomalies, "correct": correct,
                       "wrong_action": wrong_action, "false_alarms": false_alarms})


def _score(st, now=NOW):
    return st.snapshot(now=now)["score"]


ZEROS = {"anomalies": 0, "correct": 0, "wrongAction": 0, "falseAlarms": 0}


def test_the_score_has_a_row_per_use_case_in_order_with_its_name_and_zeros_before_any_record():
    st = OpsWallState()
    snap = st.snapshot(now=NOW)
    score = snap["score"]
    assert score["rows"] == [{"name": name, **ZEROS, **NO_MEDIANS}
                             for name in ("web-gateway", "payments", "checkout", "Code security incidents")]
    assert score["total"] == {**ZEROS, **NO_MEDIANS}
    # The rows' own names: the page holds none (D-068), and code-security is the security row.
    assert {r["name"] for r in score["rows"]} == {s["name"] for s in snap["services"]}


def test_a_progress_record_sets_its_use_cases_counts_and_the_latest_record_wins():
    st = OpsWallState()
    _progress(st, "web-gateway", 212, 209, 1, 0)
    _progress(st, "code-security", 7, 5, 1, 2)
    _progress(st, "web-gateway", 213, 210, 1, 0)  # the INSERT rewrote the row: no first record kept
    rows = {r["name"]: r for r in _score(st)["rows"]}
    assert rows["web-gateway"] == {"name": "web-gateway", "anomalies": 213, "correct": 210, "wrongAction": 1,
                                   "falseAlarms": 0, **NO_MEDIANS}
    assert rows["Code security incidents"] == {"name": "Code security incidents", "anomalies": 7, "correct": 5,
                                               "wrongAction": 1, "falseAlarms": 2, **NO_MEDIANS}
    assert (rows["payments"], rows["checkout"]) == ({"name": "payments", **ZEROS, **NO_MEDIANS},
                                                    {"name": "checkout", **ZEROS, **NO_MEDIANS})
    _progress(st, "web-gateway", 213)  # a reset's tombstones took the decisions back out
    assert _score(st)["rows"][0] == {"name": "web-gateway", **ZEROS, "anomalies": 213, **NO_MEDIANS}


def test_the_total_adds_up_the_four_rows():
    st = OpsWallState()
    _progress(st, "web-gateway", 212, 209, 1, 0)
    _progress(st, "payments", 40, 36, 3, 4)
    _progress(st, "checkout", 25, 24, 1, 2)
    _progress(st, "code-security", 7, 5, 1, 2)
    assert _score(st)["total"] == {"anomalies": 284, "correct": 274, "wrongAction": 6, "falseAlarms": 8,
                                   **NO_MEDIANS}


def test_a_progress_tombstone_zeroes_its_use_case_and_a_later_record_counts_again():
    st = OpsWallState()
    _progress(st, "payments", 40, 36, 3, 4)
    _progress(st, "checkout", 25, 24, 1, 2)
    st.delete_progress({"service_name": "payments"})  # a decoded key
    score = _score(st)
    assert score["rows"][1] == {"name": "payments", **ZEROS, **NO_MEDIANS}
    assert score["rows"][2]["anomalies"] == 25 and score["total"]["anomalies"] == 25
    _progress(st, "payments", 1, 1)
    assert _score(st)["rows"][1] == {"name": "payments", "anomalies": 1, "correct": 1, "wrongAction": 0,
                                     "falseAlarms": 0, **NO_MEDIANS}


def test_progress_for_no_use_case_of_the_table_changes_nothing():
    st = OpsWallState()
    _progress(st, "checkout", 25, 24, 1, 2)
    before = st.snapshot(now=NOW)
    _progress(st, "not-a-real-service", 9, 9)
    st.apply_progress({"anomalies": 9})  # no service_name
    st.delete_progress({"service_name": "not-a-real-service"})
    st.delete_progress({})
    assert st.snapshot(now=NOW) == before


def test_trim_leaves_the_score_alone_and_the_score_leaves_the_rows_alone():
    # A running total over everything in the topics, not the last 10 minutes: trim never drops it.
    st = OpsWallState()
    rows_before = st.snapshot(now=NOW)["services"]
    _progress(st, "web-gateway", 212, 209, 1, 0)
    assert st.snapshot(now=NOW)["services"] == rows_before  # progress reaches the score alone
    st.trim(NOW + HISTORY_SECONDS * 10)
    assert _score(st, now=NOW + HISTORY_SECONDS * 10)["rows"][0]["anomalies"] == 212


# --- the hackathon view's metric rows (D-090) --------------------------------------------------
# The wall's default: no intermediate tables, so no blocks, and nothing drawn from answer_key, so no
# incident boxes; a decision mark per web_gateway_decisions or payments_decisions record instead,
# and a neutral status.

NEUTRAL = ("neutral", "Watching")


def _status(row: dict) -> tuple[str, str]:
    return row["status"], row["statusText"]


def test_the_snapshot_says_its_view_the_hackathon_view_unless_demo():
    assert _hackathon().snapshot(now=NOW)["view"] == "hackathon"
    assert OpsWallState().snapshot(now=NOW)["view"] == "demo"


def test_the_snapshot_shows_the_diagram_on_the_presenters_wall_only():
    # docs/data-flow.html draws the reference pipeline: only the presenter's wall shows it
    # (`ops-wall --presenter` and its password), in either view (D-104).
    assert _hackathon().snapshot(now=NOW)["diagram"] is False
    assert OpsWallState().snapshot(now=NOW)["diagram"] is False
    assert _hackathon(diagram=True).snapshot(now=NOW)["diagram"] is True
    assert OpsWallState(diagram=True).snapshot(now=NOW)["diagram"] is True


def test_a_hackathon_metric_row_keeps_its_charts_samples_deploys_version_and_releases():
    st = _hackathon()
    for service in ("web-gateway", "payments"):
        _sample(st, service, NOW - 2)
    _deployment(st, "web-gateway", T0, "DEPLOY", "2.9.5", "2.9.4")
    _deployment(st, "web-gateway", T0 + 30, "ROLLBACK", "2.9.4", "2.9.5")
    snap = st.snapshot(now=NOW)
    assert snap["errorThresholdPct"] == ERROR_RATE_THRESHOLD_PCT  # web-gateway's 25 % line: the teams are told it
    wg, pay = _svc(st, "web-gateway"), _svc(st, "payments")
    assert (wg["row"], wg["charts"]) == ("releases", ["errors"])
    assert wg["metrics"] == [{"t": CHART_SECONDS - 2, "traffic": 50, "latency": 35.0, "errorPct": 0.0}]
    assert [(d["kind"], d["t"]) for d in wg["deploys"]] == [("DEPLOY", _pos(T0)), ("ROLLBACK", _pos(T0 + 30))]
    assert wg["version"] == "2.9.4"
    assert [(r["version"], r["rolledBackAfterText"]) for r in wg["releases"]["newest"]] == [("2.9.5", "30s")]
    # payments is no windows row here: its charts and its raw records
    assert (pay["row"], pay["charts"]) == ("metrics", ["latency", "traffic"])
    assert pay["metrics"] == [{"t": CHART_SECONDS - 2, "traffic": 50, "latency": 35.0}]
    assert "records" not in wg
    for row in (wg, pay):
        assert not {"blocks", "groundTruth", "windows", "windowSeconds"} & set(row), row["name"]


def test_a_hackathon_metrics_row_lists_every_5th_seconds_record_and_counts_them_all():
    # Payments' "Metrics" list in place of its windows (D-090): the service_metrics records of the
    # seconds that are multiples of 5, as the topic holds them, newest first, none from after now; the
    # count covers every record of the last 10 minutes.
    every, listed = wall.RECORD_EVERY_SECONDS, wall.RECORDS_LISTED
    st = _hackathon()
    _sample(st, "payments", NOW - HISTORY_SECONDS - 5)  # older than the last 10 minutes: not counted
    seconds = [NOW - 60 + k for k in range(60)]  # NOW is a multiple of 10
    for t in seconds:
        _sample(st, "payments", t, traffic=int(t - NOW) + 100, latency=30.25)
    _sample(st, "payments", NOW + 5)  # not yet: after the snapshot's now
    records = _svc(st, "payments")["records"]
    assert records["count"] == len(seconds)
    newest = records["newest"]
    assert [m["eventTime"] for m in newest] == [NOW - every * k for k in range(1, listed + 1)]
    assert len({m["key"] for m in newest}) == listed
    assert newest[0]["record"] == {"event_time": NOW - every, "service_name": "payments",
                                   "traffic_count": 100 - every, "latency_ms": 30.25, "error_count": 0}


def test_a_hackathon_metric_row_draws_nothing_from_the_answer_key_or_a_flagged_window():
    # Its consumer reads no service_health or service_error_rate; were a row to come, it draws nothing.
    st = _hackathon()
    _incident(st, "payments", T0)  # still open
    _incident(st, "web-gateway", T0, T0 + 40, incident_type="BAD_DEPLOY_ERRORS", iid="INC0002")
    for w in (T0 + 10, T0 + 20):
        _health(st, "payments", w, lat="HIGH")
        _error_rate(st, w, status="HIGH")
    for name in ("web-gateway", "payments"):
        row = _svc(st, name)
        assert not {"blocks", "groundTruth"} & set(row), name
        assert row["decisions"] == [], name
        assert _status(row) == NEUTRAL, name  # never "Anomaly detected", never "Healthy"


def test_a_hackathon_metric_row_marks_each_decision_at_its_window_end():
    st = _hackathon()
    _decide(st, "web-gateway", T0 + 20, at=T0 + 34, trigger="ERROR_RATE_HIGH", target="2.9.4")
    _decide(st, "payments", T0 + 30, at=T0 + 44, action="INVESTIGATE_UPSTREAM", trigger="TRAFFIC_LOW",
            target="bank-gateway")
    _decide(st, "payments", T0 + 10, at=T0 + 24, action="OBSERVE", target=None)
    _decide(st, "payments", NOW - CHART_SECONDS - 10, at=NOW - CHART_SECONDS - 4)  # off the chart
    assert _svc(st, "web-gateway")["decisions"] == [{
        "key": f"DEC@{round((T0 + 20) * 1000)}", "t": _pos(T0 + 20), "action": "ROLLBACK", "target": "2.9.4",
        "reason": "because"}]
    marks = _svc(st, "payments")["decisions"]  # by window
    assert [(d["t"], d["action"], d["target"]) for d in marks] == [
        (_pos(T0 + 10), "OBSERVE", None),
        (_pos(T0 + 30), "INVESTIGATE_UPSTREAM", "bank-gateway")]
    # one per window, the table's key: a second record for it replaces the mark
    _decide(st, "payments", T0 + 10, at=T0 + 50, action="ROLLBACK", target="1.2.3")
    assert [d["action"] for d in _svc(st, "payments")["decisions"]] == ["ROLLBACK", "INVESTIGATE_UPSTREAM"]


def test_a_tombstone_takes_its_decision_mark_and_its_status_off_the_hackathon_row():
    # payments: a ROLLBACK decision sets no status by itself (D-102), an INVESTIGATE_UPSTREAM does
    st = _hackathon()
    _decide(st, "payments", T0 + 10, at=T0 + 24, action="OBSERVE", trigger="TRAFFIC_LOW", target=None)
    _decide(st, "payments", T0 + 20, at=T0 + 34, action="INVESTIGATE_UPSTREAM", trigger="TRAFFIC_LOW", target=None)
    assert _status(_svc(st, "payments")) == ("remediated", "Traced to upstream")
    st.delete_decision({"service_name": "payments", "window_end": _dt(T0 + 20)})  # a decoded key
    row = _svc(st, "payments")
    assert [d["t"] for d in row["decisions"]] == [_pos(T0 + 10)]
    assert _status(row) == NEUTRAL


@pytest.mark.parametrize(("service", "action", "trigger", "target", "text"), [
    ("web-gateway", "ROLLBACK", "ERROR_RATE_HIGH", "2.9.4", "Rolled back to v2.9.4"),
    ("payments", "INVESTIGATE_UPSTREAM", "TRAFFIC_LOW", "bank-gateway", "Traced to upstream"),
])
def test_a_hackathon_metric_rows_status_is_its_latest_fix_for_two_minutes_then_neutral(
        service, action, trigger, target, text):
    st = _hackathon()
    assert _status(_svc(st, service)) == NEUTRAL
    written = T0 + 14
    _decide(st, service, T0, at=written, action=action, trigger=trigger, target=target)
    if action == "ROLLBACK":  # the platform's rollback, which the status follows (D-102)
        _deployment(st, service, written, "ROLLBACK", target, "2.9.5")
    assert _status(_svc(st, service, now=written + 120)) == ("remediated", text)
    assert _status(_svc(st, service, now=written + 121)) == NEUTRAL


def test_a_rollback_decision_with_no_rollback_record_leaves_a_hackathon_row_neutral():
    """D-102: a team's ROLLBACK on a network fault does nothing on the platform: no record, no
    "Rolled back". Its decision mark is drawn as before."""
    st = _hackathon()
    _deployment(st, "web-gateway", T0, "DEPLOY", "3.4.4", "3.4.3")
    _decide(st, "web-gateway", T0 + 10, at=T0 + 24, trigger="ERROR_RATE_HIGH", target="3.4.3")
    row = _svc(st, "web-gateway")
    assert _status(row) == NEUTRAL
    assert [d["action"] for d in row["decisions"]] == ["ROLLBACK"]


def test_an_observe_leaves_a_hackathon_metric_row_neutral_and_the_latest_fix_wins():
    st = _hackathon()
    _decide(st, "payments", T0, at=T0 + 14, action="OBSERVE", trigger="TRAFFIC_LOW", target=None)
    assert _status(_svc(st, "payments")) == NEUTRAL
    _decide(st, "payments", T0 + 10, at=T0 + 24, action="ROLLBACK", target="1.2.3")
    _decide(st, "payments", T0 + 20, at=T0 + 34, action="INVESTIGATE_UPSTREAM", trigger="TRAFFIC_LOW")
    _decide(st, "payments", T0 + 30, at=T0 + 44, action="OBSERVE", trigger="TRAFFIC_LOW", target=None)
    assert _status(_svc(st, "payments")) == ("remediated", "Traced to upstream")  # an OBSERVE is no fix


# --- the hackathon view's checkout and security rows, and its timing (D-090) --------------------
# No ticket_verdicts or critical_cves: checkout has one Decisions lane, and the security row our agent's
# bar from the finding itself. A bar is drawn once its decision lands, so neither row has an open run.
# The score has no time to detect, and a metric service's time to remediate follows progress's match.


def test_a_hackathon_checkout_row_keeps_its_list_and_marks_and_has_one_decisions_lane():
    st, demo = _hackathon(), OpsWallState()
    for s in (st, demo):
        _ticket(s, "ZD-48201", NOW - 30)
        _ticket(s, "INC0041872", NOW - 20, priority="P3", source=SN)
    row = _row(st)
    assert set(row) == {"name", "row", "status", "statusText", "sources", "tickets", "marks", "runs", "lanes"}
    assert {k: row[k] for k in ("row", "sources", "tickets", "marks")} == {
        k: _row(demo)[k] for k in ("row", "sources", "tickets", "marks")}
    assert row["tickets"]["received"] == 2 and len(row["marks"]) == 2
    assert row["lanes"] == [{"key": "decisions", "name": "Decisions", "working": False, "state": None}]
    assert _status(row) == NEUTRAL  # no "Agents on tickets", and never "Healthy": the wall can't know
    assert row["runs"] == []


def test_a_decision_bar_runs_from_the_tickets_arrival_to_the_decisions_kafka_timestamp_once_it_lands():
    st = _hackathon()
    _arrive(st, "ZD-48215", at=TK + 1)
    _truth(st, "ZD-48215")
    for now in (TK + 5, TK + 45):  # while it waits, and past the demo view's 30 s: no open bar, no "No answer"
        assert _row(st, now=now)["runs"] == []
    _respond(st, "ZD-48215", at=TK + 11)
    assert _row(st)["runs"] == [{
        "key": "decisions@ZD-48215", "lane": "decisions", "ticketId": "ZD-48215", "priority": "P1",
        "subject": "Subject of ZD-48215", "start": pytest.approx(_tpos(TK + 1)), "end": pytest.approx(_tpos(TK + 11)),
        "open": False, "label": "Scale out in 10s", "outcome": "Scale out",
        "reason": "Checkout times out under the sale.", "tone": "good", "track": 0, "split": False,
    }]


def test_every_ticket_decision_is_a_bar_in_the_one_lane_whatever_the_priority_and_no_verdict_draws_one():
    st = _hackathon()
    for k, (tid, priority) in enumerate((("A", "P1"), ("B", "P2"), ("C", "P3"))):
        _arrive(st, tid, at=TK + 20 * k, priority=priority)
        _verdict(st, tid, at=TK + 20 * k + 3, priority=priority)  # were a verdict to come, nothing draws it here
    assert _row(st)["runs"] == []
    for k, tid in enumerate("ABC"):
        _respond(st, tid, at=TK + 20 * k + 9)
    assert [(r["lane"], r["ticketId"], r["label"], r["track"], r["split"]) for r in _row(st)["runs"]] == [
        ("decisions", tid, "Scale out in 9s", 0, False) for tid in "ABC"]


def test_without_its_ticket_a_decision_bar_starts_at_the_decisions_event_time():
    st = _hackathon()
    _respond(st, "ZD-48215", at=TK + 9)  # the wall holds no support_tickets record for it
    row = _row(st)
    [run] = row["runs"]
    assert (run["start"], run["end"], run["label"]) == (
        pytest.approx(_tpos(TK)), pytest.approx(_tpos(TK + 9)), "Scale out in 9s")
    assert row["tickets"]["newest"] == []  # nothing to list it by


@pytest.mark.parametrize(("action", "label", "tone"), [
    ("SCALE_OUT", "Scale out in 6s", "good"),             # the right action
    ("ROLLBACK", "Roll back in 6s", "good"),              # the wrong one: no colour for right or wrong
    ("INVESTIGATE_UPSTREAM", "Investigate upstream in 6s", "good"),
    (FAILED, "Invalid in 6s", "bad"),
    (ANY_WORD, "Invalid in 6s", "bad"),  # D-093: a team's own INSERT may write anything
])
def test_a_decision_bar_reads_and_tones_as_the_responders_did(action, label, tone):
    st = _hackathon()
    _arrive(st, "ZD-48215", at=TK + 1)
    _truth(st, "ZD-48215", action="SCALE_OUT")
    _respond(st, "ZD-48215", at=TK + 7, action=action)
    [run] = _row(st)["runs"]
    assert (run["label"], run["tone"]) == (label, tone)


def test_two_decision_bars_that_overlap_are_split():
    st = _hackathon()
    _arrive(st, "A", at=TK + 1)
    _arrive(st, "B", at=TK + 4)
    _respond(st, "A", at=TK + 10)
    _respond(st, "B", at=TK + 12)
    assert _ticket_tracks(_row(st), "decisions") == {"A": (0, True), "B": (1, True)}


def test_a_hackathon_security_row_keeps_its_list_and_marks_and_draws_no_open_run():
    st, demo = _hackathon(), OpsWallState()
    for s in (st, demo):
        _scan(s, "SCAN-000123")                         # critical
        _scan(s, "SCAN-000124", t=FT + 5, score=7.5)    # not
        _scan(s, "SCAN-000125", t=FT + 8)               # the first one's CVE reported again
        _cve_truth(s, "SCAN-000123")
        _cve_truth(s, "SCAN-000125")
    _critical(st, "SCAN-000123", at=FT + 1)  # were lab 6.1's record to come, it opens nothing here
    row = _sec(st, now=FT + 70)  # past the demo view's 60 s: no "No answer" either
    assert set(row) == {"name", "row", "status", "statusText", "findings", "marks", "runs", "lanes"}
    assert {k: row[k] for k in ("row", "findings", "marks")} == {
        k: _sec(demo, now=FT + 70)[k] for k in ("row", "findings", "marks")}
    assert row["findings"]["scanned"] == 3 and len(row["marks"]) == 3
    assert row["runs"] == []
    assert _status(row) == NEUTRAL  # no "Agent on critical CVE", and never "Healthy"
    assert row["lanes"] == [
        {"key": "security-agent", "name": "Security agent", "working": False, "state": None},
        {"key": "external", "name": "External agent", "detail": "LangGraph · A2A", "working": False, "state": None}]


def test_a_hackathon_security_agent_bar_runs_from_the_finding_to_its_patch_decision_once_it_lands():
    st = _hackathon()
    _scan(st, "SCAN-000123")
    _critical(st, "SCAN-000123", at=FT + 0.6)  # were it to come, the bar still starts at the finding
    assert _sec(st, now=FT + 10)["runs"] == []
    _patched(st, "SCAN-000123", at=FT + 12.4, started=FT + 3.1, finished=FT + 9.1)
    security, external = _sec(st)["runs"]
    assert (security["lane"], security["start"], security["end"], security["open"]) == (
        "security-agent", pytest.approx(_tpos(FT)), pytest.approx(_tpos(FT + 12.4)), False)
    assert (security["label"], security["tone"], security["outcomeText"]) == (
        "Patched in 12s", "good", f"Action: Patch. Commit {COMMIT}.")
    assert (security["waitFrom"], security["waitTo"]) == (
        pytest.approx(_tpos(FT + 3.1)), pytest.approx(_tpos(FT + 9.1)))
    # the external lane as in the demo view: the patch's start to its finish, on our run's track
    assert (external["lane"], external["start"], external["end"], external["label"], external["track"]) == (
        "external", pytest.approx(_tpos(FT + 3.1)), pytest.approx(_tpos(FT + 9.1)), f"{COMMIT} in 6s", 0)


@pytest.mark.parametrize(("decision", "label", "tone"), [
    ({"action": "DISMISS", "status": "N/A"}, "Dismissed in 8s", "muted"),
    ({"action": "PATCH", "status": "FAILED"}, "Patch agent unreachable", "bad"),
    ({"action": FAILED, "status": "N/A", "raw": A2A_ERROR}, "Patch agent unreachable", "bad"),
    ({"action": FAILED, "status": "N/A"}, "Invalid answer", "bad"),
    ({"action": ANY_WORD, "status": "N/A"}, "Invalid answer", "bad"),  # D-093
])
def test_a_hackathon_security_agent_bar_reads_as_the_demo_views(decision, label, tone):
    st = _hackathon()
    _scan(st, "SCAN-000124")
    _patch_decision(st, "SCAN-000124", at=FT + 8, **decision)
    [run] = _sec(st)["runs"]
    assert (run["lane"], run["start"], run["open"], run["label"], run["tone"]) == (
        "security-agent", pytest.approx(_tpos(FT)), False, label, tone)


def test_a_tombstone_takes_a_hackathon_bar_off_and_opens_nothing():
    st = _hackathon()
    _arrive(st, "ZD-48215", at=TK + 1)
    _respond(st, "ZD-48215", at=TK + 11)
    _scan(st, "SCAN-000123")
    _patched(st, "SCAN-000123", at=FT + 12.4, started=FT + 3.1, finished=FT + 9.1)
    st.delete_ticket_decision({"event_time": _dt(TK), "ticket_id": "ZD-48215"})  # decoded keys
    st.delete_patch_decision({"event_time": _dt(FT), "finding_id": "SCAN-000123"})
    assert _row(st)["runs"] == [] and _sec(st)["runs"] == []


def test_the_hackathon_view_has_no_time_to_detect_and_keeps_the_counts():
    st = _hackathon()
    _story(st, "A", NOW - 300, verdict="HIGH", verdict_after=4, answer_after=10)  # were a verdict to come
    _cve_story(st, "B", NOW - 200, action="PATCH", decided_after=12, finished_after=9)
    _progress(st, "checkout", 3, 2, 1, 0)
    score = _score(st)
    for r in (*score["rows"], score["total"]):
        assert (r["medianTimeToDetect"], r["medianTimeToDetectText"]) == (None, "—"), r.get("name", "Total")
    assert (_medians(st, "checkout")["medianTimeToRemediate"], _medians(st, SECURITY)["medianTimeToRemediate"]) == (
        pytest.approx(10.0), pytest.approx(9.0))
    assert {k: score["rows"][2][k] for k in ZEROS} == {"anomalies": 3, "correct": 2, "wrongAction": 1, "falseAlarms": 0}


def test_a_hackathon_metric_services_time_to_remediate_runs_to_the_decision_progress_matches():
    # Spec decision 20: the incident's start -> the Kafka timestamp of the service's decision on the
    # earliest window that overlaps [started_at, deadline), whatever its action. No block: no row flagged.
    def records(st):
        _incident(st, "payments", T0, T0 + 40)  # deadline T0 + 35
        _decide(st, "payments", T0, at=T0 + 5)                                       # its window ends at the start
        _decide(st, "payments", T0 + 20, at=T0 + 22)                                 # written first, a later window
        _decide(st, "payments", T0 + 10, at=T0 + 30, action="OBSERVE", target=None)  # the earliest window
    st, demo = _hackathon(), OpsWallState()
    records(st)
    records(demo)
    assert {k: _medians(st, "payments")[k] for k in ("medianTimeToRemediate", "medianTimeToRemediateText")} == {
        "medianTimeToRemediate": pytest.approx(30.0), "medianTimeToRemediateText": "30s"}
    assert _medians(demo, "payments") == NO_MEDIANS  # the demo view times a block's answer, and none was flagged


@pytest.mark.parametrize(("window_end", "matched"), [
    (T0, False),        # window_end > started_at fails
    (T0 + 0.5, True),
    (T0 + 44.9, True),  # its window starts at T0 + 34.9, before the deadline
    (T0 + 45, False),   # its window starts at the deadline: too late
])
def test_a_hackathon_decision_times_an_incident_whose_span_its_window_overlaps(window_end, matched):
    st = _hackathon()
    _incident(st, "payments", T0, T0 + 40)  # deadline T0 + 35
    _decide(st, "payments", window_end, at=window_end + 3)
    expected = pytest.approx(window_end + 3 - T0) if matched else None
    assert _medians(st, "payments")["medianTimeToRemediate"] == expected


def test_the_hackathon_view_times_the_incidents_that_started_in_the_last_10_minutes_each_on_its_service():
    st = _hackathon()
    _incident(st, "payments", NOW - 610, NOW - 575, iid="EDGE")  # started 10 s before the window
    _decide(st, "payments", NOW - 590, at=NOW - 580)
    _incident(st, "web-gateway", T0, incident_type="BAD_DEPLOY_ERRORS", iid="INC0002")  # still open
    _decide(st, "web-gateway", T0 + 10, at=T0 + 16, trigger="ERROR_RATE_HIGH")
    _decide(st, "payments", T0 + 10, at=T0 + 12)  # payments' decision answers no web-gateway incident
    assert _medians(st, "payments")["medianTimeToRemediate"] is None
    assert _medians(st, "web-gateway")["medianTimeToRemediate"] == pytest.approx(16.0)


def test_the_hackathon_views_time_to_remediate_takes_every_truly_high_ticket_and_the_total_pools_them():
    st = _hackathon()
    _story(st, "A", NOW - 300, answer_after=10)                               # a truly HIGH P1
    _story(st, "B", NOW - 200, priority="P3", answer_after=24)                # a truly HIGH P3 counts too
    _story(st, "C", NOW - 100, truth="LOW", priority="P2", answer_after=4)    # LOW: nothing to remediate
    _cve_story(st, "D", NOW - 250, action="PATCH", decided_after=12, finished_after=9, routed=False)
    _cve_story(st, "E", NOW - 240, truth="DISMISS", action="DISMISS", decided_after=6, routed=False)  # no patch
    _incident(st, "payments", T0, T0 + 40)
    _decide(st, "payments", T0 + 10, at=T0 + 12)
    assert _medians(st, "checkout")["medianTimeToRemediate"] == pytest.approx(17.0)  # of 10 and 24
    assert _medians(st, SECURITY)["medianTimeToRemediate"] == pytest.approx(9.0)     # the patch's finish, as today
    assert _medians(st, "payments")["medianTimeToRemediate"] == pytest.approx(12.0)
    total = _score(st)["total"]
    # of 9, 10, 12 and 24
    assert (total["medianTimeToRemediate"], total["medianTimeToRemediateText"]) == (pytest.approx(11.0), "11s")
