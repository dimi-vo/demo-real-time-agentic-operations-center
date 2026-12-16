"""web-gateway's log lines (D-102): two a second, ERROR lines only while a bad release degrades it,
so the logs tell a bad release from a network fault, which fails as many requests."""

import io
import json
import random
import re
from types import SimpleNamespace

import pytest

from datagen import log_templates, simulation
from datagen.engine import BAD_DEPLOY_ERRORS, BAD_DEPLOY_ERRORS_ERROR_RATE, WINDOW_SECONDS, Config, Decision
from datagen.log_templates import CRASHES, ROUTES, error_line, info_line
from datagen.simulation import Simulation
from datagen.sinks import DryRunSink

GATEWAY = "web-gateway"
INFO = re.compile(r"INFO (GET|POST) /\S* [23]\d\d \d+ms")
ERROR = re.compile(r"ERROR (GET|POST) /\S* 500 [A-Z]\w+Exception: .+ at [A-Z]\w+\.java:\d+")


def test_two_lines_a_tick_inside_its_second():
    sim = Simulation(1, start=1_800_000_000.0)
    for k in range(30):
        now = sim.start + k
        logs = sim.tick(now).logs
        assert [r["event_time"] for r in logs] == [sim.tick_ms(now) + 250, sim.tick_ms(now) + 750]
        assert all(set(r) == {"event_time", "message"} for r in logs)  # no service_name
    # so a 10-second window of logs, like the metrics', holds 20 lines
    windows = {}
    sim = Simulation(1, start=1_800_000_000.0)
    for k in range(60):
        for r in sim.tick(sim.start + k).logs:
            w = r["event_time"] // 1000 // WINDOW_SECONDS
            windows[w] = windows.get(w, 0) + 1
    assert set(windows.values()) == {20}


def test_the_lines_read_like_raw_log_lines():
    rng = random.Random(0)
    assert all(INFO.fullmatch(info_line(rng)) for _ in range(500))
    assert all(ERROR.fullmatch(error_line(rng)) for _ in range(500))
    assert ERROR.fullmatch(
        'ERROR GET /cart 500 NullPointerException: Cannot invoke "Cart.items()" because "cart" is null '
        "at CartHandler.java:88"
    )


def test_a_handful_of_exceptions_in_one_language_and_routes_that_succeed():
    assert 5 <= len(CRASHES) <= 8
    assert all(c.source.endswith(".java") for c in CRASHES)
    for varies in ("path", "exception", "source", "line"):
        assert len({getattr(c, varies) for c in CRASHES}) >= 5, varies
    assert all(200 <= r.status < 400 for r in ROUTES)  # INFO lines are 2xx/3xx only
    # an exception in the gateway's own code, never a hint at the network
    text = " ".join(f"{c.exception} {c.message}" for c in CRASHES).lower()
    assert not any(word in text for word in ("timeout", "timed out", "connection", "network", "socket", "refused"))


def _lines_by_cause(seed, hours=2):
    """Every log line of a run, sorted by what web-gateway was going through in its second: a bad
    release degrading it, a network fault, a blip, or nothing (good releases and baseline)."""
    sim = Simulation(seed, start=0.0, config=Config(blip_share=1.0))
    out = {"bad": [], "fault": [], "blip": [], "other": []}
    for k in range(int(hours * 3600)):
        now = float(k)
        logs = sim.tick(now).logs
        inc, f, b = sim.engine.degrading(GATEWAY, now), sim.engine.fault, sim.engine.blip
        if inc is not None:
            assert inc.type == BAD_DEPLOY_ERRORS
            cause = "bad"
        elif f is not None and f.start <= now < f.end:
            cause = "fault"
        elif b is not None and b.start <= now < b.end:
            cause = "blip"
        else:
            cause = "other"
        out[cause] += [r["message"] for r in logs]
    return out


@pytest.mark.parametrize("seed", range(2))
def test_error_lines_only_during_a_bad_release(seed):
    lines = _lines_by_cause(seed)
    assert all(len(v) > 500 for v in lines.values())
    for cause in ("fault", "blip", "other"):  # network faults, blips, good releases, baseline
        assert all(INFO.fullmatch(m) for m in lines[cause]), cause
    errors = [m for m in lines["bad"] if m.startswith("ERROR ")]
    assert all(INFO.fullmatch(m) or ERROR.fullmatch(m) for m in lines["bad"])
    assert len(errors) / len(lines["bad"]) == pytest.approx(BAD_DEPLOY_ERRORS_ERROR_RATE, abs=0.03)


def test_a_resolved_bad_release_logs_info_from_the_tick_it_ends():
    sim = Simulation(2, start=0.0)
    k = 0
    while sim.engine.degrading(GATEWAY, float(k - 1)) is None:
        sim.tick(float(k))
        k += 1
    inc = sim.engine.active[GATEWAY]
    during = [r["message"] for j in range(k, k + 10) for r in sim.tick(float(j)).logs]
    answer = Decision(GATEWAY, inc.degradation_start + 10, "release_agent", "ERROR_RATE_HIGH", "ROLLBACK")
    after = [r["message"] for r in sim.tick(float(k + 10), decisions=[answer]).logs]
    assert any(m.startswith("ERROR ") for m in during)
    assert all(m.startswith("INFO ") for m in after)


def _everything_but_logs(sim, seconds):
    out = []
    for k in range(seconds):
        t = sim.tick(float(k))
        events = [(e.kind, e.service_name, e.old_version, e.new_version) for e in t.events]
        out.append((t.metrics, t.deployments, events, t.tickets, t.findings))
    return out


def test_the_logs_draw_from_seed_plus_6_and_move_nothing_else(monkeypatch):
    # D-102: their own rng, so other lines, or many more of them, leave every metric value and
    # every schedule where it was.
    assert Simulation(7, start=0.0).log_rng.getstate() == random.Random(13).getstate()
    normal = _everything_but_logs(Simulation(7, start=0.0), 3600)
    other = Simulation(7, start=0.0)
    other.log_rng = random.Random(1234)
    assert _everything_but_logs(other, 3600) == normal
    monkeypatch.setattr(simulation, "LOG_OFFSETS_MS", tuple(range(0, 1000, 100)))  # 10 lines a second
    assert _everything_but_logs(Simulation(7, start=0.0), 3600) == normal


def test_the_same_seed_gives_the_same_lines():
    def run(seed):
        sim = Simulation(seed, start=0.0)
        return [r for k in range(600) for r in sim.tick(float(k)).logs]

    assert run(5) == run(5)
    assert run(5) != run(6)


def test_no_incidents_means_info_lines_only():
    sim = Simulation(1, start=0.0, config=Config(no_incidents=True))
    lines = [r["message"] for k in range(600) for r in sim.tick(float(k)).logs]
    assert len(lines) == 1200 and all(INFO.fullmatch(m) for m in lines)


# --- the sinks ------------------------------------------------------------------------------


def _dry_run(show_records, seconds=12):
    from datagen.driver import tick_once

    sim = Simulation(1, start=1_800_000_000.0)
    out = io.StringIO()
    sink = DryRunSink(out=out, log=io.StringIO())
    for k in range(seconds):
        tick_once(sim, sink, sim.start + k, show_records=show_records)
    return [json.loads(line) for line in out.getvalue().splitlines()]


def test_the_dry_run_writes_every_line_tagged_with_its_topic():
    logs = [r for r in _dry_run(None) if r.get("_stream") == "web_gateway_logs"]
    assert len(logs) == 24
    assert all(set(r) == {"_stream", "event_time", "message"} for r in logs)


def test_show_records_web_gateway_prints_that_seconds_two_lines_with_its_metrics(capsys):
    sent = _dry_run("web-gateway")
    lines = capsys.readouterr().err.splitlines()
    assert len(lines) == 9  # ticks 0, 5 and 10: the metrics record and the two log lines
    logs = [{k: v for k, v in r.items() if k != "_stream"} for r in sent if r["_stream"] == "web_gateway_logs"]
    shown = [line.split("] ", 1)[1] for line in lines if " web_gateway_logs " in line]
    prefix = "web_gateway_logs key=null "
    assert [json.loads(s[len(prefix) :]) for s in shown] == [logs[j] for k in (0, 5, 10) for j in (2 * k, 2 * k + 1)]
    _dry_run("payments")
    assert "web_gateway_logs" not in capsys.readouterr().err


def test_the_kafka_sink_produces_each_line_with_no_key_at_its_event_time(monkeypatch):
    from datagen import kafka_io

    produced = []

    class FakeProducer:
        def __init__(self, conf):
            pass

        def produce(self, topic, key, value, timestamp):
            produced.append((topic, key, value, timestamp))

        def poll(self, timeout):
            produced.append("poll")

    class FakeSerializer:
        def __init__(self, sr, schema_str, conf):
            pass

        def __call__(self, obj, ctx):
            return (ctx.topic, obj)

    schema = SimpleNamespace(schema=SimpleNamespace(schema_str='"string"'))
    monkeypatch.setattr(kafka_io, "Producer", FakeProducer)
    monkeypatch.setattr(
        kafka_io, "SchemaRegistryClient", lambda conf: SimpleNamespace(get_latest_version=lambda s: schema)
    )
    monkeypatch.setattr(kafka_io, "AvroSerializer", FakeSerializer)
    card = dict.fromkeys(
        ("AIOPS_KAFKA_BOOTSTRAP", "AIOPS_SCHEMA_REGISTRY_URL", "AIOPS_SR_API_KEY", "AIOPS_SR_API_SECRET",
         "AIOPS_KAFKA_API_KEY", "AIOPS_KAFKA_API_SECRET"),
        "x",
    )  # fmt: skip
    assert "web_gateway_logs" in kafka_io.VALUE_TOPICS
    line = {"event_time": 1_800_000_005_250, "message": "INFO GET /search 200 41ms"}
    kafka_io.KafkaSink(card).emit_logs([line])
    assert produced == [("web_gateway_logs", None, ("web_gateway_logs", line), 1_800_000_005_250), "poll"]


def test_the_info_latency_is_around_web_gateways_median():
    rng = random.Random(3)
    ms = sorted(int(info_line(rng).split()[-1][:-2]) for _ in range(2000))
    assert ms[len(ms) // 2] == pytest.approx(log_templates.MEDIAN_LATENCY_MS, abs=3)
