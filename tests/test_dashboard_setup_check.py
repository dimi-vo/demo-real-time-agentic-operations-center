"""`uv run dashboard --validate-setup`: a waiting message until hackathon_ready's record arrives, the
reason underneath while the topic is missing or the keys are refused, then the record. Checked on
the state, the server, the consumer thread over a fake consumer, and the flag."""

from __future__ import annotations

import sys
import threading

import pytest
from confluent_kafka import KafkaError, KafkaException
from fastapi.testclient import TestClient

from scripts.dashboard import app as dashboard_app
from scripts.dashboard import consumer
from scripts.dashboard.server import create_setup_app
from scripts.dashboard.setup_check import SetupCheckState

READY = {"status": "OK", "details": "If you can read this you are ready for the hackathon"}


def test_the_state_waits_then_holds_the_latest_record():
    state = SetupCheckState()
    assert state.snapshot() == {"record": None, "connectionErrors": {}}
    state.apply_record({"status": "OK", "details": "an older copy"})
    state.apply_record(READY)
    assert state.snapshot()["record"] == READY


def test_the_state_carries_the_reason_until_it_clears():
    state = SetupCheckState()
    state.record_error("hackathon_ready", "UNKNOWN_TOPIC", "hackathon_ready doesn't exist")
    assert state.snapshot()["connectionErrors"]["hackathon_ready"]["detail"] == "hackathon_ready doesn't exist"
    state.clear_error("hackathon_ready")
    assert state.snapshot()["connectionErrors"] == {}


@pytest.fixture
def client():
    state = SetupCheckState()
    with TestClient(create_setup_app(state)) as c:
        yield c, state


def test_the_page_is_the_setup_check_with_its_waiting_message(client):
    c, _ = client
    r = c.get("/")
    assert r.status_code == 200
    assert "no-store" in r.headers["cache-control"]
    assert "Waiting for the setup check…" in r.text
    assert c.get("/static/dashboard.css").status_code == 200  # the dashboard's fonts and palette


def test_the_websocket_pushes_waiting_then_the_record(client):
    c, state = client
    with c.websocket_connect("/ws") as ws:
        assert ws.receive_json()["record"] is None
        state.apply_record(READY)
        for _ in range(20):  # a push every 0.25 s
            if (snap := ws.receive_json())["record"]:
                break
        assert snap["record"] == READY


class _Msg:
    def __init__(self, value: bytes):
        self._value = value

    def error(self):
        return None

    def key(self):
        return None

    def value(self):
        return self._value


def test_a_record_reaches_the_page_through_the_consumer_thread(monkeypatch):
    """The real loop (consumer._tail) over a fake consumer and deserializer, wired by
    start_setup_check_thread: from the earliest offset, into the state."""
    state = SetupCheckState()
    stop = threading.Event()
    messages = [_Msg(b"record")]
    earliest = []

    class FakeConsumer:
        def poll(self, timeout):
            if not messages:
                stop.set()
                return None
            return messages.pop(0)

        def close(self):
            pass

    monkeypatch.setattr(consumer, "_build_consumer", lambda card, topic: FakeConsumer())
    monkeypatch.setattr(consumer, "_schema_registry", lambda card: object())
    monkeypatch.setattr(consumer, "make_deserializer", lambda sr: lambda value, ctx: dict(READY))
    monkeypatch.setattr(consumer, "_assign_from_earliest", lambda c, topic: earliest.append(topic) or True)
    consumer.start_setup_check_thread(state, {}, stop).join(timeout=5)
    assert earliest == ["hackathon_ready"]
    assert state.snapshot() == {"record": READY, "connectionErrors": {}}


def _refused(c, topic):
    raise KafkaException(KafkaError(KafkaError._TRANSPORT))


@pytest.mark.parametrize(
    ("assign", "code", "says"),
    [
        (lambda c, topic: False, "UNKNOWN_TOPIC", "run `uv run create-statements`"),
        (_refused, "ASSIGN_FAILED", "the Kafka key on your credential card"),
    ],
    ids=["missing-topic", "kafka-refused"],
)
def test_why_the_record_is_late_shows_under_the_waiting_message_and_is_retried(monkeypatch, assign, code, says):
    """The dashboard waits silently for a missing topic; the setup check says so, since it is what the
    participant came to check. A refused key gets validate-setup's hint."""
    state = SetupCheckState()
    tails = []
    monkeypatch.setattr(consumer, "_schema_registry", lambda card: object())
    monkeypatch.setattr(consumer, "make_deserializer", lambda sr: object())
    monkeypatch.setattr(consumer, "_tail", lambda **kw: tails.append(kw))
    monkeypatch.setattr(consumer, "_assign_from_earliest", assign)
    consumer.start_setup_check_thread(state, {}, threading.Event()).join(timeout=5)
    [tail] = tails
    assert tail["topic"] == "hackathon_ready"
    assert tail["assign"](object()) is False  # _tail waits 2 s and tries again
    error = state.snapshot()["connectionErrors"]["hackathon_ready"]
    assert error["code"] == code
    assert says in error["detail"]


def test_the_flag_serves_the_setup_check_instead_of_the_dashboard(monkeypatch):
    served, started, stopped = [], [], []
    monkeypatch.setattr(sys, "argv", ["dashboard", "--validate-setup", "--no-browser"])
    monkeypatch.setattr(dashboard_app, "load_card", lambda creds: ("card.env", {}))
    monkeypatch.setattr(dashboard_app, "start_threads", lambda **kw: pytest.fail("the dashboard's consumers started"))

    def start_setup(state, card, stop):
        started.append(state)
        stop_set = stop.set
        monkeypatch.setattr(stop, "set", lambda: stopped.append(True) or stop_set())

    monkeypatch.setattr(dashboard_app, "start_setup_check_thread", start_setup)
    monkeypatch.setattr(dashboard_app.uvicorn, "run", lambda app, **kw: served.append(app))
    dashboard_app.main()
    [app] = served
    assert app.title == "Dashboard · setup check"
    assert isinstance(started[0], SetupCheckState)
    assert stopped == [True]
