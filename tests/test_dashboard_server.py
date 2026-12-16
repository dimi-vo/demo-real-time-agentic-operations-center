"""/healthz reports the state; /ws pushes a snapshot on connect; /static serves no-store;
/data-flow serves the diagram. Then the view (D-090): `dashboard` serves the hackathon view,
`--demo` the demo view, today's dashboard, which the tests above are about. Both link to the data-flow
diagram (D-125)."""

from __future__ import annotations

import json
import re
import sys

import pytest
from fastapi.testclient import TestClient

from scripts.dashboard import app as dashboard_app
from scripts.dashboard.server import DATA_FLOW, create_app
from scripts.dashboard.state import DashboardState


@pytest.fixture
def client():
    state = DashboardState(demo=True)  # today's dashboard is the demo view (D-090)
    app = create_app(state)
    with TestClient(app) as c:
        c.app.state.state = state  # stash so tests can poke the backing store
        yield c, state


def test_healthz_reports_service_count_and_no_errors(client):
    c, _ = client
    r = c.get("/healthz")
    assert r.status_code == 200
    data = r.json()
    assert data["status"] == "ok"
    assert data["serviceCount"] == 3  # services: the "Code security incidents" row is none (D-070)
    assert data["connectionErrors"] == {}


def test_healthz_surfaces_connection_errors(client):
    c, state = client
    state.record_error("service_health", "UNKNOWN_TOPIC", "service_health does not exist yet")
    err = c.get("/healthz").json()["connectionErrors"]
    assert "service_health" in err
    assert err["service_health"]["code"] == "UNKNOWN_TOPIC"


def test_index_returns_html_with_no_cache(client):
    c, _ = client
    r = c.get("/")
    assert r.status_code == 200
    assert "no-store" in r.headers["cache-control"]
    assert "<" in r.text


@pytest.mark.parametrize("demo", [False, True])
def test_data_flow_serves_the_diagram_with_no_cache_in_either_view(demo):
    # The header's "Data flow" link opens it over the dashboard in an iframe (D-075), in both views (D-125).
    with TestClient(create_app(DashboardState(demo=demo))) as c:
        r = c.get("/data-flow")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    assert "no-store" in r.headers["cache-control"]
    assert r.text == DATA_FLOW.read_text(encoding="utf-8")
    assert "Real-Taco · data flow" in r.text


def test_static_assets_served_no_store(client):
    c, _ = client
    r = c.get("/static/index.html")
    assert r.status_code == 200
    assert "no-store" in r.headers["cache-control"]


def test_websocket_sends_a_snapshot_on_connect(client):
    c, _ = client
    with c.websocket_connect("/ws") as ws:
        payload = ws.receive_text()
        snap = json.loads(payload)
        assert snap["chartSeconds"] == 120  # every row's time axis, checkout's timeline included
        assert isinstance(snap["services"], list) and len(snap["services"]) == 4  # three services, then security
        assert "summary" not in snap
        assert snap["actionWords"]["ROLLBACK"] == "Roll back"
        for s in snap["services"]:
            assert ("blocks" in s and "groundTruth" in s) == (s["row"] not in ("tickets", "security"))
            assert "issues" not in s  # no Issues panel: the medians are on the score (D-081)
        # checkout's row is the ticket row (D-068), with its sources, list and timeline
        checkout = next(s for s in snap["services"] if s["row"] == "tickets")
        assert [src["name"] for src in checkout["sources"]] == ["Zendesk", "ServiceNow"]
        assert checkout["tickets"] == {"received": 0, "newest": []}
        assert (checkout["marks"], checkout["runs"], checkout["openTickets"]) == ([], [], 0)
        # the two classifier lanes and the responder, top to bottom (D-089)
        assert [lane["name"] for lane in checkout["lanes"]] == ["P1 classifier", "Non-P1 classifier", "Responder"]
        assert [lane["state"] for lane in checkout["lanes"]] == ["Idle", "Idle", "Idle"]
        assert not {"agentsText", "agentsWorking"} & set(checkout)  # the chips say each lane's state (issue 13)
        # the "Code security incidents" row (D-070), last, with its list and timeline
        security = snap["services"][-1]
        assert (security["name"], security["row"]) == ("Code security incidents", "security")
        assert security["findings"] == {"scanned": 0, "newest": []}
        assert (security["marks"], security["runs"], security["openCriticals"]) == ([], [], 0)
        assert [lane["name"] for lane in security["lanes"]] == ["Security agent", "External agent"]
        assert security["lanes"][1]["detail"] == "LangGraph · A2A"  # under its name in the gutter (issue 13)
        # the score (D-076): progress's four use cases, zeros before its first record and no
        # medians yet (D-081), and their Total, with no pooled medians yet either (D-083)
        zeros = {"anomalies": 0, "correct": 0, "wrongAction": 0, "falseAlarms": 0}
        no_medians = {"medianTimeToDetect": None, "medianTimeToRemediate": None,
                      "medianTimeToDetectText": "—", "medianTimeToRemediateText": "—"}
        assert snap["score"] == {
            "rows": [{"name": name, **zeros, **no_medians}
                     for name in ("web-gateway", "payments", "checkout", "Code security incidents")],
            "total": {**zeros, **no_medians},
        }


# --- the view (D-090) -------------------------------------------------------------------------


def test_the_hackathon_views_snapshot_says_so_and_its_metric_rows_carry_decisions_not_blocks():
    with TestClient(create_app(DashboardState())) as c, c.websocket_connect("/ws") as ws:
        snap = json.loads(ws.receive_text())
    assert snap["view"] == "hackathon"
    metric = [s for s in snap["services"] if s["row"] not in ("tickets", "security")]
    assert [(s["name"], s["row"]) for s in metric] == [("web-gateway", "releases"), ("payments", "metrics")]
    for s in metric:
        assert (s["decisions"], s["status"], s["statusText"]) == ([], "neutral", "Watching")
        assert not {"blocks", "groundTruth", "windows"} & set(s)


def test_the_demo_views_snapshot_says_so(client):
    c, _ = client
    with c.websocket_connect("/ws") as ws:
        assert json.loads(ws.receive_text())["view"] == "demo"


def test_the_data_flow_link_is_shown(client):
    # Both views link to docs/data-flow.html (D-125).
    c, _ = client
    [link] = re.findall(r'<a [^>]*id="diagram-link"[^>]*>', c.get("/").text)
    assert not re.search(r"\shidden[\s>]", link)


@pytest.mark.parametrize(
    ("argv", "demo", "view"),
    [
        ([], False, "hackathon"),
        (["--demo"], True, "demo"),
    ],
)
def test_the_dashboard_is_the_hackathon_view_unless_demo_is_given(monkeypatch, argv, demo, view):
    served, states = [], []
    monkeypatch.setattr(sys, "argv", ["dashboard", "--no-browser", *argv])
    monkeypatch.setattr(dashboard_app, "load_card", lambda creds: ("card.env", {}))
    monkeypatch.setattr(dashboard_app, "start_threads", lambda state, card, stop: states.append(state) or [])
    monkeypatch.setattr(dashboard_app.uvicorn, "run", lambda app, **kw: served.append(app))
    dashboard_app.main()
    [app], [state] = served, states
    assert app.title == "Dashboard"
    assert state.demo is demo  # the consumer reads the view off the state: 10 topics or 14
    with TestClient(app) as c, c.websocket_connect("/ws") as ws:
        snap = json.loads(ws.receive_text())
    assert snap["view"] == view
