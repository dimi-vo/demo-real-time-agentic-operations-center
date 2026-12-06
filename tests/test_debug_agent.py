"""`uv run debug-agent` (D-093): a use case's decisions matched to answer_key as the progress
statement matches them (sql/insert_progress.sql), the records it picks, and how it prints them.
Records are plain dicts, as the tool reads them over Kafka (timestamps as ISO text)."""

import io
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import debug_agent
from scripts.common.topic_reader import iso
from scripts.debug_agent import (
    FALSE_ALARM,
    ICON_ORDER,
    NO_DECISION,
    NOWHERE,
    RIGHT,
    USE_CASES,
    WRONG,
    Entry,
    Part,
    chosen_icons,
    counts,
    expected_answer,
    expected_part,
    header,
    input_part,
    make_console,
    match,
    record_parts,
    render_record,
    response_part,
    select,
)

FORMAT = "one JSON object, written on one line, and nothing else:"

ROOT = Path(__file__).resolve().parents[1]
T0 = 1_800_000_000.0
NOW = T0 + 1800  # half an hour after T0: everything below is in the default 60 minutes


def _t(seconds: float) -> str:
    return iso(T0 + seconds)


def _incident(trace: str, start: float, action: str = "ROLLBACK", service: str = "payments",
              ended: bool = False) -> dict:  # fmt: skip
    """An incident's answer_key record: its start record, or its end record with `ended`."""
    return {
        "event_time": _t(start + 20 if ended else start), "trace_id": trace, "service_name": service,
        "anomaly_type": "BAD_DEPLOY", "expected_action": action, "expected_trigger": "LATENCY_HIGH",
        "started_at": _t(start), "deadline": _t(start + 35), "ended_at": _t(start + 20) if ended else None,
    }  # fmt: skip


def _window(end: float, action: str, service: str = "payments", **extra) -> dict:
    """A metric decisions row on the window ending `end`: no service_name, the table says it (D-098),
    but the agent was told it."""
    return {
        "window_end": _t(end), "trigger": "LATENCY_HIGH",
        "action": action, "target": None, "reason": "because",
        "agent_input": json.dumps({"service_name": service, "trigger": "LATENCY_HIGH"}),
        "raw_response": json.dumps({"action": action}), **extra,
    }  # fmt: skip


def _item(trace: str, at: float, action: str, service: str) -> dict:
    """A ticket's or a finding's answer_key record."""
    return {
        "event_time": _t(at), "trace_id": trace, "service_name": service, "anomaly_type": "HIGH_TICKET",
        "expected_action": action, "expected_trigger": None, "started_at": _t(at), "deadline": None,
        "ended_at": None,
    }  # fmt: skip


def _ticket_decision(ticket: str, at: float, action: str, **extra) -> dict:
    return {
        "event_time": _t(at), "ticket_id": ticket, "source": "ZENDESK", "subject": "checkout down",
        "action": action, "reason": "because", "agent_input": json.dumps({"ticket_id": ticket}),
        "raw_response": json.dumps({"action": action}), **extra,
    }  # fmt: skip


def _finding_decision(finding: str, at: float, action: str, commit_sha: str | None = None, **extra) -> dict:
    return {
        "event_time": _t(at), "finding_id": finding, "repository": "payments", "cve_id": "CVE-2026-41234",
        "cvss_score": 9.8, "action": action, "reason": "because", "commit_sha": commit_sha, "patch_started_at": None,
        "patch_finished_at": None, "agent_input": json.dumps({"finding_id": finding}),
        "raw_response": json.dumps({"action": action}), **extra,
    }  # fmt: skip


def _by_decision(entries: list[Entry], field: str) -> dict:
    return {e.decision[field]: e for e in entries if e.decision is not None}


def _icons(entries: list[Entry]) -> list[tuple]:
    return sorted((e.icon, e.at - T0) for e in entries)


# --- web-gateway and payments ------------------------------------------------------------------


def test_an_incidents_decision_is_its_earliest_overlapping_window_and_a_later_one_counts_nowhere():
    rows = [_window(130, "OBSERVE"), _window(110, "ROLLBACK")]  # written out of order
    entries = match("payments", rows, [_incident("INC0042", 100)], NOW)
    first, later = sorted(entries, key=lambda e: e.at)
    assert (first.icon, first.at, first.anomaly["trace_id"], first.expected) == (RIGHT, T0 + 110, "INC0042", "ROLLBACK")
    assert (later.icon, later.at, later.answered_at) == (NOWHERE, T0 + 130, T0 + 110)
    assert later.anomaly["trace_id"] == "INC0042"


@pytest.mark.parametrize("action", ["INVESTIGATE_UPSTREAM", "OBSERVE", None, "", "hmm"])
def test_an_incident_answered_with_another_action_is_wrong(action):
    (entry,) = match("payments", [_window(110, action)], [_incident("INC0042", 100)], NOW)
    assert (entry.icon, entry.expected) == (WRONG, "ROLLBACK")


@pytest.mark.parametrize(
    ("window_end", "overlaps"),
    [(100, False), (100.001, True), (144.999, True), (145, False)],  # started_at 100, deadline 135
)
def test_a_window_overlaps_an_incident_as_progress_says(window_end, overlaps):
    """window_end > started_at and window_end - 10 s < deadline (sql/insert_progress.sql)."""
    entries = match("payments", [_window(window_end, "ROLLBACK")], [_incident("INC0042", 100)], NOW)
    icons = {e.icon for e in entries}
    assert icons == ({RIGHT} if overlaps else {FALSE_ALARM, NO_DECISION})


@pytest.mark.parametrize(
    ("action", "icon"),
    [
        ("ROLLBACK", FALSE_ALARM),
        ("INVESTIGATE_UPSTREAM", FALSE_ALARM),  # not the release agent's, but progress counts it a false alarm
        ("OBSERVE", RIGHT),
        (None, WRONG),  # a failed call or an answer that did not parse (D-097)
        ("SCALE_OUT", WRONG),
        ("", WRONG),
    ],
)
def test_a_window_on_no_incident_expects_no_action(action, icon):
    (entry,) = match("web-gateway", [_window(500, action, service="web-gateway")], [], NOW)
    assert (entry.icon, entry.expected, entry.anomaly) == (icon, None, None)


def test_only_the_use_cases_start_records_are_anomalies():
    """An incident's end record repeats its trace_id, and another service's incident is not this
    use case's."""
    answer_key = [
        _incident("INC0042", 100, service="web-gateway"),
        _incident("INC0042", 100, service="web-gateway", ended=True),
        _incident("INC0043", 100, service="payments"),
    ]
    rows = [_window(110, "ROLLBACK", service="web-gateway")]
    assert _icons(match("web-gateway", rows, answer_key, NOW)) == [(RIGHT, 110)]


def test_an_incident_with_no_decision_shows_two_minutes_after_it_started():
    answer_key = [_incident("INC0042", 1800 - 121), _incident("INC0043", 1800 - 119)]
    (entry,) = match("payments", [], answer_key, NOW)
    assert (entry.icon, entry.at, entry.anomaly["trace_id"], entry.expected) == (
        NO_DECISION, NOW - 121, "INC0042", "ROLLBACK"
    )  # fmt: skip


# --- checkout ---------------------------------------------------------------------------------


def test_a_tickets_decision_is_the_row_with_its_ticket_id():
    answer_key = [
        _item("ZD-1", 100, "SCALE_OUT", "checkout"),
        _item("ZD-2", 110, "ROLLBACK", "checkout"),
        _item("ZD-3", 120, "INVESTIGATE_UPSTREAM", "checkout"),
    ]
    rows = [
        _ticket_decision("ZD-1", 100, "SCALE_OUT"),
        _ticket_decision("ZD-2", 110, "SCALE_OUT"),
        _ticket_decision("ZD-3", 120, None),
    ]
    got = _by_decision(match("checkout", rows, answer_key, NOW), "ticket_id")
    assert {k: (e.icon, e.expected) for k, e in got.items()} == {
        "ZD-1": (RIGHT, "SCALE_OUT"),
        "ZD-2": (WRONG, "ROLLBACK"),
        "ZD-3": (WRONG, "INVESTIGATE_UPSTREAM"),
    }


def test_a_decision_on_a_really_low_ticket_is_a_false_alarm_or_wrong():
    """No record for the ticket in checkout: an acting decision is a false alarm, an invalid one is
    wrong. A payments incident with the same id is another service's, and matches nothing."""
    answer_key = [_incident("INC0041872", 100, service="payments")]
    rows = [
        _ticket_decision("INC0041872", 100, "ROLLBACK"),
        _ticket_decision("ZD-9", 110, None),
        _ticket_decision("ZD-10", 120, "OBSERVE"),
    ]
    got = _by_decision(match("checkout", rows, answer_key, NOW), "ticket_id")
    assert {k: (e.icon, e.expected) for k, e in got.items()} == {
        "INC0041872": (FALSE_ALARM, None),
        "ZD-9": (WRONG, None),
        "ZD-10": (WRONG, None),
    }


def test_a_ticket_with_no_decision_shows_two_minutes_after_it_was_filed():
    answer_key = [_item("ZD-1", 1800 - 121, "SCALE_OUT", "checkout"), _item("ZD-2", 1800 - 60, "SCALE_OUT", "checkout")]
    (entry,) = match("checkout", [], answer_key, NOW)
    assert (entry.icon, entry.anomaly["trace_id"], entry.expected) == (NO_DECISION, "ZD-1", "SCALE_OUT")


# --- code-security ----------------------------------------------------------------------------


def test_a_findings_decision_is_right_when_the_action_matches_and_its_patch_did_not_fail():
    answer_key = [
        _item("SCAN-000001", 100, "PATCH", "code-security"),
        _item("SCAN-000002", 110, "DISMISS", "code-security"),
        _item("SCAN-000003", 120, "PATCH", "code-security"),
        _item("SCAN-000004", 130, "PATCH", "code-security"),
        _item("SCAN-000005", 140, "DISMISS", "code-security"),
    ]
    rows = [
        _finding_decision("SCAN-000001", 100, "PATCH", "3f9c2ab"),
        _finding_decision("SCAN-000002", 110, "DISMISS"),
        _finding_decision("SCAN-000003", 120, "DISMISS"),
        _finding_decision("SCAN-000004", 130, "PATCH"),  # no commit: the patch failed
        _finding_decision("SCAN-000005", 140, None),
    ]
    got = _by_decision(match("code-security", rows, answer_key, NOW), "finding_id")
    assert {k: e.icon for k, e in got.items()} == {
        "SCAN-000001": RIGHT,
        "SCAN-000002": RIGHT,
        "SCAN-000003": WRONG,
        "SCAN-000004": WRONG,
        "SCAN-000005": WRONG,
    }
    uc = USE_CASES["code-security"]
    assert "decided PATCH · no commit" in header(got["SCAN-000004"], uc)
    assert "decided PATCH · commit 3f9c2ab" in header(got["SCAN-000001"], uc)
    assert expected_part(got["SCAN-000004"], uc) == Part(
        "Expected",
        {"action": "PATCH", "reason": "<one or two sentences>", "patch": {
            "summary": "<what was patched>", "commit": "<7 hex digits>", "started_at": "<UTC, ms, Z>",
            "finished_at": "<UTC, ms, Z>", "error": None}},
        True,
        f"with the patch agent's reply as patch; this one's patch failed, with no commit back\n{FORMAT}",
    )  # fmt: skip


def test_a_finding_with_no_answer_key_record_expects_no_action():
    rows = [
        _finding_decision("SCAN-000007", 100, "PATCH", "3f9c2ab"),
        _finding_decision("SCAN-000008", 110, "PATCH"),
        _finding_decision("SCAN-000009", 120, "DISMISS"),
        _finding_decision("SCAN-000010", 130, None),
    ]
    got = _by_decision(match("code-security", rows, [], NOW), "finding_id")
    assert {k: e.icon for k, e in got.items()} == {
        "SCAN-000007": FALSE_ALARM,
        "SCAN-000008": FALSE_ALARM,
        "SCAN-000009": RIGHT,
        "SCAN-000010": WRONG,
    }
    assert expected_part(got["SCAN-000009"], USE_CASES["code-security"]) == Part(
        "Expected", {"action": "DISMISS", "reason": "<one or two sentences>", "patch": None}, True,
        f"not a critical finding's first report\n{FORMAT}",
    )  # fmt: skip


def test_a_finding_with_no_decision_shows_two_minutes_after_it_was_reported():
    answer_key = [_item("SCAN-000001", 1800 - 200, "PATCH", "code-security"),
                  _item("SCAN-000002", 1800 - 100, "PATCH", "code-security")]  # fmt: skip
    (entry,) = match("code-security", [], answer_key, NOW)
    assert (entry.icon, entry.anomaly["trace_id"]) == (NO_DECISION, "SCAN-000001")


# --- which records ----------------------------------------------------------------------------


def _mixed() -> list[Entry]:
    """One entry of each icon, a minute apart from T0 + 600, and one wrong one too old to show."""
    return [
        Entry(WRONG, T0 + 600),
        Entry(FALSE_ALARM, T0 + 660),
        Entry(NO_DECISION, T0 + 720),
        Entry(RIGHT, T0 + 780),
        Entry(NOWHERE, T0 + 840),
        Entry(WRONG, NOW - 3601),
    ]


def test_the_default_shows_the_wrong_records_and_all_adds_the_rest():
    assert [e.icon for e in select(_mixed(), NOW)] == [WRONG, FALSE_ALARM, NO_DECISION]
    assert [e.icon for e in select(_mixed(), NOW, icons=ICON_ORDER)] == list(ICON_ORDER)


def test_select_shows_only_the_icons_it_is_given():
    assert [e.icon for e in select(_mixed(), NOW, icons=(RIGHT,))] == [RIGHT]
    assert [e.icon for e in select(_mixed(), NOW, icons=(WRONG, RIGHT))] == [WRONG, RIGHT]


@pytest.mark.parametrize(
    ("flags", "icons"),
    [
        ({}, (WRONG, FALSE_ALARM, NO_DECISION)),
        ({"show_all": True}, ICON_ORDER),
        ({"correct": True}, (RIGHT,)),
        ({"wrong": True}, (WRONG,)),
        ({"false_alarm": True}, (FALSE_ALARM,)),
        ({"correct": True, "false_alarm": True}, (FALSE_ALARM, RIGHT)),
        ({"correct": True, "wrong": True, "false_alarm": True}, (WRONG, FALSE_ALARM, RIGHT)),
    ],
)
def test_the_flags_pick_the_icons_in_the_legends_order(flags, icons):
    assert chosen_icons(**flags) == icons


def test_minutes_bounds_the_records_and_the_counts():
    assert [e.icon for e in select(_mixed(), NOW, minutes=17, icons=ICON_ORDER)] == [RIGHT, NOWHERE]
    assert counts(_mixed(), NOW) == {WRONG: 1, FALSE_ALARM: 1, NO_DECISION: 1, RIGHT: 1, NOWHERE: 1}
    assert counts(_mixed(), NOW, minutes=90)[WRONG] == 2


def test_limit_keeps_the_newest_and_prints_them_oldest_first():
    entries = [Entry(WRONG, T0 + 100 + n) for n in reversed(range(15))]
    shown = select(entries, NOW, limit=10)
    assert [e.at - T0 for e in shown] == [105 + n for n in range(10)]


# --- how a record prints ----------------------------------------------------------------------


def test_the_input_is_json_or_kept_as_it_is():
    uc = USE_CASES["payments"]
    entry = Entry(WRONG, T0 + 110, decision=_window(110, "OBSERVE"), anomaly=_incident("INC0042", 100),
                  expected="ROLLBACK")  # fmt: skip
    assert input_part(entry, uc) == Part("Input", {"service_name": "payments", "trigger": "LATENCY_HIGH"}, True)

    entry.decision["agent_input"] = "service=payments, not json {"
    assert input_part(entry, uc) == Part("Input", "service=payments, not json {")

    entry.decision["agent_input"] = None
    assert input_part(entry, uc) == Part("Input", "no input recorded")


@pytest.mark.parametrize(
    "raw",
    [
        'Sure! Here it is:\n```json\n{"action":"ROLLBACK","target":"v2.3.1"}\n```',
        '"ROLLBACK"',
        "ROLLBACK",
    ],
)
def test_a_response_that_is_not_exactly_one_json_object_is_kept_as_it_came(raw):
    entry = Entry(WRONG, T0 + 110, decision=_window(110, None, raw_response=raw),
                  anomaly=_incident("INC0042", 100), expected="ROLLBACK")  # fmt: skip
    assert response_part(entry) == Part("Your agent's response", raw)


def test_a_response_that_is_one_json_object_is_pretty_printed_and_a_missing_one_says_so():
    raw = '  {"action":"OBSERVE","target":null,"reason":"Traffic is normal."}\n'
    entry = Entry(WRONG, T0 + 110, decision=_window(110, "OBSERVE", raw_response=raw),
                  anomaly=_incident("INC0042", 100), expected="ROLLBACK")  # fmt: skip
    assert response_part(entry) == Part(
        "Your agent's response", {"action": "OBSERVE", "target": None, "reason": "Traffic is normal."}, True
    )
    for raw, said in ((None, "none recorded"), ("", "(empty)")):
        entry.decision["raw_response"] = raw
        assert response_part(entry) == Part("Your agent's response", said)
    assert response_part(Entry(NO_DECISION, T0)) == Part("Your agent's response", "no decision written")


@pytest.mark.parametrize(
    "raw",
    [
        '```json\n{"action":"ROLLBACK","target":"v2.3.1"}\n```',
        '```json{"action":"ROLLBACK","target":"v2.3.1"}```',
        '```\n{"action":"ROLLBACK","target":"v2.3.1"}\n```\n',
    ],
)
def test_a_fenced_json_object_is_pretty_printed_as_the_insert_strips_its_fence(raw):
    entry = Entry(WRONG, T0 + 110, decision=_window(110, "ROLLBACK", raw_response=raw),
                  anomaly=_incident("INC0042", 100), expected="ROLLBACK")  # fmt: skip
    assert response_part(entry) == Part("Your agent's response", {"action": "ROLLBACK", "target": "v2.3.1"}, True)


def test_a_missing_decision_shows_the_ticket_the_incident_or_that_nothing_was_found():
    ticket = {"event_time": _t(100), "ticket_id": "ZD-48215", "source": "ZENDESK", "service_name": "checkout",
              "priority": "P2", "subject": "Card declined", "description": "Every card fails."}  # fmt: skip
    uc = USE_CASES["checkout"]
    entry = Entry(NO_DECISION, T0 + 100, anomaly=_item("ZD-48215", 100, "SCALE_OUT", "checkout"), expected="SCALE_OUT")
    assert header(entry, uc).startswith("❔ ZD-48215 · checkout · ticket at ")
    given, answered, expected = record_parts(entry, uc, ticket)
    assert given == Part("Input", ticket, True, "the ticket in support_tickets")
    assert answered == Part("Your agent's response", "no decision written")
    assert expected == Part("Expected", {"action": "SCALE_OUT", "reason": "<one or two sentences>"}, True, FORMAT)

    assert input_part(entry, uc) == Part("Input", "no support_tickets record for ZD-48215")

    incident = Entry(NO_DECISION, T0 + 100, anomaly=_incident("INC0042", 100), expected="ROLLBACK")
    assert header(incident, USE_CASES["payments"]).startswith("❔ INC0042 · payments · started ")
    assert input_part(incident, USE_CASES["payments"]) == Part(
        "Input", {"anomaly_type": "BAD_DEPLOY", "started_at": _t(100), "deadline": _t(135)}, True,
        "the incident in answer_key",
    )  # fmt: skip


def test_a_window_on_no_incident_has_no_anomaly_id_and_a_later_window_says_who_answered():
    uc = USE_CASES["payments"]
    (alarm,) = match("payments", [_window(500, "ROLLBACK")], [], NOW)
    assert re.fullmatch(r"🚨 payments · window ends \d\d:\d\d:\d\d · decided ROLLBACK", header(alarm, uc))
    assert expected_part(alarm, uc) == Part(
        "Expected", {"action": "OBSERVE", "target": None, "reason": "<one or two sentences>"}, True,
        f"no incident overlaps this window\n{FORMAT}",
    )  # fmt: skip

    rows = [_window(110, "ROLLBACK"), _window(120, "ROLLBACK")]
    later = next(e for e in match("payments", rows, [_incident("INC0042", 100)], NOW) if e.icon == NOWHERE)
    assert header(later, uc).startswith(f"{NOWHERE} INC0042 · payments · window ends ")
    assert expected_part(later, uc) == Part(
        "Expected", f"nothing more: INC0042 was already answered by the window ending {_t(110)[11:19]}"
    )


def _render(entry: Entry, use_case: str, width: int) -> str:
    out = io.StringIO()
    console = make_console(file=out, width=width, color_system=None)
    console.print(render_record(entry, USE_CASES[use_case], console.width))
    return out.getvalue()


RAW = 'I think [bold]ROLLBACK[/bold] :thumbs_up: [link=x]\n\n{"action":"ROLLBACK","target":"v2.3.1"}'
RENDERED = Entry(
    WRONG, T0 + 110,
    decision=_window(110, None, raw_response=RAW,
                     agent_input='{"service_name": "payments", "previous_version": "v2.3.1", "note": "[red]x[/red]"}'),
    anomaly=_incident("INC0042", 100), expected="ROLLBACK",
)  # fmt: skip


def test_a_wide_console_puts_the_three_parts_side_by_side_in_a_panel_titled_with_the_header():
    lines = _render(RENDERED, "payments", 200).splitlines()
    head = f"❌ INC0042 · payments · window ends {_t(110)[11:19]} · decided null"
    assert lines[0].startswith(f"╭─ {head} ─") and lines[-1].startswith("╰")
    assert re.search(r"Input\s+│ Your agent's response\s+│ Expected", lines[1])
    # The agent's text is never read as markup or emoji codes; the input's JSON is indented.
    assert "I think [bold]ROLLBACK[/bold] :thumbs_up: [link=x]" in lines[3]
    assert '"note": "[red]x[/red]"' in "\n".join(lines)
    assert any(re.search(r'│\s+"action": "ROLLBACK",\s+│$', line) for line in lines)
    assert any('"target": "v2.3.1",' in line and "│" in line for line in lines)


def test_a_narrow_console_stacks_the_parts_in_order_with_the_header_inside():
    text = _render(RENDERED, "payments", 90)
    rows = [line.strip("│ ").rstrip() for line in text.splitlines()[1:-1]]
    assert rows[0].startswith("❌ INC0042 · payments · window ends ")
    titles = [rows.index(t) for t in ("Input", "Your agent's response", "Expected")]
    assert titles == sorted(titles)
    assert rows[titles[1] + 1] == "I think [bold]ROLLBACK[/bold] :thumbs_up: [link=x]"
    assert rows[titles[2] + 1] == FORMAT
    assert json.loads("\n".join(rows[titles[2] + 2:])) == {
        "action": "ROLLBACK", "target": "v2.3.1", "reason": "<one or two sentences>",
    }  # fmt: skip


@pytest.mark.parametrize(
    "use_case, action, agent_input, answer",
    [
        ("web-gateway", "ROLLBACK", '{"previous_version": "v1.4.2"}',
         {"action": "ROLLBACK", "target": "v1.4.2", "reason": "<one or two sentences>"}),
        ("payments", "ROLLBACK", None,
         {"action": "ROLLBACK", "target": "<previous_version from the input>", "reason": "<one or two sentences>"}),
        ("payments", "ROLLBACK", "not json",
         {"action": "ROLLBACK", "target": "<previous_version from the input>", "reason": "<one or two sentences>"}),
        ("payments", "ROLLBACK", '{"previous_version": null}',
         {"action": "ROLLBACK", "target": "<previous_version from the input>", "reason": "<one or two sentences>"}),
        ("payments", "INVESTIGATE_UPSTREAM", '{"previous_version": "v2.3.1"}',
         {"action": "INVESTIGATE_UPSTREAM", "target": None, "reason": "<one or two sentences>"}),
        ("checkout", "SCALE_OUT", None, {"action": "SCALE_OUT", "reason": "<one or two sentences>"}),
        ("code-security", "DISMISS", None, {"action": "DISMISS", "reason": "<one or two sentences>", "patch": None}),
    ],
)  # fmt: skip
def test_the_expected_answer_is_the_agents_contract_with_the_expected_action(use_case, action, agent_input, answer):
    got = expected_answer(USE_CASES[use_case], action, agent_input)
    assert got == answer
    assert list(got) == list(answer)  # the contract's key order (D-092)


def test_a_low_ticket_expects_no_decision():
    (alarm,) = match("checkout", [_ticket_decision("ZD-1", 100, "SCALE_OUT")], [], NOW)
    assert expected_part(alarm, USE_CASES["checkout"]) == Part(
        "Expected", "no decision: the ticket is really LOW, so it should never have reached the responder"
    )


# --- the command ------------------------------------------------------------------------------


def _run(monkeypatch, capsys, use_case: str, topics: dict[str, list[dict] | None], *argv: str) -> tuple[str, list]:
    """main() with these topics' records in place of Kafka; the output and the topics read."""
    read: list[str] = []

    def fake_read(console, card, topic, upsert=False):
        read.append(topic)
        return topics.get(topic)

    monkeypatch.setattr(debug_agent, "_read", fake_read)
    monkeypatch.setenv("COLUMNS", "200")  # rich's width: no line wraps
    monkeypatch.setattr("scripts.common.credentials.load_card", lambda creds=None, root=None: (None, {}))
    monkeypatch.setattr(debug_agent, "time", SimpleNamespace(time=lambda: NOW))
    debug_agent.main(["--use-case", use_case, *argv])
    return capsys.readouterr().out, read


def test_the_command_reads_the_input_topic_only_for_a_missing_decision(monkeypatch, capsys):
    ticket = {"event_time": _t(100), "ticket_id": "ZD-1", "priority": "P2", "subject": "Card declined"}
    topics = {
        "checkout_decisions": [_ticket_decision("ZD-2", 200, "SCALE_OUT")],
        "answer_key": [_item("ZD-1", 100, "SCALE_OUT", "checkout"), _item("ZD-2", 200, "ROLLBACK", "checkout")],
        "support_tickets": [ticket],
    }
    out, read = _run(monkeypatch, capsys, "checkout", topics)
    assert read == ["checkout_decisions", "answer_key", "support_tickets"]
    assert "❔ ZD-1 · checkout" in out and "❌ ZD-2 · checkout" in out and '"subject": "Card declined"' in out
    # Tickets never count nowhere, so that count is left out.
    assert "Last 60 minutes: ❌ 1 wrong · 🚨 0 false alarms · ❔ 1 no decision · ✅ 0 right\n" in out

    topics["checkout_decisions"].append(_ticket_decision("ZD-1", 100, "SCALE_OUT"))
    out, read = _run(monkeypatch, capsys, "checkout", topics)
    assert read == ["checkout_decisions", "answer_key"]
    assert "✅ ZD-1" not in out  # a right record is listed only with --all
    out, _ = _run(monkeypatch, capsys, "checkout", topics, "--all")
    assert "✅ ZD-1 · checkout" in out


def test_topics_are_read_uncommitted_as_the_wall_reads_them(monkeypatch):
    """Flink commits about once a minute: a committed read would lag the wall by that much (D-063)."""
    calls: list[dict] = []

    def fake_read_topic(card, topic, **kwargs):
        calls.append(kwargs)
        return []

    monkeypatch.setattr("scripts.common.topic_reader.read_topic", fake_read_topic)
    console = debug_agent.make_console()
    debug_agent._read(console, {}, "web_gateway_decisions", upsert=True)
    debug_agent._read(console, {}, "answer_key")
    assert [c.get("isolation") for c in calls] == ["read_uncommitted", "read_uncommitted"]


def test_the_command_reads_only_platform_topics():
    from scripts.common.topics import DECISION_TOPICS, INTERMEDIATE_TOPICS, SOURCE_TOPICS

    for uc in USE_CASES.values():
        read = {uc.table, debug_agent.ANSWER_KEY} | ({uc.input_topic} if uc.input_topic else set())
        assert read <= set(SOURCE_TOPICS) | set(DECISION_TOPICS), uc.name
        assert not read & set(INTERMEDIATE_TOPICS), uc.name


def test_the_command_stops_on_a_missing_table_and_says_what_fills_an_empty_one(monkeypatch, capsys):
    with pytest.raises(SystemExit, match="`payments_decisions` doesn't exist yet"):
        _run(monkeypatch, capsys, "payments", {"answer_key": []})
    out, _ = _run(monkeypatch, capsys, "payments", {"payments_decisions": [], "answer_key": []})
    assert "`payments_decisions` has no rows yet. Run the INSERT in sql/payments/05_insert_payments_decisions.sql" in (
        out
    )
    assert "`answer_key` has no rows yet. Run ops-sim to fill it." in out
    assert "Nothing to show in the last 60 minutes." in out


def test_more_records_than_the_limit_are_counted(monkeypatch, capsys):
    rows = [_window(1000 + 10 * n, "ROLLBACK") for n in range(4)]
    out, _ = _run(monkeypatch, capsys, "payments", {"payments_decisions": rows, "answer_key": []}, "--limit", "3")
    assert out.count("🚨 payments") == 3
    assert "1 more not shown: --limit raises the number shown." in out
    assert f"🚨 4 false alarms · ❔ 0 no decision · ✅ 0 right · {NOWHERE} 0 counts nowhere" in out


def test_the_filter_flags_combine_and_count_only_what_they_pick(monkeypatch, capsys):
    rows = [_window(1000 + 10 * n, "ROLLBACK") for n in range(3)] + [_window(1100, "OBSERVE"), _window(1110, "SCALE")]
    topics = {"payments_decisions": rows, "answer_key": []}
    out, _ = _run(monkeypatch, capsys, "payments", topics, "--correct")
    assert out.count("✅ payments") == 1 and "🚨 payments" not in out and "❌ payments" not in out
    assert "right records, the newest 10" in out
    out, _ = _run(monkeypatch, capsys, "payments", topics, "--correct", "--false", "--limit", "3")
    assert out.count("🚨 payments") == 2 and out.count("✅ payments") == 1 and "❌ payments" not in out
    assert "false alarm and right records" in out
    assert "1 more not shown" in out  # the 4th of the picked four, not the wrong one
    # The count line still counts every icon.
    assert "❌ 1 wrong · 🚨 3 false alarms" in out
    with pytest.raises(SystemExit):
        _run(monkeypatch, capsys, "payments", topics, "--all", "--wrong")


# --- in step with the SQL ---------------------------------------------------------------------


def test_the_matching_constants_follow_the_progress_statement():
    sql = (ROOT / "sql/insert_progress.sql").read_text()
    assert set(re.findall(r"INTERVAL '(\d+)' SECOND", sql)) == {f"{debug_agent.WINDOW_SECONDS:.0f}"}

    def acting(pattern: str) -> tuple[str, ...]:
        return tuple(re.findall(r"'(\w+)'", re.search(pattern, sql).group(1)))

    assert acting(r"d\.`action` IN \(([^)]*)\)") == USE_CASES["payments"].acting == USE_CASES["web-gateway"].acting
    assert acting(r"t\.`action` IN \(([^)]*)\)") == USE_CASES["checkout"].acting
    assert acting(r"p\.`action` = ('\w+')") == USE_CASES["code-security"].acting


@pytest.mark.parametrize("use_case", list(USE_CASES))
def test_the_allowed_answers_are_each_tables_and_its_insert_header_names_the_command(use_case):
    uc = USE_CASES[use_case]
    sql = (ROOT / uc.insert).read_text()
    ddl = next((ROOT / "sql").rglob(f"*_create_table_{uc.table}.sql")).read_text()
    comment = re.search(r"`action` STRING COMMENT '([^';]*);", ddl).group(1)
    assert tuple(re.findall(r"\b[A-Z][A-Z_]{2,}\b", comment)) == uc.allowed, "the table names the agent's answers"
    assert f"-- If a decision looks wrong: `uv run debug-agent --use-case {use_case}`" in sql
    assert f"INSERT INTO `{uc.table}`" in sql
