"""`uv run patch-agent`, the external agent of section 6 (D-070), and lab 6.2's SQL.

The patch agent runs on the participant's laptop. Confluent Cloud calls it over A2A through
lab 6.2's connection and tool. The security agent (lab 6.3) sends it one JSON object, and puts
its JSON reply, unchanged, as the patch of its own JSON answer, which lab 6.4 reads with
JSON_VALUE (D-092). So the request and the reply are one shared definition
(`scripts/patchagent/reply.py`): these tests pin it, and tests/test_agent_sql.py checks the
reply's keys against the security agent's contract. The server is tested in-process with
Starlette's test client and the delays at 0, on both JSON-RPC routes (A2A 1.0's `SendMessage`
and 0.3's `message/send`), since which one Flink speaks is for the smoke test (issue 02) to
find out. Offline: no tunnel, no Confluent Cloud.
"""

from __future__ import annotations

import asyncio
import base64
import io
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from rich.console import Console
from starlette.testclient import TestClient

from scripts.patchagent.app import PLACEHOLDER, agent_card, create_app, lab_sql, parse_args, print_start
from scripts.patchagent.graph import DEFAULT_MAX_DELAY, DEFAULT_MIN_DELAY, build_graph
from scripts.patchagent.reply import REQUEST_KEYS, commit_for, format_reply, parse_request

# Lab 6.2, one statement per file: the connection, then the tool.
CODE_SECURITY = Path(__file__).resolve().parents[1] / "sql" / "code-security"
LAB_62 = (
    CODE_SECURITY / "05_create_connection_patch_agent_connection.sql",
    CODE_SECURITY / "06_create_tool_patch_agent_tool.sql",
)
FIELDS = {
    "repository": "checkout",
    "cve_id": "CVE-2026-41234",
    "package": "urllib3",
    "installed_version": "1.26.4",
    "fixed_version": "1.26.18",
}
# The request as the security agent sends it: one compact JSON object (D-092).
REQUEST = json.dumps(FIELDS, separators=(",", ":"))
SUMMARY = "Patched CVE-2026-41234 in checkout: bumped urllib3 1.26.4 → 1.26.18"
PUBLIC_URL = "https://patch-demo.example.dev"
STARTED = datetime(2026, 12, 8, 11, 42, 3, 120_000, tzinfo=timezone.utc)
FINISHED = datetime(2026, 12, 8, 11, 42, 9, 870_000, tzinfo=timezone.utc)


def _utc(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def _took(reply: str) -> timedelta:
    """How long a reply says the patch took."""
    reply = json.loads(reply)
    return _utc(reply["finished_at"]) - _utc(reply["started_at"])


# --- the request --------------------------------------------------------------------


def test_a_request_is_one_json_object_with_the_five_fields():
    assert REQUEST == (
        '{"repository":"checkout","cve_id":"CVE-2026-41234","package":"urllib3",'
        '"installed_version":"1.26.4","fixed_version":"1.26.18"}'
    )
    assert parse_request(REQUEST) == FIELDS
    assert list(parse_request(REQUEST)) == list(REQUEST_KEYS) == list(FIELDS)


@pytest.mark.parametrize(
    "text",
    [
        f"  {REQUEST}\n",
        json.dumps(FIELDS, indent=2),  # spaces and line breaks inside the object
        json.dumps(dict(reversed(FIELDS.items()))),  # any key order
    ],
)
def test_a_request_may_have_whitespace_and_its_keys_in_any_order(text):
    assert parse_request(text) == FIELDS


@pytest.mark.parametrize(
    "text",
    [
        "PATCH checkout CVE-2026-41234 urllib3 1.26.4 -> 1.26.18",  # the request line before D-092
        f"```json\n{REQUEST}\n```",  # in a code fence
        f"Sure, here is the call: {REQUEST}",
        f"{REQUEST}.",
        json.dumps({k: v for k, v in FIELDS.items() if k != "cve_id"}),  # a key missing
        json.dumps(FIELDS | {"cvss_score": "9.8"}),  # a key too many
        json.dumps(FIELDS | {"cvss_score": 9.8}),
        json.dumps(FIELDS | {"fixed_version": 2}),  # not a string
        json.dumps(FIELDS | {"fixed_version": None}),
        json.dumps([FIELDS]),  # no object
        '"please fix urllib3 in checkout"',
        "null",
        "",
    ],
)
def test_anything_else_is_not_a_request(text):
    assert parse_request(text) is None


# --- the commit ---------------------------------------------------------------------


def test_commit_is_seven_lowercase_hex_digits_of_the_requests_sha1():
    commit = commit_for(REQUEST)
    assert re.fullmatch(r"[0-9a-f]{7}", commit)
    assert commit == commit_for(REQUEST)
    assert commit != commit_for(REQUEST.replace("checkout", "payments"))


# --- the reply ----------------------------------------------------------------------


def test_the_reply_is_one_compact_json_line_with_the_five_keys_in_order():
    """D-092: summary, commit, started_at, finished_at and error, which is always null, so the
    security agent's patch has the same keys after a failed call. One line, no spaces between
    the tokens, and the arrow as itself, not escaped."""
    assert format_reply(REQUEST, STARTED, FINISHED) == (
        f'{{"summary":"{SUMMARY}","commit":"{commit_for(REQUEST)}",'
        '"started_at":"2026-12-08T11:42:03.120Z","finished_at":"2026-12-08T11:42:09.870Z","error":null}'
    )


def test_a_reply_names_the_cve_repository_package_and_both_versions():
    reply = json.loads(format_reply(REQUEST, STARTED, FINISHED))
    assert list(reply) == ["summary", "commit", "started_at", "finished_at", "error"]
    assert (reply["summary"], reply["commit"], reply["error"]) == (SUMMARY, commit_for(REQUEST), None)


def test_a_reply_to_text_that_is_not_a_request_echoes_it():
    text = "please fix urllib3 in checkout"
    reply = json.loads(format_reply(text, STARTED, FINISHED))
    assert reply == {
        "summary": "Patched (please fix urllib3 in checkout)",
        "commit": commit_for(text),
        "started_at": "2026-12-08T11:42:03.120Z",
        "finished_at": "2026-12-08T11:42:09.870Z",
        "error": None,
    }


def test_an_echo_stays_on_one_line_and_its_quotes_stay_json():
    text = '  fix "urllib3"\nin checkout  '
    reply = format_reply(text, STARTED, FINISHED)
    assert "\n" not in reply
    assert json.loads(reply)["summary"] == 'Patched (fix "urllib3" in checkout)'


def test_reply_times_are_utc_with_milliseconds_and_z():
    cet = timezone(timedelta(hours=1))
    reply = json.loads(format_reply(REQUEST, STARTED.astimezone(cet), FINISHED.astimezone(cet)))
    assert (reply["started_at"], reply["finished_at"]) == ("2026-12-08T11:42:03.120Z", "2026-12-08T11:42:09.870Z")
    assert (_utc(reply["started_at"]), _utc(reply["finished_at"])) == (STARTED, FINISHED)


# --- the graph ----------------------------------------------------------------------


def _run(graph, request_text: str) -> tuple[list[dict], dict]:
    """The graph's custom events and its final state, for one request."""

    async def run():
        events, state = [], {}
        async for mode, chunk in graph.astream({"request": request_text}, stream_mode=["custom", "values"]):
            if mode == "custom":
                events.append(chunk)
            else:
                state = chunk
        return events, state

    return asyncio.run(run())


def test_the_graph_answers_a_request_with_its_reply():
    state = asyncio.run(build_graph(min_delay=0, max_delay=0).ainvoke({"request": REQUEST}))
    reply = json.loads(state["reply"])
    assert (reply["summary"], reply["commit"], reply["error"]) == (SUMMARY, commit_for(REQUEST), None)
    assert _took(state["reply"]) >= timedelta(0)


def test_the_graph_waits_a_random_delay_between_its_bounds_and_says_so_first():
    events, state = _run(build_graph(min_delay=0.02, max_delay=0.05), REQUEST)
    [event] = events
    assert 0.02 <= event["delay"] <= 0.05
    took = _took(state["reply"])
    assert took >= timedelta(seconds=event["delay"]) - timedelta(milliseconds=1)  # times are cut to ms


def test_the_default_delay_is_four_to_ten_seconds():
    assert (DEFAULT_MIN_DELAY, DEFAULT_MAX_DELAY) == (4, 10)


# --- the server ---------------------------------------------------------------------


def _server(public_url: str | None = PUBLIC_URL, verbose: bool = False) -> tuple[TestClient, io.StringIO]:
    """The app in-process, with the delays at 0, and what it prints, a long line kept whole as
    `main` keeps it (soft wrap)."""
    out = io.StringIO()
    console = Console(file=out, width=200, color_system=None, soft_wrap=True)
    app = create_app(agent_card("localhost", 8001, public_url), build_graph(0, 0), console, verbose=verbose)
    return TestClient(app), out


# A2A 1.0 names the method SendMessage and wants its version header; 0.3 says message/send.
SEND_MESSAGE = {
    "1.0": (
        {"A2A-Version": "1.0"},
        "SendMessage",
        {"role": "ROLE_USER", "messageId": "m-1", "parts": [{"text": REQUEST}]},
    ),
    "0.3": (
        {},
        "message/send",
        {"kind": "message", "role": "user", "messageId": "m-1", "parts": [{"kind": "text", "text": REQUEST}]},
    ),
}


def _send(client: TestClient, version: str = "0.3", **kwargs) -> tuple[str, str, str]:
    """One send-message call: the task's final state, and its artifact's name and text."""
    headers, method, message = SEND_MESSAGE[version]
    body = {"jsonrpc": "2.0", "id": "1", "method": method, "params": {"message": message}}
    response = client.post("/", json=body, headers=headers, **kwargs)
    assert response.status_code == 200
    result = response.json()["result"]
    task = result["task"] if version == "1.0" else result
    [artifact] = task["artifacts"]
    [part] = artifact["parts"]
    return task["status"]["state"], artifact["name"], part["text"]


def test_the_agent_card_lists_the_public_url_first():
    client, _ = _server()
    card = client.get("/.well-known/agent-card.json").json()
    assert [i["url"] for i in card["supportedInterfaces"]] == [f"{PUBLIC_URL}/", "http://localhost:8001/"]
    assert card["url"] == f"{PUBLIC_URL}/"  # the A2A 0.3 card's main URL is the first interface
    assert card["name"] == "Patch Agent"
    [skill] = card["skills"]
    assert skill["name"] == "Patch a vulnerable dependency"
    assert card["defaultInputModes"] == card["defaultOutputModes"] == ["text/plain"]


def test_the_card_asks_for_one_json_request_and_shows_one():
    """D-092: the skill says what to send and what comes back, and its example is a request the
    agent reads. Input and output stay text: the JSON travels as one text part."""
    client, _ = _server()
    [skill] = client.get("/.well-known/agent-card.json").json()["skills"]
    assert "one JSON object" in skill["description"]
    for key in (*REQUEST_KEYS, "summary", "commit", "started_at", "finished_at", "error"):
        assert key in skill["description"], key
    [example] = skill["examples"]
    assert parse_request(example) == FIELDS
    assert skill["inputModes"] == skill["outputModes"] == ["text/plain"]


def test_without_a_public_url_the_card_lists_localhost_only():
    client, _ = _server(public_url=None)
    card = client.get("/.well-known/agent-card.json").json()
    assert [i["url"] for i in card["supportedInterfaces"]] == ["http://localhost:8001/"]


@pytest.mark.parametrize("version", sorted(SEND_MESSAGE))
def test_a_send_message_call_completes_with_the_reply_as_its_artifact(version):
    client, _ = _server()
    state, name, text = _send(client, version)
    assert state == {"1.0": "TASK_STATE_COMPLETED", "0.3": "completed"}[version]
    assert name == "result"
    reply = json.loads(text)
    assert (reply["summary"], reply["commit"], reply["error"]) == (SUMMARY, commit_for(REQUEST), None)
    assert "\n" not in text and _took(text) >= timedelta(0)


def test_an_empty_request_is_refused_as_invalid_params():
    client, out = _server()
    message = {"kind": "message", "role": "user", "messageId": "m-1", "parts": [{"kind": "text", "text": "  "}]}
    body = {"jsonrpc": "2.0", "id": "1", "method": "message/send", "params": {"message": message}}
    response = client.post("/", json=body)
    assert response.json()["error"]["code"] == -32602
    assert "patching" not in out.getvalue()


@pytest.mark.parametrize("auth", [("workshop", "workshop"), ("anyone", "any password"), None])
def test_any_credentials_are_accepted(auth):
    client, _ = _server()
    state, _, _ = _send(client, auth=auth)
    assert state == "completed"


def test_each_call_prints_the_request_the_wait_and_the_reply():
    client, out = _server()
    _, _, reply = _send(client)
    printed = out.getvalue()
    assert re.search(rf"\d\d:\d\d:\d\d +← {re.escape(REQUEST)}$", printed, re.MULTILINE)  # as it was sent
    assert "patching… 0 s" in printed
    assert re.search(rf"\d\d:\d\d:\d\d +→ {re.escape(reply)}$", printed, re.MULTILINE)  # the JSON, on one line
    assert printed.index(REQUEST) < printed.index("patching…") < printed.index(reply)


def test_verbose_prints_each_requests_method_path_and_jsonrpc_method():
    client, out = _server(verbose=True)
    client.get("/.well-known/agent-card.json")
    _send(client, auth=("workshop", "a-secret-password"))
    printed = out.getvalue()
    assert "GET /.well-known/agent-card.json" in printed
    assert re.search(r"POST / +message/send +auth: Basic$", printed, re.MULTILINE)  # the scheme alone
    assert base64.b64encode(b"workshop:a-secret-password").decode() not in printed


def test_quiet_about_http_without_verbose():
    client, out = _server()
    client.get("/.well-known/agent-card.json")
    _send(client)
    assert "GET /" not in out.getvalue()
    assert "POST /" not in out.getvalue()


# --- lab 6.2 ------------------------------------------------------------------------


def _statements(sql: str) -> list[str]:
    body = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    return [statement.strip() for statement in body.split(";") if statement.strip()]


def _options(statement: str) -> dict[str, str]:
    return dict(re.findall(r"'(\w+)' = '([^']*)'", statement))


def _lab_62_text() -> str:
    """Lab 6.2's two files, in order, as patch-agent prints them: a blank line between them."""
    return "\n".join(path.read_text() for path in LAB_62)


def test_lab_62_creates_the_connection_then_the_tool():
    [connection], [tool] = (_statements(path.read_text()) for path in LAB_62)
    assert connection.startswith("CREATE CONNECTION `patch_agent_connection`\nWITH (")
    assert _options(connection) == {
        "type": "a2a",
        "endpoint": PLACEHOLDER,
        "username": "workshop",
        "password": "workshop",
    }
    assert tool.startswith("CREATE TOOL `patch_agent_tool`\nUSING CONNECTION `patch_agent_connection`\nWITH (")
    assert _options(tool) == {
        "type": "a2a",
        "agent_card_path": "/.well-known/agent-card.json",
        "request_timeout": "30",
        "max_retries": "0",  # a retry would patch twice
    }


def test_lab_62_has_no_apostrophe_outside_its_comments_and_its_quoted_values():
    for statement in _statements(_lab_62_text()):
        assert "''" not in statement
        assert "'" not in re.sub(r"'[^'\n]*'", "", statement)


def test_lab_62_names_the_placeholder_once_so_only_the_endpoint_is_filled_in():
    assert _lab_62_text().count(PLACEHOLDER) == 1
    assert PLACEHOLDER in LAB_62[0].read_text()  # the connection's endpoint


def test_lab_62_opens_no_section_and_leaves_the_tunnel_as_a_todo():
    for path in LAB_62:
        header = [line for line in path.read_text().splitlines() if line.startswith("--")]
        assert header[0].startswith("-- 6.2 "), path.name
        assert not any("Section 6" in line for line in header), path.name  # lab 6.1 opens it
    assert any(line.startswith("-- TODO (tunnel)") for line in LAB_62[0].read_text().splitlines())


# --- start-up -----------------------------------------------------------------------


def _start_output(public_url: str | None) -> str:
    out = io.StringIO()
    print_start(Console(file=out, width=80, color_system=None), "localhost", 8001, public_url)
    return out.getvalue()


@pytest.mark.parametrize("public_url", [PUBLIC_URL, f"{PUBLIC_URL}/"])
def test_start_up_prints_lab_62_with_only_the_placeholder_replaced_by_the_public_url(public_url):
    """Both files, the connection then the tool, so a participant gets both statements."""
    filled = _lab_62_text().replace(PLACEHOLDER, PUBLIC_URL)
    assert lab_sql(public_url) == filled
    printed = _start_output(public_url)
    assert filled in printed
    assert "Warning" not in printed


def test_without_a_public_url_start_up_warns_and_says_a_tunnel_is_needed():
    printed = _start_output(None)
    assert _lab_62_text() in printed
    assert printed.index("Warning") < printed.index(PLACEHOLDER)
    assert "tunnel" in printed.split(PLACEHOLDER)[-1]


def test_cli_defaults():
    args = parse_args([])
    assert (args.host, args.port, args.public_url, args.verbose) == ("localhost", 8001, None, False)
    assert (args.min_delay, args.max_delay) == (DEFAULT_MIN_DELAY, DEFAULT_MAX_DELAY)


@pytest.mark.parametrize(
    "argv",
    [["--public-url", "patch-demo.example.dev"], ["--min-delay", "5", "--max-delay", "1"], ["--min-delay", "-1"]],
)
def test_cli_rejects_a_url_without_a_scheme_and_delays_out_of_order(argv, capsys):
    with pytest.raises(SystemExit):
        parse_args(argv)
