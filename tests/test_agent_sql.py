"""The agent files must keep the contract the agents, the tables and the scorer share.

Section 4 has one agent per use case (D-072): the release agent answers web-gateway's
error-rate breaches, the health agent every anomaly the ARIMA detector flags on payments, each
from one INSERT into its use case's own table, `web_gateway_decisions` or `payments_decisions`
(D-091), the two of one shape. `uv run evaluate` reads them, so the column list, the allowed
actions, the output format and the routing rules exist in several places at once (two prompts,
two INSERTs, two DDLs, one scorer). These tests fail when they drift apart. Both agents answer
one JSON object, an action, a target and a reason, and read one, which their INSERTs build with
JSON_OBJECT and parse once with JSON_VALUE (D-092); their prompts show example answers but no
example input.

Section 5 (D-068) has two ticket classifiers, one per SLA lane (D-089), both in lab 5.1: the
P1 classifier (5.1.0) and the non-P1 classifier (5.1.1). Each answers one JSON object, a severity
and a reason, with the same output format and the same rules, and reads the ticket as one JSON
object (D-092). The P1 one has a HIGH, a plain LOW and a shouting LOW example filled in from the
approved ticket templates; the non-P1 one is told that every ticket was filed as P2 or P3, and has
a P2 or P3 HIGH, written calmly, and two LOW examples, none of them taken from the templates. Each
INSERT reads `support_tickets` with its own priority filter below the LATERAL join and writes
every verdict to `ticket_verdicts`, parsed the way the 4.3 INSERTs parse an action; lab 5.2's
router (tests/test_sql_pipeline.py) splits them. The ticket responder (5.3) answers an action and
a reason, never a target, with one example per action: two P1s filled in from the templates and a
P3 written for the prompt. It reads the ticket and the classifier's reason, as classifier_said.
Its INSERT writes its own table, `checkout_decisions` (D-073): one decision per HIGH verdict, the
ticket's time, id, source and subject, then the action, the reason and the raw answer. Only the
4.3 INSERTs write `web_gateway_decisions` and `payments_decisions`, one each. The rules each
INSERT follows are keyed by its file, and the contracts and allowed answers by its agent.

Section 6 (D-070) adds the security agent (6.3), the only agent with a tool. It answers one
JSON object and reads one too (D-092): an action, `PATCH` or `DISMISS`, a reason
and a patch. On `PATCH` it calls lab 6.2's `patch_agent_tool` with the JSON request
`scripts.patchagent.reply` parses and puts the patch agent's JSON reply, unchanged, as its
patch. Its examples are one `PATCH` and one `DISMISS` per reason, each an approved critical
finding template filled in with a real advisory and shown as the JSON input lab 6.4 builds
with JSON_OBJECT. Lab 6.4's INSERT parses the answer once, with JSON_VALUE, and writes its
decision to `code_security_decisions`: the action, the reason, and the commit and the patch's
start and finish read out of the patch, then a patch status it works out itself.

Every agent answers one JSON object and reads one (D-092), and D-092's four static checks run
over every agent in CONTRACTS: each example answer is in its agent's contract, each INSERT reads
only paths of that contract, the patch agent's reply has the keys of the security agent's patch,
and each example input has the keys its INSERT's JSON_OBJECT builds.

The four INSERTs into a decisions table build their JSON_OBJECT once, as the column agent_input of
the derived table the LATERAL join reads, hand that column to AI_RUN_AGENT and carry it into
their table's agent_input, just before raw_response, so a decision records what its agent was
given (D-093). The two classifiers keep theirs inside the call: ticket_verdicts has no agent_input.
"""

import difflib
import itertools
import json
import re
import string
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pytest

from opsgen import finding_templates
from opsgen.finding_templates import ARCHIVED, DEV_ONLY, DISMISS, DISMISS_REASONS, NOT_CALLED, PATCH, FindingTemplate
from opsgen.ticket_templates import POOLS, TEMPLATES, Template
from scripts.evaluation.decisions import ACTIONS as METRIC_ACTIONS
from scripts.evaluation.decisions import (
    AGENT_FOR_TRIGGER,
    ALLOWED_ACTIONS,
    HEALTH_AGENT,
    INVESTIGATE_UPSTREAM,
    OBSERVE,
    RELEASE_AGENT,
    ROLLBACK,
)
from scripts.evaluation.tickets import HIGH, LOW, RESPONDER_ACTIONS, SCALE_OUT, TICKET_RESPONDER
from scripts.patchagent.graph import DEFAULT_MAX_DELAY, DEFAULT_MIN_DELAY
from scripts.patchagent.reply import REQUEST_KEYS, format_reply, parse_request

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"

P1_CLASSIFIER = "p1_ticket_classifier"  # lab 5.1, the P1 lane (D-068, D-089)
NON_P1_CLASSIFIER = "non_p1_ticket_classifier"  # lab 5.1 too, the P2 and P3 lane (D-089)
CLASSIFIERS = (P1_CLASSIFIER, NON_P1_CLASSIFIER)
SECURITY_AGENT = "security_agent"  # lab 6.3 (D-070)
AGENT_FILES = {
    RELEASE_AGENT: "03_create_agent_release_agent.sql",
    HEALTH_AGENT: "03_create_agent_health_agent.sql",
    P1_CLASSIFIER: "02_create_agent_p1_ticket_classifier.sql",
    NON_P1_CLASSIFIER: "03_create_agent_non_p1_ticket_classifier.sql",
    TICKET_RESPONDER: "09_create_agent_ticket_responder.sql",
    SECURITY_AGENT: "07_create_agent_security_agent.sql",
}
TOOL_FILE = "06_create_tool_patch_agent_tool.sql"  # the tool the security agent calls
# Each INSERT: the agent it calls and the table it reads. Lab 4.3 is one INSERT per use case
# (D-072): web-gateway's error-rate breaches (lab 2.2's table, D-067) to the release agent, and
# every payments anomaly (lab 2.5's) to the health agent. Both classifiers read support_tickets,
# each with its own priority filter (D-089), and the responder the verdicts lab 5.2 routes to
# ticket_triage (D-068). The security agent reads lab 6.1's critical findings (D-070).
INSERTS = {
    "05_insert_web_gateway_decisions.sql": (RELEASE_AGENT, "service_error_rate"),
    "05_insert_payments_decisions.sql": (HEALTH_AGENT, "service_health"),
    "04_insert_ticket_verdicts_p1.sql": (P1_CLASSIFIER, "support_tickets"),
    "05_insert_ticket_verdicts_non_p1.sql": (NON_P1_CLASSIFIER, "support_tickets"),
    "11_insert_checkout_decisions.sql": (TICKET_RESPONDER, "ticket_triage"),
    "09_insert_code_security_decisions.sql": (SECURITY_AGENT, "critical_cves"),
}
RELEASE_INSERT, HEALTH_INSERT, P1_INSERT, NON_P1_INSERT, RESPONDER_INSERT, SECURITY_INSERT = INSERTS
# The 4.3 INSERTs: one decision per flagged window, each into its use case's own table (D-091).
METRIC_INSERTS = (RELEASE_INSERT, HEALTH_INSERT)
METRIC_TABLES = {RELEASE_INSERT: "web_gateway_decisions", HEALTH_INSERT: "payments_decisions"}
# Each classifier INSERT and the priority filter that makes its lane (D-089).
CLASSIFIER_INSERTS = {P1_INSERT: "`priority` = 'P1'", NON_P1_INSERT: "`priority` <> 'P1'"}
# The INSERTs whose agent sees only some of the rows they read: the 4.3 INSERTs, the two
# classifiers (one priority lane each) and the responder (HIGH verdicts only). The security
# agent has no filter: lab 6.1 kept only the critical findings.
FILTERED_INSERTS = (*METRIC_INSERTS, *CLASSIFIER_INSERTS, RESPONDER_INSERT)
TABLE_FILES = {name: f"*_create_table_{table}.sql" for name, table in METRIC_TABLES.items()}
TICKET_TABLE_FILE = "10_create_table_checkout_decisions.sql"  # lab 5.3's own table (D-073)

# Every agent answers one JSON object and reads one (D-092), each with its answer's contract
# (spec decision 2): its keys in order, each with None, or the keys of the object it holds. The
# first key holds the answer, one of ALLOWED_ANSWERS. The metric agents answer brief section
# 5.5's action, target and reason, as D-034 cut it down; each classifier a severity and a reason;
# the responder an action and a reason, never a target (D-068). The security agent's patch is the
# patch agent's JSON reply, copied unchanged, or after a failed call an object of the same keys,
# all null but error (D-070, D-092).
PATCH_KEYS = ("summary", "commit", "started_at", "finished_at", "error")
CONTRACTS = {
    RELEASE_AGENT: {"action": None, "target": None, "reason": None},
    HEALTH_AGENT: {"action": None, "target": None, "reason": None},
    P1_CLASSIFIER: {"severity": None, "reason": None},
    NON_P1_CLASSIFIER: {"severity": None, "reason": None},
    TICKET_RESPONDER: {"action": None, "reason": None},
    SECURITY_AGENT: {"action": None, "reason": None, "patch": PATCH_KEYS},
}
# What an agent's first key (D-092) may say: a metric agent's action as the scorer accepts it (the
# release agent's two, the health agent's three, D-072), a classifier's verdict, the responder's
# action (its three, scored with its own table since D-073), or the security agent's action, which
# the CVE answer key also uses.
ALLOWED_ANSWERS = {
    **ALLOWED_ACTIONS,
    P1_CLASSIFIER: (HIGH, LOW),
    NON_P1_CLASSIFIER: (HIGH, LOW),
    TICKET_RESPONDER: RESPONDER_ACTIONS,
    SECURITY_AGENT: (PATCH, DISMISS),
}
# Every action an agent may decide, in either decisions table (D-073): no INSERT may accept
# another agent's.
ACTIONS = (*METRIC_ACTIONS, SCALE_OUT)
# What each agent's INSERT writes for a failed call or an answer it can't use (spec decision 1,
# D-093): one value per agent, named after it, so a wrong decision says whose output to check.
INVALID_VALUES = {
    RELEASE_AGENT: "INVALID_CHECK_RELEASE_AGENT_OUTPUT",
    HEALTH_AGENT: "INVALID_CHECK_HEALTH_AGENT_OUTPUT",
    P1_CLASSIFIER: "INVALID_CHECK_P1_TICKET_CLASSIFIER_OUTPUT",
    NON_P1_CLASSIFIER: "INVALID_CHECK_NON_P1_TICKET_CLASSIFIER_OUTPUT",
    TICKET_RESPONDER: "INVALID_CHECK_TICKET_RESPONDER_OUTPUT",
    SECURITY_AGENT: "INVALID_CHECK_SECURITY_AGENT_OUTPUT",
}
# D-034's eight. D-068 added a ticket_id for the responder's decisions, and D-073 took them,
# and it, to their own table.
# D-093 added agent_input, the JSON object the agent was given, just before raw_response.
DECISION_COLUMNS = (
    "window_end", "service_name", "agent_name", "trigger",
    "action", "target", "reason", "agent_input", "raw_response",
)  # fmt: skip
# D-073: the ticket as ticket_triage has it (when, which, from where, about what), then the
# decision. No window, agent, trigger or target: a ticket has none of them. D-093: then what the
# responder was given, before its raw answer.
TICKET_DECISION_COLUMNS = (
    "event_time", "ticket_id", "source", "subject", "action", "reason", "agent_input", "raw_response",
)  # fmt: skip
# The INSERTs that write a decisions table, which keep their agent's input as agent_input (D-093),
# each with the alias of the derived table its LATERAL join reads.
AGENT_INPUT_INSERTS = {RELEASE_INSERT: "h", HEALTH_INSERT: "h", RESPONDER_INSERT: "tr", SECURITY_INSERT: "f"}


def read(name: str) -> str:
    """A sql/ file by its name, which is unique across sql/ and its service folders (or by a glob
    that matches one, as `*_create_table_<table>.sql` does a table's DDL)."""
    (path,) = SQL.rglob(name)
    return path.read_text()


def _prompt(sql: str) -> str:
    """An agent file's USING PROMPT string, without its quotes. It ends before USING TOOLS, if
    the agent has tools, or before WITH."""
    start = sql.index("USING PROMPT '") + len("USING PROMPT '")
    return sql[start : start + re.search(r"'\n(?:USING TOOLS [^\n]+\n)?WITH \(\n", sql[start:]).start()]


def _agent_prompt(agent: str) -> str:
    return _prompt(read(AGENT_FILES[agent]))


def _written_columns(sql: str) -> list[str]:
    """The columns of the table an INSERT writes, from that table's DDL."""
    table = re.search(r"INSERT INTO `(\w+)`", sql).group(1)
    return re.findall(r"^\s+`(\w+)`", read(f"*_create_table_{table}.sql"), re.MULTILINE)


def _select_items(sql: str) -> list[str]:
    """An INSERT's values, split at the select list's top-level commas."""
    head = sql[sql.index("INSERT INTO") : sql.index("FROM (")]
    body = head[head.index("SELECT") + len("SELECT") :]
    items, depth, item = [], 0, ""
    for ch in body:
        depth += (ch == "(") - (ch == ")")
        if ch == "," and depth == 0:
            items.append(item.strip())
            item = ""
        else:
            item += ch
    return [*items, item.strip()]


def _call_argument(sql: str) -> str:
    """The expression an INSERT hands AI_RUN_AGENT after the agent's name, as written."""
    call = sql[sql.index("AI_RUN_AGENT(") : sql.index(")) AS a(")]
    return call[call.index("',") + 2 :]


def _agent_input(sql: str) -> str:
    """What the agent reads: the JSON_OBJECT an INSERT hands AI_RUN_AGENT. A decisions INSERT
    hands it its derived table's agent_input column (D-093), so for those this is the JSON_OBJECT
    that column is built from."""
    argument = _call_argument(sql)
    if not re.fullmatch(r"\s+\w+\.`agent_input`\s+", argument):
        return argument
    [built] = re.findall(r"\n(\s+JSON_OBJECT\(\n.*?\n\s+\)) AS `agent_input`\n", sql, re.DOTALL)
    return built


@pytest.fixture(scope="module", params=METRIC_INSERTS)
def metric_table(request) -> tuple[str, str]:
    """A 4.3 INSERT and its table's DDL: each test on the table runs on both."""
    return request.param, read(TABLE_FILES[request.param])


def test_every_agent_answers_one_json_object():
    """D-092: every agent has a contract, and every INSERT calls one of them."""
    assert sorted(CONTRACTS) == sorted(AGENT_FILES)
    assert {agent for agent, _ in INSERTS.values()} == set(CONTRACTS)


def _examples(prompt: str) -> list[tuple[str, str]]:
    """(action, the example's text) for every `Correct <ACTION> example:` block."""
    head = prompt[: prompt.index("\n---\n")]
    parts = re.split(r"Correct (\w+) example:", head)
    return list(zip(parts[1::2], parts[2::2], strict=True))


# --- the JSON agents: one object out, one object in (D-092) ------------------------------

_JSON_OUTPUT_FORMAT = (
    "OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, "
    "no code fences, no headings, no text before or after it. Always give every key, in this order:\n"
)


@pytest.mark.parametrize("agent", CONTRACTS)
def test_a_json_prompt_opens_with_its_contract(agent):
    """Spec decisions 1 and 5: the output format comes first and is the contract, a bullet per key
    in its order, the first naming the allowed answers and reason one or two sentences on one
    line; null for what does not apply, never an omitted key or an empty string. Nothing is left
    of the labeled lines the agents answered before D-092, and no example labels its answer: the
    model copied an `Answer:` label into its own answers in the first live run (2026-12-05)."""
    prompt = _agent_prompt(agent)
    assert prompt.startswith(_JSON_OUTPUT_FORMAT)
    head = prompt[: prompt.index("\n\nCorrect ")]
    bullets = re.findall(r"^- (\w+): (.+)$", head, re.MULTILINE)
    assert [key for key, _ in bullets] == list(CONTRACTS[agent])
    assert set(re.findall(r'"(\w+)"', bullets[0][1])) == set(ALLOWED_ANSWERS[agent])
    assert dict(bullets)["reason"] == "one or two sentences, plain text on one line, under 500 characters"
    assert head.endswith("\nUse null for a value that does not apply. Never omit a key, never write an empty string.")
    for label in ("Action:", "Target:", "Severity:", "Reason:", "Patch:", "Answer:", "labeled lines", " line must be "):
        assert label not in prompt, label


def _json_examples(agent: str) -> list[tuple[str, dict | None, dict]]:
    """(answer, input, answer object) for every `Correct <ANSWER> example:` of a JSON agent: its
    Input line read as JSON, or None when the prompt shows no input, and its answer read as JSON:
    the one line that is a bare JSON object, with no label, as the agent must write it. Each is
    one line holding one JSON object."""
    found = []
    for answer, text in _examples(_agent_prompt(agent)):
        inputs = re.findall(r"^Input: (.*)$", text, re.MULTILINE)
        [given] = [json.loads(line) for line in re.findall(r"^(\{.*)$", text, re.MULTILINE)]
        assert len(inputs) <= 1 and isinstance(given, dict), text
        shown = json.loads(inputs[0]) if inputs else None
        assert shown is None or isinstance(shown, dict), text
        found.append((answer, shown, given))
    return found


@pytest.mark.parametrize("agent", CONTRACTS)
def test_every_example_answer_is_one_json_object_in_its_agents_contract(agent):
    """D-092's first check: one example per allowed answer, and each answer one JSON object with
    exactly its contract's keys, in order. The first holds the example's answer; reason is one
    line under 500 characters; a key that holds an object has that object's keys or is null; and
    no value is an empty string."""
    contract = CONTRACTS[agent]
    first = next(iter(contract))
    examples = _json_examples(agent)
    assert {answer for answer, _, _ in examples} == set(ALLOWED_ANSWERS[agent])
    for answer, _, given in examples:
        assert list(given) == list(contract), answer
        assert given[first] == answer, answer
        reason = given["reason"]
        assert isinstance(reason, str) and 0 < len(reason) < 500 and "\n" not in reason, answer
        for key, keys in contract.items():
            assert given[key] != "", (answer, key)
            if keys is not None:
                assert given[key] is None or list(given[key]) == list(keys), (answer, key)


def _contract_paths(agent: str) -> set[str]:
    """Every $.path an agent's answer has: each key, or each key of the object a key holds."""
    paths = set()
    for key, keys in CONTRACTS[agent].items():
        paths |= {f"$.{key}.{inner}" for inner in keys} if keys else {f"$.{key}"}
    return paths


@pytest.mark.parametrize("name", INSERTS)
def test_every_json_insert_reads_only_paths_of_its_agents_contract(name):
    """D-092's second check: JSON_VALUE only ever on the answer stripped of its code fence, each
    path read once,
    and every path one the agent's contract has, so a renamed key cannot read null for ever."""
    agent, _ = INSERTS[name]
    sql = read(name)
    paths = re.findall(r"JSON_VALUE\(r\.`answer`, '([^']+)'\)", sql)
    assert paths, name
    assert sql.count("JSON_VALUE(") == len(paths) == len(set(paths)), name
    assert set(paths) <= _contract_paths(agent), set(paths) - _contract_paths(agent)


def test_the_patch_agent_replies_exactly_the_keys_of_the_security_agents_patch():
    """D-092's third check: patch-agent's reply, to a request it reads and to one it echoes, has
    the keys the security agent's contract has under patch, in order, and so does the failure
    object the prompt gives for a failed call, all null but error. So every $.patch path lab 6.4
    reads is in every patch the agent copies or writes."""
    keys = list(CONTRACTS[SECURITY_AGENT]["patch"])
    started = datetime(2026, 12, 8, 11, 42, 3, 120_000, tzinfo=timezone.utc)
    finished = datetime(2026, 12, 8, 11, 42, 9, 870_000, tzinfo=timezone.utc)
    request = json.dumps(dict.fromkeys(REQUEST_KEYS, "x"))
    for request_text in (request, "please bump urllib3 in checkout to 1.26.18"):
        assert list(json.loads(format_reply(request_text, started, finished))) == keys, request_text
    [failure] = re.findall(r'\{"summary":null[^\n}]*\}', _agent_prompt(SECURITY_AGENT))
    failure = json.loads(failure)
    assert list(failure) == keys
    assert [key for key, value in failure.items() if value is not None] == ["error"]


def _built_keys(sql: str) -> list[tuple[str, str]]:
    """(key, value) for each pair of the JSON_OBJECT a JSON INSERT hands its agent, in order."""
    return re.findall(r"^\s+KEY '(\w+)' VALUE (.+?),?$", _agent_input(sql), re.MULTILINE)


@pytest.mark.parametrize("name", INSERTS)
def test_every_example_input_has_the_keys_its_insert_builds(name):
    """D-092's fourth check: an example shows the agent its input as the INSERT's JSON_OBJECT
    builds it, key for key, in order. A prompt that shows no input has nothing to compare."""
    agent, _ = INSERTS[name]
    built = [key for key, _ in _built_keys(read(name))]
    assert built, name
    for answer, shown, _ in _json_examples(agent):
        if shown is not None:
            assert list(shown) == built, answer


FENCE_STRIP = "REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`"


@pytest.mark.parametrize("name", INSERTS)
def test_a_json_insert_strips_a_code_fence_once_before_it_parses(name):
    """D-092, amended on 2026-12-05: the model wraps its JSON in a ```json fence despite the
    prompt, so the innermost SELECT, the one that calls the agent, strips it once with two
    REPLACEs and no regex, and the parse level reads answer and never the raw response, which it
    only passes on as raw_response."""
    sql = read(name)
    assert sql.count("REPLACE(") == 2 and f"\n      a.`agent_status`, a.`agent_response`,\n      {FENCE_STRIP}\n" in sql
    assert "a.`agent_response`" not in _parse_level(sql)
    assert _parse_level(sql).count("r.`agent_response`") == 1
    assert sql.rstrip().endswith("\n  ) r\n) p;")


@pytest.mark.parametrize("name", INSERTS)
def test_a_json_insert_parses_once_and_its_outer_select_only_decides(name):
    """Spec decision 6: no regex, no CONCAT and no COALESCE to N/A anywhere in the statement. The
    response is read at the parse level only, with is_valid there (the call succeeded and the
    response is one JSON object and nothing else), and the outer SELECT holds only CASEs on
    is_valid, TO_TIMESTAMPs, literals and the parsed names."""
    sql = read(name)
    body = sql[sql.index("INSERT INTO") :]
    for gone in ("REGEXP", "CONCAT", "COALESCE"):
        assert gone not in body, gone
    assert "(r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT) AS `is_valid`" in body
    for item in _select_items(sql):
        assert "agent_response" not in item and "JSON_VALUE" not in item, item
        assert re.fullmatch(r"`\w+`|'[^']*'|(?:CASE\b|TO_TIMESTAMP\(`\w+`, ).*", item, re.DOTALL), item
        assert not item.startswith("CASE") or "WHEN `is_valid` AND " in item, item


# --- agent_input: what the agent was given, kept with its decision (D-093) ------------------


def test_exactly_the_four_decisions_inserts_write_an_agent_input():
    """Spec decision 4: the four decisions tables have agent_input, and their four INSERTs are
    the ones AGENT_INPUT_INSERTS names. The classifiers' ticket_verdicts has none, nor do the
    router's two queues, and the classifier INSERTs keep their JSON_OBJECT inside the call."""
    writes = {name for name in INSERTS if "agent_input" in _written_columns(read(name))}
    assert writes == set(AGENT_INPUT_INSERTS)
    for table in ("ticket_verdicts", "ticket_triage", "ticket_backlog"):
        assert "agent_input" not in read(f"*_create_table_{table}.sql"), table
    for name in CLASSIFIER_INSERTS:
        assert "agent_input" not in read(name), name
        assert _call_argument(read(name)).lstrip().startswith("JSON_OBJECT(\n"), name


@pytest.mark.parametrize("name", AGENT_INPUT_INSERTS)
def test_a_decisions_insert_gives_the_agent_and_its_table_the_same_agent_input(name):
    """Spec decision 4: the JSON_OBJECT is built once, as the column agent_input of the derived
    table the LATERAL join reads; AI_RUN_AGENT gets that column, and the levels above pass the same
    column on, unchanged, to the sink's agent_input, just before raw_response. agent_input is
    named five times and nowhere else: built, called with, passed on twice and written."""
    alias = AGENT_INPUT_INSERTS[name]
    sql = read(name)
    body = sql[sql.index("INSERT INTO") :]
    assert _call_argument(sql) == f"\n      {alias}.`agent_input`\n    "
    derived = body[body.index("    FROM (\n      SELECT\n") : body.index(f"\n    ) {alias},\n    LATERAL TABLE(")]
    assert derived.count("\n        JSON_OBJECT(\n") == 1 and derived.count("\n        ) AS `agent_input`\n") == 1
    assert f", {alias}.`agent_input`,\n      a.`agent_status`, a.`agent_response`,\n" in body
    assert _parse_level(sql).endswith("\n    r.`agent_input`,\n    r.`agent_response` AS `raw_response`")
    written = dict(zip(_written_columns(sql), _select_items(sql), strict=True))
    assert written["agent_input"] == "`agent_input`"
    assert list(written)[-2:] == ["agent_input", "raw_response"]
    assert body.count("agent_input") == body.count("`agent_input`") == 5


@pytest.mark.parametrize("name", AGENT_INPUT_INSERTS)
def test_a_decisions_table_keeps_agent_input_nullable_before_raw_response(name):
    """Spec decision 4: `agent_input` STRING, nullable (a team's own INSERT must give the column,
    but NULL will do), just before raw_response, its comment saying it is the JSON object the
    agent was given."""
    table = re.search(r"INSERT INTO `(\w+)`", read(name)).group(1)
    ddl = read(f"*_create_table_{table}.sql")
    line = re.search(r"^  `agent_input` (.+)$", ddl, re.MULTILINE).group(1)
    assert re.fullmatch(r"STRING COMMENT 'The JSON object the [a-z ]+ was given, as the INSERT passed it to "
                        r"AI_RUN_AGENT',", line), line  # fmt: skip
    assert re.findall(r"^  `(\w+)` ", ddl, re.MULTILINE)[-2:] == ["agent_input", "raw_response"]


# --- lab 4.2: the release agent and the health agent (D-072, D-092) -------------------------


def _answers(agent: str) -> list[tuple[str, dict]]:
    """(answer, the answer object) for every example of a JSON agent, in the prompt's order."""
    return [(answer, given) for answer, _, given in _json_examples(agent)]


@pytest.mark.parametrize("agent", (RELEASE_AGENT, HEALTH_AGENT))
def test_a_metric_agent_file_spells_out_its_contract(agent):
    """Spec decision 2 (D-092): a comment block just above CREATE AGENT gives the answer's
    contract, its actions as the scorer accepts them, and when target is null. The prompt shows
    no example input, only example answers: the INSERT builds the input (checked below)."""
    sql = read(AGENT_FILES[agent])
    block = sql[sql.index("-- The answer's contract (D-092)") : sql.index("\nCREATE AGENT ")]
    actions = "|".join(f'"{action}"' for action in ALLOWED_ANSWERS[agent])
    assert f'{{"action":{actions},"target":"<version>"|null,"reason":"<one or two sentences>"}}' in block
    assert "copied from previous_version, for ROLLBACK, and\n-- null for " in block
    for answer, shown, _ in _json_examples(agent):
        assert shown is None, answer
    target = "the version to roll back to, copied from previous_version, if action is ROLLBACK; otherwise null"
    assert f"\n- target: {target}\n" in _agent_prompt(agent)


@pytest.mark.parametrize("agent", (RELEASE_AGENT, HEALTH_AGENT))
def test_a_metric_agent_rules_name_keys_its_insert_builds(agent):
    """Spec decision 5 (D-092): the rules name the input's keys, not labels: last_change,
    seconds_since_deploy and previous_version (not null, copied into target), and the trigger
    (checked per agent). Every key the prompt names is one its INSERT builds, so a renamed key
    cannot leave a rule about nothing."""
    [insert] = [name for name, (a, _) in INSERTS.items() if a == agent]
    built = {key for key, _ in _built_keys(read(insert))}
    prompt = _agent_prompt(agent)
    named = set(re.findall(r"\b[a-z]+(?:_[a-z]+)+\b", prompt))
    assert {"last_change", "seconds_since_deploy", "previous_version"} <= named <= built, named - built
    assert "trigger" in built
    assert "Each input is one JSON object for one 10-second window of " in prompt
    for label in ("Last Change", "Seconds Since Deploy", "Previous Version", "Trigger", "N/A", "Target line",
                  "Action line"):  # fmt: skip
        assert label not in prompt, label


def test_the_release_agent_answers_web_gateway_error_rate_breaches_alone():
    """D-072: one agent per use case. The release agent is web-gateway's, its one trigger is
    ERROR_RATE_HIGH, its rule is the one it always had (a recent deploy with a previous version is
    rolled back, anything else observed), and nothing in its prompt is about payments, latency or
    the ARIMA detector, which are the health agent's."""
    prompt = _agent_prompt(RELEASE_AGENT)
    assert "The service you watch is web-gateway." in prompt
    assert "(trigger is ERROR_RATE_HIGH)" in prompt and "at least 25 percent of its requests" in prompt
    rollback, observe, strict = (
        prompt.index(s) for s in ("1. ROLLBACK — only when ALL THREE hold: ", "2. OBSERVE — ", "STRICT VALUES")
    )
    assert rollback < observe < strict
    for condition in ("last_change is DEPLOY", "seconds_since_deploy is less than 600", "previous_version is not null",
                      "Copy previous_version into target exactly as given."):  # fmt: skip
        assert condition in prompt[rollback:observe], condition
    assert "target is null unless action is ROLLBACK." in prompt[strict:]
    for gone in ("payments", "latency", "ML_DETECT_ANOMALIES", "TRAFFIC_"):
        assert gone.lower() not in prompt.lower(), gone


def test_the_release_agent_rolls_back_a_fresh_deploy_and_observes_an_old_one():
    """Spec decision 2: a ROLLBACK to 3.4.3 right after a deploy, and an OBSERVE on a breach whose
    last deploy went live 41 minutes ago, so there is no recent release to blame. Each states a
    breach as the input gives it: the failed requests out of the total, and that rate against the
    threshold."""
    examples = _answers(RELEASE_AGENT)
    assert [action for action, _ in examples] == [ROLLBACK, OBSERVE]
    for action, given in examples:
        failed, total, rate = re.search(
            r"^Web-gateway failed (\d+) of (\d+) requests in this window, an error rate of ([\d.]+) percent "
            r"against a threshold of 25 percent",
            given["reason"],
        ).groups()
        assert round(100 * int(failed) / int(total), 1) == float(rate) >= 25, action
    (_, rollback), (_, observe) = examples
    assert rollback["target"] == "3.4.3" and "went live 10 seconds ago" in rollback["reason"]
    assert observe["target"] is None and "went live 41 minutes ago" in observe["reason"]


def test_examples_put_each_trigger_on_a_service_that_gets_it():
    """D-067, D-068, D-072: web-gateway's only incident is an error-rate breach and payments is
    the only ARIMA service, so the release agent's examples are web-gateway's error rates and the
    health agent's are payments', and no example is about checkout (it produces tickets)."""
    for action, given in _answers(RELEASE_AGENT):
        assert "Web-gateway" in given["reason"] and "error rate" in given["reason"], action
    for action, given in _answers(HEALTH_AGENT):
        assert given["reason"].startswith("Payments "), action
    health = _agent_prompt(HEALTH_AGENT)
    for gone in ("web-gateway", "checkout", "error rate", "ERROR_RATE_HIGH"):
        assert gone.lower() not in health.lower(), gone


def test_the_health_agent_rolls_back_a_payments_latency_regression():
    """D-068, D-072: the latency ROLLBACK example, moved from the release agent: payments' version
    line (2.9.x) and its latency (about 4 x 220 ms against about 220 ms), right after a deploy."""
    [example] = [given for action, given in _answers(HEALTH_AGENT) if action == ROLLBACK]
    assert example["reason"].startswith("Payments latency is ")
    measured, expected = (int(n) for n in re.findall(r"(\d+) ms", example["reason"])[:2])
    assert 3.5 * 220 <= measured <= 4.5 * 220 and 200 <= expected <= 240
    assert re.fullmatch(r"2\.9\.\d+", example["target"])
    assert "went live 10 seconds ago" in example["reason"]


def test_the_health_agent_has_an_example_for_each_path():
    """Spec decision 8: four examples, one per path of its framework: the ROLLBACK on latency
    right after a deploy, the INVESTIGATE_UPSTREAM on a drop, an OBSERVE on more traffic than
    forecast and an OBSERVE on latency whose last deploy is old. Only the ROLLBACK has a target."""
    examples = _answers(HEALTH_AGENT)
    assert [action for action, _ in examples] == [ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE, OBSERVE]
    for action, given in examples:
        assert (given["target"] is None) == (action != ROLLBACK), action
    _, upstream, traffic, latency = (given["reason"] for _, given in examples)
    assert upstream.startswith("Payments received ") and "a collapse rather than a surge" in upstream
    assert "requests per window" in traffic and "No surge is expected" in traffic
    assert latency.startswith("Payments latency is ") and "went live 41 minutes ago" in latency


def test_the_health_agent_looks_upstream_then_rolls_back_then_observes():
    """Spec decision 6: the rules in order, stop at the first match. A drop is investigated
    upstream whatever the last change, so a TRAFFIC_LOW window right after a deploy is never
    rolled back: only LATENCY_HIGH can be. TRAFFIC_HIGH is observed (no surge is ever injected,
    D-068), and so is LATENCY_HIGH without a recent deploy and a previous version."""
    prompt = _agent_prompt(HEALTH_AGENT)
    rules = (
        "1. INVESTIGATE_UPSTREAM — the trigger is TRAFFIC_LOW.",
        "2. ROLLBACK — the trigger is LATENCY_HIGH and ALL THREE hold: ",
        "3. OBSERVE — everything rules 1 and 2 do not cover: ",
        "STRICT VALUES",
    )
    upstream, rollback, observe, strict = (prompt.index(s) for s in rules)
    assert upstream < rollback < observe < strict
    assert "stop at the first one that matches" in prompt
    assert "even when a deploy went live minutes ago" in prompt[upstream:rollback]
    for condition in ("last_change is DEPLOY", "seconds_since_deploy is less than 600", "previous_version is not null",
                      "Copy previous_version into target exactly as given."):  # fmt: skip
        assert condition in prompt[rollback:observe], condition
    assert "the trigger is TRAFFIC_HIGH" in prompt[observe:strict]
    assert "the trigger is LATENCY_HIGH and there was no deploy" in prompt[observe:strict]
    assert "target is null unless action is ROLLBACK." in prompt[strict:]
    assert "SCALE" not in prompt and "Suggested" not in prompt


def test_the_health_agent_knows_payments_its_three_triggers_and_that_no_surge_comes():
    """Spec decision 8: the role paragraph names the service and its normal load, says that
    trigger says what was flagged (D-092), what each trigger means, and that no surge is
    expected."""
    prompt = _agent_prompt(HEALTH_AGENT)
    role = prompt[prompt.index("\n---\n") : prompt.index("DECISION FRAMEWORK")]
    assert "payments, which normally takes about 300 requests per window on 2 replicas" in role
    assert "ML_DETECT_ANOMALIES" in role
    assert " trigger says what was flagged." in role
    for meaning in ("TRAFFIC_LOW means fewer requests than expected.",
                    "TRAFFIC_HIGH means more requests than expected.",
                    "LATENCY_HIGH means the average latency is above its band while the request count is not "
                    "flagged, so this is not a load problem."):  # fmt: skip
        assert meaning in role, meaning
    assert "No traffic surge is expected" in role


# --- lab 5.1: the ticket classifiers, one per SLA lane (D-068, D-089) ------------------------


TICKET_AGENTS = (*CLASSIFIERS, TICKET_RESPONDER)


@pytest.mark.parametrize("agent", TICKET_AGENTS)
def test_a_ticket_agent_file_spells_out_its_contract(agent):
    """Spec decision 2 (D-092): a comment block just above CREATE AGENT gives the answer's
    contract, the classifier's severity or the responder's action as the scorer accepts them,
    then the reason. Every example shows its ticket as the INSERT builds it (key for key, checked
    with the other agents'), and nothing in the file is left of the labeled lines."""
    sql = read(AGENT_FILES[agent])
    block = sql[sql.index("-- The answer's contract (D-092)") : sql.index("\nCREATE AGENT ")]
    first = next(iter(CONTRACTS[agent]))
    answers = "|".join(f'"{answer}"' for answer in ALLOWED_ANSWERS[agent])
    assert f'{{"{first}":{answers},"reason":"<one or two sentences>"}}' in block
    for answer, shown, _ in _json_examples(agent):
        assert shown is not None, answer
    assert "labeled" not in sql and "labelled" not in sql


@pytest.mark.parametrize("agent", CLASSIFIERS)
def test_each_classifier_answers_a_severity_and_a_reason(agent):
    """Spec decision 20 (D-068), decision 9 (D-089), as one JSON object (D-092)."""
    assert '\n- severity: "HIGH" or "LOW"\n- reason: ' in _agent_prompt(agent)


def _rules(agent: str) -> tuple[str, str, str]:
    """A classifier prompt's rule 1 (HIGH), rule 2 (LOW) and strict values, in that order."""
    prompt = read(AGENT_FILES[agent])
    high, low, strict = (prompt.index(s) for s in ("1. HIGH — ", "2. LOW — ", "STRICT VALUES"))
    assert high < low < strict
    return prompt[high:low], prompt[low:strict], prompt[strict:]


@pytest.mark.parametrize("agent", CLASSIFIERS)
def test_each_classifier_calls_high_only_when_many_customers_cannot_buy_right_now(agent):
    """Spec decision 21 (D-068), kept for both lanes (D-089 decision 9): rule 1 is HIGH, rule 2 is
    LOW for everything else, however the ticket is worded or filed."""
    rule_high, rule_low, _ = _rules(agent)
    assert "many customers cannot complete checkout or pay, right now" in rule_high
    assert "not only for the person who filed it" in rule_high
    for wording in ("one customer", "a question", "a request", "something cosmetic"):
        assert wording in rule_low, wording
    assert "A problem only the reporter has is LOW, even when they cannot buy." in rule_low


def test_the_p1_classifier_sees_through_capitals_and_the_p1():
    """Every ticket it reads is a P1, and reporters over-prioritise."""
    prompt = read(AGENT_FILES[P1_CLASSIFIER])
    _, rule_low, _ = _rules(P1_CLASSIFIER)
    for wording in ("Capitals", "exclamation marks", "urgent", "the P1 itself"):
        assert wording in rule_low, wording
    assert "never make a ticket HIGH" in rule_low
    assert "marked P1 by whoever filed it" in prompt and "over-prioritise" in prompt


def test_the_non_p1_classifier_sees_through_calm_wording_and_a_low_priority():
    """D-089 decision 9: the framing flips. Every ticket it reads was filed as P2 or P3, reporters
    sometimes file a real outage low, calmly or blaming a provider, and a low priority never makes
    a ticket LOW by itself. Nothing tells it to see through capitals: that is the P1 lane's trap."""
    prompt = _agent_prompt(NON_P1_CLASSIFIER)
    rule_high, rule_low, _ = _rules(NON_P1_CLASSIFIER)
    assert "Every ticket below was filed as P2 or P3 by whoever filed it" in prompt
    assert "reporters sometimes file a real outage low" in prompt
    assert "they word it calmly, or blame a provider" in prompt
    assert "Calm wording, blaming a provider or the P2 or P3 itself never make a ticket LOW." in rule_high
    assert "A provider named in a ticket about one customer does not make it HIGH." in rule_low
    assert "never make a ticket HIGH" not in prompt and "over-prioritise" not in prompt
    assert "P1" not in prompt


def test_the_two_classifiers_share_the_output_format_the_rules_and_the_with_block():
    """D-089 decision 9: the non-P1 prompt is the P1 one with the framing flipped, so the format
    above the examples, the strict values and the WITH options are word for word the same, and
    rule 1 starts the same way."""
    p1, non_p1 = (read(AGENT_FILES[agent]) for agent in CLASSIFIERS)
    head = _prompt(p1)[: _prompt(p1).index("Correct HIGH example:")]
    assert _prompt(non_p1).startswith(head)
    assert _rules(P1_CLASSIFIER)[2] == _rules(NON_P1_CLASSIFIER)[2]
    first = _rules(P1_CLASSIFIER)[0].split(". ")[0]
    assert _rules(NON_P1_CLASSIFIER)[0].startswith(first)
    assert p1[p1.index("'\nWITH (\n") :] == non_p1[non_p1.index("'\nWITH (\n") :]


def _filled(text: str) -> re.Pattern:
    """A template's text, each placeholder matching any value of its pool."""
    pattern = ""
    for literal, name, _, _ in string.Formatter().parse(text):
        pattern += re.escape(literal)
        if name is not None:
            pattern += "(?:" + "|".join(map(re.escape, POOLS[name])) + ")"
    return re.compile(pattern)


@dataclass(frozen=True)
class _TicketExample:
    answer: str  # the answer's first key: a severity or an action
    priority: str
    subject: str
    description: str
    triage: str | None  # classifier_said, what the classifier said, for a responder example
    reason: str  # the answer's reason

    @property
    def template(self) -> Template | None:
        """The approved template the ticket fills in, if it is one."""
        found = [
            t
            for t in TEMPLATES
            if _filled(t.subject).fullmatch(self.subject) and _filled(t.description).fullmatch(self.description)
        ]
        assert len(found) <= 1, self.subject
        return found[0] if found else None


def _ticket_examples(agent: str) -> list[_TicketExample]:
    """Each example of a ticket agent, in the prompt's order: its ticket as the INSERT builds it
    (D-092), a ZD- id from Zendesk or an INC id from ServiceNow, and a responder example's
    classifier_said, as 5.3's INSERT passes the classifier's reason on; then its answer."""
    found = []
    for answer, shown, given in _json_examples(agent):
        assert re.fullmatch(r"ZD-\d{5}|INC\d{7}", shown["ticket_id"]), shown
        assert shown["source"] in ("ZENDESK", "SERVICENOW") and shown["priority"] in ("P1", "P2", "P3"), shown
        ticket = {key: shown[key] for key in ("priority", "subject", "description")}
        found.append(_TicketExample(answer, **ticket, triage=shown.get("classifier_said"), reason=given["reason"]))
    return found


def _similarity(a: str, b: str) -> float:
    """How alike two texts are, 0 to 1, a template's placeholders counted as text."""
    return difflib.SequenceMatcher(None, a, b).ratio()


# The most alike two approved templates' descriptions are is about 0.55 (two P1 SCALE_OUT ones),
# and a filled-in template scores near 1, so below this an example is no paraphrase of one.
_NOT_A_PARAPHRASE = 0.6


def _assert_written_for_the_prompt(example: _TicketExample) -> None:
    """D-089: an agent never sees a live template as its example, filled in or closely reworded,
    or ops-sim's tickets that match it would score on recall of the example."""
    assert example.template is None, example.subject
    for t in TEMPLATES:
        assert _similarity(example.subject, t.subject) < _NOT_A_PARAPHRASE, (example.subject, t.subject)
        assert _similarity(example.description, t.description) < _NOT_A_PARAPHRASE, (example.subject, t.subject)


@pytest.mark.parametrize("agent", CLASSIFIERS)
def test_a_classifier_example_is_the_first_agent_to_see_its_ticket(agent):
    for example in _ticket_examples(agent):
        assert example.triage is None, "a classifier is the first agent: nothing has triaged the ticket"


def test_the_p1_classifier_examples_are_approved_p1_templates_filled_in():
    """One HIGH, one plain LOW and one shouting LOW, each a P1 template the user approved
    (issue 03) with its placeholders filled from their pools, answered with its true severity."""
    examples = _ticket_examples(P1_CLASSIFIER)
    for example in examples:
        assert example.template, example.subject
        assert example.priority == example.template.priority == "P1", example.subject
        assert example.template.true_severity == example.answer, example.subject
    assert sorted((e.answer, e.template.shouting) for e in examples) == [(HIGH, False), (LOW, False), (LOW, True)]


def test_the_non_p1_classifier_examples_are_p2_or_p3_tickets_written_for_the_prompt():
    """D-089 decision 9: one HIGH, an outage filed low and written calmly, and two LOW ones, all
    P2 or P3, and none a template, filled in or reworded."""
    examples = _ticket_examples(NON_P1_CLASSIFIER)
    assert sorted(e.answer for e in examples) == [HIGH, LOW, LOW]
    for example in examples:
        assert example.priority in ("P2", "P3"), example.subject
        _assert_written_for_the_prompt(example)
    [high] = [e for e in examples if e.answer == HIGH]
    assert "!" not in high.subject + high.description and not re.search(r"\b[A-Z]{3,}\b", high.description)


@pytest.mark.parametrize("agent", CLASSIFIERS)
def test_each_classifier_example_reason_names_the_deciding_fact(agent):
    """How many customers, and whether they can still buy or pay."""
    examples = _ticket_examples(agent)
    assert examples
    for example in examples:
        assert "customer" in example.reason.lower(), (example.answer, example.reason)
        assert re.search(r"\b(buy|pay)\b", example.reason), (example.answer, example.reason)


def test_the_shouting_example_is_low_for_one_customer_while_checkout_works():
    [reason] = [e.reason for e in _ticket_examples(P1_CLASSIFIER) if e.template.shouting]
    assert reason.startswith("One customer ") and "checkout works" in reason
    assert "capitals" in reason.lower() and "urgen" in reason.lower(), "why the wording does not count"


def test_the_understated_example_is_high_whatever_its_wording_and_its_priority():
    """The non-P1 lane's HIGH example says why the calm wording and the low priority do not count,
    as the shouting P1 example says why the capitals do not."""
    [high] = [e for e in _ticket_examples(NON_P1_CLASSIFIER) if e.answer == HIGH]
    assert "many customers cannot" in high.reason
    assert f"The calm wording and the {high.priority} do not make it LOW." in high.reason
    lows = [e for e in _ticket_examples(NON_P1_CLASSIFIER) if e.answer == LOW]
    assert all(e.reason.startswith("One customer ") and "checkout works" in e.reason for e in lows)


@pytest.mark.parametrize("name", CLASSIFIER_INSERTS)
def test_each_classifier_insert_writes_its_lanes_verdicts_to_ticket_verdicts(name):
    """D-089 decisions 3 and 5: one statement, reading support_tickets with its lane's priority
    filter, its only WHERE, below the LATERAL join; every verdict is written, LOW ones included,
    so the router, the wall and `evaluate` see each one. The earliest offset and the filter below
    the join are checked with the other INSERTs."""
    sql = read(name)
    body = sql[sql.index("INSERT INTO") :]
    assert body.startswith("INSERT INTO `ticket_verdicts`\nSELECT\n")
    assert "FROM `support_tickets` /*+" in body
    assert body.count("WHERE") == 1 and f"      WHERE {CLASSIFIER_INSERTS[name]}\n    ) t,\n" in body
    assert body.count(";") == 1 and body.rstrip().endswith("\n) p;")


def test_the_two_classifier_inserts_differ_in_their_filter_and_their_agent_alone():
    """D-089 decision 5: the same columns, parsing and input, so the two lanes write one table in
    one shape; 5.1.3's INSERT is 5.1.2's with the opposite filter and its own agent, whose invalid
    value it writes (D-093)."""
    p1, non_p1 = (read(name)[read(name).index("INSERT INTO") :] for name in CLASSIFIER_INSERTS)
    expected = (
        p1.replace(CLASSIFIER_INSERTS[P1_INSERT], CLASSIFIER_INSERTS[NON_P1_INSERT])
        .replace(f"'{P1_CLASSIFIER}'", f"'{NON_P1_CLASSIFIER}'")
        .replace(f"'{INVALID_VALUES[P1_CLASSIFIER]}'", f"'{INVALID_VALUES[NON_P1_CLASSIFIER]}'")
    )
    assert expected != p1
    assert non_p1 == expected


@pytest.mark.parametrize("name", CLASSIFIER_INSERTS)
def test_each_classifier_insert_writes_the_ticket_verdicts_columns_in_order(name):
    """The seven ticket columns as they came, passed on by the parse level, then the verdict, the
    reason and the raw answer (spec decision 16, D-089 decision 10, D-092)."""
    sql = read(name)
    columns, items = _written_columns(sql), _select_items(sql)
    assert columns[7:] == ["severity", "reason", "raw_response"]
    assert items[:7] == [f"`{c}`" for c in columns[:7]]
    assert "\n    " + ", ".join(f"r.`{c}`" for c in columns[:7]) + ",\n" in _parse_level(sql)
    assert items[7].startswith("CASE") and "`severity`" in items[7]
    assert items[8:] == ["`reason`", "`raw_response`"]


@pytest.mark.parametrize("name", (*CLASSIFIER_INSERTS, RESPONDER_INSERT))
def test_a_section_5_insert_parses_the_answer_as_the_4_3_inserts_do(name):
    """Spec decisions 6 and 7 (D-092): the parse level reads the agent's first key, upper-cased and
    trimmed, and its reason, trimmed, once each with JSON_VALUE, then is_valid and the raw answer,
    with the very expressions the release INSERT uses for its action and reason. The outer CASE
    keeps the parsed value when is_valid and it is one of the agent's answers, and the agent's
    INVALID_CHECK_<AGENT>_OUTPUT otherwise (D-093), so it is never null."""
    agent, _ = INSERTS[name]
    first = next(iter(CONTRACTS[agent]))
    release = {n: e for e, n in re.findall(r"^    (.+) AS `(\w+)`,?$", _parse_level(read(RELEASE_INSERT)), re.M)}
    parsed = {n: e for e, n in re.findall(r"^    (.+) AS `(\w+)`,?$", _parse_level(read(name)), re.M)}
    assert parsed == {
        first: release["action"].replace("'$.action'", f"'$.{first}'"),
        "reason": release["reason"],
        "is_valid": release["is_valid"],
        "raw_response": release["raw_response"],
    }
    assert f"'$.{first}'" in parsed[first]
    answers = ", ".join(f"'{answer}'" for answer in ALLOWED_ANSWERS[agent])
    [case] = [_flat(item) for item in _select_items(read(name)) if item.startswith("CASE")]
    invalid = INVALID_VALUES[agent]
    assert case == f"CASE WHEN `is_valid` AND `{first}` IN ({answers}) THEN `{first}` ELSE '{invalid}' END"


@pytest.mark.parametrize("name", CLASSIFIER_INSERTS)
def test_each_classifier_input_is_the_ticket_as_one_json_object(name):
    """Spec decision 4 (D-092): JSON_OBJECT, the ticket's id, source, priority, subject and
    description, each under its support_tickets column's name. Nulls go in as JSON null, with no
    N/A fallback (no COALESCE, checked with the other INSERTs)."""
    built = _built_keys(read(name))
    keys = ("ticket_id", "source", "priority", "subject", "description")
    assert built == [(key, f"t.`{key}`") for key in keys]
    assert set(keys) <= set(re.findall(r"^\s+`(\w+)`", read("source_support_tickets.sql"), re.MULTILINE))


@pytest.mark.parametrize("name", (*CLASSIFIER_INSERTS, RESPONDER_INSERT))
def test_a_section_5_insert_header_tells_the_json_in_and_out(name):
    """The header says the ticket goes in as one JSON object, built with JSON_OBJECT, and the
    answer is read with JSON_VALUE, the agent's invalid value when it is not one JSON object (D-092,
    D-093), and nothing in the file is left of the regex parse, the CONCAT input or its N/A
    fallbacks. The P1 lane and the responder explain is_valid and NULL ON NULL; the non-P1 lane
    refers to the P1 lane."""
    sql = read(name)
    header = " ".join(line.removeprefix("--").strip() for line in sql[: sql.index("INSERT INTO")].splitlines())
    for words in ("JSON_OBJECT", "JSON_VALUE", "D-092", INVALID_VALUES[INSERTS[name][0]], "earliest offset"):
        assert words in header, words
    if name != NON_P1_INSERT:
        assert "is_valid" in header and "code fence" in header and "NULL ON NULL" in header
    for gone in ("REGEXP", "CONCAT", "COALESCE", "N/A", "Severity line", "Action line", "Reason line",
                 "Classifier said"):  # fmt: skip
        assert gone not in sql, gone


# --- lab 5.3: the ticket responder (D-068) -------------------------------------------------


def test_the_responder_answers_an_action_and_a_reason_and_never_a_target():
    """Spec decision 22, as one JSON object (D-092): an action and a reason. A ticket has no
    version to roll back to and no replica count, so there is no target key (the keys are checked
    with the other agents'), and the prompt names none."""
    prompt = _agent_prompt(TICKET_RESPONDER)
    assert '\n- action: "ROLLBACK", "SCALE_OUT" or "INVESTIGATE_UPSTREAM"\n- reason: ' in prompt
    assert "target" not in prompt.lower()


def test_the_responder_rolls_back_a_release_then_scales_out_a_load_then_looks_upstream():
    """Spec decision 22: the rules in order, each on its cue. Every ticket it reads was already
    classified HIGH, at any priority (D-089 decision 7), and the classifier's reason comes with
    it."""
    prompt = read(AGENT_FILES[TICKET_RESPONDER])
    rules = ("1. ROLLBACK — ", "2. SCALE_OUT — ", "3. INVESTIGATE_UPSTREAM — ", "STRICT VALUES")
    rollback, scale_out, upstream, strict = (prompt.index(s) for s in rules)
    assert rollback < scale_out < upstream < strict
    for cue in ("tied to a release", "an update", "a new version"):
        assert cue in prompt[rollback:scale_out], cue
    for cue in ("slow or timing out under heavy load", "a sale", "a campaign", "a peak"):
        assert cue in prompt[scale_out:upstream], cue
    assert "payments fail at a payment provider or a payment gateway" in prompt[upstream:strict]
    assert "stop at the first one that matches" in prompt
    assert "already been classified high severity by a classifier" in prompt
    assert "Recommend the one action that fixes it fastest." in prompt
    assert "Use only what the ticket and the classifier say" in prompt[strict:]


def test_the_responder_prompt_never_assumes_a_p1():
    """D-089 decision 7: the responder answers the HIGH tickets from both lanes, P2 and P3 outages
    too, so its role says the priority never changes the fix, and only the examples name a
    priority."""
    prompt = _agent_prompt(TICKET_RESPONDER)
    role = prompt[prompt.index("\n---\n") :]
    assert "Whatever priority its reporter gave it, it is an outage, and the priority never changes the fix." in role
    assert not re.search(r"\bP[123]\b", role)


def test_the_responder_examples_are_two_approved_p1_templates_and_a_p3_written_for_the_prompt():
    """One per action. Two are really-HIGH P1 templates the user approved (issue 03) that expect
    that action, with their placeholders filled from their pools. D-089 decision 7 made the third
    a P3, an outage filed low, written for the prompt: no template, filled in or reworded."""
    examples = _ticket_examples(TICKET_RESPONDER)
    assert sorted(e.answer for e in examples) == sorted(ALLOWED_ANSWERS[TICKET_RESPONDER])
    assert sorted(e.priority for e in examples) == ["P1", "P1", "P3"]
    for example in examples:
        if example.priority == "P1":
            assert example.template, example.subject
            assert (example.template.priority, example.template.true_severity) == ("P1", HIGH), example.subject
            assert example.template.expected_action == example.answer, example.subject
        else:
            _assert_written_for_the_prompt(example)


def test_each_responder_example_carries_a_triage_reason_the_classifier_would_give():
    """The input ends with the classifier's reason, so each example does too: many customers,
    who cannot buy or pay."""
    examples = _ticket_examples(TICKET_RESPONDER)
    assert examples
    for example in examples:
        assert example.triage, f"the {example.answer} example has no classifier_said"
        assert "customers" in example.triage and re.search(r"\b(buy|pay)\b", example.triage), example.triage


# The cue each action's example names in its reason (spec decision 10): the release, the load,
# the provider.
RESPONDER_CUES = {ROLLBACK: "release", SCALE_OUT: "load", INVESTIGATE_UPSTREAM: "provider"}


def test_each_responder_example_reason_names_its_cue():
    examples = _ticket_examples(TICKET_RESPONDER)
    assert examples
    for example in examples:
        assert RESPONDER_CUES[example.answer] in example.reason, (example.answer, example.reason)


def test_the_responder_insert_turns_every_high_verdict_into_a_decision():
    """One statement, from ticket_triage into checkout_decisions (D-073). The HIGH filter is here,
    as the release INSERT's is: lab 5.2's router writes the INVALID verdicts to ticket_triage too
    (D-089 decision 7). The earliest offset and the filter below the join are checked with the
    other INSERTs."""
    sql = read(RESPONDER_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    assert body.startswith("INSERT INTO `checkout_decisions`\nSELECT\n")
    assert "FROM `ticket_triage` /*+" in body
    assert body.count("WHERE") == 1 and "      WHERE `severity` = 'HIGH'\n    ) tr,\n" in body
    assert body.count(";") == 1 and body.rstrip().endswith("\n) p;")


def test_the_responder_insert_writes_a_ticket_decision():
    """D-073: checkout_decisions' eight columns, positionally: the ticket's time, id, source and
    subject as ticket_triage has them, passed on by the parse level, then the decided action, the
    parsed reason, the responder's input (D-093) and the raw answer (D-092)."""
    sql = read(RESPONDER_INSERT)
    written = dict(zip(_written_columns(sql), _select_items(sql), strict=True))
    assert list(written) == list(TICKET_DECISION_COLUMNS)
    for column in ("event_time", "ticket_id", "source", "subject", "reason", "agent_input", "raw_response"):
        assert written[column] == f"`{column}`", column
    assert "\n    r.`event_time`, r.`ticket_id`, r.`source`, r.`subject`,\n" in _parse_level(sql)
    assert written["action"].startswith("CASE") and "`action`" in written["action"]


def test_the_responder_input_is_the_ticket_and_the_triage_reason():
    """Spec decision 22, as one JSON object (D-092): the ticket as the classifiers read it, key for
    key, then the classifier's reason, which shows the chain. It goes in as classifier_said, not
    reason: no key of the input is a key of the answer. A null reason goes in as JSON null."""
    built = _built_keys(read(RESPONDER_INSERT))
    classifier = [key for key, _ in _built_keys(read(P1_INSERT))]
    assert built == [*((key, f"`{key}`") for key in classifier), ("classifier_said", "`reason`")]
    assert not {key for key, _ in built} & set(CONTRACTS[TICKET_RESPONDER])


# --- lab 6.3: the security agent (D-070) ---------------------------------------------------


def test_the_security_agent_answers_an_action_a_reason_and_the_patch_agent_reply():
    """Spec decision 2 (D-092): one JSON object, its action PATCH or DISMISS, a reason, and a
    patch: the patch agent's JSON reply unchanged, the failure object after a failed call, or
    null for DISMISS. The key order and the allowed actions are checked with the other JSON
    agents', from CONTRACTS and ALLOWED_ANSWERS."""
    prompt = _agent_prompt(SECURITY_AGENT)
    assert '\n- action: "PATCH" or "DISMISS"\n' in prompt
    assert (
        "\n- patch: if action is PATCH, the JSON object patch_agent_tool replied, unchanged, or the failure object "
        "given under PATCH AGENT if the call failed; if action is DISMISS, null\n"
    ) in prompt


def test_the_security_agent_patches_a_shipped_used_package_and_dismisses_the_rest():
    """Spec decision 16: PATCH needs both, a runtime dependency of a deployed service and the
    vulnerable code used; DISMISS takes any of the three reasons the templates carry. Every
    finding it reads is critical (lab 6.1), so the score never decides."""
    prompt = _prompt(read(AGENT_FILES[SECURITY_AGENT]))
    patch, dismiss, strict = (prompt.index(s) for s in ("1. PATCH — ", "2. DISMISS — ", "STRICT VALUES"))
    assert patch < dismiss < strict
    for cue in ("both of these hold", "runtime dependencies of a deployed service", "the vulnerable code is used"):
        assert cue in prompt[patch:dismiss], cue
    for cue in ("any of these holds", "only a development, test or build dependency",
                "archived or not deployed", "no call to the vulnerable code"):  # fmt: skip
        assert cue in prompt[dismiss:strict], cue
    assert "stop at the first one that matches" in prompt
    assert "The CVSS score is always critical here. It never decides on its own." in prompt
    assert "Use only what the finding says" in prompt[strict:]


def test_the_security_agent_reads_a_finding_as_one_json_object():
    """Spec decision 5 (D-092): the role paragraph names the input's keys, scanner_said among them."""
    prompt = _agent_prompt(SECURITY_AGENT)
    role = prompt[prompt.index("\n---\n") : prompt.index("DECISION FRAMEWORK")]
    assert "Each input is one JSON object: finding_id, repository, cve_id, cvss_score, " in role
    for key, _ in _built_keys(read(SECURITY_INSERT)):
        assert key in role, key


def test_the_security_agent_calls_lab_62s_tool_and_is_the_only_agent_with_tools():
    """USING TOOLS names the tool lab 6.2 creates, and the prompt names it too, so the model knows
    what to call. No other file in sql/ has USING TOOLS, and no other agent sets max_iterations,
    which bounds tool calls (D-033): the other agents reason over their input alone."""
    tool = re.search(r"^CREATE TOOL `(\w+)`", read(TOOL_FILE), re.MULTILINE).group(1)
    sql = read(AGENT_FILES[SECURITY_AGENT])
    statement = sql[sql.index("\nCREATE AGENT ") + 1 :]
    assert statement.startswith("CREATE AGENT `security_agent`\nUSING MODEL `llm_textgen_model`\nUSING PROMPT '")
    assert f"'\nUSING TOOLS `{tool}`\nWITH (\n" in statement
    assert tool in _prompt(sql)
    files = sorted(SQL.rglob("*.sql"))
    with_tools = [p.name for p in files if re.search(r"^USING TOOLS ", p.read_text(), re.MULTILINE)]
    assert with_tools == [AGENT_FILES[SECURITY_AGENT]]
    for agent, name in AGENT_FILES.items():
        assert ("'max_iterations'" in read(name)) == (agent == SECURITY_AGENT), name


def test_the_security_agent_calls_the_tool_once_on_patch_only_and_keeps_its_reply():
    """Spec decision 5 (D-092): one call, with the JSON request and nothing else, and its JSON
    reply put unchanged as patch. A failed call writes the failure object with why in error, and
    a commit is never made up: lab 6.4 derives FAILED from a PATCH without a commit. On DISMISS,
    no call and a null patch. The agent decides before it calls: live, it once called the tool on a
    dev dependency and dismissed it afterwards (2026-12-05)."""
    prompt = _agent_prompt(SECURITY_AGENT)
    rules = prompt[prompt.index("PATCH AGENT — ") : prompt.index("STRICT VALUES")]
    for wording in ("Use it only for PATCH",
                    "Decide with the framework first, and call patch_agent_tool only after you have decided "
                    "PATCH, never to find out",
                    "Call patch_agent_tool once, with exactly this JSON object and nothing else",
                    "put that reply, unchanged, as the value of patch",
                    "If the call fails, put this failure object as the value of patch, with a few words on why in "
                    "error: ",
                    "Never write a commit the tool did not return.",
                    "For DISMISS, never call the tool, and patch is null."):  # fmt: skip
        assert wording in rules, wording


def _stated_request(prompt: str) -> str:
    """The request as the PATCH AGENT rules state it: a JSON object whose values name, in angle
    brackets, the input keys they are copied from."""
    [stated] = re.findall(
        r"with exactly this JSON object and nothing else, each value copied from the input: (.+)", prompt
    )
    return stated


def _request_for(stated: str, fields: dict[str, str]) -> str:
    """The stated request, each placeholder replaced by the field it names."""
    return re.sub(r"<(\w+)>", lambda m: fields[m[1]], stated)


def test_the_stated_request_is_the_one_the_patch_agent_parses():
    """D-092: the stated request is one JSON object with patch-agent's keys, in its order, each
    value copied from the input key of the same name. Filled in with any critical advisory, it is
    a request patch-agent reads back into the same values, so the bump and the commit in its
    reply are about the finding (D-070)."""
    stated = _stated_request(_agent_prompt(SECURITY_AGENT))
    assert json.loads(stated) == {key: f"<{key}>" for key in REQUEST_KEYS}
    assert list(json.loads(stated)) == list(REQUEST_KEYS)
    assert set(REQUEST_KEYS) <= {key for key, _ in _built_keys(read(SECURITY_INSERT))}
    for advisory in finding_templates.ADVISORIES[True]:
        fields = {"repository": "checkout"} | {
            k: getattr(advisory, k) for k in ("cve_id", "package", "installed_version", "fixed_version")
        }
        assert parse_request(_request_for(stated, fields)) == fields, advisory.cve_id


# A security agent example shows its finding as lab 6.4's JSON input, then, for a PATCH, the call
# to the tool and the patch agent's reply, then the answer, bare, each one line of JSON (D-092).
_SECURITY_EXAMPLE = re.compile(
    r"\nInput: (?P<input>[^\n]+)\n"
    r"(?:You call patch_agent_tool with: (?P<request>[^\n]+)\npatch_agent_tool replies: (?P<reply>[^\n]+)\n)?"
    r"(?P<answer>\{[^\n]+)\n"
)


def _critical_template(example: dict) -> FindingTemplate:
    """The approved critical template an example's scanner sentence fills in: with the advisory its
    cve_id names, the repository it names, and a value of each other pool."""
    [advisory] = [a for a in finding_templates.ADVISORIES[True] if a.cve_id == example["cve_id"]]
    assert [advisory.package, advisory.installed_version, advisory.fixed_version] == [
        example["package"], example["installed_version"], example["fixed_version"]
    ], example["cve_id"]  # fmt: skip
    values = {f: getattr(advisory, f) for f in finding_templates.ADVISORY_FIELDS}
    values["repository"] = example["repository"]
    pools = finding_templates.POOLS
    draws = [dict(zip(pools, values_drawn, strict=True)) for values_drawn in itertools.product(*pools.values())]
    [template] = [
        t
        for t in finding_templates.TEMPLATES
        if t.critical
        and example["repository"] in t.repositories
        and any(t.sentence.format(**values, **drawn) == example["scanner_said"] for drawn in draws)
    ]
    return template


def _security_examples() -> list[tuple[str, FindingTemplate, dict]]:
    """(action, the approved template its finding fills in, the example's parts) per example: the
    input's keys, then the request and the reply as written (None for a DISMISS), and the answer
    read as JSON."""
    found = []
    for action, text in _examples(_agent_prompt(SECURITY_AGENT)):
        example = _SECURITY_EXAMPLE.fullmatch(text.rstrip("\n") + "\n")
        assert example, text
        parts = json.loads(example["input"]) | {
            "request": example["request"], "reply": example["reply"], "answer": json.loads(example["answer"])
        }  # fmt: skip
        assert parts["answer"]["action"] == action
        found.append((action, _critical_template(parts), parts))
    return found


def test_the_security_agent_examples_are_approved_critical_findings_filled_in():
    """One PATCH and one DISMISS per reason (spec decision 16), each a critical template the user
    approved (issue 03) that expects the example's action, filled in with a critical advisory, a
    repository the template may name and a value of its pools. The scores are critical and the
    finding ids are distinct."""
    examples = _security_examples()
    expected = [(PATCH, None), *((DISMISS, reason) for reason in DISMISS_REASONS)]
    assert sorted((a, t.dismiss_reason or "") for a, t, _ in examples) == sorted((a, r or "") for a, r in expected)
    for action, template, example in examples:
        assert template.expected_action == action, example["scanner_said"]
        assert isinstance(example["cvss_score"], float) and 9.0 <= example["cvss_score"] <= 10.0, example["cvss_score"]
    assert len({example["finding_id"] for *_, example in examples}) == len(examples)


def test_the_patch_example_sends_the_request_and_keeps_a_real_reply():
    """The example's request is the stated one filled in from its input, which patch-agent reads
    back. The reply is what patch-agent answers that request (its commit, its format, a delay
    within its bounds), and the answer's patch is that reply, the same object (D-092)."""
    stated = _stated_request(_agent_prompt(SECURITY_AGENT))
    [example] = [example for action, _, example in _security_examples() if action == PATCH]
    fields = {k: example[k] for k in REQUEST_KEYS}
    assert example["request"] == _request_for(stated, fields)
    assert parse_request(example["request"]) == fields
    reply = json.loads(example["reply"])
    started, finished = (datetime.fromisoformat(reply[k].replace("Z", "+00:00")) for k in ("started_at", "finished_at"))
    assert example["reply"] == format_reply(example["request"], started, finished)
    assert DEFAULT_MIN_DELAY <= (finished - started).total_seconds() <= DEFAULT_MAX_DELAY
    assert example["answer"]["patch"] == reply


def test_the_dismiss_examples_call_nothing_and_have_no_patch():
    examples = [(template, example) for action, template, example in _security_examples() if action == DISMISS]
    assert examples
    for template, example in examples:
        assert example["request"] is None and example["reply"] is None, template.dismiss_reason
        assert example["answer"]["patch"] is None, template.dismiss_reason


# What each example's reason names (spec decision 16): where the package sits, and for a PATCH
# that the vulnerable code is reached.
SECURITY_CUES = {
    PATCH: ("deployed", "call path"),
    DEV_ONLY: ("dev dependency",),
    ARCHIVED: ("archived",),
    NOT_CALLED: ("no code path",),
}


def test_each_security_example_reason_names_where_the_package_sits():
    examples = _security_examples()
    assert examples
    for action, template, example in examples:
        for cue in SECURITY_CUES[template.dismiss_reason or action]:
            assert cue in example["answer"]["reason"], (action, template.dismiss_reason, example["answer"]["reason"])


def test_the_security_agent_sets_its_own_with_block():
    """Spec decision 16: the other agents' failure handling, max_iterations for a tool call and
    then the answer, and a 60 s request_timeout, longer than the tool's own (lab 6.2)."""
    sql = read(AGENT_FILES[SECURITY_AGENT])
    options = re.findall(r"^  '(\w+)' = '([^']*)'", sql[sql.index("\nWITH (\n") :], re.MULTILINE)
    assert options == [
        ("handle_exception", "continue"),
        ("max_consecutive_failures", "3"),
        ("max_iterations", "3"),
        ("request_timeout", "60"),
    ]
    tool_sql = read(TOOL_FILE)
    tool = dict(re.findall(r"^  '(\w+)' = '([^']*)'", tool_sql[tool_sql.index("CREATE TOOL") :], re.MULTILINE))
    assert int(tool["request_timeout"]) < int(dict(options)["request_timeout"])


def test_the_security_agent_file_spells_out_its_contract():
    """Spec decision 2 (D-092): a comment block just above CREATE AGENT gives the answer's contract
    and the three shapes of patch."""
    sql = read(AGENT_FILES[SECURITY_AGENT])
    block = sql[sql.index("-- The answer's contract (D-092)") : sql.index("\nCREATE AGENT ")]
    assert '{"action":"PATCH"|"DISMISS","reason":"<one or two sentences>","patch":<patch>}' in block
    assert '{"summary":null,"commit":null,"started_at":null,"finished_at":null,"error":"<a few words on why>"}' in block
    assert "for DISMISS, null" in block


# --- lab 6.4: the security agent's INSERT (D-070, D-092) -----------------------------------


def _columns(table: str) -> list[str]:
    return re.findall(r"^\s+`(\w+)`", read(f"*_create_table_{table}.sql"), re.MULTILINE)


def _security_items() -> dict[str, str]:
    """code_security_decisions' columns, in its DDL's order, each with the expression lab 6.4 writes to it."""
    sql = read(SECURITY_INSERT)
    return dict(zip(_written_columns(sql), _select_items(sql), strict=True))


def test_the_security_insert_writes_a_decision_for_every_critical_finding():
    """One statement, from critical_cves into code_security_decisions, with no filter: lab 6.1 kept only the
    critical findings, and each one is decided and written, DISMISS ones included. The earliest
    offset is checked with the other INSERTs."""
    sql = read(SECURITY_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    assert body.startswith("INSERT INTO `code_security_decisions`\nSELECT\n")
    assert "FROM `critical_cves` /*+" in body and "WHERE" not in body
    assert body.count(";") == 1 and body.rstrip().endswith("\n) p;")


def test_the_security_insert_writes_the_code_security_decisions_columns_in_order():
    """Spec decisions 6 and 7: the finding's five columns as they came, then the decision, the
    patch, the agent's input (D-093) and the raw answer, in code_security_decisions' DDL order,
    each a name the parse level gives, decided by a CASE or read by TO_TIMESTAMP."""
    written = _security_items()
    assert list(written) == [
        "event_time", "finding_id", "repository", "cve_id", "cvss_score",
        "action", "reason", "patch_status", "commit_sha", "patch_started_at", "patch_finished_at",
        "agent_input", "raw_response",
    ]  # fmt: skip
    for column in ("event_time", "finding_id", "repository", "cve_id", "cvss_score", "reason", "commit_sha",
                   "agent_input", "raw_response"):  # fmt: skip
        assert written[column] == f"`{column}`", column
    assert set(list(written)[:5]) <= set(_columns("critical_cves"))
    for column in ("patch_started_at", "patch_finished_at"):
        assert written[column] == f"TO_TIMESTAMP(`{column}`, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''')", column


def _flat(sql: str) -> str:
    return " ".join(sql.split())


def test_the_security_insert_decides_the_action_and_the_patch_status():
    """Spec decision 7: the parsed action when the answer is valid and it is PATCH or DISMISS, else
    INVALID_CHECK_SECURITY_AGENT_OUTPUT (D-093), so never null. PATCHED for a valid PATCH with a
    commit, FAILED for any other valid PATCH, N/A otherwise: worked out here, never by the agent."""
    written = _security_items()
    assert _flat(written["action"]) == (
        "CASE WHEN `is_valid` AND `action` IN ('PATCH', 'DISMISS') THEN `action` "
        f"ELSE '{INVALID_VALUES[SECURITY_AGENT]}' END"
    )
    assert _flat(written["patch_status"]) == (
        "CASE WHEN `is_valid` AND `action` = 'PATCH' AND `commit_sha` IS NOT NULL THEN 'PATCHED' "
        "WHEN `is_valid` AND `action` = 'PATCH' THEN 'FAILED' ELSE 'N/A' END"
    )


def test_the_security_insert_reads_each_field_once_with_json_value():
    """Spec decision 6: the parse level names the finding's five columns and each field of the
    answer, read once with JSON_VALUE straight on the response: the action upper-cased and
    trimmed, the reason trimmed, the commit and the times from the patch; then is_valid, and the
    response kept whole."""
    sql = read(SECURITY_INSERT)
    parse = sql[sql.index("FROM (\n  SELECT\n") : sql.index("\n  FROM (\n")]
    assert "\n    r.`event_time`, r.`finding_id`, r.`repository`, r.`cve_id`, r.`cvss_score`,\n" in parse
    assert {name: expression for expression, name in re.findall(r"^    (.+) AS `(\w+)`,?$", parse, re.MULTILINE)} == {
        "action": "UPPER(TRIM(JSON_VALUE(r.`answer`, '$.action')))",
        "reason": "TRIM(JSON_VALUE(r.`answer`, '$.reason'))",
        "commit_sha": "JSON_VALUE(r.`answer`, '$.patch.commit')",
        "patch_started_at": "JSON_VALUE(r.`answer`, '$.patch.started_at')",
        "patch_finished_at": "JSON_VALUE(r.`answer`, '$.patch.finished_at')",
        "is_valid": "(r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT)",
        "raw_response": "r.`agent_response`",
    }


def test_the_security_input_is_the_finding_as_one_json_object():
    """Spec decision 4 (D-092): JSON_OBJECT, each critical_cves column under its own name but the
    scanner's sentence, which goes in as scanner_said, and the score as it is, a JSON number.
    Nulls go in as JSON null, with no N/A fallback. Every column of the finding but its time
    reaches the agent."""
    built = _built_keys(read(SECURITY_INSERT))
    assert built == [
        ("finding_id", "`finding_id`"), ("repository", "`repository`"), ("cve_id", "`cve_id`"),
        ("cvss_score", "`cvss_score`"), ("package", "`package`"),
        ("installed_version", "`installed_version`"), ("fixed_version", "`fixed_version`"),
        ("scanner_said", "`finding`"),
    ]  # fmt: skip
    columns = {value.strip("`") for _, value in built}
    assert columns == set(_columns("critical_cves")) - {"event_time"}
    assert "WHERE `cvss_score` >= 9.0;" in read("04_insert_critical_cves.sql")


def test_the_security_insert_header_says_what_it_costs_and_how_its_times_compare():
    """The header: the earliest offset (every replayed row is a model call, and on PATCH a call to
    the laptop, so the patch agent starts first), the JSON in and out (D-092), patch_status worked
    out here, a second run overwriting each decision since code_security_decisions is an upsert
    table (D-076), and the time zones checked: event_time and TO_TIMESTAMP both hold UTC."""
    sql = read(SECURITY_INSERT)
    header = " ".join(line.removeprefix("--").strip() for line in sql[: sql.index("INSERT INTO")].splitlines())
    assert header.startswith("6.4 ")
    for words in ("from the earliest offset", "the patch agent on your laptop", "tunnel first",
                  "JSON_OBJECT", "JSON_VALUE", "is_valid", "code fence", "D-092",
                  "patch_status is worked out here", "a second run overwrites each decision", "upsert",
                  "TO_TIMESTAMP", "UTC+0", "event_time"):  # fmt: skip
        assert words in header, words
    assert "writes every decision twice" not in header and "empties the table" not in header
    for gone in ("REGEXP", "CONCAT", "Patch line", "N/A, as in 5.1"):
        assert gone not in header, gone


def test_no_4_3_insert_writes_a_ticket():
    """D-073: the 4.3 agents' tables hold their decisions and nothing else, and the responder
    writes its own checkout_decisions. D-091: each 4.3 INSERT writes its own use case's table. So
    only one INSERT writes each table, neither mentions a ticket, and no INSERT writes D-068's
    ticket trigger any more."""
    for name, table in METRIC_TABLES.items():
        writers = [n for n in INSERTS if read(n).count(f"\nINSERT INTO `{table}`\n")]
        assert writers == [name], table
    for name in METRIC_INSERTS:
        assert "ticket" not in read(name).lower(), name
    for name in INSERTS:
        assert "HIGH_SEVERITY_TICKET" not in read(name), name


@pytest.mark.parametrize("agent", sorted(AGENT_FILES))
def test_prompt_allows_exactly_the_answers_the_scorer_accepts(agent):
    """Each agent's first key: an action, or a classifier's severity (D-092)."""
    prompt = read(AGENT_FILES[agent])
    stated = re.search(rf"STRICT VALUES — {next(iter(CONTRACTS[agent]))} must be exactly ([^.]+)\.", prompt)
    assert stated, "the prompt must state the allowed answers"
    named = {w for w in re.findall(r"\b[A-Z][A-Z_]{2,}\b", stated.group(1))}
    assert named == set(ALLOWED_ANSWERS[agent])


@pytest.mark.parametrize("agent", sorted(AGENT_FILES))
def test_prompt_is_a_single_quoted_string_without_apostrophes(agent):
    """No escaping rule for a literal apostrophe inside USING PROMPT is documented
    (D-033), so the prompts avoid them; the SQL is one statement per file."""
    sql = read(AGENT_FILES[agent])
    assert "'" not in _prompt(sql), "an apostrophe would close the prompt literal early"
    assert sql.rstrip().endswith(");"), "one statement per file: an attendee pastes one file per statement"


@pytest.mark.parametrize("agent", sorted(AGENT_FILES))
def test_agent_continues_on_a_failed_model_call(agent):
    """D-007: one failed LLM call must not stop a statement that runs all workshop."""
    sql = read(AGENT_FILES[agent])
    assert "'handle_exception' = 'continue'" in sql
    assert "'max_consecutive_failures'" in sql, "the documented default is contradictory; set it"


@pytest.mark.parametrize("name", INSERTS)
def test_insert_calls_its_own_agent_by_name_as_a_string(name):
    """The docs type the first AI_RUN_AGENT argument as STRING (D-033). A JSON INSERT calls it in its
    innermost SELECT, below the parse level (D-092)."""
    agent, _ = INSERTS[name]
    sql = read(name)
    assert re.search(rf"AI_RUN_AGENT\(\n {{6}}'{agent}',", sql)
    written = "agent_name" in _written_columns(sql)  # ticket_triage and checkout_decisions have none
    assert sql.count(f"'{agent}'") == 1 + written, "once as the call, and as the agent_name if written"


@pytest.mark.parametrize("name", FILTERED_INSERTS)
def test_insert_filters_below_the_lateral_join(name):
    """The agent must be called once per anomalous row (or ticket of its lane, or HIGH
    verdict), not once per window (or ticket): the WHERE sits in a derived table that is the left
    input of the LATERAL join, so a P2 or P3 ticket costs the P1 classifier no call, and the other
    way round (D-089 decision 3). (The security agent has no filter: lab 6.1 already kept only the
    critical findings.)"""
    _, table = INSERTS[name]
    sql = read(name)
    where = sql.index("WHERE")
    assert where < sql.index("LATERAL TABLE")
    assert sql.index(f"FROM `{table}`") < where


@pytest.mark.parametrize("name", INSERTS)
def test_insert_reads_its_table_from_the_earliest_offset(name):
    """D-071: a start, or a start after `uv run reset`, replays the table through the model, so
    every row it holds gets a decision and the reset-and-iterate loop sees the whole history."""
    _, table = INSERTS[name]
    sql = read(name)
    assert f"`{table}` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */" in sql
    assert "latest-offset" not in sql


@pytest.mark.parametrize("name", INSERTS)
def test_insert_maps_a_failed_or_out_of_set_answer_to_invalid(name):
    agent, _ = INSERTS[name]
    sql = read(name)
    assert "`agent_status` = 'SUCCESS'" in sql
    assert f"ELSE '{INVALID_VALUES[agent]}'" in sql
    for answer in ALLOWED_ANSWERS[agent]:
        assert f"'{answer}'" in sql
    for action in set(ACTIONS) - set(ALLOWED_ANSWERS[agent]):
        assert f"'{action}'" not in sql, "an agent must not accept another agent's action"
    assert "a.`agent_response`" in sql, "the raw answer is always written"


@pytest.mark.parametrize("name", INSERTS)
def test_each_insert_writes_exactly_its_own_agents_invalid_value(name):
    """Spec decision 1 (D-093): the one value an INSERT writes for a failed call, an answer that
    is not one JSON object, or one whose answer is missing or not allowed is
    INVALID_CHECK_<AGENT NAME IN CAPITALS>_OUTPUT, its own agent's: the one invalid value its CASE
    writes, and no other agent's value, nor the bare INVALID of before, anywhere in the file."""
    agent, _ = INSERTS[name]
    value = INVALID_VALUES[agent]
    assert value == f"INVALID_CHECK_{agent.upper()}_OUTPUT"
    body = read(name)[read(name).index("INSERT INTO") :]
    assert re.findall(r"ELSE '(INVALID\w*)'", body) == [value]
    assert "'INVALID'" not in read(name)
    for other, other_value in INVALID_VALUES.items():
        if other != agent:
            assert other_value not in read(name), other


def test_the_six_invalid_values_are_one_per_agent():
    """D-093: six agents, six different values, and every agent that has an INSERT has one."""
    assert set(INVALID_VALUES) == {agent for agent, _ in INSERTS.values()} == set(AGENT_FILES)
    assert len(set(INVALID_VALUES.values())) == len(INVALID_VALUES)


def test_lab_4_is_one_agent_and_one_insert_per_use_case():
    """D-072: lab 4.2 creates two agents and lab 4.3 starts two INSERTs, each reading its own
    table: web-gateway's error-rate breaches go to the release agent, every payments anomaly to
    the health agent. service_error_rate holds only web-gateway and service_health only payments
    (D-067, D-068), so no window can reach two agents."""
    lab_4 = [SQL / "web-gateway", SQL / "payments"]
    agents = sorted(p.name for folder in lab_4 for p in folder.glob("*_create_agent_*.sql"))
    assert agents == sorted(AGENT_FILES[agent] for agent in (RELEASE_AGENT, HEALTH_AGENT))
    inserts = [p for folder in lab_4 for p in folder.glob("*_insert_*_decisions.sql")]
    reads = {p.name: re.search(r"FROM `(\w+)` /\*\+", p.read_text()).group(1) for p in inserts}
    assert reads == {name: INSERTS[name][1] for name in METRIC_INSERTS}
    assert reads == {RELEASE_INSERT: "service_error_rate", HEALTH_INSERT: "service_health"}


def test_the_release_insert_takes_every_error_rate_breach():
    sql = read(RELEASE_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    assert body.count("WHERE") == 1 and "      WHERE `error_status` = 'HIGH'\n    ) h,\n" in body
    assert body.count(";") == 1 and body.rstrip().endswith("\n) p;")


def test_the_release_insert_writes_and_tells_its_trigger():
    sql = read(RELEASE_INSERT)
    head = sql[sql.index("INSERT INTO") : sql.index("CASE")]
    assert "'ERROR_RATE_HIGH'," in head, "the written trigger"
    assert ("trigger", "'ERROR_RATE_HIGH'") in _built_keys(sql), "the trigger the agent reads"
    assert AGENT_FOR_TRIGGER["ERROR_RATE_HIGH"] == RELEASE_AGENT, "the scorer routes it to this INSERT's agent"


def test_the_release_input_is_the_breach_as_one_json_object():
    """Spec decision 4 (D-092): JSON_OBJECT, each column under its own name, and the trigger, the
    error rate in percent to one decimal and the threshold worked out here, the numbers as JSON
    numbers. Nulls go in as JSON null, with no N/A fallback. Every column it reads is
    service_error_rate's."""
    sql = read(RELEASE_INSERT)
    built = _built_keys(sql)
    assert built == [
        ("service_name", "`service_name`"), ("trigger", "'ERROR_RATE_HIGH'"),
        ("error_rate_pct", "ROUND(`error_rate` * 100, 1)"), ("threshold_pct", "25"),
        ("error_count", "`error_count`"), ("traffic_count", "`traffic_count`"),
        ("last_change", "`last_change`"), ("seconds_since_deploy", "`seconds_since_deploy`"),
        ("previous_version", "`previous_version`"),
    ]  # fmt: skip
    derived = sql[sql.index("    FROM (\n      SELECT\n") : sql.index("      FROM `service_error_rate`")]
    read_columns = set(re.findall(r"`(\w+)`", derived)) - {"agent_input"}
    assert read_columns <= set(_columns("service_error_rate")), read_columns - set(_columns("service_error_rate"))


@pytest.mark.parametrize("name", METRIC_INSERTS)
def test_a_metric_insert_header_tells_the_json_in_and_out(name):
    """The header says the input is built with JSON_OBJECT and the answer read with JSON_VALUE
    (D-092), names the agent's invalid value (D-093), and nothing in the file is left of the regex
    parse or the CONCAT input. The web-gateway header explains is_valid and the fenced answer;
    payments refers to it."""
    sql = read(name)
    header = " ".join(line.removeprefix("--").strip() for line in sql[: sql.index("INSERT INTO")].splitlines())
    for words in ("JSON_OBJECT", "JSON_VALUE", "D-092", INVALID_VALUES[INSERTS[name][0]], "earliest offset"):
        assert words in header, words
    if name == RELEASE_INSERT:
        assert "is_valid" in header and "code fence" in header and "NULL ON NULL" in header
    for gone in ("REGEXP", "CONCAT", "COALESCE", "markdown bold", "Target line", "Trigger line"):
        assert gone not in sql, gone


def test_the_health_insert_takes_every_payments_anomaly():
    """Spec decision 4: a window whose latency or traffic is flagged, in one filter. That it sits
    below the join and reads from the earliest offset is checked with the other INSERTs."""
    sql = read(HEALTH_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    assert body.count("WHERE") == 1
    assert (
        "        WHERE `latency_status` = 'HIGH' OR `traffic_status` IN ('HIGH', 'LOW')\n      ) s\n    ) h,\n" in body
    )
    assert body.count(";") == 1 and body.rstrip().endswith("\n) p;")


def _health_trigger() -> str:
    """The CASE the health INSERT's innermost derived table names `trigger`."""
    return re.search(r"\n {10}(CASE\n.*?\n {10}END) AS `trigger`\n", read(HEALTH_INSERT), re.DOTALL).group(1)


def test_the_health_insert_works_out_the_trigger_once_and_uses_it_twice():
    """Spec decision 5: one CASE, in the innermost derived table, written to the trigger column and
    given to the agent under its trigger key (D-092), so the two cannot disagree. The derived
    table above it passes the trigger on and builds agent_input from it (D-093)."""
    sql = read(HEALTH_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    written = dict(zip(_written_columns(sql), _select_items(sql), strict=True))
    assert written["agent_name"] == f"'{HEALTH_AGENT}'"
    assert written["trigger"] == "`trigger`"
    assert "\n    r.`window_end`, r.`service_name`, r.`trigger`,\n" in _parse_level(sql)
    assert ("trigger", "`trigger`") in _built_keys(sql)
    assert "\n      h.`window_end`, h.`service_name`, h.`trigger`, h.`agent_input`,\n" in sql
    for trigger in ("TRAFFIC_LOW", "TRAFFIC_HIGH", "LATENCY_HIGH"):
        assert body.count(trigger) == 1 and f"'{trigger}'" in _health_trigger(), trigger


def test_the_health_input_has_one_shape_for_every_trigger():
    """Spec decision 7, and decision 4 of D-092: every field, whatever the trigger, as one JSON
    object, each under its column's name: the service and its tier, the trigger, the latency
    against its forecast and upper bound, the request count against its forecast and band, the
    last change and the previous version, rounded as before, nulls as JSON null. Every column it
    reads is one the innermost derived table names, and every one of those but the window is read
    by it or is service_health's."""
    sql = read(HEALTH_INSERT)
    assert _built_keys(sql) == [
        ("service_name", "`service_name`"), ("tier", "`tier`"), ("trigger", "`trigger`"),
        ("avg_latency_ms", "ROUND(`avg_latency_ms`, 1)"),
        ("expected_latency_ms", "ROUND(`expected_latency_ms`, 1)"),
        ("latency_upper_bound", "ROUND(`latency_upper_bound`, 1)"),
        ("traffic_count", "`traffic_count`"),
        ("expected_traffic_count", "ROUND(`expected_traffic_count`, 0)"),
        ("traffic_lower_bound", "ROUND(`traffic_lower_bound`, 0)"),
        ("traffic_upper_bound", "ROUND(`traffic_upper_bound`, 0)"),
        ("last_change", "`last_change`"), ("seconds_since_deploy", "`seconds_since_deploy`"),
        ("previous_version", "`previous_version`"),
    ]  # fmt: skip
    built = _agent_input(sql)
    assert "CASE" not in built and "IF(" not in built, "the input does not change with the trigger"
    innermost = sql[sql.index("      FROM (\n        SELECT\n") : sql.index("        FROM `service_health`")]
    named = re.findall(r"^          `(\w+)`,$", innermost, re.MULTILINE)
    assert set(re.findall(r"`(\w+)`", built)) == {*named, "trigger"} - {"window_end"}
    assert set(named) <= set(_columns("service_health"))


def _parse_level(sql: str) -> str:
    """A JSON INSERT's parse level: its inner SELECT list, up to the FROM that calls the agent."""
    return sql[sql.index("FROM (\n  SELECT\n") : sql.index("\n  FROM (\n")]


def _outer_select(sql: str) -> str:
    """A JSON INSERT's outer SELECT: from INSERT INTO to the parse level."""
    return sql[sql.index("INSERT INTO") : sql.index("\nFROM (\n  SELECT\n")]


def test_both_metric_inserts_parse_the_answer_the_same_way():
    """D-091 and D-092: one shape. The parse level reads the action, the target and the reason
    once each with JSON_VALUE, a target of N/A read as null, then is_valid and the raw answer, and
    the health INSERT passes its trigger on too. The outer SELECT is the same but for the table,
    the agent, the trigger (a literal for web-gateway, worked out for payments), each agent's
    actions and its invalid value (D-093)."""
    release, health = read(RELEASE_INSERT), read(HEALTH_INSERT)
    parse = _parse_level(release)
    assert "\n    r.`window_end`, r.`service_name`,\n" in parse
    assert {name: expression for expression, name in re.findall(r"^    (.+) AS `(\w+)`,?$", parse, re.MULTILINE)} == {
        "action": "UPPER(TRIM(JSON_VALUE(r.`answer`, '$.action')))",
        "target": "NULLIF(TRIM(JSON_VALUE(r.`answer`, '$.target')), 'N/A')",
        "reason": "TRIM(JSON_VALUE(r.`answer`, '$.reason'))",
        "is_valid": "(r.`agent_status` = 'SUCCESS' AND r.`answer` IS JSON OBJECT)",
        "raw_response": "r.`agent_response`",
    }
    assert _parse_level(health) == parse.replace("r.`service_name`,\n", "r.`service_name`, r.`trigger`,\n")
    expected = (
        _outer_select(release)
        .replace("`web_gateway_decisions`", "`payments_decisions`")
        .replace(f"'{RELEASE_AGENT}'", f"'{HEALTH_AGENT}'")
        .replace("'ERROR_RATE_HIGH'", "`trigger`")
        .replace("IN ('ROLLBACK', 'OBSERVE')", "IN ('ROLLBACK', 'INVESTIGATE_UPSTREAM', 'OBSERVE')")
        .replace(f"'{INVALID_VALUES[RELEASE_AGENT]}'", f"'{INVALID_VALUES[HEALTH_AGENT]}'")
    )
    assert expected != _outer_select(release) and _outer_select(health) == expected
    assert "WHEN `is_valid` AND `action` IN ('ROLLBACK', 'OBSERVE') THEN `action`" in _outer_select(release)


def test_table_declares_the_columns_in_order(metric_table):
    """D-091: the two tables have one shape, column for column."""
    _, table_sql = metric_table
    found = re.findall(r"^\s+`(\w+)`", table_sql, re.MULTILINE)
    assert tuple(found) == DECISION_COLUMNS


def test_table_is_an_upsert_table_keyed_by_window_and_service_and_readable_before_commit(metric_table):
    """D-076: one decision per (window_end, service_name), since each service has one agent
    (D-072), so a second run of a 4.3 INSERT overwrites its decisions."""
    _, table_sql = metric_table
    assert "PRIMARY KEY (`window_end`, `service_name`) NOT ENFORCED" in table_sql
    assert "'changelog.mode' = 'upsert'" in table_sql
    assert "'value.fields-include' = 'all'" in table_sql
    assert "'kafka.consumer.isolation-level' = 'read-uncommitted'" in table_sql


def test_table_is_created_by_the_platform_team_and_can_be_emptied(metric_table):
    """D-050: Terraform runs this DDL, so it must be re-runnable; `reset-all` empties the topic
    with delete-records, which needs delete cleanup (D-076: `reset` tombstones its keys)."""
    name, table_sql = metric_table
    assert f"CREATE TABLE IF NOT EXISTS `{METRIC_TABLES[name]}`" in table_sql
    assert "'kafka.cleanup-policy' = 'delete'" in table_sql


@pytest.mark.parametrize("name", METRIC_INSERTS)
def test_inserts_start_with_the_four_identity_columns(name):
    """The INSERTs are positional: the first four values are the identity columns, in
    the DDL's order, the window and the service as the parse level passes them on. The trigger
    and the rest are checked above and by the arity test below."""
    agent, _ = INSERTS[name]
    sql = read(name)
    assert _select_items(sql)[:3] == ["`window_end`", "`service_name`", f"'{agent}'"]
    assert "\n    r.`window_end`, r.`service_name`," in _parse_level(sql)


def test_health_insert_has_no_replica_arithmetic():
    """D-068: with SCALE_OUT gone there is no replica count to compute, so there is no Suggested
    Replicas formula and no Ready Replicas input line, and the header says nothing of replicas."""
    sql = read(HEALTH_INSERT)
    for gone in ("GREATEST(", "CEIL(", "ready_replicas", "Replicas", "replica"):
        assert gone not in sql, gone


def test_escalate_is_gone_from_every_agent_file():
    """D-043: every incident type has exactly one correct answer, and none is ESCALATE."""
    for name in (*AGENT_FILES.values(), *INSERTS, *TABLE_FILES.values(), TICKET_TABLE_FILE):
        assert "ESCALATE" not in read(name), name


@pytest.mark.parametrize("name", INSERTS)
def test_inserts_select_exactly_as_many_values_as_the_table_has_columns(name):
    """The INSERTs are positional: a missing or extra value shifts every column."""
    sql = read(name)
    assert len(_select_items(sql)) == len(_written_columns(sql))


@pytest.mark.parametrize("name", METRIC_INSERTS)
def test_a_metric_decision_ends_with_the_raw_answer(name):
    """D-073: raw_response is the table's last column again, so each 4.3 INSERT ends its values
    with the raw answer, the parse level's raw_response (D-092), with no typed null for D-068's
    ticket_id after it."""
    sql = read(name)
    assert "  `raw_response`\nFROM (" in sql and "r.`agent_response` AS `raw_response`" in sql
    assert "CAST(NULL AS STRING)" not in sql


def _comment(table: str, column: str) -> str:
    return re.search(rf"^\s+`{column}` .*COMMENT '([^']*)'", table, re.MULTILINE).group(1)


def _named(text: str) -> set[str]:
    return set(re.findall(r"\b[A-Z][A-Z_]{2,}\b", text))


def test_the_column_comments_name_the_agent_that_writes_and_nothing_else(metric_table):
    """One agent writes each table, its use case's (4.3, D-072, D-091). The other agent writes
    the other table, the ticket responder checkout_decisions (D-073) and the classifiers
    ticket_verdicts, never this table, so the comments name the one agent, its triggers and its
    actions, and a window_end is only ever a window of the table its INSERT reads."""
    name, table_sql = metric_table
    agent, source = INSERTS[name]
    assert _comment(table_sql, "agent_name") == agent
    triggers = {t for t, owner in AGENT_FOR_TRIGGER.items() if owner == agent}
    assert _named(_comment(table_sql, "trigger")) == triggers
    assert _named(_comment(table_sql, "action")) == {*ALLOWED_ACTIONS[agent], INVALID_VALUES[agent]}
    assert _comment(table_sql, "window_end") == f"End of the {source} window the decision was made on"


def test_the_two_metric_tables_hold_every_trigger_between_them():
    """D-091 split one table in two: between them they name the four triggers, each once."""
    named = [_named(_comment(read(TABLE_FILES[name]), "trigger")) for name in METRIC_INSERTS]
    assert named[0] | named[1] == {"ERROR_RATE_HIGH", "LATENCY_HIGH", "TRAFFIC_HIGH", "TRAFFIC_LOW"}
    assert not named[0] & named[1]


# --- checkout_decisions, lab 5.3's own table (D-073) -----------------------------------------


@pytest.fixture(scope="module")
def ticket_table_sql() -> str:
    return read(TICKET_TABLE_FILE)


def test_the_ticket_table_declares_the_columns_in_order(ticket_table_sql):
    found = re.findall(r"^\s+`(\w+)`", ticket_table_sql, re.MULTILINE)
    assert tuple(found) == TICKET_DECISION_COLUMNS


def test_the_ticket_table_is_created_by_the_platform_team_and_can_be_emptied(ticket_table_sql):
    """D-050: Terraform runs this DDL too, so it must be re-runnable; `reset-all` empties the
    topic with delete-records, which needs delete cleanup. D-076: an upsert table keyed by the
    ticket's event_time and id, which `reset` tombstones."""
    assert "CREATE TABLE IF NOT EXISTS `checkout_decisions`" in ticket_table_sql
    assert "PRIMARY KEY (`event_time`, `ticket_id`) NOT ENFORCED" in ticket_table_sql
    assert "'changelog.mode' = 'upsert'" in ticket_table_sql
    assert "'kafka.consumer.isolation-level' = 'read-uncommitted'" in ticket_table_sql
    assert "'kafka.cleanup-policy' = 'delete'" in ticket_table_sql


def test_the_ticket_action_is_never_null_and_names_the_responders_answers(ticket_table_sql):
    """Like ticket_triage.severity: lab 5.3 always writes an action, the responder's three or
    its invalid value (D-093)."""
    line = re.search(r"^\s+`action` (.+)$", ticket_table_sql, re.MULTILINE).group(1)
    assert line.startswith("STRING NOT NULL COMMENT ")
    assert _named(_comment(ticket_table_sql, "action")) == {
        *ALLOWED_ANSWERS[TICKET_RESPONDER],
        INVALID_VALUES[TICKET_RESPONDER],
    }


def test_no_select_star_with_extra_expressions():
    """`SELECT *, expr` is not worth the parser risk; the health INSERT names the columns it
    passes on before its trigger."""
    for name in INSERTS:
        assert "*," not in read(name)


def test_no_sql_file_names_the_retired_agent_or_the_old_lab_4_3_files():
    """D-072 renamed the capacity agent the health agent and turned lab 4.3's three legs into two
    INSERTs, the error-rate one taking the release agent's file name. Older DECISIONS entries keep
    the old names; sql/ does not."""
    gone = re.compile(r"capacity[_ ]agent|release_agent_errors|4\.3 legs|fan-out leg", re.IGNORECASE)
    for path in sorted(SQL.rglob("*")):
        if path.is_file():
            assert gone.findall(path.read_text()) == [], path.relative_to(ROOT)
