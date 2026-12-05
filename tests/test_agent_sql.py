"""The agent files must keep the contract the agents, the tables and the scorer share.

Section 4 has one agent per use case (D-072): the release agent answers web-gateway's
error-rate breaches, the health agent every anomaly the ARIMA detector flags on payments, each
from one INSERT into its use case's own table, `web_gateway_decisions` or `payments_decisions`
(D-091), the two of one shape. `uv run evaluate` reads them, so the column list, the allowed
actions, the output format and the routing rules exist in several places at once (two prompts,
two INSERTs, two DDLs, one scorer). These tests fail when they drift apart.

Section 5 (D-068) has two ticket classifiers, one per SLA lane (D-089), both in lab 5.1: the
P1 classifier (5.1.0) and the non-P1 classifier (5.1.1). Each prompt answers a Severity and a Reason, with the
same output format and the same rules. The P1 one has a HIGH, a plain LOW and a shouting LOW
example filled in from the approved ticket templates; the non-P1 one is told that every ticket
was filed as P2 or P3, and has a P2 or P3 HIGH, written calmly, and two LOW examples, none of
them taken from the templates. Each INSERT reads `support_tickets` with its own priority filter
below the LATERAL join and writes every verdict to `ticket_verdicts`, parsed the way the 4.3
INSERTs parse an action; lab 5.2's router (tests/test_sql_pipeline.py) splits them. The ticket
responder (5.3) answers an Action and a Reason, never a Target, with one example per action: two
P1s filled in from the templates and a P3 written for the prompt. Its INSERT writes its own
table, `checkout_decisions` (D-073): one decision per HIGH verdict, the ticket's time, id, source
and subject, then the action, the reason and the raw answer. Only the 4.3 INSERTs write
`web_gateway_decisions` and `payments_decisions`, one each. The rules each INSERT follows are
keyed by its file, and the output lines and allowed answers by its agent.

Section 6 (D-070) adds the security agent (6.3), the only agent with a tool. Its prompt
answers an Action, `PATCH` or `DISMISS`, a Reason and a Patch line. On `PATCH` it calls lab
6.2's `patch_agent_tool` with the request line `scripts.patchagent.reply` parses and copies
the patch agent's reply into the Patch line, which lab 6.4 parses back. Its examples are one
`PATCH` and one `DISMISS` per reason, each an approved critical finding template filled in
with a real advisory. Lab 6.4's INSERT shows the agent each critical finding as those examples
show one and writes its decision to `code_security_decisions`: the action, the reason, and the commit
and the patch's start and finish read out of the Patch line with the patch agent's own reply
patterns, then a patch status it works out itself. Its tests run the INSERT's expressions on
answers, with a small evaluator of the SQL it uses.
"""

import difflib
import itertools
import re
import string
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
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
    expected_triggers,
)
from scripts.evaluation.detection import HealthRow
from scripts.evaluation.tickets import HIGH, LOW, RESPONDER_ACTIONS, SCALE_OUT, TICKET_RESPONDER
from scripts.patchagent.graph import DEFAULT_MAX_DELAY, DEFAULT_MIN_DELAY
from scripts.patchagent.reply import REPLY_COMMIT, REPLY_FINISHED, REPLY_STARTED, REQUEST, commit_for, format_reply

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

# Each agent's answer, line by line: brief section 5.5, cut down in D-034, for the metric
# agents; a severity and a reason for each classifier, and an action and a reason for the
# responder, which never has a target (D-068); an action, a reason and the patch agent's reply
# for the security agent, which lab 6.4 parses (D-070).
OUTPUT_LINES = {
    RELEASE_AGENT: ("Action:", "Target:", "Reason:"),
    HEALTH_AGENT: ("Action:", "Target:", "Reason:"),
    P1_CLASSIFIER: ("Severity:", "Reason:"),
    NON_P1_CLASSIFIER: ("Severity:", "Reason:"),
    TICKET_RESPONDER: ("Action:", "Reason:"),
    SECURITY_AGENT: ("Action:", "Reason:", "Patch:"),
}
# What the first line may say: a metric agent's action as the scorer accepts it (the release
# agent's two, the health agent's three, D-072), a classifier's verdict, the responder's
# action (its three, scored with its own table since D-073), or the security agent's action,
# which the CVE answer key also uses.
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
# D-034's eight. D-068 added a ticket_id for the responder's decisions, and D-073 took them,
# and it, to their own table.
DECISION_COLUMNS = (
    "window_end", "service_name", "agent_name", "trigger",
    "action", "target", "reason", "raw_response",
)  # fmt: skip
# D-073: the ticket as ticket_triage has it (when, which, from where, about what), then the
# decision. No window, agent, trigger or target: a ticket has none of them.
TICKET_DECISION_COLUMNS = ("event_time", "ticket_id", "source", "subject", "action", "reason", "raw_response")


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


@pytest.fixture(scope="module", params=METRIC_INSERTS)
def metric_table(request) -> tuple[str, str]:
    """A 4.3 INSERT and its table's DDL: each test on the table runs on both."""
    return request.param, read(TABLE_FILES[request.param])


@pytest.mark.parametrize("agent", sorted(AGENT_FILES))
def test_prompt_states_its_own_output_lines_in_order(agent):
    prompt = read(AGENT_FILES[agent])
    lines = OUTPUT_LINES[agent]
    positions = [prompt.index(line) for line in lines]
    assert positions == sorted(positions), "the output format must list the lines in order"
    assert f"respond with exactly these {len(lines)} labeled lines, in this order." in prompt
    for line in ("Confidence:", "Summary:", "Reasoning:", "Target Version:", "Target Replicas:"):
        assert line not in prompt, "D-034 cut the output down to three lines"
    for other in {line for each in OUTPUT_LINES.values() for line in each} - set(lines):
        assert other not in prompt, f"{other} is another agent's line"


def _examples(prompt: str) -> list[tuple[str, str]]:
    """(action, the example's text) for every `Correct <ACTION> example:` block."""
    head = prompt[: prompt.index("\n---\n")]
    parts = re.split(r"Correct (\w+) example:", head)
    return list(zip(parts[1::2], parts[2::2], strict=True))


@pytest.mark.parametrize("agent", sorted(AGENT_FILES))
def test_prompt_has_an_example_answer_for_every_allowed_answer_and_no_other(agent):
    examples = _examples(read(AGENT_FILES[agent]))
    assert {answer for answer, _ in examples} == set(ALLOWED_ANSWERS[agent])
    for answer, text in examples:
        assert f"{OUTPUT_LINES[agent][0]} {answer}\n" in text


def _reason(text: str) -> str:
    return text.split("Reason: ", 1)[1]


def test_the_release_agent_answers_web_gateway_error_rate_breaches_alone():
    """D-072: one agent per use case. The release agent is web-gateway's, its one trigger is
    ERROR_RATE_HIGH, its rule is the one it always had (a recent deploy with a previous version is
    rolled back, anything else observed), and nothing in its prompt is about payments, latency or
    the ARIMA detector, which are the health agent's."""
    prompt = _agent_prompt(RELEASE_AGENT)
    assert "The service you watch is web-gateway." in prompt
    assert "(Trigger: ERROR_RATE_HIGH)" in prompt and "at least 25 percent of its requests" in prompt
    rollback, observe = (prompt.index(s) for s in ("1. ROLLBACK — only when ALL THREE hold: ", "2. OBSERVE — "))
    assert rollback < observe
    for condition in ("Last Change is DEPLOY", "Seconds Since Deploy is less than 600", "Previous Version is not N/A"):
        assert condition in prompt[rollback:observe], condition
    for gone in ("payments", "latency", "ML_DETECT_ANOMALIES", "TRAFFIC_"):
        assert gone.lower() not in prompt.lower(), gone


def test_the_release_agent_rolls_back_a_fresh_deploy_and_observes_an_old_one():
    """Spec decision 2: a ROLLBACK to 3.4.3 right after a deploy, and an OBSERVE on a breach whose
    last deploy went live 41 minutes ago, so there is no recent release to blame. Each states a
    breach as the input gives it: the failed requests out of the total, and that rate against the
    threshold."""
    examples = _examples(_agent_prompt(RELEASE_AGENT))
    assert [action for action, _ in examples] == [ROLLBACK, OBSERVE]
    for action, text in examples:
        failed, total, rate = re.search(
            r"^Web-gateway failed (\d+) of (\d+) requests in this window, an error rate of ([\d.]+) percent "
            r"against a threshold of 25 percent",
            _reason(text),
        ).groups()
        assert round(100 * int(failed) / int(total), 1) == float(rate) >= 25, action
    (_, rollback), (_, observe) = examples
    assert "Target: 3.4.3\n" in rollback and "went live 10 seconds ago" in rollback
    assert "Target: N/A\n" in observe and "went live 41 minutes ago" in observe


def test_examples_put_each_trigger_on_a_service_that_gets_it():
    """D-067, D-068, D-072: web-gateway's only incident is an error-rate breach and payments is
    the only ARIMA service, so the release agent's examples are web-gateway's error rates and the
    health agent's are payments', and no example is about checkout (it produces tickets)."""
    for action, text in _examples(_agent_prompt(RELEASE_AGENT)):
        assert "Web-gateway" in text and "error rate" in text, (action, text)
    health = _agent_prompt(HEALTH_AGENT)
    for action, text in _examples(health):
        assert _reason(text).startswith("Payments "), (action, text)
    for gone in ("web-gateway", "checkout", "error rate", "ERROR_RATE_HIGH"):
        assert gone.lower() not in health.lower(), gone


def test_the_health_agent_rolls_back_a_payments_latency_regression():
    """D-068, D-072: the latency ROLLBACK example, moved from the release agent: payments' version
    line (2.9.x) and its latency (about 4 x 220 ms against about 220 ms), right after a deploy."""
    [example] = [t for a, t in _examples(_agent_prompt(HEALTH_AGENT)) if a == ROLLBACK]
    assert _reason(example).startswith("Payments latency is ")
    measured, expected = (int(n) for n in re.findall(r"(\d+) ms", example)[:2])
    assert 3.5 * 220 <= measured <= 4.5 * 220 and 200 <= expected <= 240
    assert re.search(r"Target: 2\.9\.\d+\n", example)
    assert "went live 10 seconds ago" in example


def test_the_health_agent_has_an_example_for_each_path():
    """Spec decision 8: four examples, one per path of its framework: the ROLLBACK on latency
    right after a deploy, the INVESTIGATE_UPSTREAM on a drop, an OBSERVE on more traffic than
    forecast and an OBSERVE on latency whose last deploy is old. Only the ROLLBACK has a target."""
    examples = _examples(_agent_prompt(HEALTH_AGENT))
    assert [action for action, _ in examples] == [ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE, OBSERVE]
    for action, text in examples:
        assert ("Target: N/A\n" in text) == (action != ROLLBACK), (action, text)
    _, upstream, traffic, latency = (_reason(text) for _, text in examples)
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
    for condition in ("Last Change is DEPLOY", "Seconds Since Deploy is less than 600",
                      "Previous Version is not N/A", "Copy Previous Version into the Target line"):  # fmt: skip
        assert condition in prompt[rollback:observe], condition
    assert "the trigger is TRAFFIC_HIGH" in prompt[observe:strict]
    assert "the trigger is LATENCY_HIGH and there was no deploy" in prompt[observe:strict]
    assert "The Target line is N/A unless the action is ROLLBACK." in prompt[strict:]
    assert "SCALE" not in prompt and "Suggested" not in prompt


def test_the_health_agent_knows_payments_its_three_triggers_and_that_no_surge_comes():
    """Spec decision 8: the role paragraph names the service and its normal load, says what each
    trigger means and that no surge is expected."""
    prompt = _agent_prompt(HEALTH_AGENT)
    role = prompt[prompt.index("\n---\n") : prompt.index("DECISION FRAMEWORK")]
    assert "payments, which normally takes about 300 requests per window on 2 replicas" in role
    assert "ML_DETECT_ANOMALIES" in role
    for meaning in ("TRAFFIC_LOW means fewer requests than expected.",
                    "TRAFFIC_HIGH means more requests than expected.",
                    "LATENCY_HIGH means the average latency is above its band while the request count is not "
                    "flagged, so this is not a load problem."):  # fmt: skip
        assert meaning in role, meaning
    assert "No traffic surge is expected" in role


# --- lab 5.1: the ticket classifiers, one per SLA lane (D-068, D-089) ------------------------


@pytest.mark.parametrize("agent", CLASSIFIERS)
def test_each_classifier_answers_a_severity_and_a_reason(agent):
    """Spec decision 20 (D-068), decision 9 (D-089): two labelled lines, plain text."""
    assert "Severity: [HIGH | LOW]\nReason: [one or two sentences]\n" in read(AGENT_FILES[agent])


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


# An example shows its ticket as the INSERT shows one, then the answer. A responder example
# also shows the classifier's reason, as 5.3's INSERT passes it on.
_EXAMPLE_TICKET = re.compile(
    r"\nTICKET (?:ZD-\d{5}|INC\d{7}) from (?:ZENDESK|SERVICENOW)\nPriority: (?P<priority>P[123])\n"
    r"Subject: (?P<subject>[^\n]+)\nDescription: (?P<description>[^\n]+)\n"
    r"(?:Classifier said: (?P<triage>[^\n]+)\n)?Answer:\n"
)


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
    answer: str  # the first answer line's value: a severity or an action
    priority: str
    subject: str
    description: str
    triage: str | None  # what the classifier said, for a responder example
    reason: str  # the answer's Reason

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
    """Each example of a ticket agent, in the prompt's order."""
    found = []
    for answer, text in _examples(read(AGENT_FILES[agent])):
        ticket = _EXAMPLE_TICKET.match(text)
        assert ticket, text
        found.append(_TicketExample(answer, **ticket.groupdict(), reason=_reason(text[ticket.end() :]).strip()))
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
    assert body.count("WHERE") == 1 and f"  WHERE {CLASSIFIER_INSERTS[name]}\n) t,\n" in body
    assert body.count(";") == 1 and body.rstrip().endswith(");")


def test_the_two_classifier_inserts_differ_in_their_filter_and_their_agent_alone():
    """D-089 decision 5: the same columns, parsing and input, so the two lanes write one table in
    one shape; 5.1.3's INSERT is 5.1.2's with the opposite filter and its own agent."""
    p1, non_p1 = (read(name)[read(name).index("INSERT INTO") :] for name in CLASSIFIER_INSERTS)
    expected = p1.replace(CLASSIFIER_INSERTS[P1_INSERT], CLASSIFIER_INSERTS[NON_P1_INSERT]).replace(
        f"'{P1_CLASSIFIER}'", f"'{NON_P1_CLASSIFIER}'"
    )
    assert expected != p1
    assert non_p1 == expected


@pytest.mark.parametrize("name", CLASSIFIER_INSERTS)
def test_each_classifier_insert_writes_the_ticket_verdicts_columns_in_order(name):
    """The seven ticket columns as they came, then the verdict, the reason and the raw answer
    (spec decision 16, D-089 decision 10)."""
    sql = read(name)
    columns, items = _written_columns(sql), _select_items(sql)
    assert columns[7:] == ["severity", "reason", "raw_response"]
    assert items[:7] == [f"t.`{c}`" for c in columns[:7]]
    assert items[7].startswith("CASE") and "Severity:" in items[7]
    assert items[8].startswith("TRIM(") and "Reason:" in items[8]
    assert items[9] == "a.`agent_response`"


def _severity_or_action(sql: str) -> str:
    """The multi-line CASE that turns the answer's first line into a value or INVALID."""
    return sql[sql.index("  CASE\n") : sql.index("  END,\n")]


@pytest.mark.parametrize("name", CLASSIFIER_INSERTS)
def test_each_classifier_parses_its_severity_as_the_metric_inserts_parse_an_action(name):
    """The same agent_status handling and the same regex, on the Severity line: HIGH and LOW
    are the only values, and anything else is INVALID."""
    release = _severity_or_action(read(RELEASE_INSERT))
    expected = release.replace("Action:", "Severity:").replace("IN ('ROLLBACK', 'OBSERVE')", "IN ('HIGH', 'LOW')")
    assert "Severity:" in expected and "IN ('HIGH', 'LOW')" in expected
    assert _severity_or_action(read(name)) == expected


def test_every_insert_parses_the_reason_the_same_way():
    """One Reason expression, with two endings: to the end of the answer when Reason is the agent's
    last line, and to the end of its own line when another line follows it, as the security agent's
    Patch line does (D-070)."""

    def reason(name):
        [line] = [line for line in read(name).splitlines() if "REGEXP_EXTRACT" in line and "Reason:" in line]
        return line.strip().rstrip(",")

    to_the_end = r"TRIM(REGEXP_EXTRACT(a.`agent_response`, '\*{0,2}Reason:\*{0,2}\s*([\s\S]+?)$', 1))"
    to_the_line_end = to_the_end.replace(r"([\s\S]+?)$", r"([^\n]+)")
    found = {}
    for name, (agent, _) in INSERTS.items():
        found.setdefault(OUTPUT_LINES[agent][-1] == "Reason:", set()).add(reason(name))
    assert found == {True: {to_the_end}, False: {to_the_line_end}}


@pytest.mark.parametrize("name", CLASSIFIER_INSERTS)
def test_each_classifier_input_names_the_ticket_and_survives_a_null_text(name):
    """Its id, source, priority, subject and description, labelled as in the prompt examples.
    CONCAT returns null when any argument is null, so the two free-text columns fall back to
    N/A, as Last Change does in 4.3."""
    sql = read(name)
    concat = sql[sql.index("  CONCAT(\n") : sql.index(")) AS a(")]
    for line in ("'TICKET ', t.`ticket_id`, ' from ', t.`source`, '\\n',",
                 "'Priority: ', t.`priority`, '\\n',",
                 "'Subject: ', COALESCE(t.`subject`, 'N/A'), '\\n',",
                 "'Description: ', COALESCE(t.`description`, 'N/A')\n"):  # fmt: skip
        assert line in concat, line


# --- lab 5.3: the ticket responder (D-068) -------------------------------------------------


def test_the_responder_answers_an_action_and_a_reason_and_never_a_target():
    """Spec decision 22: two labelled lines. A ticket has no version to roll back to and no
    replica count, so there is no Target line (checked with the other agents' lines)."""
    prompt = read(AGENT_FILES[TICKET_RESPONDER])
    assert "Action: [ROLLBACK | SCALE_OUT | INVESTIGATE_UPSTREAM]\nReason: [one or two sentences]\n" in prompt
    assert "There is no Target line: there is never a version or a replica count to give." in prompt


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
        assert example.triage, f"the {example.answer} example has no Classifier said line"
        assert "customers" in example.triage and re.search(r"\b(buy|pay)\b", example.triage), example.triage


# The cue each action's example names in its Reason (spec decision 10): the release, the load,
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
    assert body.count("WHERE") == 1 and "  WHERE `severity` = 'HIGH'\n) tr,\n" in body
    assert body.count(";") == 1 and body.rstrip().endswith(");")


def test_the_responder_insert_writes_a_ticket_decision():
    """D-073: checkout_decisions' seven columns, positionally: the ticket's time, id, source and
    subject as ticket_triage has them, then the parsed action, the reason and the raw answer."""
    sql = read(RESPONDER_INSERT)
    written = dict(zip(_written_columns(sql), _select_items(sql), strict=True))
    assert list(written) == list(TICKET_DECISION_COLUMNS)
    for column in ("event_time", "ticket_id", "source", "subject"):
        assert written[column] == f"tr.`{column}`", column
    assert written["action"].startswith("CASE") and "Action:" in written["action"]
    assert written["reason"].startswith("TRIM(") and "Reason:" in written["reason"]
    assert written["raw_response"] == "a.`agent_response`"


def test_the_responder_parses_its_action_as_the_metric_inserts_do():
    """The same agent_status handling and the same regex: its three actions are the only
    values, and anything else is INVALID."""
    release = _severity_or_action(read(RELEASE_INSERT))
    expected = release.replace("IN ('ROLLBACK', 'OBSERVE')", "IN ('ROLLBACK', 'SCALE_OUT', 'INVESTIGATE_UPSTREAM')")
    assert expected != release
    assert _severity_or_action(read(RESPONDER_INSERT)) == expected


def test_the_responder_input_is_the_ticket_and_the_triage_reason():
    """Spec decision 22: the ticket, labelled as the classifier reads it, then the classifier's
    reason, which shows the chain. The reason is null when the classifier's answer had no
    Reason line, and CONCAT returns null when any argument is null, so it falls back to N/A,
    like the subject and the description."""
    sql = read(RESPONDER_INSERT)
    concat = sql[sql.index("  CONCAT(\n") : sql.index(")) AS a(")]
    lines = ("'TICKET ', tr.`ticket_id`, ' from ', tr.`source`, '\\n',",
             "'Priority: ', tr.`priority`, '\\n',",
             "'Subject: ', COALESCE(tr.`subject`, 'N/A'), '\\n',",
             "'Description: ', COALESCE(tr.`description`, 'N/A'), '\\n',",
             "'Classifier said: ', COALESCE(tr.`reason`, 'N/A')\n")  # fmt: skip
    positions = [concat.index(line) for line in lines]
    assert positions == sorted(positions)


# --- lab 6.3: the security agent (D-070) ---------------------------------------------------


def test_the_security_agent_answers_an_action_a_reason_and_the_patch_agent_reply():
    """Spec decision 16: three labelled lines, plain text. The Patch line holds the patch agent's
    reply as it came, for lab 6.4 to parse, or N/A. Their order and the allowed actions are
    checked with the other agents', from OUTPUT_LINES and ALLOWED_ANSWERS, which lab 6.4's
    tests read too."""
    prompt = _prompt(read(AGENT_FILES[SECURITY_AGENT]))
    assert (
        "Action: [PATCH | DISMISS]\nReason: [one or two sentences]\n"
        "Patch: [the answer from patch_agent_tool, copied exactly | N/A]\n"
    ) in prompt
    assert "nothing before or after" in prompt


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


def test_the_security_agent_calls_the_tool_once_on_patch_only_and_copies_its_answer():
    """Spec decision 16: one call, with the request line and nothing else, and its answer copied
    exactly into the Patch line. A failed call says FAILED and why, and a commit is never made up:
    lab 6.4 derives FAILED from a PATCH without a commit. On DISMISS, no call and N/A."""
    prompt = _prompt(read(AGENT_FILES[SECURITY_AGENT]))
    rules = prompt[prompt.index("PATCH AGENT — ") : prompt.index("STRICT VALUES")]
    for wording in ("Use it only for PATCH", "Call patch_agent_tool once, with exactly this line and nothing else",
                    "copy that answer exactly into the Patch line",
                    "If the call fails, write Patch: FAILED and a few words on why.",
                    "Never write a commit the tool did not return.",
                    "For DISMISS, never call the tool, and write Patch: N/A."):  # fmt: skip
        assert wording in rules, wording


# The request line as the prompt states it: PATCH, then the request's fields in angle brackets.
_STATED_REQUEST = re.compile(r"PATCH(?: (?:<\w+>|->))+")


def _stated_request(prompt: str) -> str:
    [stated] = set(_STATED_REQUEST.findall(prompt))
    return stated


def _request_for(stated: str, fields: dict[str, str]) -> str:
    """The stated request line, each placeholder replaced by the field it names."""
    return re.sub(r"<(\w+)>", lambda m: fields[m[1]], stated)


def test_the_stated_request_line_is_the_one_the_patch_agent_parses():
    """The placeholders are REQUEST's fields, in its order, and the line filled in with any
    critical advisory is a request patch-agent parses back into the same values, so the bump and
    the commit in its reply are about the finding (D-070)."""
    stated = _stated_request(_prompt(read(AGENT_FILES[SECURITY_AGENT])))
    assert re.findall(r"<(\w+)>", stated) == sorted(REQUEST.groupindex, key=REQUEST.groupindex.get)
    for advisory in finding_templates.ADVISORIES[True]:
        fields = {"repository": "checkout"} | {
            k: getattr(advisory, k) for k in ("cve_id", "package", "installed_version", "fixed_version")
        }
        request = REQUEST.fullmatch(_request_for(stated, fields))
        assert request and request.groupdict() == fields, advisory.cve_id


# A security agent example shows its finding as lab 6.4's input shows one (issue 07), then, for
# a PATCH, the call to the tool and the patch agent's reply, then the answer.
_EXAMPLE_FINDING = re.compile(
    r"\nFINDING (?P<finding_id>SCAN-\d{6}) in (?P<repository>[\w-]+)\n"
    r"CVE: (?P<cve_id>CVE-\d{4}-\d{4,}) \(CVSS (?P<cvss_score>\d+\.\d)\)\n"
    r"Package: (?P<package>\S+) (?P<installed_version>\S+), fixed in (?P<fixed_version>\S+)\n"
    r"Scanner said: (?P<finding>[^\n]+)\n"
    r"(?:You call patch_agent_tool with: (?P<request>[^\n]+)\npatch_agent_tool replies: (?P<reply>[^\n]+)\n)?"
    r"Answer:\nAction: (?P<action>\w+)\nReason: (?P<reason>[^\n]+)\nPatch: (?P<patch>[^\n]+)\n"
)


def _critical_template(example: dict[str, str]) -> FindingTemplate:
    """The approved critical template an example's scanner sentence fills in: with the advisory its
    CVE line names, the repository its FINDING line names, and a value of each other pool."""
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
        and any(t.sentence.format(**values, **drawn) == example["finding"] for drawn in draws)
    ]
    return template


def _security_examples() -> list[tuple[str, FindingTemplate, dict[str, str | None]]]:
    """(action, the approved template its finding fills in, the example's parts) per example."""
    found = []
    for action, text in _examples(read(AGENT_FILES[SECURITY_AGENT])):
        assert not re.search(r"[{}]|<\w+>", text), f"a placeholder is left in the {action} example"
        example = _EXAMPLE_FINDING.fullmatch(text.rstrip("\n") + "\n")
        assert example, text
        assert example["action"] == action
        found.append((action, _critical_template(example.groupdict()), example.groupdict()))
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
        assert template.expected_action == action, example["finding"]
        assert 9.0 <= float(example["cvss_score"]) <= 10.0, example["cvss_score"]
    assert len({example["finding_id"] for *_, example in examples}) == len(examples)


def test_the_patch_example_sends_the_request_line_and_copies_a_real_reply():
    """The example's request is the stated line filled in from its finding, which patch-agent
    parses back. The reply is what patch-agent answers that request (its commit, its format, a
    delay within its bounds), and the Patch line is that reply, copied exactly."""
    stated = _stated_request(_prompt(read(AGENT_FILES[SECURITY_AGENT])))
    [example] = [example for action, _, example in _security_examples() if action == PATCH]
    fields = {k: example[k] for k in REQUEST.groupindex}
    assert example["request"] == _request_for(stated, fields)
    assert REQUEST.fullmatch(example["request"]).groupdict() == fields
    reply = example["reply"]
    started, finished = (
        datetime.fromisoformat(pattern.search(reply).group(1).replace("Z", "+00:00"))
        for pattern in (REPLY_STARTED, REPLY_FINISHED)
    )
    assert reply == format_reply(example["request"], started, finished)
    assert DEFAULT_MIN_DELAY <= (finished - started).total_seconds() <= DEFAULT_MAX_DELAY
    assert example["patch"] == reply


def test_the_dismiss_examples_call_nothing_and_have_no_patch():
    examples = [(template, example) for action, template, example in _security_examples() if action == DISMISS]
    assert examples
    for template, example in examples:
        assert example["request"] is None and example["reply"] is None, template.dismiss_reason
        assert example["patch"] == "N/A", template.dismiss_reason


# What each example's Reason names (spec decision 16): where the package sits, and for a PATCH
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
            assert cue in example["reason"], (action, template.dismiss_reason, example["reason"])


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


# --- lab 6.4: the security agent's INSERT (D-070) ------------------------------------------

# A small evaluator of the SQL lab 6.4's select list and input are made of, so these tests run
# the INSERT's own parsing on an answer rather than read its text (lab 4.3's health trigger uses
# it too). It knows only what the INSERTs use, and follows Flink where that matters: a function
# of a null is null (CONCAT included), a comparison with a null is null, a CASE takes only a true
# WHEN, REGEXP_EXTRACT is Java's find (the first match, ASCII classes) and null without one, TRIM
# trims spaces, and TO_TIMESTAMP reads a Java date-time pattern "under the UTC+0 time zone"
# (Confluent's reference) into a naive datetime, null when the string does not parse. A string
# literal is taken as written, doubled quotes aside: '\n' stays a backslash and an n, which a
# regex reads as a newline.
_SQL_TOKEN = re.compile(
    r"\s*(?:(?P<string>'(?:[^']|'')*')|(?P<column>(?:\w+\.)?`\w+`)|(?P<number>\d+)|(?P<word>\w+)|(?P<symbol>[=(),]))"
)
_JAVA_DATE_FIELDS = {"yyyy": "%Y", "MM": "%m", "dd": "%d", "HH": "%H", "mm": "%M", "ss": "%S", "SSS": "%f"}


def _regexp_extract(text: str | None, pattern: str, group: int) -> str | None:
    match = None if text is None else re.search(pattern, text, re.ASCII)
    return None if match is None else match.group(group)


def _to_timestamp(text: str | None, pattern: str) -> datetime | None:
    if text is None:
        return None
    parts = re.findall(r"'[^']*'|yyyy|MM|dd|HH|mm|ss|SSS|[^'A-Za-z]+", pattern)
    assert "".join(parts) == pattern, f"a pattern letter this evaluator does not know: {pattern}"
    python = "".join(part[1:-1] if part.startswith("'") else _JAVA_DATE_FIELDS.get(part, part) for part in parts)
    try:
        return datetime.strptime(text, python)
    except (ValueError, re.error):
        return None


_SQL_FUNCTIONS = {
    "CONCAT": lambda *args: None if None in args else "".join(args),
    "COALESCE": lambda *args: next((arg for arg in args if arg is not None), None),
    "UPPER": lambda text: None if text is None else text.upper(),
    "TRIM": lambda text: None if text is None else text.strip(" "),
    "REGEXP_EXTRACT": _regexp_extract,
    "TO_TIMESTAMP": _to_timestamp,
}


class _Evaluation:
    """One SQL expression's value, with the columns it reads in `env` (f.`finding_id`, ...,
    or `traffic_status` where the expression names a column bare)."""

    def __init__(self, text: str, env: dict[str, object]):
        self.tokens, self.pos, self.env, text = [], 0, env, text.strip()
        while self.pos < len(text):
            token = _SQL_TOKEN.match(text, self.pos)
            assert token, f"SQL this evaluator cannot read: {text[self.pos :]!r}"
            self.tokens.append((token.lastgroup, token[token.lastgroup]))
            self.pos = token.end()
        self.pos = 0

    def value(self) -> object:
        value = self.condition()
        assert self.pos == len(self.tokens), self.tokens[self.pos :]
        return value

    def at(self, *words: str) -> bool:
        return self.pos < len(self.tokens) and self.tokens[self.pos][1].upper() in words

    def take(self, *words: str) -> tuple[str, str]:
        kind, text = self.tokens[self.pos]
        assert not words or (kind in ("word", "symbol") and text.upper() in words), (text, words)
        self.pos += 1
        return kind, text

    def condition(self) -> object:
        """Comparisons joined by AND, in SQL's three values: false wins, then null."""
        value = self.comparison()
        while self.at("AND"):
            self.take()
            both = (value, self.comparison())
            value = False if False in both else None if None in both else True
        return value

    def comparison(self) -> object:
        left = self.operand()
        if self.at("="):
            self.take()
            right = self.operand()
            return None if left is None or right is None else left == right
        if self.at("IN"):
            self.take()
            self.take("(")
            options = [self.operand()]
            while self.at(","):
                self.take()
                options.append(self.operand())
            self.take(")")
            return None if left is None else left in options
        if self.at("IS"):
            self.take()
            negated = self.at("NOT")
            if negated:
                self.take()
            self.take("NULL")
            return (left is None) != negated
        return left

    def operand(self) -> object:
        kind, text = self.take()
        if kind == "string":
            return text[1:-1].replace("''", "'")
        if kind == "number":
            return int(text)
        if kind == "column":
            return self.env[text]
        if text.upper() == "CASE":
            return self.case()
        self.take("(")
        if text.upper() == "CAST":
            value = self.condition()
            self.take("AS")
            self.take("STRING")
            self.take(")")
            # Java prints a double of this range as Python does: 9.0, 9.8, 10.0.
            return None if value is None else repr(value) if isinstance(value, float) else str(value)
        args = [self.condition()]
        while self.at(","):
            self.take()
            args.append(self.condition())
        self.take(")")
        return _SQL_FUNCTIONS[text.upper()](*args)

    def case(self) -> object:
        chosen = []
        while self.at("WHEN"):
            self.take()
            when = self.condition()
            self.take("THEN")
            then = self.condition()
            if when is True:
                chosen.append(then)
        if self.at("ELSE"):
            self.take()
            chosen.append(self.condition())
        self.take("END")
        return chosen[0] if chosen else None


def _flink(expression: str, env: dict[str, object]) -> object:
    return _Evaluation(expression, env).value()


def _columns(table: str) -> list[str]:
    return re.findall(r"^\s+`(\w+)`", read(f"*_create_table_{table}.sql"), re.MULTILINE)


def _security_items() -> dict[str, str]:
    """code_security_decisions' columns, in its DDL's order, each with the expression lab 6.4 writes to it."""
    sql = read(SECURITY_INSERT)
    return dict(zip(_written_columns(sql), _select_items(sql), strict=True))


def _agent_input(sql: str) -> str:
    """The expression an INSERT hands AI_RUN_AGENT after the agent's name: what the agent reads."""
    call = sql[sql.index("AI_RUN_AGENT(") : sql.index(")) AS a(")]
    return call[call.index("',") + 2 :]


# A critical finding as lab 6.4 reads it from critical_cves: the patch agent's own example. Its
# event_time is a naive datetime holding UTC, as a TIMESTAMP(3) is decoded (D-048).
_FINDING = {
    "event_time": datetime(2026, 12, 8, 11, 42, 1, 500_000),
    "finding_id": "SCAN-000123",
    "repository": "checkout",
    "cve_id": "CVE-2026-41234",
    "package": "urllib3",
    "installed_version": "1.26.4",
    "fixed_version": "1.26.18",
    "cvss_score": 9.8,
    "finding": "The deployed checkout service loads urllib3 1.26.4 at runtime, and the scanner found calls to it.",
}
_REQUEST = "PATCH checkout CVE-2026-41234 urllib3 1.26.4 -> 1.26.18"
_STARTED = datetime(2026, 12, 8, 11, 42, 3, 120_000, tzinfo=timezone.utc)
_FINISHED = datetime(2026, 12, 8, 11, 42, 9, 870_000, tzinfo=timezone.utc)
_REPLY = format_reply(_REQUEST, _STARTED, _FINISHED)
_REASON = "urllib3 ships in the deployed checkout service, and the scanner found calls to the vulnerable code."
# What issue 02 saw when patch-agent was stopped: Flink could not fetch its agent card.
_A2A_ERROR = (
    "Exception while initializing A2A client for agent: `env-000000`.`lkc-000000`.`security_agent` with URL: "
    "https://patch-agent.example.com. ERROR: Failed to obtain agent card: 502"
)


def _naive_utc(moment: datetime) -> datetime:
    return moment.astimezone(timezone.utc).replace(tzinfo=None)


def _decision(answer: str | None, status: str = "SUCCESS", finding: dict | None = None) -> dict[str, object]:
    """The code_security_decisions row lab 6.4 writes for a critical finding and the agent's answer."""
    env = {f"f.`{column}`": value for column, value in (finding or _FINDING).items()}
    env |= {"a.`agent_status`": status, "a.`agent_response`": answer}
    return {column: _flink(expression, env) for column, expression in _security_items().items()}


def test_the_security_insert_writes_a_decision_for_every_critical_finding():
    """One statement, from critical_cves into code_security_decisions, with no filter: lab 6.1 kept only the
    critical findings, and each one is decided and written, DISMISS ones included. The earliest
    offset is checked with the other INSERTs."""
    sql = read(SECURITY_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    assert body.startswith("INSERT INTO `code_security_decisions`\nSELECT\n")
    assert "FROM `critical_cves` /*+" in body and "WHERE" not in body
    assert body.count(";") == 1 and body.rstrip().endswith(");")


def test_the_security_insert_writes_the_code_security_decisions_columns_in_order():
    """Spec decision 11: the finding's five columns as they came, then the decision, the patch and
    the raw answer, in code_security_decisions' DDL order."""
    written = _security_items()
    assert list(written) == [
        "event_time", "finding_id", "repository", "cve_id", "cvss_score",
        "action", "reason", "patch_status", "commit_sha", "patch_started_at", "patch_finished_at",
        "raw_response",
    ]  # fmt: skip
    copied = list(written)[:5]
    assert [written[column] for column in copied] == [f"f.`{column}`" for column in copied]
    assert written["action"].startswith("CASE") and written["patch_status"].startswith("CASE")
    assert written["reason"].startswith("TRIM(REGEXP_EXTRACT(")
    assert written["commit_sha"].startswith("REGEXP_EXTRACT(")
    for column in ("patch_started_at", "patch_finished_at"):
        assert re.match(r"TO_TIMESTAMP\(\s+REGEXP_EXTRACT\(", written[column]), column
    assert written["raw_response"] == "a.`agent_response`"
    decision = _decision(f"Action: PATCH\nReason: {_REASON}\nPatch: {_REPLY}")
    assert {column: decision[column] for column in copied} == {column: _FINDING[column] for column in copied}
    assert list(_FINDING) == _columns("critical_cves")


def test_the_security_insert_parses_its_action_as_the_metric_inserts_do():
    """The same agent_status handling and the same regex: PATCH and DISMISS are the only values,
    and anything else is INVALID."""
    release = _severity_or_action(read(RELEASE_INSERT))
    expected = release.replace("IN ('ROLLBACK', 'OBSERVE')", "IN ('PATCH', 'DISMISS')")
    assert expected != release
    assert _severity_or_action(read(SECURITY_INSERT)) == expected


def _patterns(expression: str) -> list[str]:
    """The regexes an expression hands REGEXP_EXTRACT, as Flink gets them."""
    found = re.findall(r"REGEXP_EXTRACT\(a\.`agent_response`, '((?:[^']|'')*)', 1\)", expression)
    return [pattern.replace("''", "'") for pattern in found]


def test_the_security_insert_reads_the_lines_the_security_agent_declares():
    """Action and Reason are found by their labels, as in the other INSERTs. The commit and the
    patch's start and finish are found on the Patch line, by the patch agent's own reply patterns
    (scripts/patchagent/reply.py), the first match on that line, so the reply and the parsing
    cannot drift apart."""

    def label(line: str) -> str:
        return r"\*{0,2}" + line + r"\*{0,2}"

    action, reason, patch = OUTPUT_LINES[SECURITY_AGENT]
    written = _security_items()
    assert _patterns(written["action"]) == [label(action) + r"\s*([^\n]+)"] * 2
    assert _patterns(written["reason"]) == [label(reason) + r"\s*([^\n]+)"]
    replies = {"commit_sha": REPLY_COMMIT, "patch_started_at": REPLY_STARTED, "patch_finished_at": REPLY_FINISHED}
    for column, reply in replies.items():
        assert _patterns(written[column]) == [label(patch) + r"[^\n]*?" + reply.pattern], column


@pytest.mark.parametrize(
    "request_text",
    [_REQUEST, "please bump urllib3 in checkout to 1.26.18"],
    ids=["parsed request", "unparsed request"],
)
def test_the_insert_reads_the_commit_and_both_times_out_of_any_reply(request_text):
    """The reply contract (D-070): patch-agent's reply, to a request it parsed or to one it echoes,
    copied into the Patch line, gives back its commit and the patch's start and finish. The times
    come back as UTC whatever zone patch-agent ran in, as event_time holds UTC (D-048), so the
    wall can subtract one from the other."""
    cet = timezone(timedelta(hours=1))
    reply = format_reply(request_text, _STARTED.astimezone(cet), _FINISHED.astimezone(cet))
    assert reply.startswith("Patched (") == (request_text != _REQUEST)
    decision = _decision(f"Action: PATCH\nReason: {_REASON}\nPatch: {reply}")
    assert decision["commit_sha"] == commit_for(request_text)
    assert decision["patch_started_at"] == _naive_utc(_STARTED)
    assert decision["patch_finished_at"] == _naive_utc(_FINISHED)
    assert decision["patch_started_at"] - decision["event_time"] == timedelta(seconds=1.62)
    assert decision["patch_status"] == "PATCHED"


@pytest.mark.parametrize(
    ("status", "answer", "action", "patch_status", "commit"),
    [
        pytest.param("SUCCESS", f"Action: PATCH\nReason: {_REASON}\nPatch: {_REPLY}",
                     PATCH, "PATCHED", commit_for(_REQUEST), id="a patch with its commit"),
        pytest.param("SUCCESS", f"**Action:** PATCH\n**Reason:** {_REASON}\n**Patch:** {_REPLY}",
                     PATCH, "PATCHED", commit_for(_REQUEST), id="in markdown bold"),
        pytest.param("SUCCESS", f"You call patch_agent_tool with: {_REQUEST}\npatch_agent_tool replies: {_REPLY}\n"
                     f"Answer:\nAction: PATCH\nReason: {_REASON}\nPatch: {_REPLY}",
                     PATCH, "PATCHED", commit_for(_REQUEST), id="after the example's tool lines"),
        pytest.param("SUCCESS", f"Action: PATCH\nReason: {_REASON}\nPatch: FAILED, the patch agent did not answer.",
                     PATCH, "FAILED", None, id="a failed call, said"),
        pytest.param("SUCCESS", f"Action: PATCH\nReason: {_REASON}\nPatch: {_REPLY.split(' in commit ')[0]}",
                     PATCH, "FAILED", None, id="a reply copied without its commit"),
        pytest.param("SUCCESS", f"Action: PATCH\nReason: {_REASON}",
                     PATCH, "FAILED", None, id="no Patch line"),
        pytest.param("SUCCESS", f"Action: DISMISS\nReason: {_REASON}\nPatch: N/A",
                     DISMISS, "N/A", None, id="a dismissal"),
        pytest.param("SUCCESS", f"Action: UPGRADE\nReason: {_REASON}\nPatch: {_REPLY}",
                     "INVALID", "N/A", commit_for(_REQUEST), id="an action out of the set"),
        pytest.param("SUCCESS", _A2A_ERROR, "INVALID", "N/A", None, id="the patch agent stopped"),
        pytest.param("FAILED", _A2A_ERROR, "INVALID", "N/A", None, id="a failed agent call"),
        pytest.param("FAILED", f"Action: PATCH\nReason: {_REASON}\nPatch: FAILED",
                     "INVALID", "N/A", None, id="a failed agent call that says PATCH"),
    ],
)  # fmt: skip
def test_patch_status_is_patched_failed_or_not_applicable(status, answer, action, patch_status, commit):
    """Spec decision 17: PATCHED for a PATCH whose Patch line holds a commit, FAILED for a PATCH
    without one, N/A otherwise, worked out by the INSERT and never by the agent. The commit and the
    times say what the Patch line holds, whatever the action; null when they do not parse."""
    decision = _decision(answer, status)
    assert (decision["action"], decision["patch_status"], decision["commit_sha"]) == (action, patch_status, commit)
    times = (decision["patch_started_at"], decision["patch_finished_at"])
    assert times == ((_naive_utc(_STARTED), _naive_utc(_FINISHED)) if commit else (None, None))
    assert decision["raw_response"] == answer


def _finding_of(example: dict[str, str | None]) -> dict[str, object]:
    """The critical_cves row a security agent example shows."""
    return _FINDING | {k: example[k] for k in _FINDING if k in example} | {"cvss_score": float(example["cvss_score"])}


def test_the_security_input_shows_a_finding_as_the_examples_do():
    """Spec decision 17: built from each of lab 6.3's examples, the input is that example's four
    lines, word for word, so the agent reads a finding as it was shown one. The lines are joined by
    a backslash and an n, as in the other INSERTs."""
    sql = read(SECURITY_INSERT)
    examples = _examples(read(AGENT_FILES[SECURITY_AGENT]))
    assert examples
    for action, text in examples:
        example = _EXAMPLE_FINDING.fullmatch(text.rstrip("\n") + "\n").groupdict()
        env = {f"f.`{column}`": value for column, value in _finding_of(example).items()}
        assert _flink(_agent_input(sql), env).split("\\n") == text.strip("\n").split("\n")[:4], action


@pytest.mark.parametrize("column", [c for c in _FINDING if c not in ("event_time", "cvss_score")])
def test_a_null_column_still_gives_the_security_agent_a_finding(column):
    """CONCAT returns null when any argument is null, so each text column falls back to N/A. The
    score needs none: lab 6.1 copies only scores of 9.0 and above, never a null one."""
    sql = read(SECURITY_INSERT)
    env = {f"f.`{c}`": None if c == column else value for c, value in _FINDING.items()}
    text = _flink(_agent_input(sql), env)
    assert text is not None and "N/A" in text, column
    assert "CAST(f.`cvss_score` AS STRING)" in sql
    assert "WHERE `cvss_score` >= 9.0;" in read("04_insert_critical_cves.sql")


def test_the_insert_reads_back_every_answer_the_security_agent_is_shown():
    """Each of lab 6.3's example answers, under its own finding, gives back its action and its
    reason. The PATCH example's Patch line gives the commit patch-agent derives from its request and
    the times of its reply; the DISMISS ones, no patch."""
    examples = _security_examples()
    assert examples
    for action, _, example in examples:
        answer = f"Action: {example['action']}\nReason: {example['reason']}\nPatch: {example['patch']}"
        decision = _decision(answer, finding=_finding_of(example))
        assert (decision["action"], decision["reason"]) == (action, example["reason"])
        patch = [decision[c] for c in ("patch_status", "commit_sha", "patch_started_at", "patch_finished_at")]
        if action == PATCH:
            times = [pattern.search(example["reply"]).group(1) for pattern in (REPLY_STARTED, REPLY_FINISHED)]
            utc = [_naive_utc(datetime.fromisoformat(t.replace("Z", "+00:00"))) for t in times]
            assert patch == ["PATCHED", commit_for(example["request"]), *utc]
        else:
            assert patch == ["N/A", None, None, None], example["finding_id"]


def test_the_security_insert_header_says_what_it_costs_and_how_its_times_compare():
    """The header: the earliest offset (every replayed row is a model call, and on PATCH a call to
    the laptop, so the patch agent starts first), patch_status worked out here, a second run
    overwriting each decision since code_security_decisions is an upsert table (D-076), and the time
    zones checked: event_time and TO_TIMESTAMP both hold UTC."""
    sql = read(SECURITY_INSERT)
    header = " ".join(line.removeprefix("--").strip() for line in sql[: sql.index("INSERT INTO")].splitlines())
    assert header.startswith("6.4 ")
    for words in ("from the earliest offset", "the patch agent on your laptop", "tunnel first",
                  "patch_status is worked out here", "a second run overwrites each decision", "upsert",
                  "TO_TIMESTAMP", "UTC+0", "event_time"):  # fmt: skip
        assert words in header, words
    assert "writes every decision twice" not in header and "empties the table" not in header


def test_lab_6_4_reads_a_stopped_patch_agent_as_invalid():
    """A stopped patch agent fails the whole agent call at its agent card (issue 02), so lab 6.4
    writes INVALID and N/A, never a PATCH without a commit."""
    for status in ("SUCCESS", "FAILED"):
        decision = _decision(_A2A_ERROR, status=status)
        assert (decision["action"], decision["patch_status"]) == ("INVALID", "N/A")


@pytest.mark.parametrize("name", INSERTS)
def test_no_input_label_holds_a_label_the_answer_is_parsed_by(name):
    """Each INSERT parses the answer with REGEXP_EXTRACT on its labels (`Action:`, `Reason:`, ...),
    which takes the first match. An input label that holds one, as `Triage Reason:` holds
    `Reason:`, would be parsed instead whenever the model echoes its input."""
    sql = read(name)
    concat = sql[sql.index("AI_RUN_AGENT(") : sql.index(")) AS a(")]
    labels = re.findall(r"[A-Z][A-Za-z ]*:", " ".join(re.findall(r"'([^']*)'", concat)))
    assert labels, name
    parsed = {line for lines in OUTPUT_LINES.values() for line in lines}
    assert [(label, line) for label in labels for line in parsed if line in label] == [], name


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
    """The Action line of a metric agent or the responder, the Severity line of a classifier."""
    prompt = read(AGENT_FILES[agent])
    label = OUTPUT_LINES[agent][0].rstrip(":")
    stated = re.search(rf"the {label} line must be exactly ([^.]+)\.", prompt)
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
    """The docs type the first AI_RUN_AGENT argument as STRING (D-033)."""
    agent, _ = INSERTS[name]
    sql = read(name)
    assert f"AI_RUN_AGENT(\n  '{agent}'," in sql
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
    assert "ELSE 'INVALID'" in sql
    for answer in ALLOWED_ANSWERS[agent]:
        assert f"'{answer}'" in sql
    for action in set(ACTIONS) - set(ALLOWED_ANSWERS[agent]):
        assert f"'{action}'" not in sql, "an agent must not accept another agent's action"
    assert "a.`agent_response`" in sql, "the raw answer is always written"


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
    assert body.count("WHERE") == 1 and "  WHERE `error_status` = 'HIGH'\n) h,\n" in body
    assert body.count(";") == 1 and body.rstrip().endswith(");")


def test_the_release_insert_writes_and_tells_its_trigger():
    sql = read(RELEASE_INSERT)
    head = sql[sql.index("INSERT INTO") : sql.index("CASE")]
    assert "'ERROR_RATE_HIGH'," in head, "the written trigger"
    assert "'Trigger: ERROR_RATE_HIGH\\n'" in sql, "the trigger line the agent reads"
    assert AGENT_FOR_TRIGGER["ERROR_RATE_HIGH"] == RELEASE_AGENT, "the scorer routes it to this INSERT's agent"


def test_the_release_insert_tells_the_agent_the_rate_against_the_threshold():
    sql = read(RELEASE_INSERT)
    for line in ("'Error Rate: '", "'  Threshold: 25 %\\n'", "'Errors: '", "' requests\\n'",
                 "'Last Change: '", "'  Seconds Since Deploy: '", "'Previous Version: '"):  # fmt: skip
        assert line in sql, line
    assert "ROUND(h.`error_rate` * 100, 1)" in sql


def test_the_health_insert_takes_every_payments_anomaly():
    """Spec decision 4: a window whose latency or traffic is flagged, in one filter. That it sits
    below the join and reads from the earliest offset is checked with the other INSERTs."""
    sql = read(HEALTH_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    assert body.count("WHERE") == 1
    assert "  WHERE `latency_status` = 'HIGH' OR `traffic_status` IN ('HIGH', 'LOW')\n) h,\n" in body
    assert body.count(";") == 1 and body.rstrip().endswith(");")


def _health_trigger() -> str:
    """The CASE the health INSERT's derived table names `trigger`."""
    return re.search(r"\n    (CASE\n.*?\n    END) AS `trigger`\n", read(HEALTH_INSERT), re.DOTALL).group(1)


def test_the_health_insert_works_out_the_trigger_once_and_uses_it_twice():
    """Spec decision 5: one CASE, in the derived table, written to the trigger column and shown to
    the agent on its Trigger line, so the two cannot disagree."""
    sql = read(HEALTH_INSERT)
    body = sql[sql.index("INSERT INTO") :]
    written = dict(zip(_written_columns(sql), _select_items(sql), strict=True))
    assert written["agent_name"] == f"'{HEALTH_AGENT}'"
    assert written["trigger"] == "h.`trigger`"
    assert "'Trigger: ', h.`trigger`, '\\n'," in _agent_input(sql)
    for trigger in ("TRAFFIC_LOW", "TRAFFIC_HIGH", "LATENCY_HIGH"):
        assert body.count(trigger) == 1 and f"'{trigger}'" in _health_trigger(), trigger


@pytest.mark.parametrize(
    ("latency_status", "traffic_status", "trigger"),
    [
        ("NORMAL", "LOW", "TRAFFIC_LOW"),
        ("HIGH", "LOW", "TRAFFIC_LOW"),
        ("NORMAL", "HIGH", "TRAFFIC_HIGH"),
        ("HIGH", "HIGH", "TRAFFIC_HIGH"),
        ("HIGH", "NORMAL", "LATENCY_HIGH"),
        ("HIGH", "WARMING_UP", "LATENCY_HIGH"),
    ],
)
def test_a_flagged_request_count_comes_before_latency(latency_status, traffic_status, trigger):
    """Spec decision 5: a window whose traffic is flagged is a traffic problem, whatever latency
    does, so every window keeps the trigger it had before D-072, which ops-sim, `evaluate` and the
    wall resolve and score by. `evaluate` expects that same trigger of the window, from the health
    agent."""
    env = {"`latency_status`": latency_status, "`traffic_status`": traffic_status}
    assert _flink(_health_trigger(), env) == trigger
    row = HealthRow("payments", 0.0, 10.0, latency_status=latency_status, traffic_status=traffic_status)
    assert expected_triggers(row) == (trigger,)
    assert AGENT_FOR_TRIGGER[trigger] == HEALTH_AGENT


def test_the_health_input_has_one_shape_for_every_trigger():
    """Spec decision 7: every field, whatever the trigger: the service and its tier, the trigger,
    the latency against its forecast and upper bound, the request count against its forecast and
    band, the last change and the previous version, the nullable text falling back to N/A. Every
    column it reads is one the derived table names, and every one of those is service_health's."""
    sql = read(HEALTH_INSERT)
    concat = _agent_input(sql)
    lines = (
        "'SERVICE ', h.`service_name`, ' (', h.`tier`, ')\\n',",
        "'Trigger: ', h.`trigger`, '\\n',",
        "'Average Latency: ', CAST(ROUND(h.`avg_latency_ms`, 1) AS STRING), ' ms',",
        "'  Expected: ', CAST(ROUND(h.`expected_latency_ms`, 1) AS STRING), ' ms',",
        "'  Expected Upper Bound: ', CAST(ROUND(h.`latency_upper_bound`, 1) AS STRING), ' ms\\n',",
        "'Traffic Count: ', CAST(h.`traffic_count` AS STRING),",
        "'  Expected Traffic Count: ', CAST(ROUND(h.`expected_traffic_count`, 0) AS STRING),",
        "'  Expected Band: ', CAST(ROUND(h.`traffic_lower_bound`, 0) AS STRING),",
        "' to ', CAST(ROUND(h.`traffic_upper_bound`, 0) AS STRING), '\\n',",
        "'Last Change: ', COALESCE(h.`last_change`, 'N/A'),",
        "'  Seconds Since Deploy: ', CAST(h.`seconds_since_deploy` AS STRING), '\\n',",
        "'Previous Version: ', COALESCE(h.`previous_version`, 'N/A')\n",
    )
    positions = [concat.index(line) for line in lines]
    assert positions == sorted(positions)
    assert "CASE" not in concat and "IF(" not in concat, "the input does not change with the trigger"
    derived = sql[sql.index("FROM (\n  SELECT\n") : sql.index("  FROM `service_health`")]
    named = re.findall(r"^    `(\w+)`,$", derived, re.MULTILINE)
    assert set(re.findall(r"h\.`(\w+)`", sql)) == {*named, "trigger"}
    assert set(named) <= set(_columns("service_health"))


def _parsing(sql: str) -> str:
    """The Action, Target and Reason expressions: from the first CASE to the raw response."""
    return sql[sql.index("  CASE") : sql.index("  a.`agent_response`\n")]


def test_both_metric_inserts_parse_the_answer_the_same_way():
    """The same Action, Target and Reason expressions, each with its agent's actions. A Target of
    N/A becomes a null target."""
    release, health = _parsing(read(RELEASE_INSERT)), _parsing(read(HEALTH_INSERT))
    expected = release.replace("IN ('ROLLBACK', 'OBSERVE')", "IN ('ROLLBACK', 'INVESTIGATE_UPSTREAM', 'OBSERVE')")
    assert expected != release and health == expected
    assert "NULLIF(TRIM(REGEXP_EXTRACT(a.`agent_response`, '\\*{0,2}Target:" in health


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
    the DDL's order. The rest is checked by the arity test below."""
    agent, _ = INSERTS[name]
    sql = read(name)
    head = sql[sql.index("INSERT INTO") : sql.index("CASE")]
    assert "h.`window_end`," in head and "h.`service_name`," in head
    assert head.index("h.`window_end`") < head.index("h.`service_name`") < head.index(f"'{agent}'")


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
    with the raw answer, with no typed null for D-068's ticket_id after it."""
    sql = read(name)
    assert "  a.`agent_response`\nFROM (" in sql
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
    assert _named(_comment(table_sql, "action")) == {*ALLOWED_ACTIONS[agent], "INVALID"}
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
    INVALID."""
    line = re.search(r"^\s+`action` (.+)$", ticket_table_sql, re.MULTILINE).group(1)
    assert line.startswith("STRING NOT NULL COMMENT ")
    assert _named(_comment(ticket_table_sql, "action")) == {*ALLOWED_ANSWERS[TICKET_RESPONDER], "INVALID"}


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
