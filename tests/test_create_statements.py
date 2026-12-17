"""`uv run create-statements` (D-121, .scratch/statements-rest-api/spec.md): the platform's Flink
statements, read from sql/, created over the REST API by fixed names, one at a time and in
Terraform's order, without comments, skipped when unchanged and recreated when failed or changed.
Everything here is offline: a fake Flink session holds the statements by name, and a fake
`requests.request` stands in for the HTTP calls."""

from __future__ import annotations

import io
import re
from pathlib import Path

import pytest
import requests

from scripts import create_statements as cs
from scripts import langfuse_export
from scripts.common import flink
from scripts.common.flink import FlinkAPIError, FlinkSession
from scripts.preprovisioned import lookup

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"
URL = "https://patch-agent.example"
MODEL = "anthropic.claude-haiku-4-5"

ALL = cs.selected(with_solution=True)
PLATFORM = cs.selected(with_solution=False)
SQLS = {e.path: cs.prepare(SQL, e.path, MODEL, URL) for e in ALL}
BY_PATH = {e.path: e for e in ALL}

RESOURCES = lookup.Resources(
    organization_id="org-1",
    cloud="AWS",
    region="us-east-1",
    cluster_id="lkc-1",
    cluster_name="R-TACO-DEMO-CLUSTER",
    cluster_bootstrap="",
    cluster_rest_endpoint="",
    compute_pool_id="lfcp-1",
    schema_registry_id="lsrc-1",
    schema_registry_url="",
    flink_rest_endpoint="https://flink.us-east-1.aws.confluent.cloud",
)


class FakeFlink:
    """Statements by name, as the REST API keeps them. A created statement reads PENDING once,
    then its outcome (RUNNING for an INSERT, COMPLETED otherwise, unless `outcomes` says).
    Each read moves a statement one phase along its list, and the last phase stays."""

    def __init__(self, existing=None, outcomes=None, details=None, exceptions=None, ready=(), never_ready=False):
        self.statements: dict[str, dict] = {}
        for name, (sql, phases) in (existing or {}).items():
            self.statements[name] = {"sql": sql, "phases": [phases] if isinstance(phases, str) else list(phases)}
        self.outcomes = outcomes or {}
        self.details = details or {}
        self.exc = exceptions or {}
        self.ready = list(ready)
        self.never_ready = never_ready
        self.taken: dict[str, str] = {}  # a create of this name is refused (409) and the statement holds this SQL
        self.calls: list[tuple[str, str]] = []
        self.sent: dict[str, str] = {}  # the SQL of every create, by name

    def get(self, name):
        self.calls.append(("get", name))
        st = self.statements.get(name)
        if st is None:
            return None
        view = {
            "name": name,
            "spec": {"statement": st["sql"]},
            "status": {"phase": st["phases"][0], "detail": self.details.get(name, "")},
        }
        if len(st["phases"]) > 1:
            st["phases"].pop(0)
        return view

    def create(self, name, sql):
        self.calls.append(("create", name))
        self.sent[name] = sql
        if name in self.taken:
            self.statements[name] = {"sql": self.taken.pop(name), "phases": ["PENDING", "RUNNING"]}
            return False
        if name in self.statements:
            return False
        if name.startswith("platform-ready-"):
            phases = ["FAILED"] if self.never_ready else [self.ready.pop(0) if self.ready else "COMPLETED"]
        else:
            default = "RUNNING" if sql.startswith(("INSERT", "EXECUTE")) else "COMPLETED"
            phases = ["PENDING", *self.outcomes.get(name, [default])]
        self.statements[name] = {"sql": sql, "phases": phases}
        return True

    def delete(self, name):
        self.calls.append(("delete", name))
        self.statements.pop(name, None)

    def exceptions(self, name):
        return self.exc.get(name, [])

    def ops(self, op):
        return [n for o, n in self.calls if o == op and not n.startswith(("platform-ready-", "platform-drop-"))]

    def drops(self):
        """The SQL of every DROP sent, in order."""
        return [self.sent[n] for o, n in self.calls if o == "create" and n.startswith("platform-drop-")]

    def probes(self):
        return [n for o, n in self.calls if o == "create" and n.startswith("platform-ready-")]


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(cs, "POLL_SECONDS", 0)
    monkeypatch.setattr(cs, "READY_POLL_SECONDS", 0)
    # Short limits, so a test that waits on the wrong thing fails fast instead of spinning.
    monkeypatch.setattr(cs, "WAIT_SECONDS", 2)
    monkeypatch.setattr(cs, "READY_SECONDS", 2)
    monkeypatch.setattr(flink, "RETRY_DELAYS", (0, 0, 0))


@pytest.fixture
def rtce(monkeypatch):
    """The RTCE calls, recorded into the fake's calls so their place in the order shows."""
    state = {"exists": False, "fake": None}

    def exists(auth, env_id, cluster_id):
        return state["exists"]

    def create(auth, env_id, resources):
        state["fake"].calls.append(("rtce", cs.RTCE_TOPIC))
        state["exists"] = True

    monkeypatch.setattr(cs, "rtce_topic_exists", exists)
    monkeypatch.setattr(cs, "create_rtce_topic", create)
    return state


def run(fake, rtce, with_solution=False):
    rtce["fake"] = fake
    entries = ALL if with_solution else PLATFORM
    return cs.run(fake, entries, SQLS, ("key", "secret"), "env-1", RESOURCES)


def existing_all(entries, phase_for=lambda e: "COMPLETED"):
    return {e.name: (SQLS[e.path], phase_for(e)) for e in entries}


def is_insert(entry):
    return SQLS[entry.path].startswith(("INSERT", "EXECUTE"))


# --- names and sets -------------------------------------------------------------------------


def test_each_name_is_platform_and_the_path_under_sql():
    assert cs.statement_name("source_service_metrics.sql") == "platform-source-service-metrics"
    assert (
        cs.statement_name("checkout/04_insert_ticket_verdicts_p1.sql")
        == "platform-checkout-04-insert-ticket-verdicts-p1"
    )
    names = [e.name for e in ALL]
    assert len(names) == len(set(names))
    for name in names:
        assert len(name) <= 100
        assert re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", name), name


def test_the_default_run_sends_the_16_platform_statements_and_with_solution_all_44():
    assert len(PLATFORM) == 16
    assert len(ALL) == 44
    assert [e.set for e in ALL].count(cs.INTERMEDIATE) == 8
    assert [e.set for e in ALL].count(cs.SOLUTION) == 20
    assert PLATFORM == [e for e in ALL if e.set == cs.PLATFORM]
    assert BY_PATH[cs.RTCE_AFTER].set == cs.PLATFORM


def test_every_file_in_the_list_exists_and_every_sql_file_is_in_it():
    """sql/langfuse/ is `uv run langfuse`'s (D-132): create-statements never sends it."""
    listed = {e.path for e in ALL}
    langfuse = {e.path for e in langfuse_export.STATEMENTS}
    on_disk = {str(p.relative_to(SQL)) for p in SQL.rglob("*.sql")}
    assert not listed & langfuse
    assert listed | langfuse == on_disk


# --- comments -------------------------------------------------------------------------------

# A reference scanner: at each position the first alternative that matches wins, so a quote
# swallows any comment marks inside it and a comment any quotes inside it.
_TOKEN = re.compile(r"(--[^\n]*)|(/\*\+.*?\*/)|(/\*.*?\*/)|('(?:[^']|'')*'|`[^`]*`)", re.DOTALL)


def _kept_tokens(sql: str) -> list[str]:
    """Hints, quoted strings and backticked names, in order, outside comments."""
    return [m.group(0) for m in _TOKEN.finditer(sql) if m.group(2) or m.group(4)]


def _code_shape(sql: str) -> str:
    """The SQL with comments removed and every kept token as one marker, whitespace collapsed."""
    out = _TOKEN.sub(lambda m: " " if m.group(1) or m.group(3) else "\x00", sql)
    return " ".join(out.split())


@pytest.mark.parametrize("path", [e.path for e in ALL])
def test_every_statement_is_its_file_with_only_the_comments_removed(path):
    raw = (SQL / path).read_text()
    sent = cs.strip_comments(raw)
    assert not any(m.group(1) or m.group(3) for m in _TOKEN.finditer(sent)), "a comment was sent"
    assert _kept_tokens(sent) == _kept_tokens(raw)
    assert _code_shape(sent) == _code_shape(raw)
    assert sent == sent.strip()


def test_the_hints_survive():
    sent = SQLS["web-gateway/07_insert_web_gateway_decisions.sql"]
    assert "/*+ STATE_TTL('e'='1h', 'w'='1h') */" in sent
    assert sent.count("/*+ OPTIONS('scan.startup.mode'='earliest-offset') */") == 2


@pytest.mark.parametrize(
    ("raw", "sent"),
    [
        ("-- header\n-- more\n\nSELECT 1;\n", "SELECT 1;"),
        ("SELECT\n  -- why\n  a\nFROM t;", "SELECT\n  a\nFROM t;"),
        ("SELECT a,   -- the a\n  b FROM t;", "SELECT a,\n  b FROM t;"),
        ("SELECT '-- not a comment', `a--b` FROM t;", "SELECT '-- not a comment', `a--b` FROM t;"),
        ("SELECT 'don''t -- stop' FROM t; -- end", "SELECT 'don''t -- stop' FROM t;"),
        ("SELECT a/* gone */FROM t;", "SELECT a FROM t;"),
        ("SELECT a /* gone */ FROM t;", "SELECT a  FROM t;"),
        ("FROM t /*+ OPTIONS('k'='v') */ x", "FROM t /*+ OPTIONS('k'='v') */ x"),
        ("USING PROMPT 'one\n---\n-- two'", "USING PROMPT 'one\n---\n-- two'"),
    ],
)
def test_strip_comments(raw, sent):
    assert cs.strip_comments(raw) == sent


# --- substitutions --------------------------------------------------------------------------


def test_the_model_file_holds_the_placeholder_once_and_the_sent_sql_holds_the_model():
    assert (SQL / cs.MODEL_FILE).read_text().count(cs.MODEL_PLACEHOLDER) == 1
    sent = SQLS[cs.MODEL_FILE]
    assert cs.MODEL_PLACEHOLDER not in sent
    assert f"'confluent.model' = '{MODEL}'" in sent
    assert sent.startswith("CREATE MODEL IF NOT EXISTS `llm_textgen_model`")


@pytest.mark.parametrize("endpoint", ["<your patch-agent URL>", "https://old-tunnel.trycloudflare.com"])
def test_the_connection_endpoint_becomes_the_url_whatever_the_file_holds(tmp_path, endpoint):
    path = tmp_path / cs.CONNECTION_FILE
    path.parent.mkdir(parents=True)
    path.write_text(f"CREATE CONNECTION `c`\nWITH (\n  'type' = 'a2a',\n  'endpoint' = '{endpoint}'\n);\n")
    sent = cs.prepare(tmp_path, cs.CONNECTION_FILE, MODEL, URL)
    assert f"'endpoint' = '{URL}'" in sent
    assert endpoint not in sent


# --- order ----------------------------------------------------------------------------------


_CREATES = re.compile(r"\bCREATE (?:TABLE|MODEL|AGENT|TOOL|CONNECTION)(?: IF NOT EXISTS)? `(\w+)`")


@pytest.mark.parametrize("with_solution", [False, True])
def test_every_object_a_statement_names_is_created_by_an_earlier_one(with_solution):
    entries = cs.selected(with_solution)
    creator = {}
    for i, e in enumerate(ALL):
        for obj in _CREATES.findall(SQLS[e.path]):
            creator[obj] = i
    position = {e.path: i for i, e in enumerate(ALL)}
    sent = {e.path for e in entries}
    for e in entries:
        sql = SQLS[e.path]
        own = set(_CREATES.findall(sql))
        named = {
            t.strip("`'")
            for t in _kept_tokens(sql)
            if (t.startswith("`") or t.startswith("'")) and t.strip("`'") in creator
        }
        for obj in named - own:
            maker = ALL[creator[obj]]
            assert maker.path in sent, f"{e.path} names {obj}, which {maker.path} creates, not sent here"
            assert position[maker.path] < position[e.path], f"{e.path} names {obj} before {maker.path} creates it"


# --- the rule for one statement -------------------------------------------------------------


def _live(sql, phase):
    return {"spec": {"statement": sql}, "status": {"phase": phase}}


INSERT_SQL = SQLS["insert_progress.sql"]
AGENT_SQL = SQLS["web-gateway/05_create_agent_release_agent.sql"]


@pytest.mark.parametrize(
    ("live", "sql", "expected"),
    [
        (None, INSERT_SQL, ("create", "")),
        (_live(INSERT_SQL, "RUNNING"), INSERT_SQL, ("skip", "RUNNING")),
        (_live("  " + INSERT_SQL.replace("\n", "\n   ") + "\n", "RUNNING"), INSERT_SQL, ("skip", "RUNNING")),
        (_live(INSERT_SQL + " -- x", "RUNNING"), INSERT_SQL, ("recreate", "SQL changed")),
        (_live(INSERT_SQL, "FAILED"), INSERT_SQL, ("recreate", "FAILED")),
        (_live(INSERT_SQL, "STOPPED"), INSERT_SQL, ("recreate", "STOPPED")),
        (_live(INSERT_SQL, "PENDING"), INSERT_SQL, ("wait", "PENDING")),
        (_live(INSERT_SQL, "DELETING"), INSERT_SQL, ("wait", "DELETING")),
        (_live(INSERT_SQL, "DEGRADED"), INSERT_SQL, ("stop", "DEGRADED")),
        (_live("CREATE AGENT `release_agent` old", "COMPLETED"), AGENT_SQL, ("rebuild", "SQL changed")),
        (_live(AGENT_SQL, "FAILED"), AGENT_SQL, ("rebuild", "FAILED")),
    ],
)
def test_decide(live, sql, expected):
    assert cs.decide(live, sql) == expected


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        (
            cs.CONNECTION_FILE,
            [
                "code-security/06_create_tool_patch_agent_tool.sql",
                "code-security/07_create_agent_security_agent.sql",
                "code-security/09_insert_code_security_decisions.sql",
            ],
        ),
        ("web-gateway/05_create_agent_release_agent.sql", ["web-gateway/07_insert_web_gateway_decisions.sql"]),
        ("checkout/02_create_agent_p1_ticket_classifier.sql", ["checkout/04_insert_ticket_verdicts_p1.sql"]),
        ("insert_progress.sql", []),
    ],
)
def test_users_are_the_later_statements_using_the_object_directly_or_through_another(path, expected):
    assert [e.path for e in cs.users(ALL, SQLS, ALL.index(BY_PATH[path]))] == expected


# --- whole runs -----------------------------------------------------------------------------


def test_a_fresh_environment_gets_every_statement_in_order_and_rtce_after_its_table(rtce, capsys):
    fake = FakeFlink()
    assert run(fake, rtce, with_solution=True) == 0
    assert fake.ops("create") == [e.name for e in ALL]
    assert fake.ops("delete") == []
    order = [n for o, n in fake.calls if o in ("create", "rtce") and not n.startswith("platform-ready-")]
    after = order.index(BY_PATH[cs.RTCE_AFTER].name)
    assert order[after + 1] == cs.RTCE_TOPIC
    out = capsys.readouterr().out
    assert "ready: " in out
    assert "Done: 44 created, 0 recreated, 0 skipped." in out
    assert re.search(r"platform-insert-progress\s+create → RUNNING", out)
    assert re.search(r"platform-source-service-metrics\s+create → COMPLETED", out)


def test_the_readiness_check_comes_first_and_its_probe_is_deleted(rtce):
    fake = FakeFlink(ready=["FAILED", "FAILED", "COMPLETED"])
    assert run(fake, rtce) == 0
    probes = fake.probes()
    assert len(probes) == 3
    first_statement = fake.calls.index(("create", PLATFORM[0].name))
    for probe in probes:
        assert fake.calls.index(("delete", probe)) < first_statement
    assert {fake.sent[probe] for probe in probes} == {"SHOW TABLES;"}
    assert not any(probe in fake.statements for probe in probes)


def test_never_ready_stops_before_anything_is_sent(rtce, monkeypatch, capsys):
    monkeypatch.setattr(cs, "READY_SECONDS", 0.05)
    fake = FakeFlink(never_ready=True)
    assert run(fake, rtce) == 1
    assert fake.ops("create") == []
    out = capsys.readouterr().out
    assert "NOT READY" in out
    assert "Stopped before the first statement; nothing was sent." in out


def test_a_second_run_skips_everything(rtce, capsys):
    fake = FakeFlink(existing=existing_all(ALL, lambda e: "RUNNING" if is_insert(e) else "COMPLETED"))
    rtce["exists"] = True
    assert run(fake, rtce, with_solution=True) == 0
    assert fake.ops("create") == []
    assert fake.ops("delete") == []
    out = capsys.readouterr().out
    assert "Done: 0 created, 0 recreated, 44 skipped." in out
    assert re.search(r"rtce code_security_decisions\s+skip \(exists\)", out)


def test_a_changed_insert_is_deleted_and_created_again(rtce, capsys):
    existing = existing_all(PLATFORM, lambda e: "RUNNING" if is_insert(e) else "COMPLETED")
    progress = BY_PATH["insert_progress.sql"].name
    existing[progress] = ("INSERT INTO `progress` SELECT 'old'", "RUNNING")
    fake = FakeFlink(existing=existing)
    assert run(fake, rtce) == 0
    assert fake.ops("delete") == [progress]
    assert fake.ops("create") == [progress]
    assert fake.statements[progress]["sql"] == SQLS["insert_progress.sql"]
    assert re.search(r"platform-insert-progress\s+recreate \(SQL changed\) → RUNNING", capsys.readouterr().out)


def test_a_failed_statement_is_deleted_first_then_created_again(rtce):
    existing = existing_all(PLATFORM)
    name = PLATFORM[2].name
    existing[name] = (SQLS[PLATFORM[2].path], "FAILED")
    fake = FakeFlink(existing=existing)
    assert run(fake, rtce) == 0
    assert fake.calls.index(("delete", name)) < fake.calls.index(("create", name))


def test_a_statement_still_pending_is_waited_on_then_skipped(rtce):
    existing = existing_all(PLATFORM)
    name = PLATFORM[0].name
    existing[name] = (SQLS[PLATFORM[0].path], ["PENDING", "PENDING", "COMPLETED"])
    fake = FakeFlink(existing=existing)
    assert run(fake, rtce) == 0
    assert fake.ops("create") == []


def test_a_failure_stops_the_run_and_says_why(rtce, capsys):
    failing = BY_PATH["checkout/04_insert_ticket_verdicts_p1.sql"]
    fake = FakeFlink(
        outcomes={failing.name: ["FAILED"]},
        details={failing.name: "Table 'ticket_verdicts' not found"},
        exceptions={failing.name: [{"timestamp": "2026-12-10T10:14:03Z", "message": "ValidationException: boom"}]},
    )
    assert run(fake, rtce, with_solution=True) == 1
    created = fake.ops("create")
    assert created[-1] == failing.name
    assert created == [e.name for e in ALL[: ALL.index(failing) + 1]]
    assert failing.name in fake.statements, "the FAILED statement stays for the Console"
    out = capsys.readouterr().out
    assert f"FAILED  {failing.name}   (sql/{failing.path})" in out
    assert "detail: Table 'ticket_verdicts' not found" in out
    assert "2026-12-10T10:14:03Z  ValidationException: boom" in out
    assert f"Stopped: {ALL.index(failing)} of 44 done; nothing after this statement was sent." in out
    assert cs.FIX_STEP in out


# --- lab objects: rebuilt with what uses them (D-126) --------------------------------------

CONNECTION = BY_PATH[cs.CONNECTION_FILE]
TOOL, SECURITY_AGENT, SECURITY_INSERT = (
    BY_PATH["code-security/06_create_tool_patch_agent_tool.sql"],
    BY_PATH["code-security/07_create_agent_security_agent.sql"],
    BY_PATH["code-security/09_insert_code_security_decisions.sql"],
)
DROPS_FOR_THE_CONNECTION = [
    "DROP AGENT IF EXISTS `security_agent`;",
    "DROP TOOL IF EXISTS `patch_agent_tool`;",
    "DROP CONNECTION IF EXISTS `patch_agent_connection`;",
]
OLD_URL = "https://old-tunnel.example"


def test_a_changed_connection_is_rebuilt_with_what_uses_it(rtce, capsys):
    existing = existing_all(ALL, lambda e: "RUNNING" if is_insert(e) else "COMPLETED")
    existing[CONNECTION.name] = (SQLS[CONNECTION.path].replace(URL, OLD_URL), "COMPLETED")
    fake = FakeFlink(existing=existing)
    rtce["exists"] = True
    assert run(fake, rtce, with_solution=True) == 0
    assert fake.ops("delete") == [SECURITY_INSERT.name, SECURITY_AGENT.name, TOOL.name, CONNECTION.name]
    assert fake.drops() == DROPS_FOR_THE_CONNECTION
    first_drop = next(i for i, (o, n) in enumerate(fake.calls) if o == "create" and n.startswith("platform-drop-"))
    assert fake.calls.index(("delete", TOOL.name)) < first_drop < fake.calls.index(("create", CONNECTION.name))
    assert not [n for n in fake.statements if n.startswith("platform-drop-")], "each DROP is deleted once done"
    assert fake.ops("create") == [CONNECTION.name, TOOL.name, SECURITY_AGENT.name, SECURITY_INSERT.name]
    assert URL in fake.statements[CONNECTION.name]["sql"]
    out = capsys.readouterr().out
    assert "rebuild (SQL changed): delete the 3 statements that use it, drop the objects, create again" in out
    assert f"  delete  {SECURITY_INSERT.name}" in out
    assert "  drop    CONNECTION patch_agent_connection" in out
    assert re.search(rf"{CONNECTION.name}\s+rebuild \(SQL changed\) → COMPLETED", out)
    assert "Done: 3 created, 1 recreated, 40 skipped." in out


def test_a_wrong_patch_agent_url_is_fixed_by_running_again_with_the_right_one(rtce, capsys):
    # First run before the tunnel is up: the connection takes any URL, the tool can't read the card.
    fake = FakeFlink(outcomes={TOOL.name: ["FAILED"]}, details={TOOL.name: "agent card unreachable"})
    rtce["fake"] = fake
    old = {**SQLS, CONNECTION.path: SQLS[CONNECTION.path].replace(URL, OLD_URL)}
    assert cs.run(fake, ALL, old, ("key", "secret"), "env-1", RESOURCES) == 1
    assert cs.FIX_STEP in capsys.readouterr().out
    # The tunnel is up and the tfvars file holds its URL: the same command again.
    fake.outcomes.clear()
    fake.calls.clear()
    assert run(fake, rtce, with_solution=True) == 0
    assert fake.ops("delete") == [TOOL.name, CONNECTION.name]
    assert fake.drops() == DROPS_FOR_THE_CONNECTION
    assert fake.ops("create") == [CONNECTION.name, TOOL.name, SECURITY_AGENT.name, SECURITY_INSERT.name]
    assert "Done: 3 created, 1 recreated, 40 skipped." in capsys.readouterr().out


def test_a_failed_lab_object_is_rebuilt_alone_when_nothing_uses_it_yet(rtce):
    agent = BY_PATH["web-gateway/05_create_agent_release_agent.sql"]
    existing = existing_all(ALL[: ALL.index(agent)], lambda e: "RUNNING" if is_insert(e) else "COMPLETED")
    existing[agent.name] = (SQLS[agent.path], "FAILED")
    fake = FakeFlink(existing=existing)
    assert run(fake, rtce, with_solution=True) == 0
    assert fake.ops("delete") == [agent.name]
    assert fake.drops() == ["DROP AGENT IF EXISTS `release_agent`;"]
    assert fake.calls.index(("delete", agent.name)) < fake.calls.index(("create", agent.name))


def test_a_failed_drop_stops_the_run_and_stays_for_the_console(rtce, capsys):
    existing = existing_all(ALL, lambda e: "RUNNING" if is_insert(e) else "COMPLETED")
    existing[CONNECTION.name] = (SQLS[CONNECTION.path].replace(URL, OLD_URL), "COMPLETED")
    fake = FakeFlink(existing=existing)
    create = fake.create

    def refuse_the_tool_drop(name, sql):
        if sql.startswith("DROP TOOL"):
            fake.outcomes[name] = ["FAILED"]
            fake.details[name] = "Tool is in use"
        return create(name, sql)

    fake.create = refuse_the_tool_drop
    assert run(fake, rtce, with_solution=True) == 1
    assert fake.drops() == DROPS_FOR_THE_CONNECTION[:2]
    assert CONNECTION.name in fake.statements, "the old connection statement stays until its object is dropped"
    assert [n for n in fake.statements if n.startswith("platform-drop-patch-agent-tool-")]
    out = capsys.readouterr().out
    assert "FAILED  DROP TOOL IF EXISTS `patch_agent_tool`;" in out
    assert "detail: Tool is in use" in out
    assert cs.DROP_STEP in out


def test_a_statement_that_never_settles_times_out_and_is_left_as_it_is(rtce, monkeypatch, capsys):
    monkeypatch.setattr(cs, "WAIT_SECONDS", 0.05)
    name = PLATFORM[0].name
    fake = FakeFlink(outcomes={name: ["PENDING"]})
    assert run(fake, rtce) == 1
    assert name in fake.statements
    assert fake.ops("delete") == []
    out = capsys.readouterr().out
    assert f"TIMED OUT  {name}" in out
    assert cs.AGAIN_STEP in out


def test_an_unknown_phase_stops_the_run(rtce, capsys):
    name = PLATFORM[0].name
    fake = FakeFlink(existing={name: (SQLS[PLATFORM[0].path], "DEGRADED")})
    assert run(fake, rtce) == 1
    assert "UNKNOWN PHASE" in capsys.readouterr().out
    assert fake.ops("create") == []


def test_a_409_with_our_sql_is_an_earlier_attempt_and_is_waited_on(rtce, capsys):
    progress = BY_PATH["insert_progress.sql"]
    fake = FakeFlink()
    fake.taken[progress.name] = SQLS[progress.path]
    assert run(fake, rtce) == 0
    assert re.search(r"platform-insert-progress\s+create → RUNNING", capsys.readouterr().out)


def test_a_409_with_other_sql_stops_the_run(rtce, capsys):
    progress = BY_PATH["insert_progress.sql"]
    fake = FakeFlink()
    fake.taken[progress.name] = "INSERT INTO `progress` SELECT 'someone else'"
    assert run(fake, rtce) == 1
    assert f"NAME TAKEN  {progress.name}" in capsys.readouterr().out


def test_a_run_without_the_solution_leaves_the_solutions_statements_alone(rtce):
    lab = BY_PATH["code-security/09_insert_code_security_decisions.sql"]
    fake = FakeFlink(existing={lab.name: ("INSERT INTO `code_security_decisions` SELECT 'old'", "FAILED")})
    assert run(fake, rtce) == 0
    assert lab.name in fake.statements
    assert lab.name not in fake.ops("delete")
    assert ("get", lab.name) not in fake.calls


def test_an_http_error_stops_the_run(rtce, capsys):
    fake = FakeFlink()

    create = fake.create

    def refuse(name, sql):
        if name.startswith("platform-ready-"):
            return create(name, sql)
        raise FlinkAPIError("POST", "https://flink.example/statements", 400, "bad request")

    fake.create = refuse
    assert run(fake, rtce) == 1
    assert "HTTP 400 on POST" in capsys.readouterr().out


# --- dry run --------------------------------------------------------------------------------


def test_a_dry_run_changes_nothing_and_says_what_each_would_get(rtce, capsys):
    existing = existing_all(PLATFORM)
    existing[PLATFORM[1].name] = (SQLS[PLATFORM[1].path], "FAILED")
    existing[BY_PATH["insert_progress.sql"].name] = ("INSERT INTO `progress` SELECT 'old'", "RUNNING")
    del existing[PLATFORM[0].name]
    fake = FakeFlink(existing=existing)
    cs.dry_run(fake, PLATFORM, SQLS, ("k", "s"), "env-1", RESOURCES)
    assert [o for o, _ in fake.calls] == ["get"] * len(PLATFORM)
    out = capsys.readouterr().out
    assert re.search(rf"{PLATFORM[0].name}\s+create", out)
    assert re.search(rf"{PLATFORM[1].name}\s+recreate \(FAILED\)", out)
    assert re.search(r"platform-insert-progress\s+recreate \(SQL changed\)", out)
    assert re.search(r"platform-sink-progress\s+skip \(COMPLETED\)", out)
    assert re.search(r"rtce code_security_decisions\s+create", out)
    assert "nothing was changed" in out


def test_a_dry_run_says_a_changed_connection_is_rebuilt_with_what_uses_it(rtce, capsys):
    existing = existing_all(ALL, lambda e: "RUNNING" if is_insert(e) else "COMPLETED")
    existing[CONNECTION.name] = (SQLS[CONNECTION.path].replace(URL, OLD_URL), "COMPLETED")
    fake = FakeFlink(existing=existing)
    cs.dry_run(fake, ALL, SQLS, ("k", "s"), "env-1", RESOURCES)
    assert {o for o, _ in fake.calls} == {"get"}
    out = capsys.readouterr().out
    assert re.search(rf"{CONNECTION.name}\s+rebuild \(SQL changed\): drop it and what uses it, create it again", out)
    for user in (TOOL, SECURITY_AGENT, SECURITY_INSERT):
        assert re.search(rf"{user.name}\s+create again \(after the rebuild of patch_agent_connection\)", out)
    assert re.search(r"platform-web-gateway-07-insert-web-gateway-decisions\s+skip \(RUNNING\)", out)


# --- arguments and main ---------------------------------------------------------------------


def test_there_is_no_flag_for_the_patch_agent_url():
    """It comes from Terraform alone (spec decision 4): a flag could pass a URL that has left it."""
    with pytest.raises(SystemExit) as e:
        cs._parse(["--environment", "env-1", "--with-solution", "--patch-agent-url", URL])
    assert e.value.code == 2


def test_main_finds_the_environment_and_its_resources_and_runs(monkeypatch, rtce, capsys):
    monkeypatch.setenv(cs.KEY_VAR, "key")
    monkeypatch.setenv(cs.SECRET_VAR, "secret")
    envs = [lookup.Environment("env-1", "workshop_env"), lookup.Environment("env-2", "other_env")]
    monkeypatch.setattr(lookup, "visible_environments", lambda key, secret: envs)
    monkeypatch.setattr(lookup, "find_resources", lambda key, secret, env: RESOURCES)
    made = {}
    fake = FakeFlink()
    rtce["fake"] = fake

    def for_environment(**kwargs):
        made.update(kwargs)
        return fake

    monkeypatch.setattr(FlinkSession, "for_environment", staticmethod(for_environment))
    with pytest.raises(SystemExit) as e:
        cs.main(["--environment", "workshop_env"])
    assert e.value.code == 0
    assert made == {
        "rest": RESOURCES.flink_rest_endpoint,
        "org": "org-1",
        "env": "env-1",
        "pool": "lfcp-1",
        "catalog": "workshop_env",
        "database": "R-TACO-DEMO-CLUSTER",
        "key": "key",
        "secret": "secret",
    }
    assert fake.ops("create") == [e.name for e in PLATFORM]
    assert "workshop_env (env-1): 16 statements" in capsys.readouterr().out


# --- --retry: tick the FAILED statements to create again -----------------------------------


def done_phase(entry):
    return "RUNNING" if is_insert(entry) else "COMPLETED"


@pytest.fixture
def picker(monkeypatch):
    """The menu, answered by the test: `answer(failed)` gives the ticked entries (or None, the
    menu cancelled). What it was shown is recorded."""
    state = {"answer": lambda failed: failed, "shown": None, "details": None}

    def pick(failed, details):
        state["shown"], state["details"] = list(failed), dict(details)
        return state["answer"](failed)

    monkeypatch.setattr(cs, "pick", pick)
    return state


def retry(fake, rtce, with_solution=True):
    rtce["fake"] = fake
    entries = ALL if with_solution else PLATFORM
    unselected = [e for e in ALL if e not in entries]
    return cs.retry(fake, entries, SQLS, ("key", "secret"), "env-1", RESOURCES, unselected)


INSERT_02 = BY_PATH["web-gateway/02_insert_service_error_rate.sql"]
HEALTH_INSERT = BY_PATH["payments/05_insert_payments_decisions.sql"]


def test_retry_shows_only_the_failed_statements_in_creation_order_and_retries_the_ticked_in_that_order(
    rtce, picker, capsys
):
    existing = existing_all(ALL, done_phase)
    for e in (SECURITY_INSERT, INSERT_02, HEALTH_INSERT):
        existing[e.name] = (SQLS[e.path], "FAILED")
    fake = FakeFlink(existing=existing, details={SECURITY_INSERT.name: "agent card unreachable"})
    rtce["exists"] = True
    # Ticked in another order than the menu's: the retry still goes in creation order.
    picker["answer"] = lambda failed: [SECURITY_INSERT, INSERT_02]
    assert retry(fake, rtce) == 0
    assert picker["shown"] == [INSERT_02, HEALTH_INSERT, SECURITY_INSERT]
    assert picker["details"][SECURITY_INSERT.name] == "agent card unreachable"
    assert fake.ops("delete") == [INSERT_02.name, SECURITY_INSERT.name]
    assert fake.ops("create") == [INSERT_02.name, SECURITY_INSERT.name]
    assert fake.statements[HEALTH_INSERT.name]["phases"] == ["FAILED"], "not ticked, left as it is"
    out = capsys.readouterr().out
    assert "Retrying 2 in creation order." in out
    assert "Done: 0 created, 2 recreated, 0 skipped." in out


def test_retrying_a_failed_tool_creates_what_uses_it_with_it(rtce, picker, capsys):
    # The first run, before lab 6.2's A2A endpoint answered: the tool FAILED and the run stopped,
    # so the security agent and its INSERT were never sent.
    existing = existing_all(ALL[: ALL.index(TOOL)], done_phase)
    existing[TOOL.name] = (SQLS[TOOL.path], "FAILED")
    fake = FakeFlink(existing=existing)
    rtce["exists"] = True
    assert retry(fake, rtce) == 0
    assert picker["shown"] == [TOOL]
    assert fake.ops("delete") == [TOOL.name]
    assert fake.drops() == ["DROP AGENT IF EXISTS `security_agent`;", "DROP TOOL IF EXISTS `patch_agent_tool`;"]
    assert fake.ops("create") == [TOOL.name, SECURITY_AGENT.name, SECURITY_INSERT.name]
    out = capsys.readouterr().out
    assert f"With them, since a rebuilt object takes what uses it along: {SECURITY_AGENT.name}, " in out
    assert "never created" not in out


def test_a_retry_after_a_stopped_run_says_the_rest_was_never_created(rtce, picker, capsys):
    existing = existing_all(ALL[: ALL.index(INSERT_02)], done_phase)
    existing[INSERT_02.name] = (SQLS[INSERT_02.path], "FAILED")
    fake = FakeFlink(existing=existing)
    rtce["exists"] = True
    assert retry(fake, rtce) == 0
    assert fake.ops("create") == [INSERT_02.name]
    never = len(ALL) - ALL.index(INSERT_02) - 1
    out = capsys.readouterr().out
    assert f"{never} statements were never created: run the same command without --retry to create them." in out


def test_a_retry_that_fails_again_stops_and_says_why(rtce, picker, capsys):
    existing = existing_all(ALL, done_phase)
    existing[SECURITY_INSERT.name] = (SQLS[SECURITY_INSERT.path], "FAILED")
    fake = FakeFlink(existing=existing, outcomes={SECURITY_INSERT.name: ["FAILED"]})
    rtce["exists"] = True
    assert retry(fake, rtce) == 1
    out = capsys.readouterr().out
    assert f"FAILED  {SECURITY_INSERT.name}" in out
    assert "Stopped: 0 of 1 done" in out


def test_a_retry_with_nothing_failed_asks_nothing(rtce, picker, capsys):
    fake = FakeFlink(existing=existing_all(ALL, done_phase))
    assert retry(fake, rtce) == 0
    assert picker["shown"] is None
    assert fake.ops("create") == [] and fake.ops("delete") == []
    assert "No FAILED statements: nothing to retry." in capsys.readouterr().out


@pytest.mark.parametrize("answer", [[], None])
def test_a_retry_with_nothing_ticked_or_the_menu_cancelled_sends_nothing(rtce, picker, capsys, answer):
    existing = existing_all(ALL, done_phase)
    existing[SECURITY_INSERT.name] = (SQLS[SECURITY_INSERT.path], "FAILED")
    fake = FakeFlink(existing=existing)
    picker["answer"] = lambda failed: answer
    assert retry(fake, rtce) == 0
    assert fake.ops("create") == [] and fake.ops("delete") == [] and fake.probes() == []
    assert "Nothing ticked: nothing retried." in capsys.readouterr().out


def test_a_retry_without_the_solution_names_its_failed_statements(rtce, picker, capsys):
    existing = existing_all(ALL, done_phase)
    existing[SECURITY_INSERT.name] = (SQLS[SECURITY_INSERT.path], "FAILED")
    fake = FakeFlink(existing=existing)
    assert retry(fake, rtce, with_solution=False) == 0
    assert picker["shown"] is None
    out = capsys.readouterr().out
    assert f"FAILED in the solution, which this run leaves out: {SECURITY_INSERT.name}." in out
    assert "Add --with-solution to retry them." in out
    assert "No FAILED statements: nothing to retry." in out


def test_the_menu_needs_a_terminal(monkeypatch):
    monkeypatch.setattr(cs.sys, "stdin", io.StringIO())
    with pytest.raises(SystemExit, match="run it in a terminal"):
        cs.pick([SECURITY_INSERT], {})


def test_retry_and_dry_run_dont_go_together():
    with pytest.raises(SystemExit) as e:
        cs._parse(["--retry", "--dry-run"])
    assert e.value.code == 2


def test_main_with_retry_retries_the_ticked_statements(monkeypatch, rtce, picker, capsys):
    monkeypatch.setenv(cs.KEY_VAR, "key")
    monkeypatch.setenv(cs.SECRET_VAR, "secret")
    monkeypatch.setattr(lookup, "visible_environments", lambda key, secret: [lookup.Environment("env-1", "ws")])
    monkeypatch.setattr(lookup, "find_resources", lambda key, secret, env: RESOURCES)
    existing = existing_all(PLATFORM, done_phase)
    progress_insert = BY_PATH["insert_progress.sql"]
    existing[progress_insert.name] = (SQLS[progress_insert.path], "FAILED")
    fake = FakeFlink(existing=existing)
    rtce["fake"] = fake
    monkeypatch.setattr(FlinkSession, "for_environment", staticmethod(lambda **kwargs: fake))
    with pytest.raises(SystemExit) as e:
        cs.main(["--environment", "ws", "--retry"])
    assert e.value.code == 0
    assert picker["shown"] == [progress_insert]
    assert fake.ops("create") == [progress_insert.name]


# --- HTTP -----------------------------------------------------------------------------------


class Resp:
    def __init__(self, status, body=None, text=""):
        self.status_code, self._body, self.text = status, body or {}, text

    def json(self):
        return self._body


def fake_requests(monkeypatch, answers):
    """`requests.request` answering from `answers` in turn (an exception is raised); the calls
    are recorded."""
    calls = []

    def request(method, url, **kwargs):
        calls.append((method, url, kwargs))
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(flink.requests, "request", request)
    return calls


def session():
    return FlinkSession.for_environment(
        rest="https://flink.example/",
        org="org-1",
        env="env-1",
        pool="lfcp-1",
        catalog="workshop_env",
        database="R-TACO-DEMO-CLUSTER",
        key="k",
        secret="s",
    )


def test_connection_errors_5xx_and_429_are_retried(monkeypatch):
    calls = fake_requests(
        monkeypatch, [requests.ConnectionError(), Resp(503), Resp(429), Resp(200, {"status": {"phase": "RUNNING"}})]
    )
    assert session().get("platform-x") == {"status": {"phase": "RUNNING"}}
    assert len(calls) == 4


def test_a_5xx_that_outlasts_the_retries_is_an_error(monkeypatch):
    fake_requests(monkeypatch, [Resp(500, text="down")] * 4)
    with pytest.raises(FlinkAPIError, match="HTTP 500 on GET"):
        session().get("platform-x")


def test_create_posts_the_name_pool_and_properties_and_a_409_is_false(monkeypatch):
    calls = fake_requests(monkeypatch, [Resp(200), Resp(409)])
    s = session()
    assert s.create("platform-a", "SELECT 1;") is True
    assert s.create("platform-a", "SELECT 1;") is False
    method, url, kwargs = calls[0]
    assert method == "POST"
    assert url == "https://flink.example/sql/v1/organizations/org-1/environments/env-1/statements"
    assert kwargs["json"] == {
        "name": "platform-a",
        "spec": {
            "statement": "SELECT 1;",
            "compute_pool_id": "lfcp-1",
            "properties": {"sql.current-catalog": "workshop_env", "sql.current-database": "R-TACO-DEMO-CLUSTER"},
        },
    }
    assert "principal" not in kwargs["json"]["spec"]


def test_get_404_is_absent_delete_404_is_fine_and_other_4xx_raise(monkeypatch):
    fake_requests(monkeypatch, [Resp(404), Resp(404), Resp(403, text="no")])
    s = session()
    assert s.get("platform-a") is None
    s.delete("platform-a")
    with pytest.raises(FlinkAPIError, match="HTTP 403"):
        s.get("platform-a")


def test_exceptions_are_read_and_a_failed_read_is_empty(monkeypatch):
    fake_requests(monkeypatch, [Resp(200, {"data": [{"message": "boom"}]}), Resp(500)] + [Resp(500)] * 3)
    s = session()
    assert s.exceptions("platform-a") == [{"message": "boom"}]
    assert s.exceptions("platform-a") == []


def test_the_rtce_topic_is_looked_up_by_name_and_created_with_terraforms_description(monkeypatch):
    calls = fake_requests(monkeypatch, [Resp(404), Resp(202)])
    assert cs.rtce_topic_exists(("k", "s"), "env-1", "lkc-1") is False
    cs.create_rtce_topic(("k", "s"), "env-1", RESOURCES)
    (m1, u1, k1), (m2, u2, k2) = calls
    assert (m1, u1) == ("GET", "https://api.confluent.cloud/rtce/v1/rtce-topics/code_security_decisions")
    assert k1["params"] == {"environment": "env-1", "spec.kafka_cluster": "lkc-1"}
    assert (m2, u2) == ("POST", "https://api.confluent.cloud/rtce/v1/rtce-topics")
    assert k2["json"] == {
        "spec": {
            "cloud": "AWS",
            "region": "us-east-1",
            "topic_name": "code_security_decisions",
            "description": "The security agent decisions on critical CVE scan findings in R-Taco repositories.",
            "environment": {"id": "env-1"},
            "kafka_cluster": {"id": "lkc-1"},
        }
    }


# --- the tfvars file: the key, the environment, lab 6.2's endpoint --------------------------

TFVARS = """# Keep the key out of this file and export TF_VAR_confluent_cloud_api_key instead.
# confluent_cloud_api_key = "commented-out"
confluent_cloud_api_key    = "TFKEY"
confluent_cloud_api_secret = "TFSECRET"

environment_name = "R-TACO-DEMO-env"
presenter_email  = "presenter@example.com"
patch_agent_url  = "https://tunnel.trycloudflare.com"
flink_max_cfu    = 10
participant_emails = [
  "a@example.com",
]
"""


DECLARED = 'variable "patch_agent_url" {\n  type = string\n}\n'


@pytest.fixture
def tfvars(tmp_path):
    """A root with a tfvars file, and a variables.tf that declares patch_agent_url unless told not to."""

    def write(text=TFVARS, variables=DECLARED):
        (tmp_path / "variables.tf").write_text(variables)
        path = tmp_path / "terraform.tfvars"
        path.write_text(text)
        return path

    return write


def given(*argv, environ=None):
    return cs.settings(cs._parse(list(argv)), environ or {})


def test_the_tfvars_file_gives_its_one_line_strings_only(tfvars):
    assert cs.read_tfvars(tfvars()) == {
        "confluent_cloud_api_key": "TFKEY",
        "confluent_cloud_api_secret": "TFSECRET",
        "environment_name": "R-TACO-DEMO-env",
        "presenter_email": "presenter@example.com",
        "patch_agent_url": "https://tunnel.trycloudflare.com",
    }


def test_a_missing_tfvars_file_is_named(tmp_path):
    with pytest.raises(SystemExit, match="Can't read"):
        cs.read_tfvars(tmp_path / "nope.tfvars")


def test_the_demo_tfvars_gives_the_key_the_environment_and_the_endpoint(tfvars):
    s = given("--tfvars", str(tfvars()), "--with-solution")
    assert (s.key, s.secret, s.environment, s.patch_agent_url) == (
        "TFKEY",
        "TFSECRET",
        "R-TACO-DEMO-env",
        "https://tunnel.trycloudflare.com",
    )
    assert s.from_tfvars == ("the key", "environment_name", "patch_agent_url")


def test_a_given_environment_wins_over_the_tfvars_file(tfvars):
    s = given("--tfvars", str(tfvars()), "--with-solution", "--environment", "env-9")
    assert (s.environment, s.patch_agent_url) == ("env-9", "https://tunnel.trycloudflare.com")
    assert s.from_tfvars == ("the key", "patch_agent_url")


def test_without_the_solution_the_tfvars_endpoint_is_not_used(tfvars):
    s = given("--tfvars", str(tfvars()))
    assert s.patch_agent_url is None
    assert "patch_agent_url" not in s.from_tfvars


def test_tfvars_wins_over_the_environment_variables(tfvars):
    s = given("--tfvars", str(tfvars()), environ={cs.KEY_VAR: "ENVKEY", cs.SECRET_VAR: "ENVSECRET"})
    assert (s.key, s.secret) == ("TFKEY", "TFSECRET")


def test_the_environment_variables_give_the_key_without_tfvars():
    s = given("--environment", "env-1", environ={cs.KEY_VAR: "ENVKEY", cs.SECRET_VAR: "ENVSECRET"})
    assert (s.key, s.secret, s.environment, s.from_tfvars) == ("ENVKEY", "ENVSECRET", "env-1", ())


def test_a_tfvars_file_without_the_secret_says_which_line_is_missing(tfvars):
    path = tfvars('confluent_cloud_api_key = "TFKEY"\n# confluent_cloud_api_secret = "x"\nenvironment_name = "e"\n')
    with pytest.raises(SystemExit, match=re.escape('has no confluent_cloud_api_secret = "..." line')):
        given("--tfvars", str(path))


def test_without_tfvars_or_the_variables_it_says_both_ways():
    with pytest.raises(SystemExit) as e:
        given("--environment", "env-1")
    assert "--tfvars" in str(e.value) and cs.KEY_VAR in str(e.value)


def test_without_an_environment_anywhere_it_says_so(tfvars):
    path = tfvars('confluent_cloud_api_key = "K"\nconfluent_cloud_api_secret = "S"\n')
    with pytest.raises(SystemExit, match="Pass --environment, or --tfvars with an environment_name line"):
        given("--tfvars", str(path))


def test_with_solution_wont_run_when_the_tfvars_file_sets_no_patch_agent_url(tfvars):
    path = tfvars('confluent_cloud_api_key = "K"\nconfluent_cloud_api_secret = "S"\nenvironment_name = "e"\n')
    message = 'has no patch_agent_url = "..." line, so --with-solution won\'t run'
    with pytest.raises(SystemExit, match=re.escape(message)):
        given("--tfvars", str(path), "--with-solution")


def test_with_solution_wont_run_when_the_root_no_longer_declares_patch_agent_url(tfvars):
    """The URL has left Terraform: the variable is gone, even if the tfvars line stayed behind."""
    path = tfvars(variables='variable "environment_name" {\n  type = string\n}\n')
    with pytest.raises(SystemExit, match=re.escape('declares no variable "patch_agent_url"')) as e:
        given("--tfvars", str(path), "--with-solution")
    assert "has left Terraform, so --with-solution won't run" in str(e.value)


def test_with_solution_wont_run_without_a_tfvars_file():
    with pytest.raises(SystemExit, match=re.escape("--with-solution takes lab 6.2's endpoint from Terraform")):
        given("--environment", "env-1", "--with-solution", environ={cs.KEY_VAR: "K", cs.SECRET_VAR: "S"})


def test_the_variable_may_be_declared_in_any_tf_file_of_the_root(tfvars, tmp_path):
    path = tfvars(variables="")
    (tmp_path / "main.tf").write_text('locals {}\n\nvariable "patch_agent_url" {\n  type = string\n}\n')
    assert given("--tfvars", str(path), "--with-solution").patch_agent_url == "https://tunnel.trycloudflare.com"


def test_a_commented_out_declaration_does_not_count(tfvars):
    path = tfvars(variables='# variable "patch_agent_url" {\n#   type = string\n# }\n')
    with pytest.raises(SystemExit, match="has left Terraform"):
        given("--tfvars", str(path), "--with-solution")


def test_main_takes_everything_from_the_tfvars_file_and_says_so(monkeypatch, rtce, tfvars, capsys):
    monkeypatch.delenv(cs.KEY_VAR, raising=False)
    path = tfvars()
    seen = {}
    envs = [lookup.Environment("env-1", "R-TACO-DEMO-env")]
    monkeypatch.setattr(lookup, "visible_environments", lambda key, secret: seen.update(key=key) or envs)
    monkeypatch.setattr(lookup, "find_resources", lambda key, secret, env: RESOURCES)
    connection = BY_PATH[cs.CONNECTION_FILE]
    with_tunnel = cs.prepare(SQL, connection.path, MODEL, "https://tunnel.trycloudflare.com")
    fake = FakeFlink(existing={connection.name: (with_tunnel, "COMPLETED")})
    monkeypatch.setattr(FlinkSession, "for_environment", staticmethod(lambda **kw: fake))
    cs.main(["--tfvars", str(path), "--with-solution", "--dry-run"])
    assert seen == {"key": "TFKEY"}
    out = capsys.readouterr().out
    assert re.search(rf"{connection.name}\s+skip \(COMPLETED\)", out), "the tfvars endpoint is in the SQL"
    assert f"From {path}: the key, environment_name, patch_agent_url." in out
    assert "R-TACO-DEMO-env (env-1): 44 statements" in out
