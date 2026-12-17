"""`uv run langfuse` (D-132): agent_logs into the presenter's Langfuse, through a Flink INSERT that
writes one OTLP/JSON request body per row and the langfuse-sink HTTP Sink V2 connector. Everything
here is offline: a fake Flink session holds the statements by name, a fake `send` stands in for the
Connect API, and a fake `requests.get` for Langfuse behind the tunnel."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import requests

from scripts import create_statements as cs
from scripts import langfuse_export as lf
from scripts.common import flink
from scripts.create_statements import strip_comments

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"
TABLE, INSERT = lf.STATEMENTS
TUNNEL = "https://langfuse-tunnel.example"
KEYS = ("pk-lf-public", "sk-lf-secret")
CARD = {
    "AIOPS_FLINK_REST_ENDPOINT": "https://flink.example",
    "AIOPS_ORGANIZATION_ID": "org-1",
    "AIOPS_ENVIRONMENT_ID": "env-1",
    "AIOPS_COMPUTE_POOL_ID": "lfcp-1",
    "AIOPS_CATALOG": "R-TACO-DEMO",
    "AIOPS_DATABASE": "R-TACO-DEMO-CLUSTER",
    "AIOPS_CLUSTER_ID": "lkc-1",
    "AIOPS_FLINK_API_KEY": "GLOBALKEY",
    "AIOPS_FLINK_API_SECRET": "global-secret",
    "AIOPS_KAFKA_API_KEY": "KAFKAKEY",
    "AIOPS_KAFKA_API_SECRET": "kafka-secret",
}
CONNECTORS = "https://api.confluent.cloud/connect/v1/environments/env-1/clusters/lkc-1/connectors"


def read(entry) -> str:
    return strip_comments((SQL / entry.path).read_text())


# --- the SQL --------------------------------------------------------------------------------


def test_the_table_is_one_raw_val_column_and_nothing_else():
    assert read(TABLE) == (
        "CREATE TABLE IF NOT EXISTS `agent_logs_otlp` (\n  `val` STRING\n)\nWITH (\n  'value.format' = 'raw'\n);"
    )


def test_the_insert_reads_agent_logs_from_the_earliest_offset_into_agent_logs_otlp():
    sql = read(INSERT)
    assert sql.startswith("INSERT INTO `agent_logs_otlp`\n")
    reads = re.findall(r"FROM `(\w+)`( /\*\+ OPTIONS\('scan.startup.mode'='earliest-offset'\) \*/)?", sql)
    assert reads == [("agent_logs", " /*+ OPTIONS('scan.startup.mode'='earliest-offset') */")] * 2


def test_each_record_is_one_otlp_request_body_around_one_span():
    """The envelope is literal text around the JSON_OBJECT span, so it must parse as JSON with any
    span inside: one resource, one scope and the span."""
    prefix, suffix = re.search(r"SELECT CONCAT\(\n  '([^']*)',\n  `span`,\n  '([^']*)'\n\)", read(INSERT)).groups()
    body = json.loads(prefix + '{"spanId": "x"}' + suffix)
    (resource,) = body["resourceSpans"]
    (scope,) = resource["scopeSpans"]
    assert scope["spans"] == [{"spanId": "x"}]
    assert resource["resource"]["attributes"] == [{"key": "service.name", "value": {"stringValue": "streaming-agents"}}]


def test_the_root_span_is_sent_once_per_agent_and_request_id_from_the_first_row():
    """Langfuse 4 keeps a span sent twice as two observations, so the root comes from a keep-first
    dedup, and its id is the trace id's first half, which every row's span names as its parent."""
    sql = read(INSERT)
    assert "ROW_NUMBER() OVER (PARTITION BY `agent_name`, `request_id` ORDER BY `$rowtime` ASC) AS `rn`" in sql
    assert "WHERE `rn` = 1" in sql
    assert sql.count("MD5(CONCAT_WS('|', `agent_name`, `request_id`)) AS `trace_id`") == 2
    assert "KEY 'spanId' VALUE SUBSTRING(`trace_id`, 1, 16)," in sql
    assert "KEY 'parentSpanId' VALUE SUBSTRING(`trace_id`, 1, 16)," in sql


def test_every_documented_type_maps_to_an_observation_type():
    sql = read(INSERT)
    for log_type, observation in [
        ("CHAT_MESSAGES", "generation"),
        ("MODEL_RESPONSE", "generation"),
        ("TOOL_CALL_REQUEST", "tool"),
        ("TOOL_RESPONSE", "tool"),
        ("ERROR", "event"),
    ]:
        assert f"WHEN '{log_type}' THEN '{observation}'" in sql
    assert "CASE WHEN `type` = 'ERROR' THEN 'ERROR' ELSE 'DEFAULT' END" in sql
    assert "CASE WHEN `type` IN ('CHAT_MESSAGES', 'TOOL_CALL_REQUEST') THEN `data` END" in sql
    assert "CASE WHEN `type` NOT IN ('CHAT_MESSAGES', 'TOOL_CALL_REQUEST') THEN `data` END" in sql


def test_every_agent_logs_column_reaches_langfuse():
    sql = read(INSERT)
    for column in ("agent_name", "job_id", "request_id", "statement_name", "iteration", "type", "data", "metrics"):
        assert f"`{column}`" in sql, column
    for attribute in ("trace.name", "session.id", "observation.metadata.metrics", "observation.metadata.job_id"):
        assert f"'langfuse.{attribute}'" in sql


# --- the command ----------------------------------------------------------------------------


class FakeFlink:
    """Statements by name: a create reads PENDING once, then RUNNING for an INSERT, COMPLETED
    otherwise, unless `outcomes` says."""

    def __init__(self, existing=None, outcomes=None):
        self.statements = {name: {"sql": sql, "phases": [phase]} for name, (sql, phase) in (existing or {}).items()}
        self.outcomes = outcomes or {}
        self.calls: list[tuple[str, str]] = []

    def get(self, name):
        st = self.statements.get(name)
        if st is None:
            return None
        view = {"name": name, "spec": {"statement": st["sql"]}, "status": {"phase": st["phases"][0], "detail": ""}}
        if len(st["phases"]) > 1:
            st["phases"].pop(0)
        return view

    def create(self, name, sql):
        self.calls.append(("create", name))
        default = "RUNNING" if sql.startswith("INSERT") else "COMPLETED"
        self.statements[name] = {"sql": sql, "phases": ["PENDING", self.outcomes.get(name, default)]}
        return True

    def delete(self, name):
        self.calls.append(("delete", name))
        self.statements.pop(name, None)

    def exceptions(self, name):
        return [{"message": "boom"}]


class Response:
    def __init__(self, status: int, body: dict | None = None):
        self.status_code = status
        self._body = body or {}
        self.text = json.dumps(self._body)

    def json(self):
        return self._body


class FakeConnect:
    """The Connect API for one cluster: connectors by name, and the states a status read walks."""

    def __init__(self, exists=False, states=("PROVISIONING", "RUNNING"), trace=""):
        self.configs: dict[str, dict] = {lf.CONNECTOR: {}} if exists else {}
        self.states = list(states)
        self.trace = trace
        self.calls: list[tuple[str, str]] = []

    def send(self, method, url, auth, **kwargs):
        assert auth == ("GLOBALKEY", "global-secret") and url.startswith(CONNECTORS + "/")
        path = url.removeprefix(CONNECTORS + "/")
        self.calls.append((method, path))
        if method == "PUT" and path == f"{lf.CONNECTOR}/config":
            self.configs[lf.CONNECTOR] = kwargs["json"]
            return Response(200)
        if lf.CONNECTOR not in self.configs:
            return Response(404)
        if method == "DELETE":
            del self.configs[lf.CONNECTOR]
            return Response(200)
        if path.endswith("/status"):
            state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
            return Response(200, {"connector": {"state": state, "trace": self.trace}})
        return Response(200, {"name": lf.CONNECTOR})


@pytest.fixture
def fakes(monkeypatch):
    """Install a FakeFlink, a FakeConnect and a Langfuse that takes KEYS; return a function that
    swaps in others."""
    state = {}

    def install(flink_fake=None, connect=None, langfuse=lambda url, auth: Response(200 if auth == KEYS else 401)):
        state["flink"] = flink_fake or FakeFlink()
        state["connect"] = connect or FakeConnect()
        state["langfuse_calls"] = []

        def get(url, auth, timeout):
            state["langfuse_calls"].append(url)
            return langfuse(url, auth)

        monkeypatch.setattr(lf, "FlinkSession", lambda card: state["flink"])
        monkeypatch.setattr(lf, "send", state["connect"].send)
        monkeypatch.setattr(lf.requests, "get", get)
        return state

    monkeypatch.setattr(lf, "CONNECTOR_POLL_SECONDS", 0)
    monkeypatch.setattr(cs, "POLL_SECONDS", 0)
    monkeypatch.setattr(cs, "WAIT_SECONDS", 2)
    monkeypatch.setattr(flink, "RETRY_DELAYS", (0, 0, 0))
    return install


def test_a_first_run_creates_the_table_the_insert_and_the_connector_and_waits_until_it_runs(fakes, capsys):
    state = fakes()
    assert lf.turn_on(CARD, TUNNEL, KEYS) == 0
    assert state["langfuse_calls"] == [f"{TUNNEL}/api/public/projects"]
    assert state["flink"].calls == [("create", TABLE.name), ("create", INSERT.name)]
    assert state["flink"].statements[INSERT.name]["sql"] == read(INSERT)
    assert state["connect"].configs[lf.CONNECTOR] == {
        "name": "langfuse-sink",
        "connector.class": "HttpSinkV2",
        "kafka.auth.mode": "KAFKA_API_KEY",
        "kafka.api.key": "KAFKAKEY",
        "kafka.api.secret": "kafka-secret",
        "topics": "agent_logs_otlp",
        "input.data.format": "STRING",
        "http.api.base.url": f"{TUNNEL}/api/public/otel",
        "auth.type": "BASIC",
        "connection.user": "pk-lf-public",
        "connection.password": "sk-lf-secret",
        "tasks.max": "1",
        "api1.topics": "agent_logs_otlp",
        "api1.http.api.path": "/v1/traces",
        "api1.request.body.format": "STRING",
        "api1.http.request.headers": "Content-Type:application/json|x-langfuse-ingestion-version:4",
    }
    out = capsys.readouterr().out
    assert "langfuse-sink  create\n" in out
    assert "langfuse-sink  RUNNING" in out
    for secret in ("sk-lf-secret", "kafka-secret", "global-secret"):
        assert secret not in out


def test_a_new_tunnel_url_needs_only_the_same_command_again(fakes, capsys):
    """The statements are skipped, and the connector gets its config again with the new URL."""
    unchanged = {e.name: (read(e), "RUNNING" if e is INSERT else "COMPLETED") for e in lf.STATEMENTS}
    state = fakes(FakeFlink(existing=unchanged), FakeConnect(exists=True, states=("RUNNING",)))
    assert lf.turn_on(CARD, "https://new-tunnel.example", KEYS) == 0
    assert state["flink"].calls == []
    assert state["connect"].configs[lf.CONNECTOR]["http.api.base.url"] == "https://new-tunnel.example/api/public/otel"
    out = capsys.readouterr().out
    assert re.search(rf"^{INSERT.name} +skip", out, re.MULTILINE)
    assert "langfuse-sink  update (config sent again)" in out


def test_a_changed_insert_is_deleted_and_created_again(fakes):
    existing = {
        TABLE.name: (read(TABLE), "COMPLETED"),
        INSERT.name: ("INSERT INTO `agent_logs_otlp` SELECT 1", "RUNNING"),
    }
    state = fakes(FakeFlink(existing=existing))
    assert lf.turn_on(CARD, TUNNEL, KEYS) == 0
    assert state["flink"].calls == [("delete", INSERT.name), ("create", INSERT.name)]


def test_a_failed_statement_stops_before_the_connector(fakes, capsys):
    state = fakes(FakeFlink(outcomes={INSERT.name: "FAILED"}))
    assert lf.turn_on(CARD, TUNNEL, KEYS) == 1
    assert state["connect"].calls == []
    assert "Stopped: 1 of 2 done, and the connector was left as it was." in capsys.readouterr().out


def test_a_failed_connector_says_why(fakes, capsys):
    fakes(connect=FakeConnect(states=("PROVISIONING", "FAILED"), trace="Unable to connect to the HTTP endpoint"))
    assert lf.turn_on(CARD, TUNNEL, KEYS) == 1
    out = capsys.readouterr().out
    assert "langfuse-sink  FAILED\n  Unable to connect to the HTTP endpoint" in out


def test_a_connector_still_provisioning_at_the_deadline_is_left_to_the_console(fakes, monkeypatch, capsys):
    monkeypatch.setattr(lf, "CONNECTOR_WAIT_SECONDS", 0)
    fakes(connect=FakeConnect(states=("PROVISIONING",)))
    assert lf.turn_on(CARD, TUNNEL, KEYS) == 0
    assert "langfuse-sink  still PROVISIONING: watch it under Connectors in the Console." in capsys.readouterr().out


@pytest.mark.parametrize(
    ("langfuse", "says"),
    [
        (lambda url, auth: Response(401), "refused LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY (HTTP 401)"),
        (lambda url, auth: (_ for _ in ()).throw(requests.ConnectionError("refused")), "is the tunnel up?"),
        (lambda url, auth: Response(502), "answered HTTP 502"),
    ],
)
def test_langfuse_is_checked_through_the_tunnel_before_anything_is_sent(fakes, langfuse, says):
    state = fakes(langfuse=langfuse)
    with pytest.raises(SystemExit) as exit_:
        lf.turn_on(CARD, TUNNEL, KEYS)
    assert says in str(exit_.value.code)
    assert state["flink"].calls == [] and state["connect"].calls == []


def test_the_keys_come_from_the_env_file(tmp_path):
    keys = tmp_path / "langfuse.env"
    keys.write_text(
        '# from Settings → API Keys\nLANGFUSE_PUBLIC_KEY=pk-lf-public\nLANGFUSE_SECRET_KEY="sk-lf-secret"\n'
    )
    assert lf.langfuse_keys(keys) == KEYS


@pytest.mark.parametrize("text", ["", "LANGFUSE_PUBLIC_KEY=pk\n", "LANGFUSE_SECRET_KEY=sk\n", "LANGFUSE_PUBLIC_KEY=\n"])
def test_both_keys_are_needed(tmp_path, text):
    keys = tmp_path / "langfuse.env"
    keys.write_text(text)
    with pytest.raises(SystemExit) as exit_:
        lf.langfuse_keys(keys)
    assert f"{keys} needs LANGFUSE_PUBLIC_KEY=... and LANGFUSE_SECRET_KEY=... lines" in str(exit_.value.code)


def test_a_missing_env_file_is_named(tmp_path):
    with pytest.raises(SystemExit) as exit_:
        lf.langfuse_keys(tmp_path / "nope.env")
    assert str(exit_.value.code) == f"No file at {tmp_path / 'nope.env'}."


def test_off_deletes_the_connector_then_the_insert_and_keeps_the_table(fakes, capsys):
    existing = {e.name: (read(e), "RUNNING" if e is INSERT else "COMPLETED") for e in lf.STATEMENTS}
    state = fakes(FakeFlink(existing=existing), FakeConnect(exists=True))
    assert lf.turn_off(CARD) == 0
    assert state["connect"].calls == [("DELETE", lf.CONNECTOR)]
    assert state["flink"].calls == [("delete", INSERT.name)]
    assert TABLE.name in state["flink"].statements
    assert "langfuse-sink  deleted" in capsys.readouterr().out


def test_off_twice_is_fine(fakes, capsys):
    fakes()
    assert lf.turn_off(CARD) == 0
    assert "langfuse-sink  gone already" in capsys.readouterr().out


@pytest.mark.parametrize("argv", [[], ["--url", TUNNEL, "--off"], ["--url", TUNNEL]])
def test_url_or_off_one_of_them_and_url_needs_the_env_file(argv):
    with pytest.raises(SystemExit) as exit_:
        lf.main(argv)
    assert exit_.value.code == 2


def test_main_reads_the_card_and_the_env_file_and_trims_the_url(fakes, monkeypatch, tmp_path):
    card = tmp_path / "DEMO.env"
    card.write_text("".join(f"{k}={v}\n" for k, v in CARD.items()))
    keys = tmp_path / "langfuse.env"
    keys.write_text(f"LANGFUSE_PUBLIC_KEY={KEYS[0]}\nLANGFUSE_SECRET_KEY={KEYS[1]}\n")
    monkeypatch.delenv("LANGFUSE_PUBLIC_KEY", raising=False)
    monkeypatch.delenv("LANGFUSE_SECRET_KEY", raising=False)
    state = fakes()
    with pytest.raises(SystemExit) as exit_:
        lf.main(["--creds", str(card), "--url", TUNNEL + "/", "--env-file", str(keys)])
    assert exit_.value.code == 0
    config = state["connect"].configs[lf.CONNECTOR]
    assert config["http.api.base.url"] == f"{TUNNEL}/api/public/otel"
    assert (config["connection.user"], config["connection.password"]) == KEYS
