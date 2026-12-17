"""`uv run langfuse` — send every agent's log to the presenter's Langfuse (D-132).

`--url <tunnel URL>` points it at the tunnel in front of the local Langfuse (`cloudflared tunnel
--url http://localhost:3000`), and `--env-file <path>` at a dotenv file holding LANGFUSE_PUBLIC_KEY
and LANGFUSE_SECRET_KEY (a key pair from the Langfuse project's settings; the README keeps it in
the gitignored `langfuse/keys.env`).
It reads the credential card, checks that Langfuse takes the keys through the tunnel, then:

1. creates `agent_logs_otlp` and the INSERT that writes each agent_logs row into it as one
   OTLP/JSON request body (sql/langfuse/), as create-statements does: a statement whose SQL
   changed, or that FAILED or STOPPED, is deleted and created again. The INSERT reads agent_logs
   from the earliest offset, so the agents' earlier calls go to Langfuse too;
2. creates the langfuse-sink connector (HTTP Sink V2), or sends its config again: a new tunnel URL
   needs only the same command. It reads agent_logs_otlp with the card's Kafka key and POSTs each
   record to Langfuse's OTLP endpoint with Basic auth, then this waits until it runs.

In Langfuse, each agent's call for one request id is a trace, named after the agent, in a session
named after the request id. Its root `agent` span is sent once, from the first row, and each row
is one observation under it.

`--off` deletes the connector and the INSERT. The table stays, and `reset --all` empties it.
Langfuse keeps what it got. `reset --all` deletes the INSERT too, so run `--url` again after it.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import requests
from dotenv import dotenv_values

from scripts.common.credentials import load_card
from scripts.common.flink import FlinkAPIError, FlinkSession, send
from scripts.common.paths import get_project_root
from scripts.common.topics import AGENT_LOGS_OTLP_TOPIC
from scripts.create_statements import Entry, Stop, apply_one, strip_comments

LANGFUSE = "langfuse"
# In the order they are sent. Only this command sends them; create-statements never does.
STATEMENTS: tuple[Entry, ...] = (
    Entry("langfuse/01_create_table_agent_logs_otlp.sql", LANGFUSE),
    Entry("langfuse/02_insert_agent_logs_otlp.sql", LANGFUSE),
)
INSERT = STATEMENTS[-1]

PUBLIC_KEY_VAR, SECRET_KEY_VAR = "LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY"
CONNECTOR = "langfuse-sink"
CONNECT_API = "https://api.confluent.cloud/connect/v1/environments/{env}/clusters/{cluster}/connectors"
OTLP_BASE, OTLP_PATH = "/api/public/otel", "/v1/traces"
# Without the version header, Langfuse can take up to 10 minutes to show what it got.
OTLP_HEADERS = "Content-Type:application/json|x-langfuse-ingestion-version:4"

# How long the connector gets to leave PROVISIONING, and how often its status is read.
CONNECTOR_WAIT_SECONDS = 300
CONNECTOR_POLL_SECONDS = 10


def connector_config(url: str, kafka_key: tuple[str, str], langfuse_keys: tuple[str, str]) -> dict[str, str]:
    """The langfuse-sink config: every agent_logs_otlp record, as it is, one POST each."""
    return {
        "name": CONNECTOR,
        "connector.class": "HttpSinkV2",
        "kafka.auth.mode": "KAFKA_API_KEY",
        "kafka.api.key": kafka_key[0],
        "kafka.api.secret": kafka_key[1],
        "topics": AGENT_LOGS_OTLP_TOPIC,
        "input.data.format": "STRING",
        "http.api.base.url": url + OTLP_BASE,
        "auth.type": "BASIC",
        "connection.user": langfuse_keys[0],
        "connection.password": langfuse_keys[1],
        "tasks.max": "1",
        "api1.topics": AGENT_LOGS_OTLP_TOPIC,
        "api1.http.api.path": OTLP_PATH,
        "api1.request.body.format": "STRING",
        "api1.http.request.headers": OTLP_HEADERS,
    }


def langfuse_keys(path: Path) -> tuple[str, str]:
    """The key pair from the dotenv file at `path`."""
    if not path.is_file():
        raise SystemExit(f"No file at {path}.")
    values = dotenv_values(path)
    public, secret = values.get(PUBLIC_KEY_VAR) or "", values.get(SECRET_KEY_VAR) or ""
    if not (public and secret):
        raise SystemExit(
            f"{path} needs {PUBLIC_KEY_VAR}=... and {SECRET_KEY_VAR}=... lines: "
            "a key pair from your Langfuse project's Settings → API Keys."
        )
    return public, secret


def check_langfuse(url: str, keys: tuple[str, str]) -> None:
    """Langfuse answers through the tunnel and takes the keys."""
    try:
        resp = requests.get(f"{url}/api/public/projects", auth=keys, timeout=30)
    except requests.RequestException as e:
        raise SystemExit(f"No answer from Langfuse at {url}: is the tunnel up? ({e})") from e
    if resp.status_code in (401, 403):
        raise SystemExit(f"Langfuse at {url} refused {PUBLIC_KEY_VAR} and {SECRET_KEY_VAR} (HTTP {resp.status_code}).")
    if resp.status_code >= 400:
        raise SystemExit(f"Langfuse at {url} answered HTTP {resp.status_code}: {resp.text[:300]}")
    print(f"langfuse  {url} takes the keys")


def apply_statements(session: FlinkSession, sqls: dict[str, str]) -> int:
    """Each statement in line with its SQL, in order: 0 when both are in place, 1 at a failure."""
    width = max(len(e.name) for e in STATEMENTS)
    for done, entry in enumerate(STATEMENTS):
        try:
            _, line = apply_one(session, entry, sqls[entry.path], width=width)
        except Stop as stop:
            print(f"\n{stop.headline}")
            for detail in stop.details:
                print(f"  {detail}")
            print(f"Stopped: {done} of {len(STATEMENTS)} done, and the connector was left as it was.")
            print(stop.next_step)
            return 1
        print(f"{entry.name:<{width}}  {line}")
    return 0


def _connect_error(method: str, url: str, resp: requests.Response) -> SystemExit:
    return SystemExit(f"HTTP {resp.status_code} on {method} {url}: {resp.text[:600]}")


def put_connector(auth: tuple[str, str], base: str, config: dict[str, str]) -> None:
    """Create the connector, or send its config again."""
    exists = send("GET", f"{base}/{CONNECTOR}", auth).status_code != 404
    url = f"{base}/{CONNECTOR}/config"
    resp = send("PUT", url, auth, json=config)
    if resp.status_code >= 400:
        raise _connect_error("PUT", url, resp)
    print(f"{CONNECTOR}  {'update (config sent again)' if exists else 'create'}")


def wait_for_connector(auth: tuple[str, str], base: str) -> int:
    """Until the connector runs: 0, or 1 if it FAILED. Still provisioning at the deadline is 0."""
    url = f"{base}/{CONNECTOR}/status"
    deadline = time.monotonic() + CONNECTOR_WAIT_SECONDS
    state = "PROVISIONING"
    while True:
        resp = send("GET", url, auth)
        if resp.status_code >= 400 and resp.status_code != 404:
            raise _connect_error("GET", url, resp)
        # A connector just created may have no status yet (404): it is still provisioning.
        connector = {} if resp.status_code == 404 else (resp.json() or {}).get("connector") or {}
        state = connector.get("state") or state
        if state == "RUNNING":
            print(f"{CONNECTOR}  RUNNING: the agents' traces show in Langfuse as they come")
            return 0
        if state == "FAILED":
            print(f"\n{CONNECTOR}  FAILED")
            print(f"  {(connector.get('trace') or '(no trace)')[:600]}")
            print("Fix it and run the same command again.")
            return 1
        if time.monotonic() >= deadline:
            print(f"{CONNECTOR}  still {state}: watch it under Connectors in the Console.")
            return 0
        time.sleep(CONNECTOR_POLL_SECONDS)


def turn_on(card: dict[str, str], url: str, keys: tuple[str, str]) -> int:
    check_langfuse(url, keys)
    sql_dir = get_project_root() / "sql"
    sqls = {e.path: strip_comments((sql_dir / e.path).read_text()) for e in STATEMENTS}
    if apply_statements(FlinkSession(card), sqls):
        return 1
    auth = (card["AIOPS_FLINK_API_KEY"], card["AIOPS_FLINK_API_SECRET"])
    base = CONNECT_API.format(env=card["AIOPS_ENVIRONMENT_ID"], cluster=card["AIOPS_CLUSTER_ID"])
    kafka_key = (card["AIOPS_KAFKA_API_KEY"], card["AIOPS_KAFKA_API_SECRET"])
    put_connector(auth, base, connector_config(url, kafka_key, keys))
    return wait_for_connector(auth, base)


def turn_off(card: dict[str, str]) -> int:
    auth = (card["AIOPS_FLINK_API_KEY"], card["AIOPS_FLINK_API_SECRET"])
    base = CONNECT_API.format(env=card["AIOPS_ENVIRONMENT_ID"], cluster=card["AIOPS_CLUSTER_ID"])
    url = f"{base}/{CONNECTOR}"
    resp = send("DELETE", url, auth)
    if resp.status_code >= 400 and resp.status_code != 404:
        raise _connect_error("DELETE", url, resp)
    print(f"{CONNECTOR}  {'gone already' if resp.status_code == 404 else 'deleted'}")
    FlinkSession(card).delete(INSERT.name)
    print(f"{INSERT.name}  deleted")
    print(f"{AGENT_LOGS_OTLP_TOPIC} stays; Langfuse keeps what it got.")
    return 0


def _parse(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Send every agent's log, agent_logs, to the presenter's Langfuse through a tunnel (D-132).",
    )
    parser.add_argument("--creds", help="Path to the credential card (default: resolved from credentials.env)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--url",
        help="The tunnel in front of Langfuse, e.g. from `cloudflared tunnel --url http://localhost:3000`.",
    )
    mode.add_argument("--off", action="store_true", help="Delete the connector and the INSERT; the table stays.")
    parser.add_argument(
        "--env-file",
        type=Path,
        metavar="PATH",
        help=f"With --url: a dotenv file holding {PUBLIC_KEY_VAR} and {SECRET_KEY_VAR}, e.g. langfuse/keys.env.",
    )
    args = parser.parse_args(argv)
    if args.url and args.env_file is None:
        parser.error("--url needs --env-file, the file holding the Langfuse key pair")
    return args


def main(argv: list[str] | None = None) -> None:
    args = _parse(argv)
    _, card = load_card(args.creds)
    try:
        if args.off:
            code = turn_off(card)
        else:
            code = turn_on(card, args.url.rstrip("/"), langfuse_keys(args.env_file))
    except (FlinkAPIError, requests.RequestException) as e:
        sys.exit(f"HTTP ERROR  {e}")
    sys.exit(code)
