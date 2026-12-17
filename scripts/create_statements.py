"""`uv run create-statements` — create the platform's Flink statements over the REST API (D-121).

It sends the workshop's statements, read straight from sql/, to one environment the platform team
built: by default the 16 every environment gets (the six source tables, the four decision tables,
agent_logs, progress, the model, the progress INSERT and the setup check's two), and with
`--with-solution` the demo stack's 44: also the solution, the eight intermediate tables and the
labs' twenty statements, lab 6.2's connection pointed at the demo root's patch_agent_url (D-129). It also turns the
Real-Time Context Engine on for code_security_decisions, right after that table. The environment,
the cluster, the pools and the role bindings are Terraform's.

- The key is the platform team's Global key: confluent_cloud_api_key and _secret in the
  Terraform root's tfvars file (`--tfvars`), else CONFLUENT_CLOUD_API_KEY and
  CONFLUENT_CLOUD_API_SECRET. The same file's environment_name stands in for `--environment`
  when it isn't given, so the demo is `--tfvars terraform/demo/terraform.tfvars --with-solution`. The
  statements run as the key's owner, on the platform pool, in the environment's catalog and the
  cluster's database.
- Lab 6.2's endpoint comes from Terraform only: with `--with-solution`, the root `--tfvars` belongs to must
  declare `variable "patch_agent_url"` and the file must set it. If the URL has left Terraform,
  `--with-solution` doesn't run; there is no flag to pass it another way.
- Each statement has a fixed name, `platform-` and its path under sql/ (sql/source_answer_key.sql
  is platform-source-answer-key), and every run finds it by that name: the live statements are the
  only state. One already RUNNING or COMPLETED with the same SQL is skipped; a FAILED or STOPPED
  one, or one whose SQL changed, is deleted and created again. An INSERT created again replays from
  the earliest offset (D-071).
- A lab CREATE AGENT, TOOL or CONNECTION is rebuilt instead (D-126): it has no IF NOT EXISTS, and
  what uses its object was built on the old one. First the later statements that use the object go,
  directly or through another lab object (lab 6.2's connection takes the tool, security_agent and
  the code-security INSERT with it); then the objects are dropped, the users' first; then it is
  created again, and the run creates the users again when it reaches them. Nothing else is touched,
  so a wrong patch_agent_url needs no `uv run reset`: fix the tfvars file and run again.
- Comments are removed before sending; `/*+ ... */` hints and everything quoted stay.
- First a `SHOW TABLES` must complete (the cluster is ready for Flink). Then one statement at a
  time, in order, each waited on until it is RUNNING or COMPLETED: the order is what keeps every
  CREATE before the statements that use its object. The first failure stops the run with Flink's
  reason; run the same command again once it is fixed.
- `--dry-run` prints what each statement would get and changes nothing.
- `--retry` lists the run's FAILED statements, in creation order, and asks which to retry: arrows
  move, space ticks, enter retries the ticked ones, still in creation order. Each is deleted and
  created again as above; a ticked agent, tool or connection is rebuilt, so the statements that
  use it are created again with it. It is for the first run that fails while lab 6.2's A2A
  endpoint isn't reachable yet. It needs a terminal, and `--with-solution` for the solution's
  statements.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import requests

from scripts.common.flink import RUNNING, FlinkAPIError, FlinkSession, send
from scripts.common.paths import get_project_root
from scripts.preprovisioned import lookup
from scripts.reset import uses_lab_object

KEY_VAR, SECRET_VAR = "CONFLUENT_CLOUD_API_KEY", "CONFLUENT_CLOUD_API_SECRET"
TFVARS_KEY, TFVARS_SECRET = "confluent_cloud_api_key", "confluent_cloud_api_secret"
TFVARS_ENVIRONMENT, TFVARS_PATCH_AGENT_URL = "environment_name", "patch_agent_url"
_DECLARES_PATCH_AGENT_URL = re.compile(r'^variable\s+"patch_agent_url"\s*\{', re.MULTILINE)
_TFVARS_STRING = re.compile(r'^\s*([A-Za-z_]\w*)\s*=\s*"([^"]*)"', re.MULTILINE)
DEFAULT_MODEL = "anthropic.claude-haiku-4-5"

PLATFORM, INTERMEDIATE, SOLUTION = "platform", "intermediate", "solution"

# Every statement, in the order they are sent. The source tables, the output tables in the order
# the labs fill them, agent_logs (every AI_RUN_AGENT call logs into it, D-130), progress, the model,
# the progress INSERT, the setup check's table and INSERT, then the labs' statements in lab order.
# "platform" is always sent; "intermediate" and "solution", the solution, only with --with-solution.
STATEMENTS: tuple[tuple[str, str], ...] = (
    ("source_service_metrics.sql", PLATFORM),
    ("source_service_deployments.sql", PLATFORM),
    ("source_answer_key.sql", PLATFORM),
    ("source_support_tickets.sql", PLATFORM),
    ("source_cve_scans.sql", PLATFORM),
    ("source_web_gateway_logs.sql", PLATFORM),
    ("web-gateway/01_create_table_service_error_rate.sql", INTERMEDIATE),
    ("web-gateway/03_create_table_web_gateway_log_windows.sql", INTERMEDIATE),
    ("payments/01_create_table_service_health.sql", INTERMEDIATE),
    ("web-gateway/06_create_table_web_gateway_decisions.sql", PLATFORM),
    ("payments/04_create_table_payments_decisions.sql", PLATFORM),
    ("checkout/01_create_table_ticket_verdicts.sql", INTERMEDIATE),
    ("checkout/06_create_table_ticket_triage.sql", INTERMEDIATE),
    ("checkout/07_create_table_ticket_backlog.sql", INTERMEDIATE),
    ("checkout/10_create_table_checkout_decisions.sql", PLATFORM),
    ("code-security/01_create_table_cve_findings.sql", INTERMEDIATE),
    ("code-security/03_create_table_critical_cves.sql", INTERMEDIATE),
    ("code-security/08_create_table_code_security_decisions.sql", PLATFORM),
    ("agent_logs.sql", PLATFORM),
    ("sink_progress.sql", PLATFORM),
    ("create_model_llm_textgen.sql", PLATFORM),
    ("insert_progress.sql", PLATFORM),
    ("hackathon_ready.sql", PLATFORM),
    ("insert_hackathon_ready.sql", PLATFORM),
    ("web-gateway/02_insert_service_error_rate.sql", SOLUTION),
    ("payments/02_insert_service_health.sql", SOLUTION),
    ("web-gateway/04_insert_web_gateway_log_windows.sql", SOLUTION),
    ("web-gateway/05_create_agent_release_agent.sql", SOLUTION),
    ("payments/03_create_agent_health_agent.sql", SOLUTION),
    ("web-gateway/07_insert_web_gateway_decisions.sql", SOLUTION),
    ("payments/05_insert_payments_decisions.sql", SOLUTION),
    ("checkout/02_create_agent_p1_ticket_classifier.sql", SOLUTION),
    ("checkout/03_create_agent_non_p1_ticket_classifier.sql", SOLUTION),
    ("checkout/04_insert_ticket_verdicts_p1.sql", SOLUTION),
    ("checkout/05_insert_ticket_verdicts_non_p1.sql", SOLUTION),
    ("checkout/08_insert_ticket_triage_and_backlog.sql", SOLUTION),
    ("checkout/09_create_agent_ticket_responder.sql", SOLUTION),
    ("checkout/11_insert_checkout_decisions.sql", SOLUTION),
    ("code-security/02_insert_cve_findings.sql", SOLUTION),
    ("code-security/04_insert_critical_cves.sql", SOLUTION),
    ("code-security/05_create_connection_patch_agent_connection.sql", SOLUTION),
    ("code-security/06_create_tool_patch_agent_tool.sql", SOLUTION),
    ("code-security/07_create_agent_security_agent.sql", SOLUTION),
    ("code-security/09_insert_code_security_decisions.sql", SOLUTION),
)

MODEL_FILE = "create_model_llm_textgen.sql"
MODEL_PLACEHOLDER = "<csp hosted model>"
CONNECTION_FILE = "code-security/05_create_connection_patch_agent_connection.sql"
_ENDPOINT = re.compile(r"('endpoint'\s*=\s*')[^']*(')")

RTCE_AFTER = "code-security/08_create_table_code_security_decisions.sql"
RTCE_TOPIC = "code_security_decisions"
RTCE_DESCRIPTION = "The security agent decisions on critical CVE scan findings in R-Taco repositories."
RTCE_API = "https://api.confluent.cloud/rtce/v1/rtce-topics"

# Each statement gets this long, from its first read to RUNNING or COMPLETED.
WAIT_SECONDS = 300
POLL_SECONDS = 2
# The readiness check: a SHOW TABLES every READY_POLL_SECONDS until one completes.
READY_SECONDS = 300
READY_POLL_SECONDS = 5

COMPLETED = "COMPLETED"
FAILED = "FAILED"
DONE_PHASES = {RUNNING, COMPLETED}
# Phases a statement leaves by itself: wait them out.
SETTLING_PHASES = {"PENDING", "FAILING", "DELETING"}
RECREATE_PHASES = {FAILED, "STOPPED"}

_LAB_OBJECT = re.compile(r"CREATE\s+(AGENT|TOOL|CONNECTION)\s+`?(\w+)`?", re.IGNORECASE)

FIX_STEP = "Fix it and run the same command again; the FAILED statement is deleted first."
DROP_STEP = "Fix it and run the same command again."
AGAIN_STEP = "Run the same command again."


@dataclass(frozen=True)
class Entry:
    path: str  # under sql/
    set: str

    @property
    def name(self) -> str:
        return statement_name(self.path)


class Stop(Exception):
    """Why the run stops: a headline, the lines under it and the next step."""

    def __init__(
        self, headline: str, details: list[str] | None = None, next_step: str = AGAIN_STEP, before_first: bool = False
    ):
        super().__init__(headline)
        self.headline = headline
        self.details = details or []
        self.next_step = next_step
        self.before_first = before_first  # raised before any statement was sent


def read_tfvars(path: Path) -> dict[str, str]:
    """The one-line string values of a Terraform root's tfvars file: every `name = "..."` line
    that isn't commented out and isn't empty, as in terraform.tfvars.example."""
    try:
        text = path.read_text()
    except OSError as e:
        raise SystemExit(f"Can't read {path}: {e.strerror}.") from e
    return {m.group(1): m.group(2) for m in _TFVARS_STRING.finditer(text) if m.group(2)}


@dataclass(frozen=True)
class Settings:
    key: str
    secret: str
    environment: str
    patch_agent_url: str | None  # only with --with-solution, and only from Terraform
    from_tfvars: tuple[str, ...]  # what the tfvars file gave, for the first line printed


def settings(args: argparse.Namespace, environ: dict[str, str]) -> Settings:
    """The key, the environment and lab 6.2's endpoint. The key from the tfvars file, else the
    two environment variables; the environment from --environment, else the tfvars file; the
    endpoint, with --with-solution, from Terraform alone (`terraform_patch_agent_url`)."""
    tfvars = read_tfvars(args.tfvars) if args.tfvars is not None else {}
    used: list[str] = []
    if args.tfvars is not None:
        for name in (TFVARS_KEY, TFVARS_SECRET):
            if name not in tfvars:
                raise SystemExit(f'{args.tfvars} has no {name} = "..." line.')
        key, secret = tfvars[TFVARS_KEY], tfvars[TFVARS_SECRET]
        used.append("the key")
    else:
        key, secret = environ.get(KEY_VAR, ""), environ.get(SECRET_VAR, "")
        if not key or not secret:
            raise SystemExit(
                "Pass --tfvars <terraform root>/terraform.tfvars, or set "
                f"{KEY_VAR} and {SECRET_VAR} to the platform team's Global key and its secret."
            )
    environment = args.environment
    if not environment:
        environment = tfvars.get(TFVARS_ENVIRONMENT, "")
        if not environment:
            raise SystemExit(f"Pass --environment, or --tfvars with an {TFVARS_ENVIRONMENT} line.")
        used.append(TFVARS_ENVIRONMENT)
    url = None
    if args.with_solution:
        url = terraform_patch_agent_url(args.tfvars, tfvars)
        used.append(TFVARS_PATCH_AGENT_URL)
    return Settings(key, secret, environment, url, tuple(used))


def terraform_patch_agent_url(path: Path | None, tfvars: dict[str, str]) -> str:
    """Lab 6.2's endpoint as Terraform holds it: the tfvars file's patch_agent_url, in a root that
    declares the variable. Anything else stops the run: the URL has left Terraform (or was never
    given), and --with-solution doesn't run without it."""
    if path is None:
        raise SystemExit(
            "--with-solution takes lab 6.2's endpoint from Terraform: pass --tfvars terraform/demo/terraform.tfvars."
        )
    root = path.parent
    if not any(_DECLARES_PATCH_AGENT_URL.search(tf.read_text()) for tf in sorted(root.glob("*.tf"))):
        raise SystemExit(
            f'{root} declares no variable "patch_agent_url": lab 6.2\'s endpoint has left Terraform, '
            "so --with-solution won't run."
        )
    if TFVARS_PATCH_AGENT_URL not in tfvars:
        raise SystemExit(f'{path} has no {TFVARS_PATCH_AGENT_URL} = "..." line, so --with-solution won\'t run.')
    return tfvars[TFVARS_PATCH_AGENT_URL]


def statement_name(path: str) -> str:
    """`platform-` and the path under sql/ without .sql, `/` and `_` as `-`."""
    return "platform-" + re.sub(r"[/_]", "-", path.removesuffix(".sql"))


def selected(with_solution: bool) -> list[Entry]:
    """The statements a run sends, in order."""
    return [Entry(path, kind) for path, kind in STATEMENTS if with_solution or kind == PLATFORM]


def strip_comments(sql: str) -> str:
    """The SQL without its `--` and `/* */` comments, trimmed. Quoted strings, backticked names
    and `/*+ ... */` hints are kept as they are. A line that held only a comment goes, its newline
    too, and a comment after code takes the spaces before it."""
    out: list[str] = []
    i, n = 0, len(sql)

    def line_is_blank() -> bool:
        for chunk in reversed(out):
            j = chunk.rfind("\n")
            if (chunk if j == -1 else chunk[j + 1 :]).strip():
                return False
            if j != -1:
                return True
        return True

    def drop_trailing_spaces() -> None:
        while out:
            kept = out[-1].rstrip(" \t")
            if kept:
                out[-1] = kept
                return
            out.pop()

    while i < n:
        c = sql[i]
        if c in "'`":
            end = sql.find(c, i + 1)
            end = n if end == -1 else end + 1
            out.append(sql[i:end])
            i = end
        elif sql.startswith("/*+", i):
            end = sql.find("*/", i + 3)
            end = n if end == -1 else end + 2
            out.append(sql[i:end])
            i = end
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            end = n if end == -1 else end
            blank = line_is_blank()
            drop_trailing_spaces()
            i = end + 1 if blank else end
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            end = n if end == -1 else end + 2
            before, after = (out[-1][-1:] if out else ""), sql[end : end + 1]
            if before and not before.isspace() and after and not after.isspace():
                out.append(" ")
            i = end
        else:
            out.append(c)
            i += 1
    return "".join(out).strip()


def prepare(sql_dir: Path, path: str, model: str, patch_agent_url: str | None) -> str:
    """The SQL sent for the file at `path`: without comments, the model and lab 6.2's endpoint
    filled in."""
    sql = strip_comments((sql_dir / path).read_text())
    if path == MODEL_FILE:
        if MODEL_PLACEHOLDER not in sql:
            raise SystemExit(f"sql/{path} no longer holds the model placeholder {MODEL_PLACEHOLDER!r}.")
        sql = sql.replace(MODEL_PLACEHOLDER, model)
    if path == CONNECTION_FILE:
        if patch_agent_url is None or not _ENDPOINT.search(sql):
            raise SystemExit(f"sql/{path} needs the patch-agent URL and an 'endpoint' = '...' option.")
        sql = _ENDPOINT.sub(lambda m: m.group(1) + patch_agent_url + m.group(2), sql, count=1)
    return sql


def same_sql(a: str, b: str) -> bool:
    """Equal once runs of whitespace are one space and the ends trimmed."""
    return " ".join(a.split()) == " ".join(b.split())


def lab_object(sql: str) -> tuple[str, str] | None:
    """(kind, name) of what a CREATE AGENT, TOOL or CONNECTION makes; None for any other statement.
    They have no IF NOT EXISTS, so each fails while its object exists."""
    m = _LAB_OBJECT.match(sql)
    return (m.group(1).upper(), m.group(2)) if m else None


def users(entries: list[Entry], sqls: dict[str, str], index: int) -> list[Entry]:
    """The statements after entries[index] that use the lab object it creates, directly or through
    another lab object one of them creates; [] when it creates none. They go with it when it is
    rebuilt. Only later ones can: the order keeps every CREATE before what uses its object."""
    made = lab_object(sqls[entries[index].path])
    if made is None:
        return []
    objects, found = {made[1]}, []
    for later in entries[index + 1 :]:
        sql = sqls[later.path]
        if uses_lab_object(sql, objects):
            found.append(later)
            also = lab_object(sql)
            if also is not None:
                objects.add(also[1])
    return found


def _phase(live: dict | None) -> str:
    return str(((live or {}).get("status") or {}).get("phase") or "")


def _detail(live: dict | None) -> str:
    return str(((live or {}).get("status") or {}).get("detail") or "")


def decide(live: dict | None, sql: str) -> tuple[str, str]:
    """(action, reason) for a statement found as `live` (None: absent). The action is create,
    skip, recreate (FAILED, STOPPED or SQL changed), rebuild (the same, for a lab object), wait (a
    phase it leaves by itself) or stop (a phase this doesn't know)."""
    if live is None:
        return "create", ""
    phase = _phase(live)
    if phase in SETTLING_PHASES:
        return "wait", phase
    if phase in DONE_PHASES:
        if same_sql(str((live.get("spec") or {}).get("statement") or ""), sql):
            return "skip", phase
        reason = "SQL changed"
    elif phase in RECREATE_PHASES:
        reason = phase
    else:
        return "stop", phase or "no phase"
    return ("rebuild" if lab_object(sql) else "recreate"), reason


def _where(entry: Entry) -> str:
    return f"{entry.name}   (sql/{entry.path})"


def _failure(session: FlinkSession, name: str, where: str, live: dict | None, next_step: str) -> Stop:
    phase = _phase(live) or "gone"
    details = [f"phase: {phase}", f"detail: {_detail(live) or '(none given)'}"]
    found = session.exceptions(name)[:5]
    if found:
        details.append("exceptions:")
        for item in found:
            when = item.get("timestamp") or item.get("created_at") or ""
            message = str(item.get("message") or item.get("name") or item)[:400]
            details.append(f"  {when}  {message}".rstrip() if when else f"  {message}")
    return Stop(f"FAILED  {where}", details, next_step)


def _timed_out(where: str, live: dict | None, what: str) -> Stop:
    return Stop(
        f"TIMED OUT  {where}",
        [f"{what} after {WAIT_SECONDS} s (phase {_phase(live) or 'gone'}); the statement is left as it is."],
    )


def _settle(session: FlinkSession, entry: Entry, deadline: float) -> dict | None:
    """The statement once it is in no phase it leaves by itself (None: absent)."""
    live = session.get(entry.name)
    while _phase(live) in SETTLING_PHASES:
        if time.monotonic() >= deadline:
            raise _timed_out(_where(entry), live, "Still settling")
        time.sleep(POLL_SECONDS)
        live = session.get(entry.name)
    return live


def _wait_gone(session: FlinkSession, entry: Entry, deadline: float) -> None:
    live = session.get(entry.name)
    while live is not None:
        if time.monotonic() >= deadline:
            raise _timed_out(_where(entry), live, "Still not deleted")
        time.sleep(POLL_SECONDS)
        live = session.get(entry.name)


def _await_result(session: FlinkSession, name: str, where: str, next_step: str, deadline: float) -> str:
    """Wait for a statement just created to be RUNNING or COMPLETED, and return that phase."""
    while True:
        live = session.get(name)
        phase = _phase(live)
        if phase in DONE_PHASES:
            return phase
        if live is not None and phase not in {"PENDING", "FAILING"}:
            raise _failure(session, name, where, live, next_step)
        if time.monotonic() >= deadline:
            raise _timed_out(where, live, "Not RUNNING or COMPLETED")
        time.sleep(POLL_SECONDS)


def _drop(session: FlinkSession, kind: str, obj: str) -> None:
    """`DROP <kind> IF EXISTS` the object, as a statement deleted once it completes; a failed one
    stays for the Console and stops the run."""
    name = f"platform-drop-{obj.replace('_', '-')}-{int(time.time() * 1000) % 10**9}"
    sql = f"DROP {kind} IF EXISTS `{obj}`;"
    session.create(name, sql)
    _await_result(session, name, f"{sql}   (statement {name})", DROP_STEP, time.monotonic() + WAIT_SECONDS)
    session.delete(name)


def _clear_for_rebuild(session: FlinkSession, sql: str, using_it: Sequence[tuple[Entry, str]]) -> None:
    """Make way for a lab object created again: delete the statements that use it, the last
    first, then drop its object and theirs, the last first, since each uses the ones before it.
    Its own statement is deleted after, as for any recreate."""
    deadline = time.monotonic() + WAIT_SECONDS
    for user, _ in reversed(using_it):
        if session.get(user.name) is not None:
            session.delete(user.name)
            print(f"  delete  {user.name}")
    for user, _ in using_it:
        _wait_gone(session, user, deadline)
    objects = [made for made in map(lab_object, [sql, *(user_sql for _, user_sql in using_it)]) if made]
    for kind, obj in reversed(objects):
        _drop(session, kind, obj)
        print(f"  drop    {kind} {obj}")


def apply_one(
    session: FlinkSession, entry: Entry, sql: str, using_it: Sequence[tuple[Entry, str]] = (), width: int = 0
) -> tuple[str, str]:
    """Bring one statement in line with its SQL: (skipped|created|recreated, the line to print).
    `using_it` are the later statements that use its lab object, with their SQL (`users`)."""
    deadline = time.monotonic() + WAIT_SECONDS
    live = _settle(session, entry, deadline)
    action, reason = decide(live, sql)
    if action == "skip":
        return "skipped", f"skip ({reason})"
    if action == "stop":
        raise Stop(f"UNKNOWN PHASE  {_where(entry)}", [f"phase: {reason}"])
    outcome, label = "created", "create"
    if action == "rebuild":
        first = f"delete the {len(using_it)} statements that use it, " if using_it else ""
        print(f"{entry.name:<{width}}  rebuild ({reason}): {first}drop the objects, create again")
        _clear_for_rebuild(session, sql, using_it)
        deadline = time.monotonic() + WAIT_SECONDS
    if action in ("recreate", "rebuild"):
        session.delete(entry.name)
        _wait_gone(session, entry, deadline)
        outcome, label = "recreated", f"{action} ({reason})"
    if not session.create(entry.name, sql):
        # 409: an earlier attempt went through unseen. Ours if it holds this SQL: wait on it.
        live = session.get(entry.name)
        if live is None or not same_sql(str((live.get("spec") or {}).get("statement") or ""), sql):
            raise Stop(
                f"NAME TAKEN  {_where(entry)}",
                ["The create was refused (409), and the statement by that name holds other SQL."],
            )
    phase = _await_result(session, entry.name, _where(entry), FIX_STEP, deadline)
    return outcome, f"{label} → {phase}"


def wait_until_ready(session: FlinkSession) -> None:
    """Until a SHOW TABLES in the catalog and database completes: Flink can resolve the database
    the CREATE TABLEs go into. Each probe statement is deleted after it."""
    deadline = time.monotonic() + READY_SECONDS
    last = "no answer"
    while True:
        name = f"platform-ready-{int(time.time() * 1000) % 10**9}"
        try:
            session.create(name, "SHOW TABLES;")
            live = session.get(name)
            while _phase(live) in {"", "PENDING"} and time.monotonic() < deadline:
                time.sleep(POLL_SECONDS)
                live = session.get(name)
            if _phase(live) in DONE_PHASES:
                return
            last = f"{_phase(live) or 'gone'}: {_detail(live) or '(no detail)'}"
        except FlinkAPIError as e:
            if e.status in (401, 403):
                raise
            last = str(e)
        finally:
            try:
                session.delete(name)
            except (FlinkAPIError, requests.RequestException):
                pass
        if time.monotonic() + READY_POLL_SECONDS > deadline:
            raise Stop(
                "NOT READY  SHOW TABLES did not complete",
                [f"Tried for {READY_SECONDS} s; the last probe: {last}"],
                "Check the environment's cluster and pool in the Console, then run the same command again.",
                before_first=True,
            )
        time.sleep(READY_POLL_SECONDS)


def rtce_topic_exists(auth: tuple[str, str], env_id: str, cluster_id: str) -> bool:
    url = f"{RTCE_API}/{RTCE_TOPIC}"
    resp = send("GET", url, auth, params={"environment": env_id, "spec.kafka_cluster": cluster_id})
    if resp.status_code == 404:
        return False
    if resp.status_code >= 400:
        raise FlinkAPIError("GET", url, resp.status_code, resp.text)
    return True


def create_rtce_topic(auth: tuple[str, str], env_id: str, resources: lookup.Resources) -> None:
    body = {
        "spec": {
            "cloud": resources.cloud,
            "region": resources.region,
            "topic_name": RTCE_TOPIC,
            "description": RTCE_DESCRIPTION,
            "environment": {"id": env_id},
            "kafka_cluster": {"id": resources.cluster_id},
        }
    }
    resp = send("POST", RTCE_API, auth, json=body)
    if resp.status_code >= 400:
        raise FlinkAPIError("POST", RTCE_API, resp.status_code, resp.text)


def _print_stop(stop: Stop, done: int, total: int) -> None:
    print(f"\n{stop.headline}")
    for line in stop.details:
        print(f"  {line}")
    if stop.before_first:
        print("Stopped before the first statement; nothing was sent.")
    else:
        print(f"Stopped: {done} of {total} done; nothing after this statement was sent.")
    print(stop.next_step)


def run(
    session: FlinkSession,
    entries: list[Entry],
    sqls: dict[str, str],
    auth: tuple[str, str],
    env_id: str,
    resources: lookup.Resources,
) -> int:
    """Send every statement in order; 0 when all are in place, 1 at the first failure."""
    width = max(len(e.name) for e in entries)
    counts = {"created": 0, "recreated": 0, "skipped": 0}
    done = 0
    try:
        wait_until_ready(session)
        print("ready: cluster, pool and Schema Registry found, SHOW TABLES completed")
        for i, entry in enumerate(entries):
            using_it = [(user, sqls[user.path]) for user in users(entries, sqls, i)]
            outcome, line = apply_one(session, entry, sqls[entry.path], using_it, width)
            counts[outcome] += 1
            done += 1
            print(f"{entry.name:<{width}}  {line}")
            if entry.path == RTCE_AFTER:
                if rtce_topic_exists(auth, env_id, resources.cluster_id):
                    print(f"{'rtce ' + RTCE_TOPIC:<{width}}  skip (exists)")
                else:
                    create_rtce_topic(auth, env_id, resources)
                    print(f"{'rtce ' + RTCE_TOPIC:<{width}}  create")
    except Stop as stop:
        _print_stop(stop, done, len(entries))
        return 1
    except (FlinkAPIError, requests.RequestException) as e:
        _print_stop(Stop("HTTP ERROR", [str(e)], "Run the same command again once it is fixed."), done, len(entries))
        return 1
    print(f"\nDone: {counts['created']} created, {counts['recreated']} recreated, {counts['skipped']} skipped.")
    return 0


def with_their_users(entries: list[Entry], sqls: dict[str, str], chosen: Sequence[Entry]) -> list[Entry]:
    """The chosen statements and the later ones that use a lab object one of them creates, in
    creation order: a lab object retried is rebuilt, and what uses it goes and comes back with it."""
    keep = {e.name for e in chosen}
    for i, entry in enumerate(entries):
        if entry.name in keep:
            keep.update(user.name for user in users(entries, sqls, i))
    return [e for e in entries if e.name in keep]


def pick(failed: list[Entry], details: dict[str, str]) -> list[Entry] | None:
    """Ask which FAILED statements to retry: a menu in creation order, nothing ticked. The ticked
    ones, or None when the menu was cancelled."""
    if not sys.stdin.isatty():
        raise SystemExit("--retry asks which FAILED statements to retry: run it in a terminal.")
    import questionary

    width = max(len(e.name) for e in failed)
    choices = [
        questionary.Choice(f"{e.name:<{width}}  {details.get(e.name, '')[:80]}".rstrip(), value=e) for e in failed
    ]
    return questionary.checkbox(
        "Which FAILED statements should be retried?",
        choices=choices,
        instruction="(↑/↓ move, space ticks, enter retries the ticked ones)",
    ).ask()


def retry(
    session: FlinkSession,
    entries: list[Entry],
    sqls: dict[str, str],
    auth: tuple[str, str],
    env_id: str,
    resources: lookup.Resources,
    unselected: Sequence[Entry] = (),
) -> int:
    """`--retry`: find the FAILED statements among `entries`, ask which to retry, and send those,
    with what a rebuilt lab object takes with it, in creation order (`run`). `unselected` are the
    statements this run leaves out (the solution's, without --with-solution): a FAILED one there
    is only named."""
    lives = {e.name: session.get(e.name) for e in entries}
    failed = [e for e in entries if _phase(lives[e.name]) == FAILED]
    left_out = [e.name for e in unselected if _phase(session.get(e.name)) == FAILED]
    if left_out:
        print(f"FAILED in the solution, which this run leaves out: {', '.join(left_out)}.")
        print("Add --with-solution to retry them.\n")
    if not failed:
        print("No FAILED statements: nothing to retry.")
        return 0
    chosen = pick(failed, {e.name: _detail(lives[e.name]) for e in failed})
    if not chosen:
        print("Nothing ticked: nothing retried.")
        return 0
    again = with_their_users(entries, sqls, chosen)
    ticked = {e.name for e in chosen}
    along = [e.name for e in again if e.name not in ticked]
    print(f"\nRetrying {len(chosen)} in creation order.")
    if along:
        print(f"With them, since a rebuilt object takes what uses it along: {', '.join(along)}.")
    print()
    code = run(session, again, sqls, auth, env_id, resources)
    never = [e for e in entries if lives[e.name] is None and e not in again]
    if code == 0 and never:
        print(f"{len(never)} statements were never created: run the same command without --retry to create them.")
    return code


def dry_run(
    session: FlinkSession,
    entries: list[Entry],
    sqls: dict[str, str],
    auth: tuple[str, str],
    env_id: str,
    resources: lookup.Resources,
) -> None:
    """Print what each statement would get; change nothing."""
    width = max(len(e.name) for e in entries)
    rebuilt: dict[str, str] = {}  # a user's name: the lab object rebuilt before it
    for i, entry in enumerate(entries):
        action, reason = decide(session.get(entry.name), sqls[entry.path])
        if entry.name in rebuilt:
            action, reason = "again", rebuilt[entry.name]
        if action == "rebuild":
            for user in users(entries, sqls, i):
                rebuilt.setdefault(user.name, lab_object(sqls[entry.path])[1])
        line = {
            "create": "create",
            "skip": f"skip ({reason})",
            "recreate": f"recreate ({reason})",
            "rebuild": f"rebuild ({reason}): drop it and what uses it, create it again",
            "again": f"create again (after the rebuild of {reason})",
            "wait": f"wait ({reason}), then decide",
            "stop": f"stop: unknown phase {reason}",
        }[action]
        print(f"{entry.name:<{width}}  {line}")
        if entry.path == RTCE_AFTER:
            exists = rtce_topic_exists(auth, env_id, resources.cluster_id)
            print(f"{'rtce ' + RTCE_TOPIC:<{width}}  {'skip (exists)' if exists else 'create'}")
    print("\nDry run: nothing was changed.")


def _parse(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Create the platform's Flink statements from sql/ in one environment, and turn RTCE on for "
            "code_security_decisions. Uses the Global key in --tfvars, else in CONFLUENT_CLOUD_API_KEY and "
            "CONFLUENT_CLOUD_API_SECRET; --tfvars also gives the environment unless it is passed, and with "
            "--with-solution lab 6.2's endpoint, which only Terraform can give. Safe to run again: unchanged "
            "statements are skipped, failed or changed ones recreated, and a failed or changed agent, tool "
            "or connection rebuilt with what uses it."
        )
    )
    parser.add_argument(
        "--environment",
        metavar="NAME_OR_ID",
        help="The environment's ID or exact name. Default: environment_name in --tfvars.",
    )
    parser.add_argument(
        "--with-solution",
        action="store_true",
        help="Also the solution: the eight intermediate tables and the labs' twenty statements (the demo). "
        "Needs --tfvars of a root that declares patch_agent_url and sets it: lab 6.2's endpoint.",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"The CSP Hosted model behind llm_textgen_model (default {DEFAULT_MODEL}).",
    )
    parser.add_argument(
        "--tfvars",
        type=Path,
        metavar="PATH",
        help="A Terraform root's tfvars file, e.g. terraform/demo/terraform.tfvars: the key from its "
        "confluent_cloud_api_key and _secret, environment_name unless --environment is given, and with "
        "--with-solution patch_agent_url. Without it, CONFLUENT_CLOUD_API_KEY and CONFLUENT_CLOUD_API_SECRET.",
    )
    once = parser.add_mutually_exclusive_group()
    once.add_argument("--dry-run", action="store_true", help="Print what each statement would get; change nothing.")
    once.add_argument(
        "--retry",
        action="store_true",
        help="List the FAILED statements, tick the ones to retry (arrows move, space ticks, enter retries) and "
        "create them again in creation order, with what a rebuilt agent, tool or connection takes along. "
        "Add --with-solution for the solution's statements.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse(argv)
    given = settings(args, dict(os.environ))
    key, secret = given.key, given.secret
    if given.from_tfvars:
        print(f"From {args.tfvars}: {', '.join(given.from_tfvars)}.")
    entries = selected(args.with_solution)
    sql_dir = get_project_root() / "sql"
    sqls = {e.path: prepare(sql_dir, e.path, args.model, given.patch_agent_url) for e in entries}

    env = lookup.choose_environment(lookup.visible_environments(key, secret), given.environment).env
    resources = lookup.find_resources(key, secret, env)
    session = FlinkSession.for_environment(
        rest=resources.flink_rest_endpoint,
        org=resources.organization_id,
        env=env.id,
        pool=resources.compute_pool_id,
        catalog=env.name,
        database=resources.cluster_name,
        key=key,
        secret=secret,
    )
    what = "with the solution" if args.with_solution else "the platform's"
    print(f"{env.name} ({env.id}): {len(entries)} statements, {what}, on pool {resources.compute_pool_id}\n")
    if args.dry_run:
        try:
            dry_run(session, entries, sqls, (key, secret), env.id, resources)
        except (FlinkAPIError, requests.RequestException) as e:
            sys.exit(f"\nHTTP ERROR  {e}")
        return
    if args.retry:
        unselected = [e for e in selected(True) if e not in entries]
        try:
            code = retry(session, entries, sqls, (key, secret), env.id, resources, unselected)
        except (FlinkAPIError, requests.RequestException) as e:
            sys.exit(f"\nHTTP ERROR  {e}")
        sys.exit(code)
    sys.exit(run(session, entries, sqls, (key, secret), env.id, resources))


if __name__ == "__main__":
    main()
