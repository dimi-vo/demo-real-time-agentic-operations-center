"""`uv run reset-all` — blank slate for a fresh run of the stream-processing labs.

The full wipe, archived (D-071): until D-071 this was `uv run reset`. Troubleshooting only;
the continuous workshop never needs it in the normal flow. It:

1. refuses to run while a local `uv run ops-sim` is still producing (`--force` overrides), and
   in a shared environment (a card with `AIOPS_SHARED_ENV=1`, D-079) unless given
   `--presenter`, since it would wipe every team's work. The two checks are independent;
2. deletes the developer's running Flink statements, the platform's progress INSERT among them
   (D-076), and every statement, in any phase, that names one of the lab agents, the tool or the
   connection outside a comment (`reset`'s `uses_lab_object`), and waits until they are gone.
   Their COMPLETED CREATE statements would otherwise outlive the objects step 3 drops, and
   `uv run create-statements --labs` skips a statement whose SQL it already finds, so the
   objects would never come back (D-124);
3. drops the six agents, section 4's `release_agent` and `health_agent`, section 5's
   `p1_ticket_classifier`, `ticket_responder` and `non_p1_ticket_classifier` (D-089) and
   section 6's `security_agent`, then lab 6.2's `patch_agent_tool` and
   `patch_agent_connection`, in that order, since each uses the next (D-070). `CREATE AGENT`,
   `CREATE TOOL` and `CREATE CONNECTION` have no `IF NOT EXISTS`, so labs 4.2, 5.1, 5.3, 6.2
   and 6.3 could not be run again otherwise.
   In a shared environment too: the teams create the connection there as well (D-085);
4. empties nineteen topics, all with delete cleanup: the six source topics (checkout's
   `support_tickets`, D-068, the scanner's `cve_scans`, D-070, `answer_key`, D-076, and
   web-gateway's `web_gateway_logs`, D-102, among
   them), the twelve lab output topics (`service_error_rate`, web-gateway's `web_gateway_log_windows`
   (D-102), `service_health`, section 4's
   `web_gateway_decisions` and `payments_decisions` (D-091), section 5's
   `ticket_verdicts`, `ticket_triage` and `ticket_backlog` (D-089) and `checkout_decisions`
   (D-073), and section 6's `cve_findings` (D-088), `critical_cves` and `code_security_decisions`),
   and `progress`, the platform's running score (D-076);
5. deletes the generator's persisted state (versions, incident counter, ticket numbers and
   finding number). Step 4 already emptied the ground truth: it lives in the `answer_key`
   topic (D-076).

The output tables and `progress` are the platform team's (`uv run create-statements` creates
them, D-050, D-122), so they are emptied, never dropped: a dropped table would not come back.
Nothing is rebuilt automatically afterwards: run the lab INSERTs again, and have the platform
team run `uv run create-statements`, which starts the progress INSERT again. `--keep-source`
skips the five source topics in step 4 and keeps the state file in step 5: the kept topics hold
the incidents, versions, tickets and findings it counts past, so the next ops-sim never reuses
an incident id (D-046), a version (D-067), a ticket id (D-068) or a finding id (D-070) next to
them. The output topics are always emptied, because they would otherwise hold duplicates once
their INSERTs run again, and so is `progress`, whose score starts over with its INSERT.
Everything reports whether it worked; anything that didn't exits nonzero.
To reset the lab output and the agents while ops-sim keeps producing, use `uv run reset`.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

from dotenv import dotenv_values

from opsgen.state import state_path
from scripts.common.credentials import is_shared_env, resolve_card
from scripts.common.flink import TERMINAL_PHASES, FlinkSession, wait_until_gone
from scripts.common.lab_objects import drop_lab_objects
from scripts.common.paths import get_project_root
from scripts.common.topics import INTERMEDIATE_TOPICS, OUTPUT_TOPICS, PROGRESS_TOPIC, SOURCE_TOPICS, empty_topics
from scripts.reset import USE_CASES, uses_lab_object

OPS_SIM_TOKENS = ("ops-sim", "opsgen.cli", "opsgen")
STATEMENTS_GONE_TIMEOUT = 60  # seconds
SHARED_ENV_REFUSAL = (
    "Error: this card is for a shared environment, where reset-all would stop every team's statements "
    f"(insert-progress too) and empty all {len((*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC))} topics.\n"
    f"Start your use case over with `uv run reset --use-case <{'|'.join(USE_CASES)}>`, "
    "or ask the presenter (reset-all --presenter)."
)


def _local_ops_sim() -> list[str]:
    try:
        result = subprocess.run(["ps", "-eo", "pid=,args="], capture_output=True, text=True, timeout=15)
    except Exception:
        return []
    me = os.getpid()
    found = []
    for line in result.stdout.splitlines():
        pid_text, _, args = line.strip().partition(" ")
        if not pid_text.isdigit() or int(pid_text) == me:
            continue
        toks = args.split()
        if any(t == m or t.endswith(f"/{m}") for t in toks for m in OPS_SIM_TOKENS):
            found.append(f"{pid_text}  {args.strip()}")
    return found


def _delete_statements(session: FlinkSession) -> list[str]:
    """Delete every statement that is still running, and every one, in any phase, that names a lab
    agent, tool or connection; returns the problems found."""
    print("\nDeleting your running Flink statements, and every one that names a lab agent, tool or connection...")
    deleted = []
    for st in session.list_statements():
        name = st.get("name", "")
        phase = st.get("status", {}).get("phase", "")
        running = phase and phase not in TERMINAL_PHASES
        if running or uses_lab_object(st.get("spec", {}).get("statement", "") or ""):
            session.stop(name)
            deleted.append(name)
    print(f"  Deleted {len(deleted)} statement(s).")
    # An INSERT that is still writing would leave stray rows in a topic emptied below.
    stuck = wait_until_gone(session, deleted, timeout=STATEMENTS_GONE_TIMEOUT)
    for name in stuck:
        print(f"  {name}: still running after {STATEMENTS_GONE_TIMEOUT} s")
    return [f"statement {name} is still running" for name in stuck]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Reset the workshop to a blank slate, the source topics included (troubleshooting only)"
    )
    parser.add_argument("--creds", help="Path to the credential card (default: resolved from credentials.env)")
    parser.add_argument(
        "--keep-source",
        action="store_true",
        help=f"Keep the accumulated data in the {len(SOURCE_TOPICS)} source topics, and the generator state that "
        "numbers past it (the output topics are always emptied)",
    )
    parser.add_argument("--force", action="store_true", help="Reset even if a local ops-sim seems to be running")
    parser.add_argument(
        "--presenter",
        action="store_true",
        help="For a shared environment (AIOPS_SHARED_ENV=1 in the card): you are the presenter, and mean to stop "
        "every team's statements and empty every topic. reset-all refuses there without it. Ignored with a "
        "demo card",
    )
    args = parser.parse_args(argv)

    running = _local_ops_sim()
    if running and not args.force:
        print("A local generator is still producing — clearing the topics now would just refill them:")
        for line in running:
            print(f"  {line}")
        print("Stop `uv run ops-sim` (Ctrl-C), then run reset-all again (or pass --force).")
        sys.exit(1)

    root = get_project_root()
    card_path = resolve_card(args.creds, root)
    card = {k: v or "" for k, v in dotenv_values(card_path).items()}
    print(f"Using credential card: {card_path.relative_to(root) if card_path.is_relative_to(root) else card_path}")
    shared = is_shared_env(card)
    # Checked on the card just loaded, so --creds counts, and before anything connects (D-079).
    # --force is no way past it: it only overrides the local ops-sim check above.
    if shared and not args.presenter:
        sys.exit(SHARED_ENV_REFUSAL)

    session = FlinkSession(card)
    problems: list[str] = []
    problems += _delete_statements(session)
    problems += drop_lab_objects(session, label="aiops-reset")
    if not args.keep_source:
        problems += empty_topics(card, SOURCE_TOPICS, "Emptying the source topics...")
    # Only demo/ creates the intermediate tables (D-090): one that is missing is skipped.
    problems += empty_topics(
        card,
        (*OUTPUT_TOPICS, PROGRESS_TOPIC),
        "Emptying the output topics and the score (the tables stay)...",
        skip_missing=INTERMEDIATE_TOPICS,
    )

    # Local generator state: its counters number past what the source topics hold, so it goes
    # with them (the ground truth lives in answer_key, D-076).
    if args.keep_source:
        print("\nKept the generator's persisted state, so ops-sim numbers past the kept source topics.")
    else:
        state_path(root).unlink(missing_ok=True)
        print("\nDeleted the generator's persisted state.")

    if problems:
        print("\nReset finished with problems: " + "; ".join(problems))
        sys.exit(1)
    print("\nReset complete. The output tables are still there, and nothing was rebuilt: start `uv run ops-sim`,")
    print("then create the agents again in labs 4.2, 5.1, 5.3, 6.2 (the patch agent's connection and tool)")
    print("and 6.3, and run the lab INSERTs (2.2, 2.5, 4.3, 5.1, 5.2's router, 5.3, 6.1 and 6.4) again,")
    print("each agent before its INSERT.")
    print(
        "The platform's progress INSERT, the running score, was stopped too: "
        "ask your platform team to run `uv run create-statements`."
    )


if __name__ == "__main__":
    main()
