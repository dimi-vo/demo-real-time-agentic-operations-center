"""`uv run reset` — start work over (D-071, D-127). On its own it does nothing: pass `--all`,
or one or more of `--use-case`, `--topics` and `--prefix`.

`--all` is the full wipe, the presenter's. It:

1. refuses while a local `uv run data-gen` is producing, since emptying the sources would only
   refill them (`--force` overrides; with `--keep-source` there is nothing to refill, so no check);
2. deletes every running Flink statement, the platform's progress INSERT among them (D-076), and
   every statement, in any phase, that names a lab agent, the tool or the connection outside a
   comment (`uses_lab_object`), and waits until they are gone. Their COMPLETED CREATEs would
   otherwise outlive the objects step 3 drops, and `create-statements --with-solution` skips a statement
   whose SQL it already finds, so the objects would never come back (D-124);
3. drops the six agents, then lab 6.2's `patch_agent_tool`, then `patch_agent_connection`, since
   each uses the next (D-070). `CREATE AGENT`, `TOOL` and `CONNECTION` have no `IF NOT EXISTS`;
4. empties the six source topics, the twelve lab output topics, `progress` and `agent_logs`, and
   `agent_logs_otlp` when `uv run langfuse` created it (D-132), all with delete-records. The tables
   are the platform team's (D-050), so they stay. Only demo/ creates the intermediate ones (D-090),
   and only `uv run langfuse` agent_logs_otlp, so one that is missing is skipped without a word;
5. deletes the generator's persisted state: the ground truth lives in `answer_key` (D-076).

`--keep-source` skips the source topics in step 4 and keeps the state file in step 5: the kept
topics hold the incidents, versions, tickets and findings it counts past (D-046, D-067, D-068,
D-070). Nothing is rebuilt: `uv run create-statements` starts the progress INSERT again.

`--use-case`, `--topics` and `--prefix` start one team's own work over (D-079, D-090), and combine
in one run: `uv run reset --use-case checkout --prefix team-checkout`. None of them deletes a
statement or drops an agent, since teams name their own and reset can't find them by the labs'
names. So a header says to stop your own statements first: a running INSERT writes into an
emptied topic again, or a decision again after its tombstone.

- `--use-case web-gateway|payments|checkout|code-security` tombstones every live key of that use
  case's own decision table (D-091): web_gateway_decisions, payments_decisions,
  checkout_decisions or code_security_decisions. USE_CASES holds which. They are upsert tables,
  and Flink reads a tombstone as a DELETE, so `progress` takes them back out: that use case's
  score drops back, and climbs again as its decisions are written again. The topic is read
  uncommitted, since a statement just deleted can leave a transaction open.
- `--topics a,b,c` empties the named topics, and `--prefix <p>` every topic whose name starts
  with `<p>` (a plain prefix, no glob), with delete-records. The cluster's topics are listed
  first, then the chosen ones emptied. The whole command refuses, exiting nonzero with nothing
  emptied or tombstoned, if any named or matched topic is one of the source topics, `progress`,
  `agent_logs`, `agent_logs_otlp` or `hackathon_ready`, an internal topic (a name starting with `_`),
  or a decision table, whose message points to `--use-case`. A named topic that doesn't exist, or a prefix that
  matches nothing, is reported the same way: exit nonzero, nothing done.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import textwrap
from collections.abc import Collection
from pathlib import Path

from dotenv import dotenv_values

from datagen.state import state_path
from scripts.common.credentials import resolve_card
from scripts.common.flink import TERMINAL_PHASES, FlinkSession, wait_until_gone
from scripts.common.lab_objects import LAB_OBJECT_NAMES, drop_lab_objects
from scripts.common.paths import get_project_root
from scripts.common.topics import (
    AGENT_LOGS_OTLP_TOPIC,
    AGENT_LOGS_TOPIC,
    DECISION_TOPICS,
    HACKATHON_READY_TOPIC,
    INTERMEDIATE_TOPICS,
    OUTPUT_TOPICS,
    PROGRESS_TOPIC,
    SOURCE_TOPICS,
    empty_topics,
    tombstone_topics,
    topic_names,
)

DATA_GEN_TOKENS = ("data-gen", "datagen.cli", "datagen")
STATEMENTS_GONE_TIMEOUT = 60  # seconds


# Each use case's decision table, every key of which `reset --use-case` tombstones (D-079, D-090):
# one table per use case (D-091). The names are the ones in `progress` and on the dashboard.
USE_CASES = {
    "web-gateway": "web_gateway_decisions",
    "payments": "payments_decisions",
    "checkout": "checkout_decisions",
    "code-security": "code_security_decisions",
}

# The topics `--topics` and `--prefix` refuse to empty besides the decision tables and the
# internal ones (D-090): data-gen's inputs, the running score, the agents' shared log (D-130) and
# the setup check. Nothing would write the last one again.
PROTECTED_TOPICS = (*SOURCE_TOPICS, PROGRESS_TOPIC, AGENT_LOGS_TOPIC, AGENT_LOGS_OTLP_TOPIC, HACKATHON_READY_TOPIC)

# The header of every reset with --use-case, --topics or --prefix: it leaves the statements alone.
SCOPED_WARNING = (
    "This reset deletes no statement and drops no agent, so stop your own statements first: a running "
    "INSERT writes into an emptied topic again, or a decision again after its tombstone."
)


def _either(names: tuple[str, ...]) -> str:
    """`a`, `a or b`, `a, b or c`."""
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} or {names[-1]}"


_LAB_OBJECT = re.compile(rf"(?<!\w)(?:{'|'.join(LAB_OBJECT_NAMES)})(?!\w)", re.IGNORECASE)
# A column or table COMMENT '...' (quotes doubled inside): the platform team's DDL names the
# agents in them (06_create_table_web_gateway_decisions.sql, 04_create_table_payments_decisions.sql),
# and its CREATE TABLE is not a use (D-050).
_COMMENT_CLAUSE = re.compile(r"(?<!\w)COMMENT\s+'(?:[^']|'')*'", re.IGNORECASE)


def _strip_comments(sql: str) -> str:
    """The SQL with every `--` and `/* */` comment replaced by a space (attendees paste whole
    files). Quoted strings and backticked names are kept as they are, comment marks and all."""
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c in "'`":
            end = sql.find(c, i + 1)
            end = n if end == -1 else end + 1
            out.append(sql[i:end])
            i = end
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            i = n if end == -1 else end
            out.append(" ")
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = n if end == -1 else end + 2
            out.append(" ")
        else:
            out.append(c)
            i += 1
    return "".join(out)


def uses_lab_object(sql: str, objects: Collection[str] = LAB_OBJECT_NAMES) -> bool:
    """True when the statement names one of `objects` (by default every agent, lab 6.2's tool and
    its connection) as a whole word, in any letter case, outside a comment (quoted, as
    `AI_RUN_AGENT` takes it, counts; a `COMMENT '...'` clause does not)."""
    named = _LAB_OBJECT.findall(_COMMENT_CLAUSE.sub(" ", _strip_comments(sql)))
    return any(name.lower() in objects for name in named)


def _choose_topics(present: Collection[str], named: list[str], prefix: str | None) -> list[str]:
    """The topics `--topics` names, in its order, then the ones in the cluster's list `present`
    whose names start with `prefix`, sorted, each once. A plain `startswith`: `*` is a character
    like any other."""
    matched = sorted(t for t in present if t.startswith(prefix)) if prefix is not None else []
    return list(dict.fromkeys([*named, *matched]))


def _refusal(topics: Collection[str]) -> str | None:
    """Why `--topics` and `--prefix` refuse to empty any of `topics`, one line per kind, or None
    when none of them is protected (D-090)."""
    protected = [t for t in topics if t in PROTECTED_TOPICS]
    internal = [t for t in topics if t.startswith("_")]
    decisions = [t for t in topics if t in DECISION_TOPICS]
    if not (protected or internal or decisions):
        return None
    lines = ["Error: reset won't empty these topics, so it emptied and tombstoned nothing:"]
    if protected:
        lines.append(
            f"  {', '.join(protected)}: the platform's (data-gen's inputs, progress, agent_logs and hackathon_ready)."
        )
    if internal:
        lines.append(f"  {', '.join(internal)}: internal (the name starts with _).")
    if decisions:
        lines.append(
            f"  {', '.join(decisions)}: a decision table. Take your use case's decisions back with "
            f"`uv run reset --use-case <{'|'.join(USE_CASES)}>` instead: a tombstone per key, which progress counts."
        )
    return "\n".join(lines)


def _scoped_reset(card: dict, use_case: str | None, named: list[str] | None, prefix: str | None) -> None:
    """`--use-case`, `--topics` and `--prefix`, any of them together (D-090): list the cluster's
    topics and refuse if a chosen one is protected or missing, then tombstone the use case's
    decisions and empty the chosen topics. Nothing in Flink is looked at or touched."""
    print("\n" + textwrap.fill(SCOPED_WARNING, width=100))
    chosen: list[str] = []
    if named is not None or prefix is not None:
        try:
            present = topic_names(card)
        except Exception as e:
            sys.exit(f"Error: could not list the topics ({e}), so reset emptied and tombstoned nothing.")
        chosen = _choose_topics(present, named or [], prefix)
        why = _refusal(chosen)
        if why:
            sys.exit(why)
        missing = [t for t in named or [] if t not in present]
        if missing:
            sys.exit(f"Error: there is no topic {_either(tuple(missing))}, so reset emptied and tombstoned nothing.")
        if prefix is not None and not any(t.startswith(prefix) for t in present):
            sys.exit(f"Error: no topic starts with `{prefix}`, so reset emptied and tombstoned nothing.")
        print(f"\nThe topic(s) to empty: {', '.join(chosen)}.")

    problems: list[str] = []
    if use_case is not None:
        problems += tombstone_topics(
            card,
            (USE_CASES[use_case],),
            f"Deleting {use_case}'s decisions with a tombstone (an upsert table, so Flink retracts them)...",
        )
    if chosen:
        problems += empty_topics(card, chosen, "Emptying your topics (records only: the tables stay)...")
    if problems:
        print("\nreset finished with problems: " + "; ".join(problems))
        sys.exit(1)

    paragraphs = []
    if use_case is not None:
        paragraphs.append(
            f"{use_case}'s decisions were deleted with a tombstone per key. Flink reads a tombstone as a DELETE, so "
            f"progress takes them back out: the {use_case} row's correct, wrong-action and false-alarm counts drop "
            "back while its anomalies keep counting, and the other use cases' rows are left as they are."
        )
    paragraphs.append("No statement was deleted: start yours again with Run in the Flink workspace.")
    for paragraph in paragraphs:
        print("\n" + textwrap.fill(paragraph, width=100))


def _local_data_gen() -> list[str]:
    """The `ps` lines of every local data-gen but this process."""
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
        if any(t == m or t.endswith(f"/{m}") for t in toks for m in DATA_GEN_TOKENS):
            found.append(f"{pid_text}  {args.strip()}")
    return found


def _delete_statements(session: FlinkSession) -> list[str]:
    """Delete every statement that is still running, and every one, in any phase, that names a lab
    agent, tool or connection; returns the problems found."""
    print("\nDeleting the running Flink statements, and every one that names a lab agent, tool or connection...")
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


def _reset_all(card: dict, root: Path, keep_source: bool) -> None:
    """`--all`, steps 2 to 5."""
    session = FlinkSession(card)
    problems: list[str] = []
    problems += _delete_statements(session)
    problems += drop_lab_objects(session, label="aiops-reset")
    if not keep_source:
        problems += empty_topics(card, SOURCE_TOPICS, "Emptying the source topics...")
    problems += empty_topics(
        card,
        (*OUTPUT_TOPICS, PROGRESS_TOPIC, AGENT_LOGS_TOPIC, AGENT_LOGS_OTLP_TOPIC),
        "Emptying the output topics, the score and the agent logs (the tables stay)...",
        skip_missing=(*INTERMEDIATE_TOPICS, AGENT_LOGS_OTLP_TOPIC),
    )
    # The generator's counters number past what the source topics hold, so the state goes with them.
    if keep_source:
        print("\nKept the generator's persisted state, so data-gen numbers past the kept source topics.")
    else:
        state_path(root).unlink(missing_ok=True)
        print("\nDeleted the generator's persisted state.")

    if problems:
        print("\nReset finished with problems: " + "; ".join(problems))
        sys.exit(1)
    print("\nReset complete. The tables are still there, and nothing was rebuilt.")
    print("The progress INSERT, the running score, was stopped too: run `uv run create-statements` again.")


def _topic_list(text: str) -> list[str]:
    """`--topics a, b,c` as ["a", "b", "c"]."""
    return [t.strip() for t in text.split(",") if t.strip()]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Start work over. On its own it does nothing: pass --all, or --use-case, --topics or --prefix. "
            "--all stops every statement and drops the lab agents, the tool and the connection, then empties the "
            "source, output, progress and agent_logs topics. --use-case, --topics and --prefix start one team's "
            "work over: no statement is deleted and no agent dropped, so stop your statements first."
        ),
        epilog="Your SQL stays in your workspace: click Run to start a statement again.",
    )
    parser.add_argument("--creds", help="Path to the credential card (default: resolved from credentials.env)")
    parser.add_argument(
        "--all",
        action="store_true",
        help=(
            "Stop every running statement, the progress INSERT included, drop the lab agents, the tool and the "
            "connection, empty the source, output, progress and agent_logs topics and delete the generator's state."
        ),
    )
    parser.add_argument(
        "--keep-source",
        action="store_true",
        help="With --all: keep the source topics and the generator's state (the output topics are always emptied).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="With --all: empty the source topics even if a local data-gen seems to be running.",
    )
    parser.add_argument(
        "--use-case",
        choices=tuple(USE_CASES),
        help=(
            "Delete every decision in this use case's own decision table with a tombstone per key, so progress "
            "takes them back out. The other use cases' tables are not touched. Combines with --topics and --prefix."
        ),
    )
    parser.add_argument(
        "--topics",
        type=_topic_list,
        metavar="A,B,C",
        help=(
            "Empty these topics, records only. Refuses the input topics, progress, agent_logs, agent_logs_otlp, "
            "hackathon_ready, internal topics and the decision tables (use --use-case for those)."
        ),
    )
    parser.add_argument(
        "--prefix",
        metavar="P",
        help="Empty every topic whose name starts with P (a plain prefix, no glob). The same refusals as --topics.",
    )
    args = parser.parse_args(argv)
    scoped = args.use_case is not None or args.topics is not None or args.prefix is not None
    if args.all and scoped:
        parser.error("--all can't be combined with --use-case, --topics or --prefix")
    if not args.all and (args.keep_source or args.force):
        parser.error("--keep-source and --force go with --all")
    if not args.all and not scoped:
        parser.error("pass --all, or --use-case, --topics or --prefix")

    if args.all and not args.keep_source and not args.force:
        running = _local_data_gen()
        if running:
            print("A local generator is still producing — emptying the source topics now would just refill them:")
            for line in running:
                print(f"  {line}")
            print("Stop `uv run data-gen` (Ctrl-C) and run reset again, or add --keep-source or --force.")
            sys.exit(1)

    root = get_project_root()
    card_path = resolve_card(args.creds, root)
    card = {k: v or "" for k, v in dotenv_values(card_path).items()}
    print(f"Using credential card: {card_path.relative_to(root) if card_path.is_relative_to(root) else card_path}")
    if args.all:
        _reset_all(card, root, args.keep_source)
    else:
        _scoped_reset(card, args.use_case, args.topics, args.prefix)


if __name__ == "__main__":
    main()
