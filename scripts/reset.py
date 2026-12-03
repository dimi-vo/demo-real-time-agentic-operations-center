"""`uv run reset` — start your work over while ops-sim keeps producing (D-071).

For iterating on your detection, your filters and your agents: change the SQL, reset, run it
again, and the whole retained history flows through the new version.

A plain `uv run reset` starts the reference labs over, every use case at once. It:

1. deletes every statement, in any phase, that writes one of the ten lab output tables
   (`INSERT INTO service_error_rate`, `service_health`, `remediation_decisions`, section 5's
   `ticket_verdicts`, `ticket_triage`, `ticket_backlog` and `ticket_decisions`, section 6's
   `cve_findings`, `critical_cves` and `patch_decisions`, also from inside a statement set, as
   lab 5.2's router writes two of them) or names one of the six agents, lab 6.2's
   `patch_agent_tool` or `patch_agent_connection` outside a comment (an `AI_RUN_AGENT` SELECT,
   or the CREATE that made the object). It prints each one's SQL first, the way back if the workspace cell is
   gone, then waits until they are gone. If one stays, it drops nothing, deletes no record and
   exits nonzero, because a running INSERT would write into an emptied topic again, or write a
   decision again after its tombstone;
2. drops the six agents, then the tool, then the connection, since each uses the next
   (D-070). `CREATE AGENT`, `CREATE TOOL` and `CREATE CONNECTION` have no `IF NOT EXISTS`, so
   labs 4.2, 5.1, 5.3, 6.2 and 6.3 could not run again otherwise, changed or not;
3. writes a tombstone for every decision in `remediation_decisions`, `ticket_decisions` and
   `patch_decisions` (D-076). They are upsert tables keyed by their leading columns, and Flink
   reads a tombstone as a DELETE of its key, so every statement downstream of them, the
   platform's running score in `progress` among them, takes those decisions back out. Emptying
   the topics would not: a running statement that has already read a record never hears that
   it is gone. The topics are read uncommitted, since a statement just deleted can leave a
   transaction open;
4. empties the other seven output topics, the intermediate ones, with delete-records. The tables
   are the platform team's (D-050), so they stay. Only demo/ creates them (D-090), so one that is
   missing is skipped without a word.

It never touches the five source topics ops-sim writes to, ops-sim itself, or the generator's
persisted state: they keep filling throughout the workshop. Nor does it touch the platform's
progress INSERT or the `progress` table it writes (D-076): that INSERT writes no lab output
table and names no lab object, so neither matcher picks it, and it retracts the tombstoned
decisions by itself. Every lab INSERT reads its source
from the earliest offset (D-071), so the INSERTs run again replay up to 24 h of history into
the emptied topics with no duplicates, and write each replayed decision under the key its
tombstone deleted; the agents call the model for every replayed row.
Statements are matched on their SQL text: comments, backticks, catalog and database prefixes
and letter case are ignored. A statement set (`EXECUTE STATEMENT SET BEGIN ... END`) is matched
by the INSERTs inside it: lab 5.2's router names no agent, and its text starts with EXECUTE.
Nothing is rebuilt automatically: the SQL stays in your workspace, so click Run to start a
statement again. For the full wipe, the source topics and
the generator state included, use `uv run reset-all`.

`--use-case`, `--topics` and `--prefix` start one team's own work over instead (D-079, D-090),
and combine in one run: `uv run reset --use-case checkout --prefix team-checkout`. None of them
deletes a statement or drops an agent, since teams name their own and reset can't find them by
the labs' names. So a header says to stop your own statements first: a running INSERT writes
into an emptied topic again, or a decision again after its tombstone.

- `--use-case web-gateway|payments|checkout|code-security` tombstones that use case's decisions,
  as step 3 does for every one: checkout's in ticket_decisions, code-security's in
  patch_decisions, and web-gateway's or payments' own keys in the remediation_decisions they
  share, told apart by the service_name in each key. USE_CASES holds which. `progress` takes
  them back out, so that use case's score drops back, and climbs again as its decisions are
  written again.
- `--topics a,b,c` empties the named topics, and `--prefix <p>` every topic whose name starts
  with `<p>` (a plain prefix, no glob), with delete-records. The cluster's topics are listed
  first, then the chosen ones emptied. The whole command refuses, exiting nonzero with nothing
  emptied or tombstoned, if any named or matched topic is one of the five source topics,
  `progress` or `hackathon_ready`, an internal topic (a name starting with `_`), or a decision
  table, whose message points to `--use-case`. A named topic that doesn't exist, or a prefix that
  matches nothing, is reported the same way: exit nonzero, nothing done.

In a shared environment (a card with `AIOPS_SHARED_ENV=1`) a plain reset refuses, with no
`--presenter` way past it: the presenter's full wipe is `uv run reset-all --presenter`.
`--use-case`, `--topics` and `--prefix` work there as anywhere, with no `--presenter`.
"""

from __future__ import annotations

import argparse
import re
import sys
import textwrap
from collections.abc import Collection
from dataclasses import dataclass

from dotenv import dotenv_values

from scripts.common.credentials import is_shared_env, resolve_card
from scripts.common.flink import FlinkSession, wait_until_gone
from scripts.common.lab_objects import LAB_OBJECT_NAMES, drop_lab_objects
from scripts.common.paths import get_project_root
from scripts.common.topics import (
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

WAIT_TIMEOUT_SECONDS = 60
POLL_SECONDS = 2


@dataclass(frozen=True)
class UseCase:
    """Whose decisions `reset --use-case` tombstones (D-079, D-090)."""

    # Its decision table.
    decisions: str
    # Whether it shares that table with another use case, keyed by a service_name that is the use
    # case's name: then only those keys are tombstoned.
    shared: bool = False


# The names are the ones in `progress` and on the ops wall.
USE_CASES = {
    "web-gateway": UseCase("remediation_decisions", shared=True),
    "payments": UseCase("remediation_decisions", shared=True),
    "checkout": UseCase("ticket_decisions"),
    "code-security": UseCase("patch_decisions"),
}

# The topics `--topics` and `--prefix` refuse to empty besides the decision tables and the
# internal ones (D-090): ops-sim's inputs, the running score and the setup check. Nothing would
# write the last one again.
PROTECTED_TOPICS = (*SOURCE_TOPICS, PROGRESS_TOPIC, HACKATHON_READY_TOPIC)

# The header of every reset with --use-case, --topics or --prefix: it leaves the statements alone.
SCOPED_WARNING = (
    "This reset deletes no statement and drops no agent, so stop your own statements first: a running "
    "INSERT writes into an emptied topic again, or a decision again after its tombstone."
)

# No `--presenter` in it: a plain reset has no way past this guard (D-079).
SHARED_ENV_REFUSAL = (
    "Error: this card is for a shared environment, where a plain reset would delete every team's statements, "
    "agents and decisions.\n"
    f"Start your own work over instead: `uv run reset --use-case <{'|'.join(USE_CASES)}>` for your decisions, "
    "`--topics a,b,c` or `--prefix <p>` for your own topics."
)


def _either(names: tuple[str, ...]) -> str:
    """`a`, `a or b`, `a, b or c`."""
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} or {names[-1]}"


_IDENT = r"(?:`[^`]+`|\w+)"
_INSERT_INTO = re.compile(rf"INSERT\s+INTO\s+({_IDENT}(?:\s*\.\s*{_IDENT})*)(?![\w`])", re.IGNORECASE)
# A statement set, Confluent Cloud's way to run several INSERTs as one statement (D-089): lab
# 5.2's router. Its INSERTs follow BEGIN, each ended by a semicolon, then END.
_STATEMENT_SET = re.compile(r"EXECUTE\s+STATEMENT\s+SET\s+BEGIN\b", re.IGNORECASE)
_LAB_OBJECT = re.compile(rf"(?<!\w)(?:{'|'.join(LAB_OBJECT_NAMES)})(?!\w)", re.IGNORECASE)
# A column or table COMMENT '...' (quotes doubled inside): the platform team's DDL names the
# agents in them (sink_remediation_decisions.sql), and its CREATE TABLE is not a use (D-050).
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


def _split_statements(sql: str) -> list[str]:
    """The SQL cut at every semicolon outside a quoted string or a backticked name."""
    parts: list[str] = []
    start, i, n = 0, 0, len(sql)
    while i < n:
        c = sql[i]
        if c in "'`":
            end = sql.find(c, i + 1)
            i = n if end == -1 else end + 1
        elif c == ";":
            parts.append(sql[start:i])
            start = i = i + 1
        else:
            i += 1
    return [*parts, sql[start:]]


def _insert_targets(sql: str) -> list[str]:
    """The tables a statement inserts into, lowercased and without backticks or prefixes: one for
    `INSERT INTO t ...`, one per INSERT for a statement set (`EXECUTE STATEMENT SET BEGIN INSERT
    INTO a ...; INSERT INTO b ...; END`), none for anything else. Comments are ignored."""
    text = _strip_comments(sql).lstrip()
    m = _STATEMENT_SET.match(text)
    heads = _split_statements(text[m.end() :]) if m else [text]
    targets = []
    for head in heads:
        insert = _INSERT_INTO.match(head.lstrip())
        if insert:
            targets.append(re.findall(_IDENT, insert.group(1))[-1].strip("`").lower())
    return targets


def writes_output_table(sql: str, tables: Collection[str] = OUTPUT_TOPICS) -> bool:
    """True when the statement is `INSERT INTO <one of tables> ...`, or a statement set with such
    an INSERT in it (lab 5.2's router, D-089): by default every output table (OUTPUT_TOPICS).

    Matching is on the text: comments, backticks, catalog and database prefixes and letter case
    are ignored. A SELECT, or an INSERT into another table, is not a target."""
    return any(table in tables for table in _insert_targets(sql))


def uses_lab_object(sql: str, objects: Collection[str] = LAB_OBJECT_NAMES) -> bool:
    """True when the statement names one of `objects` (by default every agent, lab 6.2's tool and
    its connection) as a whole word, in any letter case, outside a comment (quoted, as
    `AI_RUN_AGENT` takes it, counts; a `COMMENT '...'` clause does not)."""
    named = _LAB_OBJECT.findall(_COMMENT_CLAUSE.sub(" ", _strip_comments(sql)))
    return any(name.lower() in objects for name in named)


def is_target(sql: str) -> bool:
    """Whether the plain reset deletes the statement: whether it writes an output table or uses a
    lab object."""
    return writes_output_table(sql) or uses_lab_object(sql)


def _targets(session: FlinkSession) -> list[tuple[str, str]]:
    """(name, SQL) of every statement, in any phase, that writes an output table or uses a lab
    object."""
    found = []
    for st in session.list_statements():
        sql = st.get("spec", {}).get("statement", "") or ""
        if is_target(sql):
            found.append((st.get("name", ""), sql))
    return found


def _clean_up(session: FlinkSession, card: dict) -> list[str]:
    """Steps 2 to 4, once the statements are gone: drop the objects, tombstone the decisions and
    empty the intermediate topics, skipping one that is missing (D-090). Returns the problems."""
    problems = drop_lab_objects(session, label="aiops-reset")
    problems += tombstone_topics(
        card, DECISION_TOPICS, "Deleting every decision with a tombstone (upsert tables, so Flink retracts them)..."
    )
    return problems + empty_topics(
        card,
        INTERMEDIATE_TOPICS,
        "Emptying the other output topics (the tables stay)...",
        skip_missing=INTERMEDIATE_TOPICS,
    )


def _print_next_steps() -> None:
    print("\nNext, run your statements again with Run in the Flink workspace. Every INSERT reads from the")
    print("earliest offset, so the only rule is CREATE before INSERT. In lab order:")
    print("  1. 2.2 and 2.5: your `INSERT INTO service_error_rate` (2.2_service_error_rate.sql) and")
    print("     `INSERT INTO service_health` (2.5_service_health.sql).")
    print("  2. 4.2's agents (4.2_release_agent.sql, 4.2_health_agent.sql), then 4.3's INSERTs")
    print("     (4.3_insert_release_agent.sql, 4.3_insert_health_agent.sql).")
    print("  3. 5.1's two agents (5.1.0_p1_ticket_classifier.sql, 5.1.1_non_p1_ticket_classifier.sql),")
    print("     then its two INSERTs (5.1.2_insert_p1_ticket_classifier.sql,")
    print("     5.1.3_insert_non_p1_ticket_classifier.sql).")
    print("  4. 5.2's router, one statement set (5.2_ticket_triage_and_backlog.sql).")
    print("  5. 5.3's agent, then its INSERT (5.3.0_ticket_responder.sql, 5.3.1_insert_ticket_responder.sql).")
    print("  6. 6.1's two INSERTs in order, one at a time (6.1_cve_findings_and_critical_cves.sql):")
    print("     `INSERT INTO cve_findings`, then `INSERT INTO critical_cves`.")
    print("  7. Start `uv run patch-agent` and its tunnel, then 6.2's connection and tool with the new")
    print("     tunnel URL (6.2_patch_agent_tool.sql), 6.3's agent (6.3_security_agent.sql), and 6.4's")
    print("     INSERT (6.4_insert_security_agent.sql). Started before the patch agent and its tunnel")
    print("     are up, 6.4 writes FAILED for every replayed finding.")
    print("\nEach INSERT replays up to 24 hours of history. The agents call the model for every replayed")
    print("anomaly, ticket and critical finding first, so the ops wall shows misses until they have")
    print("caught up.")
    print("\nThe decisions in remediation_decisions, ticket_decisions and patch_decisions were deleted with a")
    print("tombstone per key, not emptied: they are upsert tables, and Flink reads a tombstone as a DELETE,")
    print("so whatever counts them takes them back out. Each replayed decision writes its key again.")
    print("\nRestart the ops wall (Ctrl-C, then `uv run ops-wall`) for a clean view.")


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
        lines.append(f"  {', '.join(protected)}: the platform's (ops-sim's inputs, progress and hackathon_ready).")
    if internal:
        lines.append(f"  {', '.join(internal)}: internal (the name starts with _).")
    if decisions:
        lines.append(
            f"  {', '.join(decisions)}: a decision table. Take your use case's decisions back with "
            f"`uv run reset --use-case <{'|'.join(USE_CASES)}>` instead: a tombstone per key, which progress counts."
        )
    return "\n".join(lines)


def _tombstone_use_case(card: dict, use_case: str) -> list[str]:
    """Tombstone `use_case`'s decisions, or where it shares the table, its own keys only (D-079).
    Returns the problems."""
    case = USE_CASES[use_case]
    if case.shared:
        return tombstone_topics(
            card,
            (case.decisions,),
            f"Deleting {use_case}'s decisions with a tombstone (its own keys only, so Flink retracts them)...",
            service_name=use_case,
        )
    return tombstone_topics(
        card,
        (case.decisions,),
        f"Deleting {use_case}'s decisions with a tombstone (an upsert table, so Flink retracts them)...",
    )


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
        problems += _tombstone_use_case(card, use_case)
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


def _reset_every_use_case(card: dict) -> None:
    """The plain reset, steps 1 to 4."""
    session = FlinkSession(card)
    targets = _targets(session)
    tables, objects = _either(OUTPUT_TOPICS), "a lab agent, tool or connection"
    if targets:
        print(f"\nDeleting {len(targets)} statement(s) that write {tables}, or use {objects}:")
        for name, sql in targets:
            # Printed before anything is deleted: the SQL is the way back if the workspace cell is gone.
            print(f"\n--- {name} ---\n{sql.strip()}\n---")
            session.stop(name)
        stuck = wait_until_gone(session, [name for name, _ in targets], WAIT_TIMEOUT_SECONDS, POLL_SECONDS)
        if stuck:
            print(f"\nStill running after {WAIT_TIMEOUT_SECONDS} s: {', '.join(stuck)}")
            print("Nothing was dropped or emptied, because a running INSERT would write into the topic again.")
            print("Delete them in the Confluent Cloud console, then run `uv run reset` again.")
            sys.exit(1)
        print("\nThey are gone.")
    else:
        print(f"\nNo statement writes {tables}, or uses {objects}.")

    problems = _clean_up(session, card)
    if problems:
        print("\nreset finished with problems: " + "; ".join(problems))
        sys.exit(1)
    _print_next_steps()


def _topic_list(text: str) -> list[str]:
    """`--topics a, b,c` as ["a", "b", "c"]."""
    return [t.strip() for t in text.split(",") if t.strip()]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Without options, start the reference labs over: delete the statements that write service_error_rate, "
            "service_health, remediation_decisions, ticket_verdicts, ticket_triage, ticket_backlog, ticket_decisions, "
            "cve_findings, critical_cves or patch_decisions, or use a lab agent, tool or connection; drop the agents, "
            "the tool and the connection; delete every decision in remediation_decisions, ticket_decisions and "
            "patch_decisions with a tombstone, and empty the other seven topics. The source topics, ops-sim and its "
            "state are left alone. With --use-case, --topics or --prefix, start your own work over instead: no "
            "statement is deleted and no agent dropped, so stop your statements first."
        ),
        epilog="Your SQL stays in your workspace: click Run to start a statement again.",
    )
    parser.add_argument("--creds", help="Path to the credential card (default: resolved from credentials.env)")
    parser.add_argument(
        "--use-case",
        choices=tuple(USE_CASES),
        help=(
            "Delete this use case's decisions with a tombstone per key (for web-gateway and payments, their own keys "
            "in remediation_decisions), so progress takes them back out. Every other use case's decisions stay. "
            "Combines with --topics and --prefix."
        ),
    )
    parser.add_argument(
        "--topics",
        type=_topic_list,
        metavar="A,B,C",
        help=(
            "Empty these topics, records only. Refuses the input topics, progress, hackathon_ready, internal topics "
            "and the decision tables (use --use-case for those)."
        ),
    )
    parser.add_argument(
        "--prefix",
        metavar="P",
        help="Empty every topic whose name starts with P (a plain prefix, no glob). The same refusals as --topics.",
    )
    args = parser.parse_args(argv)

    root = get_project_root()
    card_path = resolve_card(args.creds, root)
    card = {k: v or "" for k, v in dotenv_values(card_path).items()}
    print(f"Using credential card: {card_path.relative_to(root) if card_path.is_relative_to(root) else card_path}")
    scoped = args.use_case is not None or args.topics is not None or args.prefix is not None
    # Checked on the card just loaded, so --creds counts, and before anything connects (D-079).
    if not scoped and is_shared_env(card):
        sys.exit(SHARED_ENV_REFUSAL)
    if scoped:
        _scoped_reset(card, args.use_case, args.topics, args.prefix)
    else:
        _reset_every_use_case(card)


if __name__ == "__main__":
    main()
