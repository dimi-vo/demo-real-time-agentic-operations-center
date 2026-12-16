"""`uv run evaluate` — developer tool (not part of the walkthrough) that compares the
pipeline's output against the generator's ground truth, `answer_key`.

The ground truth for both halves is `answer_key` (D-076), which data-gen writes, read once: its
web-gateway and payments records are the incidents the detection and decision halves score
against, and its checkout records the truly HIGH tickets the ticket half scores against. It
replaced `service_incidents` (D-046) and `ticket_answer_key` (D-068). It has findings too, but
`evaluate` has no CVE half.

Detection half (Phase 3): reads `service_health` and `service_error_rate` (lab 2.2,
web-gateway, D-067) over Kafka (no Flink statement, no cost), compares them with the
incidents, and prints:

- pipeline checks per service: rows, duplicate or missing windows, warm-up rows;
- per incident: whether and when it was detected (window number after onset), with
  which status and direction, and anything else that fired;
- per service: false positives per hour outside incidents, and the fresh-start noise
  in the first 5 minutes; for information, web-gateway's breaches with no bad release (D-102),
  which are neither.

Decision half (Phase 4): if `web_gateway_decisions` and `payments_decisions`, the two lab 4.3
agents' tables, one per use case (D-091), have rows (the platform team's create-statements
creates the tables, so they exist from the start and stay empty until the agent INSERTs run),
it also reads them, together, and prints:

- per agent: how many decisions, how many carry a valid action;
- per incident: the recommended action against the expected one, with the target;
- coverage: agent calls against anomalous rows, each answered by its table's agent with the
  trigger its 4.3 INSERT works out (D-072);
- false alarms: acting decisions on windows outside every incident, as `progress` counts them
  (D-102).

Ticket half (D-068, D-089): if `support_tickets` and `answer_key` have rows (data-gen writes
both), it also reads `ticket_verdicts` (lab 5.1, one classifier per SLA lane),
`ticket_triage` and `ticket_backlog` (lab 5.2's router) and `checkout_decisions` (lab 5.3), and
prints a "Tickets" section for the tickets created in the scored range:

- per lane, P1 and non-P1 (both lab 5.1, the non-P1 one on the P2 and P3 tickets): true
  severity by verdict, with INVALID and never-classified counts. A ticket is really HIGH when `answer_key` has a
  record for it and really LOW when it has none (D-076), so an answer key with no checkout record
  in range is no error: every ticket is LOW. The non-P1 lane also reports its outages caught,
  the really-HIGH P2 and P3 tickets called HIGH;
- response: for really-HIGH tickets classified HIGH, at any priority, answered or not and the
  expected action or not; answers to really-LOW tickets (unexpected) and to tickets with no HIGH
  verdict (routing errors);
- routing: tickets with more than one verdict, records in the wrong queue (LOW in
  `ticket_triage`, HIGH or INVALID in `ticket_backlog`), and verdicts in neither queue 2 minutes
  after they were written, with a hint naming the router;
- the median ticket → verdict time per lane, and verdict → action, from the records' Kafka
  timestamps;
- acceptance: each classifier right on at least 95 % of its lane's tickets, the non-P1 lane
  catching at least 95 % of its outages, the responder right on at least 95 % of its answers, and
  no routing problem; NO_DATA for a lane with no ticket in range, and for outages caught with no
  really-HIGH P2 or P3.

Missed anomalies: the metric halves, then the ticket half, end with the anomalies in range not
answered with the expected action (`scripts/evaluation/missed.py`): each incident or really-HIGH
ticket at the first step that went wrong (no rows, detection, decision; classification,
response), as expected against received, with the evidence: each window's numbers against its
bound, or the agent's input and reason (`--details` adds its raw_response). With no metric
decision read, only the detection step is judged.

`--use-case web-gateway|payments|checkout` scores one use case alone, named as in `reset
--use-case`: web-gateway reads `service_error_rate` and `web_gateway_decisions`, payments
`service_health` and `payments_decisions`, checkout only the ticket tables, and each of the
first two scores its own service's incidents and rows. Without it, all three are scored.

Each use case has its own decisions table (D-073, D-091), so the metric decision half reads only
the 4.3 agents' answers and the ticket half only the responder's: neither has to sort out the
other's rows. The two metric tables have one shape, and each row names its service, so the
decision half reads them as one list of rows. Every decisions table is an upsert table (D-076),
read as Flink reads it: the latest value per key (the metric ones by window and service,
`checkout_decisions` by ticket), with the keys `uv run reset` tombstoned dropped. So a window or
a ticket has one decision at most, and an INSERT started again without a reset has overwritten
its first answers rather than added more. A missing or empty ticket table gets a hint naming
what fills it. Each half runs without the other's tables: with no metric rows, the tickets set
the scored range by the same rule (the last `--minutes`, ending 100 s before the newest).

Offline: `--dump FILE` saves the rows it read as JSONL; `--rows FILE` evaluates such a
file without connecting (so a run can be shared and re-scored without credentials).
`--dump-error-rate` / `--error-rate-rows` do the same for `service_error_rate`,
`--dump-decisions` / `--decision-rows` for the metric decisions, `--dump-answer-key` /
`--answer-key-rows` for `answer_key` (every record, for both halves), and `--dump-tickets` /
`--ticket-rows`, `--dump-verdicts` / `--verdict-rows`, `--dump-triage` / `--triage-rows`,
`--dump-backlog` / `--backlog-rows` and `--dump-checkout-decisions` / `--checkout-decision-rows` for
the five ticket tables (each also has a `--…-topic` override, `answer_key` too). The metric
decisions' `--decisions-topic` and `--decision-rows` each take a comma-separated list, read as one
list of rows, and `--dump-decisions` writes every table's rows to one file. A dump of a
decision table holds its rows after upsert semantics, so reading it back needs no keys. `--rows`
or `--ticket-rows` means offline: nothing is read over Kafka. Offline, either needs
`--answer-key-rows`: there is no other ground truth. Either detection table may be missing (the
other is scored alone); with neither and no tickets, there is nothing to score. Records read
over Kafka carry their Kafka timestamp (`kafka_timestamp`), and a dump keeps it. Definitions are
in `scripts/evaluation/detection.py` (D-021), `scripts/evaluation/decisions.py` (D-032) and
`scripts/evaluation/tickets.py` (D-068, D-073, D-089).
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from itertools import groupby
from pathlib import Path

from rich.console import Console
from rich.markup import escape
from rich.table import Table

from scripts.common.paths import get_project_root
from scripts.common.topic_reader import epoch_seconds, jsonable
from scripts.evaluation.decisions import (
    INVALID,
    VALID_ACTION_TARGET,
    DecisionReport,
    DecisionRow,
    score_decisions,
)
from scripts.evaluation.detection import (
    DETECT_WITHIN_WINDOWS,
    DETECTED,
    FRESH_START_SECONDS,
    LATE,
    MISSED,
    NO_DATA,
    UNLOGGED_TAIL_SECONDS,
    DetectionReport,
    HealthRow,
    default_range,
    incidents_from_records,
    merge_rows,
    rescale_confidence,
    score,
)
from scripts.evaluation.missed import NO_ROWS, Miss, metric_misses, ticket_misses
from scripts.evaluation.tickets import (
    CHECKOUT_DECISIONS,
    CLASSIFIER_TARGET,
    CLASSIFY_GRACE_SECONDS,
    FAIL,
    HIGH,
    LOW,
    OUTAGES_CAUGHT_TARGET,
    RESPONDER_TARGET,
    ROUTE_GRACE_SECONDS,
    TICKET_BACKLOG,
    TICKET_TRIAGE,
    TICKET_VERDICTS,
    LaneReport,
    Ticket,
    TicketDecision,
    TicketReport,
    TicketTables,
    Verdict,
    answer_keys_from_records,
    score_tickets,
)
from scripts.evaluation.tickets import default_range as ticket_default_range

SERVICE_HEALTH = "service_health"
SERVICE_ERROR_RATE = "service_error_rate"
# The metric agents' decisions, one table per use case (D-091), read together as one.
METRIC_DECISIONS = ("web_gateway_decisions", "payments_decisions")
# The use cases `--use-case` scores alone, named as in `reset --use-case`: each metric one is its
# service, its detection table and its decisions table; checkout is the ticket half.
# Code-security has no half.
METRIC_USE_CASES = {
    "web-gateway": (SERVICE_ERROR_RATE, "web_gateway_decisions"),
    "payments": (SERVICE_HEALTH, "payments_decisions"),
}
# Each decisions table's service, which the table doesn't write: it holds that service alone (D-098).
DECISIONS_SERVICE = {table: service for service, (_, table) in METRIC_USE_CASES.items()}
# service_error_rate holds web-gateway alone and doesn't write it either (D-099).
ERROR_RATE_SERVICE = "web-gateway"
CHECKOUT = "checkout"
USE_CASES = (*METRIC_USE_CASES, CHECKOUT)
ANSWER_KEY = "answer_key"  # D-076: the ground truth for both halves
SUPPORT_TICKETS = "support_tickets"
DATA_GEN = "Run data-gen"
# The lab files that fill the ticket tables (D-089): one classifier INSERT per lane writes
# ticket_verdicts, and the router's statement set splits it into ticket_triage and ticket_backlog.
P1_LANE_INSERT = "sql/checkout/04_insert_ticket_verdicts_p1.sql"
NON_P1_LANE_INSERT = "sql/checkout/05_insert_ticket_verdicts_non_p1.sql"
FILL_TICKET_VERDICTS = f"Run the INSERTs in {P1_LANE_INSERT} (P1 lane) and {NON_P1_LANE_INSERT} (non-P1 lane)"
FILL_TICKET_QUEUES = "Run the statement set in sql/checkout/08_insert_ticket_triage_and_backlog.sql"
FILL_CHECKOUT_DECISIONS = "Run the INSERT in sql/checkout/11_insert_checkout_decisions.sql"
FP_TARGET_PER_HOUR = 1.0
FRESH_START_TARGET = 1

console = Console()


def _t(epoch: float | None) -> str:
    if epoch is None:
        return "-"
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%H:%M:%S")


def _dt(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _parse_args(argv):
    p = argparse.ArgumentParser(prog="evaluate", description=__doc__.split("\n\n")[0])
    p.add_argument("--minutes", type=float, default=60.0, help="length of the scored range (default: 60)")
    p.add_argument("--from", dest="range_from", help="range start, ISO-8601 UTC (overrides --minutes)")
    p.add_argument("--to", dest="range_to", help="range end, ISO-8601 UTC (default: 100 s before the newest row)")
    p.add_argument("--topic", default=SERVICE_HEALTH, help="table to score (default: service_health)")
    p.add_argument("--creds", help="credential card (default: the active card)")
    p.add_argument(
        "--use-case",
        choices=USE_CASES,
        help="score one use case alone: read only its tables, and list only its anomalies (default: all three)",
    )
    # One answer key for both halves (D-076): the incidents and the truly HIGH tickets.
    p.add_argument(
        "--answer-key-topic",
        default=ANSWER_KEY,
        help=f"the ground truth: incidents and truly HIGH tickets (default: {ANSWER_KEY})",
    )
    p.add_argument(
        "--answer-key-rows",
        help=f"score against this JSONL dump of {ANSWER_KEY} instead of reading Kafka (needed offline)",
    )
    p.add_argument("--dump-answer-key", help=f"also write the {ANSWER_KEY} records read to this JSONL file")
    p.add_argument("--dump", help="also write the rows read to this JSONL file")
    p.add_argument("--rows", help="evaluate this JSONL dump instead of reading Kafka")
    p.add_argument(
        "--error-rate-topic",
        default=SERVICE_ERROR_RATE,
        help=f"lab 2.2's table, scored next to --topic (default: {SERVICE_ERROR_RATE})",
    )
    p.add_argument("--error-rate-rows", help="score this JSONL dump of the error-rate table instead of reading Kafka")
    p.add_argument("--dump-error-rate", help="also write the error-rate rows read to this JSONL file")
    # The metric decision half's tables, one per use case (D-091), read as one list of rows; the
    # responder's decisions are a ticket table (D-073).
    p.add_argument(
        "--decisions-topic",
        type=_topic_list,
        default=list(METRIC_DECISIONS),
        metavar="A,B",
        help=f"the metric agents' tables of decisions, comma-separated (default: {','.join(METRIC_DECISIONS)})",
    )
    p.add_argument(
        "--decision-rows",
        type=_topic_list,
        metavar="FILE,FILE",
        help="score these JSONL dumps of metric decisions, comma-separated, instead of reading Kafka",
    )
    p.add_argument(
        "--dump-decisions",
        help="also write the metric decisions to this JSONL file: every table's rows after upsert semantics "
        "(the latest value per key, tombstoned keys left out, D-076)",
    )
    p.add_argument("--no-decisions", action="store_true", help="skip the metric decision half")
    # The responder's table is an upsert table (D-076): its dump holds its rows, not every record read.
    upserted = "rows after upsert semantics (the latest value per key, tombstoned keys left out, D-076)"
    for name, topic, rows, dump, kept in (
        ("tickets", SUPPORT_TICKETS, "--ticket-rows", "--dump-tickets", "records read"),
        ("verdicts", TICKET_VERDICTS, "--verdict-rows", "--dump-verdicts", "records read"),
        ("triage", TICKET_TRIAGE, "--triage-rows", "--dump-triage", "records read"),
        ("backlog", TICKET_BACKLOG, "--backlog-rows", "--dump-backlog", "records read"),
        ("checkout-decisions", CHECKOUT_DECISIONS, "--checkout-decision-rows", "--dump-checkout-decisions", upserted),
    ):
        p.add_argument(f"--{name}-topic", default=topic, help=f"ticket table (default: {topic})")
        p.add_argument(rows, help=f"score this JSONL dump of {topic} instead of reading Kafka")
        p.add_argument(dump, help=f"also write the {topic} {kept} to this JSONL file")
    p.add_argument(
        "--details",
        action="store_true",
        help="list every false positive, fresh-start anomaly, breach with no bad release and false alarm, and "
        "every wrong verdict and wrong ticket action",
    )
    p.add_argument(
        "--rescale",
        metavar="FROM:TO",
        help="offline tuning aid: re-derive statuses as if confidencePercentage were TO instead of FROM",
    )
    return p.parse_args(argv)


def _topic_list(text: str) -> list[str]:
    """`a, b,c` as ["a", "b", "c"]: the metric decisions' topics or dumps."""
    return [t.strip() for t in text.split(",") if t.strip()]


def _read_jsonl(path: str) -> list[dict]:
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def _dump(records: list[dict], path: str) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with Path(path).open("w", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r) + "\n")
    console.print(f"Wrote {len(records)} rows to {path}")


def _read_table(topic: str, creds, root: Path, upsert: bool = False) -> list[dict] | None:
    """Read a table over Kafka. None when it doesn't exist yet.

    With `upsert`, the table is an upsert table, one of the decision tables (D-076), and what
    comes back is its rows as Flink reads them: the latest value per key, and no row for a key
    whose latest record is a tombstone (`latest_per_key`). Each row keeps the Kafka timestamp of
    the record that wrote it."""
    from scripts.common.credentials import load_card
    from scripts.common.topic_reader import TopicNotFound, latest_per_key, read_topic

    _, card = load_card(creds, root)
    with console.status(f"Reading {topic} …"):
        try:
            # The ticket timings need the Kafka timestamps (D-068); an upsert table needs its keys.
            records = read_topic(card, topic, timestamps=True, keys=upsert)
        except TopicNotFound:
            return None
    if upsert:
        records = latest_per_key(records)
    return [jsonable(r) for r in records]


def _missing(topic: str, insert: str) -> None:
    console.print(
        f"[yellow]`{topic}` doesn't exist yet. Ask your platform team to run `uv run create-statements`, "
        f"then run the INSERT in {insert}.[/yellow]"
    )


def _wants(args, use_case: str) -> bool:
    """Whether this run scores `use_case`: every run does without --use-case."""
    return args.use_case in (None, use_case)


def _offline(args) -> bool:
    """A health dump or a ticket dump: no table is read over Kafka, so no credentials are in play."""
    return bool(args.rows or args.ticket_rows)


def _load_rows(args, root: Path) -> list[dict]:
    """The `service_health` records; none when the table is missing (warned), offline without
    --rows, or with another --use-case than payments."""
    if not _wants(args, "payments"):
        return []
    if args.rows:
        return _read_jsonl(args.rows)
    if _offline(args):
        return []
    records = _read_table(args.topic, args.creds, root)
    if records is None:
        _missing(args.topic, "sql/payments/02_insert_service_health.sql")
        return []
    if args.dump:
        _dump(records, args.dump)
    return records


def _load_error_rate_rows(args, root: Path) -> list[dict]:
    """The `service_error_rate` records (D-067); none when the table is missing (warned),
    offline without --error-rate-rows, or with another --use-case than web-gateway. The table has
    no service_name, since every row is web-gateway's (D-099), so each record, read or dumped,
    gets it here."""
    if not _wants(args, ERROR_RATE_SERVICE):
        return []
    if args.error_rate_rows:
        return [{**r, "service_name": ERROR_RATE_SERVICE} for r in _read_jsonl(args.error_rate_rows)]
    if _offline(args):
        return []
    records = _read_table(args.error_rate_topic, args.creds, root)
    if records is None:
        _missing(args.error_rate_topic, "sql/web-gateway/02_insert_service_error_rate.sql")
        return []
    records = [{**r, "service_name": ERROR_RATE_SERVICE} for r in records]
    if args.dump_error_rate:
        _dump(records, args.dump_error_rate)
    return records


def _load_answer_key(args, root: Path) -> list[dict] | None:
    """Every `answer_key` record (D-076), read once and given to both halves: the metric half
    takes its incidents (`incidents_from_records`), the ticket half its truly HIGH tickets
    (`answer_keys_from_records`). None when the topic doesn't exist; a missing or empty topic is
    warned once here, and leaves the metric half with no incidents and the ticket half skipped.

    Offline it needs --answer-key-rows, whichever half runs: nothing else holds the ground truth."""
    if args.answer_key_rows:
        records = _read_jsonl(args.answer_key_rows)
    elif _offline(args):
        raise SystemExit(
            "Scoring a dump is offline, so it needs --answer-key-rows FILE as well: a dump of "
            f"`{args.answer_key_topic}` made with --dump-answer-key."
        )
    else:
        records = _read_table(args.answer_key_topic, args.creds, root)
        if records is not None and args.dump_answer_key:
            _dump(records, args.dump_answer_key)
    _has_rows(args.answer_key_topic, records, DATA_GEN)
    return records


def _load_decisions(args, root: Path) -> list[dict] | None:
    """The metric decision rows (`web_gateway_decisions` and `payments_decisions` by default, lab
    4.3, D-091), every table's in one list, or None when the decision half doesn't apply. Neither
    table has a service_name, since each holds one service (D-098), so each row read gets its
    table's, and the rows need no telling apart, in the list or in a dump.

    The tables always exist (the platform team's create-statements creates them, D-050), so an
    empty topic means "the agents haven't answered yet" and is treated like a missing one. Each
    is an upsert table (D-076), so it is read as one, and the dump holds those rows, every
    table's in one file: a topic whose every key was tombstoned by a reset has none, and counts
    as empty too."""
    if args.no_decisions or args.use_case == CHECKOUT:
        return None
    if args.decision_rows:
        return [r for path in args.decision_rows for r in _read_jsonl(path)] or None
    if _offline(args):
        return None
    records = [
        {**r, "service_name": DECISIONS_SERVICE[topic]}
        for topic in args.decisions_topic
        for r in _read_table(topic, args.creds, root, upsert=True) or []
    ]
    if records and args.dump_decisions:
        _dump(records, args.dump_decisions)
    return records or None


def _load_ticket_table(
    args, root: Path, topic: str, rows: str | None, dump: str | None, upsert: bool = False
) -> list[dict] | None:
    """One ticket table's records; None when the topic doesn't exist, and [] offline without
    its dump. With `upsert` (`checkout_decisions`, D-076), the table's rows after upsert semantics,
    which its dump holds too."""
    if rows:
        return _read_jsonl(rows)
    if _offline(args):
        return []
    records = _read_table(topic, args.creds, root, upsert=upsert)
    if records is not None and dump:
        _dump(records, dump)
    return records


def _has_rows(topic: str, records: list[dict] | None, fill: str) -> bool:
    """Whether a ticket table has rows; if not, say what fills it."""
    if records is None:
        console.print(
            f"[yellow]`{topic}` doesn't exist yet. Ask your platform team to run `uv run create-statements`, "
            f"then {fill[0].lower()}{fill[1:]}.[/yellow]"
        )
    elif not records:
        console.print(f"[yellow]`{topic}` has no rows yet. {fill} to fill it.[/yellow]")
    return bool(records)


def _load_filed_tickets(args, root: Path) -> list[dict] | None:
    """The `support_tickets` records, what data-gen filed; None when the ticket half can't run
    (warned) or another --use-case is scored."""
    if not _wants(args, CHECKOUT):
        return None
    if _offline(args) and not args.ticket_rows:
        console.print("[dim]No --ticket-rows dump of support_tickets: the ticket half is skipped.[/dim]")
        return None
    tickets = _load_ticket_table(args, root, args.tickets_topic, args.ticket_rows, args.dump_tickets)
    return tickets if _has_rows(args.tickets_topic, tickets, DATA_GEN) else None


def _load_tickets(args, root: Path, filed: list[dict] | None, answer_key: list[dict] | None) -> TicketTables | None:
    """The ticket tables, or None when the ticket half can't run: it needs the filed tickets and
    an answer key with rows. The answer key may hold no checkout record at all: every ticket is
    then LOW (D-076), which is a run to score, not a missing table. `ticket_verdicts`,
    `ticket_triage`, `ticket_backlog` and `checkout_decisions` may be missing or empty (each
    warned): the tickets are then never classified, unrouted or never answered. An environment
    built before D-089 has no `ticket_verdicts` or `ticket_backlog` yet, and gets the
    create-statements hint.
    The verdicts are read before the queues, so a verdict the router has copied is in its queue."""
    if filed is None or not answer_key:
        return None
    verdicts = _load_ticket_table(args, root, args.verdicts_topic, args.verdict_rows, args.dump_verdicts)
    _has_rows(args.verdicts_topic, verdicts, FILL_TICKET_VERDICTS)
    triage = _load_ticket_table(args, root, args.triage_topic, args.triage_rows, args.dump_triage)
    _has_rows(args.triage_topic, triage, FILL_TICKET_QUEUES)
    backlog = _load_ticket_table(args, root, args.backlog_topic, args.backlog_rows, args.dump_backlog)
    _has_rows(args.backlog_topic, backlog, FILL_TICKET_QUEUES)
    decisions = _load_ticket_table(
        args,
        root,
        args.checkout_decisions_topic,
        args.checkout_decision_rows,
        args.dump_checkout_decisions,
        upsert=True,
    )
    _has_rows(args.checkout_decisions_topic, decisions, FILL_CHECKOUT_DECISIONS)
    return TicketTables(
        tickets=[Ticket.from_record(r) for r in filed],
        answer_keys=answer_keys_from_records(answer_key),
        verdicts=[Verdict.from_record(r) for r in verdicts or []],
        triage=[Verdict.from_record(r) for r in triage or []],
        backlog=[Verdict.from_record(r) for r in backlog or []],
        decisions=[TicketDecision.from_record(r) for r in decisions or []],
    )


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    root = get_project_root()
    if args.use_case in METRIC_USE_CASES and args.decisions_topic == list(METRIC_DECISIONS):
        args.decisions_topic = [METRIC_USE_CASES[args.use_case][1]]  # its own decisions table only
    records, error_records = _load_rows(args, root), _load_error_rate_rows(args, root)
    # The answer key is read after the tickets it judges: data-gen writes a HIGH ticket's record on
    # the ticket's own tick, so every ticket read already has its record, and a missing one means
    # LOW (D-076).
    filed = _load_filed_tickets(args, root)
    answer_key = _load_answer_key(args, root)
    tickets = _load_tickets(args, root, filed, answer_key)
    if not records and not error_records and tickets is None:
        raise SystemExit(_nothing_to_score(args))
    rows = merge_rows([HealthRow.from_record(r) for r in records], [HealthRow.from_record(r) for r in error_records])
    rows = [r for r in rows if _wants(args, r.service_name)]  # a metric use case is its service
    if args.rescale and rows:
        base, target = (float(x) for x in args.rescale.split(":"))
        rows = rescale_confidence(rows, base, target)
        console.print(f"[yellow]Statuses re-derived offline for confidence {target} (ran at {base}).[/yellow]")

    # One span for both halves: the metric rows set it, or the tickets in a run without them.
    range_from, range_to = default_range(rows, args.minutes) if rows else ticket_default_range(
        tickets.tickets, args.minutes
    )  # fmt: skip
    if args.range_to:
        range_to = epoch_seconds(args.range_to)
        range_from = range_to - args.minutes * 60.0
    if args.range_from:
        range_from = epoch_seconds(args.range_from)

    if rows:
        incidents = [i for i in incidents_from_records(answer_key or []) if _wants(args, i.service_name)]
        gt_source = args.answer_key_rows or args.answer_key_topic
        report = score(rows, incidents, range_from, range_to)
        tables = ((args.rows or args.topic, records), (args.error_rate_rows or args.error_rate_topic, error_records))
        sources = [s for s, recs in tables if recs]
        _render(report, " + ".join(sources), gt_source, len(incidents), args.details)
    else:
        console.print("\n[dim]No metric rows: the detection and decision halves are skipped.[/dim]")

    if rows:
        decisions = [DecisionRow.from_record(r) for r in _load_decisions(args, root) or []]
        decisions = [d for d in decisions if _wants(args, d.service_name)]
        rep = score_decisions(decisions, rows, incidents, range_from, range_to)
        if rep.read:
            _render_decisions(rep, " + ".join(args.decision_rows or args.decisions_topic), args.details)
        else:
            topics = " or ".join(f"`{t}`" for t in args.decisions_topic)
            console.print(
                f"\n[dim]No decisions from the metric agents in {topics} yet — the decision "
                f"half is skipped. Run the agent INSERTs (sql/*/05_insert_*_decisions.sql) to fill them.[/dim]"
            )
        _render_misses(
            metric_misses(report.incidents, rows, rep if rep.read else None),
            f"{len(report.incidents)} incidents", args.details,
            None if rep.read else "No metric decision read: only the detection step is judged.",
        )  # fmt: skip

    if tickets is not None:
        rep = score_tickets(tickets, range_from, range_to)
        _render_tickets(rep, args.ticket_rows or args.tickets_topic, len(tickets.tickets), args.details)
        really_high = sum(r.truth == HIGH for r in rep.results)
        _render_misses(ticket_misses(rep.results), f"{really_high} really HIGH tickets", args.details)


def _nothing_to_score(args) -> str:
    """Why a run stops before scoring: none of the tables it reads has rows (each one warned)."""
    if args.use_case in METRIC_USE_CASES:
        table = args.error_rate_topic if args.use_case == "web-gateway" else args.topic
        return f"Nothing to score for {args.use_case}: `{table}` has no rows yet."
    if args.use_case == CHECKOUT:
        return f"Nothing to score for checkout: it needs rows in `{args.tickets_topic}` and `{args.answer_key_topic}`."
    return f"Neither `{args.topic}`, `{args.error_rate_topic}` nor `{args.tickets_topic}` has rows yet."


def _render_misses(misses: list[Miss], out_of: str, details: bool, note: str | None = None) -> None:
    """A use case's anomalies not answered with the expected action (`missed.py`), each at the
    step that went wrong: expected against received, then the evidence. Incidents with no rows at
    all are grouped per service, since the numbers can't say more than that."""
    console.print(f"\n[bold]Missed anomalies[/bold]: {len(misses)} of {out_of} not answered with the expected action")
    if note:
        console.print(f"[dim]{note}[/dim]")
    no_rows = [m for m in misses if m.stage == NO_ROWS]
    for service, group in groupby(sorted(no_rows, key=lambda m: m.service_name), key=lambda m: m.service_name):
        ids = [m.anomaly_id for m in group]
        console.print(
            f"  [red]{service}[/red]: {len(ids)} incidents with no {service} row in any of their windows, so nothing "
            f"could detect them ({', '.join(ids)}). Is its detection INSERT running?"
        )
    listed = [m for m in misses if m.stage != NO_ROWS]
    for m in listed if details else listed[:10]:
        console.print(f"  [red]{m.anomaly_id}[/red] {m.service_name} {escape(m.what)} — missed at {m.stage}")
        console.print(f"    expected: {escape(m.expected)}")
        console.print(f"    received: {escape(m.received)}")
        for line in m.evidence:
            console.print(f"      {escape(line)}")
        if details and m.raw:
            console.print(f"      raw: {escape(m.raw.strip())}")
    if not details and (len(listed) > 10 or any(m.raw for m in listed)):
        console.print("  [dim]--details lists them all, each with the agent's raw_response.[/dim]")


def _render(rep: DetectionReport, source: str, gt_source: str, n_incidents: int, details: bool) -> None:
    console.print(
        f"\n[bold]{source}[/bold]: {rep.total_rows} rows, {len(rep.services)} services. "
        f"Scored range: {_dt(rep.range_from)} → {_t(rep.range_to)} "
        f"([dim]ends {UNLOGGED_TAIL_SECONDS:.0f} s before the newest row, "
        f"so no incident still in progress is scored[/dim])"
    )
    console.print(f"Ground truth: {gt_source} ({n_incidents} ended incidents)\n")

    t = Table(title="Pipeline checks", title_justify="left")
    cols = ("service", "rows", "first window", "last window", "warm-up rows", "warm-up later", "duplicates", "gaps")
    for col in cols:
        t.add_column(col, justify="right" if col != "service" else "left")
    for s in rep.services.values():
        t.add_row(
            s.service_name, str(s.rows), _t(s.first_window_end), _t(s.last_window_end),
            f"{s.warmup_rows} (until {_t(s.last_warmup_end)})" if s.warmup_rows else "0",
            _flag(s.warmup_after_fresh_start), _flag(s.duplicates), f"{s.gaps} ({s.missing_windows})",
        )  # fmt: skip
    console.print(t)
    console.print(
        "[dim]warm-up later = WARMING_UP rows after a service's first 5 minutes (expect 0). "
        "Gaps are expected only where data-gen was stopped.[/dim]\n"
    )

    t = Table(title="Incidents (detection)", title_justify="left")
    for col in ("id", "type", "service", "started", "dur", "expected", "result", "window", "evidence", "also"):
        t.add_column(col)
    for r in rep.incidents:
        inc = r.incident
        result = {
            DETECTED: "[green]detected[/green]",
            LATE: "[yellow]late[/yellow]",
            MISSED: "[red]missed[/red]",
            NO_DATA: "[dim]no rows[/dim]",
        }[r.status]
        if r.wrong_direction:
            result += " [red](wrong direction)[/red]"
        evidence = r.detected_row.describe(inc.expected_trigger) if r.detected_row else ""
        also = ", ".join(f"{sig}@{k}{' end' if end else ''}" for k, sig, end in r.other_signals)
        t.add_row(
            inc.incident_id, inc.type, inc.service_name, _t(inc.started_at), f"{inc.ended_at - inc.started_at:.0f}s",
            inc.expected_trigger, result, str(r.first_window or "-"), evidence, also,
        )  # fmt: skip
    console.print(t)
    console.print(
        f"[dim]window = first window carrying the expected trigger, counting the window that contains "
        f"the onset as 1 (target: ≤ {DETECT_WITHIN_WINDOWS}). also = other signals in the "
        f"incident's windows, as SIGNAL@window ('end' = the window holding the return to normal). "
        f"gaps = gaps (missing windows).[/dim]"
    )
    for typ, (ok, total) in sorted(rep.by_type().items()):
        console.print(f"  {typ}: {ok}/{total} detected within {DETECT_WITHIN_WINDOWS} windows")
    console.print()

    t = Table(title="False positives (outside incidents) and fresh-start noise", title_justify="left")
    cols = ("service", "scored h", "false pos.", "per hour", "of which echo", "fresh start", "restart")
    for col in cols:
        t.add_column(col, justify="right" if col != "service" else "left")
    worst_fp, worst_fresh = 0.0, 0
    for s in rep.services.values():
        per_h = s.fp_per_hour
        worst_fp = max(worst_fp, per_h or 0.0)
        worst_fresh = max(worst_fresh, len(s.fresh_start_noise))
        t.add_row(
            s.service_name, f"{s.scored_hours:.2f}", str(len(s.false_positives)),
            "-" if per_h is None else _target(per_h, FP_TARGET_PER_HOUR, "{:.1f}"),
            str(sum(fp.tag == "echo" for fp in s.false_positives)),
            _target(len(s.fresh_start_noise), FRESH_START_TARGET, "{}"),
            str(len(s.restart_artifacts)),
        )  # fmt: skip
    console.print(t)
    console.print(
        f"[dim]echo = within a minute after an incident on that service ended. Fresh start = the first "
        f"{FRESH_START_SECONDS / 60:.0f} minutes after the service's first window in the topic (only "
        f"meaningful if the topic starts at a fresh `reset` + `data-gen`). restart = signals next to a gap in "
        f"the data (data-gen stopped and restarted); not counted as false positives.[/dim]"
    )
    # For information, outside the targets (D-102): the threshold rightly fired on no incident.
    for s in rep.services.values():
        if s.no_bad_release:
            console.print(f"  {s.service_name}: breaches with no bad release: {len(s.no_bad_release)}")
    if any(s.no_bad_release for s in rep.services.values()):
        console.print(
            "[dim]A breach with no bad release = an error-rate window over the threshold outside every incident: "
            "no false positive, since blips never breach, so in practice a network fault, which has no answer_key "
            "record (D-102). OBSERVE is the right answer to it.[/dim]"
        )

    if details:
        for s in rep.services.values():
            groups = (
                ("false positive", s.false_positives),
                ("fresh start", s.fresh_start_noise),
                ("restart", s.restart_artifacts),
                ("no bad release", s.no_bad_release),
            )
            for label, fps in groups:
                for fp in fps:
                    tag = f" ({fp.tag})" if fp.tag and fp.tag != "restart" else ""
                    console.print(
                        f"  {label:14} {s.service_name:12} {_t(fp.row.window_end)} {fp.signal:12} "
                        f"{fp.row.describe(fp.signal)} v{fp.row.version}{tag}"
                    )

    scored = [r for r in rep.incidents if r.status != NO_DATA]
    in_time = sum(r.in_time for r in scored)
    console.print("\n[bold]Acceptance (brief section 11)[/bold]")
    console.print(f"  Detected within {DETECT_WITHIN_WINDOWS} windows: {in_time}/{len(scored)} incidents")
    console.print(f"  False positives: worst service {worst_fp:.1f}/hour (target ≤ {FP_TARGET_PER_HOUR:.0f})")
    console.print(f"  Fresh-start noise: worst service {worst_fresh} in 5 min (target ≤ {FRESH_START_TARGET})")


def _render_decisions(rep: DecisionReport, source: str, details: bool) -> None:
    console.print(
        f"\n[bold]{source}[/bold]: {rep.total_decisions} decisions in the scored range ({rep.read} read in total)\n"
    )
    if not rep.total_decisions:
        console.print("[yellow]No decisions in range. Are both 4.3 INSERTs running?[/yellow]")
        return

    t = Table(title="Agents", title_justify="left")
    for col in ("agent", "decisions", "valid action", "actions"):
        t.add_column(col, justify="right" if col != "agent" else "left")
    for a in sorted(rep.agents.values(), key=lambda a: a.agent_name):
        t.add_row(
            a.agent_name or "[red](none)[/red]", str(a.decisions),
            _target_low(a.valid_share or 0.0, VALID_ACTION_TARGET, "{:.0%}"),
            ", ".join(f"{k} {v}" for k, v in a.actions.most_common()),
        )  # fmt: skip
    console.print(t)
    console.print(
        "[dim]valid action = the parsed action is one the agent is allowed to take "
        "(INVALID is any action but ROLLBACK, INVESTIGATE_UPSTREAM and OBSERVE, such as the null "
        "a lab INSERT writes for a failed call or an answer that did not parse, D-097). "
        "Each table is one agent's: web_gateway_decisions the release agent's, "
        "payments_decisions the health agent's (D-072, D-094). The table keeps one decision per "
        "window, the last written (D-076).[/dim]\n"
    )

    t = Table(title="Incidents (decisions)", title_justify="left")
    for col in ("id", "type", "service", "expected", "recommended", "target", "calls", "later windows"):
        t.add_column(col)
    scored = [i for i in rep.incidents if i.decisions]
    for item in scored:
        inc = item.incident
        d = item.headline
        rec = f"[green]{d.action}[/green]" if item.matched else f"[red]{d.action}[/red]"
        if not item.matched and item.any_matched:
            rec += " [yellow](later)[/yellow]"
        target = {True: "[green]ok[/green]", False: "[red]wrong[/red]", None: "-"}[item.target_ok]
        if d.target:
            target += f" {d.target}"
        later = ", ".join(f"{k} {v}" for k, v in item.actions.most_common() if k != d.action)
        t.add_row(
            inc.incident_id, inc.type, inc.service_name, inc.expected_action, rec, target,
            str(len(item.decisions)), later,
        )  # fmt: skip
    console.print(t)
    console.print(
        "[dim]recommended = the decision on the first window of the incident, the one the "
        "on-call team would act on. (later) = a later window did recommend the expected "
        "action. target = the version for ROLLBACK, against the Previous Version the agent "
        "was given.[/dim]"
    )
    no_decision = [i for i in rep.incidents if not i.decisions]
    if no_decision:
        console.print(
            f"[dim]{len(no_decision)} incidents in range produced no decision: Missed anomalies, below, says "
            f"why for each.[/dim]"
        )

    if rep.bad_targets:
        console.print(f"\n[bold]Targets[/bold]: [red]{len(rep.bad_targets)} wrong[/red]")
        for d in rep.bad_targets[: None if details else 10]:
            console.print(
                f"  {d.service_name:12} {_t(d.window_end)} {d.action:20} target={d.target!r} — {rep.context(d)}"
            )

    cov = rep.coverage
    console.print("\n[bold]Coverage[/bold]")
    console.print(
        f"  Agent calls track anomalies: {cov.decided}/{cov.expected} anomalous rows have a decision "
        f"with the right agent and trigger, out of {cov.total_rows} rows"
    )
    console.print(
        f"    [dim]counted from {_t(cov.counted_from)}, the first health row: the INSERTs read "
        f"their tables from the earliest offset, so anomalies from before the agents were "
        f"created get a decision too. While the agents still work through that replay, the "
        f"ones they have not reached show as missing: run evaluate again once they catch up.[/dim]"
    )
    if cov.in_flight:
        console.print(f"    [dim]{cov.in_flight} anomalous rows are too recent to have a decision yet.[/dim]")
    if cov.missing:
        console.print(f"  [red]Missing decisions: {len(cov.missing)}[/red]")
        for svc, we, agent, trigger in cov.missing if details else cov.missing[:10]:
            console.print(f"    {svc:12} {_t(we)} {agent:14} {trigger}")
    if cov.unexpected:
        console.print(
            f"  [red]Decisions no anomalous row called for (a normal row, or the wrong agent or trigger "
            f"for it): {len(cov.unexpected)}[/red]"
        )

    # Outside every incident (D-102): an acting decision is a false alarm, as progress counts one;
    # OBSERVE is the right answer there. The rest of `outside` is listed as a count.
    def counts(decisions: list[DecisionRow]) -> str:
        return ", ".join(f"{k} {v}" for k, v in Counter(d.action for d in decisions).most_common())

    if rep.false_alarms:
        console.print(
            f"\n  [red]False alarms: {len(rep.false_alarms)}[/red] ({counts(rep.false_alarms)}) — an action on a "
            f"window outside every incident, as progress counts one"
        )
        for d in rep.false_alarms if details else rep.false_alarms[:10]:
            console.print(f"    {d.service_name:12} {_t(d.window_end)} {d.action:20} — {rep.context(d)}")
    alarms = {id(d) for d in rep.false_alarms}
    quiet = [d for d in rep.outside if id(d) not in alarms]
    if quiet:
        console.print(
            f"\n  Other decisions outside the scored incidents: {len(quiet)} "
            f"({counts(quiet)}) — these follow the detector's false positives and web-gateway's breaches "
            f"with no bad release; OBSERVE is the right answer there."
        )

    console.print("\n[bold]Acceptance (brief section 11)[/bold]")
    console.print(
        f"  Valid actions: {_target_low(rep.valid_share or 0.0, VALID_ACTION_TARGET, '{:.0%}')} "
        f"(target ≥ {VALID_ACTION_TARGET:.0%})"
    )
    console.print(f"  Action matches ground truth: {sum(i.matched for i in scored)}/{len(scored)} incidents")


def _render_tickets(rep: TicketReport, source: str, total_read: int, details: bool) -> None:
    p1, non_p1 = rep.p1, rep.non_p1
    console.print(
        f"\n[bold]Tickets[/bold] ({source}): {len(rep.results)} tickets created in the scored range "
        f"{_dt(rep.range_from)} → {_t(rep.range_to)}, {len(p1.results)} P1 and {len(non_p1.results)} P2 or P3 "
        f"({total_read} tickets read in total)\n"
    )
    if not rep.results:
        console.print("[yellow]No tickets in the scored range: the ticket half reports NO_DATA.[/yellow]")
    else:
        _render_lane(p1, "P1 classifier", "P1", P1_LANE_INSERT)
        _render_lane(non_p1, "Non-P1 classifier", "P2 or P3", NON_P1_LANE_INSERT)
        if non_p1.outages:
            console.print(
                f"[bold]Outages caught[/bold] (really HIGH P2 and P3 tickets the non-P1 classifier called HIGH): "
                f"{non_p1.outages_caught}/{len(non_p1.outages)}"
            )
        elif non_p1.results:
            console.print("[bold]Outages caught[/bold]: [dim]no really HIGH P2 or P3 ticket in range (NO_DATA)[/dim]")

        console.print("\n[bold]Response[/bold] (really HIGH tickets classified HIGH, at any priority)")
        console.print(
            f"  {len(rep.to_answer)} to answer: {len(rep.answered)} answered, {rep.right_actions} with the "
            f"expected action, {_flag(rep.invalid_actions)} INVALID"
        )
        console.print(
            f"  Unexpected answers (to really-LOW tickets the classifier called HIGH): {len(rep.unexpected)}"
            f"{_ids(rep.unexpected)}"
        )
        console.print(
            f"  Routing errors (answers to tickets with no HIGH verdict): {_flag(len(rep.routing_errors))}"
            f"{_ids(rep.routing_errors)}"
        )

    def listed(items: list) -> list:
        return items if details else items[:10]

    console.print(f"\n[bold]Routing[/bold] ({TICKET_VERDICTS} → {TICKET_TRIAGE} and {TICKET_BACKLOG})")
    console.print(f"  Duplicate verdicts (tickets with more than one {TICKET_VERDICTS} record): "
                  f"{_flag(len(rep.duplicates))}")  # fmt: skip
    for tid, priority, n in listed(rep.duplicates):
        console.print(f"    {tid} {priority} {n} verdicts")
    console.print(f"  Wrong queue (LOW in {TICKET_TRIAGE}, HIGH or INVALID in {TICKET_BACKLOG}): "
                  f"{_flag(len(rep.wrong_queue))}")  # fmt: skip
    for table, tid, severity in listed(rep.wrong_queue):
        console.print(f"    {table:14} {tid} {severity}")
    console.print(f"  Unrouted verdicts (in neither queue {ROUTE_GRACE_SECONDS / 60:.0f} minutes after they were "
                  f"written): {_flag(len(rep.unrouted))}")  # fmt: skip
    for v in listed(rep.unrouted):
        console.print(f"    {v.ticket_id} {v.priority} {v.severity}")
    if rep.unrouted:
        console.print(f"  [yellow]Is the router running? {FILL_TICKET_QUEUES} to route them.[/yellow]")
    console.print(
        "[dim]A duplicate verdict means a lane's filter leaks, so both classifiers judged the ticket, or an "
        "INSERT ran twice. The router sends HIGH and INVALID to triage and LOW to the backlog. Unrouted is "
        "measured against the newest record read.[/dim]"
    )

    def secs(v: float | None) -> str:
        return "-" if v is None else f"{v:.1f} s"

    console.print(
        f"\n[bold]Timing[/bold] (medians): ticket → verdict {secs(p1.median_to_verdict)} in the P1 lane, "
        f"{secs(non_p1.median_to_verdict)} in the non-P1 lane; verdict → action {secs(rep.median_to_action)}"
    )
    console.print(f"[dim]From the ticket's event_time to the Kafka timestamps of its {TICKET_VERDICTS} record and "
                  f"its {CHECKOUT_DECISIONS} record. Verdict → action takes in the router's hop.[/dim]")  # fmt: skip

    # The really-HIGH tickets classified wrong are missed anomalies, listed at the end with the rest.
    wrong = [r for r in rep.results if r.truth == LOW and not r.classified_right]
    if wrong:
        console.print("\n[bold]Wrong verdicts on really-LOW tickets[/bold] (with the classifier's own words)")
        for r in listed(wrong):
            got = "never classified" if r.verdict is None else r.verdict
            console.print(f"  [red]{r.ticket.ticket_id}[/red] {r.ticket.priority} expected LOW, received {got}: "
                          f"{escape(r.ticket.subject or '-')}")  # fmt: skip
            if r.verdict_record is not None:
                console.print(f"    reason: {escape(r.verdict_record.reason or '-')}")
                if details:
                    console.print(f"    raw: {escape((r.verdict_record.raw_response or '').strip())}")
        if not details:
            console.print("  [dim]--details lists them all, each with the agent's raw_response.[/dim]")

    def status_text(status: str, text: str) -> str:
        """An acceptance line's figure, coloured by its PASS, FAIL or NO_DATA status."""
        if status == NO_DATA:
            return "[dim]NO_DATA[/dim]"
        return f"[red]{text}[/red]" if status == FAIL else f"[green]{text}[/green]"

    def share_line(label: str, status: str, text: str, share: float | None, target: float, none: str) -> None:
        console.print(
            f"  {label}: {status_text(status, text)}"
            + (f" ({share:.0%}, target ≥ {target:.0%})" if share is not None else f" ({none})")
        )

    console.print("\n[bold]Acceptance (D-068, D-089)[/bold]")
    lanes = ((p1, "P1 classifier", "no P1 tickets"), (non_p1, "Non-P1 classifier", "no P2 or P3 tickets"))
    for lane, label, none in lanes:
        share_line(label, lane.status, f"{lane.classified_right}/{len(lane.results)} right", lane.accuracy,
                   CLASSIFIER_TARGET, none)  # fmt: skip
    share_line("Outages caught", non_p1.outages_status, f"{non_p1.outages_caught}/{len(non_p1.outages)}",
               non_p1.outages_caught_share, OUTAGES_CAUGHT_TARGET, "no really HIGH P2 or P3 tickets")  # fmt: skip
    share_line("Responder", rep.responder_status, f"{rep.right_actions}/{len(rep.answered)} answers right",
               rep.responder_accuracy, RESPONDER_TARGET, "no answers")  # fmt: skip
    for label, status, problems in (
        ("Duplicate verdicts", rep.duplicates_status, rep.duplicates),
        ("Wrong queue", rep.wrong_queue_status, rep.wrong_queue),
        ("Unrouted verdicts", rep.unrouted_status, rep.unrouted),
    ):
        console.print(f"  {label}: {status_text(status, str(len(problems)))} (target 0)")


def _render_lane(lane: LaneReport, title: str, priorities: str, insert: str) -> None:
    """One classifier lane's true severity by verdict (D-089)."""
    if not lane.results:
        console.print(f"[yellow]No {priorities} tickets in the scored range: the {title} reports NO_DATA.[/yellow]\n")
        return
    t = Table(title=f"{title}: true severity by verdict", title_justify="left")
    for col in ("true severity", HIGH, LOW, INVALID, "never classified", "right"):
        t.add_column(col, justify="right" if col != "true severity" else "left")
    m = lane.matrix
    for sev in (HIGH, LOW):
        n = sum(v for (truth, _), v in m.items() if truth == sev)
        t.add_row(
            sev, *(str(m[(sev, v)]) for v in (HIGH, LOW)), _flag(m[(sev, INVALID)]), _flag(m[(sev, None)]),
            f"{m[(sev, sev)]}/{n}",
        )  # fmt: skip
    console.print(t)
    console.print(
        f"[dim]verdict = the ticket's {TICKET_VERDICTS} severity. never classified = no {TICKET_VERDICTS} record "
        f"by the end of the range plus {CLASSIFY_GRACE_SECONDS:.0f} s, usually because the INSERT in {insert} "
        f"isn't running. INVALID = any severity but HIGH or LOW, such as the null of a failed call "
        f"(D-097). INVALID and never classified count as wrong.[/dim]\n"
    )


def _ids(decisions: list[TicketDecision]) -> str:
    return f" ({', '.join(d.ticket_id for d in decisions)})" if decisions else ""


def _target_low(value: float, target: float, fmt: str) -> str:
    """Colour a value that should be at or above `target`."""
    text = fmt.format(value)
    return f"[green]{text}[/green]" if value >= target else f"[red]{text}[/red]"


def _flag(n: int) -> str:
    return f"[red]{n}[/red]" if n else "0"


def _target(value: float, target: float, fmt: str) -> str:
    text = fmt.format(value)
    return f"[red]{text}[/red]" if value > target else f"[green]{text}[/green]"


if __name__ == "__main__":
    main()
