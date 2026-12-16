"""`uv run debug-agent --use-case <use case>`: your agent's wrong decisions, each with what the
agent was given, what it answered and what was expected (D-093).

It reads over Kafka with your credential card (`--creds`, default the active card), and only the
platform's topics: the use case's decisions table (web_gateway_decisions, payments_decisions,
checkout_decisions or code_security_decisions), answer_key and, for an anomaly with no decision,
the input topic that carries it (support_tickets for checkout, cve_scans for code-security).
Never a table a team creates, and no Flink statement. It reads uncommitted records, as the dashboard
does (D-063), so it shows a decision as soon as the dashboard does. The decisions table is an upsert
table, read as Flink reads it: the latest value per key, with the keys `uv run reset` tombstoned
dropped (D-076).

It matches decisions to anomalies as the progress statement does (sql/insert_progress.sql, the
score on the dashboard), on the action alone. The anomalies are the use case's answer_key records
without an ended_at.
- web-gateway and payments: an incident's decision is the row on the earliest window that
  overlaps it, window_end > started_at and window_end - 10 s < deadline. A later row on the same
  incident counts nowhere. A row that overlaps no incident expects no action: OBSERVE is right,
  ROLLBACK or INVESTIGATE_UPSTREAM is a false alarm.
- checkout: a ticket's decision is the row with its ticket_id. A ticket with no record is really
  LOW, so any action on it is a false alarm.
- code-security: a finding's decision is the row with its finding_id, right when the action is
  the expected one and its patch did not fail. A finding with no record expects no action: PATCH
  is a false alarm, DISMISS right.

It prints the newest `--limit` records (10) of the last `--minutes` (60), oldest first. By
default only the wrong ones: ❌ wrong (an invalid value included), 🚨 false alarm, and ❔ no
decision, an anomaly that started more than 2 minutes ago and has none. `--all` adds ✅ right and
counts nowhere (a heavy minus sign). `--correct`, `--wrong` and `--false-alarm` print only ✅, ❌
or 🚨 records instead, any of them together; with `--all` they are an error. Each record shows the
agent's input (agent_input), its response exactly as it came (raw_response) and the expected
answer: the one JSON object the lab's agent should have written, by its contract (D-092), with the
expected action, a placeholder reason, and for a ROLLBACK the input's previous_version as target.
A count per icon ends the output.

Each record is a panel bordered in its icon's colour and titled with its header, its three parts
side by side, JSON indented and highlighted. A response in a ```json fence prints as JSON too,
the fence stripped as the INSERT strips it; one that still isn't exactly one JSON object prints as
it came, so a sentence around the object stays in sight. On a console narrower than
120 columns the parts stack, one under the other.
"""

from __future__ import annotations

import argparse
import json
import time
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone

from rich import box
from rich.console import Console, Group
from rich.highlighter import JSONHighlighter
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from scripts.common.topic_reader import epoch_seconds, iso, jsonable
from scripts.dashboard.state import METRIC_ACTIONS, RESPONDER_ACTIONS, SECURITY_ACTIONS

ANSWER_KEY = "answer_key"
# The window size of labs 2.2 and 2.5, which the progress statement writes into its overlap test by
# hand; a test keeps the two in step.
WINDOW_SECONDS = 10.0
# How long an anomaly waits for its decision before it shows as ❔ (D-093).
NO_DECISION_AFTER_SECONDS = 120.0

# Counts nowhere is a heavy minus sign, written as its code point so no linter takes it for a hyphen.
WRONG, FALSE_ALARM, NO_DECISION, RIGHT, NOWHERE = "❌", "🚨", "❔", "✅", "\u2796"
DEFAULT_ICONS = (WRONG, FALSE_ALARM, NO_DECISION)  # `--all` adds RIGHT and NOWHERE
ICON_WORDS = {
    WRONG: "wrong",
    FALSE_ALARM: "false alarm",
    NO_DECISION: "no decision",
    RIGHT: "right",
    NOWHERE: "counts nowhere",
}
ICON_ORDER = (WRONG, FALSE_ALARM, NO_DECISION, RIGHT, NOWHERE)
# The border of a record's panel, by icon.
ICON_STYLE = {WRONG: "red", FALSE_ALARM: "yellow", NO_DECISION: "magenta", RIGHT: "green", NOWHERE: "bright_black"}
# Below this console width a record's three parts stack instead of standing side by side.
SIDE_BY_SIDE_WIDTH = 120


@dataclass(frozen=True)
class UseCase:
    """One use case as this tool knows it: its decisions table, its agent's allowed answers, the
    actions progress counts as a false alarm on a row that matches no anomaly, and, for checkout
    and code-security, the id a row and an anomaly share and the input topic that carries it."""

    name: str
    table: str
    insert: str
    allowed: tuple[str, ...]
    acting: tuple[str, ...]
    # A row that matches no anomaly: the answer it expects (None: it expects no decision at all)
    # and why, for its Expected line.
    no_anomaly_action: str | None
    no_anomaly_why: str
    id_field: str | None = None  # None for a metric use case: its rows are windows
    input_topic: str | None = None
    item: str = ""  # what the header calls a ticket's or a finding's time: "ticket at", "finding at"
    input_label: str | None = None  # what a ❔'s input is


def _metric(name: str, insert: str) -> UseCase:
    # web-gateway's decisions INSERT is 07 since D-102 added the log-windows table and INSERT at
    # 03 and 04; payments' is still 05. The file holds the "-- If a decision looks wrong" line.
    return UseCase(
        name=name,
        table=f"{name.replace('-', '_')}_decisions",
        insert=insert,
        allowed=METRIC_ACTIONS[name],
        acting=("ROLLBACK", "INVESTIGATE_UPSTREAM"),
        no_anomaly_action="OBSERVE",
        no_anomaly_why="no incident overlaps this window",
    )


USE_CASES = {
    "web-gateway": _metric("web-gateway", "sql/web-gateway/07_insert_web_gateway_decisions.sql"),
    "payments": _metric("payments", "sql/payments/05_insert_payments_decisions.sql"),
    "checkout": UseCase(
        name="checkout",
        table="checkout_decisions",
        insert="sql/checkout/11_insert_checkout_decisions.sql",
        allowed=RESPONDER_ACTIONS,
        acting=("ROLLBACK", "SCALE_OUT", "INVESTIGATE_UPSTREAM"),
        no_anomaly_action=None,
        no_anomaly_why="the ticket is really LOW, so it should never have reached the responder",
        id_field="ticket_id",
        input_topic="support_tickets",
        item="ticket",
        input_label="the ticket in support_tickets",
    ),
    "code-security": UseCase(
        name="code-security",
        table="code_security_decisions",
        insert="sql/code-security/09_insert_code_security_decisions.sql",
        allowed=SECURITY_ACTIONS,
        acting=("PATCH",),
        no_anomaly_action="DISMISS",
        no_anomaly_why="not a critical finding's first report",
        id_field="finding_id",
        input_topic="cve_scans",
        item="finding",
        input_label="the report in cve_scans",
    ),
}


@dataclass
class Entry:
    """One record to show: a decision row, an anomaly, or both, under its icon. `at` is the
    decision's window_end or event_time, or the anomaly's started_at for ❔. `expected` is the
    anomaly's expected action, None when the row matches no anomaly. `answered_at` is, for one that
    counts nowhere, the window of the decision that answered the incident."""

    icon: str
    at: float | None
    decision: dict | None = None
    anomaly: dict | None = None
    expected: str | None = None
    answered_at: float | None = None


# ---------------------------------------------------------------------------------------------
# Matching (spec decision 6, copied from sql/insert_progress.sql)
# ---------------------------------------------------------------------------------------------


def anomalies(answer_key: Iterable[dict], use_case: str) -> list[dict]:
    """The use case's anomalies: its answer_key records with no ended_at. An incident's end record
    repeats its trace_id, and is left out."""
    return [r for r in answer_key if r.get("service_name") == use_case and r.get("ended_at") is None]


def _overlaps(decision: dict, anomaly: dict) -> bool:
    """Whether a metric row's window overlaps an incident: window_end > started_at and
    window_end - 10 s < deadline. The rows and the anomalies are one use case's already, so no
    service is compared: the decisions tables have no service_name (D-098). A missing time
    overlaps nothing, as a comparison with NULL is never true in SQL."""
    end = epoch_seconds(decision.get("window_end"))
    start = epoch_seconds(anomaly.get("started_at"))
    deadline = epoch_seconds(anomaly.get("deadline"))
    if end is None or start is None or deadline is None:
        return False
    return end > start and end - WINDOW_SECONDS < deadline


def _unmatched(uc: UseCase, decision: dict, at: float | None) -> Entry:
    """A row that matches no anomaly: an acting decision is a false alarm, a value outside the
    agent's answers is wrong (progress counts it nowhere, but the output is broken), and anything
    else, OBSERVE or DISMISS, is right."""
    action = decision.get("action")
    icon = FALSE_ALARM if action in uc.acting else WRONG if action not in uc.allowed else RIGHT
    return Entry(icon, at, decision=decision)


def _waiting(anomaly: dict, now: float) -> Entry | None:
    """An anomaly with no decision: ❔ once it started more than 2 minutes before now, else
    nothing yet."""
    start = epoch_seconds(anomaly.get("started_at"))
    if start is None or start >= now - NO_DECISION_AFTER_SECONDS:
        return None
    return Entry(NO_DECISION, start, anomaly=anomaly, expected=anomaly.get("expected_action"))


def match(use_case: str, decisions: Iterable[dict], answer_key: Iterable[dict], now: float) -> list[Entry]:
    """Every decision row and every anomaly of the use case as entries, matched as progress
    matches them. `decisions` are the table's rows (after upsert semantics), `answer_key` its
    records, `now` epoch seconds. Unordered; `select` picks and sorts."""
    uc = USE_CASES[use_case]
    rows, todo = list(decisions), anomalies(answer_key, use_case)
    return _match_metric(uc, rows, todo, now) if uc.id_field is None else _match_items(uc, rows, todo, now)


def _match_metric(uc: UseCase, rows: list[dict], todo: list[dict], now: float) -> list[Entry]:
    entries: list[Entry] = []
    answered: dict[int, float | None] = {}  # id(anomaly) -> its decision's window_end
    chosen: set[int] = set()  # id(row) of every row that is an incident's decision
    for a in todo:
        overlapping = [d for d in rows if _overlaps(d, a)]
        if not overlapping:
            if (entry := _waiting(a, now)) is not None:
                entries.append(entry)
            continue
        d = min(overlapping, key=lambda r: epoch_seconds(r["window_end"]))
        at = epoch_seconds(d["window_end"])
        answered[id(a)] = at
        chosen.add(id(d))
        icon = RIGHT if d.get("action") == a.get("expected_action") else WRONG
        entries.append(Entry(icon, at, decision=d, anomaly=a, expected=a.get("expected_action")))
    for d in rows:
        if id(d) in chosen:
            continue
        at = epoch_seconds(d.get("window_end"))
        earlier = next((a for a in todo if _overlaps(d, a)), None)
        if earlier is not None:  # a later window on an incident already answered
            entries.append(Entry(NOWHERE, at, decision=d, anomaly=earlier, answered_at=answered[id(earlier)]))
        else:
            entries.append(_unmatched(uc, d, at))
    return entries


def _match_items(uc: UseCase, rows: list[dict], todo: list[dict], now: float) -> list[Entry]:
    """Checkout and code-security: a row and an anomaly match on the item's id, with no time
    condition."""
    entries: list[Entry] = []
    by_id: dict[str, list[dict]] = {}
    for d in rows:
        by_id.setdefault(d.get(uc.id_field), []).append(d)
    for a in todo:
        expected = a.get("expected_action")
        found = by_id.get(a.get("trace_id"), [])
        if not found and (entry := _waiting(a, now)) is not None:
            entries.append(entry)
        for d in found:
            right = d.get("action") == expected and not _patch_failed(d)
            at = epoch_seconds(d.get("event_time"))
            entries.append(Entry(RIGHT if right else WRONG, at, decision=d, anomaly=a, expected=expected))
    ids = {a.get("trace_id") for a in todo}
    entries += [_unmatched(uc, d, epoch_seconds(d.get("event_time"))) for d in rows if d.get(uc.id_field) not in ids]
    return entries


# ---------------------------------------------------------------------------------------------
# Selection (spec decision 8)
# ---------------------------------------------------------------------------------------------


def in_range(entries: Iterable[Entry], now: float, minutes: float) -> list[Entry]:
    """The entries of the last `minutes`, by their time."""
    since = now - minutes * 60.0
    return [e for e in entries if e.at is not None and e.at >= since]


def chosen_icons(show_all: bool = False, correct: bool = False, wrong: bool = False,
                 false_alarm: bool = False) -> tuple[str, ...]:  # fmt: skip
    """The icons to print, in the legend's order: the ones `--correct`, `--wrong` and
    `--false-alarm` pick, any of them together; without them, every icon with `--all`, else the
    wrong ones."""
    picked = {RIGHT: correct, WRONG: wrong, FALSE_ALARM: false_alarm}
    if any(picked.values()):
        return tuple(i for i in ICON_ORDER if picked.get(i))
    return ICON_ORDER if show_all else DEFAULT_ICONS


def select(entries: Iterable[Entry], now: float, minutes: float = 60.0, limit: int = 10,
           icons: tuple[str, ...] = DEFAULT_ICONS) -> list[Entry]:  # fmt: skip
    """The entries to print: of the last `minutes`, those with one of `icons` (`chosen_icons`),
    the newest `limit`, oldest first."""
    shown = sorted((e for e in in_range(entries, now, minutes) if e.icon in icons), key=lambda e: e.at)
    return shown[-limit:] if limit > 0 else []


def counts(entries: Iterable[Entry], now: float, minutes: float = 60.0) -> Counter:
    """How many entries of the last `minutes` carry each icon, shown or not."""
    return Counter(e.icon for e in in_range(entries, now, minutes))


# ---------------------------------------------------------------------------------------------
# Formatting (spec decision 9): a record's three parts, its input, its agent's response and the
# expected answer, each a JSON value or a text
# ---------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Part:
    """One of a record's three parts: its title, an optional note under it, and its body, a JSON
    value to pretty-print (`is_json`) or a text to print as it is."""

    title: str
    body: object
    is_json: bool = False
    note: str | None = None


def _hms(epoch: float | None) -> str:
    return "-" if epoch is None else datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%H:%M:%S")


def _json_or_text(title: str, text: str) -> Part:
    """`text` as JSON when it is exactly one JSON object once its ```json fence is stripped, as
    the INSERT strips it (two REPLACEs, whitespace around the object allowed); as it is otherwise,
    so a sentence around the object, which the INSERT can't parse either, stays in sight."""
    try:
        value = json.loads(text.replace("```json", "").replace("```", ""))
    except (TypeError, ValueError):
        return Part(title, text)
    return Part(title, value, True) if isinstance(value, dict) else Part(title, text)


def header(entry: Entry, uc: UseCase) -> str:
    """The record's first line: its icon, its name, the use case, its time and the decision as
    written. A metric row that matches no incident has no anomaly id."""
    d, a = entry.decision or {}, entry.anomaly or {}
    if uc.id_field is not None:
        ident = d.get(uc.id_field) or a.get("trace_id")
        when = f"{uc.item} at {_hms(entry.at)}"
    else:
        ident = a.get("trace_id")
        when = f"window ends {_hms(entry.at)}" if entry.decision is not None else f"started {_hms(entry.at)}"
    if entry.decision is None:
        decided = "no decision"
    else:
        action = d.get("action")  # null for a failed call or an answer that did not parse (D-097)
        decided = f"decided {'null' if action is None else action or '(blank)'}"
        if d.get("action") == "PATCH":
            decided += f" · commit {d['commit_sha']}" if d.get("commit_sha") else " · no commit"
    return f"{entry.icon} " + " · ".join(p for p in (ident, uc.name, when, decided) if p)


# The placeholders of the expected answer, worded as in the agents' contract comments (D-092).
REASON = "<one or two sentences>"
TARGET = "<previous_version from the input>"
PATCH_REPLY = {
    "summary": "<what was patched>",
    "commit": "<7 hex digits>",
    "started_at": "<UTC, ms, Z>",
    "finished_at": "<UTC, ms, Z>",
    "error": None,
}
OUTPUT_FORMAT = "one JSON object, written on one line, and nothing else"


def _previous_version(agent_input: str | None) -> str:
    """The input's previous_version, the target a ROLLBACK copies; a placeholder when the input
    is missing, isn't a JSON object or has none."""
    try:
        value = json.loads(agent_input).get("previous_version")
    except (TypeError, ValueError, AttributeError):
        value = None
    return value if isinstance(value, str) and value else TARGET


def expected_answer(uc: UseCase, action: str, agent_input: str | None = None) -> dict:
    """The JSON object the lab's agent should have answered, keys in its contract's order (D-092):
    the metric agents' action, target and reason, the responder's action and reason, the security
    agent's action, reason and patch."""
    if uc.name == "checkout":
        return {"action": action, "reason": REASON}
    if uc.name == "code-security":
        return {"action": action, "reason": REASON, "patch": dict(PATCH_REPLY) if action == "PATCH" else None}
    return {"action": action, "target": _previous_version(agent_input) if action == "ROLLBACK" else None,
            "reason": REASON}  # fmt: skip


def input_part(entry: Entry, uc: UseCase, input_record: dict | None = None) -> Part:
    """What the agent was given: the decision's agent_input; for a ❔, the ticket or the scan
    report `input_record` holds (the input topic's record), or an incident's answer_key record."""
    d = entry.decision
    if d is not None:
        if d.get("agent_input") is None:
            return Part("Input", "no input recorded")
        return _json_or_text("Input", d["agent_input"])
    a = entry.anomaly or {}
    if uc.input_topic is None:
        incident = {k: a.get(k) for k in ("anomaly_type", "started_at", "deadline")}
        for k in ("started_at", "deadline"):
            incident[k] = iso(epoch_seconds(incident[k]))
        return Part("Input", incident, True, "the incident in answer_key")
    if input_record is None:
        return Part("Input", f"no {uc.input_topic} record for {a.get('trace_id')}")
    return Part("Input", jsonable(input_record), True, uc.input_label)


def response_part(entry: Entry) -> Part:
    """What the agent answered: raw_response, pretty-printed when it is exactly one JSON object
    once its ```json fence is stripped, exactly as it came otherwise."""
    title = "Your agent's response"
    if entry.decision is None:
        return Part(title, "no decision written")
    raw = entry.decision.get("raw_response")
    if raw is None:
        return Part(title, "none recorded")
    if raw == "":
        return Part(title, "(empty)")
    return _json_or_text(title, raw)


def expected_part(entry: Entry, uc: UseCase) -> Part:
    """The answer the lab's agent should have written, by its contract, with why in the note when
    it isn't the anomaly's own; a sentence when there is no answer to expect (a later window, a
    ticket that should never have reached the responder)."""
    title, d = "Expected", entry.decision or {}
    if entry.icon == NOWHERE:
        trace, by = (entry.anomaly or {}).get("trace_id"), _hms(entry.answered_at)
        return Part(title, f"nothing more: {trace} was already answered by the window ending {by}")
    action, why = entry.expected, None
    if action is None:
        action, why = uc.no_anomaly_action, uc.no_anomaly_why
        if action is None:
            return Part(title, f"no decision: {why}")
    if d.get("action") == action and _patch_failed(d):
        why = "with the patch agent's reply as patch; this one's patch failed, with no commit back"
    note = "\n".join(n for n in (why, f"{OUTPUT_FORMAT}:") if n)
    return Part(title, expected_answer(uc, action, d.get("agent_input")), True, note)


def _patch_failed(d: dict) -> bool:
    """A PATCH that came back with no commit: the patch failed, which counts as wrong (D-094)."""
    return d.get("action") == "PATCH" and not d.get("commit_sha")


def record_parts(entry: Entry, uc: UseCase, input_record: dict | None = None) -> tuple[Part, Part, Part]:
    """A record's three parts, in the order they print."""
    return input_part(entry, uc, input_record), response_part(entry), expected_part(entry, uc)


def _counts_nowhere(uc: UseCase) -> bool:
    """Whether a record can count nowhere: only on a metric use case, whose later windows can
    overlap an incident already answered."""
    return uc.id_field is None


LEGEND = {
    WRONG: f"{WRONG} wrong",
    FALSE_ALARM: f"{FALSE_ALARM} false alarm (acted, nothing was wrong)",
    NO_DECISION: f"{NO_DECISION} no decision after {NO_DECISION_AFTER_SECONDS / 60:.0f} minutes",
    RIGHT: f"{RIGHT} right",
    NOWHERE: f"{NOWHERE} counts nowhere (incident already answered)",
}


def legend(uc: UseCase, icons: tuple[str, ...]) -> str:
    """The icons printed, in one line; by default, with what `--all` adds."""
    possible = [i for i in ICON_ORDER if i != NOWHERE or _counts_nowhere(uc)]
    text = "   ".join(LEGEND[i] for i in possible if i in icons)
    if icons != DEFAULT_ICONS:
        return text
    return f"{text}   --all adds " + "   ".join(LEGEND[i] for i in possible if i not in icons)


def count_line(uc: UseCase, tally: Counter, minutes: float) -> str:
    icons = ICON_ORDER if _counts_nowhere(uc) else tuple(i for i in ICON_ORDER if i != NOWHERE)
    parts = " · ".join(
        f"{icon} {tally[icon]} {ICON_WORDS[icon]}{'s' if icon == FALSE_ALARM and tally[icon] != 1 else ''}"
        for icon in icons
    )
    return f"Last {minutes:g} minutes: {parts}"


# ---------------------------------------------------------------------------------------------
# Printing and reading
# ---------------------------------------------------------------------------------------------


def make_console(**kwargs) -> Console:
    """No highlighting and no :emoji: codes, so an agent's text prints as it came."""
    return Console(highlight=False, emoji=False, **kwargs)


def _body(part: Part) -> Text:
    """A part's body: JSON indented and highlighted, or the text as it is (a Text, so neither
    markup nor :emoji: codes in an agent's answer are read). Both wrap inside their column."""
    if part.is_json:
        text = JSONHighlighter()(json.dumps(part.body, indent=2, ensure_ascii=False, default=str))
    else:
        text = Text(str(part.body))
    text.overflow = "fold"
    return text


def _cell(part: Part, title: bool) -> Group:
    items = [Text(part.title, style="bold")] if title else []
    if part.note:
        items.append(Text(part.note, style="dim italic"))
    return Group(*items, _body(part))


def render_record(entry: Entry, uc: UseCase, width: int, input_record: dict | None = None) -> Panel:
    """One record as a panel bordered in its icon's colour and titled with its header: its three
    parts side by side, each under its title, or stacked on a console narrower than
    SIDE_BY_SIDE_WIDTH, where the header opens the panel instead (a title would be cut)."""
    parts = record_parts(entry, uc, input_record)
    head = Text(header(entry, uc), style="bold")
    if width >= SIDE_BY_SIDE_WIDTH:
        table = Table(box=box.MINIMAL, expand=True, show_edge=False, padding=(0, 1))
        for part in parts:
            table.add_column(part.title, ratio=1, header_style="bold")
        table.add_row(*(_cell(part, title=False) for part in parts))
        return Panel(table, title=head, title_align="left", border_style=ICON_STYLE[entry.icon])
    stacked = [head]
    for part in parts:
        stacked += [Text(""), _cell(part, title=True)]
    return Panel(Group(*stacked), border_style=ICON_STYLE[entry.icon])


def report(console: Console, use_case: str, entries: list[Entry], now: float, minutes: float, limit: int,
           icons: tuple[str, ...], inputs: dict[str, dict] | None = None) -> None:  # fmt: skip
    """The output: the title and the legend, the selected records, and the count per icon.
    `inputs` holds the input topic's records by id, for the ❔ records."""
    uc = USE_CASES[use_case]
    which = {ICON_ORDER: "all records", DEFAULT_ICONS: "wrong records"}.get(icons)
    which = which or " and ".join(ICON_WORDS[i] for i in icons) + " records"
    console.print(
        f"[bold]{uc.table}[/bold] · last {minutes:g} minutes · {which}, the newest {limit}, oldest first · times UTC"
    )
    console.print(f"[dim]{escape(legend(uc, icons))}[/dim]")
    shown = select(entries, now, minutes, limit, icons)
    for entry in shown:
        record = None
        if entry.decision is None and uc.input_topic is not None:
            record = (inputs or {}).get((entry.anomaly or {}).get("trace_id"))
        console.print(render_record(entry, uc, console.width, record))
    if not shown:
        console.print(f"Nothing to show in the last {minutes:g} minutes.")
    tally = counts(entries, now, minutes)
    console.print(count_line(uc, tally, minutes))
    hidden = sum(tally[i] for i in icons) - len(shown)
    if hidden > 0:
        console.print(f"[dim]{hidden} more not shown: --limit raises the number shown.[/dim]")


def _read(console: Console, card: dict, topic: str, upsert: bool = False) -> list[dict] | None:
    """A topic's records over Kafka, None when it doesn't exist. With `upsert`, a decisions table's
    rows as Flink reads it (`latest_per_key`). Uncommitted records too, as the dashboard reads them
    (D-063): Flink commits about once a minute, and a committed read would lag the dashboard by that
    much. A record from a transaction Flink aborts after a failure is replayed with the same key,
    and the latest wins; one from a statement deleted before it committed stays, as on the dashboard,
    though the progress statement, which reads committed records, never counts it."""
    from scripts.common.topic_reader import TopicNotFound, latest_per_key, read_topic

    with console.status(f"Reading {topic} …"):
        try:
            records = read_topic(card, topic, keys=upsert, isolation="read_uncommitted")
        except TopicNotFound:
            return None
    if upsert:
        records = latest_per_key(records)
    return [jsonable(r) for r in records]


def _need(console: Console, topic: str, records: list[dict] | None, fill: str) -> list[dict]:
    """A platform topic's records; a missing topic stops the run, an empty one is said and read as
    no records."""
    if records is None:
        raise SystemExit(f"`{topic}` doesn't exist yet. Ask your platform team to run `uv run create-statements`.")
    if not records:
        console.print(f"[yellow]`{topic}` has no rows yet. {fill} to fill it.[/yellow]")
    return records


def _parse_args(argv):
    p = argparse.ArgumentParser(prog="debug-agent", description=__doc__.split("\n\n")[0])
    p.add_argument("--use-case", required=True, choices=tuple(USE_CASES), help="the decisions table to read")
    p.add_argument("--all", action="store_true", help="also show the right records and those that count nowhere")
    combines = "combines with the other two of --correct, --wrong and --false-alarm"
    p.add_argument("--correct", action="store_true", help=f"only the ✅ right records; {combines}")
    p.add_argument("--wrong", action="store_true", help=f"only the ❌ wrong records; {combines}")
    p.add_argument("--false-alarm", action="store_true", help=f"only the 🚨 false alarms; {combines}")
    p.add_argument("--limit", type=int, default=10, help="how many records to show, the newest (default: 10)")
    p.add_argument("--minutes", type=float, default=60.0, help="how far back to look (default: 60)")
    p.add_argument("--creds", help="credential card (default: the active card)")
    args = p.parse_args(argv)
    if args.all and (args.correct or args.wrong or args.false_alarm):
        p.error("--all shows every record; leave it out to pick with --correct, --wrong or --false-alarm")
    return args


def main(argv: list[str] | None = None) -> None:
    from scripts.common.credentials import load_card

    args = _parse_args(argv)
    uc = USE_CASES[args.use_case]
    console = make_console()
    _, card = load_card(args.creds)
    decisions = _need(console, uc.table, _read(console, card, uc.table, upsert=True), f"Run the INSERT in {uc.insert}")
    answer_key = _need(console, ANSWER_KEY, _read(console, card, ANSWER_KEY), "Run data-gen")
    now = time.time()
    entries = match(args.use_case, decisions, answer_key, now)
    inputs: dict[str, dict] = {}
    icons = chosen_icons(args.all, args.correct, args.wrong, args.false_alarm)
    shown = select(entries, now, args.minutes, args.limit, icons)
    if uc.input_topic is not None and any(e.decision is None for e in shown):
        inputs = {r.get(uc.id_field): r for r in _read(console, card, uc.input_topic) or []}
    report(console, args.use_case, entries, now, args.minutes, args.limit, icons, inputs)


if __name__ == "__main__":
    main()
