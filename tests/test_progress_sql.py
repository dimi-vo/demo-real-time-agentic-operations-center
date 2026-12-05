"""The progress INSERT (D-076) must keep the contract it shares with its table, with what ops-sim
writes to answer_key and with the four decision tables.

The platform team's Terraform runs sql/insert_progress.sql in every environment, into the table
of sql/sink_progress.sql. Flink SQL can't run offline, so these tests read the two files: the
INSERT writes the table's columns in order, each count the sum of its own column; its service
names are the ones ops-sim writes; the anomalies are counted once, by their first record; the two
metric services' tables are read as one, through one UNION ALL (D-091); an incident takes its
earliest overlapping window, on the labs' 10-second windows, and a ticket or
a finding its own id's decision; each false-alarm list is what its decision table can hold that
does something, and every expected action is one that table can hold. Each anomaly's CASE
expressions run, with a small evaluator of the SQL they use, on every kind of decision: one
correct or one wrong answer, nothing without a decision, and a FAILED patch is wrong.
"""

import itertools
import operator
import re
from pathlib import Path

import pytest

from opsgen import engine, findings, tickets
from opsgen.finding_templates import DISMISS, PATCH
from opsgen.services import metric_service_names
from opsgen.ticket_templates import ACTIONS as TICKET_ACTIONS

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"

INSERT_FILE = "insert_progress.sql"
TABLE_FILE = "sink_progress.sql"
# Spec decision 10: the key, then the four counts. No missed column and no updated_at.
PROGRESS_COLUMNS = ("service_name", "anomalies", "correct", "wrong_action", "false_alarms")
# Each decision table, the lab INSERT that writes it, and the use case it answers, one table per
# use case (D-091): the two metric services' incidents (D-072), checkout's tickets (D-073) and the
# critical findings (D-070).
WRITERS = {
    "web_gateway_decisions": ("05_insert_web_gateway_decisions.sql",),
    "payments_decisions": ("05_insert_payments_decisions.sql",),
    "checkout_decisions": ("11_insert_checkout_decisions.sql",),
    "code_security_decisions": ("09_insert_code_security_decisions.sql",),
}
DECISION_TABLES = tuple(WRITERS)
# The metric services' two tables, read as one through the metric_decisions CTE (spec decision 6).
METRIC_CTE = "metric_decisions"
METRIC_TABLES = ("web_gateway_decisions", "payments_decisions")
# What each false-alarm branch of scored reads, in order, and the decision tables behind it.
FALSE_ALARM_SOURCES = {
    METRIC_CTE: METRIC_TABLES,
    "`checkout_decisions`": ("checkout_decisions",),
    "`code_security_decisions`": ("code_security_decisions",),
}
# The two answers that do nothing, so never a false alarm: OBSERVE is the right answer to the
# detector's own false alarm (D-032). An agent's INVALID_CHECK_<AGENT>_OUTPUT is a failed call or an
# answer its INSERT can't use (D-093), never listed either.
NO_ACTION = ("OBSERVE", DISMISS)
# What a team's own INSERT might write, outside every agent's answers (D-093): wrong, like an
# invalid value.
ANY_OTHER_WORD = "MAYBE"


def read(name: str) -> str:
    """A sql/ file by its name, which is unique across sql/ and its service folders (or by a glob
    that matches one, as `*_create_table_<table>.sql` does a table's DDL)."""
    (path,) = SQL.rglob(name)
    return path.read_text()


def _norm(text: str) -> str:
    return " ".join(text.split())


def _statement() -> str:
    """The INSERT as Terraform runs it, from its first line, without the -- comments inside it."""
    text = read(INSERT_FILE)
    return re.sub(r"--[^\n]*", "", text[text.index("INSERT INTO") :])


def _depths(text: str) -> list[int]:
    """Each character's parenthesis depth, or -1 inside a quoted string."""
    depths, depth, quoted = [], 0, False
    for ch in text:
        if ch == "'":
            quoted = not quoted
        elif not quoted:
            depth += (ch == "(") - (ch == ")")
        depths.append(-1 if quoted else depth)
    return depths


def _split(text: str, separator: str) -> list[str]:
    """`text` split at each match of `separator` outside parentheses and strings."""
    depths = _depths(text)
    parts, start = [], 0
    for m in re.finditer(separator, text):
        if depths[m.start()] == 0:
            parts.append(text[start : m.start()].strip())
            start = m.end()
    return [*parts, text[start:].strip()]


def _cte(name: str) -> str:
    """The body of one CTE of the INSERT, inside its parentheses."""
    sql = _statement()
    opening = re.search(rf"\b{name} AS \(", sql).end() - 1
    depth = 0
    for j in range(opening, len(sql)):
        depth += (sql[j] == "(") - (sql[j] == ")")
        if depth == 0:
            return sql[opening + 1 : j].strip()
    raise AssertionError(f"unbalanced CTE {name}")


def _branches() -> list[str]:
    """The SELECTs of the scored CTE, in order: incidents, tickets and findings (one row per
    anomaly), then the false alarms of metric_decisions (the two metric tables), checkout_decisions
    and code_security_decisions (one row per decision)."""
    return _split(_cte("scored"), r"\bUNION ALL\b")


def _items(select: str) -> list[str]:
    """A SELECT's values, without their aliases."""
    listed = _split(select[select.index("SELECT") + len("SELECT") :], r"\bFROM\b")[0]
    return [re.sub(r"\s+AS\s+`?\w+`?$", "", item) for item in _split(listed, ",")]


def _aliases(select: str) -> list[str]:
    listed = _split(select[select.index("SELECT") + len("SELECT") :], r"\bFROM\b")[0]
    return [re.search(r"(\w+)`?$", item).group(1) for item in _split(listed, ",")]


def _final_select() -> str:
    return re.search(r"^SELECT\b.*", _statement(), re.MULTILINE | re.DOTALL).group(0)


def _quoted(text: str) -> list[str]:
    return re.findall(r"'([^']*)'", text)


def _actions_written(insert_file: str) -> set[str]:
    """The actions a lab INSERT can write besides its agent's invalid value: the list its parsed
    `action` is checked against (D-092)."""
    sql = read(insert_file)
    allowed = re.search(r"`action` IN \(([^)]*)\)", sql[sql.index("INSERT INTO") :])
    return set(_quoted(allowed.group(1)))


def _invalid_written(insert_file: str) -> str:
    """What a lab INSERT writes for a failed call or an answer it can't use: its agent's
    INVALID_CHECK_<AGENT>_OUTPUT (D-093)."""
    sql = read(insert_file)
    [value] = re.findall(r"ELSE '(INVALID\w*)'", sql[sql.index("INSERT INTO") :])
    return value


def _can_hold(*tables: str) -> set[str]:
    return set().union(*(_actions_written(f) for table in tables for f in WRITERS[table]))


def _invalid_values(*tables: str) -> set[str]:
    return {_invalid_written(f) for table in tables for f in WRITERS[table]}


# --- the table and the columns ------------------------------------------------------------


def test_the_insert_writes_progress_with_its_columns_in_order():
    assert read(INSERT_FILE)[read(INSERT_FILE).index("INSERT INTO") :].startswith("INSERT INTO `progress`\nWITH\n")
    assert tuple(re.findall(r"^\s+`(\w+)`", read(TABLE_FILE), re.MULTILINE)) == PROGRESS_COLUMNS
    assert tuple(_aliases(_final_select())) == PROGRESS_COLUMNS
    assert _norm(_final_select()).endswith("FROM scored GROUP BY `service_name`;")


def test_each_count_is_the_sum_of_its_own_column_of_the_scored_rows():
    """All four counts are INT, so a swapped pair would type-check: the order is what matters."""
    scored = _aliases(_branches()[0])
    assert scored == ["service_name", "anomaly", "correct", "wrong", "false_alarm"]
    sums = [re.fullmatch(r"SUM\((\w+)\)", item).group(1) for item in _items(_final_select())[1:]]
    assert sums == scored[1:]
    for branch in _branches():
        assert len(_items(branch)) == len(PROGRESS_COLUMNS)


def test_the_table_is_an_upsert_table_keyed_by_service_name_with_int_counts():
    ddl = read(TABLE_FILE)
    assert "CREATE TABLE IF NOT EXISTS `progress` (" in ddl
    assert "`service_name` STRING NOT NULL" in ddl
    for column in PROGRESS_COLUMNS[1:]:
        # SUM over the INSERT's 0s and 1s in a GROUP BY: INT, never null.
        assert f"`{column}` INT NOT NULL" in ddl
    assert "PRIMARY KEY (`service_name`) NOT ENFORCED\n)\nDISTRIBUTED BY (`service_name`) INTO 1 BUCKETS" in ddl
    options = re.findall(r"^  ('[\w.-]+' = '[^']*')", ddl, re.MULTILINE)
    assert options == [
        "'changelog.mode' = 'upsert'",
        "'kafka.cleanup-policy' = 'delete'",
        "'kafka.consumer.isolation-level' = 'read-uncommitted'",
        "'kafka.retention.time' = '24 h'",
        "'scan.startup.mode' = 'earliest-offset'",
        "'value.fields-include' = 'all'",
        "'value.format' = 'avro-registry'",
    ]
    assert "WATERMARK" not in ddl


# --- what it reads -------------------------------------------------------------------------


def test_the_service_names_are_the_ones_ops_sim_writes():
    """The four rows of progress are answer_key's four service names (D-076): web-gateway and
    payments for an incident, checkout for a ticket, code-security for a finding."""
    with_incidents = {engine.DEPLOY_CLOCK_SERVICE, *itertools.chain(*engine.CANDIDATES.values())}
    assert with_incidents == set(metric_service_names())
    incidents, ticket_rows, finding_rows, _, ticket_alarms, finding_alarms = _branches()
    assert re.search(r"WHERE a\.`service_name` IN \(([^)]*)\)$", incidents)
    assert _quoted(re.search(r"IN \(([^)]*)\)$", incidents).group(1)) == metric_service_names()
    assert ticket_rows.endswith(f"WHERE a.`service_name` = '{tickets.SERVICE}'")
    assert finding_rows.endswith(f"WHERE a.`service_name` = '{findings.SERVICE}'")
    assert _items(ticket_alarms)[0] == f"'{tickets.SERVICE}'"
    assert f"a.`service_name` = '{tickets.SERVICE}'" in ticket_alarms
    assert _items(finding_alarms)[0] == f"'{findings.SERVICE}'"
    assert f"a.`service_name` = '{findings.SERVICE}'" in finding_alarms
    assert (tickets.SERVICE, findings.SERVICE) == ("checkout", "code-security")


def test_the_anomalies_are_counted_once_by_their_first_record():
    """An incident has a second record when it ends (D-065); a ticket or a finding has one."""
    anomalies = _norm(_cte("anomalies"))
    assert anomalies.startswith("SELECT `trace_id`, `service_name`, `expected_action`, `started_at`, `deadline`")
    assert anomalies.endswith("FROM `answer_key` WHERE `ended_at` IS NULL")
    assert _statement().count("`answer_key`") == 1  # every branch reads the CTE
    for branch in _branches()[:3]:
        assert "FROM anomalies a" in branch
        assert _items(branch)[1] == "1"


def test_it_counts_everything_the_topics_hold_with_no_offset_hint():
    """Like lab 6.1, it relies on the tables' own earliest-offset default."""
    assert "/*+" not in _statement()
    for ddl in ("source_answer_key.sql", *(f"*_create_table_{table}.sql" for table in DECISION_TABLES)):
        assert "'scan.startup.mode' = 'earliest-offset'" in read(ddl), ddl


def test_it_joins_on_no_time_attribute():
    """Regular joins, never an interval join or a window (D-076): it reads no event_time, the
    watermarked column of answer_key, checkout_decisions and code_security_decisions."""
    sql = _statement()
    assert "`event_time`" not in sql
    for word in ("FOR SYSTEM_TIME", "BETWEEN", "TUMBLE", "HOP", "SESSION", "CUMULATE", "MATCH_RECOGNIZE"):
        assert word not in sql


# --- matching --------------------------------------------------------------------------------


def _overlap() -> str:
    """Spec decision 12: the window [window_end - 10 s, window_end) overlaps [started_at, deadline)."""
    return (
        f"d.`window_end` > a.`started_at` AND d.`window_end` - INTERVAL '{engine.WINDOW_SECONDS}' SECOND < a.`deadline`"
    )


def test_the_two_metric_tables_are_read_as_one_through_one_union_all():
    """Spec decision 6 (D-091): web_gateway_decisions and payments_decisions, one per use case, in
    one shape, read through one UNION ALL that both metric legs take, the incidents and the false
    alarms, so the scoring stays in one place. Their keys, (window_end, service_name), can't
    collide: each table holds one service. No leg reads either table on its own."""
    selects = [_norm(s) for s in _split(_cte(METRIC_CTE), r"\bUNION ALL\b")]
    assert selects == [f"SELECT `window_end`, `service_name`, `action` FROM `{t}`" for t in METRIC_TABLES]
    sql = _statement()
    assert re.findall(rf"\b{METRIC_CTE}\b", sql) == [METRIC_CTE] * 3  # defined once, read by the two legs
    assert f"JOIN {METRIC_CTE} d ON" in _norm(_cte("incident_decisions"))
    assert f"FROM {METRIC_CTE} d WHERE" in _norm(_branches()[3])
    for table in METRIC_TABLES:
        assert sql.count(f"`{table}`") == 1, table


def test_an_incident_takes_the_earliest_window_that_overlaps_it():
    decisions = _norm(_cte("incident_decisions"))
    assert decisions.startswith("SELECT `service_name`, `trace_id`, `action` FROM ( SELECT")
    assert (
        "ROW_NUMBER() OVER (PARTITION BY a.`service_name`, a.`trace_id` ORDER BY d.`window_end` ASC) AS rn" in decisions
    )
    join = f"FROM anomalies a JOIN {METRIC_CTE} d ON d.`service_name` = a.`service_name`"
    assert f"{join} AND {_overlap()}" in decisions
    assert decisions.endswith(") WHERE rn = 1")
    assert (
        "LEFT JOIN incident_decisions i ON i.`service_name` = a.`service_name` AND i.`trace_id` = a.`trace_id`"
        in _norm(_branches()[0])
    )


def test_the_10_seconds_are_the_labs_window_and_the_false_alarms_use_the_same_overlap():
    """Hard-coded, as the header says. The same test in the false alarms makes every metric
    decision either a match or a false alarm candidate, never both."""
    for lab in ("02_insert_service_error_rate.sql", "02_insert_service_health.sql"):
        assert f"DESCRIPTOR(event_time), INTERVAL '{engine.WINDOW_SECONDS}' SECOND))" in read(lab)
    unmatched = "NOT EXISTS ( SELECT 1 FROM anomalies a WHERE a.`service_name` = d.`service_name`"
    assert f"{unmatched} AND {_overlap()} )" in _norm(_branches()[3])
    assert _statement().count(f"INTERVAL '{engine.WINDOW_SECONDS}' SECOND") == 2


def test_a_ticket_and_a_finding_match_their_own_id_with_no_time_condition():
    _, ticket_rows, finding_rows, _, ticket_alarms, finding_alarms = (_norm(b) for b in _branches())
    assert "FROM anomalies a LEFT JOIN `checkout_decisions` t ON t.`ticket_id` = a.`trace_id` WHERE" in ticket_rows
    assert (
        "FROM anomalies a LEFT JOIN `code_security_decisions` p ON p.`finding_id` = a.`trace_id` WHERE" in finding_rows
    )
    assert "AND a.`trace_id` = t.`ticket_id` )" in ticket_alarms
    assert "AND a.`trace_id` = p.`finding_id` )" in finding_alarms


# --- the actions -------------------------------------------------------------------------------


def _false_alarm_actions(branch: str) -> set[str]:
    match = re.search(r"WHERE \w\.`action` (?:IN \(([^)]*)\)|= ('[^']*'))", branch)
    return set(_quoted(match.group(1) or match.group(2)))


@pytest.mark.parametrize("source", FALSE_ALARM_SOURCES)
def test_each_false_alarm_list_is_what_its_tables_can_hold_that_does_something(source):
    tables = FALSE_ALARM_SOURCES[source]
    branch = _branches()[3 + list(FALSE_ALARM_SOURCES).index(source)]
    assert f"FROM {source}" in branch and "NOT EXISTS" in branch
    assert _items(branch)[1:] == ["0", "0", "0", "1"]
    listed = _false_alarm_actions(branch)
    assert listed == _can_hold(*tables) - set(NO_ACTION)
    assert not listed & _invalid_values(*tables)


@pytest.mark.parametrize("table", DECISION_TABLES)
def test_each_tables_action_comment_names_what_its_writer_can_write(table):
    """The table's DDL names the vocabulary its INSERT writes, its agent's invalid value included
    (D-093), in its action column's comment."""
    comment = re.search(r"`action` STRING NOT NULL COMMENT '([^']*)'", read(f"*_create_table_{table}.sql")).group(1)
    assert set(re.findall(r"\b[A-Z][A-Z_]{2,}\b", comment)) == _can_hold(table) | _invalid_values(table)


def test_every_expected_action_is_one_its_table_can_hold_and_all_but_dismiss_do_something():
    """Otherwise an anomaly could never be correct. Whatever answer_key expects, DISMISS aside,
    acts, so the same decision with no anomaly is a false alarm."""
    payments_types = [t for t, services in engine.CANDIDATES.items() if "payments" in services]
    expected = {
        "web_gateway_decisions": {engine.EXPECTED_ACTION[engine.BAD_DEPLOY_ERRORS]},
        "payments_decisions": {engine.EXPECTED_ACTION[t] for t in payments_types},
        "checkout_decisions": set(TICKET_ACTIONS),
        "code_security_decisions": {PATCH, DISMISS},
    }
    assert set(expected) == set(DECISION_TABLES)
    for table, actions in expected.items():
        assert actions <= _can_hold(table), table
        [source] = [s for s, tables in FALSE_ALARM_SOURCES.items() if table in tables]
        branch = _branches()[3 + list(FALSE_ALARM_SOURCES).index(source)]
        assert actions - {DISMISS} <= _false_alarm_actions(branch), table


# --- the scores, run ----------------------------------------------------------------------------

_SQL_TOKEN = re.compile(
    r"\s*(?:(?P<string>'(?:[^']|'')*')|(?P<column>\w+\.`\w+`)|(?P<number>\d+)|(?P<symbol><>|[=(),])|(?P<word>\w+))"
)


class _Expression:
    """One SQL expression's value in SQL's three values (None is null), with the columns it reads
    in `env` (a.`expected_action`, p.`patch_status`, ...). Just the SQL of the scored rows: CASE,
    OR, AND, = and <>, and COALESCE."""

    def __init__(self, text: str, env: dict[str, object]):
        self.tokens, self.pos, self.env, text = [], 0, env, text.strip()
        position = 0
        while position < len(text):
            token = _SQL_TOKEN.match(text, position)
            assert token, f"SQL this evaluator cannot read: {text[position:]!r}"
            self.tokens.append((token.lastgroup, token[token.lastgroup]))
            position = token.end()

    def value(self) -> object:
        value = self.disjunction()
        assert self.pos == len(self.tokens), self.tokens[self.pos :]
        return value

    def at(self, word: str) -> bool:
        return self.pos < len(self.tokens) and self.tokens[self.pos][1].upper() == word

    def take(self, word: str | None = None) -> tuple[str, str]:
        kind, text = self.tokens[self.pos]
        assert word is None or text.upper() == word, (text, word)
        self.pos += 1
        return kind, text

    def disjunction(self) -> object:
        """True wins, then null."""
        value = self.conjunction()
        while self.at("OR"):
            self.take()
            both = (value, self.conjunction())
            value = True if True in both else None if None in both else False
        return value

    def conjunction(self) -> object:
        """False wins, then null."""
        value = self.comparison()
        while self.at("AND"):
            self.take()
            both = (value, self.comparison())
            value = False if False in both else None if None in both else True
        return value

    def comparison(self) -> object:
        left = self.operand()
        for symbol, compare in (("=", operator.eq), ("<>", operator.ne)):
            if self.at(symbol):
                self.take()
                right = self.operand()
                return None if left is None or right is None else compare(left, right)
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
        assert text.upper() == "COALESCE", text
        self.take("(")
        args = [self.disjunction()]
        while self.at(","):
            self.take()
            args.append(self.disjunction())
        self.take(")")
        return next((arg for arg in args if arg is not None), None)

    def case(self) -> object:
        chosen = []
        while self.at("WHEN"):
            self.take()
            when = self.disjunction()
            self.take("THEN")
            then = self.disjunction()
            if when is True:
                chosen.append(then)
        if self.at("ELSE"):
            self.take()
            chosen.append(self.disjunction())
        self.take("END")
        return chosen[0] if chosen else None


# Each anomaly branch, by its position in scored, and the alias of the decision it joins.
ANOMALY_BRANCHES = {"incident": (0, "i"), "ticket": (1, "t"), "finding": (2, "p")}


def _decisions():
    """(kind, expected action, decision action, patch_status) for every kind of decision each
    anomaly can get, a missing one (None) included."""
    for expected in sorted(set(engine.EXPECTED_ACTION.values())):
        for action in (
            None,
            *sorted(_can_hold(*METRIC_TABLES)),
            *sorted(_invalid_values(*METRIC_TABLES)),
            ANY_OTHER_WORD,
        ):
            yield "incident", expected, action, None
    for expected in TICKET_ACTIONS:
        for action in (None, *TICKET_ACTIONS, *_invalid_values("checkout_decisions"), ANY_OTHER_WORD):
            yield "ticket", expected, action, None
    for expected in (PATCH, DISMISS):
        invalid = _invalid_written(*WRITERS["code_security_decisions"])
        for action, status in (
            (None, None),
            (PATCH, "PATCHED"),
            (PATCH, "FAILED"),
            (DISMISS, "N/A"),
            (invalid, "N/A"),
            (ANY_OTHER_WORD, "N/A"),
        ):
            yield "finding", expected, action, status


@pytest.mark.parametrize(("kind", "expected", "action", "patch_status"), list(_decisions()))
def test_an_anomaly_counts_once_and_its_decision_once_correct_or_wrong(kind, expected, action, patch_status):
    """Spec decision 11: correct is the expected action, and for a PATCH a patch that did not
    fail; wrong is any other answer, an agent's invalid value (D-093) or any other word, OBSERVE
    and a FAILED patch included; a missing decision counts in anomalies only, since a comparison
    with null is null."""
    position, alias = ANOMALY_BRANCHES[kind]
    env = {"a.`expected_action`": expected, f"{alias}.`action`": action, f"{alias}.`patch_status`": patch_status}
    scores = [_Expression(item, env).value() for item in _items(_branches()[position])[1:]]
    correct = action == expected and patch_status != "FAILED"
    assert scores == [1, int(correct), int(action is not None and not correct), 0]


@pytest.mark.parametrize("expected", [PATCH, DISMISS])
def test_a_failed_patch_is_wrong_whatever_was_expected(expected):
    """The patch agent was unreachable: nothing was patched, whatever was expected."""
    env = {"a.`expected_action`": expected, "p.`action`": PATCH, "p.`patch_status`": "FAILED"}
    _, correct, wrong, _ = (_Expression(item, env).value() for item in _items(_branches()[2])[1:])
    assert (correct, wrong) == (0, 1)


# --- the headers -------------------------------------------------------------------------------


def _header(name: str, statement_start: str) -> str:
    """A sql/ file's leading comment as one line of prose, without its -- marks."""
    text = read(name)
    return _norm(re.sub(r"^--", "", text[: text.index(statement_start)], flags=re.MULTILINE))


def test_the_table_header_says_what_it_counts_and_what_it_does_not():
    header = _header(TABLE_FILE, "CREATE TABLE")
    for phrase in (
        "D-076",
        "anomalies: the anomalies in answer_key",
        "correct: anomalies whose decision has the expected action",
        "wrong_action: anomalies whose decision has another action",
        "false_alarms: decisions that match no anomaly and do something",
        "No missed column.",
        "No updated_at column either.",
        "An upsert table, keyed by service_name",
        "'value.fields-include' = 'all' keeps service_name in the value",
        "Delete cleanup (not compaction)",
        "Terraform owns the INSERT, and `uv run reset` never touches it or this table",
    ):
        assert phrase in header, phrase


def test_the_insert_header_explains_its_joins_its_window_and_what_to_check_live():
    header = _header(INSERT_FILE, "INSERT INTO")
    for phrase in (
        "D-076",
        "Regular joins, not interval joins.",
        "the earliest window, by window_end, that overlaps [started_at, deadline)",
        "The 10 s is the window size of labs 2.2 and 2.5",
        "event time, never wall-clock time",
        "Not checked live: run EXPLAIN on it.",
    ):
        assert phrase in header, phrase
