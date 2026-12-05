"""The .avsc copies in schemas/ must not drift from the source-table DDL in sql/.

The DDL files (source_*.sql, in sql/ or a service folder under it) are the single source of
truth for the schemas. This test fails if a column is added/removed/retyped in the DDL without the matching
change to the .avsc copy used by --dry-run and tests. It compares field names and
base types (ignoring nullability, which the DDL leaves implicit).

As registered by Confluent Cloud (checked in Phase 3): TIMESTAMP(3) maps to
`local-timestamp-millis`, and an upsert table's PRIMARY KEY columns are in the key
subject only, not in the value.

cve_scans (D-070) and answer_key, the one answer key for every use case (D-076), copy
support_tickets' options, checked here too.

The two ticket output tables (D-068) have no .avsc (Flink writes them), but they copy
support_tickets' columns and options, so their DDL is checked against it here too, and so is
lab 5.3's checkout_decisions (D-073), which carries the ticket's identifiers and the
responder's decision. So do section 6's three (D-070): cve_findings (D-088) and critical_cves
copy cve_scans, and code_security_decisions carries the finding, the security agent's decision and the
patch agent's answer.

The four decisions tables are upsert tables keyed by their leading columns (D-076). Their
DDL is the append table's with exactly the key added: the primary key, the bucket distributed
by it, the upsert changelog and every column kept in the value. Nothing else changes. The two
section 4 tables, one per use case (D-091), are one table's DDL twice: only the name and the
column comments differ.
"""

import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _sql(name: str) -> str:
    """A sql/ file by its name, which is unique across sql/ and its service folders (or by a glob
    that matches one, as `*_create_table_<table>.sql` does a table's DDL)."""
    (path,) = (ROOT / "sql").rglob(name)
    return path.read_text()


# (DDL, value .avsc, key .avsc or None)
PAIRS = [
    ("sql/source_service_metrics.sql", "schemas/service_metrics.avsc", None),
    ("sql/source_service_deployments.sql", "schemas/service_deployments.avsc", "schemas/service_deployments_key.avsc"),
    ("sql/source_support_tickets.sql", "schemas/support_tickets.avsc", None),  # D-068
    ("sql/source_cve_scans.sql", "schemas/cve_scans.avsc", None),  # D-070
    ("sql/source_answer_key.sql", "schemas/answer_key.avsc", None),  # D-076
]
_PRIMARY_KEY = re.compile(r"PRIMARY KEY \(([^)]*)\)")

# A column line looks like:  `name` TYPE COMMENT '...'   (TYPE may be TIMESTAMP(3))
_COLUMN = re.compile(r"^\s*`(\w+)`\s+([A-Za-z]+(?:\(\d+\))?)")
_SKIP = ("WATERMARK", "PRIMARY", "CONSTRAINT")


def _flink_base_type(flink_type: str) -> str:
    t = flink_type.upper()
    if t == "STRING":
        return "string"
    if t == "INT":
        return "int"
    if t == "DOUBLE":
        return "double"
    if t.startswith("TIMESTAMP"):
        return "local-timestamp-millis"
    raise AssertionError(f"unmapped Flink type {flink_type!r}; extend _flink_base_type")


def _ddl_columns(sql: str) -> dict[str, str]:
    cols: dict[str, str] = {}
    for line in sql.splitlines():
        stripped = line.strip()
        if any(stripped.upper().startswith(k) for k in _SKIP):
            continue
        m = _COLUMN.match(line)
        if m:
            cols[m.group(1)] = _flink_base_type(m.group(2))
    return cols


def _avsc_base_type(field_type) -> str:
    if isinstance(field_type, list):  # nullable union ["null", X]
        members = [m for m in field_type if m != "null"]
        field_type = members[0]
    if isinstance(field_type, dict):
        return field_type.get("logicalType") or field_type["type"]
    return field_type


def _avsc_columns(avsc: dict) -> dict[str, str]:
    return {f["name"]: _avsc_base_type(f["type"]) for f in avsc["fields"]}


def _primary_key(sql: str) -> list[str]:
    m = _PRIMARY_KEY.search(sql)
    return [c.strip().strip("`") for c in m.group(1).split(",")] if m else []


@pytest.mark.parametrize(("sql_path", "avsc_path", "key_path"), PAIRS, ids=[p[1] for p in PAIRS])
def test_avsc_matches_ddl(sql_path, avsc_path, key_path):
    sql = (ROOT / sql_path).read_text()
    ddl = _ddl_columns(sql)
    assert ddl, f"no columns parsed from {sql_path}"
    pk = _primary_key(sql)
    value_cols = {k: v for k, v in ddl.items() if k not in pk}
    avsc = _avsc_columns(json.loads((ROOT / avsc_path).read_text()))
    assert value_cols == avsc, f"{avsc_path} has drifted from {sql_path}.\n  DDL:  {value_cols}\n  AVSC: {avsc}"
    if key_path:
        key = _avsc_columns(json.loads((ROOT / key_path).read_text()))
        assert key == {k: ddl[k] for k in pk}, f"{key_path} has drifted from the PRIMARY KEY in {sql_path}"
    else:
        assert not pk, f"{sql_path} has a PRIMARY KEY but no key .avsc is listed"


def test_ddl_parsed_expected_columns():
    metrics = _ddl_columns((ROOT / "sql/source_service_metrics.sql").read_text())
    assert metrics == {  # D-058: one metrics sample per service per second
        "event_time": "local-timestamp-millis",
        "service_name": "string",
        "traffic_count": "int",
        "latency_ms": "double",
        "error_count": "int",
    }
    deps = _ddl_columns((ROOT / "sql/source_service_deployments.sql").read_text())
    assert deps["service_name"] == "string"
    assert "max_replicas" not in deps  # D-043: no autoscaling ceiling
    assert len(deps) == 10


def test_the_ticket_table_has_the_specs_columns_in_order():
    # D-068, spec decisions 13 and 14.
    tickets = _ddl_columns((ROOT / "sql/source_support_tickets.sql").read_text())
    assert list(tickets.items()) == [
        ("event_time", "local-timestamp-millis"),
        ("ticket_id", "string"),
        ("source", "string"),
        ("service_name", "string"),
        ("priority", "string"),
        ("subject", "string"),
        ("description", "string"),
    ]


def test_the_answer_key_has_the_specs_columns_in_order():
    # D-076, the scoring spec's decision 3: exactly these columns, in this order.
    answer_key = _ddl_columns((ROOT / "sql/source_answer_key.sql").read_text())
    assert list(answer_key.items()) == [
        ("event_time", "local-timestamp-millis"),
        ("trace_id", "string"),
        ("service_name", "string"),
        ("anomaly_type", "string"),
        ("expected_action", "string"),
        ("expected_trigger", "string"),
        ("started_at", "local-timestamp-millis"),
        ("deadline", "local-timestamp-millis"),
        ("ended_at", "local-timestamp-millis"),
    ]


def test_every_answer_key_column_has_a_comment_and_the_header_says_who_reads_it():
    sql = (ROOT / "sql/source_answer_key.sql").read_text()
    body = sql[sql.index("CREATE TABLE") :]
    columns = [ln for ln in body.splitlines() if _COLUMN.match(ln)]
    assert columns and all(" COMMENT '" in ln and ln.count("'") == 2 for ln in columns)
    header = sql[: sql.index("CREATE TABLE")]
    assert "FOR THE PROGRESS STATEMENT, THE WALL AND EVALUATE ONLY; NO LAB AND NO AGENT READS IT" in header
    for column, words in (
        ("service_name", ("web-gateway", "payments", "checkout", "code-security")),
        ("anomaly_type", ("BAD_DEPLOY_ERRORS", "BAD_DEPLOY", "UPSTREAM_DROP", "HIGH_TICKET", "CRITICAL_FINDING")),
        ("expected_action", ("ROLLBACK", "INVESTIGATE_UPSTREAM", "SCALE_OUT", "PATCH", "DISMISS")),
        ("expected_trigger", ("LATENCY_HIGH", "TRAFFIC_LOW", "ERROR_RATE_HIGH", "NULL")),
    ):
        line = re.search(rf"^\s+`{column}` (.+)$", body, re.MULTILINE).group(1)
        for word in words:
            assert word in line, (column, word)


def test_the_cve_table_has_the_specs_columns_in_order():
    # D-070, spec decisions 8 and 9.
    scans = _ddl_columns((ROOT / "sql/source_cve_scans.sql").read_text())
    assert list(scans.items()) == [
        ("event_time", "local-timestamp-millis"),
        ("finding_id", "string"),
        ("repository", "string"),
        ("cve_id", "string"),
        ("package", "string"),
        ("installed_version", "string"),
        ("fixed_version", "string"),
        ("cvss_score", "double"),
        ("finding", "string"),
    ]


@pytest.mark.parametrize("table", ["cve_scans", "answer_key"])
def test_the_cve_and_answer_key_tables_take_support_tickets_options(table):
    # The same WITH options, bucket and 5 s watermark as support_tickets; no key columns. The
    # answer key keeps the options of the three answer keys it replaced (D-076).
    def tail(name):
        sql = _sql(f"source_{name}.sql")
        return sql[sql.index("  WATERMARK") :]

    assert tail(table) == tail("support_tickets")


def test_every_cve_column_has_a_comment():
    sql = (ROOT / "sql/source_cve_scans.sql").read_text()
    columns = [ln for ln in sql.splitlines() if _COLUMN.match(ln)]
    assert columns and all(" COMMENT '" in ln for ln in columns)


# D-076, the scoring spec's decision 5: each decisions table is keyed by its leading columns.
# Confluent Cloud wants the key columns first, so no column moved and no lab changed.
DECISION_KEYS = {
    "web_gateway_decisions": ["window_end", "service_name"],  # one agent per service (D-072)
    "payments_decisions": ["window_end", "service_name"],
    "checkout_decisions": ["event_time", "ticket_id"],
    "code_security_decisions": ["event_time", "finding_id"],
}


def _without_the_key(ddl: str, table: str) -> str:
    """A decisions table's DDL as it was before D-076 made it an upsert table: without the
    primary key, with the bucket undistributed, the append changelog and no
    'value.fields-include'. Each of those four is there exactly once. Any other table comes back
    as it is."""
    if table not in DECISION_KEYS:
        return ddl
    key = ", ".join(f"`{column}`" for column in DECISION_KEYS[table])
    for upsert, append in (
        (f",\n  PRIMARY KEY ({key}) NOT ENFORCED\n)\n", "\n)\n"),
        (f"\nDISTRIBUTED BY ({key}) INTO 1 BUCKETS\n", "\nDISTRIBUTED INTO 1 BUCKETS\n"),
        ("  'changelog.mode' = 'upsert',\n", "  'changelog.mode' = 'append',\n"),
        ("  'value.fields-include' = 'all',\n", ""),
    ):
        assert ddl.count(upsert) == 1, (table, upsert)
        ddl = ddl.replace(upsert, append)
    return ddl


@pytest.mark.parametrize("table", sorted(DECISION_KEYS))
def test_each_decisions_table_is_keyed_by_its_leading_columns(table):
    sql = _sql(f"*_create_table_{table}.sql")
    assert _primary_key(sql) == DECISION_KEYS[table]
    assert list(_ddl_columns(sql))[: len(DECISION_KEYS[table])] == DECISION_KEYS[table]
    # Delete cleanup stays, as on service_deployments: reset-all empties every topic with
    # delete-records, which Kafka rejects on a compact-only topic.
    assert "'kafka.cleanup-policy' = 'delete'" in sql and "compact'" not in sql


SECTION_4_TABLES = ("web_gateway_decisions", "payments_decisions")


@pytest.mark.parametrize("table", SECTION_4_TABLES)
def test_a_section_4_decisions_table_takes_service_healths_options_with_its_key(table):
    # No watermark and no create-time, as before D-076: the options of service_health, the
    # table the health agent reads, plus the key.
    def options(sql):
        return sql[re.search(r"^DISTRIBUTED ", sql, re.MULTILINE).start() :]

    sql = _without_the_key(_sql(f"*_create_table_{table}.sql"), table)
    assert "WATERMARK" not in sql
    assert options(sql) == options((ROOT / "sql/payments/01_create_table_service_health.sql").read_text())


def test_the_two_section_4_decisions_tables_are_one_ddl_but_their_names_and_comments():
    # D-091 split one table in two, schema, key and options unchanged, so the readers that take
    # both, the progress INSERT among them, read one shape.
    def shape(table):
        sql = _sql(f"*_create_table_{table}.sql")
        sql = sql[re.search(r"^CREATE TABLE ", sql, re.MULTILINE).start() :]
        return re.sub(r" COMMENT '(?:[^']|'')*'", "", sql.replace(f"`{table}`", "`table`"))

    assert shape("web_gateway_decisions") == shape("payments_decisions")


TICKET_COLUMNS = [
    ("event_time", "local-timestamp-millis"),
    ("ticket_id", "string"),
    ("source", "string"),
    ("service_name", "string"),
    ("priority", "string"),
    ("subject", "string"),
    ("description", "string"),
]


# D-089: the classifiers write ticket_verdicts, and the router copies each verdict into one of
# the two queues, so the three have one shape.
VERDICT_TABLES = ("ticket_verdicts", "ticket_triage", "ticket_backlog")


@pytest.mark.parametrize("table", VERDICT_TABLES)
def test_the_verdict_tables_carry_the_ticket_then_the_verdict(table):
    # D-068 and D-089 decisions 10 to 12: the ticket as it came in, then the classifier's
    # verdict, so the router and the responder read one table without a join, and a reader can
    # union the three.
    columns = _ddl_columns(_sql(f"*_create_table_{table}.sql"))
    assert list(columns.items()) == [
        *TICKET_COLUMNS,
        ("severity", "string"),
        ("reason", "string"),
        ("raw_response", "string"),
    ]


def test_p1_tickets_is_gone():
    # D-089 decision 3: each classifier reads support_tickets itself. No DDL for it, by any name.
    assert not list((ROOT / "sql").rglob("*p1_tickets.sql"))


@pytest.mark.parametrize("table", [*VERDICT_TABLES, "checkout_decisions"])
def test_the_ticket_output_tables_take_support_tickets_options(table):
    # The same WITH options, bucket and 5 s watermark as support_tickets: append-only and
    # read-uncommitted, so neither the router nor the responder waits about a minute for a commit
    # (D-063), and neither does the wall for a verdict or a ticket decision (D-073). checkout_decisions
    # adds its key (D-076), and nothing else.
    def tail(name):
        sql = _sql(name)
        return sql[sql.index("  WATERMARK") :]

    assert _without_the_key(tail(f"*_create_table_{table}.sql"), table) == tail("source_support_tickets.sql")


# What either classifier lane writes for a failed call or an answer it can't use (D-093).
CLASSIFIER_INVALID_VALUES = (
    "INVALID_CHECK_P1_TICKET_CLASSIFIER_OUTPUT",
    "INVALID_CHECK_NON_P1_TICKET_CLASSIFIER_OUTPUT",
)


@pytest.mark.parametrize(
    ("table", "values"),
    [
        # D-093: each lane's own invalid value
        ("ticket_verdicts", ("HIGH", "LOW", *CLASSIFIER_INVALID_VALUES)),
        ("ticket_triage", ("HIGH", *CLASSIFIER_INVALID_VALUES)),  # the router's other leg takes LOW (D-089)
        ("ticket_backlog", ("LOW",)),
    ],
)
def test_the_verdict_is_never_null_and_names_the_values_its_table_holds(table, values):
    sql = _sql(f"*_create_table_{table}.sql")
    line = re.search(r"^\s+`severity` (.+)$", sql, re.MULTILINE).group(1)
    assert line.startswith("STRING NOT NULL COMMENT ")
    for value in values:
        assert value in line, value


# Section 6 (D-070, spec decisions 10 and 11): lab 6.1 copies the critical findings, lab 6.4
# writes the security agent's decision with what the patch agent answered.
FINDING_COLUMNS = [
    ("event_time", "local-timestamp-millis"),
    ("finding_id", "string"),
    ("repository", "string"),
    ("cve_id", "string"),
    ("package", "string"),
    ("installed_version", "string"),
    ("fixed_version", "string"),
    ("cvss_score", "double"),
    ("finding", "string"),
]


def _not_null_columns(sql: str) -> list[str]:
    return [m.group(1) for ln in sql.splitlines() if (m := _COLUMN.match(ln)) and " NOT NULL" in ln]


def test_checkout_decisions_carries_the_ticket_then_the_decision():
    # D-073: lab 5.3's own table. The ticket's time, id, source and subject, typed as
    # ticket_triage has them, then the responder's decision, which is never null. A ticket has
    # no window, agent, trigger or target, and service_name and priority never change. D-093:
    # agent_input, what the responder was given, nullable, just before raw_response.
    sql = (ROOT / "sql/checkout/10_create_table_checkout_decisions.sql").read_text()
    columns = _ddl_columns(sql)
    assert list(columns.items()) == [
        ("event_time", "local-timestamp-millis"),
        ("ticket_id", "string"),
        ("source", "string"),
        ("subject", "string"),
        ("action", "string"),
        ("reason", "string"),
        ("agent_input", "string"),
        ("raw_response", "string"),
    ]
    triage = _ddl_columns((ROOT / "sql/checkout/06_create_table_ticket_triage.sql").read_text())
    for column in ("event_time", "ticket_id", "source", "subject"):
        assert columns[column] == triage[column], column
    assert _not_null_columns(sql) == ["action"]
    body = sql[sql.index("CREATE TABLE") :]
    lines = [ln for ln in body.splitlines() if _COLUMN.match(ln)]
    assert lines and all(" COMMENT '" in ln and ln.count("'") == 2 for ln in lines)


def test_cve_findings_is_the_finding_as_it_came_in():
    # Lab 6.1's deduplication copies each finding's first report out of cve_scans, column for
    # column (D-088); every score, critical or not.
    sql = (ROOT / "sql/code-security/01_create_table_cve_findings.sql").read_text()
    assert list(_ddl_columns(sql).items()) == FINDING_COLUMNS
    assert list(_ddl_columns(sql).items()) == list(_ddl_columns(_sql("source_cve_scans.sql")).items())
    assert _not_null_columns(sql) == []


def test_critical_cves_is_the_finding_as_it_came_in():
    sql = (ROOT / "sql/code-security/03_create_table_critical_cves.sql").read_text()
    assert list(_ddl_columns(sql).items()) == FINDING_COLUMNS
    assert _not_null_columns(sql) == []
    # The column comments say only lab 6.1's critical findings belong here.
    score = re.search(r"^\s+`cvss_score` (.+)$", sql, re.MULTILINE).group(1)
    assert "9.0" in score and "6.1" in score


def test_code_security_decisions_carries_the_finding_then_the_decision_then_the_patch():
    sql = (ROOT / "sql/code-security/08_create_table_code_security_decisions.sql").read_text()
    assert list(_ddl_columns(sql).items()) == [
        ("event_time", "local-timestamp-millis"),
        ("finding_id", "string"),
        ("repository", "string"),
        ("cve_id", "string"),
        ("cvss_score", "double"),
        ("action", "string"),
        ("reason", "string"),
        ("patch_status", "string"),
        ("commit_sha", "string"),
        ("patch_started_at", "local-timestamp-millis"),
        ("patch_finished_at", "local-timestamp-millis"),
        ("agent_input", "string"),  # D-093: what the security agent was given
        ("raw_response", "string"),
    ]
    # Lab 6.4 always writes an action and a patch status; everything it parses can be null, and so
    # can agent_input, which a team's own INSERT may leave null (D-093).
    assert _not_null_columns(sql) == ["action", "patch_status"]
    for column in ("patch_started_at", "patch_finished_at"):
        assert re.search(rf"^\s+`{column}` TIMESTAMP\(3\) COMMENT ", sql, re.MULTILINE), column


@pytest.mark.parametrize(
    ("column", "values"),
    [
        ("action", ("PATCH", "DISMISS", "INVALID_CHECK_SECURITY_AGENT_OUTPUT")),  # D-093
        ("patch_status", ("PATCHED", "FAILED", "N/A")),
    ],
)
def test_the_decision_and_the_patch_status_name_their_three_values(column, values):
    sql = (ROOT / "sql/code-security/08_create_table_code_security_decisions.sql").read_text()
    line = re.search(rf"^\s+`{column}` (.+)$", sql, re.MULTILINE).group(1)
    assert line.startswith("STRING NOT NULL COMMENT ")
    for value in values:
        assert value in line, value


@pytest.mark.parametrize("table", ["cve_findings", "critical_cves", "code_security_decisions"])
def test_the_cve_output_tables_take_support_tickets_options(table):
    # The WITH block of the ticket tables, which is support_tickets': append-only, read-uncommitted
    # so the security agent never waits about a minute for a commit (D-063), delete cleanup,
    # 24 h, one bucket, and a 5 s watermark on event_time. code_security_decisions adds its key
    # (D-076), and nothing else.
    def tail(name):
        sql = _sql(name)
        return sql[sql.index("  WATERMARK") :]

    assert _without_the_key(tail(f"*_create_table_{table}.sql"), table) == tail("01_create_table_ticket_verdicts.sql")


@pytest.mark.parametrize("table", ["cve_findings", "critical_cves", "code_security_decisions"])
def test_every_cve_output_column_has_a_comment_without_an_apostrophe(table):
    sql = _sql(f"*_create_table_{table}.sql")
    body = sql[sql.index("CREATE TABLE") :]
    columns = [ln for ln in body.splitlines() if _COLUMN.match(ln)]
    assert columns and all(" COMMENT '" in ln for ln in columns)
    for ln in columns:  # a COMMENT is a quoted string: one apostrophe inside would end it
        assert ln.count("'") == 2, ln
