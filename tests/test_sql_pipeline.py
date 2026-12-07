"""The two metric INSERTs: a fixed error-rate threshold on web-gateway (lab 2.2, D-067) and
ARIMA on payments (lab 2.5, D-068). These tests keep them in step with the brief: the same
detector config for both metrics, the fixed 10-second window, source watermarks that let a
window close on the tick at its end, explicit earliest-offset hints, which service each lab
covers, and the column lists of service_error_rate and service_health (in the INSERTs and in
the platform team's DDL).

Section 5 (D-068) runs two classifier lanes (D-089), both in lab 5.1: 5.1.2's INSERT takes the
P1 tickets and 5.1.3's the others, each reading support_tickets with its priority filter below the agent's
LATERAL join, both into ticket_verdicts (their agents are in tests/test_agent_sql.py). Lab 5.2
routes the verdicts: one EXECUTE STATEMENT SET with two INSERTs on complementary severity
filters, HIGH and invalid (any other severity, a null one included, D-097) into ticket_triage
and LOW into ticket_backlog, each naming the sink's columns in order and reading ticket_verdicts
from the earliest offset. The responder (5.3) reads the HIGH rows of ticket_triage.

Section 6 (D-070) starts the same way with the critical filter (6.1), after a deduplication
(D-088): 6.1 is two statements, one file each, the first from cve_scans into cve_findings,
keeping the first report of each (repository, cve_id, package) by event_time and nothing else,
the second from cve_findings into critical_cves, on the CVSS score alone (9.0 and above), each
with its sink's columns in order and no hint. The first one's header opens the section.
"""

import re
from pathlib import Path

import pytest

from opsgen.engine import WINDOW_SECONDS
from opsgen.simulation import REEMIT_INTERVAL, SAMPLE_OFFSET_MS

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"

# The error-rate threshold on web-gateway (D-067) and ARIMA on payments alone (D-068).
ERROR_RATE_FILE = "02_insert_service_error_rate.sql"
HEALTH_FILE = "02_insert_service_health.sql"
LAB_FILES = (ERROR_RATE_FILE, HEALTH_FILE)
ARIMA_FILTER = "WHERE m.service_name = 'payments'"

# D-014 tuned in D-029 and D-059: AR(1), minTrainingSize 12, confidence 99.95 (tuning
# history in DECISIONS.md).
DETECTOR_CONFIG = (
    "JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 360, 'confidencePercentage' VALUE 99.95, "
    "'enableStl' VALUE FALSE, 'p' VALUE 1, 'd' VALUE 0, 'q' VALUE 0)"
)
DETECTOR_OVER = (
    "OVER (PARTITION BY service_name ORDER BY window_time "
    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
)

# Brief sections 5.2-5.4, in order, then detected_at (D-054); no error columns and
# traffic_count names since D-058.
SERVICE_HEALTH_COLUMNS = (
    "service_name", "window_start", "window_end",
    "traffic_count", "avg_latency_ms",
    "version", "previous_version", "last_change", "seconds_since_deploy",
    "ready_replicas", "tier",
    "latency_status", "expected_latency_ms", "latency_upper_bound",
    "traffic_status", "expected_traffic_count", "traffic_lower_bound", "traffic_upper_bound",
    "detected_at",
)  # fmt: skip

# D-067, in the order of sql/web-gateway/01_create_table_service_error_rate.sql.
# No service_name: every row is web-gateway's (D-099).
SERVICE_ERROR_RATE_COLUMNS = (
    "window_start", "window_end",
    "traffic_count", "error_count", "error_rate", "error_status",
    "version", "previous_version", "last_change", "seconds_since_deploy",
    "detected_at",
)  # fmt: skip

EARLIEST = "/*+ OPTIONS('scan.startup.mode'='earliest-offset') */"


def _read(name: str) -> str:
    """A sql/ file by its name, which is unique across sql/ and its service folders."""
    (path,) = SQL.rglob(name)
    return path.read_text()


def _body(name: str) -> str:
    """A sql/ file without its leading -- comment lines."""
    lines = _read(name).splitlines()
    return "\n".join(line for line in lines if not line.lstrip().startswith("--")).strip()


def _norm(text: str) -> str:
    return " ".join(text.split())


def _cte(body: str, name: str) -> str:
    """The text of one CTE (`name AS ( ... )`), found by balancing parentheses."""
    m = re.search(rf"\b{name} AS \(", body)
    assert m, f"no CTE {name}"
    depth, i = 0, m.end() - 1
    for j in range(i, len(body)):
        if body[j] == "(":
            depth += 1
        elif body[j] == ")":
            depth -= 1
            if depth == 0:
                return body[m.start() : j + 1]
    raise AssertionError(f"unbalanced CTE {name}")


def test_two_detectors_same_config_same_window():
    body = _norm(_body(HEALTH_FILE))
    assert body.count("ML_DETECT_ANOMALIES(") == 2
    assert body.count(_norm(DETECTOR_CONFIG)) == 2
    assert body.count(DETECTOR_OVER) == 2
    assert "ML_DETECT_ANOMALIES( avg_latency_ms, window_time," in body
    assert "ML_DETECT_ANOMALIES( CAST(traffic_count AS DOUBLE), window_time," in body


@pytest.mark.parametrize("name", LAB_FILES)
def test_both_sources_read_from_earliest_offset(name):
    body = _norm(_body(name))
    assert f"`service_metrics` {EARLIEST} m" in body
    assert f"`service_deployments` {EARLIEST} FOR SYSTEM_TIME AS OF m.event_time AS d" in body


@pytest.mark.parametrize("name", LAB_FILES)
def test_window_is_fixed_at_ten_seconds(name):
    body = _body(name)
    assert "TUMBLE(" in body
    assert re.findall(r"INTERVAL '(\d+)' SECOND", body) == ["10"]


def _watermark_delay_ms(name: str) -> int:
    """How far a source table's watermark trails its event_time, from its DDL."""
    m = re.search(r"WATERMARK FOR `event_time` AS `event_time` - INTERVAL '([\d.]+)' SECOND", _body(name))
    assert m, f"no event_time watermark in {name}"
    return round(float(m.group(1)) * 1000)


def _first_tick_reaching(target_ms: int, stamp_ms: int, every: int, delay_ms: int) -> int:
    """The first tick (seconds after ops-sim's aligned start) whose record carries a source's
    watermark to `target_ms`. The source writes on every `every`-th tick, stamped `stamp_ms`
    after the tick; its watermark is the latest stamp minus `delay_ms`."""
    k = every
    while k * 1000 + stamp_ms - delay_ms < target_ms:
        k += every
    return k


def test_a_window_closes_on_the_tick_at_its_end():
    """D-064. A window closes once the temporal join's watermark, the lower of its two
    sources', reaches the window's last millisecond. service_metrics writes every second,
    stamped tick + 999 ms; service_deployments only on its heartbeat, stamped on the tick.
    A longer delay or a rarer heartbeat makes every detection wait for the next heartbeat:
    with the old 5-second watermarks, the window [0, 10 s) closed at 15 s."""
    last_ms = WINDOW_SECONDS * 1000 - 1
    deployments_delay = _watermark_delay_ms("source_service_deployments.sql")
    metrics = _first_tick_reaching(last_ms, SAMPLE_OFFSET_MS, 1, _watermark_delay_ms("source_service_metrics.sql"))
    deployments = _first_tick_reaching(last_ms, 0, REEMIT_INTERVAL, deployments_delay)
    assert max(metrics, deployments) == WINDOW_SECONDS, (
        f"window [0, {WINDOW_SECONDS} s) closes at {max(metrics, deployments)} s "
        f"(service_metrics at {metrics} s, service_deployments at {deployments} s)"
    )
    # The heartbeat stamps every service with the same tick: a watermark at the stamp itself
    # would make all but the first of them late (Flink's strictly ascending strategy).
    assert deployments_delay >= 1


@pytest.mark.parametrize("name", LAB_FILES)
def test_deployment_context_uses_last_value_not_max(name):
    body = _body(name)
    context = ("version", "previous_version", "last_change")
    if name == HEALTH_FILE:
        context += ("ready_replicas", "tier")
    for col in context:
        assert f"LAST_VALUE({col}) AS {col}" in body
    assert "TIMESTAMPDIFF(SECOND, LAST_VALUE(deployed_at), window_end) AS seconds_since_deploy" in body
    assert not re.search(r"MAX\((version|previous_version|last_change|tier)\)", body)


def _final_columns(body: str, source: str) -> tuple[str, ...]:
    """The output column names of a query's last SELECT, up to `FROM <source>`: each is the
    last identifier of its select item."""
    final = body[body.rindex("\nSELECT") :]
    items, depth, cur = [], 0, ""
    for ch in final[len("\nSELECT") : final.rindex(f"FROM {source}")]:
        if ch in "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            items.append(cur)
            cur = ""
        else:
            cur += ch
    items.append(cur)
    return tuple(re.findall(r"\w+", item)[-1] for item in items)


def test_service_health_columns_in_order():
    assert _final_columns(_body(HEALTH_FILE), "anomaly") == SERVICE_HEALTH_COLUMNS


def test_service_health_ddl_declares_the_columns_in_order():
    """The INSERT is positional and several adjacent columns share a type, so the platform
    team's table must list the same 19 names in the same order as the query."""
    ddl = _read("01_create_table_service_health.sql")
    declared = re.findall(r"^  `(\w+)` ", ddl, re.MULTILINE)
    assert tuple(declared) == SERVICE_HEALTH_COLUMNS


def test_detected_at_is_the_instant_of_the_verdict():
    """D-054: filled on every row with the current timestamp, kept a TIMESTAMP_LTZ. The
    workspace runs statements in the browser's time zone, so a cast to TIMESTAMP(3) would
    store local wall-clock time (seen live: an hour ahead on GMT+01:00). PROCTIME() is not
    supported on Confluent Cloud."""
    text = _read("01_create_table_service_health.sql")
    ddl = _norm(text[text.index("CREATE TABLE") :])
    assert "`detected_at` TIMESTAMP_LTZ(3) NOT NULL" in ddl
    body = _norm(_body(HEALTH_FILE))
    assert body.endswith("CURRENT_TIMESTAMP AS detected_at FROM anomaly;")
    assert "PROCTIME" not in body


def test_service_health_ddl_declares_both_status_columns_as_string():
    """A declared VARCHAR(n) would truncate; the query's CASE literals are VARCHAR(10) (D-025)."""
    text = _read("01_create_table_service_health.sql")
    ddl = _norm(text[text.index("CREATE TABLE") :])
    assert "`latency_status` STRING NOT NULL" in ddl
    assert "`traffic_status` STRING NOT NULL" in ddl
    assert "VARCHAR" not in ddl


def test_service_health_ddl_is_append_only_and_can_be_emptied():
    ddl = _read("01_create_table_service_health.sql")
    assert "CREATE TABLE IF NOT EXISTS `service_health`" in ddl
    assert "'changelog.mode' = 'append'" in ddl
    assert "'kafka.consumer.isolation-level' = 'read-uncommitted'" in ddl
    assert "'kafka.cleanup-policy' = 'delete'" in ddl


def test_windows_sum_the_traffic_and_average_the_latency():
    # D-058: 10 per-second samples per window; no error metrics, no MAX(latency_ms).
    body = _norm(_cte(_body(HEALTH_FILE), "windowed"))
    assert "SUM(traffic_count) AS traffic_count" in body
    assert "AVG(latency_ms) AS avg_latency_ms" in body
    assert "COUNT(" not in body
    assert "error" not in body
    assert "MAX(latency_ms)" not in body


def test_unread_columns_are_not_carried_through_the_pipeline():
    """D-044, D-058, D-067: nothing downstream reads them, so attendees don't have to read
    them either. The raw message fields stay in the source tables. error_count is read by
    lab 2.2 only (web-gateway's threshold): the ARIMA labs never carry it."""
    assert "error_count" not in _read(HEALTH_FILE)
    for name in LAB_FILES:
        assert "desired_replicas" not in _read(name), name
    assert "`error_count`" in _read("source_service_metrics.sql")
    assert "`desired_replicas`" in _read("source_service_deployments.sql")


# --- which lab covers which service (D-067, D-068) --------------------------------------


def test_arima_covers_payments_only():
    # D-068: payments alone. PARTITION BY service_name stays (DETECTOR_OVER), so the lab still
    # shows one model per service.
    body = _norm(_body(HEALTH_FILE))
    assert _norm(ARIMA_FILTER) in body
    assert "web-gateway" not in body and "checkout" not in body


def test_no_lab_runs_ml_detect_anomalies_on_web_gateway_or_checkout():
    for path in sorted(SQL.glob("*/*_insert_*.sql")):
        body = _body(path.name)
        if "ML_DETECT_ANOMALIES" in body:
            assert ARIMA_FILTER in body and "web-gateway" not in body and "checkout" not in body, path.name


def test_no_arima_header_names_checkout():
    header = "".join(line for line in _read(HEALTH_FILE).splitlines(keepends=True) if line.startswith("--"))
    assert "checkout" not in header


# --- lab 2.2: the error-rate threshold on web-gateway (D-067) ----------------------------


def test_the_error_rate_query_reads_web_gateway_only():
    enriched = _norm(_cte(_body(ERROR_RATE_FILE), "enriched"))
    assert enriched.endswith("ON m.service_name = d.service_name WHERE m.service_name = 'web-gateway' )")
    assert "m.error_count" in enriched


def test_the_threshold_is_a_ratio_of_sums_at_25_percent():
    # Every request counts once: the window's errors against the window's requests, not an
    # average of per-second ratios. A window with no requests is never HIGH.
    body = _norm(_body(ERROR_RATE_FILE))
    windowed = _norm(_cte(_body(ERROR_RATE_FILE), "windowed"))
    assert "SUM(traffic_count) AS traffic_count" in windowed
    assert "SUM(error_count) AS error_count" in windowed
    assert "CAST(error_count AS DOUBLE) / NULLIF(traffic_count, 0) AS error_rate" in body
    assert (
        "CASE WHEN traffic_count > 0 AND error_count >= 0.25 * traffic_count THEN 'HIGH' "
        "ELSE 'NORMAL' END AS error_status"
    ) in body
    assert "AVG(" not in body


def test_service_error_rate_columns_in_order():
    assert _final_columns(_body(ERROR_RATE_FILE), "windowed") == SERVICE_ERROR_RATE_COLUMNS


def test_service_error_rate_ddl_declares_the_columns_in_order():
    ddl = _read("01_create_table_service_error_rate.sql")
    declared = re.findall(r"^  `(\w+)` ", ddl, re.MULTILINE)
    assert tuple(declared) == SERVICE_ERROR_RATE_COLUMNS


def test_service_error_rate_ddl_types():
    """A declared VARCHAR(n) would truncate (D-025); detected_at is an instant (D-054)."""
    text = _read("01_create_table_service_error_rate.sql")
    ddl = _norm(text[text.index("CREATE TABLE") :])
    assert "`error_status` STRING NOT NULL" in ddl
    assert "`error_rate` DOUBLE" in ddl
    assert "`detected_at` TIMESTAMP_LTZ(3) NOT NULL" in ddl
    assert "VARCHAR" not in ddl
    assert "CREATE TABLE IF NOT EXISTS `service_error_rate`" in ddl
    for option in ("'changelog.mode' = 'append'", "'kafka.consumer.isolation-level' = 'read-uncommitted'",
                   "'kafka.cleanup-policy' = 'delete'"):  # fmt: skip
        assert option in ddl


def test_the_error_rate_verdict_is_stamped_like_service_health():
    body = _norm(_body(ERROR_RATE_FILE))
    assert body.endswith("CURRENT_TIMESTAMP AS detected_at FROM windowed;")
    assert "PROCTIME" not in body


# --- section 5: two classifier lanes, then the router (D-068, D-089) ----------------------

CLASSIFIER_FILES = {
    "04_insert_ticket_verdicts_p1.sql": "`priority` = 'P1'",
    "05_insert_ticket_verdicts_non_p1.sql": "`priority` <> 'P1'",
}
ROUTER_FILE = "08_insert_ticket_triage_and_backlog.sql"
RESPONDER_FILE = "11_insert_checkout_decisions.sql"
# Each router leg: its target and its filter, in the file's order (D-089 decision 6).
ROUTER_LEGS = (("ticket_triage", "`severity` IS DISTINCT FROM 'LOW'"), ("ticket_backlog", "`severity` = 'LOW'"))


@pytest.mark.parametrize("name", CLASSIFIER_FILES)
def test_each_lane_reads_support_tickets_with_its_priority_filter_below_the_join(name):
    """D-089 decision 3: each classifier INSERT reads support_tickets itself, from the earliest
    offset (decision 4), and keeps its lane's tickets in a derived table under the AI_RUN_AGENT
    LATERAL join, so a ticket costs one call, in its own lane. Both write ticket_verdicts."""
    body = _norm(_body(name))
    assert body.startswith("INSERT INTO `ticket_verdicts` SELECT ")
    derived = f"FROM ( SELECT * FROM `support_tickets` {EARLIEST} WHERE {CLASSIFIER_FILES[name]} ) t, "
    assert derived + "LATERAL TABLE(AI_RUN_AGENT(" in body
    assert body.count(" WHERE ") == 1 and "JOIN" not in body


def test_the_two_lanes_split_the_tickets_by_priority():
    """Between them the two filters take every ticket once: P1 into one lane, P2 and P3 into the
    other."""
    filters = sorted(CLASSIFIER_FILES.values())
    assert filters == ["`priority` <> 'P1'", "`priority` = 'P1'"]


def _router_legs() -> list[str]:
    """The router's INSERTs, whitespace normalized, each ending in its semicolon."""
    body = _norm(_body(ROUTER_FILE))
    assert body.startswith("EXECUTE STATEMENT SET BEGIN ") and body.endswith(" END;")
    inner = body[len("EXECUTE STATEMENT SET BEGIN ") : -len(" END;")]
    return [f"{leg.strip()};" for leg in inner.split(";") if leg.strip()]


def test_the_router_is_one_statement_set_of_two_inserts():
    """D-089 decision 6: one EXECUTE STATEMENT SET, so both legs start, stop and restart together,
    from the same offsets. Nothing else is in the file."""
    legs = _router_legs()
    assert [leg.split(" SELECT ")[0] for leg in legs] == [f"INSERT INTO `{t}`" for t, _ in ROUTER_LEGS]
    assert _norm(_body(ROUTER_FILE)).count("EXECUTE STATEMENT SET") == 1


def test_the_router_legs_read_ticket_verdicts_with_complementary_filters():
    """HIGH and invalid to ticket_triage, LOW to ticket_backlog. severity is null for a failed call
    (D-097), and IS DISTINCT FROM 'LOW' is true for a null, where <> 'LOW' would be null, so the two
    conditions stay complementary and every verdict lands in exactly one queue. Each leg reads
    ticket_verdicts from the earliest offset (D-071), with no join and no other condition, and
    calls no agent."""
    for leg, (_, condition) in zip(_router_legs(), ROUTER_LEGS, strict=True):
        assert leg.endswith(f" FROM `ticket_verdicts` {EARLIEST} WHERE {condition};"), leg
        assert leg.count(" WHERE ") == 1 and "JOIN" not in leg and "AI_RUN_AGENT" not in leg
    line = re.search(r"^\s+`severity` (.+)$", _read("01_create_table_ticket_verdicts.sql"), re.MULTILINE).group(1)
    assert line.startswith("STRING COMMENT ")


def _declared(name: str) -> list[str]:
    return re.findall(r"^  `(\w+)` ", _read(name), re.MULTILINE)


def test_the_router_names_each_sinks_columns_in_order():
    """An INSERT is positional, and nine of the ten columns are STRINGs, so a swap would go
    unnoticed. Each column is named bare, not `SELECT *`, so the lab shows what moves; the three
    ticket tables have one shape (decisions 10 and 12)."""
    verdicts = _declared("01_create_table_ticket_verdicts.sql")
    assert len(verdicts) == 10
    for leg, (table, _) in zip(_router_legs(), ROUTER_LEGS, strict=True):
        head = f"INSERT INTO `{table}` SELECT "
        selected = leg[len(head) : leg.index(" FROM `ticket_verdicts`")].split(", ")
        assert selected == [f"`{c}`" for c in _declared(f"*_create_table_{table}.sql")] == [f"`{c}`" for c in verdicts]


def test_the_router_header_says_why_it_exists_and_how_to_start_clean():
    header = [line.removeprefix("--") for line in _read(ROUTER_FILE).splitlines() if line.startswith("--")]
    header = _norm(" ".join(header))
    for point in (
        "one model call per ticket",
        "exactly one target table",
        "never reuses a LATERAL TABLE sub-plan",
        "An invalid verdict, any severity but HIGH or LOW, goes to triage to fail safe",
        "IS DISTINCT FROM 'LOW', which a null is",
        "the repo's first statement set",
        "every verdict lands in exactly one queue",
        "from the earliest offset (D-071)",
        "`uv run reset`, which deletes this statement too",  # the plain reset: --use-case deletes none (D-090)
    ):
        assert point in header, point


def test_the_responder_reads_the_high_rows_the_router_sends_to_triage():
    """D-089 decision 7: the responder's wiring is unchanged. It reads ticket_triage, the router's
    HIGH-and-invalid leg, and keeps the HIGH rows, so it never spends a call on an invalid one. Its
    derived table names the columns it passes on and builds the agent's input (D-093)."""
    body = _norm(_body(RESPONDER_FILE))
    assert f") AS `agent_input` FROM `ticket_triage` {EARLIEST} WHERE `severity` = 'HIGH' ) tr, LATERAL TABLE(" in body


# --- lab 6.1: keep each finding once, then route the critical ones (D-070, D-088) -----------

DEDUP_FILE = "02_insert_cve_findings.sql"  # lab 6.1's first statement (D-088)
CRITICAL_FILE = "04_insert_critical_cves.sql"  # and its second (D-070)


def _statement(name: str) -> str:
    """A sql/ file's one statement, without its comment lines, with whitespace normalized and
    ending in its semicolon."""
    [statement] = [f"{s.strip()};" for s in _norm(_body(name)).split(";") if s.strip()]
    return statement


def _sink_columns(name: str) -> list[str]:
    declared = re.findall(r"^  `(\w+)` ", _read(name), re.MULTILINE)
    assert len(declared) == 9
    return [f"`{column}`" for column in declared]


def test_lab_6_1_is_the_deduplication_then_the_critical_filter():
    # Two statements, one file each, run in order, one at a time, as 6.2's connection and tool.
    assert DEDUP_FILE < CRITICAL_FILE
    assert _statement(DEDUP_FILE).startswith("INSERT INTO `cve_findings` SELECT ")
    assert _statement(CRITICAL_FILE).startswith("INSERT INTO `critical_cves` SELECT ")


def test_the_deduplication_keeps_the_first_report_of_each_finding_and_nothing_else():
    """The key is (repository, cve_id, package), never cve_id alone: one CVE has a different answer
    in each repository. ASC on event_time, cve_scans' time attribute, keeps the first report and is
    what lets Confluent Cloud run it insert-only into the append-only cve_findings."""
    dedup = _statement(DEDUP_FILE)
    assert (
        " FROM ( SELECT *, ROW_NUMBER() OVER ( PARTITION BY `repository`, `cve_id`, `package` "
        "ORDER BY `event_time` ASC ) AS `rn` FROM `cve_scans` ) WHERE `rn` = 1;"
    ) in dedup
    assert dedup.count(" WHERE ") == 1 and dedup.endswith(" WHERE `rn` = 1;")
    assert "JOIN" not in dedup


def test_the_critical_filter_reads_cve_findings_and_routes_on_the_score_alone():
    # CVSS's own "Critical" band, 9.0 and above, nothing else: no join, no second condition.
    # The finding sentence is for the security agent (6.3), not for a WHERE.
    critical = _statement(CRITICAL_FILE)
    assert critical.count(" WHERE ") == 1
    assert critical.endswith(" FROM `cve_findings` WHERE `cvss_score` >= 9.0;")
    assert "JOIN" not in critical


def test_both_statements_name_their_sinks_columns_in_order():
    """An INSERT is positional, and seven of the nine columns are STRINGs, so a swap (the two
    versions, say) would go unnoticed. Each column is named bare, not `SELECT *`; in the
    deduplication that also leaves `rn` out."""
    dedup, critical = _statement(DEDUP_FILE), _statement(CRITICAL_FILE)
    head = "INSERT INTO `cve_findings` SELECT "
    assert dedup[len(head) : dedup.index(" FROM (")].split(", ") == _sink_columns("01_create_table_cve_findings.sql")
    head = "INSERT INTO `critical_cves` SELECT "
    selected = critical[len(head) : critical.index(" FROM `cve_findings`")].split(", ")
    assert selected == _sink_columns("03_create_table_critical_cves.sql")


def test_lab_6_1_reads_from_the_tables_default_offset_with_no_hint():
    # Both tables default to the earliest offset, so both statements replay the history with no
    # hint, and no hint sets a state time-to-live either: the deduplication remembers every
    # finding (spec decision 16). 6.4 replays from the earliest offset too (D-071).
    for name in (DEDUP_FILE, CRITICAL_FILE):
        body = _body(name)
        assert "/*+" not in body and "scan.startup.mode" not in body, name
    for source in ("source_cve_scans.sql", "01_create_table_cve_findings.sql"):
        assert "'scan.startup.mode' = 'earliest-offset'" in _read(source), source


def test_lab_6_1_opens_section_6_and_says_why_it_deduplicates():
    # 6.2's header leaves the section to this one (tests/test_patch_agent.py).
    header = [line for line in _read(DEDUP_FILE).splitlines() if line.startswith("--")]
    assert header[0].startswith('-- 6.1 Section 6, "A third architecture: code security incidents"')
    text = _norm(" ".join(line.removeprefix("--") for line in header))
    for point in (
        "(repository, cve_id, package), never cve_id alone",  # the key (spec decision 19)
        "insert-only",
        "about 5 s",  # the watermark wait (spec decision 15; 1 ms since D-108)
        "no state time-to-live",
        "Run the two statements in order, one at a time",
        "`uv run reset`, then both statements again",  # the plain reset: --use-case deletes none (D-090)
    ):
        assert point in text, point
    # The filter's file is lab 6.1 too, and leaves the section to the deduplication's.
    header = [line for line in _read(CRITICAL_FILE).splitlines() if line.startswith("--")]
    assert header[0].startswith("-- 6.1 ") and not any("Section 6" in line for line in header)
