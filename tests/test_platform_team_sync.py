"""terraform/ must work when copied out of the repo, so its workshop_stack module carries its
own copies of the twenty CREATE TABLE statements (six source tables, answer_key the one
answer key since D-076 and web_gateway_logs since D-102, twelve output tables, section 4's two one
per use case from D-091, web-gateway's web_gateway_log_windows from D-102,
checkout's four from D-073 and D-089, cve_findings from D-088, progress, the running score,
D-076, and hackathon_ready, the setup check), of the progress INSERT (D-076), of the setup
check's INSERT and of the labs' twenty statements (D-069; section 4's five are one agent and
one INSERT per use case plus web-gateway's log-windows INSERT, D-072, D-102, section 5's seven two
classifier lanes and a router, D-089, and
section 6's six come from D-070 and D-088).
This test keeps those copies in step with the single source of truth in sql/ (the tables
with whitespace normalized, the INSERTs and agents character for character, apart from lab
6.2's endpoint, which is patch_agent_url), the eight intermediate tables behind
intermediate_tables (D-090), the labs' statements behind deploy_labs and the platform's two
INSERTs not, the statements chained in the order they are created in, and the Real-Time Context
Engine on code_security_decisions once its table exists (D-070)."""

import re
import textwrap
from pathlib import Path

import pytest

from scripts.patchagent.app import PLACEHOLDER

ROOT = Path(__file__).resolve().parents[1]
STATEMENTS_TF = ROOT / "terraform/modules/workshop_stack/statements.tf"

# (table, the sql/ file its CREATE TABLE is the source of truth for)
COPIED_TABLES = (
    ("service_metrics", "sql/source_service_metrics.sql"),
    ("service_deployments", "sql/source_service_deployments.sql"),
    ("answer_key", "sql/source_answer_key.sql"),  # D-076
    ("support_tickets", "sql/source_support_tickets.sql"),  # D-068
    ("cve_scans", "sql/source_cve_scans.sql"),  # D-070
    ("web_gateway_logs", "sql/source_web_gateway_logs.sql"),  # D-102
    ("service_error_rate", "sql/web-gateway/01_create_table_service_error_rate.sql"),  # D-067
    ("web_gateway_log_windows", "sql/web-gateway/03_create_table_web_gateway_log_windows.sql"),  # D-102
    ("service_health", "sql/payments/01_create_table_service_health.sql"),
    # D-091: lab 4.3, one per use case
    ("web_gateway_decisions", "sql/web-gateway/06_create_table_web_gateway_decisions.sql"),
    ("payments_decisions", "sql/payments/04_create_table_payments_decisions.sql"),  # D-091
    ("ticket_verdicts", "sql/checkout/01_create_table_ticket_verdicts.sql"),  # D-089: lab 5.1's two lanes, read by 5.2
    ("ticket_triage", "sql/checkout/06_create_table_ticket_triage.sql"),  # D-089: the router's HIGH and INVALID
    ("ticket_backlog", "sql/checkout/07_create_table_ticket_backlog.sql"),  # D-089: the router's LOW
    ("checkout_decisions", "sql/checkout/10_create_table_checkout_decisions.sql"),  # D-073: lab 5.3
    ("cve_findings", "sql/code-security/01_create_table_cve_findings.sql"),  # D-088: lab 6.1, both statements
    ("critical_cves", "sql/code-security/03_create_table_critical_cves.sql"),  # D-070: labs 6.1 and 6.4
    ("code_security_decisions", "sql/code-security/08_create_table_code_security_decisions.sql"),
    ("progress", "sql/sink_progress.sql"),  # D-076: the running score
    ("hackathon_ready", "sql/hackathon_ready.sql"),  # the setup check
)

# The CREATE TABLE statements of the seven intermediate tables, between the inputs and the
# decision tables. Only demo/, whose lab statements write them, creates them (D-090): a hackathon
# team gets the inputs, the decision tables and progress, and designs the rest itself. Every one
# is still copied from sql/, so COPIED_TABLES lists them all.
INTERMEDIATE_TABLES = (
    "create_service_error_rate_table",
    "create_web_gateway_log_windows_table",
    "create_service_health_table",
    "create_ticket_verdicts_table",
    "create_ticket_triage_table",
    "create_ticket_backlog_table",
    "create_cve_findings_table",
    "create_critical_cves_table",
)

# (resource, the sql/ file its statement is copied from) for the platform's own INSERTs, in every
# environment, not behind deploy_labs: the running score (D-076) and the setup check's one record.
COPIED_PLATFORM_STATEMENTS = (
    ("insert_progress", "sql/insert_progress.sql"),
    ("insert_hackathon_ready", "sql/insert_hackathon_ready.sql"),
)

# (resource, the sql/ file its statement is copied from), in lab order (D-069). Every file holds
# one statement: lab 6.1 is two files, the deduplication and then the filter (D-088), and lab 6.2
# two, the connection and then the tool (D-070). Lab 5.2's router is one statement, a statement
# set that holds two INSERTs (D-089).
COPIED_LAB_STATEMENTS = (
    ("insert_service_error_rate", "sql/web-gateway/02_insert_service_error_rate.sql"),
    ("insert_service_health", "sql/payments/02_insert_service_health.sql"),
    ("insert_web_gateway_log_windows", "sql/web-gateway/04_insert_web_gateway_log_windows.sql"),  # D-102
    ("create_release_agent", "sql/web-gateway/05_create_agent_release_agent.sql"),
    ("create_health_agent", "sql/payments/03_create_agent_health_agent.sql"),  # D-072: one agent per use case
    ("insert_release_agent", "sql/web-gateway/07_insert_web_gateway_decisions.sql"),
    ("insert_health_agent", "sql/payments/05_insert_payments_decisions.sql"),
    ("create_p1_ticket_classifier", "sql/checkout/02_create_agent_p1_ticket_classifier.sql"),  # D-089: the P1 lane
    ("create_non_p1_ticket_classifier", "sql/checkout/03_create_agent_non_p1_ticket_classifier.sql"),  # the second lane
    ("insert_p1_ticket_classifier", "sql/checkout/04_insert_ticket_verdicts_p1.sql"),
    ("insert_non_p1_ticket_classifier", "sql/checkout/05_insert_ticket_verdicts_non_p1.sql"),
    ("insert_ticket_triage_and_backlog", "sql/checkout/08_insert_ticket_triage_and_backlog.sql"),  # the router
    ("create_ticket_responder", "sql/checkout/09_create_agent_ticket_responder.sql"),
    ("insert_ticket_responder", "sql/checkout/11_insert_checkout_decisions.sql"),
    ("insert_cve_findings", "sql/code-security/02_insert_cve_findings.sql"),  # D-088
    ("insert_critical_cves", "sql/code-security/04_insert_critical_cves.sql"),  # D-070
    ("create_patch_agent_connection", "sql/code-security/05_create_connection_patch_agent_connection.sql"),
    ("create_patch_agent_tool", "sql/code-security/06_create_tool_patch_agent_tool.sql"),
    ("create_security_agent", "sql/code-security/07_create_agent_security_agent.sql"),
    ("insert_security_agent", "sql/code-security/09_insert_code_security_decisions.sql"),
)

# The one place a copy differs from its file (D-070): lab 6.2's endpoint placeholder, which
# patch-agent fills in when it prints the file, is the root variable patch_agent_url here.
PATCH_AGENT_URL = "${var.patch_agent_url}"
SUBSTITUTIONS = {"create_patch_agent_connection": (PLACEHOLDER, PATCH_AGENT_URL)}
# Every statement copied character for character: the platform's INSERT, then the labs'.
COPIED_STATEMENTS = COPIED_PLATFORM_STATEMENTS + COPIED_LAB_STATEMENTS

_HEREDOC = re.compile(r"<<-(\w+)\n(.*?)\n\s*\1$", re.DOTALL | re.MULTILINE)
_CREATE_TABLE = re.compile(r"CREATE TABLE (?:IF NOT EXISTS )?`(\w+)`")


def _normalize(sql: str) -> str:
    return " ".join(sql.split())


def _create_statement_from_sql(path: Path) -> str:
    """The CREATE TABLE statement from a sql/ file (drops the leading -- comments)."""
    text = path.read_text()
    # The statement starts on a line of its own; a comment may mention CREATE TABLE earlier.
    match = re.search(r"^CREATE TABLE ", text, re.MULTILINE)
    assert match, f"no CREATE TABLE statement in {path.name}"
    return text[match.start() :]


def _heredoc_tables() -> dict[str, str]:
    """Every heredoc CREATE TABLE statement in statements.tf, keyed by table name."""
    tables = {}
    for _, body in _HEREDOC.findall(STATEMENTS_TF.read_text()):
        m = _CREATE_TABLE.search(body)
        if m:
            tables[m.group(1)] = body
    return tables


@pytest.mark.parametrize(("table", "sql_path"), COPIED_TABLES, ids=[t for t, _ in COPIED_TABLES])
def test_statements_tf_matches_sql_source(table, sql_path):
    heredocs = _heredoc_tables()
    assert table in heredocs, f"no CREATE TABLE `{table}` heredoc in {STATEMENTS_TF.relative_to(ROOT)}"
    source = _create_statement_from_sql(ROOT / sql_path)
    assert _normalize(heredocs[table]) == _normalize(source), (
        f"CREATE TABLE `{table}` in {STATEMENTS_TF.relative_to(ROOT)} has drifted from {sql_path}. "
        f"Copy the statement from {sql_path} verbatim (keeping IF NOT EXISTS)."
    )


def test_all_twenty_tables_are_present():
    assert set(_heredoc_tables()) == {
        "service_metrics",
        "service_deployments",
        "answer_key",
        "support_tickets",
        "cve_scans",
        "web_gateway_logs",
        "service_error_rate",
        "web_gateway_log_windows",
        "service_health",
        "web_gateway_decisions",
        "payments_decisions",
        "ticket_verdicts",
        "ticket_triage",
        "ticket_backlog",
        "checkout_decisions",
        "cve_findings",
        "critical_cves",
        "code_security_decisions",
        "progress",
        "hackathon_ready",
    }
    assert "p1_tickets" not in STATEMENTS_TF.read_text()  # D-089: each classifier reads support_tickets


_RESOURCE = re.compile(r'^resource "(\w+)" "(\w+)" \{$', re.MULTILINE)
_DEPENDS_ON = re.compile(r"^  depends_on = \[(?:confluent_flink_statement\.)?([\w.]+)\]$", re.MULTILINE)


def _bodies(resource_type: str) -> dict[str, str]:
    """The text of every resource of this type in statements.tf, by name, each up to the next
    resource of any type."""
    text = STATEMENTS_TF.read_text()
    starts = [(m.start(), m.group(1), m.group(2)) for m in _RESOURCE.finditer(text)]
    ends = [start for start, _, _ in starts[1:]] + [len(text)]
    spans = zip(starts, ends, strict=True)
    return {name: text[start:end] for (start, type_, name), end in spans if type_ == resource_type}


def _resource_bodies() -> dict[str, str]:
    """The text of every confluent_flink_statement resource in statements.tf, by name."""
    return _bodies("confluent_flink_statement")


# A statement set's INSERTs are indented inside it, so they never start a statement of their own.
_LAB_STATEMENT_START = re.compile(
    r"^(?:(?:INSERT INTO|CREATE AGENT|CREATE CONNECTION|CREATE TOOL) |EXECUTE STATEMENT SET\n)", re.MULTILINE
)


def _lab_statement_from_sql(path: Path) -> str:
    """The one statement in a lab's sql/ file: from its first line (INSERT INTO, CREATE AGENT,
    CREATE CONNECTION, CREATE TOOL or EXECUTE STATEMENT SET, after the leading -- comments) to the
    end of the file."""
    text = path.read_text()
    starts = [m.start() for m in _LAB_STATEMENT_START.finditer(text)]
    assert len(starts) == 1, (
        f"{path.name} must hold one INSERT INTO, CREATE AGENT, CREATE CONNECTION, CREATE TOOL or statement set"
    )
    return text[starts[0] :].rstrip("\n") + "\n"


def _copied_statement(resource: str, sql_path: str) -> str:
    """What the heredoc of this resource must hold: the one statement in its sql/ file, with the
    substitution."""
    statement = _lab_statement_from_sql(ROOT / sql_path)
    if resource in SUBSTITUTIONS:
        old, new = SUBSTITUTIONS[resource]
        statement = statement.replace(old, new)
    return statement


def _lab_heredoc(resource: str) -> str:
    body = _resource_bodies().get(resource)
    assert body, f'no resource "confluent_flink_statement" "{resource}" in {STATEMENTS_TF.relative_to(ROOT)}'
    [(_, heredoc)] = _HEREDOC.findall(body)
    return textwrap.dedent(heredoc + "\n")


@pytest.mark.parametrize(("resource", "sql_path"), COPIED_STATEMENTS, ids=[r for r, _ in COPIED_STATEMENTS])
def test_each_lab_statement_is_an_exact_copy_of_its_sql_file(resource, sql_path):
    """Exact, not normalized: the agents' prompts are multi-line strings, so a changed line
    break or indent would change what the model reads. An indented heredoc (<<-) drops the
    smallest indent of its non-blank lines, as textwrap.dedent does. The progress INSERT is
    held to the same rule (D-076)."""
    assert _lab_heredoc(resource) == _copied_statement(resource, sql_path), (
        f"{resource} in {STATEMENTS_TF.relative_to(ROOT)} has drifted from {sql_path}. Copy the "
        f"statement from {sql_path} verbatim, from its first line, indented by four spaces."
    )


def test_every_copied_file_holds_one_statement_and_is_copied_once():
    """Each sql/ file holds one statement, so each is one heredoc: lab 6.1's two files are the
    deduplication and then the filter (D-088), lab 6.2's the connection and then the tool (D-070),
    and lab 5.2's router is one statement set, both its INSERTs in one heredoc (D-089)."""
    paths = [p for _, p in COPIED_STATEMENTS]
    assert len(paths) == len(set(paths))
    first_lines = {r: _lab_statement_from_sql(ROOT / p).split("\n", 1)[0] for r, p in COPIED_STATEMENTS}
    section_6 = (
        "insert_cve_findings",
        "insert_critical_cves",
        "create_patch_agent_connection",
        "create_patch_agent_tool",
    )
    assert [first_lines[r] for r in section_6] == [
        "INSERT INTO `cve_findings`",
        "INSERT INTO `critical_cves`",
        "CREATE CONNECTION `patch_agent_connection`",
        "CREATE TOOL `patch_agent_tool`",
    ]
    router = _lab_statement_from_sql(ROOT / "sql/checkout/08_insert_ticket_triage_and_backlog.sql")
    assert router.startswith("EXECUTE STATEMENT SET\nBEGIN\n  INSERT INTO `ticket_triage`\n")
    assert "\n  INSERT INTO `ticket_backlog`\n" in router and router.endswith("\nEND;\n")


def test_the_patch_agent_url_is_lab_6_2s_endpoint():
    """D-070, spec decision 30: the connection's endpoint is the root variable patch_agent_url
    in place of 6.2's placeholder, which appears once in the connection's file and nowhere in
    Terraform."""
    sql = (ROOT / dict(COPIED_LAB_STATEMENTS)["create_patch_agent_connection"]).read_text()
    assert sql.count(PLACEHOLDER) == 1
    assert f"'endpoint' = '{PLACEHOLDER}'" in sql
    assert f"'endpoint' = '{PATCH_AGENT_URL}'" in _lab_heredoc("create_patch_agent_connection")
    assert PLACEHOLDER not in STATEMENTS_TF.read_text()


@pytest.mark.parametrize("sql_path", sorted({p for _, p in COPIED_STATEMENTS}))
def test_no_copied_lab_file_holds_a_terraform_template_sequence(sql_path):
    """A heredoc reads ${ and %{ as Terraform templates, so a copy holding one would send
    Flink something other than the file, though the copy test compares the text. The
    connection's endpoint is the one template, and it comes from SUBSTITUTIONS."""
    text = (ROOT / sql_path).read_text()
    assert "${" not in text and "%{" not in text


_COUNT = re.compile(r"^  count += (.*)$", re.MULTILINE)


@pytest.mark.parametrize("resource", [r for r, _ in COPIED_LAB_STATEMENTS])
def test_each_lab_statement_runs_only_with_deploy_labs(resource):
    """D-069: attendees write these statements themselves, so a workshop apply creates none, lab
    6.2's connection included, in a shared environment too (D-085)."""
    assert _COUNT.findall(_resource_bodies()[resource]) == ["var.deploy_labs ? 1 : 0"]


@pytest.mark.parametrize("resource", INTERMEDIATE_TABLES)
def test_each_intermediate_table_is_created_only_with_intermediate_tables(resource):
    """D-090: a participant's environment holds no table between the inputs and the decision
    tables, so each of the seven is behind intermediate_tables, which only demo/ sets."""
    assert _COUNT.findall(_resource_bodies()[resource]) == ["var.intermediate_tables ? 1 : 0"]


def test_only_the_intermediate_tables_are_behind_intermediate_tables():
    """D-090: the five input tables, the four decision tables, progress and its INSERT, the
    model and the setup check stay in every environment: 15 statements, none behind a switch."""
    bodies = _resource_bodies()
    behind = {name for name, body in bodies.items() if "var.intermediate_tables" in body}
    assert behind == set(INTERMEDIATE_TABLES)
    lab_statements = {r for r, _ in COPIED_LAB_STATEMENTS}
    always = [name for name, body in bodies.items() if name not in behind | lab_statements]
    assert len(always) == 15
    for name in always:
        assert _COUNT.findall(bodies[name]) == [], name


def test_lab_6_2s_connection_needs_a_patch_agent_url():
    """D-070: with deploy_labs the connection must point somewhere, so the plan fails without
    patch_agent_url."""
    assert 'condition     = var.patch_agent_url != ""' in _resource_bodies()["create_patch_agent_connection"]


def test_only_the_lab_statements_are_behind_deploy_labs():
    behind = {name for name, body in _resource_bodies().items() if "var.deploy_labs" in body}
    assert behind == {r for r, _ in COPIED_LAB_STATEMENTS}


def test_the_progress_insert_runs_in_every_environment():
    """D-076: the running score belongs to the platform, like the tables, so a workshop apply
    starts it too. No count, so it is one statement in every environment."""
    body = _resource_bodies()["insert_progress"]
    assert "count" not in body.split("statement = <<-EOT", 1)[0]
    assert _lab_heredoc("insert_progress").startswith("INSERT INTO `progress`\n")


def test_the_setup_check_runs_in_every_environment_and_keeps_its_record():
    """The setup check's table and INSERT have no count, like the progress INSERT, so every
    environment gets them. The INSERT writes its one record once, at apply time, so the table
    keeps it for ever ('0'), and no reset list names the topic."""
    from scripts.common.topics import DECISION_TOPICS, OUTPUT_TOPICS, PROGRESS_TOPIC, SOURCE_TOPICS

    for resource in ("create_hackathon_ready_table", "insert_hackathon_ready"):
        assert "count" not in _resource_bodies()[resource].split("statement = <<-EOT", 1)[0], resource
    assert "'kafka.retention.time' = '0'" in _heredoc_tables()["hackathon_ready"]
    assert _lab_heredoc("insert_hackathon_ready") == (
        "INSERT INTO `hackathon_ready` VALUES ('OK', 'If you can read this you are ready for the hackathon');\n"
    )
    assert "hackathon_ready" not in {*SOURCE_TOPICS, *OUTPUT_TOPICS, *DECISION_TOPICS, PROGRESS_TOPIC}


def test_the_statements_run_one_after_another_sources_then_outputs_then_the_model_then_the_labs():
    """D-037: one chain, each statement waiting for the one before. D-068: the sources first
    (D-076's answer_key where service_incidents was, D-070's cve_scans after the tickets),
    then the output tables in the order the labs fill them (D-089's ticket_verdicts, then the
    router's ticket_triage and ticket_backlog, D-073's checkout_decisions, then D-088's
    cve_findings and D-070's two), D-076's progress, the model, the progress INSERT, which reads
    answer_key and the four decision tables, and the setup check's table and INSERT. D-069: then
    the labs' statements, in lab order, section 5's seven in the order of their file numbers and
    section 6's six after 5.3's INSERT (D-070, D-089), 6.1's deduplication first (D-088).

    D-079: the chain holds when lab 6.2's connection is created on its own, too. Terraform
    orders on the resource blocks, and a block with count 0 is still a node in its graph, so the
    connection waits for insert_hackathon_ready through the fifteen empty lab statements before it.
    D-090: the same holds without the seven intermediate tables. Each stays on the chain with
    count 0, so web_gateway_decisions still waits for cve_scans, checkout_decisions for
    payments_decisions and code_security_decisions for checkout_decisions, through the empty tables
    between them, and the 14 left run in the same order. D-091: section 4's two tables, one per use
    case, sit where its one table was, web-gateway's first."""
    bodies = _resource_bodies()
    after = {}
    for name, body in bodies.items():
        [dep] = _DEPENDS_ON.findall(body)
        after[dep] = name
    chain, step = [], "time_sleep.cluster_settle"
    while step in after:
        step = after[step]
        chain.append(step)
    assert chain == [
        "create_service_metrics_table",
        "create_service_deployments_table",
        "create_answer_key_table",
        "create_support_tickets_table",
        "create_cve_scans_table",
        "create_web_gateway_logs_table",
        "create_service_error_rate_table",
        "create_web_gateway_log_windows_table",
        "create_service_health_table",
        "create_web_gateway_decisions_table",
        "create_payments_decisions_table",
        "create_ticket_verdicts_table",
        "create_ticket_triage_table",
        "create_ticket_backlog_table",
        "create_checkout_decisions_table",
        "create_cve_findings_table",
        "create_critical_cves_table",
        "create_code_security_decisions_table",
        "create_progress_table",
        "llm_textgen_model",
        "insert_progress",
        "create_hackathon_ready_table",
        "insert_hackathon_ready",
        *(resource for resource, _ in COPIED_LAB_STATEMENTS),
    ]
    assert len(after) == len(bodies)  # every statement is on the chain
    # Without intermediate_tables or the labs, what is left keeps today's order (D-090).
    gated = {*INTERMEDIATE_TABLES, *(r for r, _ in COPIED_LAB_STATEMENTS)}
    assert [s for s in chain if s not in gated] == [
        "create_service_metrics_table",
        "create_service_deployments_table",
        "create_answer_key_table",
        "create_support_tickets_table",
        "create_cve_scans_table",
        "create_web_gateway_logs_table",
        "create_web_gateway_decisions_table",
        "create_payments_decisions_table",
        "create_checkout_decisions_table",
        "create_code_security_decisions_table",
        "create_progress_table",
        "llm_textgen_model",
        "insert_progress",
        "create_hackathon_ready_table",
        "insert_hackathon_ready",
    ]


def test_rtce_is_on_for_code_security_decisions_once_its_table_exists():
    """D-070, spec decision 12: Terraform turns the Real-Time Context Engine on for
    code_security_decisions' topic, and only after the CREATE TABLE that makes the topic. It hangs off
    the chain rather than joining it: nothing waits for it (the chain test above would break).
    checkout_decisions gets none: nothing queries the ticket decisions over RTCE (D-073)."""
    rtce = _bodies("confluent_rtce_topic")
    assert list(rtce) == ["code_security_decisions"]
    body = rtce["code_security_decisions"]
    assert _DEPENDS_ON.findall(body) == ["create_code_security_decisions_table"]
    assert re.search(r'^  topic_name += "code_security_decisions"$', body, re.MULTILINE)


def test_model_statement_present():
    text = STATEMENTS_TF.read_text()
    assert "CREATE MODEL IF NOT EXISTS" in text
    assert "`llm_textgen_model`" in text
    assert "driver_race_history" not in text  # dropped in this workshop (D-012)


def test_no_statement_sets_a_name():
    """D-087: no statement sets statement_name, so the provider generates a fresh tf-<id> each
    time. A fixed name stays taken by a statement an earlier attempt left outside the state,
    and the re-run fails with 409 "already exists"."""
    bodies = _resource_bodies()
    assert len(bodies) == 43
    for resource, body in bodies.items():
        assert "statement_name" not in body, resource
