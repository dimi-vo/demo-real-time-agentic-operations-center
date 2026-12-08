# The workshop's tables and model, created as the platform team: the six source tables
# (service_metrics, service_deployments, answer_key, the one answer key for every use case,
# D-076, checkout's support_tickets, D-068, the scanner's cve_scans, D-070, and web-gateway's
# web_gateway_logs, D-102), the eleven
# output tables the labs fill with INSERT statements (service_error_rate, service_health,
# web_gateway_decisions and payments_decisions, one per use case, D-091; section 5's
# ticket_verdicts, ticket_triage and ticket_backlog, D-089, and checkout_decisions, D-073;
# section 6's cve_findings, D-088, critical_cves and code_security_decisions, D-070),
# progress, the running score, the model, the INSERT that keeps progress filled (D-076), and
# the setup check, hackathon_ready and the INSERT that writes its one record: 22 statements.
# code_security_decisions also gets its RTCE topic (D-070).
# Eight of the output tables are intermediate, between the inputs and the four decision
# tables: service_error_rate, web_gateway_log_windows (D-102), service_health, ticket_verdicts,
# ticket_triage, ticket_backlog, cve_findings and critical_cves. They come only with
# intermediate_tables (D-090), which only
# demo/ sets, since its lab statements write them: a hackathon team designs its own pipeline,
# so it gets the inputs, the decision tables and progress, and nothing in between. Without
# them, 15 statements; with main.tf's three resources (the cluster, the pool and the settle
# pause), 19 resources in this module; a per-developer stack (modules/developer) adds the
# environment, its binding and the root's name suffix, 22 resources per developer. A demo
# environment (demo/, intermediate_tables and deploy_labs = true, D-069, D-084) gets the eight
# and the labs' 20 statements, at the end of this file: 43 statements, 47 resources here, 49 in
# the demo root (it has no name suffix). A shared environment (shared-env/, D-079) gets
# neither: its participants write their own, lab 6.2's connection included (D-085).
# Each statement is signed with the Global key and runs as that key's owner (principal_id).
#
# No statement sets statement_name (D-087, reversing D-077): the provider generates a fresh
# tf-<id> for each one. With fixed names, a statement an earlier attempt left behind (the
# provider's double POST, a failed statement, a replace) kept its name outside the state, and
# the re-run failed with 409 "already exists" until someone deleted it by hand.
#
# The DDL is all IF NOT EXISTS, so re-running apply is a no-op for anything already
# there (e.g. after terminal statements are auto-deleted at 30 days). The same property
# means a changed DDL never reaches an existing table: DROP TABLE it first, then apply again.
#
# The CREATE TABLE bodies are copied from the files in sql/ and its service folders
# (source_*.sql, sink_progress.sql and hackathon_ready.sql in sql/, NN_create_table_*.sql in the
# service folders), the single source of truth for every schema, because this folder must work
# when copied out of the repo, and so are the progress INSERT (sql/insert_progress.sql) and the
# setup check's (sql/insert_hackathon_ready.sql).
# tests/test_platform_team_sync.py catches drift between these heredocs and the sql/ files.
#
# The statements are chained with depends_on in one line (D-037), in the order of this
# file: the source tables, then the output tables in the order the labs fill them, progress,
# the model, the progress INSERT, the setup check's table and INSERT, and then the labs'
# statements in lab order. The RTCE topic hangs off the chain, after code_security_decisions'
# table. tests/test_platform_team_sync.py checks the chain. A statement that is off (count 0)
# still holds its place: Terraform orders the resource blocks, not their instances, so lab
# 6.2's connection on its own (D-079) still waits for the setup check's INSERT, through the
# sixteen empty statements before it. The same holds for the eight intermediate tables (D-090):
# without intermediate_tables, web_gateway_decisions still waits for web_gateway_logs through the
# three empty tables between them (service_error_rate, web_gateway_log_windows and service_health),
# checkout_decisions for payments_decisions through three, and
# code_security_decisions for checkout_decisions through two, so the 15 left run in the same
# order, and the chain is one line in every environment.

resource "confluent_flink_statement" "create_service_metrics_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `service_metrics` (
      `event_time` TIMESTAMP(3) COMMENT 'End of the second this sample covers (tick + 999 ms); also the Kafka record timestamp',
      `service_name` STRING COMMENT 'Which R-Taco service the sample describes (foreign key to service_deployments)',
      `traffic_count` INT COMMENT 'Requests served in that second',
      `latency_ms` DOUBLE COMMENT 'Mean latency of the requests in that second, in milliseconds; set even when traffic_count is 0',
      `error_count` INT COMMENT 'Failed requests in that second',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [time_sleep.cluster_settle]
}

resource "confluent_flink_statement" "create_service_deployments_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `service_deployments` (
      `service_name` STRING COMMENT 'Service identifier (primary key)',
      `version` STRING COMMENT 'Currently running version (semver)',
      `previous_version` STRING COMMENT 'Version running before the current one; null until the first deploy',
      `deployed_at` TIMESTAMP(3) COMMENT 'When the current version went live',
      `last_change` STRING COMMENT 'INITIAL, DEPLOY or ROLLBACK (SCALE is reserved for a later project)',
      `desired_replicas` INT COMMENT 'Desired replica count (equal to ready_replicas in this phase)',
      `ready_replicas` INT COMMENT 'Ready replica count (fixed per service in this phase)',
      `tier` STRING COMMENT 'CRITICAL or STANDARD',
      `owner_team` STRING COMMENT 'Team that owns the service',
      `event_time` TIMESTAMP(3) COMMENT 'Emit time of this state record (changes on every re-emit)',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
      PRIMARY KEY (`service_name`) NOT ENFORCED
    ) DISTRIBUTED BY (`service_name`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_service_metrics_table]
}

resource "confluent_flink_statement" "create_answer_key_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `answer_key` (
      `event_time` TIMESTAMP(3) COMMENT 'When this record was written; also the Kafka record timestamp',
      `trace_id` STRING COMMENT 'The anomaly id: an incident_id (INC0042), a ticket_id (ZD-48215, INC0041872) or a finding_id (SCAN-000123)',
      `service_name` STRING COMMENT 'The key of the score: web-gateway or payments for an incident, checkout for a ticket, code-security for a finding',
      `anomaly_type` STRING COMMENT 'BAD_DEPLOY_ERRORS on web-gateway, BAD_DEPLOY or UPSTREAM_DROP on payments, HIGH_TICKET or CRITICAL_FINDING',
      `expected_action` STRING COMMENT 'What its decision should be: ROLLBACK or INVESTIGATE_UPSTREAM for an incident; ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM for a ticket; PATCH or DISMISS for a finding',
      `expected_trigger` STRING COMMENT 'Incidents only, what should flag it: LATENCY_HIGH or TRAFFIC_LOW in service_health, ERROR_RATE_HIGH in service_error_rate; NULL otherwise',
      `started_at` TIMESTAMP(3) COMMENT 'Incidents: when degradation began (for a bad deploy, the same tick as the deploy); tickets and findings: their event_time',
      `deadline` TIMESTAMP(3) COMMENT 'Incidents only: started_at plus the incident cap (35 s), fixed even if an agent ends it early; NULL otherwise',
      `ended_at` TIMESTAMP(3) COMMENT 'NULL on the first record of an anomaly; set on the end record of an incident',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_service_deployments_table]
}

resource "confluent_flink_statement" "create_support_tickets_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `support_tickets` (
      `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created; also the Kafka record timestamp',
      `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
      `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
      `service_name` STRING COMMENT 'The service the ticket is about: always checkout',
      `priority` STRING COMMENT 'P1, P2 or P3, as the reporter set it',
      `subject` STRING COMMENT 'The ticket subject line',
      `description` STRING COMMENT 'The ticket text: one to three sentences in English',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_answer_key_table]
}

resource "confluent_flink_statement" "create_cve_scans_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `cve_scans` (
      `event_time` TIMESTAMP(3) COMMENT 'When the scanner reported the finding; also the Kafka record timestamp',
      `finding_id` STRING COMMENT 'The report id: SCAN- and six digits, e.g. SCAN-000123, new for every report, so a re-report of a finding gets another',
      `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
      `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx. The same CVE can be found in several repositories',
      `package` STRING COMMENT 'The vulnerable package, e.g. urllib3',
      `installed_version` STRING COMMENT 'The version the repository has',
      `fixed_version` STRING COMMENT 'The first version without the vulnerability',
      `cvss_score` DOUBLE COMMENT 'CVSS score, 0.0 to 10.0 with one decimal; critical at 9.0 or more',
      `finding` STRING COMMENT 'What the scanner said: where the package sits and whether the vulnerable code is used',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_support_tickets_table]
}

# web_gateway_logs, a shared input like service_metrics (D-102): web-gateway's own log lines, two
# a second, so the release agent (lab 4.3) can tell a bad release from a network fault. Created in
# every environment, as the other inputs are.
resource "confluent_flink_statement" "create_web_gateway_logs_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `web_gateway_logs` (
      `event_time` TIMESTAMP(3) COMMENT 'When web-gateway emitted this log line (inside the second it describes); also the Kafka record timestamp',
      `message` STRING COMMENT 'The raw log line, its level in the text: INFO for a 2xx/3xx request, ERROR with an exception from the gateway code during a bad release',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_cve_scans_table]
}

resource "confluent_flink_statement" "create_service_error_rate_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `service_error_rate` (
      `window_start` TIMESTAMP(3) NOT NULL COMMENT 'Start of the 10-second tumbling window',
      `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the window, the row identity',
      `traffic_count` INT COMMENT 'Requests in the window (SUM of the per-second traffic_count)',
      `error_count` INT COMMENT 'Failed requests in the window (SUM of the per-second error_count)',
      `error_rate` DOUBLE COMMENT 'error_count / traffic_count, from 0 to 1; null when the window has no requests',
      `error_status` STRING NOT NULL COMMENT 'HIGH when errors are at least 25 percent of the requests, else NORMAL',
      `version` STRING COMMENT 'Version live at the end of the window (temporal join, LAST_VALUE)',
      `previous_version` STRING COMMENT 'Version before it; null until the first deploy',
      `last_change` STRING COMMENT 'INITIAL, DEPLOY or ROLLBACK',
      `seconds_since_deploy` INT COMMENT 'Seconds from the last deploy to window_end',
      `detected_at` TIMESTAMP_LTZ(3) NOT NULL COMMENT 'When the rule produced this verdict (CURRENT_TIMESTAMP, an instant)'
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_web_gateway_logs_table]
}

# web_gateway_log_windows (D-102): the gateway's log lines rolled up per 10-second window, one of
# the intermediate tables (D-090), so it comes only with intermediate_tables. Lab 4.3's log-windows
# INSERT writes it, and the release agent's INSERT joins it to service_error_rate on window_end.
resource "confluent_flink_statement" "create_web_gateway_log_windows_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `web_gateway_log_windows` (
      `window_start` TIMESTAMP(3) NOT NULL COMMENT 'Start of the 10-second tumbling window',
      `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the window, the row identity and the join key to service_error_rate',
      `log_lines` STRING COMMENT 'Every web-gateway log line in the window joined into one string, separated by | (LISTAGG); null if the window has no lines'
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_service_error_rate_table]
}

resource "confluent_flink_statement" "create_service_health_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `service_health` (
      `service_name` STRING COMMENT 'R-Taco service this window describes',
      `window_start` TIMESTAMP(3) NOT NULL COMMENT 'Start of the 10-second tumbling window',
      `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the window; with service_name, the row identity',
      `traffic_count` INT COMMENT 'Requests in the window (SUM of the per-second traffic_count)',
      `avg_latency_ms` DOUBLE COMMENT 'Mean of the per-second latency_ms in the window',
      `version` STRING COMMENT 'Version live at the end of the window (temporal join, LAST_VALUE)',
      `previous_version` STRING COMMENT 'Version before it; null until the first deploy',
      `last_change` STRING COMMENT 'INITIAL, DEPLOY or ROLLBACK',
      `seconds_since_deploy` INT COMMENT 'Seconds from the last deploy to window_end',
      `ready_replicas` INT COMMENT 'Ready replicas at the end of the window',
      `tier` STRING COMMENT 'CRITICAL or STANDARD',
      `latency_status` STRING NOT NULL COMMENT 'WARMING_UP, HIGH or NORMAL',
      `expected_latency_ms` DOUBLE COMMENT 'Detector forecast for avg_latency_ms; null while warming up',
      `latency_upper_bound` DOUBLE COMMENT 'Upper bound of the latency band',
      `traffic_status` STRING NOT NULL COMMENT 'WARMING_UP, HIGH, LOW or NORMAL',
      `expected_traffic_count` DOUBLE COMMENT 'Detector forecast for traffic_count',
      `traffic_lower_bound` DOUBLE COMMENT 'Lower bound of the traffic band',
      `traffic_upper_bound` DOUBLE COMMENT 'Upper bound of the traffic band',
      `detected_at` TIMESTAMP_LTZ(3) NOT NULL COMMENT 'When the detector produced this verdict (CURRENT_TIMESTAMP, an instant)'
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_web_gateway_log_windows_table]
}

resource "confluent_flink_statement" "create_web_gateway_decisions_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `web_gateway_decisions` (
      `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the 10-second window the decision was made on',
      `action` STRING COMMENT 'ROLLBACK or OBSERVE; anything else, null included, is an invalid answer',
      `target` STRING COMMENT 'Version for a ROLLBACK, otherwise null',
      `reason` STRING COMMENT 'The agent explanation, one or two sentences',
      `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
      `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
      PRIMARY KEY (`window_end`) NOT ENFORCED
    )
    DISTRIBUTED BY (`window_end`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.fields-include' = 'all',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_service_health_table]
}

resource "confluent_flink_statement" "create_payments_decisions_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `payments_decisions` (
      `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the 10-second window the decision was made on',
      `trigger` STRING NOT NULL COMMENT 'LATENCY_HIGH, TRAFFIC_HIGH or TRAFFIC_LOW',
      `action` STRING COMMENT 'ROLLBACK, INVESTIGATE_UPSTREAM or OBSERVE; anything else, null included, is an invalid answer',
      `target` STRING COMMENT 'Version for a ROLLBACK, otherwise null',
      `reason` STRING COMMENT 'The agent explanation, one or two sentences',
      `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
      `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
      PRIMARY KEY (`window_end`) NOT ENFORCED
    )
    DISTRIBUTED BY (`window_end`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.fields-include' = 'all',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_web_gateway_decisions_table]
}

resource "confluent_flink_statement" "create_ticket_verdicts_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `ticket_verdicts` (
      `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from support_tickets',
      `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
      `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
      `service_name` STRING COMMENT 'The service the ticket is about: always checkout',
      `priority` STRING COMMENT 'P1, P2 or P3, as the reporter set it: lab 5.1 writes the P1 rows from its P1 lane and the others from its non-P1 lane',
      `subject` STRING COMMENT 'The ticket subject line',
      `description` STRING COMMENT 'The ticket text: one to three sentences in English',
      `severity` STRING COMMENT 'The classifier verdict: HIGH or LOW; anything else, null included, is an invalid verdict, which lab 5.2 routes to ticket_triage',
      `reason` STRING COMMENT 'The classifier explanation, one or two sentences; lab 5.3 passes it to the responder',
      `raw_response` STRING COMMENT 'The full classifier answer, kept for debugging when parsing returns null',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_payments_decisions_table]
}

resource "confluent_flink_statement" "create_ticket_triage_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `ticket_triage` (
      `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from ticket_verdicts',
      `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
      `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
      `service_name` STRING COMMENT 'The service the ticket is about: always checkout',
      `priority` STRING COMMENT 'P1, P2 or P3, as the reporter set it, copied from ticket_verdicts',
      `subject` STRING COMMENT 'The ticket subject line',
      `description` STRING COMMENT 'The ticket text: one to three sentences in English',
      `severity` STRING COMMENT 'The classifier verdict: HIGH, or an invalid verdict (anything but HIGH or LOW, null included); lab 5.2 routes LOW to ticket_backlog',
      `reason` STRING COMMENT 'The classifier explanation, one or two sentences; lab 5.3 passes it to the responder',
      `raw_response` STRING COMMENT 'The full classifier answer, kept for debugging when parsing returns null',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_ticket_verdicts_table]
}

resource "confluent_flink_statement" "create_ticket_backlog_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `ticket_backlog` (
      `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from ticket_verdicts',
      `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
      `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
      `service_name` STRING COMMENT 'The service the ticket is about: always checkout',
      `priority` STRING COMMENT 'P1, P2 or P3, as the reporter set it, copied from ticket_verdicts',
      `subject` STRING COMMENT 'The ticket subject line',
      `description` STRING COMMENT 'The ticket text: one to three sentences in English',
      `severity` STRING NOT NULL COMMENT 'The classifier verdict: always LOW, since lab 5.2 routes only the LOW verdicts here',
      `reason` STRING COMMENT 'The classifier explanation, one or two sentences',
      `raw_response` STRING COMMENT 'The full classifier answer, kept for debugging when parsing returns null',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_ticket_triage_table]
}

resource "confluent_flink_statement" "create_checkout_decisions_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `checkout_decisions` (
      `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from support_tickets',
      `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
      `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
      `subject` STRING COMMENT 'The ticket subject line',
      `action` STRING COMMENT 'The agent decision: ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM; anything else, null included, is an invalid answer',
      `reason` STRING COMMENT 'The agent explanation, one or two sentences',
      `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
      `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
      PRIMARY KEY (`event_time`, `ticket_id`) NOT ENFORCED
    )
    DISTRIBUTED BY (`event_time`, `ticket_id`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.fields-include' = 'all',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_ticket_backlog_table]
}

resource "confluent_flink_statement" "create_cve_findings_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `cve_findings` (
      `event_time` TIMESTAMP(3) COMMENT 'When the scanner first reported the finding, copied from cve_scans',
      `finding_id` STRING COMMENT 'The id of the first report of the finding: SCAN- and six digits, e.g. SCAN-000123',
      `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
      `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx. The same CVE can be found in several repositories',
      `package` STRING COMMENT 'The vulnerable package, e.g. urllib3',
      `installed_version` STRING COMMENT 'The version the repository has',
      `fixed_version` STRING COMMENT 'The first version without the vulnerability',
      `cvss_score` DOUBLE COMMENT 'CVSS score, 0.0 to 10.0 with one decimal; critical at 9.0 or more, which lab 6.1 copies to critical_cves',
      `finding` STRING COMMENT 'What the scanner said: where the package sits and whether the vulnerable code is used',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_checkout_decisions_table]
}

resource "confluent_flink_statement" "create_critical_cves_table" {
  count = var.intermediate_tables ? 1 : 0

  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `critical_cves` (
      `event_time` TIMESTAMP(3) COMMENT 'When the scanner reported the finding, copied from cve_scans',
      `finding_id` STRING COMMENT 'The id of the first report of the finding: SCAN- and six digits, e.g. SCAN-000123',
      `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
      `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx. The same CVE can be found in several repositories',
      `package` STRING COMMENT 'The vulnerable package, e.g. urllib3',
      `installed_version` STRING COMMENT 'The version the repository has',
      `fixed_version` STRING COMMENT 'The first version without the vulnerability',
      `cvss_score` DOUBLE COMMENT 'CVSS score, always 9.0 or more: lab 6.1 copies only the critical findings, so a lower score here is a filter leak',
      `finding` STRING COMMENT 'What the scanner said: where the package sits and whether the vulnerable code is used',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_cve_findings_table]
}

resource "confluent_flink_statement" "create_code_security_decisions_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `code_security_decisions` (
      `event_time` TIMESTAMP(3) COMMENT 'When the scanner first reported the finding, copied from cve_scans',
      `finding_id` STRING COMMENT 'The id of the first report of the finding: SCAN- and six digits, e.g. SCAN-000123',
      `repository` STRING COMMENT 'The repository: web-gateway, checkout, payments, ci-tools or storefront-legacy (archived)',
      `cve_id` STRING COMMENT 'The CVE, fictional: CVE-2026-4xxxx',
      `cvss_score` DOUBLE COMMENT 'CVSS score, 9.0 or more, copied from cve_scans',
      `action` STRING COMMENT 'The agent decision: PATCH or DISMISS; anything else, null included, is an invalid answer',
      `reason` STRING COMMENT 'The agent explanation, one or two sentences',
      `commit_sha` STRING COMMENT 'The commit the patch agent answered with, 7 hex digits; null unless parsed, so a PATCH without one failed',
      `patch_started_at` TIMESTAMP(3) COMMENT 'When the patch agent started, from its reply; null unless parsed',
      `patch_finished_at` TIMESTAMP(3) COMMENT 'When the patch agent finished, from its reply; null unless parsed',
      `agent_input` STRING COMMENT 'The JSON object the agent was given, as the INSERT passed it to AI_RUN_AGENT',
      `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null',
      WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
      PRIMARY KEY (`event_time`, `finding_id`) NOT ENFORCED
    )
    DISTRIBUTED BY (`event_time`, `finding_id`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.fields-include' = 'all',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_critical_cves_table]
}

# The Real-Time Context Engine serves code_security_decisions (D-070), so a coding agent can ask
# about the security agent's decisions over MCP. It needs the topic, which the CREATE TABLE above
# makes, so it waits for that statement; nothing waits for it, so it stays off the chain. It is
# on in every environment, so var.region must be one where RTCE is offered (variables.tf).
# payments_decisions stays a Console step for attendees, as in the reference workshop.
# checkout_decisions gets none: nothing asks about the ticket decisions over RTCE (D-073).
resource "confluent_rtce_topic" "code_security_decisions" {
  cloud       = confluent_kafka_cluster.main.cloud
  region      = confluent_kafka_cluster.main.region
  description = "The security agent decisions on critical CVE scan findings in R-Taco repositories."
  topic_name  = "code_security_decisions"

  environment {
    id = var.environment_id
  }

  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }

  depends_on = [confluent_flink_statement.create_code_security_decisions_table]
}

# progress, the platform's running score (D-076): one row per use case, kept by the INSERT
# below. It comes after the eleven output tables, since its INSERT reads answer_key and the four
# decision tables, and before the model, so the tables stay together.
resource "confluent_flink_statement" "create_progress_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `progress` (
      `service_name` STRING NOT NULL COMMENT 'The use case this row scores, as answer_key names it: web-gateway, payments, checkout or code-security',
      `anomalies` INT NOT NULL COMMENT 'Anomalies in answer_key, each counted once by its first record, answered or not',
      `correct` INT NOT NULL COMMENT 'Anomalies whose decision has the expected action; a PATCH only if the patch did not fail',
      `wrong_action` INT NOT NULL COMMENT 'Anomalies whose decision has another action: an invalid or null one, OBSERVE on an incident, or a PATCH whose patch failed',
      `false_alarms` INT NOT NULL COMMENT 'Decisions that match no anomaly and do something: ROLLBACK, INVESTIGATE_UPSTREAM, SCALE_OUT or PATCH',
      PRIMARY KEY (`service_name`) NOT ENFORCED
    )
    DISTRIBUTED BY (`service_name`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'kafka.cleanup-policy' = 'delete',
      'kafka.consumer.isolation-level' = 'read-uncommitted',
      'kafka.retention.time' = '24 h',
      'scan.startup.mode' = 'earliest-offset',
      'value.fields-include' = 'all',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_code_security_decisions_table]
}

# CSP Hosted Flink Model Inference only: Confluent runs the model, so there is no
# connection and no cloud key. The name llm_textgen_model is what the agent SQL
# (sections 4 to 6 of the walkthrough) references.
locals {
  llm_textgen_with = join(", ", [
    "'provider' = 'confluent'",
    "'task' = 'text_generation'",
    "'confluent.model' = '${var.csp_hosted_model}'",
    "'confluent.params.max_tokens' = '50000'",
  ])
}

resource "confluent_flink_statement" "llm_textgen_model" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = "CREATE MODEL IF NOT EXISTS `${var.environment_name}`.`${confluent_kafka_cluster.main.display_name}`.`llm_textgen_model` INPUT (prompt STRING) OUTPUT (response STRING) WITH (${local.llm_textgen_with});"

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_progress_table]
}

# The progress INSERT (sql/insert_progress.sql, D-076): answer_key against the four decision
# tables, into progress. It runs in every environment, not behind deploy_labs: the score
# belongs to the platform, like the tables, and no lab writes it. Its copy is checked character
# for character, like the labs' (tests/test_platform_team_sync.py). It comes after the model,
# and the setup check's two statements come after it.
#
# A long-running INSERT, like the labs' INSERTs below: the same two properties, no `stopped`
# argument, and depends_on waits only until it is RUNNING. A change to its SQL replaces it (the
# provider's statement argument forces a new resource), and the new statement counts everything
# again from the earliest offsets and rewrites the four rows: progress is keyed by service_name,
# so nothing has to be emptied first. `uv run reset` never deletes it: it writes no lab output
# table and names no lab agent, tool or connection. `uv run reset-all` deletes it with every
# other running statement, and a plain apply starts it again, as it does the labs' INSERTs
# (D-071), so it needs no -replace. Not checked live.
resource "confluent_flink_statement" "insert_progress" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `progress`
    WITH
      anomalies AS (
        SELECT `trace_id`, `service_name`, `expected_action`, `started_at`, `deadline`
        FROM `answer_key`
        WHERE `ended_at` IS NULL
      ),
      metric_decisions AS (
        -- The two section 4 tables as one, each row with its table's service (D-098).
        SELECT `window_end`, 'web-gateway' AS `service_name`, `action` FROM `web_gateway_decisions`
        UNION ALL
        SELECT `window_end`, 'payments', `action` FROM `payments_decisions`
      ),
      incident_decisions AS (
        -- Each incident's earliest overlapping window.
        SELECT `service_name`, `trace_id`, `action`
        FROM (
          SELECT a.`service_name`, a.`trace_id`, d.`action`,
            ROW_NUMBER() OVER (PARTITION BY a.`service_name`, a.`trace_id` ORDER BY d.`window_end` ASC) AS rn
          FROM anomalies a
          JOIN metric_decisions d
            ON d.`service_name` = a.`service_name`
           AND d.`window_end` > a.`started_at`
           AND d.`window_end` - INTERVAL '10' SECOND < a.`deadline`
        )
        WHERE rn = 1
      ),
      scored AS (
        -- One row per anomaly. An anomaly with no decision counts in anomaly only.
        SELECT a.`service_name`, 1 AS anomaly,
          CASE WHEN i.`action` = a.`expected_action` THEN 1 ELSE 0 END AS correct,
          CASE WHEN i.`trace_id` IS NOT NULL AND i.`action` IS DISTINCT FROM a.`expected_action` THEN 1 ELSE 0 END AS wrong,
          0 AS false_alarm
        FROM anomalies a
        LEFT JOIN incident_decisions i
          ON i.`service_name` = a.`service_name` AND i.`trace_id` = a.`trace_id`
        WHERE a.`service_name` IN ('web-gateway', 'payments')
        UNION ALL
        SELECT a.`service_name`, 1,
          CASE WHEN t.`action` = a.`expected_action` THEN 1 ELSE 0 END,
          CASE WHEN t.`ticket_id` IS NOT NULL AND t.`action` IS DISTINCT FROM a.`expected_action` THEN 1 ELSE 0 END,
          0
        FROM anomalies a
        LEFT JOIN `checkout_decisions` t ON t.`ticket_id` = a.`trace_id`
        WHERE a.`service_name` = 'checkout'
        UNION ALL
        SELECT a.`service_name`, 1,
          CASE WHEN p.`action` = a.`expected_action` AND (p.`action` <> 'PATCH' OR p.`commit_sha` IS NOT NULL) THEN 1 ELSE 0 END,
          CASE WHEN p.`finding_id` IS NOT NULL
            AND (p.`action` IS DISTINCT FROM a.`expected_action` OR (p.`action` = 'PATCH' AND p.`commit_sha` IS NULL))
            THEN 1 ELSE 0 END,
          0
        FROM anomalies a
        LEFT JOIN `code_security_decisions` p ON p.`finding_id` = a.`trace_id`
        WHERE a.`service_name` = 'code-security'
        UNION ALL
        -- One row per false alarm: a decision that does something and matches no anomaly.
        SELECT d.`service_name`, 0, 0, 0, 1
        FROM metric_decisions d
        WHERE d.`action` IN ('ROLLBACK', 'INVESTIGATE_UPSTREAM')
          AND NOT EXISTS (
            SELECT 1 FROM anomalies a
            WHERE a.`service_name` = d.`service_name`
              AND d.`window_end` > a.`started_at`
              AND d.`window_end` - INTERVAL '10' SECOND < a.`deadline`
          )
        UNION ALL
        SELECT 'checkout', 0, 0, 0, 1
        FROM `checkout_decisions` t
        WHERE t.`action` IN ('ROLLBACK', 'SCALE_OUT', 'INVESTIGATE_UPSTREAM')
          AND NOT EXISTS (
            SELECT 1 FROM anomalies a
            WHERE a.`service_name` = 'checkout' AND a.`trace_id` = t.`ticket_id`
          )
        UNION ALL
        SELECT 'code-security', 0, 0, 0, 1
        FROM `code_security_decisions` p
        WHERE p.`action` = 'PATCH'
          AND NOT EXISTS (
            SELECT 1 FROM anomalies a
            WHERE a.`service_name` = 'code-security' AND a.`trace_id` = p.`finding_id`
          )
      )
    SELECT
      `service_name`,
      SUM(anomaly) AS `anomalies`,
      SUM(correct) AS `correct`,
      SUM(wrong) AS `wrong_action`,
      SUM(false_alarm) AS `false_alarms`
    FROM scored
    GROUP BY `service_name`;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.llm_textgen_model]
}

# hackathon_ready, the setup check (sql/hackathon_ready.sql): one record that `uv run
# validate-setup` and `uv run ops-wall --validate-setup` read back to prove a participant's card,
# keys and network. In every environment, not behind deploy_labs, after the progress INSERT.
# Infinite retention, because the INSERT below writes its record once, at apply time. The table
# is copied like the other tables, with whitespace normalized (tests/test_platform_team_sync.py).
resource "confluent_flink_statement" "create_hackathon_ready_table" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TABLE IF NOT EXISTS `hackathon_ready` (
      `status` STRING NOT NULL COMMENT 'OK when the record was written by the setup INSERT',
      `details` STRING NOT NULL COMMENT 'The message a participant sees once their setup can read the cluster'
    )
    DISTRIBUTED INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'kafka.cleanup-policy' = 'delete',
      'kafka.retention.time' = '0',
      'scan.startup.mode' = 'earliest-offset',
      'value.format' = 'avro-registry'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_progress]
}

# The setup check's record (sql/insert_hackathon_ready.sql), copied character for character like
# the progress INSERT. It is bounded: it writes one row and completes, as the CREATEs do, so
# Terraform runs it again only when the statement is re-created (after Confluent deletes a
# terminal statement, or with -replace). The topic then holds the record twice, and both readers
# show the latest. `uv run reset` and `uv run reset-all` never touch it: they match neither this
# statement nor the topic. The labs' statements come after it.
resource "confluent_flink_statement" "insert_hackathon_ready" {
  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `hackathon_ready` VALUES ('OK', 'If you can read this you are ready for the hackathon');
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_hackathon_ready_table]
}

# The labs' twenty statements, for a demo environment only (D-069): off unless deploy_labs
# is true, because attendees write these statements themselves in the workshop, in a shared
# environment too (D-085). Each is copied from its sql/ file, which holds one statement, from
# the statement's first line to its end (lab 6.1 is two files, the deduplication and the filter,
# D-088, and lab 6.2 two, the connection and the tool, D-070; lab 5.2's router is one statement
# set, D-089), and tests/test_platform_team_sync.py checks the copies character for character.
# The one difference is lab 6.2's endpoint, patch_agent_url.
#
# Turn deploy_labs on only while the environment's output topics are empty: in the apply that
# creates the environment, or right after `uv run reset` (or `uv run reset-all`, which empties
# the source topics too). Every INSERT reads from the earliest offset (D-071): 2.2, 2.5 and 6.1
# replay their sources, up to the 24 hours they keep, and so do the two classifier INSERTs
# (lab 5.1's two lanes) on support_tickets, through the model; the router (5.2) and the other agent
# INSERTs (4.3, 5.3 and 6.4) replay what those write. So the agents call the model for every
# replayed anomaly, ticket and critical finding, and 6.4 the patch agent for every PATCH.
# depends_on waits only until the statement before is RUNNING, not until it has caught up,
# which no longer matters: each agent INSERT catches up on whatever its table holds.
#
# Every statement here is replaced when its SQL changes (the provider's statement argument
# forces a new resource): a replaced INSERT replays into its output topic, and a replaced
# CREATE AGENT, CREATE TOOL or CREATE CONNECTION fails while its object exists, since an
# agent, like a table, outlives the statement that created it. They have no IF NOT EXISTS
# here, as in sql/. `uv run reset` deletes these statements, the completed CREATEs included,
# and drops the agents, the tool and the connection, so a plain apply runs all twenty
# again. `uv run reset-all` drops the same objects but deletes only the running statements,
# so after it re-apply with -replace on the six CREATE AGENT statements and lab 6.2's
# connection and tool: platform-team/demo/README.md, "Starting the demo over".

# Lab 2.2 (sql/web-gateway/02_insert_service_error_rate.sql): web-gateway's error-rate rule, written to service_error_rate.
resource "confluent_flink_statement" "insert_service_error_rate" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `service_error_rate`
    WITH enriched AS (
      SELECT
        m.service_name,
        m.event_time,
        m.traffic_count,
        m.error_count,
        d.version,
        d.previous_version,
        d.deployed_at,
        d.last_change
      FROM `service_metrics` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ m
      JOIN `service_deployments` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
        FOR SYSTEM_TIME AS OF m.event_time AS d
        ON m.service_name = d.service_name
      WHERE m.service_name = 'web-gateway'
    ),
    windowed AS (
      SELECT
        window_start,
        window_end,
        SUM(traffic_count) AS traffic_count,
        SUM(error_count) AS error_count,
        LAST_VALUE(version) AS version,
        LAST_VALUE(previous_version) AS previous_version,
        LAST_VALUE(last_change) AS last_change,
        TIMESTAMPDIFF(SECOND, LAST_VALUE(deployed_at), window_end) AS seconds_since_deploy
      FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
      GROUP BY window_start, window_end, service_name
    )
    SELECT
      window_start,
      window_end,
      traffic_count,
      error_count,
      CAST(error_count AS DOUBLE) / NULLIF(traffic_count, 0) AS error_rate,
      CASE
        WHEN traffic_count > 0 AND error_count >= 0.25 * traffic_count THEN 'HIGH'
        ELSE 'NORMAL'
      END AS error_status,
      version,
      previous_version,
      last_change,
      seconds_since_deploy,
      -- When this row's verdict was made: an instant (TIMESTAMP_LTZ), evaluated per row, as in
      -- service_health. Its gap to window_end is the real-time delay: the window has to close.
      CURRENT_TIMESTAMP AS detected_at
    FROM windowed;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_hackathon_ready]
}

# Lab 2.5 (sql/payments/02_insert_service_health.sql): payments' ARIMA detection, written to service_health.
resource "confluent_flink_statement" "insert_service_health" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `service_health`
    WITH enriched AS (
      SELECT
        m.event_time,
        m.service_name,
        m.traffic_count,
        m.latency_ms,
        d.version,
        d.previous_version,
        d.deployed_at,
        d.last_change,
        d.ready_replicas,
        d.tier
      FROM `service_metrics` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ m
      JOIN `service_deployments` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
        FOR SYSTEM_TIME AS OF m.event_time AS d
        ON m.service_name = d.service_name
      WHERE m.service_name = 'payments'
    ),
    windowed AS (
      SELECT
        window_start,
        window_end,
        window_time,
        service_name,
        SUM(traffic_count) AS traffic_count,
        AVG(latency_ms) AS avg_latency_ms,
        LAST_VALUE(version) AS version,
        LAST_VALUE(previous_version) AS previous_version,
        LAST_VALUE(last_change) AS last_change,
        TIMESTAMPDIFF(SECOND, LAST_VALUE(deployed_at), window_end) AS seconds_since_deploy,
        LAST_VALUE(ready_replicas) AS ready_replicas,
        LAST_VALUE(tier) AS tier
      FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
      GROUP BY window_start, window_end, window_time, service_name
    ),
    anomaly AS (
      SELECT
        *,
        ML_DETECT_ANOMALIES(
          avg_latency_ms, window_time,
          JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 360, 'confidencePercentage' VALUE 99.95, 'enableStl' VALUE FALSE, 'p' VALUE 1, 'd' VALUE 0, 'q' VALUE 0)
        ) OVER (PARTITION BY service_name ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS latency_result,
        ML_DETECT_ANOMALIES(
          CAST(traffic_count AS DOUBLE), window_time,
          JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 360, 'confidencePercentage' VALUE 99.95, 'enableStl' VALUE FALSE, 'p' VALUE 1, 'd' VALUE 0, 'q' VALUE 0)
        ) OVER (PARTITION BY service_name ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS traffic_result
      FROM windowed
    )
    SELECT
      service_name,
      window_start,
      window_end,
      traffic_count,
      avg_latency_ms,
      version,
      previous_version,
      last_change,
      seconds_since_deploy,
      ready_replicas,
      tier,
      CASE
        WHEN latency_result.is_anomaly IS NULL THEN 'WARMING_UP'
        WHEN latency_result.is_anomaly AND latency_result.actual_value > latency_result.upper_bound THEN 'HIGH'
        ELSE 'NORMAL'
      END AS latency_status,
      latency_result.forecast_value AS expected_latency_ms,
      latency_result.upper_bound AS latency_upper_bound,
      CASE
        WHEN traffic_result.is_anomaly IS NULL THEN 'WARMING_UP'
        WHEN traffic_result.is_anomaly AND traffic_result.actual_value > traffic_result.upper_bound THEN 'HIGH'
        WHEN traffic_result.is_anomaly AND traffic_result.actual_value < traffic_result.lower_bound THEN 'LOW'
        ELSE 'NORMAL'
      END AS traffic_status,
      traffic_result.forecast_value AS expected_traffic_count,
      traffic_result.lower_bound AS traffic_lower_bound,
      traffic_result.upper_bound AS traffic_upper_bound,
      -- When this row's verdict was made: an instant (TIMESTAMP_LTZ), evaluated per row. The
      -- workspace shows it in your time zone, while the window columns are UTC; put
      -- SET 'sql.local-time-zone' = 'UTC'; in front of the query to see both in UTC. Its gap to
      -- window_end is the real-time delay: the window has to close and the watermark pass.
      CURRENT_TIMESTAMP AS detected_at
    FROM anomaly;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_service_error_rate]
}

# Lab 4.3 (sql/web-gateway/04_insert_web_gateway_log_windows.sql): web-gateway's log lines rolled up per
# 10-second window (TUMBLE + LISTAGG), read by the release agent's INSERT below (D-102).
resource "confluent_flink_statement" "insert_web_gateway_log_windows" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `web_gateway_log_windows`
    WITH logs AS (
      SELECT * FROM `web_gateway_logs` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
    )
    SELECT
      window_start,
      window_end,
      LISTAGG(`message`, ' | ') AS log_lines
    FROM TABLE(TUMBLE(TABLE logs, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
    GROUP BY window_start, window_end;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_service_health]
}

# Lab 4.2 (sql/web-gateway/05_create_agent_release_agent.sql): the release agent, web-gateway's agent (D-072, D-102).
resource "confluent_flink_statement" "create_release_agent" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE AGENT `release_agent`
    USING MODEL `llm_textgen_model`
    USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
    - action: "ROLLBACK" or "OBSERVE"
    - target: the version to roll back to, copied from previous_version, if action is ROLLBACK; otherwise null
    - reason: one or two sentences, plain text on one line, under 500 characters
    Use null for a value that does not apply. Never omit a key, never write an empty string.

    Correct ROLLBACK example:
    {"action":"ROLLBACK","target":"3.4.3","reason":"Web-gateway failed 206 of 500 requests in this window, an error rate of 41.2 percent against a threshold of 25 percent, and the log lines show ERROR lines with a NullPointerException in the gateway code right after a DEPLOY. Returning to 3.4.3 is the fastest safe fix."}

    Correct OBSERVE example:
    {"action":"OBSERVE","target":null,"reason":"Web-gateway failed 198 of 500 requests in this window, an error rate of 39.6 percent against a threshold of 25 percent, but a release just went live and the log lines are all normal INFO requests with no exceptions, so this is a network fault for the network team, not the release. Keep watching."}

    Correct OBSERVE example:
    {"action":"OBSERVE","target":null,"reason":"Web-gateway failed 203 of 500 requests in this window, an error rate of 40.6 percent against a threshold of 25 percent, but the last change is already ROLLBACK, so the bad release has been reverted and this window is its tail. Keep watching."}

    ---

    You are the release reliability engineer on call for R-Taco, an online store running three microservices on Kubernetes. The service you watch is web-gateway. Each input is one JSON object for one 10-second window of web-gateway that has just breached a fixed threshold: at least 25 percent of its requests in the window failed (trigger is ERROR_RATE_HIGH). The input also carries log_lines, the log web-gateway itself wrote for that window, so you can see whether the failures come from web-gateway code. Decide what the on-call team should do about the release.

    DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
    1. ROLLBACK — only when ALL THREE hold: log_lines has ERROR lines with an exception from web-gateway code, last_change is DEPLOY, and previous_version is not null. Exceptions in the log during a breach are the fingerprint of a bad release. Copy previous_version into target exactly as given.
    2. OBSERVE — everything rule 1 does not cover: the log_lines are all normal INFO request lines with no exceptions, so the failures are not web-gateway code and the release is not to blame (requests lost to a network fault never reach web-gateway, so it logs nothing unusual: a job for the network team); or there was no deploy; or there is no previous version to return to. Keep watching.

    STRICT VALUES — action must be exactly ROLLBACK or OBSERVE, with no extra words. target is null unless action is ROLLBACK. Use only the information given in the input; never invent a value, a version or a service name.'
    WITH (
      'handle_exception' = 'continue',
      'max_consecutive_failures' = '3',
      'request_timeout' = '60'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_web_gateway_log_windows]
}

# Lab 4.2 (sql/payments/03_create_agent_health_agent.sql): the health agent, payments' agent (D-072).
resource "confluent_flink_statement" "create_health_agent" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE AGENT `health_agent`
    USING MODEL `llm_textgen_model`
    USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
    - action: "ROLLBACK", "INVESTIGATE_UPSTREAM" or "OBSERVE"
    - target: the version to roll back to, copied from previous_version, if action is ROLLBACK; otherwise null
    - reason: one or two sentences, plain text on one line, under 500 characters
    Use null for a value that does not apply. Never omit a key, never write an empty string.

    Correct ROLLBACK example:
    {"action":"ROLLBACK","target":"2.9.4","reason":"Payments latency is 893 ms against an expected 226 ms and the current version went live 10 seconds ago. Returning to 2.9.4 is the fastest safe fix."}

    Correct INVESTIGATE_UPSTREAM example:
    {"action":"INVESTIGATE_UPSTREAM","target":null,"reason":"Payments received 31 requests in this window against an expected 298, a collapse rather than a surge. Adding replicas cannot help when work is not arriving, so the caller has to be investigated."}

    Correct OBSERVE example:
    {"action":"OBSERVE","target":null,"reason":"Payments is at 374 requests per window against an expected 301 and an upper bound of 368, a marginal overshoot. No surge is expected, so more traffic than forecast is noise or the rebound after a drop, and there is no capacity action to take."}

    Correct OBSERVE example:
    {"action":"OBSERVE","target":null,"reason":"Payments latency is 251 ms against an upper bound of 248 ms and the last deploy went live 41 minutes ago, so there is no recent release to roll back. A single window this close to the band is more likely to be noise than a real regression."}

    ---

    You are the reliability engineer on call for R-Taco, an online store running three microservices on Kubernetes. The service you watch is payments, which normally takes about 300 requests per window on 2 replicas. Each input is one JSON object for one 10-second window of health data for payments that a trained statistical detector has just flagged (ML_DETECT_ANOMALIES, which compares the measured latency and request count with a forecast and a confidence band learned from the recent history of this service). trigger says what was flagged. TRAFFIC_LOW means fewer requests than expected. TRAFFIC_HIGH means more requests than expected. LATENCY_HIGH means the average latency is above its band while the request count is not flagged, so this is not a load problem. No traffic surge is expected at R-Taco: more requests than forecast are either noise or the rebound right after a drop, and there is no capacity action to take for them. Decide what the on-call team should do.

    DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
    1. INVESTIGATE_UPSTREAM — the trigger is TRAFFIC_LOW. A collapse in requests means work is not arriving, so the caller or the upstream dependency has to be investigated, even when a deploy went live minutes ago.
    2. ROLLBACK — the trigger is LATENCY_HIGH and ALL THREE hold: last_change is DEPLOY, seconds_since_deploy is less than 600, and previous_version is not null. A deploy in the last ten minutes is the prime suspect for a latency regression. Copy previous_version into target exactly as given.
    3. OBSERVE — everything rules 1 and 2 do not cover: the trigger is TRAFFIC_HIGH, since more requests than forecast are noise or the rebound after a drop, not a load problem; or the trigger is LATENCY_HIGH and there was no deploy, the deploy is older than 600 seconds, or there is no previous version to return to. Keep watching.

    STRICT VALUES — action must be exactly ROLLBACK, INVESTIGATE_UPSTREAM or OBSERVE, with no extra words. target is null unless action is ROLLBACK. Use only the numbers given in the input; never invent a value, a version or a service name.'
    WITH (
      'handle_exception' = 'continue',
      'max_consecutive_failures' = '3',
      'request_timeout' = '60'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_release_agent]
}

# Lab 4.3 (sql/web-gateway/07_insert_web_gateway_decisions.sql): web-gateway's error-rate breaches, joined to their
# log windows (D-102), to the release
# agent. Lab 4.3 is two INSERTs, one per use case (D-072).
resource "confluent_flink_statement" "insert_release_agent" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `web_gateway_decisions`
    SELECT
      `window_end`,
      UPPER(TRIM(JSON_VALUE(`answer`, '$.action'))),
      NULLIF(TRIM(JSON_VALUE(`answer`, '$.target')), 'N/A'),
      TRIM(JSON_VALUE(`answer`, '$.reason')),
      `agent_input`,
      `raw_response`
    FROM (
      SELECT
        h.`window_end`, h.`agent_input`,
        a.`agent_response` AS `raw_response`,
        REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
      FROM (
        SELECT /*+ STATE_TTL('e'='1h', 'w'='1h') */
          e.`window_end`,
          JSON_OBJECT(
            KEY 'service_name' VALUE 'web-gateway',
            KEY 'trigger' VALUE 'ERROR_RATE_HIGH',
            KEY 'error_rate_pct' VALUE ROUND(e.`error_rate` * 100, 1),
            KEY 'threshold_pct' VALUE 25,
            KEY 'error_count' VALUE e.`error_count`,
            KEY 'traffic_count' VALUE e.`traffic_count`,
            KEY 'last_change' VALUE e.`last_change`,
            KEY 'previous_version' VALUE e.`previous_version`,
            KEY 'log_lines' VALUE w.`log_lines`
          ) AS `agent_input`
        FROM `service_error_rate` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ e
        JOIN `web_gateway_log_windows` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ w
          ON e.`window_end` = w.`window_end`
        WHERE e.`error_status` = 'HIGH'
      ) h,
      LATERAL TABLE(AI_RUN_AGENT(
        'release_agent',
        h.`agent_input`
      )) AS a(`agent_status`, `agent_response`)
    ) r;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_health_agent]
}

# Lab 4.3 (sql/payments/05_insert_payments_decisions.sql): every payments anomaly to the health agent, with
# the trigger worked out once, traffic before latency (D-072).
resource "confluent_flink_statement" "insert_health_agent" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `payments_decisions`
    SELECT
      `window_end`,
      JSON_VALUE(`agent_input`, '$.trigger'),
      UPPER(TRIM(JSON_VALUE(`answer`, '$.action'))),
      NULLIF(TRIM(JSON_VALUE(`answer`, '$.target')), 'N/A'),
      TRIM(JSON_VALUE(`answer`, '$.reason')),
      `agent_input`,
      `raw_response`
    FROM (
      SELECT
        h.`window_end`, h.`agent_input`,
        a.`agent_response` AS `raw_response`,
        REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
      FROM (
        SELECT
          `window_end`,
          JSON_OBJECT(
            KEY 'service_name' VALUE `service_name`,
            KEY 'tier' VALUE `tier`,
            KEY 'trigger' VALUE CASE
              WHEN `traffic_status` = 'LOW' THEN 'TRAFFIC_LOW'
              WHEN `traffic_status` = 'HIGH' THEN 'TRAFFIC_HIGH'
              ELSE 'LATENCY_HIGH'
            END,
            KEY 'avg_latency_ms' VALUE ROUND(`avg_latency_ms`, 1),
            KEY 'expected_latency_ms' VALUE ROUND(`expected_latency_ms`, 1),
            KEY 'latency_upper_bound' VALUE ROUND(`latency_upper_bound`, 1),
            KEY 'traffic_count' VALUE `traffic_count`,
            KEY 'expected_traffic_count' VALUE ROUND(`expected_traffic_count`, 0),
            KEY 'traffic_lower_bound' VALUE ROUND(`traffic_lower_bound`, 0),
            KEY 'traffic_upper_bound' VALUE ROUND(`traffic_upper_bound`, 0),
            KEY 'last_change' VALUE `last_change`,
            KEY 'seconds_since_deploy' VALUE `seconds_since_deploy`,
            KEY 'previous_version' VALUE `previous_version`
          ) AS `agent_input`
        FROM `service_health` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
        WHERE `latency_status` = 'HIGH' OR `traffic_status` IN ('HIGH', 'LOW')
      ) h,
      LATERAL TABLE(AI_RUN_AGENT(
        'health_agent',
        h.`agent_input`
      )) AS a(`agent_status`, `agent_response`)
    ) r;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_release_agent]
}

# Lab 5.1 (sql/checkout/02_create_agent_p1_ticket_classifier.sql): the P1 ticket classifier, the P1 lane's agent (D-089).
resource "confluent_flink_statement" "create_p1_ticket_classifier" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE AGENT `p1_ticket_classifier`
    USING MODEL `llm_textgen_model`
    USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
    - severity: "HIGH" or "LOW"
    - reason: one or two sentences, plain text on one line, under 500 characters
    Use null for a value that does not apply. Never omit a key, never write an empty string.

    Correct HIGH example:
    Input: {"ticket_id":"INC0041861","source":"SERVICENOW","priority":"P1","subject":"Checkout crawling since the campaign email went out","description":"Since the campaign email went out at 18:35, checkout takes over a minute to load for all customers, and most of them give up before the order goes through. We have 80 complaints about the slowness already."}
    {"severity":"HIGH","reason":"All customers have waited over a minute for checkout since 18:35 and most give up before the order goes through, so many customers cannot buy right now."}

    Correct LOW example:
    Input: {"ticket_id":"ZD-48203","source":"ZENDESK","priority":"P1","subject":"Saved cards not loading for me","description":"My saved cards do not show up at checkout, so I have to type my card number in every time. Is something wrong with my account?"}
    {"severity":"LOW","reason":"One customer does not see their saved cards and can still pay by typing the card number, so checkout works."}

    Correct LOW example:
    Input: {"ticket_id":"ZD-48209","source":"ZENDESK","priority":"P1","subject":"URGENT!!! DISCOUNT CODE NOT WORKING","description":"My code SPRING10 does not apply on order RS-484018. I am losing money on every minute of this, fix it NOW."}
    {"severity":"LOW","reason":"One customer cannot apply a discount code to one order, and checkout works: they can still buy. The capitals and the urgent wording do not make it HIGH."}

    ---

    You are the service desk triage engineer for R-Taco, an online store, and you look after its checkout service. Each input is one JSON object, one support ticket about checkout from Zendesk or ServiceNow: ticket_id, source, priority, subject and description. Every ticket below was marked P1 by whoever filed it, and reporters over-prioritise: a customer who cannot use a discount code files a P1 as readily as a shop where nobody can pay. Decide how severe each ticket really is.

    DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
    1. HIGH — the ticket reports that many customers cannot complete checkout or pay, right now. It speaks for many customers (everyone, every order, every payment, a queue of callers), not only for the person who filed it.
    2. LOW — everything else: one customer, a question, a request, something cosmetic. A problem only the reporter has is LOW, even when they cannot buy. Capitals, exclamation marks, the word "urgent" or the P1 itself never make a ticket HIGH.

    STRICT VALUES — severity must be exactly HIGH or LOW, with no extra words. Use only what the ticket says; never invent customers, numbers or causes.'
    WITH (
      'handle_exception' = 'continue',
      'max_consecutive_failures' = '3',
      'request_timeout' = '60'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_health_agent]
}

# Lab 5.1 (sql/checkout/03_create_agent_non_p1_ticket_classifier.sql): the non-P1 ticket classifier, the second lane's
# agent (D-089).
resource "confluent_flink_statement" "create_non_p1_ticket_classifier" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE AGENT `non_p1_ticket_classifier`
    USING MODEL `llm_textgen_model`
    USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
    - severity: "HIGH" or "LOW"
    - reason: one or two sentences, plain text on one line, under 500 characters
    Use null for a value that does not apply. Never omit a key, never write an empty string.

    Correct HIGH example:
    Input: {"ticket_id":"INC0041893","source":"SERVICENOW","priority":"P3","subject":"Terms box at the last checkout step will not tick","description":"Sorry if someone already reported this. Since 12:15 the box to accept the terms at the last step of checkout will not tick, for everyone who has tried, our own staff included, and the Pay button stays off without it. Not sure it needs anyone today."}
    {"severity":"HIGH","reason":"Since 12:15 nobody can tick the terms box, so the Pay button stays off for everyone and many customers cannot pay right now. The calm wording and the P3 do not make it LOW."}

    Correct LOW example:
    Input: {"ticket_id":"ZD-48236","source":"ZENDESK","priority":"P2","subject":"Card declined once by the payment provider","description":"My first payment for order RS-488204 was declined by the payment provider, and it went through when I tried the same card again a minute later. Is something wrong with my card?"}
    {"severity":"LOW","reason":"One customer had one payment declined and could pay on the second try, so checkout works. Naming the payment provider does not make it HIGH."}

    Correct LOW example:
    Input: {"ticket_id":"ZD-48240","source":"ZENDESK","priority":"P3","subject":"Delivery note box cuts my text short","description":"The delivery instructions box at checkout stops at 50 characters, so I could not fit both the gate code and the floor number. Could it take a little more?"}
    {"severity":"LOW","reason":"One customer wants room for a longer delivery note and could still buy, so checkout works."}

    ---

    You are the service desk triage engineer for R-Taco, an online store, and you look after its checkout service. Each input is one JSON object, one support ticket about checkout from Zendesk or ServiceNow: ticket_id, source, priority, subject and description. Every ticket below was filed as P2 or P3 by whoever filed it, and reporters sometimes file a real outage low: they word it calmly, or blame a provider and leave it at that. Decide how severe each ticket really is.

    DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
    1. HIGH — the ticket reports that many customers cannot complete checkout or pay, right now. It speaks for many customers (everyone, every order, every payment, a queue of callers), not only for the person who filed it. Calm wording, blaming a provider or the P2 or P3 itself never make a ticket LOW.
    2. LOW — everything else: one customer, a question, a request, something cosmetic. A problem only the reporter has is LOW, even when they cannot buy. A provider named in a ticket about one customer does not make it HIGH.

    STRICT VALUES — severity must be exactly HIGH or LOW, with no extra words. Use only what the ticket says; never invent customers, numbers or causes.'
    WITH (
      'handle_exception' = 'continue',
      'max_consecutive_failures' = '3',
      'request_timeout' = '60'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_p1_ticket_classifier]
}

# Lab 5.1 (sql/checkout/04_insert_ticket_verdicts_p1.sql): every P1 to the P1 classifier, its verdict to
# ticket_verdicts.
resource "confluent_flink_statement" "insert_p1_ticket_classifier" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `ticket_verdicts`
    SELECT
      `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`,
      UPPER(TRIM(JSON_VALUE(`answer`, '$.severity'))),
      TRIM(JSON_VALUE(`answer`, '$.reason')),
      `raw_response`
    FROM (
      SELECT
        t.`event_time`, t.`ticket_id`, t.`source`, t.`service_name`, t.`priority`, t.`subject`, t.`description`,
        a.`agent_response` AS `raw_response`,
        REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
      FROM (
        SELECT *
        FROM `support_tickets` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
        WHERE `priority` = 'P1'
      ) t,
      LATERAL TABLE(AI_RUN_AGENT(
        'p1_ticket_classifier',
        JSON_OBJECT(
          KEY 'ticket_id' VALUE t.`ticket_id`,
          KEY 'source' VALUE t.`source`,
          KEY 'priority' VALUE t.`priority`,
          KEY 'subject' VALUE t.`subject`,
          KEY 'description' VALUE t.`description`
        )
      )) AS a(`agent_status`, `agent_response`)
    ) r;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_non_p1_ticket_classifier]
}

# Lab 5.1 (sql/checkout/05_insert_ticket_verdicts_non_p1.sql): every P2 and P3 to the non-P1 classifier,
# its verdict to ticket_verdicts.
resource "confluent_flink_statement" "insert_non_p1_ticket_classifier" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `ticket_verdicts`
    SELECT
      `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`,
      UPPER(TRIM(JSON_VALUE(`answer`, '$.severity'))),
      TRIM(JSON_VALUE(`answer`, '$.reason')),
      `raw_response`
    FROM (
      SELECT
        t.`event_time`, t.`ticket_id`, t.`source`, t.`service_name`, t.`priority`, t.`subject`, t.`description`,
        a.`agent_response` AS `raw_response`,
        REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
      FROM (
        SELECT *
        FROM `support_tickets` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
        WHERE `priority` <> 'P1'
      ) t,
      LATERAL TABLE(AI_RUN_AGENT(
        'non_p1_ticket_classifier',
        JSON_OBJECT(
          KEY 'ticket_id' VALUE t.`ticket_id`,
          KEY 'source' VALUE t.`source`,
          KEY 'priority' VALUE t.`priority`,
          KEY 'subject' VALUE t.`subject`,
          KEY 'description' VALUE t.`description`
        )
      )) AS a(`agent_status`, `agent_response`)
    ) r;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_p1_ticket_classifier]
}

# Lab 5.2 (sql/checkout/08_insert_ticket_triage_and_backlog.sql): the router, one statement set, HIGH and invalid
# verdicts (a classifier's INVALID_CHECK_..._OUTPUT value, D-093) to ticket_triage and LOW to ticket_backlog (D-089). Its one statement runs both INSERTs. Not
# checked live: that the provider accepts a statement set (Confluent Cloud ran one on
# 2026-12-03).
resource "confluent_flink_statement" "insert_ticket_triage_and_backlog" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    EXECUTE STATEMENT SET
    BEGIN
      INSERT INTO `ticket_triage`
      SELECT `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`, `severity`, `reason`, `raw_response`
      FROM `ticket_verdicts` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
      WHERE `severity` IS DISTINCT FROM 'LOW';

      INSERT INTO `ticket_backlog`
      SELECT `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`, `severity`, `reason`, `raw_response`
      FROM `ticket_verdicts` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
      WHERE `severity` = 'LOW';
    END;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_non_p1_ticket_classifier]
}

# Lab 5.3 (sql/checkout/09_create_agent_ticket_responder.sql): the ticket responder.
resource "confluent_flink_statement" "create_ticket_responder" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE AGENT `ticket_responder`
    USING MODEL `llm_textgen_model`
    USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
    - action: "ROLLBACK", "SCALE_OUT" or "INVESTIGATE_UPSTREAM"
    - reason: one or two sentences, plain text on one line, under 500 characters
    Use null for a value that does not apply. Never omit a key, never write an empty string.

    Correct ROLLBACK example:
    Input: {"ticket_id":"ZD-48244","source":"ZENDESK","priority":"P3","subject":"Tapping Pay in the app does nothing","description":"Since the app update went out at 06:45, tapping Pay in the R-Taco app does nothing for anyone we have asked, so nobody can order from the app. The website still works, so I filed it low.","classifier_said":"Since 06:45 tapping Pay does nothing for every app customer, so many customers cannot pay right now."}
    {"action":"ROLLBACK","reason":"Paying in the app has failed for everyone since the app update went out at 06:45, so that release is the cause. Rolling it back is the fastest fix."}

    Correct SCALE_OUT example:
    Input: {"ticket_id":"INC0041864","source":"SERVICENOW","priority":"P1","subject":"Checkout times out during the flash sale","description":"Since the sale started at 14:10, checkout spins for a minute and then times out, for every customer we have talked to.","classifier_said":"Checkout has timed out for every customer since 14:10, so many customers cannot buy right now."}
    {"action":"SCALE_OUT","reason":"Checkout has been timing out for every customer since the flash sale started at 14:10, so it cannot keep up with the load. More capacity is the fastest fix."}

    Correct INVESTIGATE_UPSTREAM example:
    Input: {"ticket_id":"INC0041867","source":"SERVICENOW","priority":"P1","subject":"Payment provider rejecting every payment","description":"Since 11:30, every payment attempt comes back from the payment provider with error E2210, whatever the card. Customers reach the last step and cannot pay.","classifier_said":"Every payment attempt has failed since 11:30 and customers cannot pay at the last step, so many customers cannot pay right now."}
    {"action":"INVESTIGATE_UPSTREAM","reason":"Every payment since 11:30 comes back from the payment provider with error E2210, whatever the card, so the fault is at the provider and not in checkout. The provider has to be investigated first."}

    ---

    You are the incident commander for R-Taco, an online store, and you own its checkout service. Each input is one JSON object, one support ticket about checkout from Zendesk or ServiceNow: ticket_id, source, priority, subject, description and classifier_said, what the classifier said. Each ticket below has already been classified high severity by a classifier, whose reason comes with it: many customers cannot complete checkout or pay, right now. Whatever priority its reporter gave it, it is an outage, and the priority never changes the fix. Recommend the one action that fixes it fastest.

    DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
    1. ROLLBACK — the failure is tied to a release, an update, a deploy or a new version. Undoing the change is the fastest fix.
    2. SCALE_OUT — checkout is slow or timing out under heavy load: a sale, a campaign, a peak or a rush. More capacity is the fastest fix.
    3. INVESTIGATE_UPSTREAM — payments fail at a payment provider or a payment gateway. The fault is outside checkout, so the fix starts with the provider.

    STRICT VALUES — action must be exactly ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM, with no extra words. Use only what the ticket and the classifier say; never invent a cause, a version or a number.'
    WITH (
      'handle_exception' = 'continue',
      'max_consecutive_failures' = '3',
      'request_timeout' = '60'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_ticket_triage_and_backlog]
}

# Lab 5.3 (sql/checkout/11_insert_checkout_decisions.sql): every HIGH verdict to the responder, its answer to checkout_decisions (D-073).
resource "confluent_flink_statement" "insert_ticket_responder" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `checkout_decisions`
    SELECT
      `event_time`,
      `ticket_id`,
      `source`,
      `subject`,
      UPPER(TRIM(JSON_VALUE(`answer`, '$.action'))),
      TRIM(JSON_VALUE(`answer`, '$.reason')),
      `agent_input`,
      `raw_response`
    FROM (
      SELECT
        tr.`event_time`, tr.`ticket_id`, tr.`source`, tr.`subject`, tr.`agent_input`,
        a.`agent_response` AS `raw_response`,
        REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
      FROM (
        SELECT
          `event_time`,
          `ticket_id`,
          `source`,
          `subject`,
          JSON_OBJECT(
            KEY 'ticket_id' VALUE `ticket_id`,
            KEY 'source' VALUE `source`,
            KEY 'priority' VALUE `priority`,
            KEY 'subject' VALUE `subject`,
            KEY 'description' VALUE `description`,
            KEY 'classifier_said' VALUE `reason`
          ) AS `agent_input`
        FROM `ticket_triage` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
        WHERE `severity` = 'HIGH'
      ) tr,
      LATERAL TABLE(AI_RUN_AGENT(
        'ticket_responder',
        tr.`agent_input`
      )) AS a(`agent_status`, `agent_response`)
    ) r;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_ticket_responder]
}

# Lab 6.1 (sql/code-security/02_insert_cve_findings.sql), its first statement: the
# first report of each finding, (repository, cve_id, package), kept in cve_findings (D-088).
resource "confluent_flink_statement" "insert_cve_findings" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `cve_findings`
    SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
      `fixed_version`, `cvss_score`, `finding`
    FROM (
      SELECT *,
        ROW_NUMBER() OVER (
          PARTITION BY `repository`, `cve_id`, `package`
          ORDER BY `event_time` ASC
        ) AS `rn`
      FROM `cve_scans`
    )
    WHERE `rn` = 1;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_ticket_responder]
}

# Lab 6.1 (sql/code-security/04_insert_critical_cves.sql), its second statement: the
# critical findings, copied from cve_findings to critical_cves.
resource "confluent_flink_statement" "insert_critical_cves" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `critical_cves`
    SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
      `fixed_version`, `cvss_score`, `finding`
    FROM `cve_findings`
    WHERE `cvss_score` >= 9.0;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.insert_cve_findings]
}

# Lab 6.2 (sql/code-security/05_create_connection_patch_agent_connection.sql), its first statement:
# the connection to the presenter's patch-agent. Its endpoint is patch_agent_url, the tunnel's
# URL, in place of the file's placeholder: the one place a copy differs from its file. The
# password is in the SQL text, as in the file, and so in the state and the Console: Flink
# requires a username and a password on an A2A connection, and patch-agent checks neither.
# A new patch_agent_url changes the statement, so Terraform replaces it, and CREATE CONNECTION
# fails while the connection exists (ALTER CONNECTION changes only credentials): drop it first,
# then apply with -replace (demo/README.md, "Starting the demo over").
resource "confluent_flink_statement" "create_patch_agent_connection" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE CONNECTION `patch_agent_connection`
    WITH (
      'type' = 'a2a',
      'endpoint' = '${var.patch_agent_url}',
      'username' = 'workshop',
      'password' = 'workshop'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  # A precondition, not a validation on patch_agent_url: a validation can read deploy_labs
  # only from Terraform 1.9. The demo root requires the URL, so there it never fails.
  lifecycle {
    precondition {
      condition     = var.patch_agent_url != ""
      error_message = "deploy_labs needs patch_agent_url: the URL of the tunnel in front of the presenter's `uv run patch-agent`, which lab 6.2's connection points at (demo/README.md)."
    }
  }

  # On its own, with the labs off, insert_critical_cves has no instance, but its block is still
  # a node in Terraform's graph, with its own depends_on: so the connection still waits for the
  # progress INSERT and every platform statement before it, as the one chain wants (D-037).
  # Checked offline (D-079), in a mocked `terraform test` apply of shared-env/ with a URL and
  # TF_LOG=trace: in the apply graph the connection waits on insert_critical_cves' (expand)
  # node, that on insert_cve_findings', that on insert_ticket_responder's, and so on back to the
  # insert_progress instance; the walk starts the connection only once insert_progress and the
  # thirteen empty lab nodes have finished.
  depends_on = [confluent_flink_statement.insert_critical_cves]
}

# Lab 6.2 (sql/code-security/06_create_tool_patch_agent_tool.sql), its second statement: the patch agent as a tool.
resource "confluent_flink_statement" "create_patch_agent_tool" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE TOOL `patch_agent_tool`
    USING CONNECTION `patch_agent_connection`
    WITH (
      'type' = 'a2a',
      'agent_card_path' = '/.well-known/agent-card.json',
      'request_timeout' = '30',
      'max_retries' = '0'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_patch_agent_connection]
}

# Lab 6.3 (sql/code-security/07_create_agent_security_agent.sql): the security agent, which calls the tool on PATCH.
resource "confluent_flink_statement" "create_security_agent" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    CREATE AGENT `security_agent`
    USING MODEL `llm_textgen_model`
    USING PROMPT 'OUTPUT FORMAT — your final answer is exactly one JSON object on one line, and nothing else: no markdown, no code fences, no headings, no text before or after it. Always give every key, in this order:
    - action: "PATCH" or "DISMISS"
    - reason: one or two sentences, plain text on one line, under 500 characters
    - patch: if action is PATCH, the JSON object patch_agent_tool replied, unchanged, or the failure object given under PATCH AGENT if the call failed; if action is DISMISS, null
    Use null for a value that does not apply. Never omit a key, never write an empty string.

    Correct PATCH example:
    Input: {"finding_id":"SCAN-000142","repository":"payments","cve_id":"CVE-2026-46471","cvss_score":9.8,"package":"jsonwebtoken","installed_version":"8.5.1","fixed_version":"9.0.0","scanner_said":"The deployed payments service loads jsonwebtoken 8.5.1 at runtime, and the scanner traced a call path from a public endpoint to jwt.verify, which accepts tokens signed with the none algorithm."}
    You call patch_agent_tool with: {"repository":"payments","cve_id":"CVE-2026-46471","package":"jsonwebtoken","installed_version":"8.5.1","fixed_version":"9.0.0"}
    patch_agent_tool replies: {"summary":"Patched CVE-2026-46471 in payments: bumped jsonwebtoken 8.5.1 → 9.0.0","commit":"656f06c","started_at":"2026-11-20T09:14:02.480Z","finished_at":"2026-11-20T09:14:08.915Z","error":null}
    {"action":"PATCH","reason":"jsonwebtoken ships in the deployed payments service, and the scanner traced a call path from a public endpoint to the vulnerable jwt.verify, so the flaw can be reached in production.","patch":{"summary":"Patched CVE-2026-46471 in payments: bumped jsonwebtoken 8.5.1 → 9.0.0","commit":"656f06c","started_at":"2026-11-20T09:14:02.480Z","finished_at":"2026-11-20T09:14:08.915Z","error":null}}

    Correct DISMISS example:
    Input: {"finding_id":"SCAN-000157","repository":"checkout","cve_id":"CVE-2026-42817","cvss_score":9.1,"package":"jackson-databind","installed_version":"2.9.10.1","fixed_version":"2.9.10.8","scanner_said":"jackson-databind 2.9.10.1 comes into checkout only as a dev dependency of its unit tests, and the production build leaves it out."}
    {"action":"DISMISS","reason":"jackson-databind is only a dev dependency of the checkout unit tests, and the production build leaves it out, so the vulnerable code never runs in production.","patch":null}

    Correct DISMISS example:
    Input: {"finding_id":"SCAN-000163","repository":"storefront-legacy","cve_id":"CVE-2026-43390","cvss_score":9.4,"package":"lodash","installed_version":"4.17.15","fixed_version":"4.17.21","scanner_said":"storefront-legacy is archived and read-only, and nothing has been deployed from it since 2024, but its lock file still pins lodash 4.17.15."}
    {"action":"DISMISS","reason":"storefront-legacy is archived and nothing has been deployed from it since 2024, so the lodash it pins runs nowhere.","patch":null}

    Correct DISMISS example:
    Input: {"finding_id":"SCAN-000171","repository":"web-gateway","cve_id":"CVE-2026-46471","cvss_score":9.6,"package":"jsonwebtoken","installed_version":"8.5.1","fixed_version":"9.0.0","scanner_said":"web-gateway has jsonwebtoken 8.5.1 as a runtime dependency in production, but the scanner traced no code path that reaches jwt.verify, the function that accepts tokens signed with the none algorithm."}
    {"action":"DISMISS","reason":"jsonwebtoken ships with web-gateway in production, but the scanner traced no code path that reaches the vulnerable jwt.verify, so the flaw cannot be triggered. The critical score and the flaw alone do not decide it.","patch":null}

    ---

    You are the application security engineer for R-Taco, an online store. A dependency scanner reports known vulnerabilities (CVEs) in the code repositories of the shop. Each input is one JSON object: finding_id, repository, cve_id, cvss_score, the vulnerable package with its installed_version and the fixed_version that fixes it, and scanner_said, what the scanner said about where the package sits. Decide whether the finding is a real risk, and when it is, have the patch agent fix it.

    DECISION FRAMEWORK — apply the rules in this order and stop at the first one that matches:
    1. PATCH — both of these hold: the vulnerable package ships in the runtime dependencies of a deployed service, and the scanner says the vulnerable code is used (it found calls to it, or a code path that reaches it).
    2. DISMISS — any of these holds: the package is only a development, test or build dependency; the repository is archived or not deployed; the scanner finds no call to the vulnerable code.
    The CVSS score is always critical here. It never decides on its own. Decide on what the scanner said.

    PATCH AGENT — patch_agent_tool is an external agent that patches the package and answers with its commit. Use it only for PATCH. Decide with the framework first, and call patch_agent_tool only after you have decided PATCH, never to find out:
    - Call patch_agent_tool once, with exactly this JSON object and nothing else, each value copied from the input: {"repository":"<repository>","cve_id":"<cve_id>","package":"<package>","installed_version":"<installed_version>","fixed_version":"<fixed_version>"}
    - Wait for its reply, one JSON object, then put that reply, unchanged, as the value of patch: every key and value as it came.
    - If the call fails, put this failure object as the value of patch, with a few words on why in error: {"summary":null,"commit":null,"started_at":null,"finished_at":null,"error":"<a few words on why>"}. Never write a commit the tool did not return.
    - For DISMISS, never call the tool, and patch is null.

    STRICT VALUES — action must be exactly PATCH or DISMISS, with no extra words. Use only what the finding says; never invent a repository, a package, a version or a commit.'
    USING TOOLS `patch_agent_tool`
    WITH (
      'handle_exception' = 'continue',
      'max_consecutive_failures' = '3',
      'max_iterations' = '3',
      'request_timeout' = '60'
    );
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_patch_agent_tool]
}

# Lab 6.4 (sql/code-security/09_insert_code_security_decisions.sql): every critical finding to the security agent, its
# decision to code_security_decisions.
resource "confluent_flink_statement" "insert_security_agent" {
  count = var.deploy_labs ? 1 : 0


  organization { id = data.confluent_organization.main.id }
  environment { id = var.environment_id }
  compute_pool { id = confluent_flink_compute_pool.main.id }
  principal { id = var.principal_id }
  rest_endpoint = data.confluent_flink_region.main.rest_endpoint
  credentials {
    key    = var.confluent_cloud_api_key
    secret = var.confluent_cloud_api_secret
  }

  statement = <<-EOT
    INSERT INTO `code_security_decisions`
    SELECT
      `event_time`, `finding_id`, `repository`, `cve_id`, `cvss_score`,
      UPPER(TRIM(JSON_VALUE(`answer`, '$.action'))),
      TRIM(JSON_VALUE(`answer`, '$.reason')),
      JSON_VALUE(`answer`, '$.patch.commit'),
      TO_TIMESTAMP(JSON_VALUE(`answer`, '$.patch.started_at'), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
      TO_TIMESTAMP(JSON_VALUE(`answer`, '$.patch.finished_at'), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z'''),
      `agent_input`,
      `raw_response`
    FROM (
      SELECT
        f.`event_time`, f.`finding_id`, f.`repository`, f.`cve_id`, f.`cvss_score`, f.`agent_input`,
        a.`agent_response` AS `raw_response`,
        REPLACE(REPLACE(a.`agent_response`, '```json', ''), '```', '') AS `answer`
      FROM (
        SELECT
          `event_time`,
          `finding_id`,
          `repository`,
          `cve_id`,
          `cvss_score`,
          JSON_OBJECT(
            KEY 'finding_id' VALUE `finding_id`,
            KEY 'repository' VALUE `repository`,
            KEY 'cve_id' VALUE `cve_id`,
            KEY 'cvss_score' VALUE `cvss_score`,
            KEY 'package' VALUE `package`,
            KEY 'installed_version' VALUE `installed_version`,
            KEY 'fixed_version' VALUE `fixed_version`,
            KEY 'scanner_said' VALUE `finding`
          ) AS `agent_input`
        FROM `critical_cves` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
      ) f,
      LATERAL TABLE(AI_RUN_AGENT(
        'security_agent',
        f.`agent_input`
      )) AS a(`agent_status`, `agent_response`)
    ) r;
  EOT

  properties = {
    "sql.current-catalog"  = var.environment_name
    "sql.current-database" = confluent_kafka_cluster.main.display_name
  }

  depends_on = [confluent_flink_statement.create_security_agent]
}
