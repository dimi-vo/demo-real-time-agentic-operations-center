# modules/workshop_stack on its own: the cluster, the platform pool and the statements that
# every root builds in the environment it gives the module, and how those statements are
# signed. `terraform test` (Terraform >= 1.7 for mock_provider). Every provider is mocked, so
# nothing here talks to Confluent Cloud or sleeps. The environment is an input here, so its
# ID comes from the variables, not from a mocked resource.

mock_provider "confluent" {
  mock_data "confluent_flink_region" {
    defaults = {
      rest_endpoint = "https://flink.eu-central-1.aws.confluent.cloud"
    }
  }
}

mock_provider "time" {}

variables {
  environment_id             = "env-abc123"
  environment_name           = "John-Doe-c21e_env"
  region                     = "eu-central-1"
  flink_max_cfu              = 20
  csp_hosted_model           = "anthropic.claude-haiku-4-5"
  deploy_labs                = false
  patch_agent_url            = ""
  principal_id               = "u-abc123"
  confluent_cloud_api_key    = "MOCKGLOBALKEY"
  confluent_cloud_api_secret = "mock-global-secret"
}

# The developer's deploy finds the cluster and pool by these names.
run "cluster_and_pool" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      confluent_kafka_cluster.main.display_name == "R-TACO-DEMO-CLUSTER" &&
      confluent_kafka_cluster.main.cloud == "AWS" &&
      confluent_kafka_cluster.main.region == "eu-central-1" &&
      confluent_kafka_cluster.main.availability == "SINGLE_ZONE" &&
      length(confluent_kafka_cluster.main.standard) == 1
    )
    error_message = "expected a Standard single-zone R-TACO-DEMO-CLUSTER on AWS in var.region"
  }

  assert {
    condition = (
      confluent_flink_compute_pool.main.display_name == "R-TACO-DEMO-pool" &&
      confluent_flink_compute_pool.main.cloud == "AWS" &&
      confluent_flink_compute_pool.main.region == "eu-central-1" &&
      confluent_flink_compute_pool.main.max_cfu == 20
    )
    error_message = "expected a R-TACO-DEMO-pool on AWS in var.region with max_cfu from the variable"
  }

  # shared-env prints the platform pool's name from here.
  assert {
    condition     = output.compute_pool_name == "R-TACO-DEMO-pool"
    error_message = "the module must give the platform pool's name"
  }
}

run "statements_signed_as_principal_in_the_environment_catalog" {
  module {
    source = "./workshop_stack"
  }

  assert {
    condition = alltrue([
      for s in values(output.flink_statements) : s.principal == "u-abc123"
    ])
    error_message = "every Flink statement must run as the platform team's Global key owner (principal_id)"
  }

  # The platform pool runs every statement here; shared-env's team pools run none of them.
  assert {
    condition = (
      output.compute_pool_id == confluent_flink_compute_pool.main.id &&
      alltrue([
        for s in values(output.flink_statements) : s.compute_pool == confluent_flink_compute_pool.main.id
      ])
    )
    error_message = "every Flink statement must run on the platform pool, and the module must give its ID"
  }

  assert {
    condition = alltrue([
      for s in values(output.flink_statements) :
      s.catalog == "John-Doe-c21e_env" && s.database == "R-TACO-DEMO-CLUSTER"
    ])
    error_message = "every statement must target the given environment and its cluster"
  }

  # By default (intermediate_tables off, D-090), the platform's 15: the six input tables, the
  # four decision tables, progress, the model, the progress INSERT and the setup check's table
  # and INSERT, and nothing else.
  assert {
    condition = sort(keys(output.flink_statements)) == sort([
      "service_metrics",
      "service_deployments",
      "answer_key",
      "support_tickets",
      "cve_scans",
      "web_gateway_logs",
      "web_gateway_decisions",
      "payments_decisions",
      "checkout_decisions",
      "code_security_decisions",
      "progress",
      "llm_textgen_model",
      "insert_progress",
      "hackathon_ready",
      "insert_hackathon_ready",
    ])
    error_message = "by default the module must create the six input tables, the four decision tables, progress, the model, the progress INSERT and the setup check's table and INSERT, and nothing else"
  }

  # No p1_tickets since D-089: each classifier reads support_tickets itself.
  assert {
    condition     = !contains(keys(output.flink_statements), "p1_tickets")
    error_message = "the module must not create p1_tickets any more (D-089)"
  }

  assert {
    condition     = length(output.flink_statements) == 15
    error_message = "by default the module must create 15 statements: ten tables and progress, the model, the progress INSERT and the setup check's table and INSERT"
  }
}

# A hackathon team designs its own pipeline (D-090), so by default the module plans none of the
# eight intermediate tables between the inputs and the decision tables.
run "no_intermediate_tables_by_default" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = alltrue([
      for s in [
        confluent_flink_statement.create_service_error_rate_table,
        confluent_flink_statement.create_web_gateway_log_windows_table,
        confluent_flink_statement.create_service_health_table,
        confluent_flink_statement.create_ticket_verdicts_table,
        confluent_flink_statement.create_ticket_triage_table,
        confluent_flink_statement.create_ticket_backlog_table,
        confluent_flink_statement.create_cve_findings_table,
        confluent_flink_statement.create_critical_cves_table,
      ] : length(s) == 0
    ])
    error_message = "without intermediate_tables, the module must plan none of the eight intermediate tables"
  }
}

# demo/ sets intermediate_tables, since its lab statements write the eight (D-090): the module
# then creates all of them, 23 statements without the labs.
run "intermediate_tables_creates_the_seven" {
  variables {
    intermediate_tables = true
  }

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      length(output.flink_statements) == 23 &&
      alltrue([
        for key in ["service_error_rate", "web_gateway_log_windows", "service_health", "ticket_verdicts", "ticket_triage", "ticket_backlog", "cve_findings", "critical_cves"] :
        contains(keys(output.flink_statements), key)
      ])
    )
    error_message = "with intermediate_tables, the module must create the eight intermediate tables on top of the platform's 15 statements"
  }

  assert {
    condition = alltrue([
      for s in values(output.flink_statements) :
      s.principal == "u-abc123" && s.catalog == "John-Doe-c21e_env" && s.database == "R-TACO-DEMO-CLUSTER" &&
      s.compute_pool == confluent_flink_compute_pool.main.id
    ])
    error_message = "every intermediate table must be created as principal_id on the platform pool, in the given environment and its cluster"
  }
}

# The setup check: hackathon_ready, an append-only table with no key and infinite retention
# ('0'), since its INSERT writes its one record once, at apply time, and participants read it days
# later. Both run in every environment (deploy_labs is off here), after the progress INSERT.
run "the_setup_check_table_and_its_insert_are_created" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `hackathon_ready`", confluent_flink_statement.create_hackathon_ready_table.statement)) &&
      strcontains(confluent_flink_statement.create_hackathon_ready_table.statement, "`status` STRING NOT NULL") &&
      strcontains(confluent_flink_statement.create_hackathon_ready_table.statement, "`details` STRING NOT NULL") &&
      strcontains(confluent_flink_statement.create_hackathon_ready_table.statement, "'changelog.mode' = 'append'") &&
      strcontains(confluent_flink_statement.create_hackathon_ready_table.statement, "'kafka.retention.time' = '0'") &&
      strcontains(confluent_flink_statement.create_hackathon_ready_table.statement, "'scan.startup.mode' = 'earliest-offset'") &&
      !strcontains(confluent_flink_statement.create_hackathon_ready_table.statement, "PRIMARY KEY")
    )
    error_message = "hackathon_ready must be an append-only table of two STRING NOT NULL columns, status and details, with no key and infinite retention"
  }

  assert {
    condition     = confluent_flink_statement.insert_hackathon_ready.statement == "INSERT INTO `hackathon_ready` VALUES ('OK', 'If you can read this you are ready for the hackathon');\n"
    error_message = "the setup check's INSERT must write the one OK record into hackathon_ready (heredoc indent stripped)"
  }
}

# The platform's running score (D-076): progress, an upsert table keyed by service_name with
# every column in the value, delete cleanup and 24 h like the decision tables, and its INSERT,
# which runs in every environment (deploy_labs is off here), after the model.
run "the_progress_table_and_its_insert_are_created" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `progress`", confluent_flink_statement.create_progress_table.statement)) &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "`service_name` STRING NOT NULL") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "PRIMARY KEY (`service_name`) NOT ENFORCED") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "DISTRIBUTED BY (`service_name`) INTO 1 BUCKETS") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "'changelog.mode' = 'upsert'") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "'value.fields-include' = 'all'") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "'kafka.cleanup-policy' = 'delete'") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "'kafka.retention.time' = '24 h'") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "'kafka.consumer.isolation-level' = 'read-uncommitted'") &&
      strcontains(confluent_flink_statement.create_progress_table.statement, "'scan.startup.mode' = 'earliest-offset'") &&
      !strcontains(confluent_flink_statement.create_progress_table.statement, "WATERMARK")
    )
    error_message = "progress must be an upsert table keyed by service_name, in one bucket by the key, with every column in the value, delete cleanup, 24 h, read-uncommitted, the earliest offset and no watermark"
  }

  assert {
    condition = alltrue([
      for column in ["anomalies", "correct", "wrong_action", "false_alarms"] :
      strcontains(confluent_flink_statement.create_progress_table.statement, "`${column}` INT NOT NULL")
    ])
    error_message = "progress must count anomalies, correct, wrong_action and false_alarms as INT NOT NULL, and have no missed column"
  }

  assert {
    condition = (
      can(regex("^INSERT INTO `progress`\n", confluent_flink_statement.insert_progress.statement)) &&
      alltrue([
        for table in ["answer_key", "web_gateway_decisions", "payments_decisions", "checkout_decisions", "code_security_decisions"] :
        strcontains(confluent_flink_statement.insert_progress.statement, "`${table}`")
      ])
    )
    error_message = "the progress INSERT must write progress from answer_key and the four decision tables, with no deploy_labs (heredoc indent stripped)"
  }
}

# The one answer key for every use case (D-076): an append-only source with support_tickets'
# options and 1 ms watermark, no key columns (the generator keys it by the raw trace_id), one
# bucket. It replaces service_incidents, ticket_answer_key and cve_answer_key.
run "the_answer_key_table_is_created" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `answer_key`", confluent_flink_statement.create_answer_key_table.statement)) &&
      can(regex("'changelog.mode' = 'append'", confluent_flink_statement.create_answer_key_table.statement)) &&
      can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", confluent_flink_statement.create_answer_key_table.statement)) &&
      can(regex("'kafka.cleanup-policy' = 'delete'", confluent_flink_statement.create_answer_key_table.statement)) &&
      can(regex("'kafka.retention.time' = '24 h'", confluent_flink_statement.create_answer_key_table.statement)) &&
      can(regex("DISTRIBUTED INTO 1 BUCKETS", confluent_flink_statement.create_answer_key_table.statement)) &&
      can(regex("WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0\\.001' SECOND", confluent_flink_statement.create_answer_key_table.statement)) &&
      !can(regex("PRIMARY KEY", confluent_flink_statement.create_answer_key_table.statement))
    )
    error_message = "answer_key must be an append-only, read-uncommitted, delete-cleanup table in one bucket with a 1 ms watermark and no key"
  }
}

# checkout's tickets (D-068): an append-only source with no key columns, in one bucket.
run "the_ticket_source_table_is_created" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `support_tickets`", confluent_flink_statement.create_support_tickets_table.statement)) &&
      can(regex("'changelog.mode' = 'append'", confluent_flink_statement.create_support_tickets_table.statement)) &&
      can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", confluent_flink_statement.create_support_tickets_table.statement)) &&
      can(regex("'kafka.cleanup-policy' = 'delete'", confluent_flink_statement.create_support_tickets_table.statement)) &&
      can(regex("DISTRIBUTED INTO 1 BUCKETS", confluent_flink_statement.create_support_tickets_table.statement)) &&
      !can(regex("PRIMARY KEY", confluent_flink_statement.create_support_tickets_table.statement))
    )
    error_message = "support_tickets must be an append-only, read-uncommitted, delete-cleanup table in one bucket with no key"
  }
}

# The scanner's findings (D-070): an append-only source with support_tickets' options and its
# 1 ms watermark, no key columns, one bucket, after the tickets in the chain.
run "the_cve_source_table_is_created" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `cve_scans`", confluent_flink_statement.create_cve_scans_table.statement)) &&
      can(regex("`cvss_score` DOUBLE", confluent_flink_statement.create_cve_scans_table.statement)) &&
      can(regex("'changelog.mode' = 'append'", confluent_flink_statement.create_cve_scans_table.statement)) &&
      can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", confluent_flink_statement.create_cve_scans_table.statement)) &&
      can(regex("'kafka.cleanup-policy' = 'delete'", confluent_flink_statement.create_cve_scans_table.statement)) &&
      can(regex("'kafka.retention.time' = '24 h'", confluent_flink_statement.create_cve_scans_table.statement)) &&
      can(regex("DISTRIBUTED INTO 1 BUCKETS", confluent_flink_statement.create_cve_scans_table.statement)) &&
      can(regex("WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0\\.001' SECOND", confluent_flink_statement.create_cve_scans_table.statement)) &&
      !can(regex("PRIMARY KEY", confluent_flink_statement.create_cve_scans_table.statement))
    )
    error_message = "cve_scans must be an append-only, read-uncommitted, delete-cleanup table in one bucket with a 1 ms watermark, a DOUBLE cvss_score and no key"
  }
}

# The outputs of labs 5.1 and 5.2 (D-089) take support_tickets' options: append-only and
# read-uncommitted, so the router, the agent or the wall reading each one never waits for a
# Flink commit (D-063). ticket_verdicts, ticket_triage and ticket_backlog have one shape, the
# ticket and then the verdict. Lab 5.3's checkout_decisions (D-073) takes the options too, but is
# an upsert table keyed by its leading columns (D-076): see the_decision_tables_are_upsert_tables
# below. The first three are intermediate tables, so this run turns intermediate_tables on (D-090).
run "the_ticket_output_tables_are_created" {
  command = plan

  variables {
    intermediate_tables = true
  }

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = alltrue([
      for s in [
        confluent_flink_statement.create_ticket_verdicts_table[0],
        confluent_flink_statement.create_ticket_triage_table[0],
        confluent_flink_statement.create_ticket_backlog_table[0],
        ] : (
        can(regex("'changelog.mode' = 'append'", s.statement)) &&
        can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", s.statement)) &&
        can(regex("'kafka.cleanup-policy' = 'delete'", s.statement)) &&
        can(regex("'kafka.retention.time' = '24 h'", s.statement)) &&
        can(regex("DISTRIBUTED INTO 1 BUCKETS", s.statement)) &&
        can(regex("WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0\\.001' SECOND", s.statement)) &&
        !can(regex("PRIMARY KEY", s.statement))
      )
    ])
    error_message = "ticket_verdicts, ticket_triage and ticket_backlog must be append-only, read-uncommitted, delete-cleanup tables in one bucket with a 1 ms watermark and no key"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `ticket_verdicts`", confluent_flink_statement.create_ticket_verdicts_table[0].statement)) &&
      can(regex("^CREATE TABLE IF NOT EXISTS `ticket_triage`", confluent_flink_statement.create_ticket_triage_table[0].statement)) &&
      can(regex("^CREATE TABLE IF NOT EXISTS `ticket_backlog`", confluent_flink_statement.create_ticket_backlog_table[0].statement)) &&
      can(regex("^CREATE TABLE IF NOT EXISTS `checkout_decisions`", confluent_flink_statement.create_checkout_decisions_table.statement)) &&
      can(regex("`action` STRING COMMENT", confluent_flink_statement.create_checkout_decisions_table.statement))
    )
    error_message = "the four ticket output tables must be created, checkout_decisions with a nullable STRING action (D-097)"
  }

  # The ticket, then the verdict, in all three. severity may be null, a failed call (D-097), but
  # not in ticket_backlog, which holds only the LOW verdicts; the router puts a null in triage.
  assert {
    condition = alltrue(flatten([
      for s in [
        confluent_flink_statement.create_ticket_verdicts_table[0],
        confluent_flink_statement.create_ticket_triage_table[0],
        confluent_flink_statement.create_ticket_backlog_table[0],
        ] : [
        for column in ["`event_time` TIMESTAMP\\(3\\)", "`ticket_id` STRING", "`source` STRING", "`service_name` STRING", "`priority` STRING", "`subject` STRING", "`description` STRING", "`severity` STRING", "`reason` STRING", "`raw_response` STRING"] :
        can(regex(column, s.statement))
      ]
    ]))
    error_message = "ticket_verdicts, ticket_triage and ticket_backlog must each carry the seven ticket columns, then a STRING severity, the reason and the raw_response"
  }

  assert {
    condition = (
      can(regex("`severity` STRING COMMENT", confluent_flink_statement.create_ticket_verdicts_table[0].statement)) &&
      can(regex("`severity` STRING COMMENT", confluent_flink_statement.create_ticket_triage_table[0].statement)) &&
      can(regex("`severity` STRING NOT NULL", confluent_flink_statement.create_ticket_backlog_table[0].statement))
    )
    error_message = "severity must be nullable in ticket_verdicts and ticket_triage (a failed call, D-097) and NOT NULL in ticket_backlog (always LOW)"
  }

  # checkout_decisions holds the ticket, then the decision: no window, agent, trigger or target.
  assert {
    condition = alltrue([
      for column in ["`event_time` TIMESTAMP\\(3\\)", "`ticket_id` STRING", "`source` STRING", "`subject` STRING", "`reason` STRING", "`raw_response` STRING"] :
      can(regex(column, confluent_flink_statement.create_checkout_decisions_table.statement))
      ]) && alltrue([
      for column in ["window_end", "agent_name", "trigger", "target", "service_name", "priority"] :
      !strcontains(confluent_flink_statement.create_checkout_decisions_table.statement, "`${column}`")
    ])
    error_message = "checkout_decisions must carry the ticket's event_time, ticket_id, source and subject, then the action, reason and raw_response, and no window_end, agent_name, trigger, target, service_name or priority"
  }

  # The ticket decisions left section 4's table (D-073), so neither section 4 table has a ticket_id.
  # Each holds one agent's decisions on one service (D-091), so neither names the agent or the
  # service (D-094, D-098), and web-gateway's one trigger is not written either (D-094).
  assert {
    condition = alltrue([
      for s in [confluent_flink_statement.create_web_gateway_decisions_table, confluent_flink_statement.create_payments_decisions_table] :
      !strcontains(s.statement, "ticket_id") && !strcontains(s.statement, "agent_name") && !strcontains(s.statement, "service_name")
    ]) && !strcontains(confluent_flink_statement.create_web_gateway_decisions_table.statement, "`trigger`")
    error_message = "web_gateway_decisions and payments_decisions must hold only their 4.3 agent's decisions, with no ticket_id, agent_name or service_name, and web_gateway_decisions no trigger"
  }
}

# The outputs of labs 6.1 and 6.4 (D-070) take the ticket tables' options, so the security agent
# never waits for a Flink commit either (D-063): cve_findings, where 6.1 keeps each finding once
# (D-088), critical_cves and code_security_decisions. code_security_decisions is an upsert table
# keyed by its leading columns (D-076): see the_decision_tables_are_upsert_tables below.
# cve_findings and critical_cves are intermediate tables, so this run turns intermediate_tables
# on (D-090).
run "the_cve_output_tables_are_created" {
  command = plan

  variables {
    intermediate_tables = true
  }

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = alltrue([
      for s in [
        confluent_flink_statement.create_cve_findings_table[0],
        confluent_flink_statement.create_critical_cves_table[0],
        ] : (
        can(regex("'changelog.mode' = 'append'", s.statement)) &&
        can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", s.statement)) &&
        can(regex("'kafka.cleanup-policy' = 'delete'", s.statement)) &&
        can(regex("'kafka.retention.time' = '24 h'", s.statement)) &&
        can(regex("DISTRIBUTED INTO 1 BUCKETS", s.statement)) &&
        can(regex("WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0\\.001' SECOND", s.statement)) &&
        !can(regex("PRIMARY KEY", s.statement))
      )
    ])
    error_message = "cve_findings and critical_cves must be append-only, read-uncommitted, delete-cleanup tables in one bucket with a 1 ms watermark and no key"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `cve_findings`", confluent_flink_statement.create_cve_findings_table[0].statement)) &&
      can(regex("`cvss_score` DOUBLE", confluent_flink_statement.create_cve_findings_table[0].statement)) &&
      can(regex("^CREATE TABLE IF NOT EXISTS `critical_cves`", confluent_flink_statement.create_critical_cves_table[0].statement)) &&
      can(regex("`cvss_score` DOUBLE", confluent_flink_statement.create_critical_cves_table[0].statement)) &&
      can(regex("^CREATE TABLE IF NOT EXISTS `code_security_decisions`", confluent_flink_statement.create_code_security_decisions_table.statement)) &&
      can(regex("`action` STRING COMMENT", confluent_flink_statement.create_code_security_decisions_table.statement)) &&
      !strcontains(confluent_flink_statement.create_code_security_decisions_table.statement, "patch_status")
    )
    error_message = "the three CVE output tables must be created, cve_findings and critical_cves with a DOUBLE cvss_score and code_security_decisions with a nullable STRING action (D-097) and no patch_status (D-094)"
  }
}

# The four decisions tables are upsert tables keyed by their leading columns (D-076): a second
# run of a lab overwrites its decisions, and a tombstone from `uv run reset` is a DELETE for
# whatever Flink computes from them. Delete cleanup and 24 h stay, as on service_deployments,
# so `uv run reset-all` can still empty them with delete-records. Every column stays in the
# value, so the readers parse a decision as before.
run "the_decision_tables_are_upsert_tables" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = alltrue([
      for t in [
        { statement = confluent_flink_statement.create_web_gateway_decisions_table.statement, key = "`window_end`" },
        { statement = confluent_flink_statement.create_payments_decisions_table.statement, key = "`window_end`" },
        { statement = confluent_flink_statement.create_checkout_decisions_table.statement, key = "`event_time`, `ticket_id`" },
        { statement = confluent_flink_statement.create_code_security_decisions_table.statement, key = "`event_time`, `finding_id`" },
        ] : (
        strcontains(t.statement, "PRIMARY KEY (${t.key}) NOT ENFORCED") &&
        strcontains(t.statement, "DISTRIBUTED BY (${t.key}) INTO 1 BUCKETS") &&
        strcontains(t.statement, "'changelog.mode' = 'upsert'") &&
        strcontains(t.statement, "'value.fields-include' = 'all'") &&
        strcontains(t.statement, "'kafka.cleanup-policy' = 'delete'") &&
        strcontains(t.statement, "'kafka.retention.time' = '24 h'") &&
        strcontains(t.statement, "'kafka.consumer.isolation-level' = 'read-uncommitted'") &&
        strcontains(t.statement, "'scan.startup.mode' = 'earliest-offset'")
      )
    ])
    error_message = "web_gateway_decisions, payments_decisions, checkout_decisions and code_security_decisions must be upsert tables keyed by their leading columns, in one bucket by the key, with every column in the value, delete cleanup, 24 h and read-uncommitted"
  }

  assert {
    condition = alltrue([
      for s in [
        confluent_flink_statement.create_checkout_decisions_table,
        confluent_flink_statement.create_code_security_decisions_table,
      ] : can(regex("WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0\\.001' SECOND", s.statement))
    ]) && !strcontains(confluent_flink_statement.create_web_gateway_decisions_table.statement, "WATERMARK") && !strcontains(confluent_flink_statement.create_payments_decisions_table.statement, "WATERMARK")
    error_message = "checkout_decisions and code_security_decisions must keep their 1 ms watermark, and web_gateway_decisions and payments_decisions must still have no watermark"
  }

  # Each keeps the JSON object its agent was given as agent_input, a nullable STRING just before
  # raw_response (D-093).
  assert {
    condition = alltrue([
      for s in [
        confluent_flink_statement.create_web_gateway_decisions_table,
        confluent_flink_statement.create_payments_decisions_table,
        confluent_flink_statement.create_checkout_decisions_table,
        confluent_flink_statement.create_code_security_decisions_table,
      ] : can(regex("\n  `agent_input` STRING COMMENT '[^']*',\n  `raw_response` STRING ", s.statement))
    ])
    error_message = "web_gateway_decisions, payments_decisions, checkout_decisions and code_security_decisions must each carry a nullable agent_input STRING just before raw_response"
  }
}

# The Real-Time Context Engine serves code_security_decisions (D-070, spec decision 12), in the
# given environment and its cluster. payments_decisions stays a Console step for
# attendees. Applied, not planned, so the mocked environment and cluster ids are known.
run "rtce_serves_code_security_decisions" {
  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      confluent_rtce_topic.code_security_decisions.topic_name == "code_security_decisions" &&
      confluent_rtce_topic.code_security_decisions.environment[0].id == var.environment_id &&
      confluent_rtce_topic.code_security_decisions.kafka_cluster[0].id == confluent_kafka_cluster.main.id &&
      confluent_rtce_topic.code_security_decisions.cloud == "AWS" &&
      confluent_rtce_topic.code_security_decisions.region == "eu-central-1" &&
      length(confluent_rtce_topic.code_security_decisions.description) > 0
    )
    error_message = "the code_security_decisions topic must be RTCE-enabled in the given environment and its cluster, cloud and region, with a description"
  }

  assert {
    condition = (
      length(output.rtce_topics) == 1 &&
      output.rtce_topics.code_security_decisions.environment == var.environment_id &&
      output.rtce_topics.code_security_decisions.cluster == confluent_kafka_cluster.main.id
    )
    error_message = "the module must list its one RTCE topic, code_security_decisions, for the root's tests"
  }
}

run "the_source_tables_and_model_are_created" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition     = can(regex("CREATE TABLE IF NOT EXISTS `service_metrics`", confluent_flink_statement.create_service_metrics_table.statement))
    error_message = "service_metrics table statement missing"
  }

  assert {
    condition = (
      can(regex("CREATE TABLE IF NOT EXISTS `service_deployments`", confluent_flink_statement.create_service_deployments_table.statement)) &&
      can(regex("PRIMARY KEY \\(`service_name`\\) NOT ENFORCED", confluent_flink_statement.create_service_deployments_table.statement)) &&
      can(regex("'changelog.mode' = 'upsert'", confluent_flink_statement.create_service_deployments_table.statement)) &&
      can(regex("'kafka.cleanup-policy' = 'delete'", confluent_flink_statement.create_service_deployments_table.statement))
    )
    error_message = "service_deployments must be an upsert table keyed by service_name with delete cleanup"
  }

  assert {
    condition     = can(regex("CREATE MODEL IF NOT EXISTS .*`llm_textgen_model`.*'confluent.model' = 'anthropic.claude-haiku-4-5'", confluent_flink_statement.llm_textgen_model.statement))
    error_message = "llm_textgen_model must be created on the configured CSP Hosted model"
  }
}

# Sections 2 and 4's four lab output tables exist before the labs start: attendees only INSERT
# into them (D-050, D-067). All are readable before commit, like the source tables.
# service_error_rate and service_health are append-only; web_gateway_decisions and
# payments_decisions, one per use case (D-091), are upsert tables keyed by their leading columns
# (D-076): see the_decision_tables_are_upsert_tables above. The first two are intermediate
# tables, so this run turns intermediate_tables on (D-090).
run "the_four_output_tables_are_created" {
  command = plan

  variables {
    intermediate_tables = true
  }

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `service_error_rate`", confluent_flink_statement.create_service_error_rate_table[0].statement)) &&
      can(regex("`error_status` STRING NOT NULL", confluent_flink_statement.create_service_error_rate_table[0].statement)) &&
      can(regex("'changelog.mode' = 'append'", confluent_flink_statement.create_service_error_rate_table[0].statement)) &&
      can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", confluent_flink_statement.create_service_error_rate_table[0].statement)) &&
      can(regex("'kafka.cleanup-policy' = 'delete'", confluent_flink_statement.create_service_error_rate_table[0].statement))
    )
    error_message = "service_error_rate must be an append-only, read-uncommitted table with delete cleanup and a STRING error_status"
  }

  assert {
    condition = (
      can(regex("^CREATE TABLE IF NOT EXISTS `service_health`", confluent_flink_statement.create_service_health_table[0].statement)) &&
      can(regex("'changelog.mode' = 'append'", confluent_flink_statement.create_service_health_table[0].statement)) &&
      can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", confluent_flink_statement.create_service_health_table[0].statement)) &&
      can(regex("'kafka.cleanup-policy' = 'delete'", confluent_flink_statement.create_service_health_table[0].statement))
    )
    error_message = "service_health must be an append-only, read-uncommitted table with delete cleanup"
  }

  assert {
    condition = alltrue([
      for t in [
        { table = "web_gateway_decisions", statement = confluent_flink_statement.create_web_gateway_decisions_table.statement },
        { table = "payments_decisions", statement = confluent_flink_statement.create_payments_decisions_table.statement },
        ] : (
        can(regex("^CREATE TABLE IF NOT EXISTS `${t.table}`", t.statement)) &&
        can(regex("'changelog.mode' = 'upsert'", t.statement)) &&
        can(regex("'kafka.consumer.isolation-level' = 'read-uncommitted'", t.statement)) &&
        can(regex("'kafka.cleanup-policy' = 'delete'", t.statement))
      )
    ])
    error_message = "web_gateway_decisions and payments_decisions must be upsert, read-uncommitted tables with delete cleanup"
  }

  assert {
    condition = alltrue([
      for s in [
        confluent_flink_statement.create_service_error_rate_table[0],
        confluent_flink_statement.create_service_health_table[0],
        confluent_flink_statement.create_web_gateway_decisions_table,
        confluent_flink_statement.create_payments_decisions_table,
      ] : can(regex("'kafka.retention.time' = '24 h'", s.statement))
    ])
    error_message = "every output table must use 24 h retention, like the source tables"
  }

  # Every table here in one bucket: service_error_rate too, so no partition sits empty and stalls
  # its watermark (D-102; it was ten).
  assert {
    condition = (
      alltrue([
        for s in [
          confluent_flink_statement.create_service_error_rate_table[0],
          confluent_flink_statement.create_service_health_table[0],
          confluent_flink_statement.create_web_gateway_decisions_table,
          confluent_flink_statement.create_payments_decisions_table,
        ] : can(regex("DISTRIBUTED (BY \\([^)]*\\) )?INTO 1 BUCKETS", s.statement))
      ])
    )
    error_message = "service_error_rate, service_health, web_gateway_decisions and payments_decisions must each be in one bucket"
  }
}

# The labs' statements are for a demo environment only (D-069): attendees write them in the
# workshop, so without deploy_labs the module plans none of them.
run "no_lab_statements_without_deploy_labs" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = alltrue([
      for s in [
        confluent_flink_statement.insert_service_error_rate,
        confluent_flink_statement.insert_service_health,
        confluent_flink_statement.insert_web_gateway_log_windows,
        confluent_flink_statement.create_release_agent,
        confluent_flink_statement.create_health_agent,
        confluent_flink_statement.insert_release_agent,
        confluent_flink_statement.insert_health_agent,
        confluent_flink_statement.create_p1_ticket_classifier,
        confluent_flink_statement.create_non_p1_ticket_classifier,
        confluent_flink_statement.insert_p1_ticket_classifier,
        confluent_flink_statement.insert_non_p1_ticket_classifier,
        confluent_flink_statement.insert_ticket_triage_and_backlog,
        confluent_flink_statement.create_ticket_responder,
        confluent_flink_statement.insert_ticket_responder,
        confluent_flink_statement.insert_cve_findings,
        confluent_flink_statement.insert_critical_cves,
        confluent_flink_statement.create_patch_agent_connection,
        confluent_flink_statement.create_patch_agent_tool,
        confluent_flink_statement.create_security_agent,
        confluent_flink_statement.insert_security_agent,
      ] : length(s) == 0
    ])
    error_message = "without deploy_labs, the module must plan none of the labs' statements"
  }
}

run "deploy_labs_runs_the_nineteen_lab_statements_as_principal_in_the_environment_catalog" {
  variables {
    intermediate_tables = true
    deploy_labs         = true
    patch_agent_url     = "https://patch-agent.example.com"
  }

  module {
    source = "./workshop_stack"
  }

  assert {
    condition     = length(output.flink_statements) == 43
    error_message = "with intermediate_tables and deploy_labs, as in demo/, the module must create the nineteen tables, the model, the progress INSERT, the setup check's table and INSERT, and the labs' 20 statements"
  }

  assert {
    condition = alltrue([
      for s in values(output.flink_statements) :
      s.principal == "u-abc123" && s.catalog == "John-Doe-c21e_env" && s.database == "R-TACO-DEMO-CLUSTER"
    ])
    error_message = "every lab statement must run as principal_id in the given environment and its cluster"
  }

  assert {
    condition = (
      can(regex("^INSERT INTO `service_error_rate`\n", confluent_flink_statement.insert_service_error_rate[0].statement)) &&
      can(regex("^INSERT INTO `service_health`\n", confluent_flink_statement.insert_service_health[0].statement)) &&
      can(regex("^INSERT INTO `web_gateway_log_windows`\n", confluent_flink_statement.insert_web_gateway_log_windows[0].statement)) &&
      can(regex("^INSERT INTO `web_gateway_decisions`\n", confluent_flink_statement.insert_release_agent[0].statement)) &&
      can(regex("^INSERT INTO `payments_decisions`\n", confluent_flink_statement.insert_health_agent[0].statement)) &&
      can(regex("^INSERT INTO `ticket_verdicts`\n", confluent_flink_statement.insert_p1_ticket_classifier[0].statement)) &&
      can(regex("^INSERT INTO `ticket_verdicts`\n", confluent_flink_statement.insert_non_p1_ticket_classifier[0].statement)) &&
      can(regex("^INSERT INTO `checkout_decisions`\n", confluent_flink_statement.insert_ticket_responder[0].statement)) &&
      can(regex("^INSERT INTO `cve_findings`\n", confluent_flink_statement.insert_cve_findings[0].statement)) &&
      can(regex("^INSERT INTO `critical_cves`\n", confluent_flink_statement.insert_critical_cves[0].statement)) &&
      can(regex("^INSERT INTO `code_security_decisions`\n", confluent_flink_statement.insert_security_agent[0].statement))
    )
    error_message = "the eleven lab INSERTs must write the output tables (heredoc indent stripped)"
  }

  # Lab 5.2's router is one statement set, its two INSERTs into the two queues (D-089).
  assert {
    condition = (
      can(regex("^EXECUTE STATEMENT SET\nBEGIN\n  INSERT INTO `ticket_triage`\n", confluent_flink_statement.insert_ticket_triage_and_backlog[0].statement)) &&
      strcontains(confluent_flink_statement.insert_ticket_triage_and_backlog[0].statement, "\n  INSERT INTO `ticket_backlog`\n") &&
      can(regex("\nEND;\n$", confluent_flink_statement.insert_ticket_triage_and_backlog[0].statement))
    )
    error_message = "the router must be one statement set, into ticket_triage and then ticket_backlog"
  }

  assert {
    condition = alltrue([
      for pair in [
        ["release_agent", confluent_flink_statement.create_release_agent[0].statement],
        ["health_agent", confluent_flink_statement.create_health_agent[0].statement],
        ["p1_ticket_classifier", confluent_flink_statement.create_p1_ticket_classifier[0].statement],
        ["non_p1_ticket_classifier", confluent_flink_statement.create_non_p1_ticket_classifier[0].statement],
        ["ticket_responder", confluent_flink_statement.create_ticket_responder[0].statement],
        ["security_agent", confluent_flink_statement.create_security_agent[0].statement],
      ] : can(regex("^CREATE AGENT `${pair[0]}`\nUSING MODEL `llm_textgen_model`\nUSING PROMPT 'OUTPUT FORMAT", pair[1]))
    ])
    error_message = "the six agents must be created on llm_textgen_model, with their prompts unindented"
  }

  assert {
    condition     = can(regex("\nUSING TOOLS `patch_agent_tool`\n", confluent_flink_statement.create_security_agent[0].statement))
    error_message = "the security agent must use lab 6.2's tool"
  }

  # Lab 6.2's connection points at the presenter's patch-agent: patch_agent_url in place of
  # the file's placeholder (D-070).
  assert {
    condition = (
      can(regex("^CREATE CONNECTION `patch_agent_connection`\n", confluent_flink_statement.create_patch_agent_connection[0].statement)) &&
      strcontains(confluent_flink_statement.create_patch_agent_connection[0].statement, "'endpoint' = 'https://patch-agent.example.com',\n") &&
      !strcontains(confluent_flink_statement.create_patch_agent_connection[0].statement, "<your patch-agent URL>")
    )
    error_message = "the connection's endpoint must be patch_agent_url"
  }

  assert {
    condition     = can(regex("^CREATE TOOL `patch_agent_tool`\nUSING CONNECTION `patch_agent_connection`\n", confluent_flink_statement.create_patch_agent_tool[0].statement))
    error_message = "the tool must be created on lab 6.2's connection"
  }
}

# The connection would point nowhere, so a demo apply without the patch agent's URL fails at
# the plan (D-070).
run "deploy_labs_without_a_patch_agent_url_fails_the_plan" {
  command = plan

  variables {
    deploy_labs = true
  }

  module {
    source = "./workshop_stack"
  }

  expect_failures = [confluent_flink_statement.create_patch_agent_connection]
}
