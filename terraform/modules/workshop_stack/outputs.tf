output "cluster_id" {
  value = confluent_kafka_cluster.main.id
}

# The platform pool, RIVER-OOPS-DEMO-pool, which runs every statement here.
output "compute_pool_id" {
  value = confluent_flink_compute_pool.main.id
}

# Its name, for shared-env's workshop output, so the name has one copy.
output "compute_pool_name" {
  value = confluent_flink_compute_pool.main.display_name
}

locals {
  # The intermediate tables that exist: all eight with intermediate_tables, none without (D-090,
  # D-102 added web_gateway_log_windows).
  intermediate_tables = {
    for key, list in {
      service_error_rate      = confluent_flink_statement.create_service_error_rate_table
      web_gateway_log_windows = confluent_flink_statement.create_web_gateway_log_windows_table
      service_health          = confluent_flink_statement.create_service_health_table
      ticket_verdicts         = confluent_flink_statement.create_ticket_verdicts_table
      ticket_triage           = confluent_flink_statement.create_ticket_triage_table
      ticket_backlog          = confluent_flink_statement.create_ticket_backlog_table
      cve_findings            = confluent_flink_statement.create_cve_findings_table
      critical_cves           = confluent_flink_statement.create_critical_cves_table
    } : key => list[0] if length(list) > 0
  }

  # The labs' statements that exist: all twenty with deploy_labs, none without (D-069, D-102 added
  # insert_web_gateway_log_windows).
  lab_statements = {
    for key, list in {
      insert_service_error_rate        = confluent_flink_statement.insert_service_error_rate
      insert_service_health            = confluent_flink_statement.insert_service_health
      insert_web_gateway_log_windows   = confluent_flink_statement.insert_web_gateway_log_windows
      create_release_agent             = confluent_flink_statement.create_release_agent
      create_health_agent              = confluent_flink_statement.create_health_agent
      insert_release_agent             = confluent_flink_statement.insert_release_agent
      insert_health_agent              = confluent_flink_statement.insert_health_agent
      create_p1_ticket_classifier      = confluent_flink_statement.create_p1_ticket_classifier
      create_non_p1_ticket_classifier  = confluent_flink_statement.create_non_p1_ticket_classifier
      insert_p1_ticket_classifier      = confluent_flink_statement.insert_p1_ticket_classifier
      insert_non_p1_ticket_classifier  = confluent_flink_statement.insert_non_p1_ticket_classifier
      insert_ticket_triage_and_backlog = confluent_flink_statement.insert_ticket_triage_and_backlog
      create_ticket_responder          = confluent_flink_statement.create_ticket_responder
      insert_ticket_responder          = confluent_flink_statement.insert_ticket_responder
      insert_cve_findings              = confluent_flink_statement.insert_cve_findings
      insert_critical_cves             = confluent_flink_statement.insert_critical_cves
      create_patch_agent_connection    = confluent_flink_statement.create_patch_agent_connection
      create_patch_agent_tool          = confluent_flink_statement.create_patch_agent_tool
      create_security_agent            = confluent_flink_statement.create_security_agent
      insert_security_agent            = confluent_flink_statement.insert_security_agent
    } : key => list[0] if length(list) > 0
  }
}

# A test can't reach resources inside a module, so the roots' tests read the
# statements' catalog, pool, principal and SQL from here. The name is the one the provider
# generated (D-087), as listed in the Console. The progress INSERT (D-076) and the setup
# check's table and INSERT are listed always, the eight intermediate tables only when
# intermediate_tables is on (D-090), the labs' statements only when deploy_labs is on (D-069).
output "flink_statements" {
  value = {
    for key, s in merge({
      service_metrics         = confluent_flink_statement.create_service_metrics_table
      service_deployments     = confluent_flink_statement.create_service_deployments_table
      answer_key              = confluent_flink_statement.create_answer_key_table
      support_tickets         = confluent_flink_statement.create_support_tickets_table
      cve_scans               = confluent_flink_statement.create_cve_scans_table
      web_gateway_logs        = confluent_flink_statement.create_web_gateway_logs_table
      web_gateway_decisions   = confluent_flink_statement.create_web_gateway_decisions_table
      payments_decisions      = confluent_flink_statement.create_payments_decisions_table
      checkout_decisions      = confluent_flink_statement.create_checkout_decisions_table
      code_security_decisions = confluent_flink_statement.create_code_security_decisions_table
      progress                = confluent_flink_statement.create_progress_table
      llm_textgen_model       = confluent_flink_statement.llm_textgen_model
      insert_progress         = confluent_flink_statement.insert_progress
      hackathon_ready         = confluent_flink_statement.create_hackathon_ready_table
      insert_hackathon_ready  = confluent_flink_statement.insert_hackathon_ready
    }, local.intermediate_tables, local.lab_statements) :
    key => {
      name         = s.statement_name
      catalog      = s.properties["sql.current-catalog"]
      database     = s.properties["sql.current-database"]
      compute_pool = s.compute_pool[0].id
      principal    = s.principal[0].id
      statement    = s.statement
    }
  }
}

# The topics the Real-Time Context Engine serves (D-070), by topic, with the environment and
# cluster each is in, for the root's tests.
output "rtce_topics" {
  value = {
    for t in [confluent_rtce_topic.code_security_decisions] :
    t.topic_name => {
      environment = t.environment[0].id
      cluster     = t.kafka_cluster[0].id
    }
  }
}
