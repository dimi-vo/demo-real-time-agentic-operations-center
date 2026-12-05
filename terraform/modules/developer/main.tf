# =============================================================================
# One developer's stack: their own environment and their EnvironmentAdmin binding on it,
# and in it the workshop (modules/workshop_stack): the Kafka cluster, the platform's Flink
# compute pool, the tables, code_security_decisions' RTCE topic, the model, the progress INSERT
# (D-076), with intermediate_tables the seven intermediate tables (D-090), and with
# deploy_labs the labs' statements (D-069).
#
# No service accounts, no API keys: the platform team's one Global key signs
# every statement and runs as its owner (principal_id).
# =============================================================================

# Always a fresh environment: a reused one may already have a Schema Registry in
# another region, and the first schema registration then fails.
resource "confluent_environment" "main" {
  display_name = var.environment_name

  stream_governance {
    package = "ESSENTIALS"
  }
}

# Bound to the user directly, never through an SSO group mapping: the
# developer's own API keys don't carry group-mapped permissions.
resource "confluent_role_binding" "developer_env_admin" {
  principal   = "User:${var.user_id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.main.resource_name
}

module "workshop_stack" {
  source = "../workshop_stack"

  environment_id             = confluent_environment.main.id
  environment_name           = confluent_environment.main.display_name
  region                     = var.region
  flink_max_cfu              = var.flink_max_cfu
  csp_hosted_model           = var.csp_hosted_model
  deploy_labs                = var.deploy_labs
  intermediate_tables        = var.intermediate_tables
  patch_agent_url            = var.patch_agent_url
  principal_id               = var.principal_id
  confluent_cloud_api_key    = var.confluent_cloud_api_key
  confluent_cloud_api_secret = var.confluent_cloud_api_secret
}
