# =============================================================================
# A shared workshop environment (D-079): one environment for every team, with the
# workshop (../modules/workshop_stack) in it, built once by the platform team: the Kafka
# cluster, the platform's Flink compute pool, the tables (the five inputs, the four decision
# tables, progress and the setup check's), the model, the INSERT that keeps the running score
# in progress (D-076), and the Real-Time Context Engine on code_security_decisions. Never the
# labs' statements, which participants write, lab 6.2's connection to a patch agent included
# (D-085). Beside the platform pool, each team gets its own pool, RIVER-OOPS-DEMO-<team>-pool,
# for its own statements, and every participant gets EnvironmentAdmin on the environment.
#
# The per-developer root (../per-developer) gives each person their own environment, named after
# their email. This root makes one, named as given, and has its own state and tfvars. Each
# team takes a use case, and each use case has its own output tables and its own row in
# progress, so one set of tables serves every team. Every participant can see and change every
# team's work, the platform's statements included: teams stay out of each other's way by
# convention only, and Terraform knows neither who is in a team nor which use case it takes.
#
# Removing an email destroys only that person's binding. Removing a team destroys its pool
# and whatever runs on it.
#
# Run with a Global key owned by an OrganizationAdmin. It creates no service accounts and no
# API keys: that one key is the provider credential and signs every Flink statement.
# Participants mint their own keys and write a credential card
# (`uv run deploy --track pre-provisioned --environment <name>`).
# =============================================================================

locals {
  emails = toset(var.participant_emails)

  # The key's own owner. An OrganizationAdmin can't create keys for, or run
  # statements as, another user, so every statement runs as the platform team.
  principal_id = jsondecode(data.http.key_owner.response_body).spec.owner.id
}

data "http" "key_owner" {
  url = "https://api.confluent.cloud/iam/v2/api-keys/${var.confluent_cloud_api_key}"
  request_headers = {
    Accept        = "application/json"
    Authorization = "Basic ${base64encode("${var.confluent_cloud_api_key}:${var.confluent_cloud_api_secret}")}"
  }

  lifecycle {
    postcondition {
      condition     = self.status_code == 200
      error_message = "GET /iam/v2/api-keys/<key> returned ${self.status_code}: confluent_cloud_api_key or its secret is wrong, or the key has expired or been deleted."
    }
  }
}

# A missing user fails the plan. Participants must already be in the org (SSO
# first sign-in or an accepted invitation).
data "confluent_user" "participant" {
  for_each = local.emails
  email    = each.key
}

# A fresh environment: a reused one may already have a Schema Registry in
# another region, and the first schema registration then fails.
resource "confluent_environment" "main" {
  display_name = var.environment_name

  stream_governance {
    package = "ESSENTIALS"
  }
}

# The cluster, the platform pool and the platform's statements, the same as in every
# per-developer environment. No lab statement: the teams write them all (D-085).
module "workshop_stack" {
  source = "../modules/workshop_stack"

  environment_id             = confluent_environment.main.id
  environment_name           = confluent_environment.main.display_name
  region                     = var.region
  flink_max_cfu              = var.flink_max_cfu
  csp_hosted_model           = var.csp_hosted_model
  deploy_labs                = false
  patch_agent_url            = ""
  principal_id               = local.principal_id
  confluent_cloud_api_key    = var.confluent_cloud_api_key
  confluent_cloud_api_secret = var.confluent_cloud_api_secret
}

# A team picks its pool by hand, in the Console or VS Code. The deploy tells a shared
# environment from a per-developer one by these pools (scripts/preprovisioned/lookup.py), so
# keep the name pattern.
resource "confluent_flink_compute_pool" "team" {
  for_each = toset(var.teams)

  display_name = "RIVER-OOPS-DEMO-${each.key}-pool"
  cloud        = "AWS"
  region       = var.region
  max_cfu      = var.flink_max_cfu

  environment {
    id = confluent_environment.main.id
  }
}

# Bound to the user directly, never through an SSO group mapping: the
# participant's own API keys don't carry group-mapped permissions.
resource "confluent_role_binding" "participant" {
  for_each = local.emails

  principal   = "User:${data.confluent_user.participant[each.key].id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.main.resource_name
}
