# =============================================================================
# A shared workshop environment (D-079): one environment for every team, with the
# workshop's infrastructure (../modules/workshop_stack) in it, built once by the platform team:
# the Kafka cluster and the platform's Flink compute pool. Beside the platform pool, each team
# gets its own pool, <team>-pool, for its own statements, and every participant
# gets EnvironmentAdmin on the environment.
#
# The platform's statements come after the apply: `uv run create-statements --tfvars
# terraform/shared-env/terraform.tfvars` creates the tables (the inputs, the four decision
# tables, progress and the setup check's), the model, the INSERT that keeps the running score in
# progress (D-076) and the Real-Time Context Engine on code_security_decisions (D-121, D-122).
# Never the labs' statements, which participants write, lab 6.2's connection to a patch agent
# included (D-085).
#
# One environment, named as given, with its own state and tfvars. Each team takes a use case,
# and each use case has its own output tables and its own row in progress, so one set of tables
# serves every team. Every participant can see and change every team's work, the platform's
# statements included: teams stay out of each other's way by convention only, and Terraform
# knows neither who is in a team nor which use case it takes.
#
# Removing an email destroys only that person's binding. Removing a team destroys its pool
# and whatever runs on it.
#
# Run with a Global key owned by an OrganizationAdmin. It creates no service accounts and no
# API keys: that one key is the provider credential, and create-statements signs the
# statements with it.
# Participants mint their own keys and write a credential card
# (`uv run deploy --environment <name>`).
# =============================================================================

locals {
  emails = toset(var.participant_emails)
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

# The cluster and the platform pool, the same as in the demo environment.
module "workshop_stack" {
  source = "../modules/workshop_stack"

  environment_id = confluent_environment.main.id
  region         = var.region
  flink_max_cfu  = var.flink_max_cfu
}

# A team picks its pool by hand, in the Console or VS Code.
resource "confluent_flink_compute_pool" "team" {
  for_each = toset(var.teams)

  display_name = "${each.key}-pool"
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
