# =============================================================================
# A demo environment (D-069, D-084): one presenter's environment, built to show the finished
# pipeline without anyone typing the labs. A new environment, the presenter's EnvironmentAdmin
# binding, and in it the workshop's cluster and platform pool (../modules/workshop_stack).
#
# The statements come after the apply: `uv run create-statements --tfvars
# terraform/demo/terraform.tfvars --labs` creates the platform's and the labs' 43, lab 6.2's
# connection pointing at patch_agent_url, and code_security_decisions' RTCE topic (D-121, D-122).
# patch_agent_url is here for the script alone: no resource uses it, and --labs won't run without
# it.
#
# Its own root, with its own state and tfvars. The environment is named as given; the presenter
# passes it to `uv run deploy --environment <name> --demo`, whose --demo writes a card without
# the shared environment's guards (D-123).
#
# Run with a Global key owned by an OrganizationAdmin. It creates no service accounts and no
# API keys: that one key is the provider credential.
# =============================================================================

# A missing user fails the plan. The presenter must already be in the org (SSO
# first sign-in or an accepted invitation).
data "confluent_user" "presenter" {
  email = var.presenter_email
}

# Always a fresh environment: a reused one may already have a Schema Registry in
# another region, and the first schema registration then fails.
resource "confluent_environment" "main" {
  display_name = var.environment_name

  stream_governance {
    package = "ESSENTIALS"
  }
}

# Bound to the user directly, never through an SSO group mapping: the
# presenter's own API keys don't carry group-mapped permissions.
resource "confluent_role_binding" "presenter_env_admin" {
  principal   = "User:${data.confluent_user.presenter.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.main.resource_name
}

module "workshop_stack" {
  source = "../modules/workshop_stack"

  environment_id = confluent_environment.main.id
  region         = var.region
  flink_max_cfu  = var.flink_max_cfu
}
