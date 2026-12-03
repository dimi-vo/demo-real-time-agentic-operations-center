# =============================================================================
# A demo environment (D-069, D-084): one presenter's environment with the finished pipeline
# already running, so a demo shows it without anyone typing the labs. It is a per-developer
# stack (../modules/developer): a new environment, the presenter's EnvironmentAdmin binding,
# and the workshop (../modules/workshop_stack) in it, with the seven intermediate tables the
# labs write (intermediate_tables, D-090) and the labs' 19 statements always on, and lab 6.2's
# connection pointing at the presenter's patch agent (patch_agent_url).
#
# Its own root, with its own state and tfvars, so the workshop's apply (../per-developer) can
# never start the labs' statements, which attendees write themselves. The environment is named as
# given; the presenter passes it to `uv run deploy --environment <name>`.
#
# Run with a Global key owned by an OrganizationAdmin. It creates no service accounts and no
# API keys: that one key is the provider credential and signs every Flink statement.
# =============================================================================

locals {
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

# A missing user fails the plan. The presenter must already be in the org (SSO
# first sign-in or an accepted invitation).
data "confluent_user" "presenter" {
  email = var.presenter_email
}

module "demo" {
  source = "../modules/developer"

  user_id                    = data.confluent_user.presenter.id
  environment_name           = var.environment_name
  region                     = var.region
  flink_max_cfu              = var.flink_max_cfu
  csp_hosted_model           = var.csp_hosted_model
  deploy_labs                = true
  intermediate_tables        = true
  patch_agent_url            = var.patch_agent_url
  principal_id               = local.principal_id
  confluent_cloud_api_key    = var.confluent_cloud_api_key
  confluent_cloud_api_secret = var.confluent_cloud_api_secret
}
