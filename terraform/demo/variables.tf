# =============================================================================
# Demo inputs. Copy terraform.tfvars.example to terraform.tfvars, or export
# TF_VAR_confluent_cloud_api_key / TF_VAR_confluent_cloud_api_secret.
# =============================================================================

variable "confluent_cloud_api_key" {
  description = "Global API key owned by an OrganizationAdmin: the provider credential. `uv run create-statements --tfvars` reads it from here too and signs the Flink statements with it (D-122)."
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Secret for confluent_cloud_api_key"
  type        = string
  sensitive   = true
}

variable "environment_name" {
  description = "Display name of the demo environment, used as-is with no suffix. It is also the Flink catalog every statement uses, and what the presenter passes to `uv run deploy --environment`."
  type        = string

  validation {
    condition     = can(regex("^[A-Za-z0-9]([A-Za-z0-9_-]*[A-Za-z0-9])?$", var.environment_name))
    error_message = "environment_name must be a Confluent display name: only letters, digits, \"_\" and \"-\", starting and ending with a letter or digit."
  }
}

variable "presenter_email" {
  description = "The presenter's email. They must already be a user in the org; this root never invites anyone. They get EnvironmentAdmin on the demo environment."
  type        = string
}

variable "patch_agent_url" {
  description = "The URL of the tunnel in front of the presenter's `uv run patch-agent`: lab 6.2's connection endpoint (D-070). No resource uses it: `uv run create-statements --with-solution` reads it from this root, and won't run if it leaves Terraform (D-122)."
  type        = string

  # Flink adds the agent card's path (/.well-known/agent-card.json) to the endpoint.
  validation {
    condition     = can(regex("^https?://[^\\s']+$", var.patch_agent_url)) && !endswith(var.patch_agent_url, "/")
    error_message = "patch_agent_url must be a URL with its scheme and no trailing slash, as the tunnel prints it (e.g. https://example.trycloudflare.com)."
  }
}

variable "region" {
  description = "AWS region for the Kafka cluster and Flink compute pool. Must be an AWS region where the Real-Time Context Engine / Lightning Tables and the CSP Hosted model are available."
  type        = string
  default     = "us-east-1"
}

variable "flink_max_cfu" {
  description = "Autoscaling ceiling for the Flink compute pool; CFUs are consumed on demand, not reserved. The demo runs twelve long-running statements at once, the labs' eleven (5.2's router among them, D-089) and the progress INSERT. 50 is Confluent Cloud's maximum, as in shared-env (D-089); not checked against the organization's Flink quota."
  type        = number
  default     = 50
}
