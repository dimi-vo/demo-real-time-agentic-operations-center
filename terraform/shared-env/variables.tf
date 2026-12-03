# =============================================================================
# Shared-environment inputs. Copy terraform.tfvars.example to terraform.tfvars, or
# export TF_VAR_confluent_cloud_api_key / TF_VAR_confluent_cloud_api_secret.
# =============================================================================

variable "confluent_cloud_api_key" {
  description = "Global API key owned by an OrganizationAdmin. It is the provider credential and signs every Flink statement."
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Secret for confluent_cloud_api_key"
  type        = string
  sensitive   = true
}

variable "environment_name" {
  description = "Display name of the one environment, used as-is with no suffix. It is also the Flink catalog every statement uses."
  type        = string

  validation {
    condition     = can(regex("^[A-Za-z0-9]([A-Za-z0-9_-]*[A-Za-z0-9])?$", var.environment_name))
    error_message = "environment_name must be a Confluent display name: only letters, digits, \"_\" and \"-\", starting and ending with a letter or digit."
  }
}

variable "participant_emails" {
  description = "One email per person, instructors included. Each must already be a user in the org; this root never invites anyone. Each one gets EnvironmentAdmin on the environment."
  type        = list(string)

  validation {
    condition     = length(distinct([for e in var.participant_emails : lower(e)])) == length(var.participant_emails)
    error_message = "participant_emails lists someone twice (emails are compared case-insensitively): ${join(", ", distinct([for e in var.participant_emails : e if length([for o in var.participant_emails : o if lower(o) == lower(e)]) > 1]))}. Keep one entry per person."
  }
}

variable "teams" {
  description = "One name per team; each gets its own Flink compute pool, RIVER-OOPS-DEMO-<team>-pool. Terraform knows nothing else about a team: not who is in it, nor which use case it takes."
  type        = list(string)

  validation {
    condition     = length(var.teams) > 0
    error_message = "teams needs at least one team."
  }

  validation {
    condition     = length(distinct([for t in var.teams : lower(t)])) == length(var.teams)
    error_message = "teams lists a team twice (names are compared case-insensitively): ${join(", ", distinct([for t in var.teams : t if length([for o in var.teams : o if lower(o) == lower(t)]) > 1]))}. Keep one entry per team."
  }

  # The name goes into RIVER-OOPS-DEMO-<team>-pool, which must be a valid pool name.
  validation {
    condition     = alltrue([for t in var.teams : can(regex("^[A-Za-z0-9][A-Za-z0-9_-]*$", t))])
    error_message = "These team names don't fit in a pool name (letters, digits, \"_\" and \"-\", starting with a letter or digit): ${join(", ", [for t in var.teams : t if !can(regex("^[A-Za-z0-9][A-Za-z0-9_-]*$", t))])}."
  }
}

variable "region" {
  description = "AWS region for the Kafka cluster and every Flink compute pool. Must be an AWS region where the Real-Time Context Engine / Lightning Tables and the CSP Hosted model are available."
  type        = string
  default     = "us-east-1"
}

variable "flink_max_cfu" {
  description = "Autoscaling ceiling for each Flink compute pool, the platform pool included; CFUs are consumed on demand, not reserved. The platform pool runs the platform's statements, the progress INSERT among them (D-076); each team pool runs its own team's statements and ad-hoc queries, checkout's the most: four long-running ones, the two classifier INSERTs of 5.1, 5.2's router and 5.3's INSERT (D-089). Every pool can reach this ceiling, so check the organization's Flink quota against it times the number of pools (D-089)."
  type        = number
  default     = 50
}

variable "csp_hosted_model" {
  description = "CSP Hosted model behind llm_textgen_model. Case-sensitive: the model service matches it exactly. Must be offered in var.region."
  type        = string
  default     = "anthropic.claude-haiku-4-5"
}
