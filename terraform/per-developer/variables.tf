# =============================================================================
# Platform-team inputs. Copy terraform.tfvars.example to terraform.tfvars, or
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

variable "developer_emails" {
  description = "One email per person, instructors included. Each must already be a user in the org; this module never invites anyone."
  type        = list(string)

  validation {
    condition     = length(distinct([for e in var.developer_emails : lower(e)])) == length(var.developer_emails)
    error_message = "developer_emails lists someone twice (emails are compared case-insensitively): ${join(", ", distinct([for e in var.developer_emails : e if length([for o in var.developer_emails : o if lower(o) == lower(e)]) > 1]))}. Keep one entry per person."
  }

  # Both lines inline the sanitizing expression from local.sanitized in main.tf,
  # because validations can't read locals before Terraform 1.9. Keep all three
  # copies in step.
  validation {
    condition     = length([for e in var.developer_emails : e if trim(substr(replace(replace(split("@", e)[0], "/[^A-Za-z0-9_-]/", "-"), "/-+/", "-"), 0, 40), "-_") == ""]) == 0
    error_message = "These emails leave nothing to name an environment after once their local part is sanitized (it needs a letter or digit): ${join(", ", [for e in var.developer_emails : e if trim(substr(replace(replace(split("@", e)[0], "/[^A-Za-z0-9_-]/", "-"), "/-+/", "-"), 0, 40), "-_") == ""])}. Fix or remove them."
  }
}

variable "region" {
  description = "AWS region for every developer's Kafka cluster and Flink compute pool. One region for everyone. Must be an AWS region where the Real-Time Context Engine / Lightning Tables and the CSP Hosted model are available."
  type        = string
  default     = "us-east-1"
}

variable "flink_max_cfu" {
  description = "Autoscaling ceiling for each developer's Flink compute pool; CFUs are consumed on demand, not reserved. Sized for every lab running at once, eleven long-running statements (the INSERTs of labs 2.2 and 2.5, the two agent INSERTs of 4.3, one per use case, D-072, checkout's four: the two classifier INSERTs of 5.1, 5.2's router and 5.3's INSERT, D-089, and 6.1's two and 6.4's), the platform's progress INSERT, which runs all the time (D-076), and ad-hoc queries. Not checked against the organization's Flink quota (D-089)."
  type        = number
  default     = 50
}

variable "csp_hosted_model" {
  description = "CSP Hosted model behind each developer's llm_textgen_model. Case-sensitive: the model service matches it exactly. Must be offered in var.region."
  type        = string
  default     = "anthropic.claude-haiku-4-5"
}
