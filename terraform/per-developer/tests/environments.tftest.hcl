# Apply-time checks of the root: real random suffixes and the handout table.
# `terraform test` (Terraform >= 1.7 for mock_provider). Random runs locally, so the
# suffix is a genuine random_id; confluent, http and time are mocked.

mock_provider "confluent" {
  mock_data "confluent_user" {
    defaults = {
      id = "u-mock01"
    }
  }

  mock_resource "confluent_environment" {
    defaults = {
      id            = "env-mock01"
      resource_name = "crn://confluent.cloud/organization=mock-org/environment=env-mock01"
    }
  }

  mock_data "confluent_flink_region" {
    defaults = {
      rest_endpoint = "https://flink.us-east-1.aws.confluent.cloud"
    }
  }

  mock_resource "confluent_kafka_cluster" {
    defaults = {
      id = "lkc-mock01"
    }
  }
}

mock_provider "http" {
  mock_data "http" {
    defaults = {
      status_code   = 200
      response_body = jsonencode({ spec = { owner = { id = "u-abc123", kind = "User" } } })
    }
  }
}

mock_provider "time" {}

variables {
  confluent_cloud_api_key    = "mock-key"
  confluent_cloud_api_secret = "mock-secret"
  developer_emails           = ["jane.doe@example.com", "john.smith@example.com"]
}

run "env_names_have_suffix_and_env_suffix" {
  assert {
    condition     = can(regex("^jane-doe-[0-9a-f]{4}_env$", module.developer["jane.doe@example.com"].environment_name))
    error_message = "environment name should be <sanitized>-<4 hex>_env"
  }
}

run "handout_lists_every_developer" {
  assert {
    condition = (
      can(regex("jane.doe@example.com", output.handout)) &&
      can(regex("john.smith@example.com", output.handout)) &&
      can(regex("EMAIL", output.handout))
    )
    error_message = "the handout output must list every developer with a header row"
  }

  assert {
    condition     = can(regex("service_metrics/message-viewer", output.validation))
    error_message = "the validation output must link to each service_metrics topic"
  }
}

# The labs' statements never run in the workshop's apply: attendees write them, and the root
# has no switch for them. A demo environment, with them running, is demo/'s (D-084). Nor do the
# seven intermediate tables the labs write: the root takes intermediate_tables' default (D-090).
run "the_workshop_apply_runs_no_lab_statement" {
  assert {
    condition     = alltrue([for m in values(module.developer) : length(m.flink_statements) == 15])
    error_message = "every developer's stack must run only the five input tables, the four decision tables, progress, the model, the progress INSERT and the setup check's table and INSERT"
  }

  assert {
    condition = alltrue([
      for m in values(module.developer) : alltrue([
        for key in ["service_error_rate", "web_gateway_log_windows", "service_health", "ticket_verdicts", "ticket_triage", "ticket_backlog", "cve_findings", "critical_cves"] :
        !contains(keys(m.flink_statements), key)
      ])
    ])
    error_message = "no developer's stack may create an intermediate table (D-090)"
  }
}

# Every environment serves code_security_decisions over the Real-Time Context Engine (D-070),
# in its own environment and cluster.
run "every_environment_serves_code_security_decisions_over_rtce" {
  assert {
    condition = alltrue([
      for m in values(module.developer) : (
        length(m.rtce_topics) == 1 &&
        m.rtce_topics.code_security_decisions.environment == m.environment_id &&
        m.rtce_topics.code_security_decisions.cluster == m.cluster_id
      )
    ])
    error_message = "every developer's environment must have one RTCE topic, code_security_decisions, on its own cluster"
  }
}
