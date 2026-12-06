# The demo root on its own: one environment, named as given, the presenter bound directly as
# EnvironmentAdmin, and the workshop in it with the labs' statements always on. What the
# statements hold is modules/workshop_stack's, tested in ../modules/tests/workshop_stack.tftest.hcl;
# here only how this root uses it. `terraform test` (Terraform >= 1.7 for mock_provider).
# Every provider is mocked, so nothing here talks to Confluent Cloud or sleeps.

mock_provider "confluent" {
  mock_data "confluent_user" {
    defaults = {
      id = "u-presenter01"
    }
  }

  mock_resource "confluent_environment" {
    defaults = {
      id            = "env-demo01"
      resource_name = "crn://confluent.cloud/organization=mock-org/environment=env-demo01"
    }
  }

  mock_resource "confluent_kafka_cluster" {
    defaults = {
      id = "lkc-demo01"
    }
  }

  mock_data "confluent_flink_region" {
    defaults = {
      rest_endpoint = "https://flink.us-east-1.aws.confluent.cloud"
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
  environment_name           = "river-oops-demo"
  presenter_email            = "presenter@example.com"
  patch_agent_url            = "https://patch-agent.example.com"
}

# Named as given, with no suffix, and the presenter's own user bound to it directly.
run "the_environment_is_named_as_given_and_bound_to_the_presenter" {
  assert {
    condition     = module.demo.environment_name == "river-oops-demo"
    error_message = "the environment should be named var.environment_name as-is"
  }

  assert {
    condition = (
      module.demo.environment_id == "env-demo01" &&
      can(regex("uv run deploy --environment river-oops-demo\n", output.demo)) &&
      can(regex("https://patch-agent.example.com", output.demo))
    )
    error_message = "the demo output must give the environment, the patch agent's endpoint and the presenter's deploy command"
  }
}

# The labs' 20 statements always run here (D-069), as the key's owner, in the demo's catalog,
# with lab 6.2's connection pointing at patch_agent_url (D-070). So do the eight intermediate
# tables they write: the demo sets intermediate_tables (D-090).
run "the_labs_statements_always_run" {
  assert {
    condition     = length(module.demo.flink_statements) == 43
    error_message = "the demo must run the nineteen tables, the model, the progress INSERT, the setup check's table and INSERT, and the labs' 20 statements"
  }

  assert {
    condition = alltrue([
      for key in ["service_error_rate", "web_gateway_log_windows", "service_health", "ticket_verdicts", "ticket_triage", "ticket_backlog", "cve_findings", "critical_cves"] :
      contains(keys(module.demo.flink_statements), key)
    ])
    error_message = "the demo must create all eight intermediate tables, which its lab statements write (D-090)"
  }

  assert {
    condition = alltrue([
      for s in values(module.demo.flink_statements) :
      s.principal == "u-abc123" && s.catalog == "river-oops-demo" && s.database == "RIVER-OOPS-DEMO-CLUSTER"
    ])
    error_message = "every statement must run as the key's owner in the demo environment and its cluster"
  }

  assert {
    condition = (
      contains(keys(module.demo.flink_statements), "create_patch_agent_tool") &&
      strcontains(module.demo.flink_statements.create_patch_agent_connection.statement, "'endpoint' = 'https://patch-agent.example.com',\n")
    )
    error_message = "lab 6.2's connection must point at patch_agent_url, and its tool must exist"
  }
}

# The demo serves code_security_decisions over the Real-Time Context Engine (D-070) on its own
# cluster.
run "the_demo_serves_code_security_decisions_over_rtce" {
  assert {
    condition = (
      length(module.demo.rtce_topics) == 1 &&
      module.demo.rtce_topics.code_security_decisions.environment == "env-demo01" &&
      module.demo.rtce_topics.code_security_decisions.cluster == "lkc-demo01"
    )
    error_message = "the demo must have one RTCE topic, code_security_decisions, on its own cluster"
  }
}

# patch_agent_url is lab 6.2's endpoint: a URL with its scheme, which Flink adds the agent
# card's path to, so without a trailing slash.
run "patch_agent_url_needs_its_scheme" {
  command = plan

  variables {
    patch_agent_url = "patch-agent.example.com"
  }

  expect_failures = [var.patch_agent_url]
}

run "patch_agent_url_has_no_trailing_slash" {
  command = plan

  variables {
    patch_agent_url = "https://patch-agent.example.com/"
  }

  expect_failures = [var.patch_agent_url]
}

run "environment_name_must_be_a_display_name" {
  command = plan

  variables {
    environment_name = "river oops demo"
  }

  expect_failures = [var.environment_name]
}
