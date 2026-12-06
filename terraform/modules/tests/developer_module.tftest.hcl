# modules/developer on its own: one developer's environment and binding, and the workshop
# built in that environment. What the workshop holds (the cluster, the pool and the
# statements) is modules/workshop_stack's, tested in workshop_stack.tftest.hcl beside this file.
# `terraform test` (Terraform >= 1.7 for mock_provider). Every provider is mocked, so
# nothing here talks to Confluent Cloud or sleeps.

mock_provider "confluent" {
  mock_resource "confluent_environment" {
    defaults = {
      id            = "env-abc123"
      resource_name = "crn://confluent.cloud/organization=mock-org/environment=env-abc123"
    }
  }

  mock_data "confluent_flink_region" {
    defaults = {
      rest_endpoint = "https://flink.eu-central-1.aws.confluent.cloud"
    }
  }
}

mock_provider "time" {}

variables {
  user_id                    = "u-dev01"
  environment_name           = "John-Doe-c21e_env"
  region                     = "eu-central-1"
  flink_max_cfu              = 20
  csp_hosted_model           = "anthropic.claude-haiku-4-5"
  deploy_labs                = false
  patch_agent_url            = ""
  principal_id               = "u-abc123"
  confluent_cloud_api_key    = "MOCKGLOBALKEY"
  confluent_cloud_api_secret = "mock-global-secret"
}

run "environment_and_direct_binding" {
  module {
    source = "./developer"
  }

  assert {
    condition = (
      confluent_environment.main.display_name == "John-Doe-c21e_env" &&
      confluent_environment.main.stream_governance[0].package == "ESSENTIALS"
    )
    error_message = "the environment should be named var.environment_name, with Stream Governance ESSENTIALS"
  }

  assert {
    condition = (
      confluent_role_binding.developer_env_admin.principal == "User:u-dev01" &&
      confluent_role_binding.developer_env_admin.role_name == "EnvironmentAdmin" &&
      confluent_role_binding.developer_env_admin.crn_pattern == confluent_environment.main.resource_name
    )
    error_message = "the developer should be a direct User: EnvironmentAdmin on their own environment"
  }
}

# The workshop goes in the developer's own environment: modules/developer hands
# modules/workshop_stack this environment and passes its outputs through. Applied, not
# planned, so the mocked environment and cluster ids are known.
run "the_workshop_is_built_in_the_developers_environment" {
  module {
    source = "./developer"
  }

  assert {
    condition = (
      length(output.flink_statements) == 15 &&
      alltrue([
        for s in values(output.flink_statements) :
        s.catalog == confluent_environment.main.display_name && s.database == "RIVER-OOPS-DEMO-CLUSTER"
      ])
    )
    error_message = "the developer's stack must pass through the workshop's 15 statements (no intermediate tables by default, D-090), each in the developer's own environment and its cluster"
  }

  assert {
    condition = (
      output.rtce_topics.code_security_decisions.environment == confluent_environment.main.id &&
      output.rtce_topics.code_security_decisions.cluster == output.cluster_id
    )
    error_message = "the developer's stack must pass through the RTCE topic, in the developer's own environment and cluster"
  }
}
