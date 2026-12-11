# The demo root on its own: one environment, named as given, the presenter bound directly as
# EnvironmentAdmin, the workshop's cluster and pool in it (tested in
# ../modules/tests/workshop_stack.tftest.hcl), and patch_agent_url, which no resource uses but
# `uv run create-statements --labs` reads (D-122), still validated. `terraform test` (Terraform
# >= 1.7 for mock_provider). The provider is mocked, so nothing here talks to Confluent Cloud.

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
}

variables {
  confluent_cloud_api_key    = "mock-key"
  confluent_cloud_api_secret = "mock-secret"
  environment_name           = "r-taco-demo"
  presenter_email            = "presenter@example.com"
  patch_agent_url            = "https://patch-agent.example.com"
}

# Named as given, with no suffix, and the presenter's own user bound to it directly, never
# through an SSO group mapping. Applied, not planned, so the mocked CRN and IDs are known.
run "the_environment_is_named_as_given_and_bound_to_the_presenter" {
  assert {
    condition = (
      confluent_environment.main.display_name == "r-taco-demo" &&
      confluent_environment.main.stream_governance[0].package == "ESSENTIALS"
    )
    error_message = "the environment should be named var.environment_name as-is, with Stream Governance ESSENTIALS"
  }

  assert {
    condition = (
      confluent_role_binding.presenter_env_admin.principal == "User:u-presenter01" &&
      confluent_role_binding.presenter_env_admin.role_name == "EnvironmentAdmin" &&
      confluent_role_binding.presenter_env_admin.crn_pattern == confluent_environment.main.resource_name
    )
    error_message = "the presenter should be a direct User: EnvironmentAdmin on the demo environment"
  }

  assert {
    condition     = module.workshop_stack.cluster_id == "lkc-demo01"
    error_message = "the workshop's cluster should be built in the demo environment"
  }
}

# The block the presenter prints with `terraform output -raw demo`.
run "the_demo_output_gives_the_environment_and_the_presenters_commands" {
  assert {
    condition = alltrue([
      for s in [
        "r-taco-demo (env-demo01)",
        "https://confluent.cloud/environments/env-demo01",
        "lkc-demo01",
        "https://patch-agent.example.com",
        "presenter@example.com",
        "uv run create-statements --tfvars terraform/demo/terraform.tfvars --labs\n",
        "uv run deploy --environment r-taco-demo --demo\n",
      ] : strcontains(output.demo, s)
    ])
    error_message = "the demo output must give the environment, the cluster, the patch agent's endpoint, the presenter, the statements' command and the presenter's deploy command with --demo"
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
    environment_name = "r taco demo"
  }

  expect_failures = [var.environment_name]
}
