# The shared root on its own: one environment with the workshop in it, one pool per team
# beside the platform pool, and every participant bound directly as EnvironmentAdmin. What the
# workshop holds (the cluster, the platform pool and the statements) is
# modules/workshop_stack's, tested in ../modules/tests/workshop_stack.tftest.hcl; here only how this
# root uses it. `terraform test` (Terraform >= 1.7 for mock_provider). Every provider is
# mocked, so nothing here talks to Confluent Cloud or sleeps.

mock_provider "confluent" {
  mock_resource "confluent_environment" {
    defaults = {
      id            = "env-shared01"
      resource_name = "crn://confluent.cloud/organization=mock-org/environment=env-shared01"
    }
  }

  mock_resource "confluent_kafka_cluster" {
    defaults = {
      id = "lkc-shared01"
    }
  }

  mock_data "confluent_flink_region" {
    defaults = {
      rest_endpoint = "https://flink.us-east-1.aws.confluent.cloud"
    }
  }

  # Each participant is a different user, so a binding on the wrong one shows.
  override_data {
    target = data.confluent_user.participant["jane.doe@example.com"]
    values = { id = "u-jane01" }
  }

  override_data {
    target = data.confluent_user.participant["john.smith@example.com"]
    values = { id = "u-john01" }
  }

  # Every pool gets its own ID, so a statement on the wrong pool shows.
  override_resource {
    target = module.workshop_stack.confluent_flink_compute_pool.main
    values = { id = "lfcp-platform" }
  }

  override_resource {
    target = confluent_flink_compute_pool.team["red"]
    values = { id = "lfcp-red" }
  }

  override_resource {
    target = confluent_flink_compute_pool.team["green"]
    values = { id = "lfcp-green" }
  }

  override_resource {
    target = confluent_flink_compute_pool.team["blue"]
    values = { id = "lfcp-blue" }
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

# Three teams and two participants, both listed out of order, so the output's sorting shows.
variables {
  confluent_cloud_api_key    = "mock-key"
  confluent_cloud_api_secret = "mock-secret"
  environment_name           = "river-oops-hackathon"
  participant_emails         = ["john.smith@example.com", "jane.doe@example.com"]
  teams                      = ["red", "green", "blue"]
}

# One environment, named as given with no suffix, and the workshop's one cluster in it: every
# statement's database is the cluster's name.
run "one_environment_and_one_cluster" {
  command = plan

  assert {
    condition = (
      confluent_environment.main.display_name == "river-oops-hackathon" &&
      confluent_environment.main.stream_governance[0].package == "ESSENTIALS"
    )
    error_message = "the environment should be named var.environment_name as-is, with Stream Governance ESSENTIALS"
  }

  assert {
    condition = alltrue([
      for s in values(module.workshop_stack.flink_statements) :
      s.catalog == "river-oops-hackathon" && s.database == "RIVER-OOPS-DEMO-CLUSTER"
    ])
    error_message = "every statement must target this environment and its one cluster, RIVER-OOPS-DEMO-CLUSTER"
  }
}

# The platform pool and one pool per team: 4 pools for 3 teams, each with the same ceiling.
run "a_pool_per_team_beside_the_platform_pool" {
  command = plan

  variables {
    region        = "eu-central-1"
    flink_max_cfu = 12
  }

  assert {
    condition = (
      length(confluent_flink_compute_pool.team) == 3 &&
      sort(concat(
        [module.workshop_stack.compute_pool_name],
        [for p in values(confluent_flink_compute_pool.team) : p.display_name],
        )) == sort([
        "RIVER-OOPS-DEMO-pool",
        "RIVER-OOPS-DEMO-red-pool",
        "RIVER-OOPS-DEMO-green-pool",
        "RIVER-OOPS-DEMO-blue-pool",
      ])
    )
    error_message = "expected 4 pools: RIVER-OOPS-DEMO-pool and RIVER-OOPS-DEMO-<team>-pool for each of the 3 teams"
  }

  assert {
    condition = alltrue([
      for p in values(confluent_flink_compute_pool.team) :
      p.cloud == "AWS" && p.region == "eu-central-1" && p.max_cfu == 12
    ])
    error_message = "every team pool must be on AWS in var.region, with max_cfu from flink_max_cfu"
  }
}

# Bound to each user directly, never through an SSO group mapping. Applied, not planned, so the
# mocked environment's CRN is known.
run "every_participant_is_a_direct_environment_admin" {
  assert {
    condition = (
      length(confluent_role_binding.participant) == 2 &&
      confluent_role_binding.participant["jane.doe@example.com"].principal == "User:u-jane01" &&
      confluent_role_binding.participant["john.smith@example.com"].principal == "User:u-john01"
    )
    error_message = "expected one binding per participant, each on that participant's own User:<id>"
  }

  assert {
    condition = alltrue([
      for b in values(confluent_role_binding.participant) :
      b.role_name == "EnvironmentAdmin" && b.crn_pattern == confluent_environment.main.resource_name
    ])
    error_message = "every participant must be EnvironmentAdmin on this environment's CRN"
  }

  assert {
    condition = alltrue([
      for p in values(confluent_flink_compute_pool.team) : p.environment[0].id == confluent_environment.main.id
    ])
    error_message = "every team pool must be in this environment"
  }
}

# The apply runs no lab statement, not even lab 6.2's connection: participants write them all
# (D-085). Nor any of the seven intermediate tables: each team designs its own pipeline, so it
# gets the inputs, the decision tables and progress, and nothing in between (D-090). The RTCE
# topic on code_security_decisions is a platform resource, so it is there.
run "no_lab_statement_and_the_rtce_topic" {
  command = plan

  assert {
    condition = sort(keys(module.workshop_stack.flink_statements)) == sort([
      "service_metrics",
      "service_deployments",
      "answer_key",
      "support_tickets",
      "cve_scans",
      "web_gateway_logs",
      "web_gateway_decisions",
      "payments_decisions",
      "checkout_decisions",
      "code_security_decisions",
      "progress",
      "llm_textgen_model",
      "insert_progress",
      "hackathon_ready",
      "insert_hackathon_ready",
    ])
    error_message = "the shared environment must run the six input tables, the four decision tables, progress, the model, the progress INSERT and the setup check's table and INSERT, and no intermediate table or lab statement"
  }

  assert {
    condition     = keys(module.workshop_stack.rtce_topics) == ["code_security_decisions"]
    error_message = "the shared environment must have one RTCE topic, code_security_decisions"
  }
}

# The platform's statements run on the platform pool, as the key's owner, and none on a team
# pool: the team pools are the teams' own. Applied, so the pool IDs are known.
run "every_platform_statement_runs_on_the_platform_pool_as_the_key_owner" {
  assert {
    condition = (
      module.workshop_stack.compute_pool_id == "lfcp-platform" &&
      alltrue([
        for s in values(module.workshop_stack.flink_statements) :
        s.compute_pool == "lfcp-platform" && s.principal == "u-abc123"
      ])
    )
    error_message = "every platform statement must run on the platform pool and as the Global key's owner"
  }

  assert {
    condition = alltrue([
      for s in values(module.workshop_stack.flink_statements) :
      !contains([for p in values(confluent_flink_compute_pool.team) : p.id], s.compute_pool)
    ])
    error_message = "no platform statement may run on a team pool"
  }

  assert {
    condition = (
      module.workshop_stack.rtce_topics.code_security_decisions.environment == "env-shared01" &&
      module.workshop_stack.rtce_topics.code_security_decisions.cluster == module.workshop_stack.cluster_id
    )
    error_message = "the RTCE topic must be in this environment, on the workshop's cluster"
  }
}

# The block the platform team prints with `terraform output -raw workshop`, and the one
# validation link.
run "the_workshop_output_lists_every_team_pool_and_participant" {
  assert {
    condition = alltrue([
      for s in [
        "river-oops-hackathon",
        "env-shared01",
        "https://confluent.cloud/environments/env-shared01",
        "lkc-shared01",
        "RIVER-OOPS-DEMO-pool",
        "lfcp-platform",
        "RIVER-OOPS-DEMO-red-pool",
        "lfcp-red",
        "RIVER-OOPS-DEMO-green-pool",
        "lfcp-green",
        "RIVER-OOPS-DEMO-blue-pool",
        "lfcp-blue",
        "jane.doe@example.com",
        "john.smith@example.com",
      ] : strcontains(output.workshop, s)
    ])
    error_message = "the workshop output must give the environment's name, ID and Console URL, the cluster ID, every pool's name and ID, and every participant"
  }

  assert {
    condition = (
      can(regex("(?s)RIVER-OOPS-DEMO-blue-pool +lfcp-blue\n.*RIVER-OOPS-DEMO-green-pool +lfcp-green\n.*RIVER-OOPS-DEMO-red-pool +lfcp-red\n", output.workshop)) &&
      can(regex("(?s)jane\\.doe@example\\.com.*john\\.smith@example\\.com", output.workshop))
    )
    error_message = "the workshop output must list the team pools, each with its ID, and the participants, both sorted"
  }

  assert {
    condition     = !strcontains(output.workshop, "Patch agent")
    error_message = "the workshop output must not mention a patch agent: the shared environment has no connection to one"
  }

  assert {
    condition = (
      length(regexall("https://", output.validation)) == 1 &&
      strcontains(output.validation, "https://confluent.cloud/environments/env-shared01/clusters/lkc-shared01/topics/service_metrics/message-viewer?tab=schema")
    )
    error_message = "the validation output must be one link to this cluster's service_metrics schema"
  }
}

run "rejects_duplicate_emails" {
  command = plan

  variables {
    participant_emails = ["dup@example.com", "DUP@example.com"]
  }

  expect_failures = [var.participant_emails]
}

run "rejects_duplicate_teams_by_case" {
  command = plan

  variables {
    teams = ["red", "Red"]
  }

  expect_failures = [var.teams]
}

# RIVER-OOPS-DEMO-<team>-pool must be a valid pool name.
run "rejects_a_team_name_with_a_space" {
  command = plan

  variables {
    teams = ["red team"]
  }

  expect_failures = [var.teams]
}

run "rejects_a_team_name_not_starting_alphanumeric" {
  command = plan

  variables {
    teams = ["-red"]
  }

  expect_failures = [var.teams]
}

run "rejects_an_empty_teams_list" {
  command = plan

  variables {
    teams = []
  }

  expect_failures = [var.teams]
}

run "rejects_an_environment_name_with_a_space" {
  command = plan

  variables {
    environment_name = "river oops"
  }

  expect_failures = [var.environment_name]
}

run "rejects_an_environment_name_not_ending_alphanumeric" {
  command = plan

  variables {
    environment_name = "river-oops_"
  }

  expect_failures = [var.environment_name]
}
