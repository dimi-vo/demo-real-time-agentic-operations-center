# modules/workshop_stack on its own: the cluster and the platform pool every root builds in the
# environment it gives the module. No statement: `uv run create-statements` creates them after
# the apply (D-122). `terraform test` (Terraform >= 1.7 for mock_provider). The provider is
# mocked, so nothing here talks to Confluent Cloud. The environment is an input here, so its ID
# comes from the variables, not from a mocked resource.

mock_provider "confluent" {}

variables {
  environment_id = "env-abc123"
  region         = "eu-central-1"
  flink_max_cfu  = 20
}

# The deploy finds the cluster and pool by these names.
run "cluster_and_pool" {
  command = plan

  module {
    source = "./workshop_stack"
  }

  assert {
    condition = (
      confluent_kafka_cluster.main.display_name == "R-TACO-DEMO-CLUSTER" &&
      confluent_kafka_cluster.main.cloud == "AWS" &&
      confluent_kafka_cluster.main.region == "eu-central-1" &&
      confluent_kafka_cluster.main.availability == "SINGLE_ZONE" &&
      length(confluent_kafka_cluster.main.standard) == 1
    )
    error_message = "expected a Standard single-zone R-TACO-DEMO-CLUSTER on AWS in var.region"
  }

  assert {
    condition = (
      confluent_flink_compute_pool.main.display_name == "R-TACO-DEMO-pool" &&
      confluent_flink_compute_pool.main.cloud == "AWS" &&
      confluent_flink_compute_pool.main.region == "eu-central-1" &&
      confluent_flink_compute_pool.main.max_cfu == 20
    )
    error_message = "expected a R-TACO-DEMO-pool on AWS in var.region with max_cfu from the variable"
  }

  # shared-env prints the platform pool's name from here.
  assert {
    condition     = output.compute_pool_name == "R-TACO-DEMO-pool"
    error_message = "the module must give the platform pool's name"
  }
}
