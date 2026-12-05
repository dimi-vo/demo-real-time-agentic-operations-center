# =============================================================================
# The workshop itself, inside an environment someone else made: a Kafka cluster, the
# platform's Flink compute pool, and the workshop's tables (five source tables, the four
# decision tables and progress, the running score), code_security_decisions' RTCE topic, the
# model and the INSERT that keeps progress filled (statements.tf, D-076), with
# intermediate_tables the seven tables in between (D-090), and with deploy_labs the labs'
# statements (D-069). It takes the environment as an input, so there
# is one copy of every statement for whichever root makes the environment: modules/developer
# calls it once per developer, in that developer's own environment, and shared-env/ once, in
# the one environment every team shares, without the labs. The cluster and pool names are
# fixed, because the deploy finds them by name inside the environment.
#
# No service accounts, no API keys: the platform team's one Global key signs
# every statement and runs as its owner (principal_id).
# =============================================================================

locals {
  name_prefix = "RIVER-OOPS-DEMO"
}

data "confluent_organization" "main" {}

resource "confluent_kafka_cluster" "main" {
  display_name = "${local.name_prefix}-CLUSTER"
  cloud        = "AWS"
  region       = var.region
  availability = "SINGLE_ZONE"

  standard {}

  environment {
    id = var.environment_id
  }
}

# Schema Registry comes up with the environment's first cluster, in that
# cluster's region, so look it up only once ours exists. The CREATE TABLEs
# register schemas in it, so the statements wait for it too.
data "confluent_schema_registry_cluster" "main" {
  environment {
    id = var.environment_id
  }

  depends_on = [confluent_kafka_cluster.main]
}

data "confluent_flink_region" "main" {
  cloud  = "AWS"
  region = var.region
}

resource "confluent_flink_compute_pool" "main" {
  display_name = "${local.name_prefix}-pool"
  cloud        = "AWS"
  region       = var.region
  max_cfu      = var.flink_max_cfu

  environment {
    id = var.environment_id
  }
}

# A statement sent 1 s after its cluster came up once went FAILED server-side,
# and the provider's retry then hit 409 "already exists". Every statement waits
# for this short pause (tests/workshop_stack.tftest.hcl).
resource "time_sleep" "cluster_settle" {
  create_duration = "60s"

  depends_on = [data.confluent_schema_registry_cluster.main]
}
