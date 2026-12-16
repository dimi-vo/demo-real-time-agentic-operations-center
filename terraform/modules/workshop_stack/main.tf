# =============================================================================
# The workshop's infrastructure inside an environment someone else made: the Kafka cluster and
# the platform's Flink compute pool. It takes the environment as an input, so there is one copy
# for whichever root makes the environment: demo/ in the presenter's environment, shared-env/ in
# the one environment every team shares. The cluster and pool names are fixed, because the deploy and `uv run
# create-statements` find them by name inside the environment.
#
# No Flink statement and no RTCE topic: after the apply, `uv run create-statements` creates the
# tables, the model, the progress and setup-check INSERTs and code_security_decisions' RTCE topic
# from sql/, and with --with-solution the solution, the labs' statements (D-121, D-122, D-129).
# =============================================================================

locals {
  name_prefix = "R-TACO-DEMO"
}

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

resource "confluent_flink_compute_pool" "main" {
  display_name = "${local.name_prefix}-pool"
  cloud        = "AWS"
  region       = var.region
  max_cfu      = var.flink_max_cfu

  environment {
    id = var.environment_id
  }
}
