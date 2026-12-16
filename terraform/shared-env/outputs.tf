locals {
  environment_url = "https://confluent.cloud/environments/${confluent_environment.main.id}"

  # The platform pool first, then the team pools sorted by team, each with its ID.
  pools = concat(
    [{ name = module.workshop_stack.compute_pool_name, id = module.workshop_stack.compute_pool_id }],
    [
      for team in sort(keys(confluent_flink_compute_pool.team)) : {
        name = confluent_flink_compute_pool.team[team].display_name
        id   = confluent_flink_compute_pool.team[team].id
      }
    ],
  )

  pool_width = max([for p in local.pools : length(p.name)]...)
}

# Everything the platform team hands out or keeps, as one block: print it with
# `terraform output -raw workshop`. There is no per-person row: everyone gets the same
# environment and picks their team's pool by hand.
output "workshop" {
  description = "The environment's name, ID and Console URL, the cluster ID, every pool's name and ID, and the participants bound"
  value = join("", concat(
    [
      format("Environment:   %s (%s)\n", confluent_environment.main.display_name, confluent_environment.main.id),
      format("Console:       %s\n", local.environment_url),
      format("Cluster:       %s\n", module.workshop_stack.cluster_id),
      "\nFlink compute pools, the platform's first, then one per team:\n",
    ],
    [for p in local.pools : format("  %-${local.pool_width}s  %s\n", p.name, p.id)],
    [format("\nParticipants, each EnvironmentAdmin on the environment (%d):\n", length(local.emails))],
    [for email in sort(tolist(local.emails)) : "  ${email}\n"],
  ))
}

# The platform team's check once `uv run create-statements` has run: one Console link to the
# service_metrics topic's schema. The topic is empty until the presenter runs `uv run data-gen`, but the registered
# schema proves the CREATE TABLE ran. Print it with `terraform output -raw validation`.
output "validation" {
  description = "A Console link to the shared cluster's service_metrics topic schema"
  value = format(
    "Once `uv run create-statements` has run, check in the Console that the environment has the twelve tables, the model and the running progress INSERT (the registered schema proves the CREATE TABLE ran; the topics stay empty until the presenter runs data-gen):\n\n   %s/clusters/%s/topics/service_metrics/message-viewer?tab=schema\n",
    local.environment_url,
    module.workshop_stack.cluster_id,
  )
}
