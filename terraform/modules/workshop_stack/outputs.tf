output "cluster_id" {
  value = confluent_kafka_cluster.main.id
}

# The platform pool, R-TACO-DEMO-pool, which runs the statements `uv run create-statements`
# creates.
output "compute_pool_id" {
  value = confluent_flink_compute_pool.main.id
}

# Its name, for shared-env's workshop output, so the name has one copy.
output "compute_pool_name" {
  value = confluent_flink_compute_pool.main.display_name
}
