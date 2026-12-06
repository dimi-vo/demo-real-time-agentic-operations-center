output "environment_id" {
  value = confluent_environment.main.id
}

output "environment_name" {
  value = confluent_environment.main.display_name
}

# The rest comes from modules/workshop_stack, passed through, so the root's outputs and tests
# read them here as before.
output "cluster_id" {
  value = module.workshop_stack.cluster_id
}

# The statements' name, catalog, database, pool, principal and SQL, by key: the input and
# decision tables, progress, the model and the progress INSERT always (D-076), the eight
# intermediate tables only with intermediate_tables (D-090), the labs' statements only with
# deploy_labs (D-069).
output "flink_statements" {
  value = module.workshop_stack.flink_statements
}

# The topics the Real-Time Context Engine serves (D-070), with their environment and cluster.
output "rtce_topics" {
  value = module.workshop_stack.rtce_topics
}
