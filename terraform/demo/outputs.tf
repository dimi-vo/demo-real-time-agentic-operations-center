# Everything the presenter needs after the apply, as one block: print it with
# `terraform output -raw demo`.
output "demo" {
  description = "The demo environment's name, ID and Console URL, the cluster ID, the patch agent's endpoint, the statements' command and the presenter's deploy command"
  value = join("", [
    format("Environment:   %s (%s)\n", confluent_environment.main.display_name, confluent_environment.main.id),
    format("Console:       https://confluent.cloud/environments/%s\n", confluent_environment.main.id),
    format("Cluster:       %s\n", module.workshop_stack.cluster_id),
    format("Patch agent:   %s (lab 6.2's patch_agent_connection points here)\n", var.patch_agent_url),
    format("Presenter:     %s (EnvironmentAdmin)\n", var.presenter_email),
    "\nThen the statements, the solution included:\n  uv run create-statements --tfvars terraform/demo/terraform.tfvars --with-solution\n",
    format("\nThe presenter runs:\n  uv run deploy --environment %s\n", confluent_environment.main.display_name),
  ])
}
