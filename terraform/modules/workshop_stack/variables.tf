variable "environment_id" {
  description = "The environment (env-...) the cluster and the pool go in"
  type        = string
}

variable "region" {
  description = "AWS region for the Kafka cluster and Flink compute pool"
  type        = string
}

variable "flink_max_cfu" {
  description = "Autoscaling ceiling for the Flink compute pool"
  type        = number
}
