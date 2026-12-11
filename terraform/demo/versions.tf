# The same pins as ../shared-env/versions.tf and ../modules/versions.tf.
terraform {
  required_version = ">= 1.3.0"

  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "= 2.94.0"
    }
  }
}
