# Not a module: the modules/ folder's own configuration, which creates nothing, so that
# `terraform test` can run the module tests (tests/) from here, against the same provider pins
# as the two roots (../shared-env, ../demo). The test's run block loads ./workshop_stack.
terraform {
  required_version = ">= 1.7.0"

  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "= 2.94.0"
    }
  }
}
