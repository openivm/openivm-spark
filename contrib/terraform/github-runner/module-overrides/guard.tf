output "openivm_spark_policy_sha256" {
  value = filesha256("${path.module}/openivm_spark_policy_override.tf")
}

output "openivm_spark_bootstrap_sha256" {
  value = filesha256("${path.module}/bootstrap-github-runner.sh")
}

output "openivm_spark_managed_by" {
  value = {
    (filesha256("${path.module}/bootstrap-github-runner.sh")) = "terraform"
  }

  precondition {
    condition     = filesha256("${path.module}/openivm_spark_policy_guard.tf") == filesha256("${path.root}/module-overrides/guard.tf")
    error_message = "The loaded runner guard does not match the committed source; run install-module-overrides.sh."
  }

  precondition {
    condition     = filesha256("${path.module}/openivm_spark_policy_override.tf") == filesha256("${path.root}/module-overrides/policy.tf")
    error_message = "The loaded runner policy override does not match the committed source; run install-module-overrides.sh."
  }

  precondition {
    condition     = filesha256("${path.module}/bootstrap-github-runner.sh") == filesha256("${path.root}/../../../.devcontainer/src/runner/templates/bootstrap-github-runner.safe-v3.sh")
    error_message = "The loaded runner bootstrap does not match the repo-owned safe servicing template; run install-module-overrides.sh."
  }
}
