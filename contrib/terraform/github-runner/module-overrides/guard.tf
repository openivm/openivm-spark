output "openivm_spark_policy_sha256" {
  value = filesha256("${path.module}/openivm_spark_policy_override.tf")
}

output "openivm_spark_bootstrap_sha256" {
  value = filesha256("${path.module}/bootstrap-github-runner.sh")
}
