output "openivm_spark_policy_sha256" {
  value = filesha256("${path.module}/openivm_spark_policy_override.tf")
}
