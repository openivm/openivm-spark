output "resource_group_name" {
  description = "Resource group containing all runner infrastructure"
  value       = module.github_runner.resource_group_name
}

output "runner_policy_sha256" {
  description = "Confirms that the initialized child module contains the committed lifecycle protections."
  value       = module.github_runner.openivm_spark_policy_sha256

  precondition {
    condition     = module.github_runner.openivm_spark_policy_sha256 == filesha256("${path.module}/module-overrides/policy.tf")
    error_message = "Run install-module-overrides.sh after Terraform initialization; the loaded runner policy override does not match the committed source."
  }
}

output "runner_bootstrap_sha256" {
  description = "Confirms that Terraform embeds the repo-owned credential-safe servicing bootstrap."
  value       = module.github_runner.openivm_spark_bootstrap_sha256

  precondition {
    condition     = module.github_runner.openivm_spark_bootstrap_sha256 == filesha256("${path.module}/../../../.devcontainer/src/runner/templates/bootstrap-github-runner.safe-v3.sh")
    error_message = "Run install-module-overrides.sh after Terraform initialization; the loaded runner bootstrap does not match the repo-owned safe servicing template."
  }
}

output "location" {
  description = "Azure region"
  value       = module.github_runner.location
}

output "vnet_name" {
  description = "Virtual network name"
  value       = module.github_runner.vnet_name
}

output "vmss_name" {
  description = "VMSS name (used as --target-resource-id base for SSH via Bastion)"
  value       = module.github_runner.vmss_name
}

output "vmss_resource_id" {
  description = "VMSS resource ID"
  value       = module.github_runner.vmss_resource_id
}

output "bastion_name" {
  description = "Azure Bastion host name"
  value       = module.github_runner.bastion_name
}

output "bastion_resource_id" {
  description = "Azure Bastion resource ID"
  value       = module.github_runner.bastion_resource_id
}

output "ssh_via_bastion_hint" {
  description = "Sample command to SSH into the first VMSS instance via Bastion. Replace 0 with the instance index from `az vmss list-instances`."
  value       = module.github_runner.ssh_via_bastion_hint
}

output "tunnel_via_bastion_hint" {
  description = "Sample command to open a local tunnel to the first VMSS instance via Bastion."
  value       = module.github_runner.tunnel_via_bastion_hint
}
