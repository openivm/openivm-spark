module "github_runner" {
  source = "git::https://github.com/KangarooKube/terraform-infrastructure-modules.git//modules/github-runner/azure-vmss?ref=eefd0017623b1126694a573b9ee3cc41654e64c7"

  resource_group_name = var.resource_group_name
  location            = var.location
  name_prefix         = "openivm-spark"
  github_repo         = var.github_repo
  github_runner_token = var.github_runner_token
  ssh_public_key      = var.ssh_public_key
  runner_labels       = ["openivm-spark-azure"]
  instance_sku        = var.instance_sku
  instance_count      = var.instance_count
  upgrade_mode        = "Manual"
  os_servicing = {
    enabled          = true
    start_time       = "03:00"
    max_wait_minutes = 240
  }
  vm_image = {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = var.vm_image_version
  }
  tags = {
    project = "openivm-spark"
    purpose = "github-actions-runner"
    # Select the current bootstrap on targeted resources' dependency path.
    managed = module.github_runner.openivm_spark_managed_by[filesha256("${path.module}/../../../.devcontainer/src/runner/templates/bootstrap-github-runner.safe-v3.sh")]
  }
}
