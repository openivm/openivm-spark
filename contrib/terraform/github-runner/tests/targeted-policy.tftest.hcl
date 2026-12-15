mock_provider "azurerm" {}
mock_provider "random" {}

variables {
  subscription_id     = "00000000-0000-0000-0000-000000000000"
  resource_group_name = "runner-image-test"
  github_repo         = "https://github.com/example/example"
  github_runner_token = "test-only"
  ssh_public_key      = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA mock-only"
  vm_image_version    = "24.04.209901010"
}

run "targeted_vmss" {
  command = plan
  plan_options {
    target = [module.github_runner.azurerm_linux_virtual_machine_scale_set.this]
  }
}
