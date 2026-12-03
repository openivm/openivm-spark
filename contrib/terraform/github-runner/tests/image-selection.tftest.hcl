mock_provider "azurerm" {}
mock_provider "random" {}

variables {
  subscription_id     = "00000000-0000-0000-0000-000000000000"
  resource_group_name = "runner-image-test"
  github_repo         = "https://github.com/example/example"
  github_runner_token = "test-only"
  ssh_public_key      = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA mock-only"
}

run "explicit_version" {
  command = plan
  variables {
    vm_image_version = "24.04.209901010"
  }
}

run "reject_latest" {
  command = plan
  variables {
    vm_image_version = "latest"
  }
  expect_failures = [var.vm_image_version]
}

run "reject_empty" {
  command = plan
  variables {
    vm_image_version = ""
  }
  expect_failures = [var.vm_image_version]
}

run "reject_image_urn" {
  command = plan
  variables {
    vm_image_version = "Canonical:ubuntu-24_04-lts:server:latest"
  }
  expect_failures = [var.vm_image_version]
}
