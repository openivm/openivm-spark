# GitHub self-hosted runner on Azure

Thin wrapper around [`KangarooKube/terraform-infrastructure-modules//modules/github-runner/azure-vmss`](https://github.com/KangarooKube/terraform-infrastructure-modules/tree/main/modules/github-runner/azure-vmss).

```bash
contrib/deploy-gh-runner.sh apply     # ~15 min end-to-end
contrib/deploy-gh-runner.sh destroy
contrib/deploy-gh-runner.sh plan
```

Requires `gh auth status` logged in (fresh runner token is minted per apply).

The runner labels itself `openivm-spark-azure`; CI in `.github/workflows/gci.yaml` targets that via `runs-on: [self-hosted, openivm-spark-azure]`.

## Approve an explicit OS image

Set `TF_VAR_vm_image_version` in `.env` to an exact, approved image version.
There is deliberately no default and `latest` is rejected. The image identity
remains `Canonical:ubuntu-24_04-lts:server`. Select a candidate using read-only
regional discovery, then check that exact version is available:

```bash
az vm image show --location "$TF_VAR_location" \
  --urn Canonical:ubuntu-24_04-lts:server:latest \
  --query '{version:name,id:id}' -o json
az vm image show --location "$TF_VAR_location" \
  --urn "Canonical:ubuntu-24_04-lts:server:$TF_VAR_vm_image_version" -o json
```

Discovery is **not approval**: boot a separately authorized canary and verify its
running kernel, the corresponding installed Ubuntu package version against
authoritative security guidance, reboot state, Docker and a representative CI
job before promoting the version. An image date/version alone cannot establish
kernel compliance. Record that evidence and an owner/review deadline in the
operator's release record; periodically rediscover candidates and replace
expired approvals. Pinning alone does not provide recurring refresh or runtime
compliance.

## Maintenance and replacement

The pinned module uses `upgrade_mode = "Automatic"`, **not** Azure automatic OS
image upgrades. Its `latest` default never guaranteed that existing instances
would track publisher releases. `latestModelApplied` also does not prove an
instance uses today's image or a compliant running kernel.

`Automatic` model upgrades can disrupt all instances simultaneously; the
module's rolling settings do not turn this into a job-aware drain. Workflow
concurrency only cancels/schedules workflow runs, not VMSS maintenance.
The wrapper now requires interactive approval of the actual apply plan.
The earlier `plan` uses a placeholder registration token and is not the same
plan: each apply mints a fresh token embedded in `custom_data`.

Before any authorized replacement, stop new job admission through a separately
reviewed maintenance procedure, let in-flight jobs finish and confirm no jobs
can race back onto the affected persistent runners. A single `busy=false`
snapshot or removing a label is not a complete drain. Do not reboot or reimage
busy runners. Review the actual apply plan, preserve logs externally, then
execute the authorized rollout. With a platform `latest` reference, Azure's
[OS update guidance](https://learn.microsoft.com/en-us/azure/virtual-machine-scale-sets/virtual-machine-scale-sets-upgrade-scale-set#os-updates)
says create, scale-out and reimage resolve the latest available image. With
an explicit version, selection is pinned. Neither operation alone proves
the expected image or a fixed running kernel; verify both after replacement.

The bootstrap token expires after one hour and is stored in the model.
A later replacement or scale-out can replay an expired token. A reboot after
successful bootstrap skips its `.bootstrap-complete` oneshot and does not
refresh the token or re-check kernel compliance. The bootstrap's best-effort
`config.sh remove` also uses a registration token rather than the separate
GitHub removal token. Do not rely on those paths for safe replacement.
Terraform success is not evidence of successful asynchronous bootstrap.

Verify every replacement's exact image, running kernel/package, boot state,
runner registration and a representative job before restoring admission.
Do not silently enable automatic OS upgrades or change upgrade policy: image
eligibility, application health, token renewal and job-aware draining need
separate review and implementation in the upstream module/controller.
A durable controller should gate registration/start on current boot compliance,
acquire short-lived credentials at replacement time without persisting them
in `custom_data`, and retire/rebuild noncompliant runners after draining.
Ephemeral runners require a controller to provision and remove them per job;
adding `--ephemeral` alone would exhaust this fixed two-instance pool.

See [Azure upgrade policy modes](https://learn.microsoft.com/en-us/azure/virtual-machine-scale-sets/virtual-machine-scale-sets-upgrade-policy),
[automatic OS image upgrades](https://learn.microsoft.com/en-us/azure/virtual-machine-scale-sets/virtual-machine-scale-sets-automatic-upgrade),
and [GitHub runner lifecycle guidance](https://docs.github.com/en/actions/reference/runners/self-hosted-runners).
These safeguards reduce stale-image and unsafe-rollout risk; they cannot prevent
all future vulnerabilities.

## Validate without cloud access

With Terraform >= 1.7 and the repository's locked npm dependencies installed:

```bash
npx --no-install nx run github-runner:test
```

This runs format checks and Terraform plan tests with mocked Azure/random
providers and the backend disabled. It downloads the pinned module/providers
but does not connect to Azure or GitHub runner APIs. It checks explicit image
selection and rejects `latest`, empty values and image URNs, not image
availability or kernel compliance. Never substitute a real apply for these tests.

## Override VMSS sizing

Set in `.env`:

```bash
TF_VAR_location=australiacentral
TF_VAR_instance_sku=Standard_E48as_v5
TF_VAR_instance_count=2
```

## SSH

```bash
RG=$(grep ^TF_RESOURCE_GROUP .env | cut -d= -f2)
INSTANCE_ID=$(az vmss list-instances -g "$RG" -n openivm-spark-vmss-runner --query '[0].id' -o tsv)
az network bastion ssh -g "$RG" -n openivm-spark-bas \
  --target-resource-id "$INSTANCE_ID" \
  --auth-type ssh-key --username azureuser --ssh-key ~/.ssh/id_ed25519
```

Or read `ssh_via_bastion_hint` / `tunnel_via_bastion_hint` from `terraform apply` output.

## Bump pinned module

Edit `?ref=<SHA>` in `main.tf`, then `deploy-gh-runner.sh plan`.
