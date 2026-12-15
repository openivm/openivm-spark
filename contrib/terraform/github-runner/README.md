# GitHub self-hosted runner on Azure

Thin wrapper around [`KangarooKube/terraform-infrastructure-modules//modules/github-runner/azure-vmss`](https://github.com/KangarooKube/terraform-infrastructure-modules/tree/main/modules/github-runner/azure-vmss).

For an existing compatible runner pool, use the TypeScript maintenance command
below. Terraform remains the provisioning tool, not the image-rotation runtime.

```bash
contrib/deploy-gh-runner.sh apply     # ~15 min end-to-end
contrib/deploy-gh-runner.sh destroy
contrib/deploy-gh-runner.sh plan
```

Requires `gh auth status` logged in (fresh runner token is minted per apply).

The runner labels itself `openivm-spark-azure`; CI in `.github/workflows/gci.yaml` targets that via `runs-on: [self-hosted, openivm-spark-azure]`.

## Recurring guest security servicing

The pinned shared module enables daily Linux security servicing at **03:00 UTC**,
with up to **240 minutes** to wait for an idle runner, plus a boot/hourly health
check. It downloads security updates, drains the runner without interrupting a
job, installs the updates, and reboots only when required. Recovery waits for the
runner to report `Listening for Jobs` before recording success. This does not
enable Azure automatic image upgrades or replace the explicit image approval.

New instances receive servicing through cloud-init. For existing instances,
use the shared module's
[standalone installer procedure](https://github.com/KangarooKube/terraform-infrastructure-modules/blob/eefd0017623b1126694a573b9ee3cc41654e64c7/modules/github-runner/os-servicing/README.md#install-on-existing-instances-without-an-apply)
with the **same immutable ref and `os_servicing` settings as `main.tf`**.
Render in an isolated scratch root: the standalone module has no providers or
resources, and its local state is not a replacement for this pool's real Azure
backend. Do not run a consumer Terraform apply merely to install servicing.
The installer leaves the VMSS model, image, safe bootstrap, runner registration,
identities, monitoring extensions and networking unchanged.

Validate one live canary before rolling out the released installer to the rest
of the pool. Install it one instance at a time through Azure Run Command
(`RunShellScript`, `--scripts @installer`), then check:

```bash
/opt/gh-runner/gh-runner-servicing.sh status
systemctl is-enabled --quiet gh-runner-servicing.timer &&
  systemctl is-enabled --quiet gh-runner-servicing-verify.timer
```

The installer only installs the timers; to request an immediate idle-gated run,
use `systemctl start --no-block gh-runner-servicing.service`. Compare
`installed_script_sha256` with the rendered module's `script_sha256`.
Status is persisted in `/var/lib/gh-runner/servicing/status.json`, and logs are in
`/var/log/gh-runner-servicing.log`. A busy-runner deferral is not a successful
patch cycle; failed servicing or recovery must be investigated.

After servicing, verify the running kernel still meets the approved package
floor, no reboot is pending, Docker and the original runner registration/labels
are healthy, and real GitHub Actions build/test jobs succeed on all instances.
Installing the script, a successful Run Command, or an online runner alone does
not establish that updates and reboot recovery completed. Guest servicing does
not change the VMSS platform patch mode or guarantee immediate scanner closure.

## Rotate one runner pool without Terraform

Run inside the repository devcontainer. The command uses the locked TypeScript
tooling and authenticated `gh`/Azure identities; it never reads Terraform state
or requires its backend key. The GitHub identity must administer the selected
repository, and Azure permissions must cover the selected VMSS and guest probes.
For native Azure authentication, install Azure CLI and run `az login` before
maintenance. No role grants or interactive credential prompts occur during a run.

Select the complete target explicitly and supply an approved Ubuntu kernel
package floor for the same kernel flavor. Discover the expected immutable
repository ID from its canonical identity, not from an untrusted bootstrap URL:

```bash
REPO=openivm/openivm-spark
REPO_ID=$(gh api "repos/$REPO" --jq .id)
npx --no-install nx run devcontainer:runner-reimage -- \
  --vmss "$VMSS" --subscription "$SUBSCRIPTION" --resource-group "$RG" \
  --repo "$REPO" --repo-id "$REPO_ID" --labels openivm-spark-azure \
  --kernel-flavor azure --minimum-kernel-package-version "$MIN_KERNEL_VERSION"
```

This is a preview: read-only guest probes may temporarily show provisioning
activity, but no image update, reimage, registration-token mint or workflow pause
occurs. Review the exact regional image and target before repeating with
`--execute`. Use `--image-version "$APPROVED_IMAGE_VERSION"` to select a specific
reviewed version instead of resolving the newest available exact version.
All instances of the selected VMSS are included; no other runner pool is serviced.

The preview also selects the supported Linux x64 runner release from the
canonical repository's runner-download metadata and validates its official
release URL. Maintenance does not replay an obsolete bootstrap version and
assume self-update succeeded. Temporary download tokens are not retained or
sent to guests.

Execution verifies the canonical repository ID, runner names/labels and complete
sanitized cloud-init fingerprint before closing admission. It pauses the known
runner-targeting workflows, cancels/drains outstanding runs, conditionally patches
only the image reference and verified bootstrap, and observes existing Azure
rollout before reimaging still-required instances. Fresh boot, actual exact image,
running kernel package/flavor, no pending reboot, actual process-bound runner
version and online/idle registration
are required. The safe bootstrap supplies the newly minted short-lived
registration token through `ACTIONS_RUNNER_INPUT_TOKEN`, not command arguments.
Long-lived operator credentials are never sent to guests.
Known legacy and released-servicing fingerprints may coexist during rollout.
Rotation installs the pinned servicing defaults on legacy guests and preserves
them on serviced guests. Unknown, disabled or custom servicing cloud-init
configurations are refused rather than silently replaced with defaults.

The two recognized GitHub-managed Copilot workflow paths are not paused,
cancelled or restored. Their queued/in-progress job labels are checked at
admission and again before the model update; unreadable or pool-matching labels
stop maintenance. Unknown workflow paths are refused rather than ignored.

If Azure authentication exists only on the host, `--arm-token-stdin` accepts one
management-scope AzureCloud JWT in memory. Pipe it directly into the container's
command with `docker exec -i`; when Docker is in WSL, use `wsl.exe ... docker exec -i`.
For example, the source can be
`az account get-access-token --scope https://management.azure.com/.default --subscription "$SUBSCRIPTION" --query accessToken -o tsv`.
Never put the bearer token in arguments, environment variables, files or logs.
The source rejects insufficient lifetime before admission closes: the bounded
30-minute rotation requires a further five-minute margin. Native authenticated
Azure CLI remains the default; stdin tokens cannot refresh themselves.

Workflow states are restored on handled exits, and affected CI is accounted for.
The private, token-free recovery record is
`.logs/runner-maintenance/<VMSS>.json`; it still contains infrastructure identifiers
and must not be published unredacted. For an interrupted operation, inspect its
saved request ID/receipt, then run the same target/identity/policy options with
`--recover <record>` to restore workflows. Recovery never replays an uncertain
Azure mutation. A hard process kill or lost host cannot run cleanup automatically.

After rotation, dispatch `gh workflow run gci.yaml --ref main --repo "$REPO"`.
Record the returned run URL and verify its terminal conclusion and per-job runner
IDs/names against the fresh-boot evidence. Confirm every selected runner is idle
after CI settles; an older green run is not proof of this rotation.
This command automates deliberate maintenance, not recurring OS patching,
automatic image promotion or a guarantee against future vulnerabilities.

## Existing infrastructure: review drift before applying

Azure Policy maintains the live VMSS identity, monitoring extensions and security
tags, while network management maintains the effective NSG rules and attachment.
The committed `module-overrides/policy.tf` preserves those controls, the dormant
rolling policy and the existing public-IP policy tags without ignoring
`custom_data`. The module's first-create defaults remain intact.

Both the deployment wrapper and `github-runner:test` run
`install-module-overrides.sh` after initialization. It discovers the actual
`github_runner` child directory from Terraform's `modules.json` and installs a
Terraform override there. Repeat this step after any manual `terraform init`
or module refresh; never rely on an untracked modification to the module cache.
The root requires an output supplied by the override and verifies its file hash
against the committed source. Planning fails if that override is missing or stale.
The validated `managed` tag also makes these checks resource prerequisites,
so VMSS-targeted plans cannot prune them. The root selects that tag using the
current bootstrap hash, and the guard validates its own installed bytes.
A previous guard paired with its matching older bootstrap is therefore rejected,
even when that older template remains supported for guest admission.
The installer also substitutes the repo-owned safe-v3 bootstrap, retaining
servicing hooks while supplying registration tokens through the environment,
disabling inherited tracing and removing the token after registration. A second
hash precondition prevents plans from embedding the unmodified upstream bootstrap.
Per-job recursive ownership and cleanup operations are skipped, with a diagnostic,
when a mount lies below the runner work root on the workspace path or inside the
workspace, or mount inspection fails. This includes bind mounts on the same
filesystem; prior safe bootstrap fingerprints remain recognized for rotation.

The cleanup-enabled bootstrap requires an exclusively disposable CI Docker
daemon. Job completion removes all containers, including running containers
created before the job, and prunes networks and volumes daemon-wide. Do not share
this daemon with operator-managed diagnostic containers, services or other
workloads; use a separate daemon or machine for those resources.

Earlier unprotected plans included identity removal and Bastion/public-IP
replacements. **Do not apply such a plan to install servicing.** Use the
standalone installer for existing guests. A model-only bootstrap update requires
a fresh reviewed saved plan matching the pushed source and current state, with
no Azure resource creation, deletion or replacement, no unrelated changes, and
both provider instance-operation switches disabled. Targeting the VMSS still
includes its module dependencies.

An authorized out-of-band image update must preserve identity, tags, networking,
upgrade policy, SKU and capacity. Compare the functional model before/after the
narrow update, retaining only redacted evidence. VMSS GET does not expose the
write-only custom data in this deployment: the maintenance command validates the
known guest bootstrap and reconstructs its versioned template without Terraform.
Unknown customization is refused rather than overwritten. Do not retain
token-bearing model, custom-data or patch snapshots in evidence.

The image was changed out of band. Reconcile its exact selection, current runner
release and the repo-owned safe bootstrap with Terraform before future deployment, without
blindly removing platform-managed security settings or reverting registration
to the legacy token-in-arguments bootstrap.

## Deployment tools and GitHub identity

The normal contributor bootstrap does not install Terraform or Azure CLI.
Provide Terraform >= 1.7 and authenticated Azure CLI in the deployment layer.
On Windows devboxes, WSL can use the authenticated Windows Azure CLI through
interoperability; Terraform needs an executable `az` on `PATH`, not only a shell
function. Spark/Java/Scala work remains in the pinned devcontainer.

For leased devboxes, have repo-bootstrapper inject `GHCR_TOKEN` into the
gitignored `.env` from `gh auth token --hostname github.com --user <login>` on
the trusted host. Do not copy a token into a job script or print it. Inside the
remote deployment shell:

```bash
set -a
source .env
set +a
export GH_TOKEN="${GHCR_TOKEN:?repo-bootstrapper GitHub token missing}"
export GH_HOST=github.com
gh api user --jq .login
```

Verify that login is the intended repository administrator before minting
registration tokens. Use the canonical `GH_REPO=https://github.com/openivm/openivm-spark`
for API requests; a redirected repository name is not a reliable POST target.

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

This root explicitly uses `upgrade_mode = "Manual"`; the shared module's default
is `Automatic`, **not** Azure automatic OS image upgrades. Its `latest` default
never guaranteed that existing instances would track publisher releases.
`latestModelApplied` also does not prove an instance uses today's image or a
compliant running kernel.

For an existing `Automatic` pool, migrate only `upgradePolicy.mode` to `Manual`
through an authorized in-place ARM update before planning a bootstrap change.
Retain the dormant rolling policy and all other controls, reconcile the operation
receipt and readback before any retry, then refresh and review the saved plan.
Do not remove the dormant block through Terraform: AzureRM can plan replacement.
The deployment wrapper checks the live pool before minting an apply token and
refuses an existing pool unless its mode is already `Manual`; failed reads also
stop the apply. First-time provisioning remains available.

`Automatic` model upgrades can disrupt all instances simultaneously; the
module's rolling settings do not turn this into a job-aware drain. Workflow
concurrency only cancels/schedules workflow runs, not VMSS maintenance.

The root AzureRM provider explicitly disables `roll_instances_when_required`
and `reimage_on_manual_upgrade`. AzureRM 4.81 otherwise defaults both to `true`
and can update/reimage instances after a `custom_data` change even in `Manual`
mode. These safeguards suppress provider-initiated instance operations, not
Azure's `Automatic` rollout. Neither they nor a no-replacement plan make a model
apply safe for active jobs. Use the standalone installer for guest servicing;
do not hide bootstrap changes with `ignore_changes = [custom_data]`.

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

For an authorized repository-wide maintenance window, record the prior state
of `gci.yaml`, `devcontainer-image.yaml`, and `ivm-bench.yaml`, temporarily disable all three, then
cancel or drain their outstanding runs. Preserve cancelled run IDs and any PR
heads updated during the pause. Restore the prior workflow states in a
`finally`/`trap` path even if servicing fails, rerun cancelled runs, and cover
checks missed during the pause. For a same-repo PR head that missed ivm-bench entirely,
the recovery record's `unbenchmarked` list names it; reopen that PR after restoring
ivm-bench to trigger its PR event (a manual ivm-bench dispatch only performs storage
retention). After successful boot checks, dispatch `gci.yaml`
on `main` and record its green run URL and per-job runner names; an older green
run or an online runner is not new-image proof.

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
adding `--ephemeral` alone would exhaust this fixed three-instance pool.

See [Azure upgrade policy modes](https://learn.microsoft.com/en-us/azure/virtual-machine-scale-sets/virtual-machine-scale-sets-upgrade-policy),
[automatic OS image upgrades](https://learn.microsoft.com/en-us/azure/virtual-machine-scale-sets/virtual-machine-scale-sets-automatic-upgrade),
and [GitHub runner lifecycle guidance](https://docs.github.com/en/actions/reference/runners/self-hosted-runners).
These safeguards reduce stale-image and unsafe-rollout risk; they cannot prevent
all future vulnerabilities.

## Validate without cloud access

The TypeScript tests include identity/template rejection, credential redaction,
operation receipts, boot/image gates and workflow restoration:

```bash
npx --no-install nx run devcontainer:typecheck
npx --no-install nx run devcontainer:lint
npx --no-install nx run devcontainer:unit
```

With Terraform >= 1.7 and the repository's locked npm dependencies installed:

```bash
npx --no-install nx run github-runner:test
```

This runs format checks and Terraform plan tests with mocked Azure/random
providers and the backend disabled. It downloads the pinned module/providers
but does not connect to Azure or GitHub runner APIs. It checks explicit image
selection and rejects `latest`, empty values and image URNs, not image
availability or kernel compliance. Never substitute a real apply for these tests.
Deployment regression cases also reject missing/stale lifecycle overrides and
unprotected bootstraps in full and VMSS-targeted plans using isolated module
caches. Wrapper cases cover unsafe/unreadable live modes and Windows CLI JSON
line endings before any token mint or apply.

## Override VMSS sizing

The default pool has three `Standard_E48as_v5` instances (144 vCPUs total).
The deployed pool uses `australiacentral`; its EASv5-family quota must allow at
least 144 vCPUs, and the regional total quota must also cover other workloads.
The two-target Spark CI matrix is unchanged: the third runner adds capacity for
overlapping PRs and other jobs with the same `openivm-spark-azure` label.

Set in `.env` (update any existing `TF_VAR_instance_count=2` override):

```bash
TF_VAR_location=australiacentral
TF_VAR_instance_sku=Standard_E48as_v5
TF_VAR_instance_count=3
```

Before scale-out, refresh the model's short-lived registration token using the
reviewed safe bootstrap; scaling the capacity alone can replay an expired token.
Keep the approved image and `Manual` upgrade policy, preserve unrelated model
settings, and do not reimage existing runners. Verify the new instance finishes
bootstrap, registers online with `openivm-spark-azure`, and completes a real CI
job. Reconcile the live count with Terraform before the next apply.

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

Treat the module pin and rotation fingerprints as one versioned contract. Select
a validated immutable release, update `?ref=<SHA>` in `main.tf` and the standalone
installer link above together, and retain the approved image and servicing settings.

Render the release's cloud-init and standalone installer in an isolated,
resource-free scratch root. Compare their payload bytes and hashes with the local
rotation templates and pinned servicing script. If they change, update
`.devcontainer/src/runner/templates/`, fingerprint validation and regression cases
together, retaining supported older fingerprints rather than accepting unknown
customization. Keep the installer-selected safe bootstrap and root-selected hash
in sync; preserve credential handling and mount-safe cleanup.

From the repository devcontainer, run:

```bash
npx --no-install nx run-many -t unit,typecheck,lint -p devcontainer --skip-nx-cache
```

In a shell with Terraform >= 1.7 and the repository's locked npm dependencies
installed, run the infrastructure checks. The stock devcontainer does not include
Terraform; use the deployment shell or explicitly provision Terraform first.

```bash
npx --no-install nx run github-runner:test
```

Then run `contrib/deploy-gh-runner.sh plan` in the authenticated deployment layer.
Review the installed guard/bootstrap hashes and protected plan before deployment;
a successful Terraform plan alone does not prove that rotation admits newly
provisioned guests. Follow the canary and guest-health procedure above for a new
servicing release.
