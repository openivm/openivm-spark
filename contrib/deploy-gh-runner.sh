#!/bin/bash
# ---------------------------------------------------------------------------
# deploy-gh-runner.sh — Wraps `terraform init/apply/destroy/plan` for the
# Azure self-hosted runner stack at contrib/terraform/github-runner/.
#
# Reads <repo-root>/.env for:
#   GH_REPO
#   TF_RESOURCE_GROUP, TF_SUBSCRIPTION_ID
#   TF_STATE_STORAGE_ACCOUNT_NAME, TF_STATE_STORAGE_ACCOUNT_CONTAINER,
#   TF_STATE_STORAGE_ACCOUNT_KEY
# Plus optional TF_VAR_* overrides (e.g. TF_VAR_location,
# TF_VAR_instance_sku, TF_VAR_instance_count) which Terraform picks up
# automatically.
#
# The runner registration token is auto-minted on each `apply` from the
# already-authenticated `gh` CLI session — no need to copy from the GitHub UI.
#
# Usage:
#   contrib/deploy-gh-runner.sh                # apply (default)
#   contrib/deploy-gh-runner.sh apply
#   contrib/deploy-gh-runner.sh destroy
#   contrib/deploy-gh-runner.sh plan
#   contrib/deploy-gh-runner.sh output         # show terraform outputs
# ---------------------------------------------------------------------------
set -euo pipefail

# Anchor REPO_ROOT to the script's own location (contrib/) rather than
# `git rev-parse --show-toplevel`, which picks up an outer git repo when this
# checkout is nested inside one.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." &>/dev/null && pwd)"
cd "$REPO_ROOT"

if [[ ! -f "$REPO_ROOT/.env" ]]; then
  echo "ERROR: .env not found at $REPO_ROOT/.env" >&2
  echo "Copy .env.example to .env and fill in the values." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$REPO_ROOT/.env"
set +a

ACTION="${1:-apply}"

require_env() {
  local name="$1"
  if [[ -z "${!name:-}" ]]; then
    echo "ERROR: required env var $name is empty in .env" >&2
    exit 1
  fi
}

require_env GH_REPO
require_env TF_RESOURCE_GROUP
require_env TF_SUBSCRIPTION_ID
require_env TF_STATE_STORAGE_ACCOUNT_NAME
require_env TF_STATE_STORAGE_ACCOUNT_CONTAINER
require_env TF_STATE_STORAGE_ACCOUNT_KEY

if [[ "$ACTION" == "apply" || "$ACTION" == "plan" || "$ACTION" == "destroy" ]]; then
  require_env TF_VAR_vm_image_version
  if [[ ! "$TF_VAR_vm_image_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "ERROR: TF_VAR_vm_image_version must be an approved explicit Azure image version, not latest." >&2
    exit 1
  fi
fi

if ! command -v terraform >/dev/null 2>&1; then
  echo "ERROR: terraform not found. Run contrib/bootstrap-dev-env.sh first." >&2
  exit 1
fi

if ! command -v az >/dev/null 2>&1; then
  echo "ERROR: az CLI not found. Run contrib/bootstrap-dev-env.sh first." >&2
  exit 1
fi

# `gh` is required only for `apply` (to mint a fresh runner registration token).
# Fail fast before any cloud calls so we don't waste init/plan time.
if [[ "$ACTION" == "apply" ]]; then
  if ! command -v gh >/dev/null 2>&1; then
    echo "ERROR: gh CLI not found." >&2
    echo "Install it: https://github.com/cli/cli/blob/trunk/docs/install_linux.md" >&2
    exit 1
  fi
  if ! gh auth status >/dev/null 2>&1; then
    echo "ERROR: gh is not authenticated. Run:" >&2
    echo "    gh auth login" >&2
    exit 1
  fi
fi

if ! az account show >/dev/null 2>&1; then
  echo "az is not logged in, running az login..."
  az login >/dev/null
fi

az account set --subscription "$TF_SUBSCRIPTION_ID" >/dev/null
echo "Active subscription: $(az account show --query name -o tsv) ($TF_SUBSCRIPTION_ID)"

if [[ "$ACTION" == "apply" ]]; then
  if ! group_exists="$(az group exists --name "$TF_RESOURCE_GROUP" --subscription "$TF_SUBSCRIPTION_ID" -o json)"; then
    echo "ERROR: unable to check the existing runner resource group; refusing apply." >&2
    exit 1
  fi
  group_exists="$(python3 -c '
import json
import sys

value = json.load(sys.stdin)
if type(value) is not bool:
    sys.exit("ERROR: resource-group existence result must be a JSON boolean.")
print("true" if value else "false")
' <<<"$group_exists")"
  case "$group_exists" in
    false) ;;
    true)
      if ! existing_pool="$(az vmss list --resource-group "$TF_RESOURCE_GROUP" --subscription "$TF_SUBSCRIPTION_ID" \
        --query "[].{name:name,mode:upgradePolicy.mode}" -o json)"; then
        echo "ERROR: unable to check the existing VMSS upgrade mode; refusing apply." >&2
        exit 1
      fi
      python3 -c '
import json
import sys

pools = json.load(sys.stdin)
if not isinstance(pools, list) or any(
    not isinstance(pool, dict) or not isinstance(pool.get("name"), str) or not pool["name"]
    for pool in pools
):
    sys.exit("ERROR: unable to identify existing runner pools; refusing apply.")
pools = [pool for pool in pools if pool["name"].casefold() == "openivm-spark-vmss-runner"]
if len(pools) > 1 or (pools and pools[0].get("mode") != "Manual"):
    sys.exit("ERROR: existing runner pool must already use Manual upgrades. Perform and verify the authorized mode-only ARM migration before applying bootstrap changes.")
' <<<"$existing_pool"
      ;;
    *)
      echo "ERROR: unrecognized resource-group existence result; refusing apply." >&2
      exit 1
      ;;
  esac
fi

mint_runner_token() {
  local repo_path="${GH_REPO#http://}"
  repo_path="${repo_path#https://}"
  repo_path="${repo_path#github.com/}"
  repo_path="${repo_path%/}"
  repo_path="${repo_path%.git}"

  echo "Minting fresh runner registration token via gh api for ${repo_path}..." >&2
  gh api -X POST "/repos/${repo_path}/actions/runners/registration-token" --jq .token
}

SSH_KEY_PATH="${HOME}/.ssh/id_ed25519"
SSH_PUB_PATH="${SSH_KEY_PATH}.pub"
if [[ ! -f "$SSH_PUB_PATH" ]]; then
  echo "Generating SSH key at $SSH_KEY_PATH (no passphrase)..."
  ssh-keygen -t ed25519 -N "" -f "$SSH_KEY_PATH" -C "openivm-spark-runner@$(hostname)"
fi
SSH_PUBLIC_KEY="$(cat "$SSH_PUB_PATH")"

TF_DIR="$REPO_ROOT/contrib/terraform/github-runner"
STATE_KEY="github-runner-openivm-spark.tfstate"

echo "=== terraform get -update (refresh pinned KangarooKube module) ==="
terraform -chdir="$TF_DIR" get -update

echo "=== terraform init (backend: $TF_STATE_STORAGE_ACCOUNT_NAME / $TF_STATE_STORAGE_ACCOUNT_CONTAINER / $STATE_KEY) ==="
terraform -chdir="$TF_DIR" init -reconfigure \
  -backend-config="storage_account_name=${TF_STATE_STORAGE_ACCOUNT_NAME}" \
  -backend-config="container_name=${TF_STATE_STORAGE_ACCOUNT_CONTAINER}" \
  -backend-config="key=${STATE_KEY}" \
  -backend-config="access_key=${TF_STATE_STORAGE_ACCOUNT_KEY}"

bash "$TF_DIR/install-module-overrides.sh"

# Mint a fresh token only for `apply` (destroy/plan don't need to talk to GitHub,
# but Terraform still requires the variable to be set — pass a placeholder).
RUNNER_TOKEN="unused"
if [[ "$ACTION" == "apply" ]]; then
  echo "WARNING: apply mints a new registration token, changing VMSS custom_data." >&2
  echo "Manual model upgrades and disabled provider instance operations do not replace plan review." >&2
  echo "Review the maintenance/drain and image boot-verification procedure before approving." >&2
  RUNNER_TOKEN="$(mint_runner_token)"
fi

TF_VARS=(
  -var "subscription_id=${TF_SUBSCRIPTION_ID}"
  -var "resource_group_name=${TF_RESOURCE_GROUP}"
  -var "github_repo=${GH_REPO}"
  -var "github_runner_token=${RUNNER_TOKEN}"
  -var "ssh_public_key=${SSH_PUBLIC_KEY}"
)

case "$ACTION" in
  apply)
    echo "=== terraform apply ==="
    terraform -chdir="$TF_DIR" apply "${TF_VARS[@]}"
    echo ""
    echo "=== terraform outputs ==="
    terraform -chdir="$TF_DIR" output
    echo ""
    echo "=== Next steps ==="
    echo "  1. Wait ~3-5 min for cloud-init to finish, then check the runner here:"
    echo "       ${GH_REPO}/settings/actions/runners"
    echo "  2. SSH (copy/paste from the ssh_via_bastion_hint output above)."
    ;;
  destroy)
    echo "=== terraform destroy ==="
    terraform -chdir="$TF_DIR" destroy -auto-approve "${TF_VARS[@]}"
    ;;
  plan)
    echo "NOTE: plan uses a placeholder token; apply produces a different custom_data plan with a fresh token." >&2
    terraform -chdir="$TF_DIR" plan "${TF_VARS[@]}"
    ;;
  output|outputs)
    terraform -chdir="$TF_DIR" output
    ;;
  *)
    echo "Usage: $0 [apply|destroy|plan|output]" >&2
    exit 2
    ;;
esac
