#!/bin/bash
#
# Safe v1 of KangarooKube's bootstrap at 02e981ebdfa3367a056d4245443f227fc06d71c0.
# Runner 2.331.0 reads and masks ACTIONS_RUNNER_INPUT_TOKEN in CommandSettings.
#
# bootstrap-github-runner.sh — runs once on each new VMSS instance via cloud-init.
#
# Idempotent:
#   - Docker install is skipped if already present.
#   - GitHub Actions runner uses --replace so re-registering with the same name
#     overwrites the previous registration.
#
# Required environment (sourced from /opt/gh-runner/runner.env):
#   GH_REPO            — full HTTPS URL of the repo
#   GH_RUNNER_TOKEN    — registration token (1-hour TTL)
#   RUNNER_LABELS      — comma-separated custom labels (e.g. "gh-runner-azure")
#   RUNNER_NAME        — runner name (defaults to gh-runner-runner-<hostname>)
#   RUNNER_VERSION     — actions-runner release version (e.g. 2.331.0)
#   RUNNER_USER        — local user that owns and runs the runner (e.g. azureuser)
#
set +x
set +v
set -euo pipefail

LOG_FILE="/var/log/gh-runner-bootstrap.log"
exec > >(tee -a "$LOG_FILE") 2>&1
echo "=== gh-runner bootstrap starting at $(date -u +%FT%TZ) ==="

ENV_FILE="/opt/gh-runner/runner.env"
if [[ ! -f "$ENV_FILE" ]]; then
  echo "ERROR: $ENV_FILE not found" >&2
  exit 1
fi
# shellcheck disable=SC1090
set -a
source "$ENV_FILE"
set +a

: "${GH_REPO:?GH_REPO not set}"
: "${GH_RUNNER_TOKEN:?GH_RUNNER_TOKEN not set}"
RUNNER_LABELS="${RUNNER_LABELS:-gh-runner-azure}"
RUNNER_NAME="${RUNNER_NAME:-$(hostname)}"
RUNNER_VERSION="${RUNNER_VERSION:-2.331.0}"
RUNNER_USER="${RUNNER_USER:-azureuser}"
DOCKER_VERSION="${DOCKER_VERSION:-5:27.5.1-1~ubuntu.24.04~noble}"

# ----- Base packages ---------------------------------------------------------
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y --no-install-recommends \
  ca-certificates curl gnupg lsb-release jq sudo tar

# ----- Docker (idempotent) ---------------------------------------------------
if ! command -v docker >/dev/null 2>&1; then
  echo "Installing Docker..."
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
    | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
  chmod a+r /etc/apt/keyrings/docker.gpg
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" \
    > /etc/apt/sources.list.d/docker.list
  apt-get update -q
  apt-get install -y --allow-downgrades \
    docker-ce="${DOCKER_VERSION}" \
    docker-ce-cli="${DOCKER_VERSION}" \
    containerd.io \
    docker-buildx-plugin \
    docker-compose-plugin
else
  echo "Docker already installed: $(docker --version)"
fi

mkdir -p /etc/docker
echo '{"max-concurrent-downloads": 32}' > /etc/docker/daemon.json
systemctl enable --now docker
systemctl restart docker

# Ensure the runner user exists and is in the docker group
if ! id "$RUNNER_USER" >/dev/null 2>&1; then
  useradd -m -s /bin/bash "$RUNNER_USER"
fi
usermod -aG docker "$RUNNER_USER"

SUDOERS_FILE="/etc/sudoers.d/90-${RUNNER_USER}-nopasswd"
SUDOERS_TMP="/etc/sudoers.d/.gh-runner-validated"
printf '%s ALL=(ALL) NOPASSWD:ALL\n' "$RUNNER_USER" > "$SUDOERS_TMP"
if visudo -c -f "$SUDOERS_TMP" >/dev/null; then
  install -m 0440 -o root -g root "$SUDOERS_TMP" "$SUDOERS_FILE"
  echo "Installed passwordless sudo at $SUDOERS_FILE"
else
  echo "ERROR: visudo refused generated sudoers fragment for $RUNNER_USER" >&2
  rm -f "$SUDOERS_TMP"
  exit 1
fi
rm -f "$SUDOERS_TMP"

# ----- GitHub Actions runner -------------------------------------------------
RUNNER_HOME="/home/${RUNNER_USER}/actions-runner"
RUNNER_TARBALL="actions-runner-linux-x64-${RUNNER_VERSION}.tar.gz"
RUNNER_URL="https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/${RUNNER_TARBALL}"

mkdir -p "$RUNNER_HOME"
chown -R "$RUNNER_USER:$RUNNER_USER" "$RUNNER_HOME"

if [[ ! -f "${RUNNER_HOME}/config.sh" ]]; then
  echo "Downloading GitHub Actions runner v${RUNNER_VERSION}..."
  sudo -u "$RUNNER_USER" -H bash -c "cd '$RUNNER_HOME' && curl -fsSLo '$RUNNER_TARBALL' '$RUNNER_URL' && tar xzf '$RUNNER_TARBALL' && rm -f '$RUNNER_TARBALL'"
fi

# Stop and uninstall any prior systemd service so we can register cleanly.
SVC_NAME="$(ls /etc/systemd/system/actions.runner.*.service 2>/dev/null | head -1 || true)"
if [[ -n "$SVC_NAME" ]]; then
  echo "Removing prior runner service: $SVC_NAME"
  ( cd "$RUNNER_HOME" && ./svc.sh stop || true )
  ( cd "$RUNNER_HOME" && ./svc.sh uninstall || true )
fi

# Best-effort de-register if a previous .runner config is present.
if [[ -f "${RUNNER_HOME}/.runner" ]]; then
  echo "Removing prior runner registration (best effort)..."
  export ACTIONS_RUNNER_INPUT_TOKEN="$GH_RUNNER_TOKEN"
  sudo --preserve-env=ACTIONS_RUNNER_INPUT_TOKEN -u "$RUNNER_USER" -H bash -c "cd '$RUNNER_HOME' && ./config.sh remove" || true
fi

echo "Registering runner: name=${RUNNER_NAME}, labels=${RUNNER_LABELS}, repo=${GH_REPO}"
export ACTIONS_RUNNER_INPUT_TOKEN="$GH_RUNNER_TOKEN"
sudo --preserve-env=ACTIONS_RUNNER_INPUT_TOKEN -u "$RUNNER_USER" -H bash -c "cd '$RUNNER_HOME' && ./config.sh \
  --unattended \
  --replace \
  --url '$GH_REPO' \
  --name '$RUNNER_NAME' \
  --labels '$RUNNER_LABELS' \
  --runnergroup default \
  --work _work"

unset ACTIONS_RUNNER_INPUT_TOKEN GH_RUNNER_TOKEN
sed -i '/^GH_RUNNER_TOKEN=/d' "$ENV_FILE"
echo "Installing runner as systemd service..."
( cd "$RUNNER_HOME" && ./svc.sh install "$RUNNER_USER" )
( cd "$RUNNER_HOME" && ./svc.sh start )

echo "=== gh-runner bootstrap complete at $(date -u +%FT%TZ) ==="
systemctl status "actions.runner.*" --no-pager || true
