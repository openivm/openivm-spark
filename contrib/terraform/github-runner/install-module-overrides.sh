#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
module_dir=$(python3 - "${TF_DATA_DIR:-.terraform}/modules/modules.json" <<'PY'
import json
import sys

with open(sys.argv[1]) as manifest:
    [directory] = [
        module["Dir"]
        for module in json.load(manifest)["Modules"]
        if module["Key"] == "github_runner"
    ]
print(directory)
PY
)
if [[ ! -f "$module_dir/main.tf" ]]; then
  echo "ERROR: initialized github_runner module not found at $module_dir" >&2
  exit 1
fi
install -m 0644 module-overrides/policy.tf "$module_dir/openivm_spark_policy_override.tf"
install -m 0644 module-overrides/guard.tf "$module_dir/openivm_spark_policy_guard.tf"
install -m 0644 ../../../.devcontainer/src/runner/templates/bootstrap-github-runner.safe-v3.sh "$module_dir/bootstrap-github-runner.sh"
