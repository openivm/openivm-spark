import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  copyFileSync,
  cpSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../../../..');
const runnerName = 'openivm-spark-vmss-runner';

for (const [name, group, pools, readFails, permitted] of [
  ['refuses Automatic before token mint', 'true', [{ name: runnerName, mode: 'Automatic' }], false, false],
  ['refuses mixed-case Automatic before token mint', 'true', [{ name: 'OpenIVM-Spark-VMSS-Runner', mode: 'Automatic' }], false, false],
  ['refuses an unreadable mode', 'true', [], true, false],
  ['refuses a missing mode', 'true', [{ name: runnerName }], false, false],
  ['refuses an unreadable pool name', 'true', [{ mode: 'Manual' }], false, false],
  ['permits an existing Manual pool', 'true', [{ name: runnerName, mode: 'Manual' }], false, true],
  ['permits mixed-case Manual beside an unrelated Automatic pool', 'true', [
    { name: 'unrelated-pool', mode: 'Automatic' },
    { name: 'OpenIVM-Spark-VMSS-Runner', mode: 'Manual' },
  ], false, true],
  ['permits a new pool in an existing group', 'true', [], false, true],
  ['permits first-time group provisioning', 'false', [], false, true],
  ['permits Windows JSON for a Manual pool', 'true\r\n', [{ name: runnerName, mode: 'Manual' }], false, true],
  ['permits Windows JSON for a new group', 'false\r\n', [], false, true],
  ['rejects a non-boolean existence result', '"true"', [], false, false],
]) {
  test(name, () => {
    const directory = mkdtempSync(join(tmpdir(), 'runner-deployment-'));
    try {
      mkdirSync(join(directory, 'contrib/terraform/github-runner'), { recursive: true });
      mkdirSync(join(directory, 'bin'));
      mkdirSync(join(directory, '.ssh'));
      copyFileSync(
        join(root, 'contrib/deploy-gh-runner.sh'),
        join(directory, 'contrib/deploy-gh-runner.sh'),
      );
      writeFileSync(join(directory, '.ssh/id_ed25519.pub'), 'test-key\n');
      writeFileSync(
        join(directory, '.env'),
        [
          'GH_REPO=https://github.com/example/example',
          'TF_RESOURCE_GROUP=test-group',
          'TF_SUBSCRIPTION_ID=test-subscription',
          'TF_STATE_STORAGE_ACCOUNT_NAME=test',
          'TF_STATE_STORAGE_ACCOUNT_CONTAINER=test',
          'TF_STATE_STORAGE_ACCOUNT_KEY=test',
          'TF_VAR_vm_image_version=24.04.209901010',
        ].join('\n'),
      );
      writeFileSync(
        join(directory, 'contrib/terraform/github-runner/install-module-overrides.sh'),
        'exit 0\n',
      );
      for (const command of ['az', 'gh', 'terraform']) {
        writeFileSync(
          join(directory, 'bin', command),
          `#!/bin/bash
printf '%s %s\\n' '${command}' "$*" >> "$CALLS"
case "${command} $1 $2" in
  'az group exists') echo "$GROUP_EXISTS" ;;
  'az vmss list')
    if [[ "$READ_FAILS" == true ]]; then exit 1; fi
    python3 - "$@" <<'PY'
import json
import os
import re
import sys

pools = json.loads(os.environ["POOLS"])
query = sys.argv[sys.argv.index("--query") + 1]
name_filter = re.search(r"\\[\\?name == '([^']+)'\\]", query)
if name_filter:
    pools = [pool for pool in pools if pool.get("name") == name_filter.group(1)]
print(json.dumps(pools))
PY
    ;;
  'gh api '* ) echo test-registration-token ;;
esac
`,
          { mode: 0o755 },
        );
      }
      const callsPath = join(directory, 'calls');
      const result = spawnSync('bash', [join(directory, 'contrib/deploy-gh-runner.sh'), 'apply'], {
        encoding: 'utf8',
        env: {
          ...process.env,
          HOME: directory,
          PATH: `${join(directory, 'bin')}:${process.env.PATH}`,
          CALLS: callsPath,
          GROUP_EXISTS: group,
          POOLS: JSON.stringify(pools),
          READ_FAILS: String(readFails),
        },
      });
      const calls = readFileSync(callsPath, 'utf8');
      assert.equal(result.status === 0, permitted, result.stdout + result.stderr);
      assert.equal(calls.includes('gh api '), permitted, calls);
      assert.equal(
        calls.includes('terraform -chdir=') && calls.includes(' apply '),
        permitted,
        calls,
      );
      if (!permitted) assert.match(result.stderr, /ERROR:/);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
}

test('planning rejects missing and stale policy overrides', () => {
  const directory = mkdtempSync(join(tmpdir(), 'runner-policy-'));
  try {
    const sourceRoot = join(root, 'contrib/terraform/github-runner');
    const sourceData = resolve(sourceRoot, process.env.TF_DATA_DIR ?? '.terraform');
    const terraformRoot = join(directory, 'contrib/terraform/github-runner');
    const dataDirectory = join(terraformRoot, '.terraform');
    mkdirSync(terraformRoot, { recursive: true });
    for (const name of readdirSync(sourceRoot)) {
      if (name.endsWith('.tf') || name === '.terraform.lock.hcl') {
        copyFileSync(join(sourceRoot, name), join(terraformRoot, name));
      }
    }
    for (const name of ['tests', 'module-overrides']) {
      cpSync(join(sourceRoot, name), join(terraformRoot, name), { recursive: true });
    }
    for (const version of ['safe-v2', 'safe-v3']) {
      const template = `.devcontainer/src/runner/templates/bootstrap-github-runner.${version}.sh`;
      mkdirSync(dirname(join(directory, template)), { recursive: true });
      copyFileSync(join(root, template), join(directory, template));
    }
    cpSync(join(sourceData, 'modules'), join(dataDirectory, 'modules'), { recursive: true });
    symlinkSync(join(sourceData, 'providers'), join(dataDirectory, 'providers'), 'dir');
    const manifestPath = join(dataDirectory, 'modules/modules.json');
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
    for (const module of manifest.Modules) {
      if (module.Key === '') continue;
      const sourcePath = resolve(sourceRoot, module.Dir);
      const childPath = relative(join(sourceData, 'modules'), sourcePath);
      assert.ok(!childPath.startsWith('..'), 'Expected a module inside the initialized cache.');
      module.Dir = join(dataDirectory, 'modules', childPath);
    }
    writeFileSync(manifestPath, JSON.stringify(manifest));
    const child = manifest.Modules.find((module) => module.Key === 'github_runner');
    assert.ok(child, 'Initialize Terraform and install overrides before running tests.');
    const override = join(child.Dir, 'openivm_spark_policy_override.tf');
    const guard = join(child.Dir, 'openivm_spark_policy_guard.tf');
    const bootstrap = join(child.Dir, 'bootstrap-github-runner.sh');
    const original = readFileSync(override);
    const originalGuard = readFileSync(guard);
    const originalBootstrap = readFileSync(bootstrap);
    const previousBootstrap = readFileSync(
      join(root, '.devcontainer/src/runner/templates/bootstrap-github-runner.safe-v2.sh'),
    );
    const previousGuard = `
output "openivm_spark_policy_sha256" {
  value = filesha256("\${path.module}/openivm_spark_policy_override.tf")
}
output "openivm_spark_bootstrap_sha256" {
  value = filesha256("\${path.module}/bootstrap-github-runner.sh")
}
output "openivm_spark_managed_by" {
  value = "terraform"
  precondition {
    condition = filesha256("\${path.module}/openivm_spark_policy_override.tf") == filesha256("\${path.root}/module-overrides/policy.tf")
    error_message = "The loaded runner policy override does not match the committed source."
  }
  precondition {
    condition = filesha256("\${path.module}/bootstrap-github-runner.sh") == filesha256("\${path.root}/../../../.devcontainer/src/runner/templates/bootstrap-github-runner.safe-v2.sh")
    error_message = "The loaded runner bootstrap does not match the repo-owned safe servicing template."
  }
}
`;
    for (const filter of ['image-selection', 'targeted-policy']) {
      for (const corruption of ['missing', 'stale', 'guard', 'bootstrap', 'previous-guard-and-bootstrap']) {
        writeFileSync(override, original);
        writeFileSync(guard, originalGuard);
        writeFileSync(bootstrap, originalBootstrap);
        if (corruption === 'missing') {
          unlinkSync(override);
          unlinkSync(guard);
        } else if (corruption === 'previous-guard-and-bootstrap') {
          writeFileSync(guard, previousGuard);
          writeFileSync(bootstrap, previousBootstrap);
        } else {
          const target = corruption === 'stale' ? override : corruption === 'guard' ? guard : bootstrap;
          writeFileSync(target, Buffer.concat([readFileSync(target), Buffer.from('\n')]));
        }
        const result = spawnSync(
          'terraform',
          ['test', '-no-color', `-filter=tests/${filter}.tftest.hcl`],
          {
            cwd: terraformRoot,
            encoding: 'utf8',
            env: { ...process.env, TF_DATA_DIR: dataDirectory },
          },
        );
        assert.notEqual(result.status, 0, `${filter}: ${corruption} must fail planning.`);
        assert.match(
          result.stdout + result.stderr,
          corruption === 'missing'
            ? /openivm_spark_(policy_sha256|managed_by)|Error: Cycle:.*module\.github_runner/
            : corruption === 'stale'
              ? /loaded\s+runner policy override does not match/
              : corruption === 'guard'
                ? /loaded\s+runner guard does not match/
                : /loaded\s+runner bootstrap does not match|Invalid index/,
        );
      }
    }
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
