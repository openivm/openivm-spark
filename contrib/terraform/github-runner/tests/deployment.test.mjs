import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../../../..');

for (const [name, group, pools, readFails, permitted] of [
  ['refuses Automatic before token mint', 'true', [{ mode: 'Automatic' }], false, false],
  ['refuses an unreadable mode', 'true', [], true, false],
  ['refuses a missing mode', 'true', [{}], false, false],
  ['permits an existing Manual pool', 'true', [{ mode: 'Manual' }], false, true],
  ['permits a new pool in an existing group', 'true', [], false, true],
  ['permits first-time group provisioning', 'false', [], false, true],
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
  'az vmss list') if [[ "$READ_FAILS" == true ]]; then exit 1; fi; echo "$POOLS" ;;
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
  const terraformRoot = join(root, 'contrib/terraform/github-runner');
  const dataDirectory = resolve(terraformRoot, process.env.TF_DATA_DIR ?? '.terraform');
  const manifest = JSON.parse(readFileSync(join(dataDirectory, 'modules/modules.json'), 'utf8'));
  const child = manifest.Modules.find((module) => module.Key === 'github_runner');
  assert.ok(child, 'Initialize Terraform and install overrides before running tests.');
  const override = resolve(terraformRoot, child.Dir, 'openivm_spark_policy_override.tf');
  const guard = resolve(terraformRoot, child.Dir, 'openivm_spark_policy_guard.tf');
  const bootstrap = resolve(terraformRoot, child.Dir, 'bootstrap-github-runner.sh');
  const original = readFileSync(override);
  const originalGuard = readFileSync(guard);
  const originalBootstrap = readFileSync(bootstrap);
  try {
    for (const missing of [true, false]) {
      if (missing) {
        unlinkSync(override);
        unlinkSync(guard);
      } else {
        writeFileSync(guard, originalGuard);
        writeFileSync(override, Buffer.concat([original, Buffer.from('\n')]));
      }
      const result = spawnSync(
        'terraform',
        ['test', '-no-color', '-filter=tests/image-selection.tftest.hcl'],
        {
          cwd: terraformRoot,
          encoding: 'utf8',
          env: process.env,
        },
      );
      assert.notEqual(result.status, 0, 'An unprotected plan must fail.');
      assert.match(
        result.stdout + result.stderr,
        missing ? /openivm_spark_policy_sha256/ : /loaded\s+runner policy override does not match/,
      );
    }
    writeFileSync(override, original);
    writeFileSync(bootstrap, Buffer.concat([originalBootstrap, Buffer.from('\n')]));
    const unsafeBootstrap = spawnSync(
      'terraform',
      ['test', '-no-color', '-filter=tests/image-selection.tftest.hcl'],
      {
        cwd: terraformRoot,
        encoding: 'utf8',
        env: process.env,
      },
    );
    assert.notEqual(unsafeBootstrap.status, 0, 'An unprotected bootstrap must fail planning.');
    assert.match(
      unsafeBootstrap.stdout + unsafeBootstrap.stderr,
      /loaded\s+runner bootstrap does not match/,
    );
  } finally {
    writeFileSync(override, original);
    writeFileSync(guard, originalGuard);
    writeFileSync(bootstrap, originalBootstrap);
  }
});
