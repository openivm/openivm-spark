import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { cloudInit, hardened, bootstrapContracts, sha256 } from './bootstrap.js';

const config = {
  GH_REPO: 'https://github.com/fixture/repository',
  RUNNER_LABELS: 'fixture-one,fixture-two',
  RUNNER_VERSION: '2.331.0',
  RUNNER_USER: 'fixture-user',
};
test('rendering permits only the fingerprinted safe variant to receive registration credentials', () => {
  const token = 'fixture-short-lived-registration-token';
  const rendered = cloudInit(config, token);
  const script = rendered.match(/    content: ([A-Za-z0-9+/=]+)\n/)![1]!;
  assert.equal(sha256(Buffer.from(script, 'base64').toString()), bootstrapContracts.safe.hash);
  for (const [key, value] of Object.entries(config))
    assert.ok(rendered.includes(`${key}=${value}`));
  const legacy = readFileSync(
    new URL('./templates/bootstrap-github-runner.sh', import.meta.url),
    'utf8',
  );
  assert.throws(
    () => cloudInit(config, token, legacy),
    (error) => error instanceof Error && !error.message.includes(token),
  );
  assert.throws(() => cloudInit(config, token, hardened + '\nset -x'), /verified/);
  assert.throws(() => cloudInit({ ...config, RUNNER_VERSION: '2.332.0' }, token), /verified/);
});

function runRegistration(status: number) {
  const root = join(process.cwd(), '.nx', 'test-work', randomUUID());
  mkdirSync(root, { recursive: true });
  const token = 'fixture-short-lived-registration-token';
  const log = join(root, 'calls.jsonl'),
    envFile = join(root, 'runner.env');
  const sudoHelper = join(root, 'sudo.mjs'),
    configHelper = join(root, 'config.mjs');
  writeFileSync(envFile, `GH_RUNNER_TOKEN=${token}\nRUNNER_LABELS=${config.RUNNER_LABELS}\n`, {
    mode: 0o600,
  });
  writeFileSync(join(root, '.runner'), '{}');
  writeFileSync(join(root, 'sudo'), '#!/bin/bash\nexec node "$SUDO_HELPER" "$@"\n', {
    mode: 0o700,
  });
  writeFileSync(join(root, 'config.sh'), '#!/bin/bash\nexec node "$CONFIG_HELPER" "$@"\n', {
    mode: 0o700,
  });
  writeFileSync(
    sudoHelper,
    `
import {appendFileSync} from 'node:fs';
import {spawnSync} from 'node:child_process';
const args=process.argv.slice(2),token=process.env.ACTIONS_RUNNER_INPUT_TOKEN;
if(!token || args.some(arg=>arg.includes(token)) || !args.includes('--preserve-env=ACTIONS_RUNNER_INPUT_TOKEN'))process.exit(99);
appendFileSync(process.env.CALL_LOG,JSON.stringify({kind:'sudo',args,tokenPresent:!!token,tracing:(process.env.SHELLOPTS??'').includes('xtrace')})+'\\n');
const command=args.indexOf('bash');
const result=spawnSync(args[command],args.slice(command+1),{env:process.env,encoding:'utf8'});
process.stdout.write(result.stdout??'');process.stderr.write(result.stderr??'');process.exit(result.status??99);
`,
  );
  writeFileSync(
    configHelper,
    `
import {appendFileSync} from 'node:fs';
const args=process.argv.slice(2),token=process.env.ACTIONS_RUNNER_INPUT_TOKEN;
if(!token || args.some(arg=>arg.includes(token)))process.exit(99);
appendFileSync(process.env.CALL_LOG,JSON.stringify({kind:'config',args,tokenPresent:!!token})+'\\n');
if(args[0]==='remove')process.exit(0);
if(Number(process.env.CONFIG_STATUS)!==0)process.stderr.write('registration failed (credential masked)\\n');
process.exit(Number(process.env.CONFIG_STATUS));
`,
  );
  const begin = hardened.indexOf('# Best-effort de-register');
  const end = hardened.indexOf('echo "Installing runner as systemd service..."');
  assert.ok(begin > 0 && end > begin);
  const guard = hardened.slice(hardened.indexOf('set +x'), hardened.indexOf('LOG_FILE='));
  const program = `${guard}${hardened.slice(begin, end)}
if [[ -v ACTIONS_RUNNER_INPUT_TOKEN || -v GH_RUNNER_TOKEN ]]; then echo 'credential cleanup failed'; exit 97; fi`;
  const args = ['-x', '-c', program];
  assert.ok(args.every((arg) => !arg.includes(token)));
  try {
    const result = spawnSync('bash', args, {
      cwd: root,
      encoding: 'utf8',
      env: {
        PATH: `${root}:${process.env.PATH ?? ''}`,
        SHELLOPTS: 'braceexpand:hashall:interactive-comments:xtrace',
        ...config,
        RUNNER_HOME: root,
        RUNNER_NAME: 'fixture-name',
        GH_RUNNER_TOKEN: token,
        ENV_FILE: envFile,
        SUDO_HELPER: sudoHelper,
        CONFIG_HELPER: configHelper,
        CALL_LOG: log,
        CONFIG_STATUS: String(status),
      },
    });
    const records = readFileSync(log, 'utf8')
      .trim()
      .split('\n')
      .map(
        (line) =>
          JSON.parse(line) as {
            kind: string;
            args: string[];
            tokenPresent: boolean;
            tracing?: boolean;
          },
      );
    assert.equal(result.status, status);
    assert.ok(!(result.stdout + result.stderr + JSON.stringify(records)).includes(token));
    assert.ok(
      records.every(
        (record) =>
          record.tokenPresent &&
          !record.args.some((arg) => arg.includes('--token') || arg.includes('TOKEN=')),
      ),
    );
    assert.ok(
      records
        .filter((record) => record.kind === 'sudo')
        .every((record) => record.tracing === false),
    );
    const calls = records.filter((record) => record.kind === 'config');
    assert.deepEqual(calls[0]!.args, ['remove']);
    assert.deepEqual(calls[1]!.args, [
      '--unattended',
      '--replace',
      '--url',
      config.GH_REPO,
      '--name',
      'fixture-name',
      '--labels',
      config.RUNNER_LABELS,
      '--runnergroup',
      'default',
      '--work',
      '_work',
    ]);
    if (status === 0) assert.ok(!readFileSync(envFile, 'utf8').includes('GH_RUNNER_TOKEN='));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}
test('guest registration and removal deliver environment input without token argv or inherited xtrace', () =>
  runRegistration(0));
test('guest registration failure preserves failure status without token argv, trace or diagnostic leakage', () =>
  runRegistration(17));
