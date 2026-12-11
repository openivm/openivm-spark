import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { gunzipSync } from 'node:zlib';
import {
  cloudInit,
  hardened,
  legacyHardened,
  safeV2,
  released,
  bootstrapContracts,
  servicingDefaults,
  servicingContract,
  sha256,
  guestScript,
  GuestNotReady,
  listenerVersionProbe,
  validateGuest,
  type BootstrapConfig,
  type Guest,
} from './bootstrap.js';
import { NativeProviders } from './providers.js';
import type { Options, RecordState } from './remediation.js';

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
  assert.throws(() => cloudInit(config, token, released), /verified/);
  assert.throws(() => cloudInit(config, token, hardened + '\nset -x'), /verified/);
  assert.ok(
    cloudInit({ ...config, RUNNER_VERSION: '2.332.0' }, token).includes('RUNNER_VERSION=2.332.0'),
  );
  assert.throws(() => cloudInit({ ...config, RUNNER_VERSION: '2.330.0' }, token), /verified/);
});

function runRegistration(status: number, script: string) {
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
  const begin = script.indexOf('# Best-effort de-register');
  const end = script.includes('# Job hooks')
    ? script.indexOf('# Job hooks')
    : script.indexOf('echo "Installing runner as systemd service..."');
  assert.ok(begin > 0 && end > begin);
  const guard = script.slice(script.indexOf('set +x'), script.indexOf('LOG_FILE='));
  const program = `${guard}${script.slice(begin, end)}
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
test('guest registration and removal deliver environment input without token argv or inherited xtrace', () => {
  for (const script of [legacyHardened, safeV2, hardened]) runRegistration(0, script);
});
test('guest registration failure preserves failure status without token argv, trace or diagnostic leakage', () => {
  for (const script of [legacyHardened, safeV2, hardened]) runRegistration(17, script);
});

test('running version comes only from the live service listener open log, never a newer config log or --version subprocess', () => {
  const root = join(process.cwd(), '.nx', 'test-work', randomUUID());
  mkdirSync(join(root, '_diag'), { recursive: true });
  const activeLog = join(root, '_diag', 'Runner_20260101-000000-utc.log');
  const staleLog = join(root, '_diag', 'Runner_20260102-000000-utc.log');
  writeFileSync(
    activeLog,
    '[2026-01-01 00:00:00Z INFO GitHub.Runner.Listener] Version: 2.332.0\nfixture-sensitive-log-content\n',
  );
  writeFileSync(staleLog, '[2026-01-02 00:00:00Z INFO GitHub.Runner.Listener] Version: 2.333.0\n');
  try {
    for (const [live, readable] of [
      [true, true],
      [false, true],
      [true, false],
    ]) {
      if (!readable) writeFileSync(activeLog, 'fixture-sensitive-log-content\n');
      const source = `
import pathlib,re,os,json,types
home=${JSON.stringify(root)}
def run(args):
    assert args==['systemctl','show','actions.runner.*.service','--property=MainPID','--value']
    return 0,'100'
def read(path):
    return {'/proc/100/task/100/children':'101','/proc/101/task/101/children':'','/proc/100/comm':'node','/proc/101/comm':'Runner.Listener'}[path]
original_path=pathlib.Path
class Fds:
    def __init__(self,path): pass
    def iterdir(self): return [original_path('/proc/101/fd/3')]
pathlib.Path=Fds
def link(path):
    if path=='/proc/101/exe': return home+${JSON.stringify(live ? '/bin/Runner.Listener' : '/other/Runner.Listener')}
    return ${JSON.stringify(activeLog)}
os.readlink=link
${listenerVersionProbe}
print(json.dumps(listener_version(home)))
`;
      const result = spawnSync('python3', ['-c', source], { encoding: 'utf8' });
      assert.equal(result.status, 0, result.stderr);
      assert.equal(JSON.parse(result.stdout), live && readable ? '2.332.0' : null);
      assert.ok(!result.stdout.includes('fixture-sensitive'));
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

function metadataProbe(
  contents?: Buffer,
  settings: BootstrapConfig = config,
  bootstrap = 'fixture-file',
  data = 'fixture-file',
  servicing: {
    script: string | null;
    timers: Record<string, { enabled: string; active: string }>;
    unreadable?: boolean;
    kind?: 'fifo';
    replaceOnOpen?: 'fifo' | 'symlink';
  } = { script: null, timers: {} },
): Record<string, unknown> {
  const root = join(process.cwd(), '.nx', 'test-work', randomUUID());
  mkdirSync(root, { recursive: true });
  const filename = join(root, 'runner.json');
  const servicingFile = join(root, 'servicing.sh');
  if (contents) writeFileSync(filename, contents);
  if (servicing.script !== null) writeFileSync(servicingFile, servicing.script);
  const body = guestScript('azure', '0').split("python3 - <<'PY'\n")[1]!.split('\nPY')[0]!;
  const env = Object.entries({ ...settings, GH_RUNNER_TOKEN: 'fixture-sensitive-token' })
    .map(([key, value]) => `${key}=${value}`)
    .join('\n');
  const source = `
import pathlib,subprocess,socket,types,json,os,stat
runner_file=${JSON.stringify(filename)}
servicing_file=${JSON.stringify(servicingFile)}
servicing=json.loads(${JSON.stringify(JSON.stringify(servicing))})
if servicing.get('kind')=='fifo': os.mkfifo(servicing_file)
original_open,original_read=os.open,os.read
def checked_open(path,flags,*args,**kwargs):
    if os.fspath(path)=='/opt/gh-runner/gh-runner-servicing.sh':
        assert flags & os.O_NONBLOCK and flags & os.O_NOFOLLOW
        if servicing.get('unreadable'): raise PermissionError('fixture-sensitive-read-error')
        replacement=servicing.get('replaceOnOpen')
        if replacement:
            os.unlink(servicing_file)
            if replacement=='fifo': os.mkfifo(servicing_file)
            else: os.symlink(servicing_file+'.target',servicing_file)
        path=servicing_file
    return original_open(path,flags,*args,**kwargs)
def bounded_read(descriptor,count):
    info=os.fstat(descriptor)
    assert stat.S_ISREG(info.st_mode) and info.st_size==${servicingContract.size}
    assert count<=${servicingContract.size}
    return original_read(descriptor,count)
os.open,os.read=checked_open,bounded_read
class ProbePath:
    def __init__(self,path): self.path=str(path)
    def __fspath__(self): return self.path
    def read_text(self,encoding=None):
        if self.path.endswith('/actions-runner/.runner'):
            with open(runner_file,encoding=encoding or 'utf-8') as stream: return stream.read()
        if self.path=='/opt/gh-runner/runner.env': return ${JSON.stringify(env)}
        if self.path=='/opt/gh-runner/bootstrap-github-runner.sh': return ${JSON.stringify(bootstrap)}
        if self.path=='/opt/gh-runner/gh-runner-servicing.sh':
            if servicing.get('unreadable'): raise PermissionError('fixture-sensitive-read-error')
            with open(servicing_file,encoding=encoding or 'utf-8') as stream: return stream.read()
        if self.path=='/var/lib/cloud/instance/user-data.txt': return ${JSON.stringify(data)}
        if self.path=='/etc/systemd/system/gh-runner-bootstrap.service':
            data=${JSON.stringify(data)}
            if data=='fixture-file': return 'fixture-file'
            unit='      [Unit]'+data.split('      [Unit]')[1].split('\\nruncmd:')[0]
            return '\\n'.join(line.removeprefix('      ') for line in unit.split('\\n')).strip()+'\\n'
        return 'fixture-file'
    def lstat(self):
        assert self.path=='/opt/gh-runner/gh-runner-servicing.sh'
        return os.lstat(servicing_file)
    def read_bytes(self):
        assert self.path=='/opt/gh-runner/gh-runner-servicing.sh'
        if servicing.get('unreadable'): raise PermissionError('fixture-sensitive-read-error')
        with open(servicing_file,'rb') as stream: return stream.read()
    def exists(self): return self.path!='/var/run/reboot-required'
pathlib.Path=ProbePath
socket.gethostname=lambda:'fixture-name'
def command(args,**kwargs):
    output='active'
    if args[0]=='systemctl' and len(args)==3 and args[2].endswith('.timer'):
        output=servicing['timers'].get(args[2],{}).get(args[1].removeprefix('is-'),'not-found')
        return types.SimpleNamespace(returncode=0 if output in ['enabled','active'] else 1,stdout=output)
    if args[0]=='uname': output='x86_64' if args[1]=='-m' else '6.0.0-1-azure'
    if args[0]=='dpkg-query': output='6.0.0-1.1'
    return types.SimpleNamespace(returncode=0,stdout=output)
subprocess.run=command
${body}`;
  try {
    const result = spawnSync('python3', ['-c', source], {
      encoding: 'utf8',
      env: { PATH: process.env.PATH ?? '' },
      timeout: 5_000,
    });
    assert.equal(result.status, 0);
    assert.ok(!result.stdout.includes('fixture-sensitive'));
    return JSON.parse(result.stdout) as Record<string, unknown>;
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}
test('released guest probe retains default bootstrap settings and fingerprints all redacted user-data', () => {
  const settings = { ...config, ...servicingDefaults };
  const data = cloudInit(settings, 'REDACTED', released).replace(
    'GH_RUNNER_TOKEN=REDACTED',
    'GH_RUNNER_TOKEN=fixture-sensitive-token',
  );
  const frame = metadataProbe(Buffer.from('{"agentId":123}'), settings, released, data);
  assert.deepEqual(frame.config, settings);
  // Independently rendered by Terraform from the pinned eefd0017 module with these fixture values.
  assert.equal(frame.dataHash, '776aadae67f5fd6cb148e8ad721446c177d5bfcf09dff336079b4b263a09cbeb');
  validateGuest(
    { id: '0', ...frame } as unknown as Guest,
    'fixture/repository',
    config.RUNNER_LABELS,
  );
});
test('actual guest probe reads both UTF-8 and UTF-8-BOM runner settings without zero-ID defaults', () => {
  const json = Buffer.from(JSON.stringify({ agentId: 123, agentName: 'fixture-name' }));
  for (const contents of [json, Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), json])]) {
    const frame = metadataProbe(contents);
    assert.equal(frame.runnerId, 123);
    assert.equal(frame.ready, true);
    assert.equal(frame.servicingScriptHash, null);
    assert.equal(frame.probeError, undefined);
  }
});
test('guest probe reports byte-exact servicing hashes and both timers while preserving legacy runner readiness', () => {
  const healthy = {
    script: gunzipSync(
      Buffer.from(
        readFileSync(new URL('./templates/gh-runner-servicing.sh.gz.b64', import.meta.url), 'utf8'),
        'base64',
      ),
    ).toString(),
    timers: {
      'gh-runner-servicing.timer': { enabled: 'enabled', active: 'active' },
      'gh-runner-servicing-verify.timer': { enabled: 'enabled', active: 'active' },
    },
  };
  const probe = (servicing: Parameters<typeof metadataProbe>[4]) =>
    metadataProbe(
      Buffer.from('{"agentId":123}'),
      config,
      'fixture-file',
      'fixture-file',
      servicing,
    );
  const frame = probe(healthy);
  assert.equal(frame.servicingScriptHash, servicingContract.hash);
  const carriageReturns = healthy.script.replace(/\n/g, '\r');
  const changed = probe({ ...healthy, script: carriageReturns });
  assert.equal(changed.servicingScriptHash, sha256(carriageReturns));
  assert.notEqual(changed.servicingScriptHash, frame.servicingScriptHash);
  assert.deepEqual(frame.servicingTimers, {
    'gh-runner-servicing.timer': { enabled: true, active: true },
    'gh-runner-servicing-verify.timer': { enabled: true, active: true },
  });
  for (const unit of Object.keys(healthy.timers) as (keyof typeof healthy.timers)[]) {
    for (const failed of [
      { enabled: 'not-found', active: 'not-found' },
      { enabled: 'disabled', active: 'active' },
      { enabled: 'enabled', active: 'inactive' },
    ]) {
      const unhealthy = structuredClone(healthy);
      unhealthy.timers[unit] = failed;
      const evidence = probe(unhealthy);
      assert.equal(evidence.ready, true);
      assert.equal(evidence.servicingScriptHash, servicingContract.hash);
      assert.deepEqual((evidence.servicingTimers as Guest['servicingTimers'])[unit], {
        enabled: failed.enabled === 'enabled',
        active: failed.active === 'active',
      });
    }
  }
});
test('guest probe distinguishes unreadable installed servicing from genuine absence', () => {
  const contents = Buffer.from('{"agentId":123}');
  const absent = metadataProbe(contents);
  assert.equal(absent.servicingScriptHash, null);
  assert.equal(absent.probeError, undefined);
  assert.deepEqual(
    metadataProbe(contents, config, 'fixture-file', 'fixture-file', {
      script: 'x'.repeat(servicingContract.size),
      timers: {},
      unreadable: true,
    }),
    { probeError: 'servicing_script_unreadable' },
  );
});
test('guest probe rejects FIFOs, oversized scripts, and stat/open substitutions without blocking', () => {
  for (const [servicing, probeError] of [
    [{ script: null, kind: 'fifo', timers: {} }, 'servicing_script_unsupported'],
    [
      { script: 'x'.repeat(servicingContract.size + 1), timers: {} },
      'servicing_script_unsupported',
    ],
    [
      { script: 'x'.repeat(servicingContract.size), replaceOnOpen: 'fifo', timers: {} },
      'servicing_script_unsupported',
    ],
    [
      { script: 'x'.repeat(servicingContract.size), replaceOnOpen: 'symlink', timers: {} },
      'servicing_script_unreadable',
    ],
  ] as const) {
    assert.deepEqual(
      metadataProbe(
        Buffer.from('{"agentId":123}'),
        config,
        'fixture-file',
        'fixture-file',
        servicing,
      ),
      { probeError },
    );
  }
});
test('guest probe reports missing, malformed and invalid-schema metadata without leaking contents', () => {
  assert.deepEqual(metadataProbe(), { probeError: 'runner_metadata_missing' });
  for (const contents of [
    Buffer.from('{fixture-sensitive-invalid-json'),
    Buffer.from(JSON.stringify({ agentId: 'fixture-sensitive-invalid-id' })),
  ]) {
    assert.deepEqual(metadataProbe(contents), { probeError: 'runner_metadata_invalid' });
  }
});
test('native probe surfaces invalid runner metadata and treats missing registration as not ready', async () => {
  const options: Options = {
    vmss: 'fixture',
    subscription: '00000000-0000-0000-0000-000000000000',
    resourceGroup: 'fixture',
    repo: 'fixture/repository',
    repoId: 123,
    labels: 'fixture',
    flavor: 'azure',
    minimum: '0',
    execute: false,
  };
  const state: RecordState = {
    target: 'fixture',
    repo: options.repo,
    repoId: 123,
    stage: 'preflight',
    workflows: [],
    paused: [],
    runs: [],
    operations: [],
    before: [],
    verified: [],
    rerun: [],
  };
  let error = 'runner_metadata_invalid';
  const request: typeof fetch = async (_url, init) =>
    init?.method === 'POST'
      ? new Response('', {
          status: 202,
          headers: { Location: 'https://management.azure.com/operations/fixture' },
        })
      : Response.json({
          value: [
            {
              code: 'ProvisioningState/succeeded',
              level: 'Info',
              message: `[stdout]\n${JSON.stringify({ probeError: error })}\n[stderr]`,
            },
          ],
        });
  const provider = new NativeProviders(
    options,
    state,
    () => {},
    request,
    () => ({
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
    }),
  );
  await assert.rejects(provider.guest('0'), /invalid runner metadata/);
  error = 'servicing_script_unreadable';
  await assert.rejects(
    provider.guest('0'),
    (failure: unknown) =>
      failure instanceof Error &&
      !(failure instanceof GuestNotReady) &&
      /servicing script is unreadable/.test(failure.message),
  );
  error = 'runner_metadata_missing';
  await assert.rejects(provider.guest('0'), (failure: unknown) => failure instanceof GuestNotReady);
});
