import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import { gunzipSync, gzipSync } from 'node:zlib';
import {
  cloudInit,
  GuestNotReady,
  hardened,
  legacyHardened,
  safeV2,
  released,
  servicingContract,
  servicingDefaults,
  servicingTimerUnits,
  sha256,
  unitHash,
  validateGuest,
  guestScript,
  type Guest,
} from './bootstrap.js';
import {
  functional,
  platformWorkflowPaths,
  poll,
  remediate,
  restore,
  targetId,
  type Options,
  type RecordState,
  type Model,
  type Instance,
  type Providers,
  type Workflow,
} from './remediation.js';
import { NativeProviders, selectRunnerVersion } from './providers.js';

const options: Options = {
  vmss: 'test-pool',
  subscription: '00000000-0000-0000-0000-000000000000',
  resourceGroup: 'test-group',
  repo: 'old-owner/example',
  repoId: 123,
  labels: 'example-azure',
  flavor: 'azure',
  minimum: '6.0.0-1.1',
  execute: true,
};
const config = {
  GH_REPO: 'https://github.com/old-owner/example',
  RUNNER_LABELS: 'example-azure',
  RUNNER_VERSION: '2.331.0',
  RUNNER_USER: 'azureuser',
};
const original = readFileSync(
  new URL('./templates/bootstrap-github-runner.sh', import.meta.url),
  'utf8',
);
const makeGuest = (id: string, fresh = false, script = original, runnerVersion?: string): Guest => {
  const servicing = fresh || [released, safeV2].includes(script);
  const settings = {
    ...config,
    ...(servicing ? servicingDefaults : {}),
    RUNNER_VERSION:
      runnerVersion ?? (fresh ? '2.332.0' : servicing ? '2.338.2' : config.RUNNER_VERSION),
    GH_REPO: fresh ? 'https://github.com/new-owner/example' : config.GH_REPO,
  };
  return {
    id,
    name: `runner-${id}`,
    boot: `${fresh ? 'new' : 'old'}-${id}`,
    config: settings,
    scriptHash: sha256(fresh ? hardened : script),
    unitHash,
    dataHash: sha256(cloudInit(settings, 'REDACTED', fresh ? hardened : script)),
    ready: true,
    servicingScriptHash: servicing ? servicingContract.hash : null,
    servicingTimers: Object.fromEntries(
      servicingTimerUnits.map((unit) => [unit, { enabled: servicing, active: servicing }]),
    ),
    kernel: '6.0.0-1-azure',
    packageVersion: '6.0.0-1.1',
    policy: true,
    runnerId: Number(id) + 10,
    architecture: 'x86_64',
    generation: 'V2',
    runningVersion: settings.RUNNER_VERSION,
  };
};
function fixture(script = original, runnerVersion = '2.332.0') {
  let changed = false;
  const calls: string[] = [];
  const image = {
    publisher: 'Canonical',
    offer: 'ubuntu-24_04-lts',
    sku: 'server',
    version: '1.0.0',
  };
  const model: Model = {
    id: targetId(options),
    name: options.vmss,
    etag: 'before',
    location: 'test-region',
    sku: { capacity: 2, name: 'example', tier: 'Standard' },
    identity: { type: 'UserAssigned', userAssignedIdentities: { example: {} } },
    tags: { project: 'example' },
    properties: {
      provisioningState: 'Succeeded',
      upgradePolicy: { mode: 'Automatic' },
      virtualMachineProfile: {
        storageProfile: { imageReference: image },
        osProfile: { adminUsername: 'azureuser' },
        networkProfile: { preserved: true },
      },
    },
  };
  const state: RecordState = {
    target: targetId(options),
    repo: options.repo,
    repoId: options.repoId,
    stage: 'preflight',
    workflows: [],
    paused: [],
    runs: [],
    operations: [],
    before: [],
    verified: [],
    rerun: [],
  };
  const workflows: Workflow[] = [
    { id: 1, path: '.github/workflows/gci.yaml', state: 'active' },
    { id: 2, path: '.github/workflows/devcontainer-image.yaml', state: 'active' },
    { id: 5, path: '.github/workflows/ivm-bench.yaml', state: 'active' },
  ];
  const p: Providers = {
    repo: async () => ({ id: 123, full_name: 'new-owner/example', permissions: { admin: true } }),
    model: async () => structuredClone(model),
    authorize: async () => {},
    beginRotation: async () => {},
    instances: async () =>
      ['0', '1'].map((instanceId) => ({
        instanceId,
        properties: {
          provisioningState: 'Succeeded',
          latestModelApplied: true,
          storageProfile: {
            imageReference: {
              ...model.properties.virtualMachineProfile.storageProfile.imageReference,
              exactVersion:
                model.properties.virtualMachineProfile.storageProfile.imageReference.version,
            },
          },
        },
      })),
    image: async () => ({ ...image, version: '2.0.0' }),
    supportedRunnerVersion: async () => runnerVersion,
    guest: async (id) => makeGuest(id, changed, script, changed ? runnerVersion : undefined),
    workflows: async () => structuredClone(workflows),
    verifyPlatformWorkflows: async () => {},
    runs: async () => [],
    runners: async () =>
      ['0', '1'].map((id) => ({
        id: Number(id) + 10,
        name: `runner-${id}`,
        status: 'online',
        busy: false,
        labels: [{ name: options.labels }],
      })),
    workflow: async (id, enable) => {
      calls.push(`${enable ? 'enable' : 'disable'}:${id}`);
      workflows.find((w) => w.id === id)!.state = enable ? 'active' : 'disabled_manually';
    },
    cancel: async (id) => {
      calls.push(`cancel:${id}`);
    },
    rerun: async (id) => {
      calls.push(`rerun:${id}`);
    },
    registration: async () => {
      calls.push('registration');
      return {
        token: 'short-lived-test-input',
        expires_at: new Date(Date.now() + 3600_000).toISOString(),
      };
    },
    patch: async (_model, target, data) => {
      calls.push('patch');
      const decoded = Buffer.from(data, 'base64').toString();
      assert.ok(decoded.includes('GH_REPO=https://github.com/new-owner/example'));
      assert.ok(decoded.includes('GH_RUNNER_TOKEN=short-lived-test-input'));
      assert.ok(decoded.includes(`RUNNER_VERSION=${runnerVersion}`));
      changed = true;
      model.etag = 'after';
      model.properties.virtualMachineProfile.storageProfile.imageReference = target;
      model.properties.virtualMachineProfile.timeCreated = 'computed';
    },
    reimage: async (ids) => {
      calls.push(`reimage:${ids.join(',')}`);
    },
    upgrade: async (ids) => {
      calls.push(`upgrade:${ids.join(',')}`);
    },
    reconcileChecks: async () => {},
    save: (s) => {
      assert.ok(!JSON.stringify(s).includes('short-lived-test-input'));
    },
    sleep: async () => {},
  };
  return { p, state, calls, model, workflows };
}

test('preview verifies immutable identity and every guest without pausing or token minting', async () => {
  const { p, state, calls } = fixture();
  await remediate({ ...options, execute: false }, p, state);
  assert.equal(state.stage, 'preview');
  assert.deepEqual(
    state.before.map((g) => g.id),
    ['0', '1'],
  );
  assert.deepEqual(calls, []);
  assert.equal(state.runnerVersion, '2.332.0');
});
test('rotation accepts mixed known legacy and released guests and retains pinned servicing with token-safe registration', async () => {
  for (const script of [legacyHardened, released, safeV2]) {
    const { p, state } = fixture(script, '2.338.2');
    const probe = p.guest;
    p.guest = async (id) => {
      const guest = await probe(id);
      return id === '1' && guest.boot.startsWith('old') ? makeGuest(id) : guest;
    };
    const patch = p.patch;
    p.patch = async (model, image, data) => {
      const rendered = Buffer.from(data, 'base64').toString();
      const payload = rendered.match(/encoding: gz\+b64\n    content: ([A-Za-z0-9+/=]+)\n/)![1]!;
      assert.equal(
        sha256(gunzipSync(Buffer.from(payload, 'base64')).toString()),
        servicingContract.hash,
      );
      assert.ok(rendered.includes('[/bin/bash, /opt/gh-runner/gh-runner-servicing.sh, install]'));
      assert.ok(rendered.includes('EXTRA_APT_PACKAGES=""\n      JOB_CLEANUP_ENABLED=true'));
      assert.ok(!rendered.includes('%{'));
      const bootstrap = Buffer.from(
        rendered.match(/encoding: b64\n    content: ([A-Za-z0-9+/=]+)\n/)![1]!,
        'base64',
      ).toString();
      assert.equal(bootstrap, hardened);
      assert.ok(bootstrap.includes('ACTIONS_RUNNER_HOOK_JOB_COMPLETED'));
      await patch(model, image, data);
    };
    await remediate(options, p, state);
    assert.equal(state.stage, 'complete');
    assert.equal(state.verified.length, 2);
    assert.ok(state.verified.every((guest) => guest.runningVersion === '2.338.2'));
  }
});
test('mixed-version rotation still rejects other differing validated bootstrap settings before writes', async () => {
  for (const different of [
    { GH_REPO: 'https://github.com/another-owner/example' },
    { RUNNER_USER: 'another-user' },
  ]) {
    const { p, state, calls } = fixture();
    p.guest = async (id) => {
      if (id === '0') return makeGuest(id);
      const guest = makeGuest(id, false, released);
      guest.config = { ...guest.config, ...different };
      guest.dataHash = sha256(cloudInit(guest.config, 'REDACTED', released));
      return guest;
    };
    await assert.rejects(remediate(options, p, state), /Inconsistent guest bootstrap settings/);
    assert.deepEqual(calls, []);
  }
});
test('legacy cloud-init does not conceal a standalone custom servicing policy during admission', async () => {
  for (const servicingScriptHash of [
    null,
    servicingContract.hash,
    sha256('standalone-disabled-or-rescheduled-servicing'),
  ]) {
    const { p, state, calls } = fixture();
    const probe = p.guest;
    p.guest = async (id) => {
      const guest = await probe(id);
      if (id === '1' && guest.boot.startsWith('old'))
        guest.servicingScriptHash = servicingScriptHash;
      return guest;
    };
    if (servicingScriptHash === null || servicingScriptHash === servicingContract.hash) {
      await remediate(options, p, state);
      assert.equal(state.stage, 'complete');
    } else {
      await assert.rejects(
        remediate(options, p, state),
        /Installed servicing script.*will not be overwritten/,
      );
      assert.deepEqual(calls, []);
    }
  }
});
test('native unsupported servicing evidence stops admission before workflow or rollout mutations', async () => {
  const { p, state, calls } = fixture();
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
              message: JSON.stringify({ probeError: 'servicing_script_unsupported' }),
            },
          ],
        });
  const native = new NativeProviders(
    options,
    state,
    () => {},
    request,
    () => ({
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
    }),
  );
  p.guest = (id) => native.guest(id);
  await assert.rejects(
    remediate(options, p, state),
    (error: unknown) =>
      error instanceof Error &&
      !(error instanceof GuestNotReady) &&
      /servicing script has unsupported type or size/.test(error.message),
  );
  assert.deepEqual(calls, []);
  assert.deepEqual(state.paused, []);
  assert.deepEqual(state.verified, []);
});
test('post-rotation servicing failures cannot produce a verified receipt despite ready runners and expected user-data', async () => {
  const failures: [fail: (guest: Guest) => void, expected: RegExp][] = [
    [
      (guest) => {
        guest.servicingScriptHash = null;
      },
      /readiness deadline/,
    ],
    [
      (guest) => {
        guest.servicingScriptHash = sha256('unexpected-installed-servicing');
      },
      /Installed servicing script/,
    ],
  ];
  for (const unit of servicingTimerUnits) {
    failures.push(
      [
        (guest) => {
          delete guest.servicingTimers[unit];
        },
        /readiness deadline/,
      ],
      [
        (guest) => {
          guest.servicingTimers[unit]!.enabled = false;
        },
        /readiness deadline/,
      ],
      [
        (guest) => {
          guest.servicingTimers[unit]!.active = false;
        },
        /readiness deadline/,
      ],
    );
  }
  for (const [fail, expected] of failures) {
    const { p, state, calls } = fixture();
    const probe = p.guest;
    p.guest = async (id) => {
      const guest = await probe(id);
      if (id === '1' && guest.boot.startsWith('new')) fail(guest);
      return guest;
    };
    const receipts: RecordState[] = [];
    const save = p.save;
    p.save = (record) => {
      save(record);
      receipts.push(structuredClone(record));
    };
    await assert.rejects(remediate(options, p, state), expected);
    assert.deepEqual(state.verified, []);
    assert.equal(state.verifiedInstances, undefined);
    assert.equal(state.rotationFinishedAt, undefined);
    assert.ok(receipts.every((receipt) => !['verified', 'complete'].includes(receipt.stage)));
    assert.deepEqual(calls.slice(-3), ['enable:1', 'enable:2', 'enable:5']);
  }
});
test('disabled, rescheduled and unknown servicing or bootstrap customizations fail before any rotation mutation', async () => {
  const guest = makeGuest('0', false, released);
  const data = cloudInit(guest.config, 'REDACTED', released);
  const payload = data.match(/encoding: gz\+b64\n    content: ([A-Za-z0-9+/=]+)\n/)![1]!;
  const servicing = gunzipSync(Buffer.from(payload, 'base64')).toString();
  const changedServicing = (from: string, to: string): string =>
    data.replace(payload, gzipSync(servicing.replace(from, to)).toString('base64'));
  for (const altered of [
    changedServicing('ENABLED="true"', 'ENABLED="false"'),
    changedServicing('START_TIME="03:00"', 'START_TIME="04:00"'),
    changedServicing('MAX_WAIT_MINUTES="240"', 'MAX_WAIT_MINUTES="120"'),
    data.replace(', install]', ', run]'),
    data + '\n# unknown customization\n',
  ]) {
    const { p, state, calls } = fixture(released);
    p.guest = async (id) => ({ ...makeGuest(id, false, released), dataHash: sha256(altered) });
    await assert.rejects(
      remediate(options, p, state),
      /Unknown bootstrap.*will not be overwritten/,
    );
    assert.deepEqual(calls, []);
  }
  for (const config of [
    { ...guest.config, JOB_CLEANUP_ENABLED: 'false' },
    { ...guest.config, EXTRA_APT_PACKAGES: '"custom-package"' },
  ]) {
    const { p, state, calls } = fixture(released);
    p.guest = async (id) => ({ ...makeGuest(id, false, released), config });
    await assert.rejects(remediate(options, p, state), /custom settings will not be overwritten/);
    assert.deepEqual(calls, []);
  }
});
test('supported runner selector validates exact official release provenance and numeric version ordering', () => {
  const download = (version: string) => ({
    os: 'linux',
    architecture: 'x64',
    filename: `actions-runner-linux-x64-${version}.tar.gz`,
    download_url: `https://github.com/actions/runner/releases/download/v${version}/actions-runner-linux-x64-${version}.tar.gz`,
    temp_download_token: 'fixture-secret-download-token',
  });
  assert.equal(selectRunnerVersion([download('2.332.9'), download('2.332.10')]), '2.332.10');
  for (const entries of [
    [],
    [{ ...download('2.332.0'), architecture: 'arm64' }],
    [download('2.330.0')],
    [{ ...download('2.332.0'), filename: 'actions-runner-linux-x64-latest.tar.gz' }],
    [{ ...download('2.332.0'), download_url: download('2.333.0').download_url }],
    [
      {
        ...download('2.332.0'),
        download_url: download('2.332.0').download_url + '?token=fixture-secret-download-token',
      },
    ],
    [
      {
        ...download('2.332.0'),
        download_url: download('2.332.0').download_url.replace('github.com/', 'github.com.evil/'),
      },
    ],
  ]) {
    assert.throws(
      () => selectRunnerVersion(entries),
      (error: unknown) =>
        error instanceof Error && !error.message.includes('fixture-secret-download-token'),
    );
  }
});
test('downloads lookup uses validated canonical repository and keeps temporary credentials out of evidence', async () => {
  const { state } = fixture();
  const seen: string[] = [];
  const cli = (_command: string, args: string[]): Record<string, unknown> => {
    const path = args[args.indexOf('Accept: application/vnd.github+json') + 1]!;
    seen.push(path);
    if (path.endsWith('/downloads'))
      return [
        {
          os: 'linux',
          architecture: 'x64',
          filename: 'actions-runner-linux-x64-2.332.0.tar.gz',
          download_url:
            'https://github.com/actions/runner/releases/download/v2.332.0/actions-runner-linux-x64-2.332.0.tar.gz',
          temp_download_token: 'fixture-secret-download-token',
        },
      ] as unknown as Record<string, unknown>;
    return { id: 123, full_name: 'new-owner/example', permissions: { admin: true } };
  };
  const p = new NativeProviders(options, state, () => {}, fetch, cli);
  await p.repo(options.repo);
  assert.equal(await p.supportedRunnerVersion(), '2.332.0');
  assert.equal(seen.at(-1), 'repos/new-owner/example/actions/runners/downloads');
  assert.ok(!JSON.stringify(state).includes('fixture-secret-download-token'));
});
test('missing supported runner download fails preview and execute before any provider write', async () => {
  for (const execute of [false, true]) {
    const { p, state, calls } = fixture();
    p.supportedRunnerVersion = async () => selectRunnerVersion([]);
    await assert.rejects(remediate({ ...options, execute }, p, state), /No supported/);
    assert.deepEqual(calls, []);
  }
});
test('fresh boot with desired payload but old running version is deliberately reimaged and cannot pass verification', async () => {
  const { p, state, calls } = fixture();
  let patched = false;
  const patch = p.patch;
  p.patch = async (...args) => {
    await patch(...args);
    patched = true;
  };
  p.guest = async (id) => ({ ...makeGuest(id, patched), runningVersion: '2.331.0' });
  await assert.rejects(remediate(options, p, state), /Bounded readiness/);
  assert.equal(calls.filter((call) => call.startsWith('reimage:')).length, 1);
  assert.ok(calls.includes('enable:1') && calls.includes('enable:2'));
  assert.equal(state.verified.length, 0);
});
test('Automatic rollout waits for readable live startup version without duplicate reimage', async () => {
  const { p, state, calls } = fixture();
  const guest = p.guest;
  let startup = 0;
  p.guest = async (id) => {
    const observed = await guest(id);
    return observed.boot.startsWith('new') && startup++ < 2
      ? { ...observed, runningVersion: null }
      : observed;
  };
  await remediate(options, p, state);
  assert.ok(!calls.some((call) => call.startsWith('reimage:')));
  assert.ok(state.verified.every((observed) => observed.runningVersion === state.runnerVersion));
});
test('recognized platform workflows are checked but never paused, drained, or restored', async () => {
  const { p, state, calls, workflows } = fixture();
  const platform = platformWorkflowPaths.map((path, index) => ({
    id: index + 3,
    path,
    state: 'active',
  }));
  workflows.push(...platform);
  let checks = 0;
  p.verifyPlatformWorkflows = async (observed) => {
    assert.deepEqual(observed, platform);
    checks++;
  };
  p.runs = async (id) => {
    assert.ok(id < 3 || id === 5, 'platform runs must not enter cancellation/drain');
    return [];
  };
  await remediate(options, p, state);
  assert.equal(checks, 3);
  assert.deepEqual(
    state.workflows.map((w) => w.id),
    [1, 2, 5],
  );
  assert.ok(calls.every((call) => !/^(disable|enable):[34]$/.test(call)));
  assert.ok(platform.every((w) => w.state === 'active'));
});
test('preview rejects unknown repository or dynamic workflows without provider writes', async () => {
  for (const path of [
    '.github/workflows/unrecognized.yaml',
    'dynamic/agents/unknown',
    'dynamic/agents/copilot-pull-request-reviewer/other',
  ]) {
    const { p, state, calls, workflows } = fixture();
    workflows.push({ id: 3, path, state: 'active' });
    await assert.rejects(
      remediate({ ...options, execute: false }, p, state),
      /Only known workflows/,
    );
    assert.deepEqual(calls, []);
  }
});
test('unreadable platform targeting fails in preview and execute before admission', async () => {
  for (const execute of [false, true]) {
    const { p, state, calls, workflows } = fixture();
    workflows.push({ id: 3, path: platformWorkflowPaths[0]!, state: 'active' });
    p.verifyPlatformWorkflows = async () => {
      throw new Error('Platform job requested labels are unreadable');
    };
    await assert.rejects(remediate({ ...options, execute }, p, state), /unreadable/);
    assert.deepEqual(calls, []);
    assert.deepEqual(state.paused, []);
  }
});
test('new pool-targeting platform work immediately before PATCH restores admission without patching', async () => {
  const { p, state, calls, workflows } = fixture();
  workflows.push({ id: 3, path: platformWorkflowPaths[0]!, state: 'active' });
  let checks = 0;
  p.verifyPlatformWorkflows = async () => {
    if (++checks === 3) throw new Error('Platform job may consume the selected runner pool');
  };
  await assert.rejects(remediate(options, p, state), /selected runner pool/);
  assert.deepEqual(calls, [
    'disable:1',
    'disable:2',
    'disable:5',
    'registration',
    'enable:1',
    'enable:2',
    'enable:5',
  ]);
});
test('native platform guard accepts hosted jobs and refuses unreadable or pool-compatible requests', async () => {
  const cases = [
    { jobs: [], allowed: true, idle: true },
    { jobs: [{ status: 'queued', labels: ['ubuntu-latest'] }], allowed: true },
    { jobs: [{ status: 'in_progress', labels: ['ubuntu-cca-8'] }], allowed: true },
    { jobs: [], allowed: false },
    { jobs: [{ status: 'queued' }], allowed: false },
    { jobs: [{ status: 'queued', labels: [] }], allowed: false },
    { jobs: [{ status: 'queued', labels: [null] }], allowed: false },
    { jobs: [{ status: 'queued', labels: ['self-hosted', 'unrelated-pool'] }], allowed: false },
    { jobs: [{ status: 'queued', labels: [options.labels.toUpperCase()] }], allowed: false },
    { jobs: [{ status: 'queued', labels: ['linux', 'x64'] }], allowed: false },
    { jobs: [{ status: 'in_progress', labels: ['ubuntu-latest'], runner_id: 10 }], allowed: false },
  ];
  for (const { jobs, allowed, idle } of cases) {
    const { state } = fixture();
    const cli = (_command: string, args: string[]) => {
      assert.equal(args[args.indexOf('--method') + 1], 'GET');
      const path = args[args.indexOf('Accept: application/vnd.github+json') + 1]!;
      assert.ok(!path.startsWith('orgs/'));
      if (path.includes('/actions/runners'))
        return {
          runners: [
            { id: 10, labels: [{ name: options.labels }, { name: 'Linux' }, { name: 'X64' }] },
          ],
        };
      if (path.includes('/jobs')) return { jobs };
      return {
        workflow_runs:
          !idle && path.includes('status=queued')
            ? [{ id: 100, status: 'queued', event: 'dynamic' }]
            : [],
      };
    };
    const p = new NativeProviders(options, state, () => {}, fetch, cli);
    const checked = p.verifyPlatformWorkflows([
      { id: 3, path: platformWorkflowPaths[0]!, state: 'active' },
    ]);
    if (allowed) await checked;
    else await assert.rejects(checked, /Platform (run|job)/);
  }
});
test('Automatic rollout avoids duplicate reimage and restores admission before reruns', async () => {
  const { p, state, calls } = fixture();
  let cancelled = false;
  p.runs = async (id) =>
    id === 1 && !cancelled ? [{ id: 42, status: 'queued', event: 'pull_request' }] : [];
  p.cancel = async () => {
    cancelled = true;
    calls.push('cancel:42');
  };
  await remediate(options, p, state);
  assert.equal(state.stage, 'complete');
  assert.equal(state.verified.length, 2);
  assert.deepEqual(calls, [
    'disable:1',
    'disable:2',
    'disable:5',
    'cancel:42',
    'registration',
    'patch',
    'enable:1',
    'enable:2',
    'enable:5',
    'rerun:42',
  ]);
});
test('rejects wrong immutable repository and unknown second-guest customization before outage', async () => {
  const a = fixture();
  await assert.rejects(remediate({ ...options, repoId: 999 }, a.p, a.state), /identity/);
  assert.deepEqual(a.calls, []);
  const b = fixture();
  b.p.guest = async (id) => ({ ...makeGuest(id), ...(id === '1' ? { dataHash: 'unknown' } : {}) });
  await assert.rejects(remediate(options, b.p, b.state), /Unknown bootstrap/);
  assert.deepEqual(b.calls, []);
});
test('uncertain PATCH is never replayed and every paused workflow is restored', async () => {
  const { p, state, calls } = fixture();
  p.patch = async () => {
    calls.push('patch');
    throw new Error('uncertain receipt');
  };
  await assert.rejects(remediate(options, p, state), /uncertain/);
  assert.deepEqual(calls, [
    'disable:1',
    'disable:2',
    'disable:5',
    'registration',
    'patch',
    'enable:1',
    'enable:2',
    'enable:5',
  ]);
  assert.deepEqual(state.paused, []);
});
test('restoration attempts every workflow and retains failed restoration for recovery', async () => {
  const { p, state, calls } = fixture();
  state.paused = [1, 2];
  p.workflow = async (id) => {
    calls.push(`restore:${id}`);
    if (id === 1) throw new Error('provider failure');
  };
  await assert.rejects(restore(p, state), /restoration incomplete/);
  assert.deepEqual(calls, ['restore:1', 'restore:2']);
  assert.deepEqual(state.paused, [1]);
});
test('failed kernel/fresh-boot verification is bounded and restores workflows', async () => {
  const { p, state, calls } = fixture();
  const read = p.guest;
  p.guest = async (id) => ({ ...(await read(id)), policy: false });
  await assert.rejects(remediate(options, p, state), /deadline/);
  assert.equal(state.verified.length, 0);
  assert.deepEqual(calls.slice(-3), ['enable:1', 'enable:2', 'enable:5']);
});
test('functional diff permits computed timeCreated but detects identity/network changes', () => {
  const { model } = fixture();
  const next = structuredClone(model);
  next.etag = 'new';
  next.properties.virtualMachineProfile.timeCreated = 'new';
  next.properties.virtualMachineProfile.storageProfile.imageReference.version = 'new';
  assert.equal(functional(model), functional(next));
  next.identity = { type: 'None' };
  assert.notEqual(functional(model), functional(next));
});
test('verified token environment replaces every token argument and rejects unsafe configuration', () => {
  assert.ok(!hardened.includes('--token'));
  assert.ok(!hardened.includes('mktemp'));
  assert.ok(hardened.includes('--preserve-env=ACTIONS_RUNNER_INPUT_TOKEN'));
  assert.ok(hardened.includes("sed -i '/^GH_RUNNER_TOKEN=/d'"));
  assert.throws(() => cloudInit({ ...config, RUNNER_USER: "bad'; id" }, 'REDACTED'), /Unsafe/);
  assert.throws(() => guestScript('generic', 'bad;id'), /policy/);
  assert.throws(
    () =>
      validateGuest({ ...makeGuest('0'), unitHash: 'other' }, 'new-owner/example', options.labels),
    /configuration/,
  );
});
test('polling deadline does not re-submit work', async () => {
  const { p } = fixture();
  let reads = 0;
  await assert.rejects(
    poll(
      p,
      async () => ++reads,
      () => false,
      3,
    ),
    /deadline/,
  );
  assert.equal(reads, 3);
});
test('native PATCH holds secrets only in HTTPS body and persists a receipt before polling', async () => {
  const { state, model } = fixture();
  const requests: { url: string; init: RequestInit | undefined }[] = [];
  const snapshots: string[] = [];
  const request: typeof fetch = async (input, init) => {
    requests.push({ url: String(input), init });
    if (init?.method === 'PATCH')
      return new Response('', {
        status: 202,
        headers: {
          'azure-asyncoperation':
            'https://management.azure.com/operations/test?api-version=2024-11-01',
        },
      });
    return Response.json({ status: 'Succeeded' });
  };
  const cli = (_command: string, args: string[]) => {
    assert.ok(!args.includes('short-lived-test-input'));
    return {
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
    };
  };
  const p = new NativeProviders(
    options,
    state,
    (s) => snapshots.push(JSON.stringify(s)),
    request,
    cli,
  );
  await p.patch(
    model,
    { ...model.properties.virtualMachineProfile.storageProfile.imageReference, version: '2.0.0' },
    'short-lived-test-input',
  );
  assert.equal(requests.length, 2);
  assert.equal(
    requests[0]!.init?.headers &&
      (requests[0]!.init!.headers as Record<string, string>)['If-Match'],
    'before',
  );
  assert.ok(requests[0]!.init?.body?.toString().includes('short-lived-test-input'));
  assert.ok(
    snapshots.every(
      (s) => !s.includes('short-lived-test-input') && !s.includes('memory-only-test-auth'),
    ),
  );
  assert.ok(snapshots.some((s) => s.includes('operations/test')));
});
test('native uncertain submission records request ID and never blindly resubmits', async () => {
  const { state, model } = fixture();
  let submitted = 0;
  const request: typeof fetch = async () => {
    submitted++;
    throw new Error('sensitive HTTP error');
  };
  const p = new NativeProviders(
    options,
    state,
    () => {},
    request,
    () => ({
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
    }),
  );
  await assert.rejects(
    p.patch(
      model,
      model.properties.virtualMachineProfile.storageProfile.imageReference,
      'short-lived-test-input',
    ),
    /outcome uncertain/,
  );
  assert.equal(submitted, 1);
  assert.equal(state.operations[0]?.state, 'submitting');
  assert.match(state.operations[0]!.requestId, /^[0-9a-f-]{36}$/);
});
test('same-image settled Automatic model receives exactly one deliberate reimage for unchanged boot IDs', async () => {
  const { p, state, calls } = fixture();
  let fresh = false;
  p.guest = async (id) => makeGuest(id, fresh);
  p.reimage = async (ids) => {
    calls.push(`reimage:${ids.join(',')}`);
    fresh = true;
  };
  await remediate(options, p, state);
  assert.deepEqual(
    calls.filter((c) => c.startsWith('reimage:')),
    ['reimage:0,1'],
  );
  assert.equal(state.verified.length, 2);
});
test('Manual mode applies latest model before deciding whether another reimage is necessary', async () => {
  const { p, state, calls, model } = fixture();
  model.properties.upgradePolicy.mode = 'Manual';
  await remediate(options, p, state);
  assert.ok(calls.includes('upgrade:0,1'));
  assert.ok(!calls.some((c) => c.startsWith('reimage:')));
});
test('completed transient guest probe is retried without reissuing a destructive operation', async () => {
  const { p, state, calls } = fixture();
  const read = p.guest;
  let once = true;
  p.guest = async (id) => {
    const guest = await read(id);
    if (guest.boot.startsWith('new') && once) {
      once = false;
      throw new GuestNotReady('bootstrap not ready');
    }
    return guest;
  };
  await remediate(options, p, state);
  assert.equal(state.verified.length, 2);
  assert.ok(!calls.some((c) => c.startsWith('reimage:')));
});
test('missing ETag and insufficient Azure permissions fail before outage', async () => {
  const a = fixture();
  delete a.model.etag;
  await assert.rejects(remediate(options, a.p, a.state), /ETag/);
  assert.deepEqual(a.calls, []);
  const b = fixture();
  b.p.authorize = async () => {
    throw new Error('insufficient permissions');
  };
  await assert.rejects(remediate(options, b.p, b.state), /permissions/);
  assert.deepEqual(b.calls, []);
});
test('missed same-repository PR check is dispatched once and bound to its observed run ID', async () => {
  const { state } = fixture();
  state.repo = 'new-owner/example';
  state.workflows = [
    { id: 1, path: '.github/workflows/gci.yaml', state: 'active' },
    { id: 5, path: '.github/workflows/ivm-bench.yaml', state: 'active' },
  ];
  state.startedAt = new Date(Date.now() - 60_000).toISOString();
  let dispatched = false;
  let submissions = 0;
  const cli: typeof import('./providers.js').commandJson = (_command, args, input) => {
    const path = args.find((value) => value.startsWith('repos/'))!;
    if (path.includes('/pulls?'))
      return [
        {
          number: 7,
          draft: false,
          base: { ref: 'main' },
          head: { sha: 'abc123', ref: 'feature', repo: { id: 123 } },
        },
      ] as unknown as Record<string, unknown>;
    if (path.includes('/dispatches')) {
      assert.deepEqual(input, { ref: 'feature' });
      dispatched = true;
      submissions++;
      return {};
    }
    if (path.includes('/workflows/5/'))
      return {
        workflow_runs: [
          {
            id: 3,
            event: 'pull_request',
            head_branch: 'feature',
            display_title: 'ivm-bench: PR event, not measured',
          },
        ],
      };
    return {
      workflow_runs: dispatched
        ? [
            {
              id: 99,
              head_sha: 'abc123',
              event: 'workflow_dispatch',
              created_at: new Date().toISOString(),
            },
          ]
        : [],
    };
  };
  const p = new NativeProviders(options, state, () => {}, fetch, cli);
  await p.reconcileChecks(state);
  await p.reconcileChecks(state);
  assert.equal(submissions, 1);
  assert.equal(state.missed?.[0]?.runId, 99);
  assert.deepEqual(state.unbenchmarked, [{ number: 7, sha: 'abc123', ref: 'feature' }]);
});
test('benchmark recovery lists only ready same-repository PRs into main', async () => {
  const { state } = fixture();
  state.workflows = [{ id: 5, path: '.github/workflows/ivm-bench.yaml', state: 'active' }];
  state.startedAt = new Date().toISOString();
  const pull = (number: number, draft: boolean, base: string) => ({
    number,
    draft,
    base: { ref: base },
    head: { sha: `sha${number}`, ref: `b${number}`, repo: { id: 123 } },
  });
  const pulls = [pull(7, false, 'main'), pull(8, true, 'main'), pull(9, false, 'release')];
  const cli: typeof import('./providers.js').commandJson = (_command, args) =>
    args.some((value) => value.includes('/pulls?'))
      ? (pulls as unknown as Record<string, unknown>)
      : { workflow_runs: [] };
  await new NativeProviders(options, state, () => {}, fetch, cli).reconcileChecks(state);
  assert.deepEqual(state.unbenchmarked, [{ number: 7, sha: 'sha7', ref: 'b7' }]);
});
test('uncertain missed-check dispatch is persisted and never replayed by recovery', async () => {
  const { state } = fixture();
  state.workflows = [{ id: 1, path: '.github/workflows/gci.yaml', state: 'active' }];
  state.startedAt = new Date().toISOString();
  let submissions = 0;
  const cli: typeof import('./providers.js').commandJson = (_command, args) => {
    const path = args.find((value) => value.startsWith('repos/'))!;
    if (path.includes('/pulls?'))
      return [
        {
          number: 7,
          draft: false,
          base: { ref: 'main' },
          head: { sha: 'abc123', ref: 'feature', repo: { id: 123 } },
        },
      ] as unknown as Record<string, unknown>;
    if (path.includes('/dispatches')) {
      submissions++;
      throw new Error('API failed (output suppressed)');
    }
    return { workflow_runs: [] };
  };
  const p = new NativeProviders(options, state, () => {}, fetch, cli);
  await assert.rejects(p.reconcileChecks(state), /API failed/);
  await assert.rejects(p.reconcileChecks(state), /Uncertain workflow dispatch/);
  assert.equal(submissions, 1);
  assert.equal(state.missed?.[0]?.state, 'dispatching');
});
test('interruption after ARM receipt acquisition preserves receipt without replay', async () => {
  const { state, model } = fixture();
  let submitted = 0;
  const request: typeof fetch = async () => {
    submitted++;
    return new Response('', {
      status: 202,
      headers: { 'azure-asyncoperation': 'https://management.azure.com/operations/test' },
    });
  };
  const p = new NativeProviders(
    options,
    state,
    () => {},
    request,
    () => ({
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
    }),
    () => true,
  );
  await assert.rejects(
    p.patch(
      model,
      model.properties.virtualMachineProfile.storageProfile.imageReference,
      'short-lived-test-input',
    ),
    /Interrupted with saved ARM receipt/,
  );
  assert.equal(submitted, 1);
  assert.equal(state.operations[0]?.receipt, 'https://management.azure.com/operations/test');
});
test('measured RunCommand Location wrapper is polled and stdout is extracted separately', async () => {
  const { state } = fixture();
  const guest = makeGuest('0');
  const urls: string[] = [];
  let reads = 0;
  const request: typeof fetch = async (input, init) => {
    urls.push(String(input));
    if (init?.method === 'POST')
      return new Response('', {
        status: 202,
        headers: {
          Location: 'https://management.azure.com/operations/guest?api-version=2025-04-01',
        },
      });
    if (reads++ === 0) return new Response('', { status: 202 });
    return Response.json({
      value: [
        {
          code: 'ProvisioningState/succeeded',
          level: 'Info',
          message: `Enable succeeded: \n[stdout]\n${JSON.stringify(guest)}\n\n[stderr]\n`,
        },
      ],
    });
  };
  const p = new NativeProviders(
    options,
    state,
    () => {},
    request,
    () => ({
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
    }),
  );
  p.sleep = async () => {};
  assert.deepEqual(await p.guest('0'), guest);
  assert.equal(urls.length, 3);
  assert.ok(urls[0]!.endsWith('/virtualMachines/0/runCommand?api-version=2025-04-01'));
  assert.equal(state.operations[0]?.state, 'Succeeded');
});
test('failed RunCommand terminal result is not mistaken for success or replayed', async () => {
  const { state } = fixture();
  let submitted = 0;
  const request: typeof fetch = async (_input, init) => {
    if (init?.method === 'POST') {
      submitted++;
      return new Response('', {
        status: 202,
        headers: { Location: 'https://management.azure.com/operations/guest' },
      });
    }
    return Response.json({
      value: [{ code: 'ProvisioningState/failed', level: 'Error', message: 'suppressed' }],
    });
  };
  const p = new NativeProviders(
    options,
    state,
    () => {},
    request,
    () => ({
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
    }),
  );
  await assert.rejects(p.guest('0'), /guest operation failed/);
  assert.equal(submitted, 1);
  assert.equal(state.operations[0]?.state, 'Failed');
});
test('native cancelled-run rerun is bound to an incremented attempt without replay', async () => {
  const { state } = fixture();
  let attempt = 1;
  let submissions = 0;
  const cli: typeof import('./providers.js').commandJson = (_command, args) => {
    const path = args.find((value) => value.startsWith('repos/'))!;
    if (path.endsWith('/rerun')) {
      attempt++;
      submissions++;
      return {};
    }
    return { run_attempt: attempt, status: 'completed' };
  };
  const p = new NativeProviders(options, state, () => {}, fetch, cli);
  await p.rerun(42);
  assert.equal(submissions, 1);
  assert.deepEqual(state.reruns, [{ id: 42, before: 1, after: 2, state: 'submitted' }]);
});
test('refuses model drift after just-in-time token mint before conditional PATCH', async () => {
  const { p, state, calls, model } = fixture();
  const registration = p.registration;
  p.registration = async () => {
    const token = await registration();
    model.etag = 'concurrent-change';
    return token;
  };
  await assert.rejects(remediate(options, p, state), /immediately before PATCH/);
  assert.ok(!calls.includes('patch'));
  assert.deepEqual(calls.slice(-3), ['enable:1', 'enable:2', 'enable:5']);
});
test('maintenance preserves a previously disabled workflow without enabling it on exit', async () => {
  const { p, state, calls, workflows } = fixture();
  workflows[1]!.state = 'disabled_manually';
  await remediate(options, p, state);
  assert.ok(!calls.includes('disable:2'));
  assert.ok(!calls.includes('enable:2'));
  assert.equal(workflows[1]!.state, 'disabled_manually');
  assert.equal(workflows[0]!.state, 'active');
});
test('expired or wrong-subscription native credentials fail before any ARM request', async () => {
  for (const credential of [
    { accessToken: 'memory-only-test-auth', expires_on: Math.floor(Date.now() / 1000) - 1 },
    {
      accessToken: 'memory-only-test-auth',
      expires_on: Math.floor(Date.now() / 1000) + 3600,
      subscription: '11111111-1111-1111-1111-111111111111',
    },
  ]) {
    const { state } = fixture();
    let requests = 0;
    const request: typeof fetch = async () => {
      requests++;
      return Response.json({});
    };
    const p = new NativeProviders(
      options,
      state,
      () => {},
      request,
      () => credential,
    );
    await assert.rejects(
      p.model(),
      /Azure (CLI token contract\/lifetime|credential subscription) mismatch/,
    );
    assert.equal(requests, 0);
  }
});
test('insufficient remaining rotation lifetime stops before any workflow is paused', async () => {
  const { p, state, calls } = fixture();
  p.beginRotation = async () => {
    throw new Error('ARM credential lifetime insufficient');
  };
  await assert.rejects(remediate(options, p, state), /lifetime insufficient/);
  assert.deepEqual(calls, []);
  assert.deepEqual(state.paused, []);
});
test('expiry during receipt polling restores workflows and retains the single submitted operation', async () => {
  const { p, state, calls } = fixture();
  let submitted = 0;
  const request: typeof fetch = async () => {
    submitted++;
    state.rotationDeadline = Date.now() - 1;
    return new Response('', {
      status: 202,
      headers: { Location: 'https://management.azure.com/operations/rotation' },
    });
  };
  const native = new NativeProviders(
    options,
    state,
    () => {},
    request,
    () => ({}),
    () => false,
    { token: 'memory-only-test-auth', expiresAt: Date.now() + 3600_000 },
  );
  p.beginRotation = () => native.beginRotation();
  p.patch = async (model, image, data) => {
    calls.push('patch');
    await native.patch(model, image, data);
  };
  await assert.rejects(remediate(options, p, state), /rotation deadline/);
  assert.equal(submitted, 1);
  assert.equal(state.operations.length, 1);
  assert.equal(state.operations[0]?.receipt, 'https://management.azure.com/operations/rotation');
  assert.deepEqual(calls.slice(-3), ['enable:1', 'enable:2', 'enable:5']);
  assert.deepEqual(state.paused, []);
});

function withExactVersion(instance: Instance, exactVersion: string): Instance {
  return {
    ...instance,
    properties: {
      ...instance.properties,
      storageProfile: {
        imageReference: { ...instance.properties.storageProfile.imageReference, exactVersion },
      },
    },
  };
}
function legacyAfterReboot(id: string): Guest {
  const guest = makeGuest(id, true);
  delete guest.config.EXTRA_APT_PACKAGES;
  delete guest.config.JOB_CLEANUP_ENABLED;
  guest.config.RUNNER_VERSION = '2.331.0';
  guest.runningVersion = '2.331.0';
  return {
    ...guest,
    scriptHash: sha256(original),
    dataHash: sha256(cloudInit(guest.config, 'REDACTED', original)),
  };
}
test('fresh boot with stale exactVersion reimages only the still-required instance once', async () => {
  const { p, state, calls } = fixture();
  const inventory = p.instances;
  let repaired = false;
  p.instances = async () =>
    (await inventory()).map((instance) =>
      instance.instanceId === '0' && !repaired ? withExactVersion(instance, '1.0.0') : instance,
    );
  p.reimage = async (ids) => {
    calls.push(`reimage:${ids.join(',')}`);
    repaired = true;
  };
  await remediate(options, p, state);
  assert.deepEqual(
    calls.filter((call) => call.startsWith('reimage:')),
    ['reimage:0'],
  );
  assert.deepEqual(state.verifiedInstances, [
    { id: '0', exactVersion: '2.0.0' },
    { id: '1', exactVersion: '2.0.0' },
  ]);
});
test('requested model version never proves actual image when exactVersion remains stale', async () => {
  const { p, state, calls, model } = fixture();
  const inventory = p.instances;
  p.instances = async () =>
    (await inventory()).map((instance) => withExactVersion(instance, '1.0.0'));
  await assert.rejects(remediate(options, p, state), /deadline/);
  assert.equal(
    model.properties.virtualMachineProfile.storageProfile.imageReference.version,
    '2.0.0',
  );
  assert.deepEqual(
    calls.filter((call) => call.startsWith('reimage:')),
    ['reimage:0,1'],
  );
  assert.deepEqual(state.verified, []);
  assert.equal(state.verifiedInstances, undefined);
  assert.deepEqual(calls.slice(-3), ['enable:1', 'enable:2', 'enable:5']);
});
test('fresh boot and exact target image with legacy bootstrap still require one scoped reimage', async () => {
  const { p, state, calls } = fixture();
  const probe = p.guest;
  let repaired = false;
  p.guest = async (id) => {
    const guest = await probe(id);
    return id === '0' && guest.boot.startsWith('new') && !repaired ? legacyAfterReboot(id) : guest;
  };
  p.reimage = async (ids) => {
    calls.push(`reimage:${ids.join(',')}`);
    repaired = true;
  };
  await remediate(options, p, state);
  assert.deepEqual(
    calls.filter((call) => call.startsWith('reimage:')),
    ['reimage:0'],
  );
  assert.ok(state.verified.every((guest) => guest.scriptHash === sha256(hardened)));
});
test('postverification rejects known legacy bootstrap even after fresh boot and exact image', async () => {
  const { p, state, calls } = fixture();
  const probe = p.guest;
  p.guest = async (id) => {
    const guest = await probe(id);
    return guest.boot.startsWith('new') ? legacyAfterReboot(id) : guest;
  };
  await assert.rejects(remediate(options, p, state), /deadline/);
  assert.deepEqual(
    calls.filter((call) => call.startsWith('reimage:')),
    ['reimage:0,1'],
  );
  assert.deepEqual(state.verified, []);
  assert.equal(state.verifiedInstances, undefined);
  assert.deepEqual(calls.slice(-3), ['enable:1', 'enable:2', 'enable:5']);
});
