import {
  bootstrapContracts,
  cloudInit,
  GuestNotReady,
  servicingContract,
  servicingDefaults,
  servicingTimerUnits,
  sha256,
  unitHash,
  validateGuest,
  type Guest,
} from './bootstrap.js';

export interface Model {
  id: string;
  name: string;
  location: string;
  etag?: string;
  sku: { capacity: number; name: string; tier: string };
  properties: {
    provisioningState?: string;
    upgradePolicy: { mode: string };
    virtualMachineProfile: {
      storageProfile: { imageReference: Image };
      osProfile: { customData?: string; [key: string]: unknown };
      timeCreated?: string;
      [key: string]: unknown;
    };
    [key: string]: unknown;
  };
  [key: string]: unknown;
}
export interface Image {
  publisher: string;
  offer: string;
  sku: string;
  version: string;
}
export interface Instance {
  instanceId: string;
  properties: {
    provisioningState: string;
    latestModelApplied: boolean;
    storageProfile: { imageReference: Image & { exactVersion?: string } };
  };
}
export interface Workflow {
  id: number;
  path: string;
  state: string;
}
export interface Run {
  id: number;
  status: string;
  event: string;
}
export interface Runner {
  id: number;
  name: string;
  status: string;
  busy: boolean;
  labels: { name: string }[];
}
export interface Options {
  vmss: string;
  subscription: string;
  resourceGroup: string;
  repo: string;
  repoId: number;
  labels: string;
  flavor: string;
  minimum: string;
  execute: boolean;
  imageVersion?: string;
}
export interface RecordState {
  target: string;
  repo: string;
  repoId: number;
  stage: string;
  workflows: Workflow[];
  paused: number[];
  runs: Run[];
  operations: { requestId: string; method: string; url: string; receipt?: string; state: string }[];
  before: { id: string; boot: string }[];
  verified: Guest[];
  verifiedInstances?: { id: string; exactVersion: string }[];
  rerun: number[];
  image?: Image;
  runnerVersion?: string;
  startedAt?: string;
  missed?: { number: number; sha: string; ref: string; runId?: number; state: string }[];
  unbenchmarked?: { number: number; sha: string; ref: string }[];
  reruns?: { id: number; before: number; after?: number; state: string }[];
  previousImage?: Image;
  modelFingerprint?: string;
  afterModelFingerprint?: string;
  rotationDeadline?: number;
  rotationFinishedAt?: number;
  restoring?: boolean;
}
export interface Providers {
  repo(slug: string): Promise<{ id: number; full_name: string; permissions: { admin?: boolean } }>;
  model(): Promise<Model>;
  authorize(model: Model): Promise<void>;
  beginRotation(): Promise<void>;
  instances(): Promise<Instance[]>;
  image(model: Model, version?: string): Promise<Image>;
  supportedRunnerVersion(): Promise<string>;
  guest(id: string): Promise<Guest>;
  workflows(): Promise<Workflow[]>;
  verifyPlatformWorkflows(workflows: Workflow[]): Promise<void>;
  runs(workflow: number): Promise<Run[]>;
  runners(): Promise<Runner[]>;
  workflow(id: number, enable: boolean): Promise<void>;
  cancel(id: number): Promise<void>;
  rerun(id: number): Promise<void>;
  registration(): Promise<{ token: string; expires_at: string }>;
  patch(model: Model, image: Image, data: string): Promise<void>;
  reimage(ids: string[]): Promise<void>;
  upgrade(ids: string[]): Promise<void>;
  reconcileChecks(state: RecordState): Promise<void>;
  save(state: RecordState): void;
  sleep(): Promise<void>;
}
export const workflowPaths = [
  '.github/workflows/gci.yaml',
  '.github/workflows/devcontainer-image.yaml',
  '.github/workflows/ivm-bench.yaml',
];
export const platformWorkflowPaths = [
  'dynamic/agents/copilot-pull-request-reviewer',
  'dynamic/copilot-swe-agent/copilot',
];

async function poolWorkflows(p: Providers): Promise<Workflow[]> {
  const inventory = await p.workflows();
  assert(
    inventory.every(
      (w) =>
        Number.isSafeInteger(w.id) &&
        w.id > 0 &&
        ['active', 'disabled_manually', 'disabled_inactivity'].includes(w.state) &&
        (workflowPaths.includes(w.path) || platformWorkflowPaths.includes(w.path)),
    ) &&
      new Set(inventory.map((w) => w.id)).size === inventory.length &&
      new Set(inventory.map((w) => w.path)).size === inventory.length,
    'Only known workflows in settled states are supported; possible concurrent maintenance',
  );
  const platform = inventory.filter((w) => platformWorkflowPaths.includes(w.path));
  if (platform.length) await p.verifyPlatformWorkflows(platform);
  return inventory.filter((w) => workflowPaths.includes(w.path));
}
export const targetId = (o: Options): string =>
  `/subscriptions/${o.subscription}/resourceGroups/${o.resourceGroup}/providers/Microsoft.Compute/virtualMachineScaleSets/${o.vmss}`;

function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

export function functional(model: Model): string {
  const copy = structuredClone(model);
  delete copy.etag;
  delete copy.systemData;
  delete copy.properties.provisioningState;
  const profile = copy.properties.virtualMachineProfile;
  delete profile.timeCreated;
  delete profile.osProfile.customData;
  profile.storageProfile.imageReference.version = '';
  return JSON.stringify(sort(copy));
}
function sort(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sort);
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(
      Object.entries(value)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([k, v]) => [k, sort(v)]),
    );
  }
  return value;
}
export async function poll<T>(
  p: Providers,
  read: () => Promise<T>,
  done: (value: T) => boolean,
  attempts = 180,
): Promise<T> {
  for (let i = 0; i < attempts; i++) {
    const value = await read();
    if (done(value)) return value;
    await p.sleep();
  }
  throw new Error('Bounded readiness deadline exceeded; do not replay pending mutations');
}

export async function remediate(o: Options, p: Providers, state: RecordState): Promise<void> {
  assert(
    o.vmss && o.subscription && o.resourceGroup && Number.isSafeInteger(o.repoId) && o.repoId > 0,
    'Explicit target and immutable repo ID required',
  );
  const repository = await p.repo(o.repo);
  assert(
    repository.id === o.repoId && repository.permissions.admin,
    'Repository identity/admin access mismatch',
  );
  const repo = repository.full_name;
  state.repo = repo;
  const runnerVersion = await p.supportedRunnerVersion();
  state.runnerVersion = runnerVersion;
  const model = await p.model();
  assert(
    model.id.toLowerCase() === targetId(o).toLowerCase() && model.name === o.vmss,
    'Azure target mismatch',
  );
  assert(
    model.properties.provisioningState === 'Succeeded',
    'Existing Azure operation is not settled',
  );
  assert(
    typeof model.etag === 'string' && model.etag.length > 0,
    'ARM must provide an ETag for conditional model update',
  );
  assert(
    ['Automatic', 'Manual'].includes(model.properties.upgradePolicy.mode),
    'Unsupported upgrade mode',
  );
  await p.authorize(model);
  const reference = model.properties.virtualMachineProfile.storageProfile.imageReference;
  assert(
    reference.publisher === 'Canonical' &&
      reference.offer === 'ubuntu-24_04-lts' &&
      reference.sku === 'server',
    'Unsupported image family',
  );
  const instances = await p.instances();
  assert(
    instances.length === model.sku.capacity && instances.length > 0,
    'Instance inventory/capacity mismatch',
  );
  assert(
    new Set(instances.map((i) => i.instanceId)).size === instances.length,
    'Duplicate instance IDs',
  );
  const guests = await Promise.all(instances.map((i) => p.guest(i.instanceId)));
  for (const guest of guests) validateGuest(guest, repo, o.labels);
  assert(new Set(guests.map((g) => g.name)).size === guests.length, 'Duplicate runner names');
  const bootstrapSettings = (guest: Guest): string =>
    JSON.stringify(sort({ ...servicingDefaults, ...guest.config, RUNNER_VERSION: runnerVersion }));
  assert(
    guests.every((g) => bootstrapSettings(g) === bootstrapSettings(guests[0]!)),
    'Inconsistent guest bootstrap settings',
  );
  const runners = await p.runners();
  for (const guest of guests) {
    assert(
      runners.some(
        (r) =>
          r.id === guest.runnerId &&
          r.name === guest.name &&
          r.labels.some((l) => l.name === o.labels),
      ),
      'Guest registration identity/labels mismatch',
    );
  }
  assert(
    runners
      .filter((r) => r.labels.some((l) => l.name === o.labels))
      .every((r) => guests.some((g) => g.runnerId === r.id)),
    'Shared runner label spans another pool',
  );
  const image = await p.image(model, o.imageVersion);
  const desiredConfig = {
    ...servicingDefaults,
    ...guests[0]!.config,
    GH_REPO: `https://github.com/${repo}`,
    RUNNER_VERSION: runnerVersion,
  };
  const desiredDataHash = sha256(cloudInit(desiredConfig, 'REDACTED'));
  const hasTargetImage = (instance: Instance): boolean => {
    const actual = instance.properties.storageProfile.imageReference;
    return (
      actual.publisher === image.publisher &&
      actual.offer === image.offer &&
      actual.sku === image.sku &&
      actual.exactVersion === image.version
    );
  };
  const hasDesiredBootstrap = (guest: Guest): boolean =>
    guest.runningVersion === runnerVersion &&
    guest.scriptHash === bootstrapContracts.safe.hash &&
    guest.unitHash === unitHash &&
    guest.dataHash === desiredDataHash &&
    (Object.keys(desiredConfig) as (keyof typeof desiredConfig)[]).every(
      (key) => guest.config[key] === desiredConfig[key],
    );
  state.image = image;
  state.previousImage = reference;
  state.modelFingerprint = sha256(functional(model));
  state.before = guests.map((g) => ({ id: g.id, boot: g.boot }));
  state.workflows = await poolWorkflows(p);
  assert(
    state.workflows.length === workflowPaths.length &&
      state.workflows.every(
        (w) =>
          ['active', 'disabled_manually', 'disabled_inactivity'].includes(w.state) &&
          workflowPaths.includes(w.path),
      ) &&
      state.workflows.some((w) => w.state === 'active'),
    'Only known workflows in settled states are supported; possible concurrent maintenance',
  );
  state.stage = 'preview';
  if (!o.execute) return;
  state.stage = 'admission';
  await p.beginRotation();
  state.startedAt = new Date().toISOString();
  p.save(state);
  try {
    for (const w of state.workflows) {
      if (w.state !== 'active') continue;
      state.paused.push(w.id);
      p.save(state);
      await p.workflow(w.id, false);
    }
    const verifyClosed = async (): Promise<void> => {
      const closed = await poolWorkflows(p);
      assert(
        closed.length === state.workflows.length &&
          state.workflows.every((old) =>
            closed.some(
              (w) =>
                w.id === old.id &&
                w.path === old.path &&
                w.state === (old.state === 'active' ? 'disabled_manually' : old.state),
            ),
          ),
        'Workflow admission did not close',
      );
    };
    await verifyClosed();
    await poll(
      p,
      async () => {
        const active = (await Promise.all(state.workflows.map((w) => p.runs(w.id))))
          .flat()
          .filter((r) => !['completed'].includes(r.status));
        for (const run of active) {
          if (!state.runs.some((r) => r.id === run.id)) {
            state.runs.push(run);
            p.save(state);
            await p.cancel(run.id);
          }
        }
        return active;
      },
      (runs) => runs.length === 0,
    );
    await poll(
      p,
      () => p.runners(),
      (list) => guests.every((g) => list.some((r) => r.id === g.runnerId && !r.busy)),
    );
    assert(
      JSON.stringify((await p.instances()).map((i) => i.instanceId).sort()) ===
        JSON.stringify(instances.map((i) => i.instanceId).sort()),
      'Instance inventory changed during drain',
    );
    const current = await p.model();
    assert(
      current.etag === model.etag && functional(current) === functional(model),
      'Model changed during drain',
    );
    const registration = await p.registration();
    assert(
      Date.parse(registration.expires_at) - Date.now() > 45 * 60 * 1000,
      'Registration token lifetime too short',
    );
    const deadline = Date.parse(registration.expires_at) - 5 * 60 * 1000;
    const tokenValid = (): void =>
      assert(Date.now() < deadline, 'Registration deadline exceeded; do not replay rollout');
    const probe = async (id: string): Promise<Guest | null> => {
      try {
        return await p.guest(id);
      } catch (error) {
        if (error instanceof GuestNotReady) return null;
        throw error;
      }
    };
    state.stage = 'patch';
    p.save(state);
    const patchBase = await p.model();
    assert(
      patchBase.etag === current.etag && functional(patchBase) === functional(current),
      'Concurrent model operation immediately before PATCH',
    );
    await verifyClosed();
    tokenValid();
    await p.patch(
      patchBase,
      image,
      Buffer.from(cloudInit(desiredConfig, registration.token)).toString('base64'),
    );
    registration.token = '';
    tokenValid();
    const updated = await p.model();
    assert(
      functional(updated) === functional(model),
      'Unexpected functional model drift after narrow patch',
    );
    state.afterModelFingerprint = sha256(functional(updated));
    assert(
      updated.properties.virtualMachineProfile.storageProfile.imageReference.version ===
        image.version,
      'Target model image mismatch',
    );
    state.stage = 'rollout';
    p.save(state);
    if (model.properties.upgradePolicy.mode === 'Manual') {
      await p.upgrade(instances.map((i) => i.instanceId));
    }
    {
      let settled = 0;
      const settledInventory = await poll(
        p,
        () => p.instances(),
        (list) => {
          tokenValid();
          settled =
            list.length === instances.length &&
            list.every(
              (i) =>
                i.properties.provisioningState === 'Succeeded' && i.properties.latestModelApplied,
            )
              ? settled + 1
              : 0;
          return settled >= 3;
        },
      );
      const observed = await poll(
        p,
        () => Promise.all(instances.map((i) => probe(i.instanceId))),
        (list) => {
          tokenValid();
          return list.every((g) => g !== null && typeof g.runningVersion === 'string');
        },
      );
      const stillRequired = observed
        .filter((g): g is Guest => g !== null)
        .filter(
          (g) =>
            g.boot === guests.find((old) => old.id === g.id)!.boot ||
            !hasDesiredBootstrap(g) ||
            !settledInventory.some(
              (instance) => instance.instanceId === g.id && hasTargetImage(instance),
            ),
        )
        .map((g) => g.id);
      if (stillRequired.length) {
        const latest = await p.model();
        assert(
          latest.etag === updated.etag && latest.properties.provisioningState === 'Succeeded',
          'Concurrent model operation before reimage',
        );
        await p.reimage(stillRequired);
      }
    }
    state.stage = 'verification';
    p.save(state);
    await poll(
      p,
      async () => {
        const inventory = await p.instances();
        assert(
          inventory.length === instances.length &&
            inventory.every((i) => instances.some((old) => old.instanceId === i.instanceId)),
          'Instance inventory drift',
        );
        if (
          !inventory.every(
            (i) =>
              i.properties.latestModelApplied &&
              i.properties.provisioningState === 'Succeeded' &&
              hasTargetImage(i),
          )
        )
          return false;
        const fresh = await Promise.all(instances.map((i) => probe(i.instanceId)));
        const online = await p.runners();
        for (const g of fresh) {
          if (g === null) return false;
          validateGuest(g, repo, o.labels);
          if (
            g.config.GH_REPO !== `https://github.com/${repo}` ||
            !hasDesiredBootstrap(g) ||
            g.boot === guests.find((old) => old.id === g.id)!.boot ||
            !g.ready ||
            g.servicingScriptHash !== servicingContract.hash ||
            !servicingTimerUnits.every(
              (unit) =>
                g.servicingTimers?.[unit]?.enabled === true &&
                g.servicingTimers[unit]?.active === true,
            ) ||
            !g.policy ||
            !online.some(
              (r) =>
                r.id === g.runnerId &&
                r.name === g.name &&
                r.status === 'online' &&
                !r.busy &&
                r.labels.some((l) => l.name === o.labels),
            )
          )
            return false;
        }
        state.verified = fresh as Guest[];
        state.verifiedInstances = inventory.map((instance) => ({
          id: instance.instanceId,
          exactVersion: instance.properties.storageProfile.imageReference.exactVersion!,
        }));
        return true;
      },
      Boolean,
    );
    state.stage = 'verified';
    state.rotationFinishedAt = Date.now();
    p.save(state);
  } finally {
    await restore(p, state);
  }
  await rerunMissed(p, state);
  await p.reconcileChecks(state);
  state.stage = 'complete';
  p.save(state);
}

export async function restore(p: Providers, state: RecordState): Promise<void> {
  state.restoring = true;
  p.save(state);
  const failures: number[] = [];
  for (const id of [...state.paused]) {
    try {
      await p.workflow(id, true);
      await poll(
        p,
        () => p.workflows(),
        (list) => list.some((w) => w.id === id && w.state === 'active'),
        40,
      );
      state.paused = state.paused.filter((value) => value !== id);
      p.save(state);
    } catch {
      failures.push(id);
    }
  }
  state.restoring = false;
  p.save(state);
  if (failures.length)
    throw new Error('Workflow restoration incomplete; use --recover with the recovery record');
}
export async function rerunMissed(p: Providers, state: RecordState): Promise<void> {
  for (const run of state.runs) {
    if (state.reruns?.some((receipt) => receipt.id === run.id && receipt.state === 'submitting'))
      throw new Error('Uncertain CI rerun recorded; inspect run attempts before recovery');
    if (!state.rerun.includes(run.id)) {
      state.rerun.push(run.id);
      p.save(state);
      await p.rerun(run.id);
    }
  }
}
