import {
  mkdirSync,
  readFileSync,
  writeFileSync,
  renameSync,
  openSync,
  closeSync,
  unlinkSync,
} from 'node:fs';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { commandJson, NativeProviders } from './providers.js';
import { readArmToken } from './arm-auth.js';
import {
  remediate,
  restore,
  rerunMissed,
  targetId,
  type Options,
  type RecordState,
} from './remediation.js';

const help = `Runner VMSS maintenance (preview by default; Azure CLI and gh auth required)
npx --no-install nx run devcontainer:runner-reimage -- --vmss NAME --subscription UUID --resource-group GROUP
  --repo OWNER/REPO --repo-id ID --labels LABEL --kernel-flavor FLAVOR
  --minimum-kernel-package-version VERSION [--image-version VERSION] [--execute]
  [--arm-token-stdin] reads one AzureCloud ARM JWT only from stdin (35+ minutes remaining).
Recovery (restores workflows only, never replays Azure mutations):
  same target/identity/policy options --recover .logs/runner-maintenance/NAME.json
`;

export async function main(args: string[]): Promise<void> {
  if (process.env.NODE_DEBUG || process.env.NODE_DEBUG_NATIVE)
    throw new Error('Disable Node debug tracing before authenticated maintenance');
  const { values } = parseArgs({
    args,
    options: {
      vmss: { type: 'string' },
      subscription: { type: 'string' },
      'resource-group': { type: 'string' },
      repo: { type: 'string' },
      'repo-id': { type: 'string' },
      labels: { type: 'string' },
      'kernel-flavor': { type: 'string' },
      'minimum-kernel-package-version': { type: 'string' },
      'image-version': { type: 'string' },
      execute: { type: 'boolean', default: false },
      recover: { type: 'string' },
      help: { type: 'boolean' },
      'arm-token-stdin': { type: 'boolean', default: false },
    },
  });
  if (values.help) {
    console.log(help);
    return;
  }
  const required = [
    'vmss',
    'subscription',
    'resource-group',
    'repo',
    'repo-id',
    'labels',
    'kernel-flavor',
    'minimum-kernel-package-version',
  ] as const;
  if (required.some((key) => !values[key])) throw new Error(help);
  const options: Options = {
    vmss: values.vmss!,
    subscription: values.subscription!,
    resourceGroup: values['resource-group']!,
    repo: values.repo!,
    repoId: Number(values['repo-id']),
    labels: values.labels!,
    flavor: values['kernel-flavor']!,
    minimum: values['minimum-kernel-package-version']!,
    execute: values.execute,
    ...(values['image-version'] ? { imageVersion: values['image-version'] } : {}),
  };
  if (
    !/^[A-Za-z0-9_-]+$/.test(options.vmss) ||
    !/^[A-Za-z0-9_.()-]+$/.test(options.resourceGroup) ||
    !/^[0-9a-f-]{36}$/i.test(options.subscription) ||
    !/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(options.repo)
  )
    throw new Error('Invalid explicit resource/repository selection');
  if (values.recover && options.execute) throw new Error('Recovery cannot execute a new rollout');
  const stdinCredential = values['arm-token-stdin'] ? await readArmToken() : undefined;
  const directory = resolve('.logs/runner-maintenance');
  const path = values.recover
    ? resolve(values.recover)
    : resolve(directory, `${options.vmss}.json`);
  let state: RecordState = {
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
  const save = (record: RecordState): void => {
    if (!options.execute && !values.recover) return;
    writeFileSync(`${path}.next`, JSON.stringify(record, null, 2) + '\n', { mode: 0o600 });
    renameSync(`${path}.next`, path);
  };
  let lock: number | undefined;
  if (options.execute || values.recover) {
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    if (values.recover) {
      state = JSON.parse(readFileSync(path, 'utf8')) as RecordState;
      if (
        state.target.toLowerCase() !== targetId(options).toLowerCase() ||
        state.repoId !== options.repoId
      )
        throw new Error('Recovery target/identity mismatch');
    } else {
      try {
        const previous = JSON.parse(readFileSync(path, 'utf8')) as RecordState;
        if (previous.stage !== 'complete')
          throw new Error('Unsettled recovery record; use --recover, never replay');
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      }
    }
    try {
      lock = openSync(`${path}.lock`, 'wx', 0o600);
    } catch {
      throw new Error('Maintenance lock exists; inspect its owner before removing it');
    }
    writeFileSync(lock, String(process.pid));
  }
  let interrupted = false;
  const provider = new NativeProviders(
    options,
    state,
    save,
    fetch,
    commandJson,
    () => interrupted,
    stdinCredential,
  );
  const interrupt = (): void => {
    interrupted = true;
  };
  process.on('SIGINT', interrupt);
  process.on('SIGTERM', interrupt);
  const guarded = new Proxy(provider, {
    get(target, key) {
      const value = Reflect.get(target, key) as unknown;
      if (typeof value !== 'function') return value;
      return (...input: unknown[]) => {
        if (
          interrupted &&
          !['workflows', 'sleep', 'save'].includes(String(key)) &&
          !(key === 'workflow' && input[1] === true)
        )
          throw new Error('Interrupted; pending mutations must not be replayed');
        return (value as (...input: unknown[]) => unknown).apply(target, input);
      };
    },
  });
  try {
    if (values.recover) {
      const repository = await provider.repo(options.repo);
      if (repository.id !== options.repoId || state.repo !== repository.full_name)
        throw new Error('Recovery canonical repository mismatch');
      const workflows = await provider.workflows();
      if (
        !Array.isArray(state.paused) ||
        !state.paused.every(
          (id) =>
            state.workflows.some((w) => w.id === id && w.state === 'active') &&
            workflows.some(
              (w) =>
                w.id === id &&
                [
                  '.github/workflows/gci.yaml',
                  '.github/workflows/devcontainer-image.yaml',
                ].includes(w.path),
            ),
        )
      )
        throw new Error('Recovery workflow identity mismatch');
      await restore(provider, state);
      if (state.stage === 'verified' || state.stage === 'complete') {
        await rerunMissed(provider, state);
        await provider.reconcileChecks(state);
      }
      console.log(
        'Workflow states restored. Inspect operation receipts before any new maintenance.',
      );
    } else {
      await remediate(options, guarded, state);
      console.log(
        JSON.stringify(
          {
            stage: state.stage,
            target: state.target,
            repo: state.repo,
            image: state.image,
            runnerVersion: state.runnerVersion,
            instances: state.before.map((g) => g.id),
            verified: state.verified.map((g) => ({
              id: g.id,
              boot: g.boot,
              kernel: g.kernel,
              packageVersion: g.packageVersion,
              runningVersion: g.runningVersion,
            })),
          },
          null,
          2,
        ),
      );
    }
  } catch (error) {
    const detail = error instanceof Error ? error.message : 'Failure details suppressed';
    throw new Error(
      `Runner maintenance failed at ${state.stage}: ${detail}${options.execute ? `. Inspect ${path}; --recover restores workflows but never replays Azure mutations.` : ''}`,
    );
  } finally {
    process.off('SIGINT', interrupt);
    process.off('SIGTERM', interrupt);
    if (lock !== undefined) {
      closeSync(lock);
      unlinkSync(`${path}.lock`);
    }
  }
}
if (process.argv[1] && resolve(process.argv[1]) === new URL(import.meta.url).pathname) {
  main(process.argv.slice(2)).catch((error) => {
    console.error(
      error instanceof Error ? error.message : 'Maintenance failed (details suppressed)',
    );
    process.exitCode = 1;
  });
}
