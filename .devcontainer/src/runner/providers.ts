import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { GuestNotReady, guestScript, runnerVersionSupported, type Guest } from './bootstrap.js';
import { rotationBudgetMs, requireRotationLifetime, type ArmCredential } from './arm-auth.js';
import {
  targetId,
  platformWorkflowPaths,
  type Image,
  type Instance,
  type Model,
  type Options,
  type Providers,
  type RecordState,
  type Run,
  type Runner,
  type Workflow,
} from './remediation.js';

type Json = Record<string, unknown>;
const arm = 'https://management.azure.com';
const version = '2025-04-01';
const authScheme = 'Bearer';
const statuses = new Set(['Succeeded', 'Failed', 'Canceled', 'Cancelled']);

export function selectRunnerVersion(downloads: unknown): string {
  if (!Array.isArray(downloads) || downloads.length > 100)
    throw new Error('Invalid repository runner downloads metadata (content suppressed)');
  const versions: string[] = [];
  for (const entry of downloads) {
    if (!entry || entry.os !== 'linux' || entry.architecture !== 'x64') continue;
    const match = /^actions-runner-linux-x64-(2\.[0-9]+\.[0-9]+)\.tar\.gz$/.exec(
      typeof entry.filename === 'string' ? entry.filename : '',
    );
    if (
      !match ||
      !runnerVersionSupported(match[1]!) ||
      entry.download_url !==
        `https://github.com/actions/runner/releases/download/v${match[1]}/${entry.filename}`
    )
      throw new Error('Invalid supported runner release provenance (content suppressed)');
    versions.push(match[1]!);
  }
  if (!versions.length) throw new Error('No supported linux-x64 runner download');
  return versions.sort((a, b) => {
    const left = a.split('.').map(Number),
      right = b.split('.').map(Number);
    return right[1]! - left[1]! || right[2]! - left[2]!;
  })[0]!;
}

export function commandJson(command: string, args: string[], input?: unknown): Json {
  const result = spawnSync(command, args, {
    encoding: 'utf8',
    input: input === undefined ? undefined : JSON.stringify(input),
    env: { ...process.env, GH_DEBUG: '', AZURE_CORE_LOG_LEVEL: 'error' },
    timeout: 60_000,
    maxBuffer: 16 * 1024 * 1024,
  });
  if (result.error || result.status !== 0)
    throw new Error(`${command} authentication/API call failed (output suppressed)`);
  try {
    return result.stdout.trim() ? (JSON.parse(result.stdout) as Json) : {};
  } catch {
    throw new Error(`${command} returned invalid JSON (output suppressed)`);
  }
}
export class NativeProviders implements Providers {
  private canonical: string;
  private token = '';
  private expires = 0;
  constructor(
    private readonly options: Options,
    private readonly state: RecordState,
    readonly save: (state: RecordState) => void,
    private readonly request: typeof fetch = fetch,
    private readonly cli: typeof commandJson = commandJson,
    private readonly interrupted: () => boolean = () => false,
    private readonly stdinCredential?: ArmCredential,
  ) {
    this.canonical = options.repo;
  }
  sleep(): Promise<void> {
    if (!this.state.restoring) this.checkDeadline();
    const remaining =
      this.state.rotationDeadline && !this.state.restoring && !this.state.rotationFinishedAt
        ? this.state.rotationDeadline - Date.now()
        : 15_000;
    return new Promise((resolve) => setTimeout(resolve, Math.min(15_000, Math.max(1, remaining))));
  }
  private checkDeadline(): void {
    if (
      this.state.rotationDeadline &&
      !this.state.rotationFinishedAt &&
      Date.now() >= this.state.rotationDeadline
    )
      throw new Error(
        'Bounded rotation deadline exceeded; restore workflows and inspect receipts, never replay',
      );
  }
  async beginRotation(): Promise<void> {
    if (this.stdinCredential) requireRotationLifetime(this.stdinCredential);
    this.state.rotationDeadline = Date.now() + rotationBudgetMs;
    delete this.state.rotationFinishedAt;
    this.save(this.state);
  }
  private async gh(path: string, method = 'GET', body?: unknown): Promise<Json> {
    if (method !== 'GET' && !path.endsWith('/enable')) this.checkDeadline();
    const args = ['api', '--method', method, '-H', 'Accept: application/vnd.github+json', path];
    if (body !== undefined) args.push('--input', '-');
    return this.cli('gh', args, body);
  }
  private async pages<T>(path: string, key: string): Promise<T[]> {
    const items: T[] = [];
    for (let page = 1; page <= 100; page++) {
      const response = await this.gh(
        `${path}${path.includes('?') ? '&' : '?'}per_page=100&page=${page}`,
      );
      const values = response[key] as T[];
      if (!Array.isArray(values)) throw new Error('Unexpected GitHub pagination contract');
      items.push(...values);
      if (values.length < 100) return items;
    }
    throw new Error('GitHub inventory exceeds bounded pagination');
  }
  async repo(
    slug: string,
  ): Promise<{ id: number; full_name: string; permissions: { admin?: boolean } }> {
    const repo = (await this.gh(`repos/${slug}`)) as unknown as {
      id: number;
      full_name: string;
      permissions: { admin?: boolean };
    };
    if (!/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(repo.full_name))
      throw new Error('Invalid canonical repository');
    this.canonical = repo.full_name;
    return repo;
  }
  private base(): string {
    return `${arm}${targetId(this.options)}`;
  }
  private async http(
    url: string,
    method = 'GET',
    body?: unknown,
    etag?: string,
    requestId?: string,
  ): Promise<Response> {
    this.checkDeadline();
    const parsed = new URL(url);
    if (parsed.origin !== arm) throw new Error('Rejected non-ARM receipt URL');
    if (this.expires < Date.now() + 300_000) {
      if (this.stdinCredential) {
        this.token = this.stdinCredential.token;
        this.expires = this.stdinCredential.expiresAt;
      } else {
        const auth = this.cli('az', [
          'account',
          'get-access-token',
          '--subscription',
          this.options.subscription,
          '--resource',
          `${arm}/`,
          '--output',
          'json',
        ]);
        if (
          auth.subscription &&
          String(auth.subscription).toLowerCase() !== this.options.subscription.toLowerCase()
        )
          throw new Error('Azure credential subscription mismatch');
        this.token = String(auth.accessToken ?? '');
        this.expires = Number(auth.expires_on) * 1000;
      }
      if (!this.token || !Number.isFinite(this.expires) || this.expires < Date.now() + 300_000)
        throw new Error('Azure CLI token contract/lifetime mismatch');
    }
    const headers: Record<string, string> = {
      Authorization: `${authScheme} ${this.token}`,
      'Content-Type': 'application/json',
    };
    if (etag) headers['If-Match'] = etag;
    if (requestId) headers['x-ms-client-request-id'] = requestId;
    try {
      const remaining = this.state.rotationDeadline
        ? this.state.rotationDeadline - Date.now()
        : 60_000;
      if (remaining <= 0) throw new Error();
      return await this.request(url, {
        method,
        headers,
        signal: AbortSignal.timeout(Math.min(60_000, remaining)),
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
    } catch {
      throw new Error(
        'ARM transport outcome uncertain; inspect saved request ID, never replay the mutation',
      );
    }
  }
  private async get(url: string): Promise<Json> {
    const response = await this.http(url);
    if (!response.ok) throw new Error(`ARM read failed: HTTP ${response.status} (body suppressed)`);
    const text = await response.text();
    if (!text.trim()) return {};
    try {
      return JSON.parse(text) as Json;
    } catch {
      throw new Error('ARM read returned invalid JSON (body suppressed)');
    }
  }
  private resource(suffix = ''): string {
    return `${this.base()}${suffix}?api-version=${version}`;
  }
  async model(): Promise<Model> {
    const response = await this.http(this.resource());
    if (!response.ok) throw new Error(`ARM model read failed: HTTP ${response.status}`);
    let model: Model;
    try {
      model = (await response.json()) as Model;
    } catch {
      throw new Error('ARM model returned invalid JSON (body suppressed)');
    }
    const etag = model.etag ?? response.headers.get('etag');
    if (etag) model.etag = etag;
    return model;
  }
  async authorize(model: Model): Promise<void> {
    const response = await this.get(
      `${this.base()}/providers/Microsoft.Authorization/permissions?api-version=2022-04-01`,
    );
    const permissions = response.value as {
      actions: string[];
      notActions: string[];
      condition?: string;
    }[];
    const wanted = [
      'Microsoft.Compute/virtualMachineScaleSets/write',
      'Microsoft.Compute/virtualMachineScaleSets/reimage/action',
    ];
    if (model.properties.upgradePolicy.mode === 'Manual')
      wanted.push('Microsoft.Compute/virtualMachineScaleSets/manualupgrade/action');
    const matches = (pattern: string, action: string): boolean =>
      new RegExp(
        '^' + pattern.replace(/[.+?^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*') + '$',
        'i',
      ).test(action);
    if (
      !Array.isArray(permissions) ||
      !wanted.every((action) =>
        permissions.some(
          (p) =>
            !p.condition &&
            p.actions.some((pattern) => matches(pattern, action)) &&
            !(p.notActions ?? []).some((pattern) => matches(pattern, action)),
        ),
      )
    )
      throw new Error('Azure identity lacks unconditional maintenance permissions');
  }
  async instances(): Promise<Instance[]> {
    let url: string | undefined = this.resource('/virtualMachines');
    const values: Instance[] = [];
    for (let page = 0; url && page < 100; page++) {
      const result = await this.get(url);
      values.push(...(result.value as Instance[]));
      url = result.nextLink as string | undefined;
    }
    if (url) throw new Error('Azure inventory exceeds bounded pagination');
    return values;
  }
  async image(model: Model, selected?: string): Promise<Image> {
    const old = model.properties.virtualMachineProfile.storageProfile.imageReference;
    const path = `${arm}/subscriptions/${this.options.subscription}/providers/Microsoft.Compute/locations/${encodeURIComponent(model.location)}/publishers/${encodeURIComponent(old.publisher)}/artifacttypes/vmimage/offers/${encodeURIComponent(old.offer)}/skus/${encodeURIComponent(old.sku)}/versions`;
    if (!selected) {
      const response = await this.get(`${path}?api-version=${version}`);
      const names = (response as unknown as { name: string }[])
        .map((i) => i.name)
        .filter((n) => /^\d+(\.\d+)+$/.test(n));
      names.sort((a, b) => {
        const aa = a.split('.').map(BigInt),
          bb = b.split('.').map(BigInt);
        for (let i = 0; i < Math.max(aa.length, bb.length); i++) {
          const delta = (aa[i] ?? 0n) - (bb[i] ?? 0n);
          if (delta !== 0n) return delta < 0n ? -1 : 1;
        }
        return 0;
      });
      selected = names.at(-1);
    }
    if (!selected || !/^\d+(\.\d+)+$/.test(selected))
      throw new Error('Explicit regional image version unavailable');
    const detail = (await this.get(`${path}/${selected}?api-version=${version}`)) as {
      properties: { architecture: string; hyperVGeneration: string };
    };
    if (detail.properties.architecture !== 'x64' || detail.properties.hyperVGeneration !== 'V2')
      throw new Error('Image is not x64/Gen2');
    return { ...old, version: selected };
  }
  private async mutate(url: string, method: string, body: unknown, etag?: string): Promise<Json> {
    this.checkDeadline();
    const operation: RecordState['operations'][number] = {
      requestId: randomUUID(),
      method,
      url,
      state: 'submitting',
    };
    this.state.operations.push(operation);
    this.save(this.state);
    const response = await this.http(url, method, body, etag, operation.requestId);
    const receipt =
      response.headers.get('azure-asyncoperation') ?? response.headers.get('location');
    if (receipt) operation.receipt = receipt;
    operation.state = `HTTP ${response.status}`;
    this.save(this.state);
    if (!response.ok)
      throw new Error(`ARM mutation rejected: HTTP ${response.status} (body suppressed)`);
    if (response.status === 202 && !receipt)
      throw new Error('Missing ARM operation receipt; do not replay');
    let result: Json = {};
    if (response.status !== 204) {
      const text = await response.text();
      if (text) {
        try {
          result = JSON.parse(text) as Json;
        } catch {
          throw new Error('Invalid ARM response; do not replay');
        }
      }
    }
    if (receipt) {
      const finalLocation = response.headers.get('location');
      let complete = false;
      for (let attempt = 0; attempt < 180; attempt++) {
        if (this.interrupted())
          throw new Error('Interrupted with saved ARM receipt; do not replay');
        const status = await this.get(receipt);
        const terminal = String(
          status.status ?? (status.properties as Json | undefined)?.provisioningState ?? '',
        );
        if (statuses.has(terminal)) {
          operation.state = terminal;
          this.save(this.state);
          if (terminal !== 'Succeeded') throw new Error(`ARM operation ${terminal}`);
          result = status;
          complete = true;
          break;
        }
        if (Array.isArray(status.value)) {
          const entries = status.value as { code?: string; level?: string }[];
          if (
            entries.some(
              (entry) =>
                entry.level === 'Error' || /\/(failed|canceled|cancelled)$/i.test(entry.code ?? ''),
            )
          ) {
            operation.state = 'Failed';
            this.save(this.state);
            throw new Error('ARM guest operation failed (output suppressed)');
          }
          if (entries.length && entries.every((entry) => /\/succeeded$/i.test(entry.code ?? ''))) {
            result = status;
            complete = true;
            operation.state = 'Succeeded';
            this.save(this.state);
            break;
          }
        }
        await this.sleep();
      }
      if (!complete) throw new Error('ARM receipt polling deadline exceeded; do not replay');
      if (finalLocation && finalLocation !== receipt) result = await this.get(finalLocation);
    } else {
      operation.state = 'Succeeded';
      this.save(this.state);
    }
    return result;
  }
  async guest(id: string): Promise<Guest> {
    if (!/^\d+$/.test(id)) throw new Error('Invalid Azure instance ID');
    const result = await this.mutate(this.resource(`/virtualMachines/${id}/runCommand`), 'POST', {
      commandId: 'RunShellScript',
      script: [guestScript(this.options.flavor, this.options.minimum)],
    });
    const messages = result.value as { code: string; message: string }[] | undefined;
    const output = Array.isArray(messages)
      ? messages
          .filter((m) => /\/(StdOut|ProvisioningState)\/succeeded$/i.test('/' + m.code))
          .map((m) => {
            if (m.message.includes('[stdout]'))
              return m.message.split('[stdout]')[1]!.split('[stderr]')[0]!;
            return m.message;
          })
          .join('\n')
      : '';
    const line = output
      .split('\n')
      .map((value) => value.trim())
      .find((value) => value.startsWith('{'));
    if (!line)
      throw new GuestNotReady(
        `Guest ${id} read-only bootstrap probe not ready (output suppressed)`,
      );
    let frame: Guest & { probeError?: string };
    try {
      frame = JSON.parse(line) as Guest & { probeError?: string };
    } catch {
      throw new Error(`Guest ${id} returned invalid evidence (output suppressed)`);
    }
    if (frame.probeError === 'runner_metadata_missing') {
      throw new GuestNotReady(`Guest ${id} runner metadata is not ready`);
    }
    if (frame.probeError === 'servicing_script_unreadable') {
      throw new Error(`Guest ${id} servicing script is unreadable (content suppressed)`);
    }
    if (frame.probeError === 'servicing_script_unsupported') {
      throw new Error(
        `Guest ${id} servicing script has unsupported type or size (content suppressed)`,
      );
    }
    if (frame.probeError) {
      throw new Error(`Guest ${id} has invalid runner metadata (content suppressed)`);
    }
    return { ...frame, id };
  }
  async workflows(): Promise<Workflow[]> {
    return this.pages(`repos/${this.canonical}/actions/workflows`, 'workflows');
  }
  async supportedRunnerVersion(): Promise<string> {
    return selectRunnerVersion(await this.gh(`repos/${this.canonical}/actions/runners/downloads`));
  }
  async verifyPlatformWorkflows(workflows: Workflow[]): Promise<void> {
    if (!workflows.every((w) => platformWorkflowPaths.includes(w.path)))
      throw new Error('Unrecognized platform workflow');
    const selected = (await this.runners()).filter((runner) =>
      runner.labels.some((label) => label.name.toLowerCase() === this.options.labels.toLowerCase()),
    );
    if (!selected.length) throw new Error('Cannot identify selected pool for platform job checks');
    for (const workflow of workflows) {
      for (const run of await this.runs(workflow.id)) {
        const jobs = await this.pages<{
          status: string;
          labels?: unknown;
          runner_id?: number;
        }>(`repos/${this.canonical}/actions/runs/${run.id}/jobs`, 'jobs');
        const active = jobs.filter((job) => job.status !== 'completed');
        if (!active.length) throw new Error('Platform run has no readable active job labels');
        for (const job of active) {
          if (
            !Array.isArray(job.labels) ||
            !job.labels.length ||
            !job.labels.every(
              (label): label is string => typeof label === 'string' && !!label.trim(),
            )
          )
            throw new Error('Platform job requested labels are unreadable');
          const labels = job.labels.map((label) => label.trim().toLowerCase());
          if (
            labels.includes('self-hosted') ||
            labels.includes(this.options.labels.toLowerCase()) ||
            selected.some(
              (runner) =>
                runner.id === job.runner_id ||
                labels.every((label) =>
                  runner.labels.some((actual) => actual.name.toLowerCase() === label),
                ),
            )
          )
            throw new Error('Platform job may consume the selected runner pool');
        }
      }
    }
  }
  async runs(id: number): Promise<Run[]> {
    return this.pages<Run>(
      `repos/${this.canonical}/actions/workflows/${id}/runs?status=queued`,
      'workflow_runs',
    ).then(async (queued) => [
      ...queued,
      ...(await this.pages<Run>(
        `repos/${this.canonical}/actions/workflows/${id}/runs?status=in_progress`,
        'workflow_runs',
      )),
      ...(await this.pages<Run>(
        `repos/${this.canonical}/actions/workflows/${id}/runs?status=waiting`,
        'workflow_runs',
      )),
      ...(await this.pages<Run>(
        `repos/${this.canonical}/actions/workflows/${id}/runs?status=pending`,
        'workflow_runs',
      )),
    ]);
  }
  async runners(): Promise<Runner[]> {
    return this.pages(`repos/${this.canonical}/actions/runners`, 'runners');
  }
  async workflow(id: number, enable: boolean): Promise<void> {
    await this.gh(
      `repos/${this.canonical}/actions/workflows/${id}/${enable ? 'enable' : 'disable'}`,
      'PUT',
    );
  }
  async cancel(id: number): Promise<void> {
    await this.gh(`repos/${this.canonical}/actions/runs/${id}/cancel`, 'POST');
  }
  async rerun(id: number): Promise<void> {
    const path = `repos/${this.canonical}/actions/runs/${id}`;
    const before = await this.gh(path);
    if (!Number.isSafeInteger(before.run_attempt) || before.status !== 'completed')
      throw new Error('CI run is not settled for rerun');
    const receipt: { id: number; before: number; after?: number; state: string } = {
      id,
      before: Number(before.run_attempt),
      state: 'submitting',
    };
    this.state.reruns ??= [];
    this.state.reruns.push(receipt);
    this.save(this.state);
    if (this.interrupted())
      throw new Error('Interrupted before CI rerun; inspect recorded attempt');
    await this.gh(`${path}/rerun`, 'POST');
    for (let attempt = 0; attempt < 40; attempt++) {
      const observed = await this.gh(path);
      if (Number(observed.run_attempt) > receipt.before) {
        receipt.after = Number(observed.run_attempt);
        receipt.state = 'submitted';
        this.save(this.state);
        return;
      }
      await this.sleep();
    }
    throw new Error('CI rerun receipt deadline exceeded; do not replay');
  }
  async registration(): Promise<{ token: string; expires_at: string }> {
    return (await this.gh(
      `repos/${this.canonical}/actions/runners/registration-token`,
      'POST',
    )) as unknown as { token: string; expires_at: string };
  }
  async patch(model: Model, image: Image, data: string): Promise<void> {
    await this.mutate(
      this.resource(),
      'PATCH',
      {
        properties: {
          virtualMachineProfile: {
            storageProfile: { imageReference: { ...image } },
            osProfile: { customData: data },
          },
        },
      },
      model.etag,
    );
  }
  async reimage(ids: string[]): Promise<void> {
    await this.mutate(this.resource('/reimage'), 'POST', { instanceIds: ids });
  }
  async upgrade(ids: string[]): Promise<void> {
    await this.mutate(this.resource('/manualupgrade'), 'POST', { instanceIds: ids });
  }
  async reconcileChecks(state: RecordState): Promise<void> {
    const active = (path: string) =>
      state.workflows.find((w) => w.path === path && w.state === 'active');
    const workflow = active('.github/workflows/gci.yaml');
    const bench = active('.github/workflows/ivm-bench.yaml');
    if ((!workflow && !bench) || !state.startedAt) return;
    type Pull = {
      number: number;
      draft: boolean;
      base: { ref: string };
      head: { sha: string; ref: string; repo: { id: number } | null };
    };
    const pulls: Pull[] = [];
    for (let page = 1; page <= 100; page++) {
      const values = (await this.gh(
        `repos/${this.canonical}/pulls?state=open&per_page=100&page=${page}`,
      )) as unknown as Pull[];
      pulls.push(...values);
      if (values.length < 100) break;
      if (page === 100) throw new Error('PR inventory exceeds bounded pagination');
    }
    if (bench) {
      // ivm-bench measures only on PR events (its dispatch runs retention), so the operator reopens these PRs.
      // It measures only ready same-repository PRs into main; a run counts only if the workflow named it measuring.
      state.unbenchmarked = [];
      const measurable = (p: Pull) =>
        p.head.repo?.id === state.repoId && !p.draft && p.base.ref === 'main';
      for (const pull of pulls.filter(measurable)) {
        const runs = await this.pages<{
          event: string;
          head_branch: string;
          display_title: string;
        }>(
          `repos/${this.canonical}/actions/workflows/${bench.id}/runs?head_sha=${pull.head.sha}`,
          'workflow_runs',
        );
        const measured = runs.some(
          (run) =>
            run.event === 'pull_request' &&
            run.head_branch === pull.head.ref &&
            run.display_title.startsWith('ivm-bench: measuring '),
        );
        if (!measured)
          state.unbenchmarked.push({ number: pull.number, sha: pull.head.sha, ref: pull.head.ref });
      }
      this.save(state);
    }
    if (!workflow) return;
    state.missed ??= [];
    for (const pull of pulls) {
      const runs = await this.pages<{ id: number; head_sha: string; created_at: string }>(
        `repos/${this.canonical}/actions/workflows/${workflow.id}/runs?head_sha=${pull.head.sha}`,
        'workflow_runs',
      );
      if (runs.length) continue;
      let check = state.missed.find((c) => c.number === pull.number && c.sha === pull.head.sha);
      if (!check) {
        check = { number: pull.number, sha: pull.head.sha, ref: pull.head.ref, state: 'missing' };
        state.missed.push(check);
        this.save(state);
      }
      if (pull.head.repo?.id !== state.repoId)
        throw new Error('Missed fork PR check recorded; source-repository event is required');
      if (check.state !== 'missing')
        throw new Error(
          'Uncertain workflow dispatch recorded; inspect run inventory, never redispatch blindly',
        );
      check.state = 'dispatching';
      this.save(state);
      if (this.interrupted())
        throw new Error('Interrupted before workflow dispatch; inspect recorded attempt');
      await this.gh(`repos/${this.canonical}/actions/workflows/${workflow.id}/dispatches`, 'POST', {
        ref: pull.head.ref,
      });
      let found = false;
      for (let attempt = 0; attempt < 40; attempt++) {
        const observed = await this.pages<{
          id: number;
          head_sha: string;
          event: string;
          created_at: string;
        }>(
          `repos/${this.canonical}/actions/workflows/${workflow.id}/runs?head_sha=${pull.head.sha}`,
          'workflow_runs',
        );
        const run = observed.find(
          (r) =>
            r.event === 'workflow_dispatch' &&
            Date.parse(r.created_at) >= Date.parse(state.startedAt!),
        );
        if (run) {
          check.runId = run.id;
          check.state = 'submitted';
          this.save(state);
          found = true;
          break;
        }
        await this.sleep();
      }
      if (!found)
        throw new Error('Missing-check dispatch receipt deadline exceeded; do not redispatch');
    }
  }
}
