import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { parseArmToken, readArmToken, rotationBudgetMs, credentialMarginMs } from './arm-auth.js';
import { NativeProviders } from './providers.js';
import type { Options, RecordState } from './remediation.js';

const now = Date.now();
const tenant = '00000000-0000-0000-0000-000000000000';
function jwt(changes: Record<string, unknown> = {}): string {
  return [
    Buffer.from(JSON.stringify({ alg: 'RS256' })).toString('base64url'),
    Buffer.from(
      JSON.stringify({
        aud: 'https://management.azure.com/',
        iss: `https://sts.windows.net/${tenant}/`,
        tid: tenant,
        nbf: Math.floor(now / 1000) - 1,
        exp: Math.floor(now / 1000) + 3600,
        ...changes,
      }),
    ).toString('base64url'),
    'synthetic-signature',
  ].join('.');
}
test('stdin source consumes one bounded raw ARM token and keeps it in memory', async () => {
  const token = jwt();
  const source = Readable.from([token.slice(0, 15), token.slice(15) + '\n']);
  assert.equal((await readArmToken(source)).token, token);
  assert.equal(source.readableEnded, true);
});
test('standard AzureCloud ARM audiences work with and without trailing slash', () => {
  for (const aud of [
    'https://management.azure.com',
    'https://management.azure.com/',
    'https://management.core.windows.net',
    'https://management.core.windows.net/',
  ]) {
    const token = jwt({ aud });
    assert.equal(parseArmToken(token, now).token, token);
    assert.throws(
      () => parseArmToken(jwt({ aud, iss: 'https://untrusted.invalid/' }), now),
      /suppressed/,
    );
  }
});
test('wrong scope, malformed JWT, future validity and insufficient rotation lifetime are redacted', () => {
  for (const token of [
    jwt({ aud: 'https://graph.microsoft.com/' }),
    jwt({ exp: Math.floor((now + rotationBudgetMs + credentialMarginMs - 1000) / 1000) }),
    jwt({ nbf: Math.floor(now / 1000) + 120 }),
    'invalid-sensitive-input',
  ]) {
    assert.throws(
      () => parseArmToken(token, now),
      (error: unknown) => {
        assert.ok(error instanceof Error);
        assert.ok(!error.message.includes(token));
        return /content suppressed/.test(error.message);
      },
    );
  }
});
test('oversized or failing stdin never reflects its contents', async () => {
  await assert.rejects(readArmToken(Readable.from(['s'.repeat(20_000)])), /content suppressed/);
  const source = new Readable({
    read() {
      this.destroy(new Error('sensitive-stream-diagnostic'));
    },
  });
  await assert.rejects(
    readArmToken(source),
    (error: unknown) =>
      error instanceof Error && !error.message.includes('sensitive-stream-diagnostic'),
  );
});

const options: Options = {
  vmss: 'fixture',
  subscription: tenant,
  resourceGroup: 'fixture',
  repo: 'fixture/repository',
  repoId: 123,
  labels: 'fixture',
  flavor: 'azure',
  minimum: '6.0.0-1',
  execute: true,
};
const makeState = (): RecordState => ({
  target: 'fixture',
  repo: options.repo,
  repoId: 123,
  stage: 'admission',
  workflows: [],
  paused: [],
  runs: [],
  operations: [],
  before: [],
  verified: [],
  rerun: [],
});
test('stdin auth bypasses az only, sends ARM headers only, and never persists the token', async () => {
  const state = makeState(),
    token = jwt(),
    snapshots: string[] = [];
  let requests = 0;
  const request: typeof fetch = async (_url, init) => {
    requests++;
    assert.equal((init!.headers as Record<string, string>).Authorization, `Bearer ${token}`);
    assert.ok(!String(init?.body).includes(token));
    return Response.json({ id: 'fixture' });
  };
  const cli = (): Record<string, unknown> => {
    throw new Error('az must not run for explicit stdin source');
  };
  const provider = new NativeProviders(
    options,
    state,
    (s) => snapshots.push(JSON.stringify(s)),
    request,
    cli,
    () => false,
    parseArmToken(token, now),
  );
  await provider.beginRotation();
  await provider.model();
  assert.equal(requests, 1);
  assert.ok(snapshots.every((value) => !value.includes(token)));
});
test('rotation lifetime is rechecked immediately before admission; expired budget never submits mutation', async () => {
  const state = makeState();
  const credential = parseArmToken(jwt(), now);
  credential.expiresAt = Date.now() + rotationBudgetMs;
  let submitted = 0;
  const provider = new NativeProviders(
    options,
    state,
    () => {},
    async () => {
      submitted++;
      return Response.json({});
    },
    () => ({}),
    () => false,
    credential,
  );
  await assert.rejects(provider.beginRotation(), /30-minute rotation/);
  assert.equal(submitted, 0);
  state.rotationDeadline = Date.now() - 1;
  await assert.rejects(provider.reimage(['0']), /rotation deadline/);
  assert.equal(submitted, 0);
  assert.deepEqual(state.operations, []);
});
