import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { hardened } from './bootstrap.js';

const rootMount = '1 0 8:1 / / rw - ext4 /dev/fixture rw\n';
const mountEntry = (path: string, id = 2): string =>
  `${id} 1 8:1 /bind-source ${path.replaceAll('\\', '\\134').replaceAll(' ', '\\040')} rw - ext4 /dev/fixture rw\n`;
const quote = (value: string): string => "'" + value.replaceAll("'", "'\\''") + "'";
function generatedHook(name: string): string {
  const redirect = name === 'common' ? '>>' : '>';
  const marker = `cat ${redirect} "$HOOK_DIR/${name}.sh" <<'EOF'\n`;
  assert.ok(hardened.includes(marker));
  return hardened.split(marker)[1]!.split('\nEOF')[0]! + '\n';
}
function fixture(mountinfo?: (workspace: string, work: string) => string | null) {
  const root = join(process.cwd(), '.nx', 'test-work', `cleanup-${randomUUID()}`);
  const work = join(root, 'work');
  const parent = join(work, 'repo');
  const workspace = join(parent, 'workspace with spaces');
  const bin = join(root, 'bin');
  const source = join(root, 'bind-source');
  const calls = join(root, 'calls');
  const common = join(root, 'common.sh');
  for (const dir of [workspace, bin, source]) mkdirSync(dir, { recursive: true });
  mkdirSync(join(source, 'workspace with spaces'));
  writeFileSync(calls, '');
  writeFileSync(join(source, 'sentinel'), 'fixture');
  let commonBody = generatedHook('common');
  if (mountinfo) {
    const file = join(root, 'mountinfo');
    const contents = mountinfo(workspace, work);
    if (contents !== null) writeFileSync(file, contents);
    commonBody = commonBody.replace("'/proc/self/mountinfo'", JSON.stringify(file));
  }
  writeFileSync(common, `WORK_DIR=${quote(work)}\n${commonBody}`);
  writeFileSync(
    join(bin, 'sudo'),
    '#!/bin/sh\nif [ "$1" = "-n" ]; then shift; fi\nprintf "%s\\n" "$1" >> "$CALLS_FILE"\n',
    {
      mode: 0o700,
    },
  );
  writeFileSync(join(bin, 'docker'), '#!/bin/sh\nexit 0\n', { mode: 0o700 });
  const hooks = ['job-started', 'job-completed'].map((name) => {
    const path = join(root, `${name}.sh`);
    writeFileSync(
      path,
      generatedHook(name).replace('. /opt/gh-runner/hooks/common.sh', `. ${quote(common)}`),
    );
    return path;
  });
  const env = {
    ...process.env,
    PATH: `${bin}:${process.env.PATH ?? ''}`,
    GITHUB_WORKSPACE: workspace,
    WORKSPACE_PARENT: parent,
    CALLS_FILE: calls,
    BIND_SOURCE: source,
    START_HOOK: hooks[0]!,
    END_HOOK: hooks[1]!,
  };
  return {
    root,
    calls,
    env,
    run: () => hooks.map((hook) => spawnSync('bash', [hook], { env, encoding: 'utf8' })),
  };
}
function assertRefusal(f: ReturnType<typeof fixture>): void {
  for (const result of f.run()) {
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stderr, /\[gh-runner-cleanup\] refusing recursive cleanup.*mount/);
  }
  assert.equal(readFileSync(f.calls, 'utf8'), '');
}
test('generated cleanup hooks retain ordinary work beneath trusted-root and ancestor mounts', () => {
  const f = fixture(
    (workspace, work) =>
      rootMount +
      mountEntry(work) +
      mountEntry(dirname(work), 3) +
      mountEntry(workspace + '-sibling', 4),
  );
  try {
    for (const result of f.run()) assert.equal(result.status, 0, result.stderr);
    assert.equal(readFileSync(f.calls, 'utf8'), 'chown\nfind\n');
  } finally {
    rmSync(f.root, { recursive: true, force: true });
  }
});
test('generated cleanup hooks refuse parent, workspace, and descendant same-device mounts', () => {
  for (const location of ['parent', 'workspace', 'descendant']) {
    const f = fixture((workspace) => {
      const path =
        location === 'parent'
          ? dirname(workspace)
          : workspace + (location === 'descendant' ? '/nested mount\\point' : '');
      return rootMount + mountEntry(path);
    });
    try {
      assertRefusal(f);
    } finally {
      rmSync(f.root, { recursive: true, force: true });
    }
  }
});
test('generated cleanup hooks visibly refuse failed, empty, or malformed mount inspection', () => {
  for (const mountinfo of [null, '', 'malformed mountinfo\n']) {
    const f = fixture(() => mountinfo);
    try {
      assertRefusal(f);
    } finally {
      rmSync(f.root, { recursive: true, force: true });
    }
  }
});
test('generated cleanup hooks refuse real bind mounts only inside a private user and mount namespace', (t) => {
  const namespace = ['--user', '--map-root-user', '--mount', '--propagation', 'private', '--'];
  const capability = spawnSync('unshare', [...namespace, 'true'], { encoding: 'utf8' });
  if (capability.status !== 0) {
    t.skip('Private user/mount namespaces unavailable; synthetic mountinfo cases still run');
    return;
  }
  const f = fixture();
  try {
    const result = spawnSync(
      'unshare',
      [
        ...namespace,
        'bash',
        '-c',
        `set -eu
mount --bind "$BIND_SOURCE" "$GITHUB_WORKSPACE"
test "$(stat -c %d "$BIND_SOURCE")" = "$(stat -c %d "$GITHUB_WORKSPACE")"
bash "$START_HOOK"
bash "$END_HOOK"
umount "$GITHUB_WORKSPACE"
mkdir "$GITHUB_WORKSPACE/nested mount"
mount --bind "$BIND_SOURCE" "$GITHUB_WORKSPACE/nested mount"
test "$(stat -c %d "$BIND_SOURCE")" = "$(stat -c %d "$GITHUB_WORKSPACE/nested mount")"
bash "$START_HOOK"
bash "$END_HOOK"
umount "$GITHUB_WORKSPACE/nested mount"
mount --bind "$BIND_SOURCE" "$WORKSPACE_PARENT"
test "$(stat -c %d "$BIND_SOURCE")" = "$(stat -c %d "$WORKSPACE_PARENT")"
bash "$START_HOOK"
bash "$END_HOOK"
umount "$WORKSPACE_PARENT"
`,
      ],
      { env: f.env, encoding: 'utf8', timeout: 20_000 },
    );
    assert.equal(result.status, 0, result.stderr);
    assert.equal(
      (result.stderr.match(/\[gh-runner-cleanup\] refusing recursive cleanup/g) ?? []).length,
      6,
    );
    assert.equal(readFileSync(f.calls, 'utf8'), '');
  } finally {
    rmSync(f.root, { recursive: true, force: true });
  }
});
