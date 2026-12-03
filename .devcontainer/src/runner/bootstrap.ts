import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';

const template = readFileSync(
  new URL('./templates/cloud-init.yaml.tftpl', import.meta.url),
  'utf8',
);
const original = readFileSync(
  new URL('./templates/bootstrap-github-runner.sh', import.meta.url),
  'utf8',
);
export const hardened = readFileSync(
  new URL('./templates/bootstrap-github-runner.safe-v1.sh', import.meta.url),
  'utf8',
);
export const sha256 = (text: string): string => createHash('sha256').update(text).digest('hex');
export const bootstrapContracts = {
  legacy: {
    version: 'upstream-02e981eb-runner-2.331.0',
    hash: '95253d877b2ffffadddf31809eebf4b7ca8f36b802c2a856982c484a501f122d',
  },
  safe: {
    version: 'safe-v1-runner-2.331.0',
    hash: '01c4e084c9fd8255e255c8b03303d7d7e894b9740e9f638add1f070c4fc623cd',
  },
} as const;

if (sha256(original) !== '95253d877b2ffffadddf31809eebf4b7ca8f36b802c2a856982c484a501f122d') {
  throw new Error('Pinned bootstrap fingerprint mismatch');
}
if (sha256(template) !== 'cb2b6417dd1a9b13b70d9a99b45d8431b03bfa9990fcd95e2769acd61c02c70f') {
  throw new Error('Pinned cloud-init fingerprint mismatch');
}
if (sha256(hardened) !== bootstrapContracts.safe.hash) {
  throw new Error('Safe bootstrap fingerprint mismatch');
}

export interface BootstrapConfig {
  GH_REPO: string;
  RUNNER_LABELS: string;
  RUNNER_VERSION: string;
  RUNNER_USER: string;
}

export function cloudInit(config: BootstrapConfig, token: string, script = hardened): string {
  if (
    ![original, hardened].includes(script) ||
    (script === original && token !== 'REDACTED') ||
    config.RUNNER_VERSION !== '2.331.0'
  ) {
    throw new Error(
      'Only the verified Runner 2.331.0 safe bootstrap can receive a registration token',
    );
  }
  const values: Record<string, string> = {
    github_repo: config.GH_REPO,
    github_runner_token: token,
    runner_labels: config.RUNNER_LABELS,
    runner_version: config.RUNNER_VERSION,
    runner_user: config.RUNNER_USER,
    bootstrap_script_b64: Buffer.from(script).toString('base64'),
  };
  if (Object.values(values).some((value) => !/^[A-Za-z0-9_.,:/=+-]+$/.test(value))) {
    throw new Error('Unsafe bootstrap configuration');
  }
  return template.replace(/\$\{([a-z_][a-z0-9_]*)\}/g, (_, key: string) => values[key]!);
}

const unit = template.split('      [Unit]')[1]!.split('\nruncmd:')[0]!;
export const unitHash = sha256(
  ('      [Unit]' + unit)
    .split('\n')
    .map((line) => line.replace(/^      /, ''))
    .join('\n')
    .trim() + '\n',
);

export interface Guest {
  id: string;
  name: string;
  boot: string;
  config: BootstrapConfig;
  scriptHash: string;
  unitHash: string;
  dataHash: string;
  ready: boolean;
  kernel: string;
  packageVersion: string;
  policy: boolean;
  runnerId: number;
  architecture: string;
  generation: string;
}
export class GuestNotReady extends Error {}

export function validateGuest(guest: Guest, repo: string, labels: string): void {
  const config = guest.config;
  if (
    !/^https:\/\/github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(config.GH_REPO) ||
    config.RUNNER_LABELS !== labels ||
    config.RUNNER_VERSION !== '2.331.0' ||
    !/^[a-z_][a-z0-9_-]*$/.test(config.RUNNER_USER) ||
    !guest.name ||
    !guest.boot ||
    guest.architecture !== 'x86_64' ||
    guest.generation !== 'V2' ||
    guest.unitHash !== unitHash
  ) {
    throw new Error('Incompatible guest configuration');
  }
  const script = [original, hardened].find((candidate) => sha256(candidate) === guest.scriptHash);
  if (!script || guest.dataHash !== sha256(cloudInit(config, 'REDACTED', script))) {
    throw new Error('Unknown bootstrap or cloud-init customization');
  }
  const requestedName = repo.split('/')[1];
  if (config.GH_REPO.split('/').at(-1) !== requestedName) {
    throw new Error('Guest belongs to a different repository');
  }
}

export function guestScript(flavor: string, minimum: string): string {
  if (!/^[a-z0-9]+$/.test(flavor) || !/^[0-9][A-Za-z0-9.+:~_-]*$/.test(minimum)) {
    throw new Error('Invalid kernel policy');
  }
  return `set -eu
python3 - <<'PY'
import hashlib,json,pathlib,re,subprocess,socket
def read(p): return pathlib.Path(p).read_text()
def digest(s): return hashlib.sha256(s.encode()).hexdigest()
def run(args):
    p=subprocess.run(args,capture_output=True,text=True)
    return p.returncode,p.stdout.strip()
env=read('/opt/gh-runner/runner.env')
config={}
for line in env.splitlines():
    key,sep,value=line.partition('=')
    if key not in ['GH_REPO','GH_RUNNER_TOKEN','RUNNER_LABELS','RUNNER_VERSION','RUNNER_USER']:
        raise RuntimeError('Unknown environment configuration')
    if key in ['GH_REPO','RUNNER_LABELS','RUNNER_VERSION','RUNNER_USER']:
        if key in config: raise RuntimeError('Duplicate configuration')
        config[key]=value
data=read('/var/lib/cloud/instance/user-data.txt')
data=re.sub(r'(?m)^(      GH_RUNNER_TOKEN=)[^\\n]*$',r'\\1REDACTED',data)
kernel=run(['uname','-r'])[1]
rc,version=run(['dpkg-query','-W','-f=\${Version}','linux-image-'+kernel])
policy=rc==0 and kernel.endswith('-${flavor}') and run(['dpkg','--compare-versions',version,'ge','${minimum}'])[0]==0
services=run(['systemctl','is-active','gh-runner-bootstrap.service'])[0]==0
def metadata_error(code):
    print(json.dumps(dict(probeError=code)))
    raise SystemExit(0)
try:
    runner=json.loads(pathlib.Path('/home/'+config['RUNNER_USER']+'/actions-runner/.runner').read_text(encoding='utf-8-sig'))
except FileNotFoundError: metadata_error('runner_metadata_missing')
except (OSError,UnicodeDecodeError,json.JSONDecodeError): metadata_error('runner_metadata_invalid')
if not isinstance(runner,dict) or type(runner.get('agentId')) is not int or runner['agentId']<=0:
    metadata_error('runner_metadata_invalid')
svc=run(['systemctl','is-active','actions.runner.*.service'])[0]==0
print(json.dumps(dict(name=socket.gethostname(),boot=read('/proc/sys/kernel/random/boot_id').strip(),
config=config,scriptHash=digest(read('/opt/gh-runner/bootstrap-github-runner.sh')),
unitHash=digest(read('/etc/systemd/system/gh-runner-bootstrap.service')),dataHash=digest(data),
kernel=kernel,packageVersion=version,policy=policy,runnerId=runner['agentId'],
architecture=run(['uname','-m'])[1],generation='V2' if pathlib.Path('/sys/firmware/efi').exists() else 'V1',
ready=services and svc and pathlib.Path('/var/lib/gh-runner/.bootstrap-complete').exists() and not pathlib.Path('/var/run/reboot-required').exists())))
PY`;
}
