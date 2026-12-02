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
export const sha256 = (text: string): string => createHash('sha256').update(text).digest('hex');

if (sha256(original) !== '95253d877b2ffffadddf31809eebf4b7ca8f36b802c2a856982c484a501f122d') {
  throw new Error('Pinned bootstrap fingerprint mismatch');
}
if (sha256(template) !== 'cb2b6417dd1a9b13b70d9a99b45d8431b03bfa9990fcd95e2769acd61c02c70f') {
  throw new Error('Pinned cloud-init fingerprint mismatch');
}

export const hardened = original
  .replace('SUDOERS_TMP="$(mktemp)"', 'SUDOERS_TMP="/etc/sudoers.d/.gh-runner-validated"')
  .replace(
    'sudo -u "$RUNNER_USER" -H bash -c "cd \'$RUNNER_HOME\' && ./config.sh remove --token \'$GH_RUNNER_TOKEN\'" || true',
    'export ACTIONS_RUNNER_INPUT_TOKEN="$GH_RUNNER_TOKEN"\nsudo --preserve-env=ACTIONS_RUNNER_INPUT_TOKEN -u "$RUNNER_USER" -H bash -c "cd \'$RUNNER_HOME\' && ./config.sh remove" || true',
  )
  .replace(
    'sudo -u "$RUNNER_USER" -H bash -c "cd \'$RUNNER_HOME\' && ./config.sh \\\n',
    'export ACTIONS_RUNNER_INPUT_TOKEN="$GH_RUNNER_TOKEN"\nsudo --preserve-env=ACTIONS_RUNNER_INPUT_TOKEN -u "$RUNNER_USER" -H bash -c "cd \'$RUNNER_HOME\' && ./config.sh \\\n',
  )
  .replace("  --token '$GH_RUNNER_TOKEN' \\\n", '')
  .replace(
    'echo "Installing runner as systemd service..."',
    'unset ACTIONS_RUNNER_INPUT_TOKEN GH_RUNNER_TOKEN\nsed -i \'/^GH_RUNNER_TOKEN=/d\' "$ENV_FILE"\necho "Installing runner as systemd service..."',
  );

export interface BootstrapConfig {
  GH_REPO: string;
  RUNNER_LABELS: string;
  RUNNER_VERSION: string;
  RUNNER_USER: string;
}

export function cloudInit(config: BootstrapConfig, token: string, script = hardened): string {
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
  return template.replace(/\$\{([a-z_]+)\}/g, (_, key: string) => values[key]!);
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
    !/^\d+\.\d+\.\d+$/.test(config.RUNNER_VERSION) ||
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
runner={}
try: runner=json.loads(read('/home/'+config['RUNNER_USER']+'/actions-runner/.runner'))
except (FileNotFoundError,json.JSONDecodeError): pass
svc=run(['systemctl','is-active','actions.runner.*.service'])[0]==0
print(json.dumps(dict(name=socket.gethostname(),boot=read('/proc/sys/kernel/random/boot_id').strip(),
config=config,scriptHash=digest(read('/opt/gh-runner/bootstrap-github-runner.sh')),
unitHash=digest(read('/etc/systemd/system/gh-runner-bootstrap.service')),dataHash=digest(data),
kernel=kernel,packageVersion=version,policy=policy,runnerId=runner.get('agentId',0),
architecture=run(['uname','-m'])[1],generation='V2' if pathlib.Path('/sys/firmware/efi').exists() else 'V1',
ready=services and svc and pathlib.Path('/var/lib/gh-runner/.bootstrap-complete').exists() and not pathlib.Path('/var/run/reboot-required').exists())))
PY`;
}
