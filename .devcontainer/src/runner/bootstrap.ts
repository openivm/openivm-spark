import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { gunzipSync } from 'node:zlib';

const template = readFileSync(
  new URL('./templates/cloud-init.yaml.tftpl', import.meta.url),
  'utf8',
);
const original = readFileSync(
  new URL('./templates/bootstrap-github-runner.sh', import.meta.url),
  'utf8',
);
export const legacyHardened = readFileSync(
  new URL('./templates/bootstrap-github-runner.safe-v1.sh', import.meta.url),
  'utf8',
);
export const released = readFileSync(
  new URL('./templates/bootstrap-github-runner.servicing.sh', import.meta.url),
  'utf8',
);
export const safeV2 = readFileSync(
  new URL('./templates/bootstrap-github-runner.safe-v2.sh', import.meta.url),
  'utf8',
);
export const hardened = readFileSync(
  new URL('./templates/bootstrap-github-runner.safe-v3.sh', import.meta.url),
  'utf8',
);
const servicingTemplate = readFileSync(
  new URL('./templates/cloud-init.servicing.yaml.tftpl', import.meta.url),
  'utf8',
);
// Preserve Terraform's exact base64gzip output so the whole user-data remains fingerprinted.
const servicingPayload = readFileSync(
  new URL('./templates/gh-runner-servicing.sh.gz.b64', import.meta.url),
  'utf8',
).trim();
const servicingScript = gunzipSync(Buffer.from(servicingPayload, 'base64'));
export const sha256 = (text: string): string => createHash('sha256').update(text).digest('hex');
export const servicingContract = {
  module: 'eefd0017623b1126694a573b9ee3cc41654e64c7',
  hash: 'b07a0b33f238c8393d59bd0fefb19fd3d394ad24e49f5a1c063eda4d64182ad7',
  size: servicingScript.length,
  enabled: true,
  startTime: '03:00',
  maxWaitMinutes: 240,
} as const;
export const servicingDefaults = {
  EXTRA_APT_PACKAGES: '""',
  JOB_CLEANUP_ENABLED: 'true',
} as const;
export const servicingTimerUnits = [
  'gh-runner-servicing.timer',
  'gh-runner-servicing-verify.timer',
] as const;
export const bootstrapContracts = {
  legacy: {
    version: 'upstream-02e981eb-runner-2.331.0',
    hash: '95253d877b2ffffadddf31809eebf4b7ca8f36b802c2a856982c484a501f122d',
  },
  legacySafe: {
    version: 'safe-v1-env-token',
    hash: '01c4e084c9fd8255e255c8b03303d7d7e894b9740e9f638add1f070c4fc623cd',
  },
  released: {
    version: 'upstream-eefd0017-servicing',
    hash: '98faeb2233517a7ac66212640e9ae96ff68e31d4180466fe67e7bf9cc8e48c5f',
  },
  safeV2: {
    version: 'safe-v2-env-token-servicing',
    hash: 'b5d46f9015df7a8368765498fb8a66d9a5236fc640e6561393e465ec8a1af1aa',
  },
  safe: {
    version: 'safe-v3-env-token-servicing-mount-guard',
    hash: '2c11e5f2248409be4e94fa333394fd91d37eccaad7531cf40d14ce31cff89b3a',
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
if (sha256(safeV2) !== bootstrapContracts.safeV2.hash) {
  throw new Error('Safe v2 bootstrap fingerprint mismatch');
}
if (sha256(legacyHardened) !== bootstrapContracts.legacySafe.hash) {
  throw new Error('Legacy safe bootstrap fingerprint mismatch');
}
if (
  sha256(released) !== bootstrapContracts.released.hash ||
  sha256(servicingTemplate) !==
    '28cea1b00d194731f042fc2e3ec785c9e49b5d96de473e46d5805b5f575c425f' ||
  sha256(servicingScript.toString('utf8')) !== servicingContract.hash
) {
  throw new Error('Pinned servicing bootstrap fingerprint mismatch');
}

export interface BootstrapConfig {
  GH_REPO: string;
  RUNNER_LABELS: string;
  RUNNER_VERSION: string;
  RUNNER_USER: string;
  EXTRA_APT_PACKAGES?: string;
  JOB_CLEANUP_ENABLED?: string;
}

export function runnerVersionSupported(version: string): boolean {
  const match = /^2\.(0|[1-9][0-9]{0,5})\.(0|[1-9][0-9]{0,5})$/.exec(version);
  return !!match && Number(match[1]) >= 331;
}

export function cloudInit(config: BootstrapConfig, token: string, script = hardened): string {
  if (
    ![original, legacyHardened, released, safeV2, hardened].includes(script) ||
    ([original, released].includes(script) && token !== 'REDACTED') ||
    !runnerVersionSupported(config.RUNNER_VERSION) ||
    (script === original && config.RUNNER_VERSION !== '2.331.0')
  ) {
    throw new Error(
      'Only a supported Runner version and verified safe bootstrap can receive a registration token',
    );
  }
  const servicing = [released, safeV2, hardened].includes(script);
  if (
    Object.entries(servicingDefaults).some(([key, value]) => {
      const actual = config[key as keyof typeof servicingDefaults];
      return actual !== undefined && (!servicing || actual !== value);
    })
  ) {
    throw new Error('Unsupported bootstrap settings; custom settings will not be overwritten');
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
  const source = servicing
    ? servicingTemplate.replace(
        /%\{ if extra_bootstrap_script_b64 != "" ~\}[\s\S]*?%\{ endif ~\}\n/,
        '',
      )
    : template;
  const replacements: Record<string, string> = {
    ...values,
    extra_apt_packages: '',
    job_cleanup_enabled: servicingDefaults.JOB_CLEANUP_ENABLED,
    os_servicing_script_gz_b64: servicingPayload,
  };
  return source.replace(/\$\{([a-z_][a-z0-9_]*)\}/g, (_, key: string) => {
    const value = replacements[key];
    if (value === undefined) throw new Error('Unknown cloud-init placeholder');
    return value;
  });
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
  servicingScriptHash: string | null;
  servicingTimers: Record<string, { enabled: boolean; active: boolean }>;
  kernel: string;
  packageVersion: string;
  policy: boolean;
  runnerId: number;
  architecture: string;
  generation: string;
  runningVersion: string | null;
}
export class GuestNotReady extends Error {}

export function validateGuest(guest: Guest, repo: string, labels: string): void {
  const config = guest.config;
  if (
    !/^https:\/\/github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(config.GH_REPO) ||
    config.RUNNER_LABELS !== labels ||
    !runnerVersionSupported(config.RUNNER_VERSION) ||
    !/^[a-z_][a-z0-9_-]*$/.test(config.RUNNER_USER) ||
    !guest.name ||
    !guest.boot ||
    guest.architecture !== 'x86_64' ||
    guest.generation !== 'V2' ||
    guest.unitHash !== unitHash
  ) {
    throw new Error('Incompatible guest configuration');
  }
  const script = [original, legacyHardened, released, safeV2, hardened].find(
    (candidate) => sha256(candidate) === guest.scriptHash,
  );
  if (
    script &&
    [released, safeV2, hardened].includes(script) &&
    Object.entries(servicingDefaults).some(
      ([key, value]) => config[key as keyof typeof servicingDefaults] !== value,
    )
  ) {
    throw new Error('Unsupported bootstrap settings; custom settings will not be overwritten');
  }
  if (!script || guest.dataHash !== sha256(cloudInit(config, 'REDACTED', script))) {
    throw new Error(
      'Unknown bootstrap or cloud-init customization; disabled or custom servicing will not be overwritten',
    );
  }
  if (guest.servicingScriptHash !== null && guest.servicingScriptHash !== servicingContract.hash) {
    throw new Error(
      'Installed servicing script is not the pinned release; custom policy will not be overwritten',
    );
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
import hashlib,json,pathlib,re,subprocess,socket,os,stat
def read(p): return pathlib.Path(p).read_text()
def digest(s): return hashlib.sha256(s.encode()).hexdigest()
def run(args):
    p=subprocess.run(args,capture_output=True,text=True)
    return p.returncode,p.stdout.strip()
${listenerVersionProbe}
env=read('/opt/gh-runner/runner.env')
config={}
for line in env.splitlines():
    key,sep,value=line.partition('=')
    if key not in ['GH_REPO','GH_RUNNER_TOKEN','RUNNER_LABELS','RUNNER_VERSION','RUNNER_USER','EXTRA_APT_PACKAGES','JOB_CLEANUP_ENABLED']:
        raise RuntimeError('Unknown environment configuration')
    if key!='GH_RUNNER_TOKEN':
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
servicing_timers={}
for unit in ${JSON.stringify(servicingTimerUnits)}:
    servicing_timers[unit]=dict(enabled=run(['systemctl','is-enabled',unit])==(0,'enabled'),
        active=run(['systemctl','is-active',unit])==(0,'active'))
servicing_path=pathlib.Path('/opt/gh-runner/gh-runner-servicing.sh')
def supported_script(info):
    return stat.S_ISREG(info.st_mode) and info.st_size==${servicingContract.size}
try: before=servicing_path.lstat()
except FileNotFoundError: servicing_hash=None
except OSError: metadata_error('servicing_script_unreadable')
else:
    if not supported_script(before): metadata_error('servicing_script_unsupported')
    descriptor=None
    try:
        descriptor=os.open(servicing_path,os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW)
        opened=os.fstat(descriptor)
        if not supported_script(opened) or (opened.st_dev,opened.st_ino)!=(before.st_dev,before.st_ino):
            metadata_error('servicing_script_unsupported')
        contents=os.read(descriptor,${servicingContract.size})
        if len(contents)!=${servicingContract.size} or not supported_script(os.fstat(descriptor)):
            metadata_error('servicing_script_unsupported')
        servicing_hash=hashlib.sha256(contents).hexdigest()
    except OSError: metadata_error('servicing_script_unreadable')
    finally:
        if descriptor is not None: os.close(descriptor)
print(json.dumps(dict(name=socket.gethostname(),boot=read('/proc/sys/kernel/random/boot_id').strip(),
config=config,scriptHash=digest(read('/opt/gh-runner/bootstrap-github-runner.sh')),
unitHash=digest(read('/etc/systemd/system/gh-runner-bootstrap.service')),dataHash=digest(data),
servicingScriptHash=servicing_hash,servicingTimers=servicing_timers,
kernel=kernel,packageVersion=version,policy=policy,runnerId=runner['agentId'],
architecture=run(['uname','-m'])[1],generation='V2' if pathlib.Path('/sys/firmware/efi').exists() else 'V1',
runningVersion=listener_version('/home/'+config['RUNNER_USER']+'/actions-runner'),
ready=services and svc and pathlib.Path('/var/lib/gh-runner/.bootstrap-complete').exists() and not pathlib.Path('/var/run/reboot-required').exists())))
PY`;
}

export const listenerVersionProbe = `def listener_version(home):
    try:
        rc,value=run(['systemctl','show','actions.runner.*.service','--property=MainPID','--value'])
        if rc!=0 or not re.fullmatch(r'[1-9][0-9]*',value): return None
        pending=[int(value)]
        visited=set()
        versions=set()
        while pending and len(visited)<64:
            pid=pending.pop()
            if pid in visited: continue
            visited.add(pid)
            proc='/proc/'+str(pid)
            pending.extend(int(child) for child in read(proc+'/task/'+str(pid)+'/children').split())
            if read(proc+'/comm').strip()!='Runner.Listener': continue
            if os.readlink(proc+'/exe')!=home+'/bin/Runner.Listener': continue
            for fd in list(pathlib.Path(proc+'/fd').iterdir())[:128]:
                try: target=os.readlink(str(fd))
                except OSError: continue
                if not re.fullmatch(re.escape(home)+r'/_diag/Runner_[0-9]{8}-[0-9]{6}-utc\\.log',target): continue
                with open(target,encoding='utf-8',errors='replace') as log: text=log.read(65536)
                matches=re.findall(r'(?m)^\\[[^\\n\\]]+ INFO [^\\n\\]]+\\] Version: (2\\.[0-9]+\\.[0-9]+)\\s*$',text)
                versions.update(matches)
        return versions.pop() if len(versions)==1 and not pending else None
    except (OSError,ValueError): return None
`;
