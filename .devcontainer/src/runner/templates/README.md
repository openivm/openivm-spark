# Runner rotation bootstrap contracts

`cloud-init.yaml.tftpl`, `bootstrap-github-runner.sh`, and `safe-v1` retain the
legacy fingerprint contract. They remain accepted as rotation inputs.

`cloud-init.servicing.yaml.tftpl` and `bootstrap-github-runner.servicing.sh` are
unmodified from KangarooKube/terraform-infrastructure-modules commit
`eefd0017623b1126694a573b9ee3cc41654e64c7`, under `modules/github-runner/azure-vmss`.
`gh-runner-servicing.sh.gz.b64` is that release's exact Terraform `base64gzip`
output with servicing enabled, daily at **03:00 UTC**, waiting **240 minutes**.
Its decompressed SHA-256 is
`b07a0b33f238c8393d59bd0fefb19fd3d394ad24e49f5a1c063eda4d64182ad7`.
The upstream MIT license is retained here.

Rotation renders the released template with `safe-v2`: the released bootstrap
with the existing environment-token, tracing, and sudoers-file hardening.
Only safe variants may receive registration credentials. Legacy rotation
therefore gains the pinned servicing defaults and released bootstrap's base
packages and job-cleanup hooks.

Recognition still compares the entire token-redacted user-data fingerprint.
Only empty extra packages, enabled job cleanup, no extra bootstrap script, and
the exact pinned servicing defaults are supported. Disabled servicing, different
schedules or wait limits, and other customizations fail before rotation changes
anything; they are never silently enabled, reset, or dropped.

After each guest passes fingerprint validation, starting runner versions may
differ because rotation selects one target version; all other settings must agree.
Legacy guests need not have servicing installed before rotation. Success requires
the pinned installed servicing script and both `gh-runner-servicing.timer` and
`gh-runner-servicing-verify.timer` enabled and active on every rotated guest.
