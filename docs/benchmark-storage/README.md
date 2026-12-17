# Renew the Spark benchmark container SAS

Only the maintainer rotates this secret. Use a **Blob service SAS** for
`https://ivmbench.blob.core.windows.net/parquet-openivm-spark` only: `sr=c`,
`spr=https`, `sp=rwdl`, expiring in one year. Read/list cover history and
retention, write covers new and conditional block blobs, and delete is for
retention. Do not grant account scope, extra permissions or HTTP. Public reads,
including the browser and bot links, never use the SAS.

## 1. Regenerate locally first

Use a private Bash shell with GNU coreutils, Azure CLI signed in to the intended
subscription, and permission to sign a service SAS (`listKeys`). Verify the
subscription with `az account show`. Azure CLI obtains the signing key internally;
never print, copy or put it in `.env` or GitHub. Do not use `--as-user` (a user
delegation SAS cannot last a year), shell tracing, debug logging or a CI console.

From the repository root, update the maintainer's **ignored local** `.env`,
preserving unrelated settings and removing the old benchmark account key. Keep
the URL quoted: the query string contains `&`. Do not commit or paste the result.

```bash
set +x
set -euo pipefail
umask 077
git check-ignore -q .env
test ! -L .env
test -f .env || cp .env.example .env
expiry=$(date -u -d '+365 days' +%Y-%m-%dT%H:%MZ)
sas=$(az storage container generate-sas --auth-mode key --account-name ivmbench \
  --name parquet-openivm-spark --https-only --permissions rwdl --expiry "$expiry" \
  --only-show-errors --output tsv)
test -n "$sas"
tmp=$(mktemp)
trap 'rm -f "$tmp"; unset sas' EXIT
sed -E '/^[[:space:]]*(export[[:space:]]+)?BENCHMARK_STORAGE_(ACCOUNT_(NAME|KEY|CONTAINER_PARQUET_PUBLIC)|CONTAINER_SAS_URL)[[:space:]]*=/d' .env > "$tmp"
printf '\nBENCHMARK_STORAGE_ACCOUNT_NAME=ivmbench\nBENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC=parquet-openivm-spark\nBENCHMARK_STORAGE_CONTAINER_SAS_URL="https://ivmbench.blob.core.windows.net/parquet-openivm-spark?%s"\n' "$sas" >> "$tmp"
unset sas
mv "$tmp" .env
trap - EXIT
```

Refresh any private bootstrap sync copy from this local source of truth before
the next bootstrap. Schedule renewal before `expiry`. Issuing a new SAS does
not revoke the old one. Coordinate any signing-key rotation separately with
other consumers.

## 2. Verify, then replace `BASE64_ENV`

In the trusted pinned Spark devcontainer with that updated `.env`, encode **only**
the three benchmark fields. Base64 is not encryption. Never echo the payload or
pass it as a command-line argument. The first command using it lists expired
objects without deleting anything; stop if it fails.

```bash
set +x
set -euo pipefail
payload() {
  grep -E '^BENCHMARK_STORAGE_(ACCOUNT_(NAME|CONTAINER_PARQUET_PUBLIC)|CONTAINER_SAS_URL)=' .env | base64 -w0
}
BASE64_ENV="$(payload)" npx --no-install nx run ivm-bench:retention
source ~/.bashrc
payload | gh secret set BASE64_ENV --repo openivm/openivm-spark
gh secret list --repo openivm/openivm-spark | grep '^BASE64_ENV'
```

Coordinate the cutover with the SAS-capable [benchmark workflow](../benchmark/ivm-bench.md)
and its pinned publisher: old account-key-only jobs cannot use the replacement.
Confirm the next new report verifies its public artifacts. Do not republish old
reports or dispatch retention as a write test.
