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

Update the maintainer's authoritative **private local** `.env` first, in its
directory outside Git. Preserve unrelated settings and remove the old benchmark
account key. Keep the full URL quoted: the query string contains `&`. Do not
decode the query, commit the file or paste the result.

```bash
(
  set +x
  set -euo pipefail
  umask 077
  [[ -s .env && -f .env && ! -L .env ]]
  unset AZURE_STORAGE_KEY AZURE_STORAGE_CONNECTION_STRING AZURE_STORAGE_SAS_TOKEN AZURE_STORAGE_SERVICE_ENDPOINT
  container=parquet-openivm-spark
  expiry=$(date -u -d '1 year' +%Y-%m-%dT%H:%MZ)
  grant=$(az storage container generate-sas --auth-mode key --account-name ivmbench \
    --name "$container" --https-only --permissions rwdl --expiry "$expiry" \
    --only-show-errors --output tsv)
  [[ -n "$grant" ]]
  tmp=$(mktemp .env.XXXXXXXX)
  trap 'rm -f -- "$tmp"' EXIT
  sed -E '/^[[:space:]]*(export[[:space:]]+)?BENCHMARK_STORAGE_(ACCOUNT_(NAME|KEY|CONTAINER_PARQUET_PUBLIC)|CONTAINER_SAS_URL)[[:space:]]*=/d' .env > "$tmp"
  printf '\nBENCHMARK_STORAGE_ACCOUNT_NAME=ivmbench\nBENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC=%s\n' "$container" >> "$tmp"
  printf "BENCHMARK_STORAGE_CONTAINER_SAS_URL='https://ivmbench.blob.core.windows.net/%s?%s'\n" "$container" "$grant" >> "$tmp"
  mv -- "$tmp" .env
)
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
(
  set +x
  source ~/.bashrc
  set -euo pipefail
  payload=$(grep -E '^BENCHMARK_STORAGE_(ACCOUNT_(NAME|CONTAINER_PARQUET_PUBLIC)|CONTAINER_SAS_URL)=' .env | base64 -w0)
  BASE64_ENV="$payload" NX_LOAD_DOT_ENV_FILES=false npx --no-install nx run ivm-bench:retention
  printf '%s' "$payload" | gh secret set BASE64_ENV --repo openivm/openivm-spark
  gh secret list --repo openivm/openivm-spark | grep '^BASE64_ENV'
)
```

Coordinate the cutover with the SAS-capable [benchmark workflow](../benchmark/ivm-bench.md)
and its pinned publisher: old account-key-only jobs cannot use the replacement.
Confirm the next new report verifies its public artifacts. Do not republish old
reports or dispatch retention as a write test.
