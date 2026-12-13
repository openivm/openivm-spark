#!/usr/bin/env bash
set -euo pipefail

cd "$GITHUB_WORKSPACE/bench"
[[ $(git rev-parse HEAD) == "$BENCH_SHA" ]]
export PAIRED_SOURCE_REPO=openivm/openivm-spark PAIRED_BENCHMARK_REPO=openivm/ivm-bench PAIRED_SCALE_FACTOR=100
export PAIRED_MAIN_SHA="$MAIN_SHA" PAIRED_PR_SHA="$HEAD_SHA" PAIRED_RENDERER_SHA="$SITE_SHA"
export PAIRED_RUN_ID="$GITHUB_RUN_ID" PAIRED_RUN_ATTEMPT="$GITHUB_RUN_ATTEMPT"
export PAIRED_PR_NUMBER="$PR_NUMBER" PAIRED_WORKFLOW_NAME="$GITHUB_WORKFLOW" PAIRED_WORKFLOW_JOB="$GITHUB_JOB"
comparison="$PAIRED_RUN_ID.$PAIRED_RUN_ATTEMPT"
export PAIRED_OUTPUT_DIR="$PWD/mount/paired/$comparison"
if [[ -e "$PAIRED_OUTPUT_DIR" || -L "$PAIRED_OUTPUT_DIR" ]]; then
  echo 'Comparison output already exists; refusing to reuse a previous measurement.' >&2
  exit 1
fi

bash src/.scripts/paired-benchmark.sh run || {
  rc=$?
  # Never publish a previous result or raw engine logs as successful telemetry.
  if [[ -f "$PAIRED_OUTPUT_DIR/paired-result.json" ]] && jq -e --arg id "$comparison" \
      '.comparison_id == $id and .status == "failed" and (.failure_stage | IN("build","inputs","warmup","main","pr","verify","convert"))' \
      "$PAIRED_OUTPUT_DIR/paired-result.json" >/dev/null; then
    jq '{status, failure_stage}' "$PAIRED_OUTPUT_DIR/paired-result.json" >&2
  fi
  exit "$rc"
}
cd "$PAIRED_OUTPUT_DIR"
for path in paired-result.json paired-manifest.json "$HEAD_SHA.parquet"; do
  [[ -f "$path" && ! -L "$path" ]]
done
jq -e --arg id "$comparison" '.schema == "ivmbench.paired-result/1" and .comparison_id == $id and .status == "completed" and .failure_stage == null' paired-result.json >/dev/null
hash=$(sha256sum "$HEAD_SHA.parquet" | cut -d' ' -f1)
jq -e --arg id "$comparison" --arg file "$HEAD_SHA.parquet" --arg hash "sha256:$hash" \
  --argjson bytes "$(stat -c '%s' "$HEAD_SHA.parquet")" --arg bench "$BENCH_SHA" \
  '.schema == "ivmbench.paired-manifest/1" and .comparison_id == $id and .benchmark_commit_sha == $bench
   and .parquet == $file and .parquet_sha256 == $hash and .parquet_bytes == $bytes and $bytes > 0' \
  paired-manifest.json >/dev/null
install -m 600 "$HEAD_SHA.parquet" "$MEASUREMENT_ROOT/paired.parquet"
install -m 600 paired-manifest.json paired-result.json "$MEASUREMENT_ROOT/"
