# ivm-bench pull request benchmark

**Green means the benchmark ran and its report was delivered, not that the PR is fast.** Review the signed changes (PR minus main) in the native main-to-PR diff image or its live view. Timing changes never fail CI. A failed stage, missing model, mismatched input, stale snapshot, bad export or undelivered comment does fail CI.

## What runs

For a same-repository, non-draft PR into `main`, the `ivm-bench` workflow runs beside the Spark 3.5/4.1 `gci` checks. Marking a PR ready or retargeting it to `main` starts it; converting it back to draft, retargeting it away from `main` or closing it cancels it; title and body edits leave it alone, and a re-run never cancels another run. Every measurement, first attempt or re-run, re-checks the live PR about every two minutes and stops once the PR is closed, drafted, retargeted or superseded by a newer head or run. It resolves `main` once, uses the PR **head** SHA (never the merge commit), and uses the ivm-bench and openivm-site commits pinned in [`tools/ivm-bench/pins.json`](../../tools/ivm-bench/pins.json). The measurement holds one `openivm-spark-azure` runner:

1. Build both Spark 4.1 OpenIVM assemblies and native bundles, each with its own Spark/OpenIVM/LPTS pins, before anything is timed.
2. Generate standard TPC-DI data (SF100 in CI) and run vanilla Spark as a warm-up. No DuckDB workload runs.
3. Measure main B1/B2, then PR B1/B2, once each, from the same verified inputs and configuration and with fresh mutable state per leg. B1 builds every model in full and B2 refreshes them incrementally; the generated B3 never runs. History is context, never a substitute for this run's main leg.

dbt builds one model at a time in the warm-up and both measured legs, so no query's timing includes contention from models running beside it. Both passes must record identical effective Delta MERGE settings. The timings do not establish query correctness: parity validation is disabled at SF100 and the report says so; the `gci` parity suites are the correctness evidence.

The measurement can take hours and shares the runner pool with `gci`. If that contention matters, give ivm-bench its own pool and label instead of lowering the shared pool's capacity.

## Reading the numbers

E2E is the sum of one execution's B1 and B2 `engine_batch.duration_s` values; it excludes setup, builds, warm-up, rendering and publication. Queries use `model.execution_time_s`, matched on exact model ID and batch. Means are over the same matched set on both sides. Both executions must record that they ran exactly B1 and B2 (`engine_config_json.batches` and the manifest's `batches`); a batch missing from the rows never counts as skipped.

The change is `PR - main`; the percentage is `100 * (PR - main) / main`, only for a positive baseline. A zero baseline has no percentage. Two single passes cannot establish statistical significance.

New CI reports put B1 and B2 beside **earlier main executions**, ordered by measured UTC start, not blob modification time. At publication the workflow lists retained, producer-owned paired Parquet blobs, reads each at its listed ETag and checks the pair evidence. One successful `spark-openivm` main leg contributes its two `engine_batch.duration_s` values once per execution ID, not once per commit. PR legs, the current pair, future measurements and incompatible cohorts do not contribute.

The cohort matches workload and scale, batch plan and mix, generator, effective engine configuration (including dbt threads), validation, protocol and machine class. For example, earlier four-thread B1/B2/B3 measurements are incompatible with the current one-thread B1/B2 plan, regardless of the workflow's display name. Runner names, warm-up duration, physical input hashes and source, benchmark or renderer revisions may differ across pairs. Within a pair the workflow identity and exact input and configuration IDs must still agree.

Each batch gets its own mean plus or minus twice the **sample** standard deviation (lower limit at least zero) after five observations. Before that the report says history is insufficient. Only values strictly outside the unrounded limits are flagged. A PR-only high batch gets a warning even if total time improved; if both legs are high, the report says so. These are advisory, not a CI gate. A failed read or invalid evidence fails publication, not a smaller or empty baseline.

## The CLI

Every stage is one command of the Python CLI in [`tools/ivm-bench`](../../tools/ivm-bench), run through Nx inside the devcontainer:

| Command | Stage |
|---|---|
| `test` | Run offline admission, history, receipt and storage checks |
| `resolve` | Resolve `main` once and verify every pinned revision |
| `measure` / `cleanup` | Paired measurement on one machine; release its containers and state |
| `report` | Validate the Parquet; write `report.json` and, locally, a comment preview |
| `render` | Download one native diff PNG through the pinned website's Export button |
| `publish-snapshot` / `publish-images` | CI only: publish the Parquet, frozen history and native PNG with the [scoped container SAS](../benchmark-storage/README.md) |
| `comment` | CI only: re-verify public artifacts, then render and append a new bot report; identical-attempt retries only verify |
| `retention` | List, or with `--apply` delete, this producer's blobs older than 30 days |
| `run` | Local: `measure`, `report` and `render` in one go |

Run a real SF10 comparison of your pushed `HEAD` against `main` in the devcontainer:

```bash
npx --no-install nx run ivm-bench:run
npx --no-install nx run ivm-bench:run -- --scale-factor 100 --main <sha>
```

Results stay on disk under `target/ivm-bench/runs/<comparison>/` (Parquet, `report/comment.md`, `exports/diff.png`). A local run never publishes or comments; GitHub reads go through your `gh` login. The same `CommentRenderer` generates local previews and the posted Markdown. `comparison.json` records the ivm-bench, website and browser-image pins, so `report` and `render` reuse them for a saved run even after `pins.json` moves on; a measurement the current CLI refuses, such as one with another dbt thread count or batch set, can still be reported from its recorded `tooling_sha`. Add commands by registering a `Command` in a module under `ivm_bench/commands`.

`measure`, `cleanup` and `render` share one lease per Docker engine. A live or unverified owner means busy (exit 75). Local measurements reclaim only their own leftovers once the workspace lock is free. The next lease holder removes abandoned site previews.

The measurement job's `always()` cleanup step can race the cancelled command. It waits for its own labelled lease holder to exit, then takes the lease before stopping its harness and removing its run-labelled containers and networks. It cannot evict a live holder or clean a different attempt.

If cancellation interrupts cleanup, the next CI `measure` checks the workspace's `.paired-owner` against the harness name, checkout and Docker run labels. GitHub must confirm the exact measurement job on this runner and its workflow attempt have finished. The CLI can wait for the attempt to finish after the job exits (nine 10-second waits); elapsed time is never proof. A surviving lease also needs matching ownership labels and an absent controller container. A lease without that evidence is never forcibly reclaimed. The CLI checks for survivors before admitting a new measurement.

## Artifacts and trust boundary

The bot links one `<full-head>.parquet` in the public `ivmbench/parquet-openivm-spark` container, the exact main/PR execution pair in the live diff view, and one immutable website export (`<full-head>.<run>.<attempt>.diff.png`). The Parquet still contains exactly two executions. A separate immutable `<full-head>.<run>.<attempt>.history.json` (`openivm.spark-main-history/1`) binds the ordered samples and limits to that comparison, main and PR SHAs and exact Parquet SHA-256. Publication verifies the history before replacing a head-named Parquet that may be part of the sample. Retrying that measurement reuses the frozen history even if publication stopped between these writes.

Both preview and live links use `?data=<encoded public Parquet URL>&history=<SHA-256 of the exact JSON bytes>#openivm/diff?...`. The site derives the sibling path; no storage credentials are sent. The exporter passes `--view diff --layout compact --expected-history-sha256 <digest>`. Its receipt must attest that layout, both execution IDs and tested SHAs, the comparison, exact Parquet digest and ETag, `history_sha256`, renderer commit, and PNG digest and dimensions. Full-page or Overview images cannot substitute for the native compact diff. Local previews and old receipts without history retain their original format.

Each delivered run/attempt/head gets a **new** bot comment. Historical comments are never patched or deleted. Retrying an identical attempt verifies that the exact marker and body already exist; conflicting content or duplicate identities fail rather than overwrite history. An eligible newer run may replace the head-named Parquet, so each comment records its measured revisions and the Actions artifacts (Parquet, `report.json`, comment, renderer receipts) preserve that attempt. The container's CORS rules must admit `HEAD` and `GET` from `https://openivm.org` and from the renderer's preview origin `http://127.0.0.1:4175`, allow the `If-Match` request header (a single `Range` is CORS-safelisted, so browsers do not preflight it) and expose `ETag` and `Content-Range`; before it builds the site, rendering replays those browser requests from both origins.

Local replay binds `comparison.json` to the requested run directory and requires its benchmark, renderer and image pins to match the executing checkout's `pins.json`. Use an independently trusted tooling checkout with matching pins, never a revision selected solely by the archive. Replay serves archived Parquet from disk, even when the measurement originated in CI; local reports use relative artifact links. Local `render` rejects `--etag` and `IVM_BENCH_SNAPSHOT_ETAG` rather than pretending to verify a public version. CI still requires the published blob and its exact strong ETag; replay never relaxes publication checks.

Each stage is a separate job. Measurement, report, rendering and comment delivery receive no storage credentials. Only the publish and retention steps receive `BASE64_ENV`; see [container SAS and renewal](../benchmark-storage/README.md). Only delivery can write to the PR. Measurement re-checks the live PR with a read-only token before it starts (re-running failed jobs skips resolve) and every two minutes while it runs. Every job checks out the exact PR head and the CLI refuses to run from any other commit. Downloaded artifacts are data: each stage rebuilds the comparison identity from the Actions context and checks it. Storage jobs never run renderer or candidate output, and the pinned ivm-bench publisher installs without lifecycle scripts or credentials. Python dependencies come from hash-locked wheels (`requirements.txt`; regenerate it from `requirements.in`). PRs use `pull_request`, never `pull_request_target`, so forks get no benchmark and no secrets.

Advance the `benchmark` and `renderer` pins only to reviewed commits whose interfaces were tested.

Scheduled and manual runs on `main` perform 30-day retention only, by last-modified time. A blob is deleted only if its metadata marks this producer and a matching run and attempt and its name is canonical; deletion is conditional on the listed ETag. History also requires matching head, role and digest metadata. Nothing touches the historical `parquet` container.

## Required-check rollout (repository administrator)

Do not require a check that exists only on a feature branch. Once this workflow is on `main` and has reported successfully on a same-repository PR, edit the ruleset **main: require PR and strict passing CI** (**Settings → Rules → Rulesets**). Under **Require status checks to pass**, add **ivm-bench report delivery**, source **GitHub Actions** (integration ID `15368`). Keep **Nx verify (spark-3.5)**, **Nx verify (spark-4.1)** and **Identical test inventory**. Never require an intermediate job or a timing threshold. Draft and fork PRs report this check as skipped, like the `gci` checks on drafts, so activation strands no PR: a draft cannot merge and is measured once marked ready, but a fork is never measured, so its skipped check is not a report. Retention runs and title or body edits report a differently named job and never supply it. An attempt that finds its PR no longer current (closed, drafted, retargeted or superseded) stops, and its skipped delivery is named **ivm-bench report delivery (not measured)**, so it never supplies the check; the current head's own run does.

With strict enforcement, each merge makes other open PRs stale and every update reruns a multi-hour benchmark. Accept that cost or adopt a merge queue, which also needs a `merge_group` trigger.

Confirm the four contexts after activation:

```bash
gh api repos/openivm/openivm-spark/rules/branches/main \
  --jq '.[] | select(.type=="required_status_checks") | .parameters.required_status_checks[].context'
```
