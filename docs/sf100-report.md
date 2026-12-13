# Reviewing the SF100 performance report

**Green means the benchmark ran and its report was delivered, not that the PR is fast.** Review the signed changes (PR minus main), the two live views and the exported images. A red cross is an advisory timing signal; it cannot fail CI. A failed stage, missing model, mismatched input, stale snapshot, bad export, or undelivered comment *does* fail CI.

## What ran

For a same-repository, non-draft PR targeting `main`, `SF100 performance report` starts independently of the Spark 3.5/4.1 unit and inventory workflow. Like GCI, drafts allocate no self-hosted runner: marking a PR ready starts the benchmark, and converting it back to draft cancels an in-progress run. It resolves `main` once and uses the event's full PR **head** SHA, never the synthetic merge commit. It uses pinned ivm-bench and openivm-site commits. The measurement job stays on one `openivm-spark-azure` runner:

1. Prepare both Spark 4.1 OpenIVM assemblies and native bundles using their respective Spark/OpenIVM/LPTS pins. No compilation overlaps either measured pass.
2. Generate standard SF100 TPC-DI data (100/1/2 batch mix). Run vanilla Spark as a warm-up. There is no DuckDB workload; OpenIVM's native compiler is part of the Spark bundle.
3. Measure main B1/B2/B3 and then PR B1/B2/B3 once each, with the same verified inputs and configuration, and fresh mutable state for each leg. No historical main timings or duplicate vanilla rows are used. The order can warm host caches; these are not two pre-warmed OpenIVM JVMs.

The measurement holds one runner from the shared three-instance `openivm-spark-azure` pool for the whole run, which can take hours. The required `gci` jobs use the same pool, so several PRs benchmarking at once delay unit CI. There is no cross-PR limit: a shared concurrency group would discard other PRs' pending measurements. If this contention matters, give SF100 its own pool and label rather than lowering the shared pool's capacity.

The public snapshot and report identify the actual runner, tool revisions, validation mode and the effective Delta MERGE settings, which must be identical for both passes. The SF100 timings do not establish query correctness when parity checking is disabled. See the existing unit/parity checks for separate evidence.

## Reading the numbers

E2E is the sum of three `engine_batch.duration_s` values per execution. It excludes setup, builds, vanilla warm-up, rendering and publication. Queries use `model.execution_time_s`, matched on the exact model ID and batch within each Spark OpenIVM execution. The mean is over the same matched query set on both sides; a sum of overlapping model times is not engine wall time.

The absolute change is `PR - main`. The relative change is `100 * (PR - main) / main` only for a positive baseline. Slower means the increase **exceeds both** 15% of main and one second per query (five seconds for E2E); improvements use the same test in the other direction. Equality is within margin. A zero baseline has no percentage verdict. Inspect the raw changes even within the margin: two single passes cannot establish statistical significance.

## Artifacts and trust boundary

The bot links one `<full-head>.parquet` in the dedicated `ivmbench/parquet-openivm-spark` public container, the main/PR live views, and both actual website PNG downloads. Each image is immutable for that measurement attempt: `<full-head>.<run-id>.<attempt>.main.png` and `<full-head>.<run-id>.<attempt>.pr.png`. The canonical Parquet can be replaced only by an eligible run, so archive its SHA-256 and the Actions artifacts to reproduce a particular attempt. Artifacts include `report.json`, the comment, and renderer receipts in addition to the Parquet and images.

Candidate and website execution have no storage key or PR-write token. Publishing, cleanup, and comment delivery run on separate GitHub-hosted jobs; credentialed steps use immutable tooling, not scripts from the candidate or renderer output. The site CLI must exercise the real Export to PNG action against the public bytes and assert the selected role, execution, SHA, and digest. The bot checks current head/attempt and reads its comment back. PR runs use `pull_request`, never `pull_request_target`; forks do not get a benchmark or secrets. As with other same-repository Actions workflows, authors with permission to change trusted workflow YAML are within the repository's trust boundary.

The initial `BENCH_SHA` is the tested ivm-bench feature commit. After that change is on ivm-bench main, advance the pin to a reviewed main commit; if switching to tracking its main, resolve the ref **once** in the resolve job and pass that SHA to every consumer. Likewise advance `SITE_SHA` only after testing its real export interface. `TOOLS_SHA` is the immutable Spark reporting-tool revision used by credentialed stages. Change tooling in one commit, then update the workflow pin to that commit, rather than executing arbitrary candidate tooling with credentials. The unprivileged test job fails if the pinned `tools/sf100` differs from the PR head's tested copy. Python dependencies are installed from hash-locked wheels only; regenerate a lock with the command in its header after editing the matching `.in` file.

The scheduled and manual workflow on `main` performs 30-day retention only. Age is the object's last modification time, not the age of either tested commit. Cleanup requires producer ownership in Azure **blob metadata** (not an index tag), a matching run and attempt, and a canonical object name; deletion uses the listed ETag so it cannot remove an object refreshed after enumeration. No job in this workflow deletes from the historical `parquet` container or updates `_server.parquet`.

## Required-check rollout (repository administrator)

Do **not** make a feature-branch-only workflow mandatory. Once this workflow is on `main` and has reported successfully on a same-repository PR, edit the existing repository ruleset **main: require PR and strict passing CI** under **Settings → Rules → Rulesets**. Under **Require status checks to pass**, add **SF100 report delivery**, source **GitHub Actions** (integration ID `15368`). Keep strict/up-to-date enforcement and **Nx verify (spark-3.5)**, **Nx verify (spark-4.1)** and **Identical test inventory**. Do not select an intermediate benchmark job or use a timing threshold as a required check.

With strict enforcement, every merge to `main` makes other open PRs stale. Updating a PR creates a new head and a new multi-hour benchmark, so merging N queued PRs costs about N benchmark cycles. Accept that cost, or adopt a merge queue first; a merge queue also needs a `merge_group` trigger that this workflow does not have yet.

Confirm the four contexts after activation without changing them:

```bash
gh api repos/openivm/openivm-spark/rules/branches/main \
  --jq '.[] | select(.type=="required_status_checks") | .parameters.required_status_checks[].context'
```
