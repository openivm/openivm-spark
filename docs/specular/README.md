# Check OpenIVM contracts with Specular

[Specular 1.7.1](https://github.com/mdrakiburrahman/Specular/tree/683ed948f186c992d2eb7473132e827bc494efb4)
uses an agent to build a TLA+ model, collect implementation traces and investigate
counterexamples. The Linux amd64 image includes the CLI, Maven, TLC and Python
tools, **not** an agent login or a running campaign. The `specular` launcher
selects JDK 21 for its process tree only. The shell still defaults to JDK 17
and Nx selects the JDK for each Spark target.

## Check the tools (no agent)

In the attached devcontainer, run `specular --version` and `specular setup --check`.
Or, from a [bootstrapped WSL/Linux host](../devcontainer/headless-operations.md):

```bash
npx --no-install nx run devcontainer:up
npx --no-install nx run devcontainer:exec -- specular setup --check
npx --no-install nx run devcontainer:exec -- bash
```

> **`specular: command not found` after upgrading?** `devcontainer:up` can
> reuse a container built from the old image. First save any container-only
> work, including `~/.specular/runs`, outside the container. In VS Code, use
> **Dev Containers: Rebuild Container**. For headless use, run
> `npx --no-install nx run devcontainer:down` on the host, then repeat the
> `devcontainer:up` and `setup --check` commands above.

Run the remaining commands in that **container** shell. The image runs
`specular setup --tools-only` as `vscode` at build time. Keep the default
`~/.specular` visible; changing `SPECULAR_HOME` or mounting over it hides the
prepared runtime. `--check` can succeed with no agent configured or signed in.

## Preview one contract

Choose one guidance file and one target per run. A preview writes metadata and
prints the phase commands; it does not create a private copy or run an agent.

| `scope` | Contract |
| --- | --- |
| `cdf-refresh` | [Strict CDF refresh, clock and maintenance](cdf-refresh.md) |
| `catalog-recovery` | [Publication, restore and cleanup](catalog-recovery.md) |
| `streaming-lifecycle` | [Checkpoint replay and dependency lifecycle](streaming-lifecycle.md) |

Start at the repository root in a full clone. Use a clean, standalone copy of
the committed revision **outside** the runs directory. Do not point Specular
at a linked worktree, partial clone, submodule tree or nested repositories.
Even ignored files, including credentials and build outputs, can be copied.

```bash
root=$(git rev-parse --show-toplevel)
source_dir=$(mktemp -d "$HOME/openivm-source.XXXXXXXX")
git clone --no-local --no-checkout "$root" "$source_dir"
git -C "$source_dir" switch --detach "$(git -C "$root" rev-parse HEAD)"
git -C "$source_dir" status --short --ignored   # expect no output

scope=cdf-refresh
id="$scope-$(date -u +%Y%m%dT%H%M%SZ)"
args=(--agent=copilot-cli --artifact="$source_dir" --keep-original
      --guidance="$root/docs/specular/$scope.md"
      --max-parallel=1 --max-turns=4 --max-repair-rounds=1
      --policy-retries=0 --transient-resumes=1
      --tlc-worker-limit=2 --tlc-memory-limit=4G
      "$scope|openivm/openivm-spark|Scala|Spark SQL and Delta Lake")
specular run --dry-run --run-id="$id-preview" "${args[@]}"
```

## Opt in to a live run

Use a disposable, trusted environment. The Copilot adapter runs autonomously
with broad command permissions. `--keep-original` isolates edits, **not**
access to files, the Docker socket or the network. These per-run limits bound
concurrency, continuations, retries and TLC resources, not spend or elapsed
time. Allow separate memory for Spark. Neither startup nor normal CI runs an agent.

Install [Copilot CLI](https://docs.github.com/en/copilot/how-tos/set-up/install-copilot-cli)
at runtime if needed (1.0.51 or newer). In the same shell:

```bash
export PATH="$HOME/.local/bin:$PATH" COPILOT_AUTO_UPDATE=false
npm install --global --prefix "$HOME/.local" @github/copilot@1.0.129
copilot --version
copilot login --device-code
specular setup
specular setup --check
```

Choose Copilot CLI and global skills in this disposable profile. Setup links
`~/.agents/skills` and registers three user MCP servers. For noninteractive
authentication use an authorized runtime secret provider for `COPILOT_GITHUB_TOKEN`
with Copilot Requests permission, not a token in a command, source or log.
Check the model in Copilot with `/model`; omit `--model` to use that setting.
`SPECULAR_MODEL` and then `COPILOT_MODEL` take precedence if set.

**`Access denied by policy settings` on every model?** An inherited
`COPILOT_GITHUB_TOKEN` takes precedence over `copilot login`. If it selects
the wrong account, run `unset COPILOT_GITHUB_TOKEN` in the Specular shell.
`GH_TOKEN` and `GITHUB_TOKEN` can also override saved credentials. Sign in
with an approved account whose policy allows Copilot CLI and third-party MCP
servers, then confirm the model with `/model`. If access is still denied,
contact your administrator.

Only when ready to consume credits, run `specular run --run-id="$id" "${args[@]}"`.
For an interrupted conversation, keep the same profile, paths and run directory,
wait for the previous process to stop, then use `specular run --run-id="$id"`.
Do not reuse a preview ID. Save evidence before removing the container.

## Replay before reporting

Start with `~/.specular/runs/<id>/pipeline-summary.md`, `pipeline.log` and
`<scope>/.specular-output/index.md`. Review `<scope>/changes.patch`. In each
generated `<scope>/source` or confirmation copy, install the locked Nx
dependencies locally before replaying a focused case, for example:

```bash
npm ci --no-audit --no-fund
npx --no-install nx run spark-ext:test --configuration=spark-3.5 -- \
  'ivmIt/testOnly org.openivm.spark.streaming.StreamingCheckpointParitySpec'
```

Record the SHA, runtime, settings, minimal synthetic operations, captured
versions, identities, clock, expected and actual results. Compare visible rows
with **`EXCEPT ALL` both ways** on real Spark/Delta at the same input cut,
including retained history where applicable. Check progress and ownership
separately. A model trace alone, an expected refusal, an incomplete run or a
resource limit is not proof of a defect. A bounded search cannot prove absence.
