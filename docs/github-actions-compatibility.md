# GitHub Actions compatibility

`belt ci` reads the workflows in `.github/workflows` and runs their jobs on
your machines through the embedded [local-ci](../crates/local-ci) engine. It
is **not** a GitHub Actions runner:

- Jobs run directly on the worker host, as the worker's user. They do not run
  in a runner VM. Only a job with `container:` runs in a Docker container.
- Third-party actions are not executed (local composite actions are
  expanded; see [Other actions](#other-actions)).
- Only `GITHUB_TOKEN` is available as a secret.

This page lists what `belt ci` runs, skips and refuses. It describes the
`main` branch, which is at 0.7.0.

## The most important difference: skipped is not failed

When `belt ci` cannot reproduce a step, it **skips** the step and goes on.
This covers unknown actions, `secrets.*` and steps that publish or deploy. The
job, and the run, can still **pass**, and the GitHub commit status is posted
as `success`. The same holds for jobs that are skipped as a whole
(a reusable workflow that is not a local file). Skipped steps are listed in the step
results (`belt show <task>`), not in the job line.

Read a green `belt ci` as "every step that belt could run passed", not as
"GitHub Actions will pass".

## Summary

| Feature | Status |
|---|---|
| `on: push`, `on: pull_request`, `on: pull_request_target` | Supported (see [Events](#events-and-filters)) |
| `workflow_dispatch`, `schedule`, `workflow_call`, `release` and other events | The workflow is not triggered; the reason is shown |
| `branches`, `branches-ignore`, `paths`, `paths-ignore`, PR `types` | Supported |
| `jobs.<id>.runs-on` | Parsed; not used to choose a worker (see [runs-on](#runs-on)) |
| `needs`, job `if:`, step `if:` | Supported |
| `strategy.matrix` (`include`, `exclude`, `fail-fast`, `max-parallel`, `fromJSON` from `needs`) | Supported |
| `run:` steps | Supported (`bash`, `sh`, `python`, custom shell with `{0}`) |
| `env`, `defaults.run`, `working-directory`, `timeout-minutes` | Supported |
| Step `continue-on-error` | Supported |
| Job `continue-on-error` | Parsed, **not applied** |
| `services:` | Supported with Docker (`image`, `env`, `ports`, `options`) |
| `container:` | Supported with Docker (see [Services and containers](#services-and-containers)) |
| `concurrency:` | Job `group`: jobs of one group run one after another on a machine. `cancel-in-progress` and workflow-level `concurrency:` are read, not applied |
| `permissions:`, `environment:` | Ignored |
| `actions/checkout` | Skipped: the workspace already is the captured source |
| `actions/cache` (`/restore`, `/save`) | Supported, on the worker's disk |
| `actions/upload-artifact@v4`, `actions/download-artifact@v4` | Supported within one run |
| `actions/setup-*` and other setup actions | Version check; the version becomes a requirement (see [Setup actions](#setup-actions-and-toolchains)) |
| Local composite actions (`uses: ./path`) | Supported: expanded before planning (see [Other actions](#other-actions)) |
| Other actions (JavaScript, Docker, marketplace composite) | **Skipped**, never executed |
| Local reusable workflows (`jobs.<id>.uses: ./.github/workflows/x.yml`) | Supported (see [Other actions](#other-actions)); any other `uses:` on a job is skipped |
| `secrets.GITHUB_TOKEN`, `github.token` | Supported, from the worker's `gh auth token` |
| Other `secrets.*` | **Not supported**: the step is skipped (`local-ci run --secrets-file` gives them outside belt; see [Secrets and tokens](#secrets-and-tokens)) |
| `vars.*`, `inputs.*` | Always empty in `belt ci` |
| `$GITHUB_OUTPUT`, `$GITHUB_ENV`, `$GITHUB_PATH` | Supported |
| `$GITHUB_STEP_SUMMARY` | The file exists, but `belt ci` discards its content |
| `$GITHUB_STATE`, `::save-state::`, `::set-output::` | Not supported |
| `::add-mask::` | Supported |
| `::group::`, `::error::`, `::warning::`, `::notice::`, `::debug::` | Not interpreted; shown as plain log lines |
| `hashFiles()` | Supported in `if:`, `run:`, `env:`, `with:` and job `outputs:`, from the files of the workspace |
| Commit status | Posted through `gh` (context `local-ci`) |

## Events and filters

- **Triggering events.** Only `push`, `pull_request` and `pull_request_target`
  trigger a workflow. `pull_request_target` behaves exactly like
  `pull_request`, without its special secrets or checkout of the base. A
  workflow with only other events is skipped with the reason
  `only <events>`.
- **Choosing the event.** The triggers are tried in the order of `on:`, and
  the first that passes decides. A workflow listing both `push` and
  `pull_request` runs once, as whichever comes first.
- **`pull_request` `types`.** The workflow runs when `types` is empty or
  includes `opened`, `synchronize` or `reopened`.
- **`branches` and `branches-ignore`.** For `pull_request` they are matched
  against the base branch. That is `--base <branch>`, or else the default
  branch of `origin` (`origin/HEAD`). With neither, a workflow with a branch
  filter is refused. For `push` they are matched against the current branch.
- **Tags.** `push` with only `tags` or `tags-ignore` is skipped; tag pushes
  are not simulated.
- **`paths` and `paths-ignore`.** These support `**`, `!` negation and
  last-match-wins. They compare your captured source with its merge base on
  `origin/<base>`. If the changed files cannot be determined, a workflow with
  a `paths` filter is refused, not guessed. `--all` ignores `paths` and
  `paths-ignore` (but not `branches` or `types`).
- **No matching workflow.** A commit that triggers no job is an error
  (`the plan has no task`).
- **Disabled workflows.** Workflows disabled on GitHub are not detected; they
  run like any other.

`belt ci` has no options to select a single workflow or job.

### The `github` context

Available: `event_name`, `sha`, `ref` (`refs/pull/0/merge` for pull
requests, else `refs/heads/<branch>`), `ref_name`, `head_ref`, `base_ref`,
`repository` and `repository_owner` (from `origin`), `workflow`, `job`,
`run_id` (`0`), `run_number` (`0`), `run_attempt` (`1`), `actor`
(`local-ci`), `server_url`, `api_url` and `workspace`.

`github.event` is minimal. For pull requests it holds the number (`0`), the
head ref and SHA, the base ref, `draft: false` and `action: synchronize`. Fields such as the
pull request title, labels or author are absent.

These environment variables are set: `CI`, `GITHUB_ACTIONS`,
`GITHUB_WORKSPACE`, `GITHUB_REF`, `GITHUB_REF_NAME`, `GITHUB_HEAD_REF`,
`GITHUB_BASE_REF`, `GITHUB_EVENT_NAME`, `GITHUB_REPOSITORY`,
`GITHUB_WORKFLOW`, `GITHUB_JOB`, `GITHUB_RUN_ID`, `GITHUB_RUN_NUMBER`,
`GITHUB_SHA`, `RUNNER_OS` and `RUNNER_TEMP`. `GITHUB_EVENT_PATH` and
`GITHUB_ACTOR` are not set.

## Jobs

### runs-on

`runs-on` is read but does **not** choose a worker. A job with
`runs-on: ubuntu-latest` can run on a Mac, and `windows-latest` is not
refused. `runner.os` and `RUNNER_OS` report the OS of the worker that runs
the job, and the job carries a note such as `ran on macOS, not Linux`.

**OS matrices.** For a static matrix whose legs differ only in their OS
label, and whose steps do not read that label, a leg for another OS can be
skipped. The skip reason is that the same steps ran as another leg on this
host. Which leg is skipped depends on where the legs were placed. Legs of a
dynamic (`fromJSON`) matrix all run as they are.

A workflow cannot pick a particular worker or kind of machine. To keep a
project's tasks on one OS or architecture, set `[execution] requires` in
`.belt.toml` (for example `requires = ["linux"]` or `["arch:aarch64"]`).
It applies to every task of the run.

### needs, if and expressions

- **`needs`.** Supported, with `needs.<id>.result` and
  `needs.<id>.outputs.*`, also across workers. A matrix job counts as one job.
- **Status functions.** `success()`, `failure()`, `cancelled()` and
  `always()`. `success()` is false when a needed job was skipped.
- **Other functions.** `contains`, `startsWith`, `endsWith`, `format`, `join`,
  `toJSON`, `fromJSON` and `hashFiles`. Any other function or context is an
  error, never a silent `false`.
- **Step contexts.** `github`, `env`, `matrix`, `strategy`, `needs`, `steps`,
  `runner`, `job` (with `job.services.<id>.ports`), `inputs` (empty), `vars`
  (empty) and `secrets`.
- **Job `if:` in plans with a matrix.** It may use only `needs`, `vars`,
  `inputs`, the listed `github` fields, literal property access and the
  functions above other than `hashFiles`.

### Matrix

`strategy.matrix` supports:

- Scalar and array axes, `include` and `exclude`.
- `fail-fast` (default `true`). A failing leg stops the legs that have not
  started.
- `max-parallel`, applied across all workers. `0` is an error.
- `strategy.job-index` and `strategy.job-total`.
- A matrix built with `fromJSON(needs.<job>.outputs.<name>)`, expanded when
  that job ends.

A matrix with no combinations is an error. Legs are spread across workers
only when the job's `env` sets `BELT_CI_SPREAD_MATRIX: "1"`.

### Timeouts and errors

- **`timeout-minutes`.** Applies to jobs and steps, and may be fractional. An
  expression is ignored, and the default applies. The default job timeout is 360 minutes. When a
  job's time runs out, later steps do not start, even `always()` ones.
- **`[execution] timeout_seconds`.** In `.belt.toml`, it caps each attempt.
- **Step `continue-on-error`.** The step's outcome is `failure` and its
  conclusion `success`.
- **Job `continue-on-error`.** It is accepted but not applied: a failing job
  fails the run.

## Steps

### run

| `shell:` | Runs as |
|---|---|
| (default), `bash` | `bash --noprofile --norc -eo pipefail {0}` |
| `sh` | `sh -e {0}` |
| `python` | `python3 {0}` |
| a string containing `{0}` | split like a shell command line, `{0}` replaced by the script path |
| anything else (`pwsh`, `cmd`, `powershell`) | step error `unsupported shell` |

`working-directory` and `defaults.run` (`shell`, `working-directory`) work at
the workflow and job level. `env` works at the workflow, job and step level,
and the innermost wins.

**Steps that are not run.** To keep a local run from changing anything
outside your machine, a step is skipped when its script does any of these:

- Pushes or publishes: `git push`, write commands of `gh`, `npm publish`,
  `cargo publish`, `docker push`.
- Deploys: `terraform apply`, `kubectl` writes, `helm install`,
  `serverless deploy`, `firebase deploy`, `vercel`, and similar commands.
- Installs system packages: `sudo`, `apt-get`, `brew install` of a missing
  formula.

The reasons shown are `pushes, publishes or deploys` and
`installs system packages`. A `git push` that is not caught goes to a
nonexistent URL.

### Setup actions and toolchains

| Action | What happens |
|---|---|
| `actions/setup-node`, `actions/setup-python`, `actions/setup-go`, `actions/setup-java`, `ruby/setup-ruby`, `subosito/flutter-action`, `dart-lang/setup-dart`, `dtolnay/rust-toolchain` | The step checks that the tool runs. A missing tool is an error; a different version passes with a note. |
| The same actions, plus `pnpm/action-setup`, `maxim-lobanov/setup-xcode`, `actions-rust-lang/setup-rust-toolchain` | Their version inputs (`*-version`, `*-version-file`, `toolchain`) become requirements of the task. Workers resolve them and, where possible, install them. |
| `taiki-e/install-action`, the `components:` of the Rust toolchain actions | The step is skipped; the tools become requirements that the worker must meet. |
| `Swatinem/rust-cache` and other `*/rust-cache` | Skipped; belt caches `target/` itself. |
| `oven-sh/setup-bun`, `astral-sh/setup-uv`, `jdx/mise-action`, `pnpm/action-setup` | The step checks that `bun`, `uv`, `mise` or `pnpm` is there and, when the action names a version, that this version is. belt does not install it in this step. |
| `dtolnay/rust-toolchain` (`toolchain`, `components`, `targets`) | The step checks that the toolchain, components and targets asked for are there. |

Version files such as `.node-version`, `.nvmrc`, `.tool-versions`,
`rust-toolchain.toml` and `package.json` `engines` are read too. Missing
versions are installed through the worker user's own `mise` (Node.js, Python,
Go, Ruby) or `rustup`. belt does not install `mise`, Xcode, Docker or system
packages. Details: [toolchain-adapters.md](toolchain-adapters.md).

### Other actions

Any other `uses:` is **skipped** (`action <uses>`) and produces no outputs.
This covers third-party JavaScript actions, Docker actions and composite
actions that are not in the repository. Steps that depend on its outputs see
empty values.

**Local composite actions** (`uses: ./path`, with `action.yml` or
`action.yaml` and `runs.using: composite`) are expanded before planning. This
includes their `inputs` and defaults, `outputs`, nested `run:` and `uses:`
steps, `continue-on-error` and `github.action_path`.

- Nesting is limited to 10 levels and a job to 1000 steps.
- A path outside the workspace (absolute, leaving through `..`, `~` or `\`)
  is refused. An action that cannot be read is skipped when the step runs.

**Local reusable workflows** (`jobs.<id>.uses: ./.github/workflows/x.yml`)
run. The called jobs join the plan as `<caller>--<job>`, and the calling job
collects the `workflow_call` outputs.

- `with:` (types, defaults, required inputs), `secrets:` (`inherit` or a map),
  `needs` and `outputs` are passed on.
- The caller's `if:` is read before every called job, in the caller's scope.
  A called job's own `if:` sees only the jobs it needs inside the called
  workflow.
- The caller's workflow-level `env` also reaches the called jobs (GitHub does
  not do this).
- A cycle, a call out of the workspace, a workflow without `workflow_call`,
  more than 4 levels, more than 256 jobs or a matrix of calls is an error of
  the calling job; the other jobs still run. A `uses:` that is not a local
  file is skipped.

## Services and containers

**`services:`** need a Docker engine that answers on the worker. Such a task
is placed only on a worker whose engine answers. If none answers, the task
waits.

- **Keys.** Only `image`, `env`, `ports` and `options` are read. `options` is
  split and passed to `docker run`. `volumes`, `credentials` and `command`
  are ignored.
- **Network.** Without `container:`, steps run on the host, not in a Docker
  network. Reach a service as `localhost:<port>`, not by its name.
- **Ports.** Ports are published on `127.0.0.1`. A declared host port, such
  as `5432:5432`, gets a free port when the workflow refers to it in a form
  belt can rewrite: `localhost:5432`, `127.0.0.1:5432` or `0.0.0.0:5432` in
  `env` or `run` scripts, a `*PORT*` variable, or `job.services`. Those
  references are rewritten to the free port, and
  `job.services.<id>.ports['5432']` gives it. Otherwise the port is published
  as declared, and parallel jobs can collide on it.
- **Readiness.** With `--health-cmd` in `options`, the job waits for
  `healthy`. Otherwise it waits until the port accepts connections, up to
  180 seconds.
- **Cleanup.** Containers are labelled and removed when the job ends.

**`container:`** is a string (the image) or a map with `image`, `env`,
`ports`, `volumes`, `options` and `credentials`. It needs a Docker engine on
the worker, so such a task is placed only on a worker whose engine answers,
as with `services:`.

- **Network.** Each job gets its own network. Its services join it under
  their service names, so inside the container they answer at their names, not
  at `localhost`. Services are not published to the host.
- **Steps.** They run with `docker exec` in the job container. The workspace
  and the tools directory are mounted at the same paths. `ports` are published
  on a free `127.0.0.1` port.
- **Cleanup.** The container, the services and the network are removed when
  the job ends, whatever the result. Networks of belt's jobs older than 10
  minutes are also swept.
- **Refused.** `volumes` may be named volumes or paths in the workspace. In
  `options`, `--network`, `--net`, `--pid`, `--rm`, `--name`, `--detach`,
  `-v`, `--volume`, `--mount` and `--volumes-from` are refused.
- **Credentials.** They are written to a throwaway Docker config for the pull
  and removed afterwards. `docker login` is not used, so no credential store
  keeps them.
- **In a container.** Setup actions are not run (the image's own tools are
  used), and a step whose script would hold a secret is refused.

## Secrets and tokens

- **`GITHUB_TOKEN`.** `secrets.GITHUB_TOKEN` and `github.token` are the
  worker's `gh auth token`. Your own `gh` scopes apply; `permissions:` is
  ignored.
  - The token is handed to a `bash`, `sh` or `python` script over a pipe and
    never written to a file of the run.
  - It is masked as `***` in logs. A job output containing it is dropped.
- **Any other `secrets.NAME`** is empty. A step that uses it in its `run:` or
  `env:` is skipped (`uses secrets`). belt has no store of workflow secrets.
- **`vars.*` and `inputs.*`** are always empty in `belt ci`.
- **`local-ci run`.** The standalone local-ci gives `secrets.<NAME>` with
  `--secrets-file <dotenv>` (up to 1 MiB; a file readable by group or others
  draws a warning), `vars.*` with `--var KEY=VAL`, and `inputs.*` with
  `--event workflow_dispatch` and `--input KEY=VAL`. Secret values are masked
  in logs, notes and job outputs and never reach `with:` or the plan. A run
  given any of these neither reuses results nor keeps its own. `belt ci`
  cannot pass them, because belt has no safe way to carry them to the
  workers.
- **Local secret files.** Files named by `[source] secret_files` or
  `.worktreeinclude` are never sent to CI jobs.

## Outputs, environment files and workflow commands

| | Status |
|---|---|
| `$GITHUB_OUTPUT` (`name=value`, `name<<DELIMITER`) | Supported; `steps.<id>.outputs` |
| `$GITHUB_ENV` | Supported; applies to later steps of the job |
| `$GITHUB_PATH` | Supported; prepended for later steps |
| Job `outputs:` | Supported; values holding the token or a masked value are dropped |
| `steps.<id>.outcome`, `steps.<id>.conclusion` | Supported |
| `$GITHUB_STEP_SUMMARY` | A file is provided; `belt ci` discards its content (`local-ci run` keeps up to 1 MiB, masked, beside the step's log) |
| `$GITHUB_STATE`, `::save-state::` | Not provided |
| `::set-output::` | Not supported (use `$GITHUB_OUTPUT`) |
| `::add-mask::<value>` | Masks the value in the rest of the attempt's output |
| `::group::`, `::endgroup::`, `::error::`, `::warning::`, `::notice::`, `::debug::`, `::stop-commands::` | Not interpreted by `belt ci`; kept as log text (`local-ci run` keeps `::error::`, `::warning::` and `::notice::` as annotations in the step's notes) |

## Artifacts

`actions/upload-artifact@v4` and `actions/download-artifact@v4` (also `v4.x`,
or a 40-character commit SHA) work within one `belt ci` run, also across
workers.

- **Upload keys.** `name`, `path`, `if-no-files-found`, `overwrite`,
  `retention-days`, `compression-level` and `include-hidden-files`.
- **Download keys.** `name`, `path`, `pattern` and `merge-multiple`.
- **What is refused.** Other major versions, sub-actions and other keys
  (`run-id`, `repository`, `github-token`, `artifact-ids`) make the
  workflow's jobs fail before they run.
- **Paths and names.** Absolute paths, `..`, symlinks and names with
  `/ \ : " < > | * ?` are refused.
- **Order.** A download must come after its upload, through `needs:`.
- **Required uploads.** A run is not `success` while a required upload (an
  unconditional one with `if-no-files-found: error`) has not arrived.

## Caching and reuse

**`actions/cache`** is supported on the worker's own disk:

- **Restore.** The exact `key`, or else the newest entry that matches the
  first `restore-keys` prefix with one.
- **Outputs.** `cache-hit`, `cache-matched-key` and `cache-primary-key`.
- **Inputs.** `fail-on-cache-miss` and `lookup-only`.
- **Save.** When the job passes and the key was not an exact hit.
- **Scope.** Repository, OS, architecture and `path`. The total is capped at
  4 GiB.
- **Failures.** Apart from `fail-on-cache-miss` and invalid `with:` values,
  a cache failure never fails the job.

The Rust `target/` directory and the `node_modules` of plain install steps are cached
automatically. `LOCAL_CI_NO_BUILD_CACHE` and `LOCAL_CI_NO_NODE_CACHE` in the
worker's environment turn this off.

**Result reuse.**

- **Whole runs.** A run whose source, plan, requirements, frozen toolchains
  and belt build match an earlier passed run is reported again. belt prints
  `belt ci: reusing run <id>`, and `--json` shows `"reused": true`. A newer
  failure with the same key prevents reuse.
- **Units of jobs.** Jobs linked by `needs`, artifacts or
  local actions form a unit. A unit that passed within 24 hours with the same
  inputs is reported from that run (`[reused from <run>]`), and only the rest
  runs.
  - With `paths` filters, a unit's inputs are the files those filters take
    in, plus root files, `.github/`, every `package.json` and the base.
    Otherwise they are the whole source.
  - Plans with a matrix are reused only whole.
  - Jobs whose `run:` scripts mention `audit` (as a word, not `--no-audit`),
    `advisor` or `osv-scanner` are never reused on their own.
- **Turning it off.** `belt ci --no-cache` runs everything. In `.belt.toml`,
  `[ci] no_cache = ["ci.yml", "ci.yml:e2e"]` always runs the listed
  workflows or jobs.

## Sharding test jobs

When there is more than one slot in total (workers × `max_active_task`),
`belt ci` can split a test job into shards that run on different workers.

- **Recognized runners.** `cargo test`, `vitest`, `jest`, `playwright test`
  and `cypress run`. `cargo nextest` is not recognized.
- **What a job must look like.** Exactly one such test step, no matrix, no
  `container:`, and only installers and setup actions besides it.
- **What prevents a split.** Name filters or tags, coverage flags, shell
  metacharacters, services, servers, ports or database tools.

Playwright and Cypress jobs are split only when `.belt.toml` declares how
their shards stay independent:

```toml
[[ci.sharding]]
workflow = ".github/workflows/browser.yml"
job = "browser"
isolation = "Each attempt creates a private database and browser profile."
allow_retry = true   # running a failed shard again is safe
```

`belt ci plan --run <run-id>` shows the shards, their test counts and why a
job stayed whole.

## Commit status

`belt ci` posts the result to GitHub with your own `gh` login (`gh api …
/statuses/<sha>`). `GH_HOST` is honored for GitHub Enterprise Server. It posts
only when all of these hold:

- `origin` is the GitHub repository the source was captured from.
- The run tested a commit: either a clean worktree whose tree equals `HEAD`,
  or `--snapshot commit`.
- No submodule is dirty.

The context is `local-ci` unless you pass `--status-context`. States are
`success`, `failure` or `error`, with a description such as
`success: pass 12 / fail 0 / error 0 / skip 2`. A failed or skipped post
never changes the exit code.

- `--no-status` turns posting off.
- `belt ci status <run> --post` posts again.

## Project configuration

`belt ci` reads `.belt.toml` from the captured source. For the keys they
share, it falls back to a legacy `.local-ci.toml`:

- `workflows-dirs`
- `[source] include`, `exclude` and `secret_files`
- `no-cache`

Keys that affect CI:

```toml
schema_version = 1

[ci]
workflows_dirs = [".github/workflows"]   # default
no_cache = ["e2e.yml"]                   # always run these workflows or jobs

[[ci.sharding]]
workflow = ".github/workflows/browser.yml"
job = "browser"
isolation = "..."
allow_retry = true

[execution]
timeout_seconds = 3600   # cap for each attempt
```

`[ci] status_context` and `[ci] unsupported` are accepted but have no effect
on `belt ci` today. Unknown keys are errors.
