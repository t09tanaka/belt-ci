### Added

- Jobs with `container:` (an image, or a map with `image`, `env`, `ports`, `volumes`, `options` and `credentials`)
  run: the steps run with `docker exec` in the job container, on a network of the job's own where the services
  answer at their names; the workspace and the tools directory are mounted at the same paths, and the container,
  the services and the network are removed when the job ends. Volumes are named ones or paths in the workspace;
  `--network`, `--net`, `--pid`, `--rm`, `--name`, `--detach`, `-v`, `--volume`, `--mount` and `--volumes-from` in
  `options` are refused; credentials go into the `auths` of a throwaway docker config (no `docker login`, so no
  credential store keeps them). Setup actions are passed over in a container, and a step whose script would hold a secret is refused there.
- Local composite actions (`uses: ./path` with `action.yml` or `action.yaml`, `runs.using: composite`) are expanded
  before planning, with their inputs and defaults, outputs, nested `run:` and `uses:` steps and
  `github.action_path` (10 deep, 1000 steps a job). A path out of the workspace is refused.
- Local reusable workflows (`jobs.<id>.uses: ./.github/workflows/x.yml`) run: the called jobs join the DAG as
  `<caller>--<job>`, with `with:` (types, defaults, required), `secrets:` (`inherit` or a map), `needs` and the
  `workflow_call` outputs. The caller's `if:` is read before every called job, with the caller's needs; a called
  job's own `if:` reads the jobs it needs in the called workflow. A cycle, a call out of the workspace, more than 4
  levels, more than 256 jobs or a matrix of calls is the calling job's error.
- `pnpm/action-setup`, `oven-sh/setup-bun`, `astral-sh/setup-uv`, `jdx/mise-action` and `dtolnay/rust-toolchain`
  (`toolchain`, `components`, `targets`) check that the version asked for is there; `actions/checkout` takes a
  `path` in the workspace and `submodules` that are in the source.
- `hashFiles()` in `if:`, `run:`, `env:`, `with:` and job `outputs:`, from the files of the workspace (a link out of
  it is not read).
- Workflow commands: `::error::`, `::warning::` and `::notice::` (with `file` and `line`) are kept as annotations in
  the step's notes; `::group::`, `::endgroup::`, `::stop-commands::` and `::add-mask::` are read.
- `$GITHUB_STEP_SUMMARY` is kept beside the step's log as `<log>.summary.md` (masked, at most 1 MiB).
- `local-ci run --secrets-file <dotenv>` gives `secrets.<NAME>`: the values are masked in the step output as it
  is written (with the token and the `::add-mask::` values), in notes and job outputs, and never reach `with:` or
  the plan; an `actions/cache` key that holds one (through `env` or an input) is not used. `--var KEY=VAL` gives
  `vars.*`, and `--event workflow_dispatch` with `--input KEY=VAL` gives `inputs.*` (defaults from the trigger). A
  run given any of them neither reuses results nor keeps its own.
- `concurrency:` of a job: jobs of the same group run one after another on a machine; the wait counts as queue.

### Changed

- `wire::JobSpec`, `wire::StepSpec` and `wire::WorkflowSpec` carry the container, the concurrency group, the
  expanded calls and frames and the dispatch inputs; a plan without them keeps its digest.
