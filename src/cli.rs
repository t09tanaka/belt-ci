//! Command-line definition and dispatch.

use clap::{Args, Parser, Subcommand};
use serde::Serialize;

pub use crate::error::exit;
use crate::error::ErrorCode;

/// Version of the `--json` envelope.
pub const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Parser)]
#[command(name = "belt", version, about)]
pub struct Cli {
    /// Print a structured result on stdout (progress and diagnostics go to stderr).
    #[arg(long, global = true)]
    pub json: bool,
    #[command(subcommand)]
    pub command: Command,
}

/// Every argument after `belt worktree|port|traffic`, passed to the tool unchanged.
#[derive(Debug, Args)]
pub struct ToolArgs {
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "ARGS"
    )]
    pub args: Vec<std::ffi::OsString>,
}

/// `belt doctor`.
#[derive(Debug, Args)]
pub struct DoctorArgs {
    /// Also write a diagnostic archive (.tar.gz, mode 0600) to this path,
    /// with secrets, keys, tokens and home paths left out or redacted.
    #[arg(long, value_name = "PATH")]
    pub bundle: Option<std::path::PathBuf>,
}

/// `belt audit <subcommand>`.
#[derive(Debug, Subcommand)]
pub enum AuditSub {
    /// Print the audit records (oldest first), from `audit.jsonl` and its
    /// rotated files, or from the coordinator's run history.
    Export(AuditExportArgs),
}

/// `belt audit export`.
#[derive(Debug, Args)]
pub struct AuditExportArgs {
    /// Only records at or after this time: an ISO-8601 UTC time
    /// (`2026-12-01T00:00:00Z`) or a duration back from now (`90m`, `24h`, `7d`).
    #[arg(long, value_name = "ISO|DURATION")]
    pub since: Option<String>,
    /// At most this many records (the newest ones).
    #[arg(long, value_name = "N")]
    pub limit: Option<usize>,
    /// Where the records come from: the audit log files, or the runs and
    /// attempts the coordinator database still holds.
    #[arg(long, value_enum, default_value_t = AuditSource::Log)]
    pub source: AuditSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum AuditSource {
    Log,
    Db,
}

/// `belt metrics`.
#[derive(Debug, Args)]
pub struct MetricsArgs {
    /// Output format; `--json` is the same as `--format json`.
    #[arg(long, value_enum, default_value_t = MetricsFormat::Prometheus)]
    pub format: MetricsFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum MetricsFormat {
    Prometheus,
    Json,
}

/// `belt self-update`.
#[derive(Debug, Args)]
pub struct SelfUpdateArgs {
    /// Say whether a newer release exists; download nothing.
    #[arg(long)]
    pub check: bool,
    /// Install this release (X.Y.Z) instead of the newest, older ones included.
    #[arg(long, value_name = "VERSION")]
    pub version: Option<String>,
    /// Replace without asking (required without a terminal).
    #[arg(long, short = 'y')]
    pub yes: bool,
}

/// Print `error` the way a subcommand reports a failure (the `--json`
/// envelope, or a line on stderr) and return its exit code.
pub fn not_yet(json: bool, error: crate::error::ApiError) -> i32 {
    if json {
        println!(
            "{}",
            serde_json::json!({"schema_version":SCHEMA_VERSION,"ok":false,"error":{"code":error.code,"message":error.message}})
        );
    } else {
        eprintln!("error: {}", error.message);
    }
    error.code.exit_code()
}

/// `belt <subcommand> <args...>` for an embedded tool, taken from the raw
/// arguments before clap sees them, so that nothing after the subcommand
/// (not even `--json` or `--help`) is read as a belt option.
pub fn tool_passthrough(argv: &[std::ffi::OsString]) -> Option<i32> {
    let sub = argv.get(1)?.to_str()?;
    let (_, tool) = crate::workspace::embedded::SUBCOMMANDS
        .iter()
        .find(|(name, _)| *name == sub)?;
    Some(crate::workspace::embedded::run_tool(tool, &argv[2..]))
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Register the root-owned service definition for a non-root worker.
    RegisterSystemWorker {
        #[arg(long)]
        account: String,
        #[arg(long)]
        config_dir: std::path::PathBuf,
    },
    /// Run one admitted private tool installer (internal).
    #[command(hide = true)]
    ToolchainInstall {
        #[arg(long)]
        request: std::path::PathBuf,
        #[arg(long)]
        binding: String,
    },
    /// Run the parent owner process (internal).
    #[command(hide = true)]
    Daemon(DaemonArgs),
    /// Configure the coordinator and the local worker.
    Init {
        /// Member name (defaults to the reduced short hostname).
        #[arg(long)]
        name: Option<String>,
    },
    /// Upgrade this machine's resident (both roles) to this build or another.
    Upgrade {
        /// The build to install instead of this one; it runs the upgrade.
        #[arg(long, value_name = "PATH")]
        binary: Option<std::path::PathBuf>,
        /// Also recapture the resident's PATH from the login shell; with
        /// this build already running, only the PATH changes.
        #[arg(long)]
        refresh_env: bool,
    },
    /// Watch an upgrade's commit deadline and roll it back (internal).
    #[command(hide = true)]
    UpgradeGuard {
        #[arg(long)]
        config: std::path::PathBuf,
    },
    /// Run the embedded fast-worktree: `belt worktree <args>` is `fast-worktree <args>`.
    #[command(disable_help_flag = true)]
    Worktree(ToolArgs),
    /// Run the embedded portool: `belt port <args>` is `portool <args>`.
    #[command(disable_help_flag = true)]
    Port(ToolArgs),
    /// Run the embedded task-traffic-controller: `belt traffic <args>` is `task-traffic-controller <args>`.
    #[command(disable_help_flag = true)]
    Traffic(ToolArgs),
    /// Run CI for the project.
    Ci(CiArgs),
    /// Run one command and wait for its result.
    Exec(ExecArgs),
    /// Submit a command without waiting.
    Submit(SubmitArgs),
    /// List runs and tasks.
    Ls(ListArgs),
    /// Watch workers and outstanding tasks (q, Esc or Ctrl-C to quit).
    Top {
        /// Refresh interval in seconds (0.2 to 3600).
        #[arg(long, default_value = "1", value_parser = crate::service::top::interval)]
        interval: std::time::Duration,
        /// Show every open run, not only those with a task running or waiting.
        #[arg(long)]
        all: bool,
    },
    /// Show one run or task.
    Show(ShowArgs),
    /// Show logs.
    Logs(LogsArgs),
    /// Wait for completion.
    Wait(IdArgs),
    /// Request cancellation.
    Cancel(IdArgs),
    /// Retry a terminal attempt.
    Retry(IdArgs),
    /// Fetch outputs.
    Outputs(OutputsArgs),
    /// Preview placement if a command or a captured task were run again.
    Estimate(EstimateArgs),
    /// Check the setup.
    Doctor(DoctorArgs),
    /// Read the append-only audit log.
    Audit {
        #[command(subcommand)]
        command: AuditSub,
    },
    /// Print the coordinator's metrics (Prometheus text, or JSON with `--json`).
    Metrics(MetricsArgs),
    /// Print the completion script of a shell on stdout.
    ///
    /// bash: `belt completions bash > ~/.local/share/bash-completion/completions/belt`;
    /// zsh: `belt completions zsh > "${fpath[1]}/_belt"`;
    /// fish: `belt completions fish > ~/.config/fish/completions/belt.fish`.
    Completions {
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
    /// Replace this executable with a release of belt from GitHub, checked
    /// against the release's SHA-256 first.
    SelfUpdate(SelfUpdateArgs),
    /// Show this group's identity, key generations and configured members.
    Group {
        #[command(subcommand)]
        command: Option<GroupSub>,
    },
    /// Enroll a joining member using a bounded stdin request (internal).
    #[command(hide = true)]
    GroupJoinHelper,
    #[command(hide = true)]
    GroupRotateHelper,
    /// Install, show or remove a Git hook that runs `belt ci` before each
    /// push (a run that already passed is reported again at once).
    Hook {
        #[command(subcommand)]
        command: HookSub,
    },
    /// Manage workers.
    Workers(WorkersArgs),
    /// Run as a worker (internal).
    #[command(hide = true)]
    Worker(WorkerArgs),
    /// Install or control the worker service on this host (internal; run over ssh).
    #[command(hide = true)]
    WorkerService(WorkerServiceArgs),
    /// Supervise one attempt as its own process (internal).
    #[command(hide = true)]
    Supervise(SuperviseArgs),
}

/// `belt hook <subcommand>`.
#[derive(Debug, Subcommand)]
pub enum HookSub {
    /// Add the hook to this repository. A hook that is there is kept: a
    /// shell script runs the block first, anything else needs --force.
    Install {
        /// The Git hook.
        #[arg(long, value_enum, default_value = "pre-push")]
        hook: crate::service::hook::Hook,
        /// The hook runs `belt ci --all` (every workflow, whatever changed).
        #[arg(long)]
        all: bool,
        /// Move a hook that is not a shell script aside and run it after
        /// belt ci (`uninstall` moves it back).
        #[arg(long)]
        force: bool,
    },
    /// Say whether the hook is installed.
    Status {
        #[arg(long, value_enum, default_value = "pre-push")]
        hook: crate::service::hook::Hook,
    },
    /// Remove the hook's block; the rest of the hook stays.
    Uninstall {
        #[arg(long, value_enum, default_value = "pre-push")]
        hook: crate::service::hook::Hook,
    },
}

#[derive(Debug, Subcommand)]
pub enum GroupSub {
    /// Send the current key and regenerate the member worker identity, stopping its live attempts.
    SendKey { member: String },
    /// Distribute and switch to a new group key, or resume an interrupted rotation.
    RotateKey {
        #[arg(long)]
        remove: Vec<String>,
        #[arg(long)]
        skip: Vec<String>,
    },
    /// On this machine's worker, delete every record of a member that is not
    /// coming back and refuse it for good (remove it from the list first).
    Forget { member: String },
    /// Join through an existing member, registering both directions.
    Join {
        existing_member_ssh: String,
        #[arg(long)]
        ssh: Option<String>,
        #[arg(long = "move")]
        move_group: bool,
    },
}

#[derive(Debug, Args)]
pub struct DaemonArgs {
    /// Retained private service bootstrap input; absent means bounded stdin.
    #[arg(long)]
    pub input: Option<std::path::PathBuf>,
}

#[derive(Debug, Args)]
pub struct SuperviseArgs {
    /// JSON spec file written by the agent.
    #[arg(long)]
    pub spec: std::path::PathBuf,
}

#[derive(Debug, Args)]
pub struct CiArgs {
    #[command(subcommand)]
    pub sub: Option<CiSub>,
    /// Run all workflows selected by the event, ignoring changed-path filters.
    #[arg(long, global = true)]
    pub all: bool,
    /// Snapshot kind (for example `commit`).
    #[arg(long)]
    pub snapshot: Option<String>,
    /// Git ref to run.
    #[arg(long = "ref")]
    pub git_ref: Option<String>,
    /// Pull request target branch that `pull_request` branch filters and
    /// `github.base_ref` see (default: the default branch of `origin`).
    #[arg(long, global = true)]
    pub base: Option<String>,
    /// Do not post the result as a GitHub commit status.
    #[arg(long)]
    pub no_status: bool,
    /// The context of the GitHub commit status.
    #[arg(long, default_value = crate::ci::status::DEFAULT_CONTEXT)]
    pub status_context: String,
    /// Run even when an earlier run with the same source and plan passed
    /// (by default that run is reported again and nothing runs).
    #[arg(long)]
    pub no_cache: bool,
    /// Only these workflows (file name or `name:`); repeatable. A run of
    /// part of the plan posts no GitHub status.
    #[arg(long = "workflow", short = 'w', global = true, value_name = "NAME")]
    pub workflows: Vec<String>,
    /// Only these jobs (id), and the jobs they need; repeatable. A run of
    /// part of the plan posts no GitHub status.
    #[arg(long = "job", short = 'j', global = true, value_name = "NAME")]
    pub jobs: Vec<String>,
    /// Also run workflows that are disabled on GitHub (`--all` implies it).
    #[arg(long, global = true)]
    pub include_disabled: bool,
    /// Also read workflows from this directory (relative to the repository
    /// root); repeatable.
    #[arg(long = "workflows-dir", global = true, value_name = "PATH")]
    pub workflows_dirs: Vec<String>,
    /// Lines of the log of a job that failed to print under it (0: none).
    #[arg(long, default_value_t = 30, value_name = "N")]
    pub tail: usize,
    /// Also write the result as a JUnit XML report to this file.
    #[arg(long, value_name = "PATH")]
    pub junit: Option<std::path::PathBuf>,
}

impl CiArgs {
    /// The workflows and jobs the plan takes.
    pub(crate) fn selection(&self) -> crate::service::planning::Selection {
        crate::service::planning::Selection {
            workflows: self.workflows.clone(),
            jobs: self.jobs.clone(),
            include_disabled: self.include_disabled,
            workflows_dirs: self.workflows_dirs.clone(),
        }
    }
    /// Some option that selects workflows or jobs was given.
    fn selects(&self) -> bool {
        self.selection() != Default::default()
    }
}

#[derive(Debug, Subcommand)]
pub enum CiSub {
    /// Print the plan without running. A run id shows its stored partition and reasons.
    Plan {
        #[arg(long)]
        run: Option<String>,
        /// For every task, the members that would take it and, for each
        /// member that would not, why and how to fix it. Asks the running
        /// resident; starts, records and installs nothing. Exits 68 when
        /// some task is placeable on no member.
        #[arg(long, conflicts_with = "run")]
        placement: bool,
    },
    /// Show the GitHub status of a run from what was recorded of it. With
    /// `--post`, post it again (after a failed or skipped post, or a retry).
    Status {
        /// The run.
        run: String,
        /// Post the status. Without it nothing is posted.
        #[arg(long)]
        post: bool,
        /// The context to post under (default: the one the run was last
        /// posted under, else `local-ci`).
        #[arg(long)]
        status_context: Option<String>,
    },
}

#[derive(Debug, Args)]
pub struct ExecArgs {
    #[command(flatten)]
    pub execution: ExecutionArgs,
    /// Run in the current directory instead of a snapshot (on this host's
    /// worker). With `--local`, run the command right here with your
    /// environment and live output, like `task-traffic-controller exec`.
    #[arg(long)]
    pub in_place: bool,
    /// Run on this host's own worker even when others could take it.
    #[arg(long)]
    pub local: bool,
    /// Snapshot kind (for example `commit`).
    #[arg(long)]
    pub snapshot: Option<String>,
    /// Git ref to run.
    #[arg(long = "ref")]
    pub git_ref: Option<String>,
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

#[derive(Debug, Args)]
pub struct SubmitArgs {
    #[command(flatten)]
    pub execution: ExecutionArgs,
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

/// A task preview reuses its stored inputs; it does not predict remaining runtime.
#[derive(Debug, Args)]
pub struct EstimateArgs {
    #[command(flatten)]
    pub execution: ExecutionArgs,
    /// Task whose frozen commands, environment, setup and output plan would run again.
    /// Does not capture the current checkout or apply current project settings.
    /// This previews a hypothetical rerun, not remaining runtime.
    #[arg(long, conflicts_with_all = ["profile", "requires", "command"])]
    pub task: Option<String>,
    #[arg(last = true, required_unless_present = "task")]
    pub command: Vec<String>,
}

/// Placement selectors never change the worker's own active environment.
#[derive(Debug, Args)]
pub struct ExecutionArgs {
    #[arg(long)]
    pub profile: Option<String>,
    #[arg(long, value_delimiter = ',')]
    pub requires: Vec<String>,
}
impl ExecutionArgs {
    pub(crate) fn apply(
        &self,
        mut context: crate::service::context::Context,
    ) -> crate::service::context::Context {
        if let Some(profile) = &self.profile {
            context.config.profile = crate::config::Value {
                value: Some(profile.clone()),
                origin: crate::config::Origin::Cli,
            };
        }
        if !self.requires.is_empty() {
            context.config.requires = crate::config::Value {
                value: self.requires.clone(),
                origin: crate::config::Origin::Cli,
            };
        }
        context
    }
}

/// Metadata listing, ordered by canonical identifier. Cursors are exclusive.
#[derive(Debug, Args)]
pub struct ListArgs {
    #[arg(long, default_value_t = 32)]
    pub limit: u32,
    #[arg(long)]
    pub cursor: Option<String>,
}
#[derive(Debug, Args)]
pub struct ShowArgs {
    pub id: String,
    #[arg(long, default_value_t = 32)]
    pub limit: u32,
    #[arg(long)]
    pub cursor: Option<String>,
}

#[derive(Debug, Args)]
pub struct IdArgs {
    pub id: String,
}

#[derive(Debug, Args)]
pub struct LogsArgs {
    pub id: String,
    /// Keep streaming.
    #[arg(long)]
    pub follow: bool,
    /// Read a specific historical attempt belonging to the task.
    #[arg(long)]
    pub attempt: Option<String>,
}

#[derive(Debug, Args)]
pub struct OutputsArgs {
    pub id: String,
    /// Read an exact historical attempt belonging to the task.
    #[arg(long)]
    pub attempt: Option<String>,
    /// Destination directory.
    #[arg(long)]
    pub dir: Option<std::path::PathBuf>,
}

#[derive(Debug, Args)]
pub struct WorkersArgs {
    #[command(subcommand)]
    pub sub: Option<WorkersSub>,
}

#[derive(Debug, Subcommand)]
pub enum WorkersSub {
    /// Register a worker.
    Add {
        name: String,
        /// SSH destination, for example `user@host`.
        #[arg(long)]
        ssh: Option<String>,
        /// Install the worker over SSH.
        #[arg(long)]
        install: bool,
        /// Move an idle member from another group.
        #[arg(long = "move", conflicts_with = "ephemeral")]
        move_group: bool,
        /// With `--install`: the build to send, for a worker whose OS or
        /// architecture differs from this machine's.
        #[arg(long, requires = "install", value_name = "PATH")]
        binary: Option<std::path::PathBuf>,
        /// With `--install`: for a worker whose OS or architecture differs
        /// from this machine's, download this version's release build for it
        /// (checked against the release's .sha256) instead of naming one
        /// with --binary. A parent built from unreleased source names its
        /// own build with --binary instead.
        #[arg(long, requires = "install", conflicts_with = "binary")]
        download: bool,
        /// Register an ephemeral worker: started on its own host with
        /// `worker --ephemeral`, reached over SSH, never installed.
        #[arg(long, conflicts_with_all = ["install", "binary", "download"])]
        ephemeral: bool,
        /// The worker's id, when it already has one: a member set up by
        /// belt 0.7.1 or earlier (its id is its name) or one whose id a
        /// refusal named. Without it a new worker gets a generated id.
        #[arg(long, value_name = "ID")]
        id: Option<String>,
    },
    /// Start a worker.
    Start { name: String },
    /// Stop new placement; finish accepted work.
    Drain { name: String },
    /// Resume placement.
    Resume { name: String },
    /// Recapture a worker's service PATH from its user's login shell, then
    /// restart it once its accepted work has finished.
    RefreshEnv { name: String },
    /// Stop a worker.
    Stop {
        name: String,
        /// Stop immediately and cancel running work.
        #[arg(long)]
        cancel_running: bool,
        /// Stop even while other members have live work on it.
        #[arg(long)]
        all_submitters: bool,
    },
    /// Upgrade a worker.
    Upgrade {
        name: String,
        /// The build to send, for a worker whose OS or architecture differs
        /// from this machine's.
        #[arg(long, value_name = "PATH")]
        binary: Option<std::path::PathBuf>,
        /// For a worker whose OS or architecture differs from this
        /// machine's, download this version's release build for it (checked
        /// against the release's .sha256) instead of naming one with --binary.
        /// A parent built from unreleased source names its own build with
        /// --binary instead.
        #[arg(long, conflicts_with = "binary")]
        download: bool,
    },
    /// Show differences from the project requirements.
    Diff {
        /// A registered worker; every registered worker when omitted.
        name: Option<String>,
    },
    /// Sync a worker with the project requirements.
    Sync {
        name: String,
        /// Project to sync.
        #[arg(long)]
        project: Option<String>,
    },
    /// Forget a disconnected ephemeral worker or a rotated-out member after its lease and stop grace.
    Forget { name: String },
    /// Give a worker a display name, shown and accepted instead of its id.
    /// The id and everything learned under it are kept.
    Rename {
        /// The worker's id or current display name.
        target: String,
        /// The new display name; the worker's own id removes the alias.
        new_name: String,
    },
}

#[derive(Debug, Args)]
pub struct WorkerServiceArgs {
    #[arg(value_enum)]
    pub action: crate::service::worker_service::Action,
    /// With `stop`: cancel running work instead of waiting for it.
    #[arg(long)]
    pub cancel_running: bool,
    /// With `stop`: seconds to wait for accepted work to finish.
    #[arg(long, default_value_t = 600)]
    pub wait_secs: u64,
    /// With `stop`: end other members' live work too.
    #[arg(long)]
    pub all_submitters: bool,
    /// With `stop`: the coordinator id of the member that asked.
    #[arg(long, value_parser = crate::ids::CoordinatorId::parse)]
    pub submitter: Option<crate::ids::CoordinatorId>,
}

#[derive(Debug, Args)]
pub struct WorkerArgs {
    /// Start from the administrator-registered, version-independent definition.
    #[arg(long, requires = "input")]
    pub system_service: bool,
    /// Speak the protocol over stdin/stdout.
    #[arg(long)]
    pub stdio: bool,
    /// Retained private input for a foreground persistent worker.
    #[arg(long, conflicts_with_all = ["stdio", "ephemeral"])]
    pub input: Option<std::path::PathBuf>,
    /// A worker that exists only while this process runs: no service is
    /// installed, it starts clean with a fresh identity and removes its state
    /// on exit. Needs `--cluster`, `--name` and `--key-file`.
    #[arg(long, conflicts_with = "stdio", requires_all = ["cluster", "name", "key_file"])]
    pub ephemeral: bool,
    /// With `--ephemeral`: the cluster the worker belongs to.
    #[arg(long, requires = "ephemeral")]
    pub cluster: Option<String>,
    /// With `--ephemeral`: the worker name the parent registered.
    #[arg(long, requires = "ephemeral")]
    pub name: Option<String>,
    /// With `--ephemeral`: the cluster key file (absolute path, owner-only).
    #[arg(long, requires = "ephemeral")]
    pub key_file: Option<std::path::PathBuf>,
}

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub code: ErrorCode,
    pub message: String,
}

/// The `--json` envelope written to stdout.
#[derive(Debug, Serialize)]
pub struct Envelope {
    pub schema_version: u32,
    pub ok: bool,
    pub error: ErrorBody,
}

impl Envelope {
    pub fn not_implemented() -> Self {
        Envelope {
            schema_version: SCHEMA_VERSION,
            ok: false,
            error: ErrorBody {
                code: ErrorCode::NotImplemented,
                message: "this command is not implemented yet".to_string(),
            },
        }
    }
}

/// What `belt init` says to do next, on stderr after its result line.
const INIT_NEXT_STEPS: &str = "\
next: belt doctor         check that this machine is ready
      belt ci             run this project's CI (belt top shows it running)
      belt hook install   run belt ci before each git push (a passed run is reused)
";

/// Run a parsed command and return the process exit code.
pub fn run(cli: Cli) -> i32 {
    let (tool, args) = match &cli.command {
        Command::Worktree(a) => ("fast-worktree", &a.args),
        Command::Port(a) => ("portool", &a.args),
        Command::Traffic(a) => ("task-traffic-controller", &a.args),
        _ => return run_belt(cli),
    };
    crate::workspace::embedded::run_tool(tool, args)
}

fn run_belt(cli: Cli) -> i32 {
    // Neither reads the configuration nor touches the resident.
    if let Command::Completions { shell } = &cli.command {
        use clap::CommandFactory;
        clap_complete::generate(*shell, &mut Cli::command(), "belt", &mut std::io::stdout());
        return exit::SUCCESS;
    }
    if let Command::SelfUpdate(args) = &cli.command {
        let options = crate::service::self_update::Options {
            check: args.check,
            version: args.version.clone(),
            yes: args.yes,
        };
        return crate::service::self_update::command(&options, cli.json);
    }
    if matches!(
        cli.command,
        Command::Init { .. }
            | Command::Upgrade { .. }
            | Command::UpgradeGuard { .. }
            | Command::Daemon(_)
            | Command::Group { .. }
            | Command::GroupJoinHelper
            | Command::GroupRotateHelper
            | Command::Workers(_)
            | Command::Worker(_)
            | Command::WorkerService(_)
            | Command::RegisterSystemWorker { .. }
    ) {
        crate::service::sweep_start_temporaries(&process_env());
    }
    // Reads only the repository: no configuration, no resident.
    if let Command::Hook { command } = &cli.command {
        return crate::service::hook::command(command, cli.json);
    }
    if let Command::Top { interval, all } = &cli.command {
        return crate::service::top::command(*interval, *all, cli.json);
    }
    if let Command::ToolchainInstall { request, binding } = &cli.command {
        return crate::toolchain::preparation::helper_main(request, binding);
    }
    if let Command::UpgradeGuard { config } = &cli.command {
        return crate::service::init::upgrade::guard_main(config);
    }
    if let Command::Upgrade {
        binary,
        refresh_env,
    } = &cli.command
    {
        use crate::service::init::upgrade::Ran;
        return match crate::service::init::upgrade::command(
            binary.as_deref(),
            *refresh_env,
            cli.json,
        ) {
            Ok(Ran::Delegated(code)) => code,
            Ok(Ran::Here(result)) => {
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({"schema_version":1,"ok":true,"result":result})
                    );
                } else {
                    println!("upgraded {} -> {}", &result.from[..12], &result.to[..12]);
                }
                exit::SUCCESS
            }
            Err(error) => {
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({"schema_version":1,"ok":false,"error":error})
                    );
                } else {
                    eprintln!("error: {}", error.message);
                }
                error.code.exit_code()
            }
        };
    }
    if let Command::Init { name } = &cli.command {
        return match crate::service::init::command(name.as_deref()) {
            Ok(receipt) => {
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({"schema_version":1,"ok":true,"result":receipt})
                    );
                } else {
                    match &receipt.display_name {
                        Some(shown) => println!(
                            "initialized {} {shown} (id {})",
                            receipt.cluster_id, receipt.worker_id
                        ),
                        None => {
                            println!("initialized {} {}", receipt.cluster_id, receipt.worker_id)
                        }
                    }
                    eprint!("{INIT_NEXT_STEPS}");
                }
                exit::SUCCESS
            }
            Err(error) => {
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({"schema_version":1,"ok":false,"error":error})
                    );
                } else {
                    eprintln!("error: {}", error.message);
                }
                error.code.exit_code()
            }
        };
    }

    if let Command::Ci(args) = &cli.command {
        // Without `belt init`, `ci` and `ci plan` run on the embedded
        // local-ci here instead of refusing; what needs a coordinator (a
        // stored run, placement, a recorded status) still says so.
        let direct = matches!(
            args.sub,
            None | Some(CiSub::Plan {
                run: None,
                placement: false
            })
        );
        if direct
            && matches!(
                crate::service::direct::resident_status(&process_env()),
                Ok(crate::service::direct::Resident::Uninitialized)
            )
        {
            return run_ci_direct(cli.json, args);
        }
    }
    if matches!(&cli.command, Command::Ci(args) if matches!(args.sub, Some(CiSub::Plan { placement: true, .. })))
    {
        return run_ci_placement(&cli);
    }
    if matches!(&cli.command, Command::Ci(args) if matches!(args.sub, Some(CiSub::Plan { .. }))) {
        return run_ci_plan(&cli);
    }
    if matches!(&cli.command, Command::Ci(args) if matches!(args.sub, Some(CiSub::Status { .. }))) {
        return run_ci_status(&cli);
    }
    if matches!(&cli.command, Command::Ci(_)) {
        return run_ci(&cli);
    }

    if let Command::Exec(args) = &cli.command {
        use crate::service::direct::Resident;
        if direct_in_place(args) {
            return run_direct_guarded(cli.json, args);
        }
        match crate::service::direct::resident_status(&process_env()) {
            Ok(Resident::Stopped | Resident::Uninitialized) => return run_direct(cli.json, args),
            Ok(Resident::Running) => (),
            Err(error) => return direct_error(cli.json, error),
        }
    }
    if matches!(&cli.command, Command::Exec(_))
        || matches!(
            &cli.command,
            Command::Wait(_) | Command::Cancel(_) | Command::Retry(_)
        )
    {
        return run_control(&cli);
    }

    if let Command::Doctor(args) = &cli.command {
        return match &args.bundle {
            Some(path) => crate::service::doctor::bundle::command(path, cli.json),
            None => crate::service::doctor::command(cli.json),
        };
    }
    if let Command::Audit {
        command: AuditSub::Export(args),
    } = &cli.command
    {
        return crate::audit::export::command(args, cli.json);
    }
    if let Command::Metrics(args) = &cli.command {
        let format = if cli.json {
            MetricsFormat::Json
        } else {
            args.format
        };
        return crate::service::metrics::command(format);
    }
    if let Command::Group { command } = &cli.command {
        return match command {
            None => crate::service::group::command(cli.json),
            Some(GroupSub::SendKey { member }) => {
                crate::service::group::rotate::send_key_command(member, cli.json)
            }
            Some(GroupSub::RotateKey { remove, skip }) => {
                crate::service::group::rotate::command(remove, skip, cli.json)
            }
            Some(GroupSub::Forget { member }) => {
                crate::service::group::forget_command(member, cli.json)
            }
            Some(GroupSub::Join {
                existing_member_ssh,
                ssh,
                move_group,
            }) => crate::service::group::join::command(
                existing_member_ssh,
                ssh.as_deref(),
                *move_group,
                cli.json,
            ),
        };
    }
    if matches!(cli.command, Command::GroupRotateHelper) {
        return crate::service::group::rotate::helper_command();
    }
    if matches!(cli.command, Command::GroupJoinHelper) {
        return crate::service::group::join::helper_command();
    }
    if let Command::Estimate(args) = &cli.command {
        return crate::service::estimate::cli(args, cli.json);
    }
    if let Command::Outputs(args) = &cli.command {
        return crate::service::outputs::command(args, cli.json);
    }
    if let Command::Logs(args) = &cli.command {
        return crate::service::logs::command(args, cli.json);
    }

    if matches!(cli.command, Command::Ls(_) | Command::Show(_)) {
        return run_query(&cli);
    }

    if let Command::Daemon(args) = &cli.command {
        return crate::service::bootstrap::daemon_main(args.input.as_deref());
    }
    if let Command::RegisterSystemWorker {
        account,
        config_dir,
    } = &cli.command
    {
        return crate::service::worker_service::system_user::command(account, config_dir, cli.json);
    }
    if let Command::Worker(args) = &cli.command {
        if let Some(input) = &args.input {
            if args.system_service {
                return match crate::service::worker_service::system_user::start(input) {
                    Ok(()) => 0,
                    Err(error) => {
                        eprintln!("{error:#}");
                        1
                    }
                };
            }
            return crate::service::worker::main(input);
        }
        if let (true, Some(cluster), Some(name), Some(key_file)) =
            (args.ephemeral, &args.cluster, &args.name, &args.key_file)
        {
            return crate::service::worker::ephemeral::main(
                &crate::service::worker::ephemeral::Args {
                    cluster: cluster.clone(),
                    name: name.clone(),
                    key_file: key_file.clone(),
                },
            );
        }
        if args.stdio && !args.ephemeral {
            return run_worker_stdio();
        }
    }
    if let Command::Supervise(args) = &cli.command {
        return crate::supervisor::process::main(&args.spec);
    }
    if let Command::WorkerService(args) = &cli.command {
        return crate::service::worker_service::main(
            args.action,
            args.cancel_running,
            args.wait_secs,
            args.all_submitters,
            args.submitter.clone(),
        );
    }
    if matches!(&cli.command, Command::Workers(WorkersArgs { sub: None })) {
        return crate::service::workers::list_command(cli.json);
    }
    if let Command::Workers(WorkersArgs { sub: Some(sub) }) = &cli.command {
        if let Some(code) = crate::service::workers::command(sub, cli.json) {
            return code;
        }
    }
    if let Command::Submit(args) = &cli.command {
        let result = (|| -> Result<crate::service::submit::Receipt, crate::error::ApiError> {
            let env = std::env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .collect();
            use crate::service::direct::Resident;
            match crate::service::direct::resident_status(&env)? {
                Resident::Running => (),
                Resident::Stopped => {
                    return Err(crate::service::direct::not_running(
                        "submit needs a run, and no resident is running on this host",
                    ))
                }
                Resident::Uninitialized => {
                    return Err(crate::error::ApiError::new(
                        ErrorCode::NotFound,
                        "coordinator is not initialized; run belt init to start the resident",
                    ))
                }
            }
            let cwd = std::env::current_dir()
                .map_err(|e| crate::error::ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
            let context = args
                .execution
                .apply(crate::service::context::Context::discover(env, cwd)?)
                .require_existing_resident();
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(|e| crate::error::ApiError::new(ErrorCode::Internal, e.to_string()))?;
            runtime.block_on(crate::service::submit::command(
                context,
                args.command.clone(),
                None,
            ))
        })();
        return match result {
            Ok(receipt) => {
                for warning in &receipt.warnings {
                    eprintln!("warning: {warning}");
                }
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({"schema_version":1,"ok":true,"result":receipt})
                    );
                } else {
                    println!("{} {}", receipt.run_id, receipt.task_id);
                }
                exit::SUCCESS
            }
            Err(error) => {
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({"schema_version":1,"ok":false,"error":error})
                    );
                } else {
                    eprintln!("error: {}", error.message);
                }
                error.code.exit_code()
            }
        };
    }
    let envelope = Envelope::not_implemented();
    if cli.json {
        let line = serde_json::to_string(&envelope).expect("envelope serializes");
        println!("{line}");
    } else {
        eprintln!("error: {}", envelope.error.message);
    }
    ErrorCode::NotImplemented.exit_code()
}

/// This process's environment, as the commands read it.
fn process_env() -> std::collections::BTreeMap<String, String> {
    std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect()
}

/// The snapshot kind and revision of the command line over the configuration.
fn source_overlay(
    snapshot: Option<&str>,
    git_ref: Option<&str>,
) -> Result<crate::config::Overlay, crate::error::ApiError> {
    use crate::config::{model::SourceMode, Overlay};
    let invalid = |message| crate::error::ApiError::new(ErrorCode::InvalidInput, message);
    let source_mode = match snapshot {
        None => None,
        Some("worktree") => Some(SourceMode::Worktree),
        Some("commit") => Some(SourceMode::Commit),
        Some(_) => return Err(invalid("unsupported snapshot kind")),
    };
    if source_mode == Some(SourceMode::Worktree) && git_ref.is_some() {
        return Err(invalid("worktree snapshot does not accept a revision"));
    }
    Ok(Overlay {
        source_mode,
        ..Default::default()
    })
}

/// The context `ci` and `ci plan` capture and plan in: the snapshot kind and
/// revision of the command line over the configuration.
fn ci_context(args: &CiArgs) -> Result<crate::service::context::Context, crate::error::ApiError> {
    let overlay = source_overlay(args.snapshot.as_deref(), args.git_ref.as_deref())?;
    let cwd = std::env::current_dir().map_err(|_| {
        crate::error::ApiError::new(ErrorCode::InvalidInput, "command directory is unavailable")
    })?;
    let mut context = ci_context_in(process_env(), cwd, &overlay)?;
    context.ci_selection = args.selection();
    Ok(context)
}

/// Keep the code the failing step chose and say which step it was.
fn with_cause(step: &str, e: crate::error::ApiError) -> crate::error::ApiError {
    crate::error::ApiError {
        message: format!("{step}: {}", e.message),
        ..e
    }
}

fn ci_context_in(
    env: std::collections::BTreeMap<String, String>,
    cwd: std::path::PathBuf,
    overlay: &crate::config::Overlay,
) -> Result<crate::service::context::Context, crate::error::ApiError> {
    use crate::service::context::{runtime_spec, Context};
    let spec = runtime_spec(&env).map_err(|e| with_cause("coordinator configuration", e))?;
    planning(Context::load_with_overlay(env, cwd, spec, overlay))
}

fn planning<T>(loaded: Result<T, crate::error::ApiError>) -> Result<T, crate::error::ApiError> {
    loaded.map_err(|e| with_cause("planning configuration", e))
}

/// `exec --in-place --local` with nothing that needs a run: it runs here, in
/// the caller's directory and environment, whether or not a resident runs,
/// as `task-traffic-controller exec` does (spec chapter 4 and 16).
fn direct_in_place(args: &ExecArgs) -> bool {
    args.in_place
        && args.local
        && args.snapshot.is_none()
        && args.git_ref.is_none()
        && args.execution.profile.is_none()
        && args.execution.requires.is_empty()
}

/// [`run_direct`] for `--in-place --local`, under the guard that stops the
/// command tree with its caller (see `service::direct_guard`).
fn run_direct_guarded(json: bool, args: &ExecArgs) -> i32 {
    use std::io::IsTerminal;
    let run = || run_direct_with(json, args, crate::service::direct::IN_PLACE_NOTICE);
    if crate::service::direct_guard::applies(std::io::stdin().is_terminal()) {
        crate::service::direct_guard::run(run)
    } else {
        run()
    }
}

/// `exec` with no resident on this host: the command runs here (spec
/// chapter 4 and 16). The exit code is the command's.
fn run_direct(json: bool, args: &ExecArgs) -> i32 {
    run_direct_with(json, args, crate::service::direct::NOTICE)
}

fn run_direct_with(json: bool, args: &ExecArgs, notice: &str) -> i32 {
    use crate::service::direct;
    let result = (|| {
        if let Some(refusal) = direct::refusal(direct::Flags {
            snapshot: args.snapshot.is_some(),
            git_ref: args.git_ref.is_some(),
            in_place: args.in_place && !direct_in_place(args),
            profile: args.execution.profile.is_some(),
            requires: !args.execution.requires.is_empty(),
        }) {
            return Err(refusal);
        }
        let cwd = std::env::current_dir()
            .map_err(|e| crate::error::ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
        direct::run(&process_env(), cwd, args.command.clone(), json, notice)
    })();
    match result {
        Ok(outcome) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":outcome.exit_code==0,"result":outcome})
                );
            }
            outcome.exit_code
        }
        Err(error) => direct_error(json, error),
    }
}

fn direct_error(json: bool, error: crate::error::ApiError) -> i32 {
    if json {
        println!(
            "{}",
            serde_json::json!({"schema_version":1,"ok":false,"error":error})
        );
    } else {
        eprintln!("error: {}", error.message);
    }
    error.code.exit_code()
}

/// `ci`: run the frozen plan of the captured input as one run and wait for
/// it. The exit code is the run's, as with `exec`.
fn run_ci(cli: &Cli) -> i32 {
    type Ran = (
        crate::service::ci_run::CiReport,
        crate::service::bootstrap::Spec,
    );
    let result = (|| -> Result<Ran, crate::error::ApiError> {
        let Command::Ci(args) = &cli.command else {
            unreachable!()
        };
        let context = ci_context(args)?;
        let base = crate::service::planning::resolve_base(&context, args.base.as_deref())?;
        let narrowed = context.ci_selection.narrowed();
        if narrowed && !args.no_status {
            eprintln!("belt ci: posting no GitHub status: -w/-j run only part of the plan");
        }
        let spec = context.bootstrap.clone();
        let internal =
            |e: std::io::Error| crate::error::ApiError::new(ErrorCode::Internal, e.to_string());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(internal)?;
        let result = runtime.block_on(async {
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let watcher = forward_stop_signals(sender, Some("belt ci")).map_err(internal)?;
            let status = crate::service::github_status::Options {
                enabled: !args.no_status && !narrowed,
                off_reason: (narrowed && !args.no_status)
                    .then(|| "-w/-j run only part of the plan".to_string()),
                context: args.status_context.clone(),
                read_only: false,
            };
            let poster = std::sync::Arc::new(crate::service::github_status::Gh::new(&context));
            let result = crate::service::ci_run::run(
                context,
                args.git_ref.clone(),
                args.all,
                base,
                args.no_cache,
                &mut receiver,
                status,
                poster,
            )
            .await;
            watcher.abort();
            let _ = watcher.await;
            result
        });
        runtime.shutdown_background();
        result.map(|ci| (ci, spec))
    })();
    let Command::Ci(args) = &cli.command else {
        unreachable!()
    };
    match result {
        Ok((ci, spec)) => {
            let mut code = ci.report.cli_exit_code;
            let crate::service::completion::Target::Run(run) = ci.report.target.clone() else {
                unreachable!("ci waits for a run")
            };
            use crate::service::ci_run::failure;
            let unsettled = ci.jobs.iter().any(failure::unsettled);
            let details = if args.junit.is_some() || (unsettled && !cli.json) {
                failure::details(&spec, &run, &ci.jobs, args.tail)
            } else {
                vec![None; ci.jobs.len()]
            };
            if let Some(path) = &args.junit {
                let cases = failure::cases(&ci.jobs, &details);
                if let Err(e) = crate::service::ci_run::junit::write(path, run.as_str(), &cases) {
                    eprintln!(
                        "error: cannot write the JUnit report {}: {e}",
                        path.display()
                    );
                    if code == 0 {
                        code = exit::FAILURE;
                    }
                }
            }
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":code==0,"result":ci})
                );
            } else {
                print!("{}", crate::service::ci_run::render_jobs(&ci.jobs));
                print!("{}", failure::render(&ci.jobs, &details));
                println!("{run} {}", ci.report.state);
                if ci.report.cancel_requested {
                    let tasks = ci.report.snapshot.as_ref().map_or(0, |s| s.task_count);
                    eprintln!("belt ci: cancelled run {run} ({tasks} tasks)");
                }
                if let Some(status) = &ci.github_status {
                    println!("{}", crate::ci::status::render(status));
                }
                if ci.report.collection_pending == Some(true) {
                    eprintln!("collection is still pending");
                }
                if let Some(error) = &ci.report.error {
                    eprintln!("error: {}", error.message);
                }
            }
            code
        }
        Err(error) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":error})
                );
            } else {
                eprintln!("error: {}", error.message);
            }
            error.code.exit_code()
        }
    }
}

/// `ci` and `ci plan` on a machine where `belt init` was never run: see
/// [`crate::service::ci_run::direct`].
fn run_ci_direct(json: bool, args: &CiArgs) -> i32 {
    use crate::service::ci_run::direct;
    eprintln!("{}", direct::NOTICE);
    let options = direct::Options {
        selection: args.selection(),
        all: args.all,
        base: args.base.clone(),
        revision: args.git_ref.clone(),
        no_status: args.no_status,
        no_cache: args.no_cache,
        tail: args.tail,
        junit: args.junit.clone(),
    };
    let plan = args.sub.is_some();
    let result = (|| {
        if let Some(refusal) = direct::refusal(args.snapshot.as_deref(), &args.status_context) {
            return Err(refusal);
        }
        let cwd = std::env::current_dir()
            .map_err(|e| crate::error::ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
        if plan {
            let summary = direct::plan(&process_env(), cwd, &options)?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":summary})
                );
            } else {
                println!("{}", crate::ci::summary::render_text(&summary));
            }
            return Ok(exit::SUCCESS);
        }
        direct::run(&process_env(), cwd, &options, json)
    })();
    match result {
        Ok(code) => code,
        Err(error) => direct_error(json, error),
    }
}

/// `ci status <run> [--post]`: the status of a run as recorded, and with
/// `--post` posted again. Reads only; `--post` records the attempt through
/// the resident.
fn run_ci_status(cli: &Cli) -> i32 {
    let result = (|| -> Result<crate::service::status_post::Reposted, crate::error::ApiError> {
        let Command::Ci(args) = &cli.command else {
            unreachable!()
        };
        let Some(CiSub::Status {
            run,
            post,
            status_context,
        }) = &args.sub
        else {
            unreachable!()
        };
        let invalid =
            |e: String| crate::error::ApiError::new(crate::error::ErrorCode::InvalidInput, e);
        if args.all
            || args.snapshot.is_some()
            || args.git_ref.is_some()
            || args.base.is_some()
            || args.no_status
            || args.selects()
        {
            return Err(invalid(
                "a stored run already selects its source and status".into(),
            ));
        }
        let run = crate::ids::RunId::parse(run).map_err(|e| invalid(e.to_string()))?;
        let context = ci_context(args)?;
        let poster = std::sync::Arc::new(crate::service::github_status::Gh::new(&context));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| crate::error::ApiError::new(ErrorCode::Internal, e.to_string()))?;
        let result = runtime.block_on(crate::service::status_post::run(
            context,
            run,
            *post,
            status_context.clone(),
            poster,
        ));
        runtime.shutdown_background();
        result
    })();
    match result {
        Ok(shown) => {
            let ok = shown.ok();
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":ok,"result":shown})
                );
            } else {
                print!("{}", shown.render());
            }
            if ok {
                0
            } else {
                ErrorCode::CommandFailed.exit_code()
            }
        }
        Err(error) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":error})
                );
            } else {
                eprintln!("error: {}", error.message);
            }
            error.code.exit_code()
        }
    }
}

/// `ci plan --placement`: see [`crate::service::placement`].
fn run_ci_placement(cli: &Cli) -> i32 {
    let result = (|| {
        let Command::Ci(args) = &cli.command else {
            unreachable!()
        };
        let context = ci_context(args)?;
        let base = crate::service::planning::resolve_base(&context, args.base.as_deref())?;
        crate::service::placement::preview(
            context,
            args.git_ref.as_deref(),
            args.all,
            base.as_deref(),
        )
    })();
    match result {
        Ok(placement) => {
            let summary = crate::ci::placement::summarize(&placement);
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":{"placement":placement,"summary":summary}})
                );
            } else {
                let names = crate::service::workers::names::load_from_process();
                let shown = crate::service::workers::names::shown_placement(&placement, &names);
                println!("{}", crate::ci::placement::render_text(&shown));
            }
            match summary.unplaceable {
                0 => exit::SUCCESS,
                _ => exit::UNPLACEABLE,
            }
        }
        Err(error) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":{"code":error.code,"message":error.message}})
                );
            } else {
                eprintln!("{}", error.message);
            }
            error.code.exit_code()
        }
    }
}

fn run_ci_plan(cli: &Cli) -> i32 {
    let result = (|| -> Result<_, crate::error::ApiError> {
        let Command::Ci(args) = &cli.command else {
            unreachable!()
        };
        if let Some(CiSub::Plan { run: Some(id), .. }) = &args.sub {
            let invalid =
                |e: String| crate::error::ApiError::new(crate::error::ErrorCode::InvalidInput, e);
            if args.all
                || args.snapshot.is_some()
                || args.git_ref.is_some()
                || args.base.is_some()
                || args.selects()
            {
                return Err(invalid("a stored run already selects its source".into()));
            }
            let run = crate::ids::RunId::parse(id).map_err(|e| invalid(e.to_string()))?;
            let env = std::env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .collect();
            let spec = crate::service::context::runtime_spec(&env)?;
            return crate::service::planning::stored(&spec, &run);
        }
        let context = ci_context(args)?;
        let base = crate::service::planning::resolve_base(&context, args.base.as_deref())?;
        let prepared = crate::service::planning::prepare(
            context,
            args.git_ref.as_deref(),
            args.all,
            base.as_deref(),
        )?;
        let summary = prepared.plan().summary().clone();
        prepared.close()?;
        Ok(summary)
    })();
    match result {
        Ok(summary) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":summary})
                );
            } else {
                println!("{}", crate::ci::summary::render_text(&summary));
            }
            exit::SUCCESS
        }
        Err(error) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":{"code":error.code,"message":error.message}})
                );
            } else {
                eprintln!("{}", error.message);
            }
            error.code.exit_code()
        }
    }
}

/// Hand each SIGINT, SIGTERM and SIGHUP that belt receives to `sender`, until it is
/// dropped. A command that waits for a run cancels it on the first one and
/// only detaches on another (`control::cancel_and_stop`): stopping `ci` or
/// `exec`, whether from the terminal or by a supervisor that sends SIGTERM,
/// does not leave its run going. `cancels` names that command, to say on
/// stderr what the first signal does; any other command (`wait`) is only
/// interrupted by SIGINT, and SIGTERM still ends it as it did.
///
/// Once the command no longer waits for signals (it closed the receiver
/// after its run ended, to report it: reading results, posting the GitHub
/// status), a signal ends belt as it would without a handler, so a hung
/// `gh` does not hold it until SIGKILL.
fn forward_stop_signals(
    sender: tokio::sync::mpsc::UnboundedSender<()>,
    cancels: Option<&'static str>,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = cancels
        .map(|_| signal(SignalKind::terminate()))
        .transpose()?;
    // The terminal closed or the ssh link dropped: the command is stopped
    // as by SIGTERM (it cancels its run) instead of dying and leaving the
    // run going for nobody.
    let mut hangup = cancels.map(|_| signal(SignalKind::hangup())).transpose()?;
    Ok(tokio::spawn(async move {
        let mut first = true;
        loop {
            let terminated = async {
                match terminate.as_mut() {
                    Some(terminate) => terminate.recv().await,
                    None => None,
                }
            };
            let hung_up = async {
                match hangup.as_mut() {
                    Some(hangup) => hangup.recv().await,
                    None => None,
                }
            };
            let (number, name) = tokio::select! {
                Some(()) = interrupt.recv() => (libc::SIGINT, "SIGINT"),
                Some(()) = terminated => (libc::SIGTERM, "SIGTERM"),
                Some(()) = hung_up => (libc::SIGHUP, "SIGHUP"),
                else => break,
            };
            if sender.send(()).is_err() {
                end_by_signal(number);
                break;
            }
            if let (true, Some(command)) = (first, cancels) {
                eprintln!("{command}: {name}: cancelling the run (another signal detaches)");
            }
            first = false;
        }
    }))
}

/// End this process by `sig`, as its default disposition does.
fn end_by_signal(sig: libc::c_int) {
    // SAFETY: restores the default disposition of a signal and raises it in
    // this process only.
    unsafe {
        libc::signal(sig, libc::SIG_DFL);
        libc::raise(sig);
    }
}

/// What `cancel` reached: how many tasks of the target had not ended when
/// it was asked for, or that the run was not accepted yet.
fn cancel_reach(target: &crate::service::completion::Target, active: Option<u64>) -> String {
    use crate::service::completion::Target;
    match (active, target) {
        (None, _) => "cancel requested before the run was accepted: it had no tasks yet".into(),
        (Some(0), Target::Run(_)) => {
            "cancel requested: no active tasks in this run at the time (it had already ended)"
                .into()
        }
        (Some(0), Target::Task(_)) => {
            "cancel requested: the task was not active at the time (it had already ended)".into()
        }
        (Some(1), _) => "cancel requested (1 active task at the time)".into(),
        (Some(n), _) => format!("cancel requested ({n} active tasks at the time)"),
    }
}

fn run_control(cli: &Cli) -> i32 {
    let result = (|| -> Result<crate::service::control::Report, crate::error::ApiError> {
        if let Command::Wait(args) | Command::Cancel(args) | Command::Retry(args) = &cli.command {
            crate::service::completion::Target::parse(&args.id)?;
        }
        let env = std::env::vars_os()
            .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
            .collect();
        let cwd = std::env::current_dir()
            .map_err(|e| crate::error::ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
        let spec = crate::service::context::runtime_spec(&env)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| crate::error::ApiError::new(ErrorCode::Internal, e.to_string()))?;
        let result = runtime.block_on(async {
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            // `exec` cancels its run on the first signal, as `ci` does.
            let cancels = matches!(cli.command, Command::Exec(_)).then_some("belt exec");
            let watcher = forward_stop_signals(sender, cancels)
                .map_err(|e| crate::error::ApiError::new(ErrorCode::Internal, e.to_string()))?;
            let result = match &cli.command {
                Command::Exec(args) => {
                    let overlay =
                        source_overlay(args.snapshot.as_deref(), args.git_ref.as_deref())?;
                    crate::service::control::exec_mode(
                        args.execution
                            .apply(crate::service::context::Context::load_with_overlay(
                                env,
                                cwd,
                                spec.clone(),
                                &overlay,
                            )?)
                            .require_existing_resident(),
                        args.command.clone(),
                        args.git_ref.clone(),
                        crate::service::submit::Mode {
                            in_place: args.in_place,
                            local: args.local,
                        },
                        &mut receiver,
                    )
                    .await
                }
                Command::Wait(args) => {
                    crate::service::control::wait_reporting(
                        &spec,
                        crate::service::completion::Target::parse(&args.id)?,
                        &mut receiver,
                        "belt wait",
                    )
                    .await
                }
                Command::Retry(args) => {
                    crate::service::control::retry(
                        &spec,
                        crate::service::completion::Target::parse(&args.id)?,
                    )
                    .await
                }
                Command::Cancel(args) => {
                    let target = crate::service::completion::Target::parse(&args.id)?;
                    let (snapshot, active) =
                        crate::service::control::cancel(&spec, target.clone()).await?;
                    Ok(crate::service::control::Report {
                        schema_version: 1,
                        retry_receipt: None,
                        target,
                        task_id: None,
                        state: "cancel_requested",
                        stop_confirmed: snapshot.stop_confirmed(),
                        collection_pending: Some(snapshot.collection_pending_tasks > 0),
                        cancel_requested: true,
                        cancel_acknowledged: true,
                        active_tasks: active,
                        snapshot: Some(snapshot),
                        cli_exit_code: 0,
                        error: None,
                    })
                }
                _ => unreachable!(),
            };
            watcher.abort();
            let _ = watcher.await;
            result
        });
        runtime.shutdown_background();
        result
    })();
    match result {
        Ok(report) => {
            let code = report.cli_exit_code;
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":code==0,"result":report})
                );
            } else {
                let id = match &report.target {
                    crate::service::completion::Target::Run(id) => id.to_string(),
                    crate::service::completion::Target::Task(id) => id.to_string(),
                };
                if report.snapshot.as_ref().is_some_and(|s| s.in_place) {
                    eprintln!(
                        "in-place: mutable original workspace; snapshot is a comparison baseline"
                    );
                }
                if let Some(task) = &report.task_id {
                    println!("{id} {task} {}", report.state);
                } else {
                    println!("{id} {}", report.state);
                }
                if matches!(cli.command, Command::Cancel(_)) {
                    println!("{}", cancel_reach(&report.target, report.active_tasks));
                }
                if report.collection_pending == Some(true) {
                    eprintln!("collection is still pending");
                }
                if let Some(error) = &report.error {
                    eprintln!("error: {}", error.message);
                }
            }
            code
        }
        Err(error) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":error})
                );
            } else {
                eprintln!("error: {}", error.message);
            }
            error.code.exit_code()
        }
    }
}

/// `worker --stdio`: relay stdin and stdout to the worker agent's Unix socket.
/// stdout carries protocol bytes only, so every diagnostic goes to stderr and
/// `--json` is not honoured here. This is the one place the process environment
/// is read (to find the socket); the rest of the crate takes a map.
fn run_worker_stdio() -> i32 {
    use crate::protocol::transport::{bridge, default_agent_socket, BridgeError};
    // Only HOME is read, with `var_os`: `std::env::vars()` panics on any
    // non-UTF-8 variable, and a bridge started under an odd environment must
    // still work. A HOME that is not UTF-8 cannot be a worker socket path here.
    let mut env = std::collections::BTreeMap::new();
    if let Some(home) = std::env::var_os("HOME").and_then(|h| h.into_string().ok()) {
        env.insert("HOME".to_string(), home);
    }
    let Some(socket) = default_agent_socket(&env) else {
        eprintln!("error: cannot locate the worker agent socket: HOME is not set");
        return ErrorCode::InvalidInput.exit_code();
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: cannot start the runtime: {e}");
            return exit::FAILURE;
        }
    };
    let result = runtime.block_on(bridge(&socket, tokio::io::stdin(), tokio::io::stdout()));
    // `tokio::io::stdin` reads on a blocking thread. When the agent closes
    // first, that read may be parked on a stdin the peer keeps open, and a plain
    // drop of the runtime would wait for it forever.
    runtime.shutdown_background();
    match result {
        Ok(()) => exit::SUCCESS,
        Err(e @ BridgeError::AgentNotRunning { .. }) => {
            eprintln!("error: {e}");
            ErrorCode::NotFound.exit_code()
        }
        Err(e) => {
            eprintln!("error: {e}");
            exit::FAILURE
        }
    }
}

/// Entry point used by the binary: parse arguments, run, return the exit code.
pub fn main() -> i32 {
    let argv: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if let Some(code) = tool_passthrough(&argv) {
        return code;
    }
    match Cli::try_parse() {
        Ok(cli) => {
            let audited = crate::audit::mapping::admin_event(&cli.command);
            let code = run(cli);
            crate::audit::after_command(audited, code);
            code
        }
        Err(e) => {
            let code = if e.use_stderr() {
                exit::INPUT_ERROR
            } else {
                exit::SUCCESS
            };
            let _ = e.print();
            code
        }
    }
}

fn run_query(cli: &Cli) -> i32 {
    use crate::error::ApiError;
    use crate::service::query::Query;
    let result = (|| -> Result<(serde_json::Value, String), ApiError> {
        // Validate limits and identifier syntax before touching runtime state.
        let invalid = |e: String| ApiError::new(ErrorCode::InvalidInput, e);
        let (limit, cursor) = match &cli.command {
            Command::Ls(a) => (a.limit, a.cursor.as_deref()),
            Command::Show(a) => (a.limit, a.cursor.as_deref()),
            _ => unreachable!(),
        };
        if limit == 0 || limit > 64 {
            return Err(invalid("limit must be 1..64".into()));
        }
        match &cli.command {
            Command::Ls(_) => {
                cursor
                    .map(crate::ids::RunId::parse)
                    .transpose()
                    .map_err(|e| invalid(e.to_string()))?;
            }
            Command::Show(a) => {
                if a.id.starts_with("run_") {
                    crate::ids::RunId::parse(&a.id).map_err(|e| invalid(e.to_string()))?;
                    cursor
                        .map(crate::ids::TaskId::parse)
                        .transpose()
                        .map_err(|e| invalid(e.to_string()))?;
                } else if a.id.starts_with("task_") {
                    crate::ids::TaskId::parse(&a.id).map_err(|e| invalid(e.to_string()))?;
                    cursor
                        .map(str::parse::<u64>)
                        .transpose()
                        .map_err(|e| invalid(e.to_string()))?;
                } else {
                    return Err(invalid("expected run_ or task_ identifier".into()));
                }
            }
            _ => unreachable!(),
        }
        let env = std::env::vars_os()
            .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
            .collect();
        let spec = crate::service::context::runtime_spec(&env)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
        runtime.block_on(async {
            let client = crate::service::query::Reader::open(spec)
                .await
                .map_err(|e| ApiError::new(e.code, e.to_string()))?;
            let serialized = |value: Result<serde_json::Value, serde_json::Error>| {
                value.map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))
            };
            Ok(match &cli.command {
                Command::Ls(_) => {
                    let response = client
                        .query(Query::Runs {
                            limit,
                            after: cursor
                                .map(crate::ids::RunId::parse)
                                .transpose()
                                .map_err(|e| invalid(e.to_string()))?,
                        })
                        .await
                        .map_err(|e| ApiError::new(e.code, e.to_string()))?;
                    let text = match &response {
                        crate::service::query::Response::Runs { page } => {
                            crate::service::ls::render(page)
                        }
                        other => {
                            serde_json::to_string_pretty(other).unwrap_or_default()
                                + "
"
                        }
                    };
                    (serialized(serde_json::to_value(&response))?, text)
                }
                Command::Show(a) => {
                    let shown = client
                        .show(&a.id, limit, cursor)
                        .await
                        .map_err(|e| ApiError::new(e.code, e.to_string()))?;
                    let text = crate::service::show::render(
                        &shown,
                        &crate::service::workers::names::load_from_process(),
                    );
                    (serialized(serde_json::to_value(&shown))?, text)
                }
                _ => unreachable!(),
            })
        })
    })();
    match result {
        Ok((value, text)) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"data":value})
                );
            } else {
                print!("{text}");
            }
            0
        }
        Err(error) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":error})
                );
            } else {
                eprintln!("error: {}", error.message);
            }
            error.code.exit_code()
        }
    }
}

#[cfg(test)]
mod cancel_reach_tests {
    use super::cancel_reach;
    use crate::service::completion::Target;
    #[test]
    fn a_cancel_says_how_many_active_tasks_it_reached() {
        let run = Target::Run(crate::ids::RunId::generate());
        let task = Target::Task(crate::ids::TaskId::generate());
        assert_eq!(
            cancel_reach(&run, Some(0)),
            "cancel requested: no active tasks in this run at the time (it had already ended)"
        );
        assert_eq!(
            cancel_reach(&task, Some(0)),
            "cancel requested: the task was not active at the time (it had already ended)"
        );
        assert_eq!(
            cancel_reach(&task, Some(1)),
            "cancel requested (1 active task at the time)"
        );
        assert_eq!(
            cancel_reach(&run, Some(1)),
            "cancel requested (1 active task at the time)"
        );
        assert_eq!(
            cancel_reach(&run, Some(3)),
            "cancel requested (3 active tasks at the time)"
        );
        assert_eq!(
            cancel_reach(&run, None),
            "cancel requested before the run was accepted: it had no tasks yet"
        );
    }
}

#[cfg(test)]
mod estimate_args_tests {
    use super::*;
    #[test]
    fn frozen_task_conflicts_with_execution_overrides_and_raw_command_stays_required() {
        assert!(
            Cli::try_parse_from(["belt", "estimate", "--task", "task_example", "--json"]).is_ok()
        );
        assert!(Cli::try_parse_from(["belt", "estimate", "--", "echo", "hello"]).is_ok());
        assert!(Cli::try_parse_from(["belt", "estimate"]).is_err());
        for extra in [
            vec!["--profile", "p"],
            vec!["--requires", "node"],
            vec!["--", "echo"],
        ] {
            let mut args = vec!["belt", "estimate", "--task", "task_example"];
            args.extend(extra);
            assert!(Cli::try_parse_from(args).is_err());
        }
        let query = crate::service::estimate::Query {
            version: 1,
            argv: vec!["echo".into()],
            repository_id: None,
            cwd_relative: String::new(),
            requirements: Default::default(),
        };
        assert_eq!(
            serde_json::to_value(query).unwrap(),
            serde_json::json!({
                "version":1,"argv":["echo"],"repository_id":null,"cwd_relative":"",
                "requirements": {}
            })
        );
    }
}

#[cfg(test)]
mod ci_context_cause_tests {
    use super::*;
    use crate::error::ApiError;

    fn env_in(dir: &std::path::Path) -> std::collections::BTreeMap<String, String> {
        [("XDG_CONFIG_HOME".to_string(), dir.display().to_string())].into()
    }

    #[test]
    fn with_cause_names_the_step_and_keeps_the_message() {
        let e = with_cause("step", ApiError::new(ErrorCode::NotFound, "inner text"));
        assert_eq!(e.message, "step: inner text");
        assert_eq!(e.code, ErrorCode::NotFound);
        let blocked = ApiError::blocked(crate::error::BlockedReason::EnvironmentMismatch, "x");
        let e = with_cause("step", blocked.clone());
        assert_eq!(e.code, blocked.code);
        assert_eq!(e.blocked_reason, blocked.blocked_reason);
    }

    #[test]
    fn a_planning_failure_keeps_what_the_loader_said() {
        let e = planning::<()>(Err(ApiError::new(
            ErrorCode::Conflict,
            "command directory must be absolute",
        )))
        .unwrap_err();
        assert_eq!(
            e.message,
            "planning configuration: command directory must be absolute"
        );
        assert_eq!(e.code, ErrorCode::Conflict);
        assert_eq!(planning(Ok(3)).unwrap(), 3);
    }

    #[test]
    fn an_unreadable_coordinator_file_is_not_called_uninitialized() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = std::env::current_dir().unwrap();
        let err = ci_context_in(
            env_in(dir.path()),
            cwd.clone(),
            &crate::config::Overlay::default(),
        )
        .err()
        .unwrap();
        assert!(
            err.message.starts_with("coordinator configuration: "),
            "{err:?}"
        );
        assert!(err.message.contains("run belt init"), "{err:?}");
        let belt = dir.path().join("belt");
        std::fs::create_dir_all(&belt).unwrap();
        std::fs::write(belt.join("coordinator.json"), "{ not json").unwrap();
        let err = ci_context_in(env_in(dir.path()), cwd, &crate::config::Overlay::default())
            .err()
            .unwrap();
        assert!(
            err.message.starts_with("coordinator configuration: "),
            "{err:?}"
        );
        assert!(!err.message.contains("initialize first"), "{err:?}");
        assert!(!err.message.contains("run belt init"), "{err:?}");
        assert_eq!(err.code, ErrorCode::InvalidInput);
    }
}

#[cfg(test)]
mod distribution_args_tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn init_names_three_next_steps() {
        let lines: Vec<&str> = INIT_NEXT_STEPS.lines().collect();
        assert_eq!(lines.len(), 3);
        for (line, command) in lines
            .iter()
            .zip(["belt doctor", "belt ci", "belt hook install"])
        {
            assert!(line.contains(command), "{line}");
        }
        assert!(INIT_NEXT_STEPS.contains("belt top"));
    }

    #[test]
    fn the_command_tree_is_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn ci_and_ci_plan_take_the_selection_and_ci_its_report_options() {
        let ci = |args: &[&str]| {
            let cli = Cli::try_parse_from(args).unwrap();
            let Command::Ci(ci) = cli.command else {
                panic!("{:?}", cli.command)
            };
            ci
        };
        let run = ci(&[
            "belt",
            "ci",
            "-w",
            "ci.yml",
            "--workflow",
            "Lint",
            "-j",
            "test",
            "--job",
            "build",
            "--include-disabled",
            "--workflows-dir",
            "extra",
            "--tail",
            "5",
            "--junit",
            "out/report.xml",
        ]);
        assert_eq!(run.workflows, ["ci.yml", "Lint"]);
        assert_eq!(run.jobs, ["test", "build"]);
        assert!(run.include_disabled);
        assert_eq!(run.workflows_dirs, ["extra"]);
        assert_eq!(run.tail, 5);
        assert_eq!(
            run.junit.as_deref(),
            Some(std::path::Path::new("out/report.xml"))
        );
        assert!(run.selection().narrowed());
        assert!(run.selects());
        let plain = ci(&["belt", "ci"]);
        assert_eq!(plain.tail, 30);
        assert!(plain.junit.is_none());
        assert!(!plain.selects());
        // On either side of `plan`, as `--all` and `--base`.
        for args in [
            &["belt", "ci", "plan", "-w", "ci.yml", "-j", "test"][..],
            &["belt", "ci", "-w", "ci.yml", "plan", "-j", "test"][..],
        ] {
            let plan = ci(args);
            assert!(matches!(plan.sub, Some(CiSub::Plan { .. })));
            assert_eq!(plan.workflows, ["ci.yml"]);
            assert_eq!(plan.jobs, ["test"]);
        }
        let dirs = ci(&["belt", "ci", "--workflows-dir", "a", "plan"]);
        assert!(dirs.selects());
        assert!(!dirs.selection().narrowed());
        assert!(Cli::try_parse_from(["belt", "ci", "--tail", "x"]).is_err());
        assert!(Cli::try_parse_from(["belt", "ci", "plan", "--junit", "r.xml"]).is_err());
    }

    #[test]
    fn self_update_takes_its_own_version_option() {
        let cli =
            Cli::try_parse_from(["belt", "self-update", "--version", "0.6.1", "-y", "--json"])
                .unwrap();
        assert!(cli.json);
        let Command::SelfUpdate(args) = cli.command else {
            panic!("{:?}", cli.command)
        };
        assert_eq!(args.version.as_deref(), Some("0.6.1"));
        assert!(args.yes);
        assert!(!args.check);
        assert!(Cli::try_parse_from(["belt", "self-update", "--version"]).is_err());
        let cli = Cli::try_parse_from(["belt", "completions", "zsh"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Completions {
                shell: clap_complete::Shell::Zsh
            }
        ));
    }
}
