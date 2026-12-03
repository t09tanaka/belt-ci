//! task-traffic-controller: a local admission controller for heavy commands.

use crate::{cmd, env};

use crate::{config::Config, error, exec::Opts};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "task-traffic-controller",
    version,
    about = "Gate heavy commands behind a shared budget"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Wait for budget, then run the command and record what it cost
    Exec {
        /// Override the derived weight for this run
        #[arg(long)]
        weight: Option<u32>,
        /// Jump to the front of the queue (for a human at the keyboard)
        #[arg(long)]
        front: bool,
        /// Use K instead of the argv string as the history key
        #[arg(long)]
        key: Option<String>,
        /// Name the run for `status` and `top` (or TASK_TRAFFIC_CONTROLLER_LABEL)
        #[arg(long)]
        label: Option<String>,
        /// Inside another gated command: `admit` (default) queues against
        /// the same budget as its child, `inherit` runs at once under it
        /// (or TASK_TRAFFIC_CONTROLLER_NESTED)
        #[arg(long, value_name = "MODE")]
        nested: Option<String>,
        /// Command and arguments (after `--`)
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        command: Vec<String>,
    },
    /// Show running and waiting entries
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Full-screen live view of the queue and CPU budget (q, Esc or Ctrl-C to quit)
    Top {
        /// Seconds between redraws
        #[arg(long, default_value_t = 1.0)]
        interval: f64,
    },
    /// Show measured runs and the weight that will be used next
    History {
        /// Only this explicit key (as given to `exec --key`)
        #[arg(long)]
        key: Option<String>,
        #[arg(long)]
        json: bool,
        /// Records to show per key
        #[arg(long, default_value_t = 10)]
        limit: usize,
        /// Only this command (same resolution as `exec`)
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// Read-only snapshot of the ledger, policy and live metrics (JSON)
    Inspect {
        /// Accepted for symmetry with `status`; the output is always JSON
        #[arg(long)]
        json: bool,
    },
    /// Predict when a command would start and finish, without queueing it
    Estimate {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        weight: Option<u32>,
        #[arg(long)]
        front: bool,
        #[arg(long)]
        key: Option<String>,
        /// Name the run for `status` and `top` (or TASK_TRAFFIC_CONTROLLER_LABEL)
        #[arg(long)]
        label: Option<String>,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        command: Vec<String>,
    },
    /// Release a ledger entry whose owner is gone, after checking that
    /// nothing it started is still running
    Resolve {
        id: String,
        #[arg(long)]
        json: bool,
        /// Release an entry kept only because a process could not be
        /// checked (never one that is known to be running)
        #[arg(long)]
        force: bool,
    },
    /// Print the effective configuration
    Config {
        /// Print only the config file path
        #[arg(long)]
        path: bool,
    },
    /// Reap dead ledger entries and trim history
    Gc,
    /// Start a job in the background and print its id
    Submit {
        /// Keep running even when nobody `wait`s on the job
        #[arg(long)]
        detach: bool,
        #[arg(long)]
        weight: Option<u32>,
        #[arg(long)]
        front: bool,
        #[arg(long)]
        key: Option<String>,
        /// Name the run for `status` and `top` (or TASK_TRAFFIC_CONTROLLER_LABEL)
        #[arg(long)]
        label: Option<String>,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        command: Vec<String>,
    },
    /// Wait for jobs, print their logs, exit with the first failure
    Wait {
        /// Print only the result line per job, not the log
        #[arg(long)]
        no_output: bool,
        #[arg(required = true)]
        ids: Vec<String>,
    },
    /// List submitted jobs
    Jobs {
        #[arg(long)]
        json: bool,
    },
    /// Stop queued or running jobs
    Cancel {
        #[arg(required = true)]
        ids: Vec<String>,
    },
    #[command(hide = true, name = "__run-job")]
    RunJob { id: String },
}

pub fn run_cli() -> i32 {
    run_cli_from(std::env::args_os())
}

/// [`run_cli`] over an explicit argument list that starts with the program
/// name, as [`std::env::args_os`] does. Belt hosts the CLI as `belt traffic`
/// and passes `task-traffic-controller` and the user's arguments.
pub fn run_cli_from<I, T>(args: I) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let cli = Cli::parse_from(args);
    match run(cli) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("task-traffic-controller: {e}");
            2
        }
    }
}

fn run(cli: Cli) -> error::Result<i32> {
    let ctx = env::context();
    let cfg = Config::load(ctx.paths.config_file())?;
    crate::retention::note_zero_jobs_days(&cfg, &|l| eprintln!("{l}"));
    match cli.cmd {
        Cmd::Exec {
            weight,
            front,
            key,
            label,
            nested,
            command,
        } => cmd::exec::run(
            &ctx,
            &cfg,
            opts(weight, front, key, label, command)?,
            nested.as_deref(),
        ),
        Cmd::Status { json } => cmd::status::run(&ctx, &cfg, json),
        Cmd::Top { interval } => cmd::top::run(&ctx, &cfg, interval),
        Cmd::History {
            key,
            json,
            limit,
            command,
        } => cmd::history::run(
            &ctx,
            &cfg,
            cmd::history::Opts {
                key,
                argv: command,
                json,
                limit,
            },
        ),
        Cmd::Inspect { json: _ } => cmd::inspect::run(&ctx, &cfg),
        Cmd::Estimate {
            json,
            weight,
            front,
            key,
            label,
            command,
        } => cmd::estimate::run(&ctx, &cfg, opts(weight, front, key, label, command)?, json),
        Cmd::Resolve { id, json, force } => cmd::resolve::run(&ctx, &id, json, force),
        Cmd::Config { path } => cmd::config::run(&ctx, &cfg, path),
        Cmd::Gc => cmd::gc::run(&ctx, &cfg),
        Cmd::Submit {
            detach,
            weight,
            front,
            key,
            label,
            command,
        } => cmd::job::submit(
            &ctx,
            &cfg,
            opts(weight, front, key, label, command)?,
            detach,
        ),
        Cmd::Wait { no_output, ids } => cmd::job::wait(&ctx, &ids, no_output),
        Cmd::Jobs { json } => cmd::job::list(&ctx, &cfg, json),
        Cmd::Cancel { ids } => cmd::job::cancel(&ctx, &ids),
        Cmd::RunJob { id } => cmd::job::run_job(&ctx, &cfg, &id),
    }
}

/// The command to run, from the current directory.
fn opts(
    weight: Option<u32>,
    front: bool,
    key: Option<String>,
    label: Option<String>,
    argv: Vec<String>,
) -> error::Result<Opts> {
    let label = label.or_else(|| env::var_text("TASK_TRAFFIC_CONTROLLER_LABEL"));
    Ok(Opts {
        weight,
        front,
        key,
        label,
        argv,
        cwd: std::env::current_dir()?,
        ..Opts::default()
    })
}
