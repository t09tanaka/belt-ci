//! The engine behind the `local-ci` command: read the workflows a commit
//! triggers, plan them, run them in an isolated worktree and report.
//!
//! This is not a stable API (0.x): types, functions and modules may change in
//! any release. The `local-ci` binary is a thin adapter over it.

pub mod action_cache;
pub mod artifact;
pub mod artifact_io;
pub mod build_cache;
pub mod cache;
pub mod cache_trim;
mod cleanup;
pub mod complete;
pub mod config;
pub mod context;
mod control_error;
pub mod cpu;
pub mod dag;
pub mod demand;
mod digest;
pub mod driver;
pub mod exec;
mod execution_outcome;
pub mod expand;
pub mod expr;
pub mod facts;
pub mod filter;
pub mod frozen;
pub mod git;
mod job_evaluate;
pub mod matrix;
pub mod node_cache;
mod node_title;
pub mod os_legs;
pub mod output_mask;
pub mod plan;
mod port_lock;
pub mod portool;
pub mod reclaim;
pub mod repo_path;
pub mod report;
pub mod result_wire;
mod run;
mod script;
pub mod setup;
pub mod setup_actions;
pub mod shard;
pub mod source;
pub mod source_execute;
pub mod source_plan;
pub mod step_executor;
pub mod task;
pub mod template;
pub mod tree;
pub mod wire;
pub mod workflow;
pub mod workflow_commands;

#[cfg(test)]
#[path = "../tests/common/fake_exec.rs"]
mod fake_exec;

pub use complete::{validate_run_result, verify_task_result, Completeness, Verdict};
pub use context::{CancelHandle, ExecContext};
pub use demand::{plan_task_demand, TaskDemand};
pub use frozen::{derive_job_dag, FrozenPlan};
pub use result_wire::{validate_wire_run_result, WireRunResult, WireTaskResult};
pub use run::{
    build_frozen_plan, build_frozen_plan_with, claim_run_dir, execute_plan, freeze, post_status,
    publish_target, resolve, resolve_with, run, status, Observer, Quiet, Repo, RunOptions,
    RunReport, Target,
};
pub use step_executor::{ArtifactRequest, ScriptPipe, StepExecutor, StepExit, StepRequest};
pub use task::{
    aggregate_matrix, execute_git_dispatch, execute_setup, execute_task, JobOutcome, JobStatus,
    TaskInputs, TaskResult,
};

pub use source_plan::{
    build_frozen_plan_from_source, PinnedIdentity, PinnedPlanError, PinnedPlanOptions,
};
