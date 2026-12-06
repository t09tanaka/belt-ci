//! Process supervision, leases and cancellation.

pub mod bundles;
pub mod ci_task;
pub mod error;
pub mod escalation;
pub mod identity;
mod job_failure;
pub mod lease;
pub mod lock;
mod members;
pub mod outcome;
pub mod process;
pub(crate) mod progress;
mod pump;
pub mod recover;
pub mod run;
pub mod spec;
pub mod spool;
pub mod spool_plan;
pub mod stall;
pub mod stop;
pub mod termination;
pub mod timeouts;

#[cfg(test)]
mod tests;
