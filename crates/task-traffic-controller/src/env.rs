//! The CLI's [`Context`]: file locations from `HOME` / `XDG_STATE_HOME` /
//! `XDG_CONFIG_HOME` (so tests and containers get their own scope, exactly
//! like portool), the temp-dir roots, the ledger lock timeout override, and
//! the process signal handlers.

use crate::signals::ProcessSignals;
use crate::{Context, Paths};
use std::sync::Arc;
use std::time::Duration;

/// Overrides the ledger lock timeout, in milliseconds (for tests).
const LEDGER_LOCK_TIMEOUT_ENV: &str = "TASK_TRAFFIC_CONTROLLER_LEDGER_LOCK_TIMEOUT_MS";

fn paths() -> Paths {
    Paths::from_process_env()
}

/// A non-empty UTF-8 environment variable.
pub fn var_text(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

pub fn context() -> Context {
    let mut ctx = Context::new(paths())
        .with_supervisor(Arc::new(ProcessSignals))
        .with_tmp_roots(std::env::var("TMPDIR").into_iter().collect());
    if let Some(ms) = std::env::var(LEDGER_LOCK_TIMEOUT_ENV)
        .ok()
        .and_then(|v| v.parse().ok())
    {
        ctx = ctx.with_ledger_lock_timeout(Duration::from_millis(ms));
    }
    ctx
}
