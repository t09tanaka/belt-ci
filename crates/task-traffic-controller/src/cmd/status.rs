use crate::admit::{self, Decision, Reason, State};
use crate::config::Config;
use crate::display::{
    entry_label, fmt_bytes, fmt_duration, is_idle, running_for, truncate, IDLE_AFTER, IDLE_CORES,
};
use crate::error::Result;
use crate::ledger::Ledger;
use crate::{exec, lock, managed, Context};

pub fn run(ctx: &Context, cfg: &Config, json: bool) -> Result<i32> {
    if json {
        let ledger = lock::load_reaped(ctx)?;
        let format = Ledger::file_format(&ctx.paths.ledger_file());
        // `ledger_format` is additive: what the file on disk is written as.
        let mut v = serde_json::to_value(&ledger)?;
        v["ledger_format"] = format.into();
        println!("{}", serde_json::to_string_pretty(&v)?);
        return Ok(0);
    }
    print!("{}", render(ctx, cfg)?);
    Ok(0)
}

/// The human-readable status screen, shared by `status` and `top`.
pub fn render(ctx: &Context, cfg: &Config) -> Result<String> {
    use std::fmt::Write as _;
    let mut out = String::new();
    let ledger = lock::load_reaped(ctx)?;
    let format = Ledger::file_format(&ctx.paths.ledger_file());
    let now = ctx.clock.now();
    let queue = ledger.queue_at(now);
    let used = admit::used_budget(&queue);
    let mut running: Vec<_> = ledger
        .entries
        .iter()
        .filter(|e| e.state == State::Running)
        .collect();
    running.sort_by_key(|e| e.started_at);
    let order = admit::queue_order(&queue);
    let timed = exec::timed_queue(ctx, &ledger);
    let limits = cfg.limits();
    let eta_of = |id: &str| {
        crate::eta::estimate(&timed, limits, id)
            .map(|e| format!("  ({})", exec::fmt_estimate(&e)))
            .unwrap_or_default()
    };

    // `[in 48211] `: the pid column of the running entry it is nested in.
    let nested_in = |e: &crate::ledger::Entry| {
        e.parent
            .as_deref()
            .and_then(|p| ledger.find(p))
            .map(|p| format!("[in {}] ", p.pid))
            .unwrap_or_default()
    };

    let _ = writeln!(out, "budget {used}/{} used", cfg.budget);
    if format >= crate::ledger::NESTED_SCHEMA_VERSION {
        let _ = writeln!(out,
            "ledger format v{format}: task-traffic-controller binaries from before nested admission (0.8 and older) refuse it until the nested commands have finished"
        );
    } else if format > crate::ledger::SCHEMA_VERSION {
        let _ = writeln!(out,
            "ledger format v{format}: older task-traffic-controller binaries refuse it until every managed entry is settled (`task-traffic-controller resolve <id> [--force]`)"
        );
    }
    let cycles = ledger.parent_cycles();
    if !cycles.is_empty() {
        let _ = writeln!(
            out,
            "warning: entries {} name each other as parent (was the ledger edited?); they are not counted in the budget",
            cycles.join(", ")
        );
    }
    if let Some(s) = ctx.live.snapshot_for_report() {
        let _ = writeln!(
            out,
            "machine {} available, cpu {:.0}% busy",
            fmt_bytes(s.available_memory),
            s.cpu_busy * 100.0
        );
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "running ({})", running.len());
    let mut any_idle = false;
    for e in &running {
        let elapsed = running_for(e, now);
        any_idle |= is_idle(e.using, elapsed);
        let _ = writeln!(
            out,
            "  {:>7}  {}{} {:>8}  {}{}{}{}{}",
            e.pid,
            weight_label(e.weight, e.using),
            if is_idle(e.using, elapsed) {
                " idle"
            } else {
                ""
            },
            fmt_duration(elapsed),
            nested_in(e),
            if e.backfilled { "[backfill] " } else { "" },
            if e.short_lane { "[short-lane] " } else { "" },
            truncate(&entry_label(e), 70),
            eta_of(&e.id)
        );
    }
    if any_idle {
        let _ = writeln!(out,
            "  (idle: running {}+ and using under {IDLE_CORES} cores; a server or watch mode holds its weight until it exits)",
            fmt_duration(IDLE_AFTER)
        );
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "waiting ({})", order.len());
    for q in &order {
        let Some(e) = ledger.find(&q.id) else {
            continue;
        };
        let waited = (now - e.enqueued_at).to_std().unwrap_or_default();
        let _ = writeln!(
            out,
            "  {:>7}  w{:<2} {:>8}  {}{}{}{}",
            e.pid,
            e.weight,
            fmt_duration(waited),
            nested_in(e),
            if e.front { "[front] " } else { "" },
            truncate(&entry_label(e), 70),
            eta_of(&e.id)
        );
    }
    let held: Vec<_> = managed::views(ctx, &ledger.entries)
        .into_iter()
        .filter(|v| v.quarantined)
        .collect();
    if !held.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(out, "held, owner gone ({})", held.len());
        for v in &held {
            let _ = writeln!(out, "  {}  {}  -> {}", v.command_id, v.reason, v.hint);
        }
        let _ = writeln!(
            out,
            "  (still charged until their processes stop; `resolve` checks and releases)"
        );
    }
    if let Some(head) = order.first() {
        let decision = admit::admit(&queue, &head.id, 0, head.waited_secs, limits, None);
        if let Decision::Wait(Reason::Budget { used, budget }) = decision {
            let _ = writeln!(out);
            let _ = writeln!(
                out,
                "the head needs w{}, {} of {budget} free; held by the running entries above",
                head.weight.min(budget).max(1),
                budget.saturating_sub(used)
            );
        }
    }
    Ok(out)
}

/// `w2`, or `w2 (using 5.1)` once the running tree has been measured.
fn weight_label(weight: u32, using: Option<f64>) -> String {
    match using {
        Some(u) => format!("w{weight:<2} (using {u:.1})"),
        None => format!("w{weight:<2}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weight_label_shows_measured_use() {
        assert_eq!(weight_label(2, None), "w2 ");
        assert_eq!(weight_label(2, Some(5.12)), "w2  (using 5.1)");
        assert_eq!(weight_label(12, Some(0.0)), "w12 (using 0.0)");
    }
}
