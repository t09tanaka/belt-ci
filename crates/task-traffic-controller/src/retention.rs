//! What the tool keeps on disk, for how long, and what removes it.
//!
//! Most things are removed at the moment they stop being needed (a lease
//! and a ledger entry when the command ends, a measurement marker when its record is trimmed). The sweep
//! here is the backstop for what a crash left behind and for what only
//! time makes old. `task-traffic-controller gc` runs it on demand
//! ([`sweep`]); [`sweep_if_due`] runs it by itself, at most once every
//! [`SWEEP_EVERY_SECS`], after a command has finished and released its
//! entry ([`crate::exec::run_gated`], [`crate::managed::finish`]).
//!
//! | what | kept | removed by |
//! |---|---|---|
//! | `ledger.json` entries | while the command lives | its end; dead ones on the fly and by the sweep |
//! | `leases/<id>.lock` | while the entry lives | the end of the command; the sweep, an hour after a crash left one without an entry |
//! | `history.jsonl` | newest `history_keep` records per key, and only keys seen within `history_keep_days` | sweep |
//! | `measurements/*.applied` | while the history keeps the record | the trim that drops the record |
//! | `measurements/*.pending` | none (a dead attempt's) | sweep |
//! | `managed/<id>.json` | `managed_keep_days` after the command ended, or after it was last written when a launch was begun and it has no entry; an hour when it was never launched and has no entry, or is not JSON | sweep |
//! | temporary files | an hour, and only when their writer is gone | sweep |
//! | `jobs/` (the background jobs of versions before 0.14.0) | the files of a job: until `jobs_keep_days` (1 when unset or 0, as the old versions read it) after the newest of them last changed and no old runner or `wait` holds the job; the directory: until it is empty | sweep |
//! | `ledger.lock`, `history.lock`, `last-sweep`, `leases/`, `managed/` | fixed: every command, of every released version, opens them | never |
//!
//! Nothing here removes what a live process may use: an entry, a held
//! lease, a legacy job an old runner or `wait` holds, a temporary file whose writer is alive. A
//! lock file is only removed while the sweep holds its lock. The automatic
//! sweep never waits for a lock (a busy stage is left for the next try,
//! [`RETRY_AFTER_SECS`] later), never looks at processes other than with
//! signal 0, does at most [`AUTO_MAX_ACTIONS`] removals a time, takes at most [`SWEEP_BUDGET`], ends
//! at its next item when a stop is asked for, and never fails the command
//! that triggered it, or keeps it from returning.
//!
//! The numbers it goes by are the larger of the caller's and those of the
//! configuration file of the state directory ([`Keep::at_least`]).

use crate::config::Config;
use crate::error::Result;
use crate::ledger::Ledger;
use crate::{lock, managed, Context};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::time::Instant;

/// The automatic sweep runs at most this often (per state directory).
pub const SWEEP_EVERY_SECS: i64 = 6 * 3600;

/// A sweep that left something undone (a lock was busy, it reached
/// [`AUTO_MAX_ACTIONS`] or [`SWEEP_BUDGET`], or it was stopped) is tried
/// again this long after.
pub const RETRY_AFTER_SECS: i64 = 600;

/// The most files one automatic sweep removes. What is left
/// is done by the next one, [`RETRY_AFTER_SECS`] later.
pub const AUTO_MAX_ACTIONS: usize = 500;

/// How long one automatic sweep may take, by the wall clock
/// ([`Context::sweep_budget`]). The sweep runs in the process whose command
/// just ended, so it is what the caller waits for after its result is
/// known: a fifth of a second is not noticed after a command worth
/// queueing, and is some thousand small files. It is split in
/// [`SWEEP_SLICES`] equal parts ([`slice_of`]) and looked at between two
/// items (a file looked at or removed, one rewrite of the
/// history, one listing of a directory), so each part ends at most one
/// item late. `gc` has no budget.
pub const SWEEP_BUDGET: std::time::Duration = std::time::Duration::from_millis(200);

/// The parts the budget is split in: each of the three stages (ledger and
/// receipts, history, stray files) has one for looking and one for
/// removing. Two parts are left over since 0.14.0 removed the jobs stage;
/// keeping eight keeps each part as long as it was. Looking for old leases
/// has one of the two, so that a large `leases/` cannot use up the time the
/// first stage has for `managed/`.
pub const SWEEP_SLICES: u32 = 8;

/// The time one stage of the sweep has for looking, and again for
/// removing, out of `budget`. The two are counted from the stage's first
/// look and from its first removal, so a stage that has more to look at
/// than its time allows still removes what it found, and the stages after
/// it still run: every sweep gets something done, however large a
/// directory is, and the oldest files are looked at first.
pub fn slice_of(budget: std::time::Duration) -> std::time::Duration {
    budget / SWEEP_SLICES
}

/// A leftover temporary file, a job file without a readable descriptor, or
/// a managed sidecar that never got its ledger entry must be this old
/// before the sweep removes it (an atomic write takes milliseconds; this is
/// a margin for a stalled machine).
pub const STRAY_AFTER_SECS: i64 = 3600;

/// At most this many failed steps are spelled out in [`Report::errors`].
const MAX_ERRORS: usize = 8;

/// The numbers the rules use, from a [`Config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Keep {
    pub history_keep: u64,
    pub history_keep_days: u64,
    pub managed_keep_days: u64,
    /// [`legacy_jobs_keep_days`] of the configuration.
    pub legacy_jobs_keep_days: u64,
}

impl Keep {
    pub fn of(cfg: &Config) -> Keep {
        Keep {
            history_keep: cfg.history_keep as u64,
            history_keep_days: cfg.history_keep_days,
            managed_keep_days: cfg.managed_keep_days,
            legacy_jobs_keep_days: legacy_jobs_keep_days(cfg.jobs_keep_days),
        }
    }

    /// The numbers a sweep goes by: for each one the larger of the
    /// caller's own (`self`) and the one in the configuration file of the
    /// state directory (`file`; the defaults when there is no such file or
    /// it is not valid).
    ///
    /// Programs with different configurations may share a state directory
    /// (the `task-traffic-controller` command and a program that embeds the
    /// library), and neither may remove what the other still wants. The
    /// file is what the command goes by, so every sweep reads it; nothing
    /// is recorded, and a number changed in the file counts from the next
    /// sweep on.
    pub fn at_least(self, file: &Keep) -> Keep {
        Keep {
            history_keep: self.history_keep.max(file.history_keep),
            history_keep_days: self.history_keep_days.max(file.history_keep_days),
            managed_keep_days: self.managed_keep_days.max(file.managed_keep_days),
            legacy_jobs_keep_days: self.legacy_jobs_keep_days.max(file.legacy_jobs_keep_days),
        }
    }
}

/// Said once in a process: the configuration file cannot be used.
static CONFIG_SAID: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The retention numbers of the configuration file of this state directory
/// ([`crate::Paths::config_file`]: the file the `task-traffic-controller`
/// command reads). No file: the defaults. A file that cannot be read or is
/// not valid: the defaults too, and that is noted, once in a process.
fn file_keep(ctx: &Context, errors: &mut Errors) -> Keep {
    let path = ctx.paths.config_file();
    match Config::load(path) {
        Ok(cfg) => Keep::of(&cfg),
        Err(e) => {
            if !CONFIG_SAID.swap(true, std::sync::atomic::Ordering::SeqCst) {
                errors.note(format_args!(
                    "{}: {e}; the cleanup goes by the defaults where they keep more than \
                     the numbers of this program",
                    path.display()
                ));
            }
            Keep::of(&Config::default())
        }
    }
}

/// `days` days before `now`; `None` when that is before the calendar
/// begins, so no number in a configuration can make the arithmetic fail:
/// nothing is then old enough.
pub fn days_before(now: DateTime<Utc>, days: u64) -> Option<DateTime<Utc>> {
    let days = Duration::try_days(i64::try_from(days).ok()?)?;
    now.checked_sub_signed(days)
}

fn age_at_least(t: DateTime<Utc>, now: DateTime<Utc>, secs: i64) -> bool {
    now.signed_duration_since(t) >= Duration::seconds(secs)
}

/// What a sweep did.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Report {
    pub reaped: usize,
    pub history_dropped: usize,
    pub markers_removed: usize,
    pub receipts_removed: usize,
    pub strays_removed: usize,
    /// Steps that failed; the others still ran.
    pub errors: Vec<String>,
    /// False when something was left for the next sweep: a lock was busy,
    /// the sweep reached [`AUTO_MAX_ACTIONS`] or its time budget, or a stop
    /// was asked for.
    pub complete: bool,
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "reaped {} dead entries, trimmed {} history records, \
             removed {} old measurement markers, removed {} old managed receipts, \
             removed {} stray files",
            self.reaped,
            self.history_dropped,
            self.markers_removed,
            self.receipts_removed,
            self.strays_removed,
        )
    }
}

// --------------------------------------------------------------- stamp

/// The stamp file (`last-sweep`): when the sweep last finished and when it
/// was last tried. Only what the throttle needs.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stamp {
    /// When a sweep last did everything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete: Option<DateTime<Utc>>,
    /// When a sweep was last started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<DateTime<Utc>>,
    /// Where the next automatic sweep goes on looking through `managed/`,
    /// when the last one ran out of time before it had looked at every
    /// file ([`Cursor`]). Without it a directory with more files than can
    /// be read in one sweep's time would never be looked at to its end, and
    /// no sweep would ever finish.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_cursor: Option<Cursor>,
    /// The last sweep looked at `managed/` to its end and dealt with what
    /// it found there, but did not do everything else (a lock was busy, or
    /// it ran out of time). The next automatic sweep does not look through
    /// `managed/` again, which would start from the oldest file and take
    /// the time the other stages need; a sweep that completes clears it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub managed_done: bool,
}

/// The file of `managed/` a sweep looked at last: files are looked at oldest
/// first, by (time written, id), and the next sweep goes on after this one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub at: DateTime<Utc>,
    pub id: String,
}

/// What reading the stamp file gave.
#[derive(Debug, Clone, PartialEq)]
pub enum StampRead {
    /// No file: no sweep was ever due here.
    Absent,
    /// A file that cannot be read or understood.
    Unreadable,
    Read(Stamp),
}

/// What the text of a stamp file says; `None` when it says nothing usable
/// (empty, cut short, not ours).
pub fn parse_stamp(text: &str) -> Option<Stamp> {
    serde_json::from_str(text.trim()).ok()
}

/// What to do about the automatic sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Due {
    /// First use of this state directory: only write the stamp. Nothing
    /// can be old yet.
    Arm,
    Sweep,
    No,
}

/// Only an absent stamp arms the clock. A stamp that cannot be read or
/// understood means a sweep is due (a full disk leaves an empty stamp, and
/// that is when the sweep is needed). Otherwise a sweep is due
/// [`SWEEP_EVERY_SECS`] after the last complete one, or at once when that
/// is in the future (the clock went back) or never happened — but not
/// within [`RETRY_AFTER_SECS`] of the last try.
pub fn due(read: &StampRead, now: DateTime<Utc>) -> Due {
    let stamp = match read {
        StampRead::Absent => return Due::Arm,
        StampRead::Unreadable => return Due::Sweep,
        StampRead::Read(s) => s,
    };
    if stamp
        .attempt
        .is_some_and(|a| a <= now && !age_at_least(a, now, RETRY_AFTER_SECS))
    {
        return Due::No;
    }
    match stamp.complete {
        Some(last) if last <= now && !age_at_least(last, now, SWEEP_EVERY_SECS) => Due::No,
        _ => Due::Sweep,
    }
}

fn read_stamp(path: &Path) -> StampRead {
    match std::fs::read_to_string(path) {
        Ok(text) => parse_stamp(&text).map_or(StampRead::Unreadable, StampRead::Read),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => StampRead::Absent,
        Err(_) => StampRead::Unreadable,
    }
}

/// Written whole or not at all: a temporary file beside it, then a rename,
/// so no reader ever finds half a stamp. (The file the name points to
/// changes with every write; see [`sweep_if_due`] for why the lock on it
/// still lets only one process sweep.)
fn write_stamp(path: &Path, stamp: &Stamp) -> std::io::Result<()> {
    use std::io::Write;
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(dir)?;
    let mut tmp = crate::paths::temp_file_in(dir)?;
    tmp.write_all(
        serde_json::to_string(stamp)
            .map_err(std::io::Error::other)?
            .as_bytes(),
    )?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

/// Run the sweep when it is due ([`due`]); `None` when it is not, or when
/// another process is sweeping. Failed steps are in [`Report::errors`];
/// nothing is printed and nothing fails the caller, so an embedder may
/// ignore the result.
///
/// The library calls this itself at the end of [`crate::exec::run_gated`]
/// and of [`crate::managed::finish`]: after the command, never before it,
/// and only when the command ended by itself. A program that writes state
/// by other means (only [`crate::managed::record_measurement`], say) calls
/// it from its own entry points, after its work.
///
/// It takes at most [`Context::sweep_budget`] and ends early, at the next
/// item, when [`crate::Supervisor::stop_pending`] says a stop was asked
/// for; what is left is done [`RETRY_AFTER_SECS`] later.
///
/// One process sweeps at a time: the stamp is read again under a lock on
/// the stamp file, and the sweeper writes its start into the stamp before
/// it does anything. A process that locks the file an earlier write
/// replaced therefore still reads, by name, a stamp that says "not due".
pub fn sweep_if_due(ctx: &Context, cfg: &Config) -> Option<Report> {
    sweep_if_due_keep(ctx, &Keep::of(cfg), &|| false)
}

/// [`sweep_if_due`] with the caller's numbers and one more thing that can
/// ask for a stop.
pub(crate) fn sweep_if_due_keep(
    ctx: &Context,
    own: &Keep,
    stop: &dyn Fn() -> bool,
) -> Option<Report> {
    let stop = || stop() || ctx.supervisor.stop_pending();
    if stop() {
        return None;
    }
    let path = ctx.paths.sweep_stamp();
    let now = ctx.clock.now();
    match due(&read_stamp(&path), now) {
        Due::No => return None,
        Due::Arm => {
            let armed = Stamp {
                complete: Some(now),
                attempt: None,
                managed_cursor: None,
                managed_done: false,
            };
            // A stamp that cannot be written must not mean "never sweep".
            if write_stamp(&path, &armed).is_ok() {
                return None;
            }
        }
        Due::Sweep => {}
    }
    // One sweeper at a time, without waiting. When the stamp cannot even
    // be opened the sweep still runs.
    let _one = match lock::try_acquire(&path) {
        Ok(None) => return None,
        Ok(Some(lock)) => Some(lock),
        Err(_) => None,
    };
    // Again, now that nobody else can be deciding: another process may
    // just have swept, or be sweeping with its lock on the file that was
    // here a moment ago.
    let before = match read_stamp(&path) {
        StampRead::Read(s) if due(&StampRead::Read(s.clone()), now) == Due::No => return None,
        StampRead::Read(s) => s,
        _ => Stamp::default(),
    };
    Some(run(ctx, own, before, Some(ctx.sweep_budget), &stop))
}

/// The sweep the library runs by itself after a command: when it is due,
/// within the budget, and never in the caller's way. `stop` is one more
/// thing that can ask for a stop (a caller's own cancellation). Each failed
/// step is given to `say` as a `<program>: cleanup: ...`
/// line, and a line already said in this process is not said again. A
/// panic in the sweep ends here: it is said once and the caller goes on.
pub(crate) fn after_command(
    ctx: &Context,
    own: &Keep,
    stop: &dyn Fn() -> bool,
    say: &dyn Fn(&str),
) {
    let swept = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        sweep_if_due_keep(ctx, own, stop)
    }));
    let lines = match swept {
        Ok(report) => report.map_or(Vec::new(), |r| r.errors),
        Err(_) => vec![
            "stopped by an internal error (see above); the command is not \
                        affected, and the cleanup is tried again later"
                .to_string(),
        ],
    };
    for line in lines {
        if first_time(&line) {
            // Whoever is told may fail too: that is not the caller's
            // business either.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                say(&format!("{}: cleanup: {line}", ctx.program))
            }));
        }
    }
}

/// Whether `line` was not said before in this process (the first
/// [`SAID_MAX`] different lines are remembered; after that nothing new is
/// said).
fn first_time(line: &str) -> bool {
    static SAID: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let mut said = SAID.lock().unwrap_or_else(|p| p.into_inner());
    if said.len() >= SAID_MAX || said.iter().any(|s| s == line) {
        return false;
    }
    said.push(line.to_string());
    true
}

/// How many different cleanup lines a process says ([`after_command`]).
const SAID_MAX: usize = 32;

/// Apply every retention rule now (what `gc` does): the same rules as the
/// automatic sweep, but it waits for the locks, has no limit on how much it
/// removes or how long it takes, and scans processes to release managed
/// entries whose owner is gone. Every step runs even when an earlier one
/// failed.
///
/// It does not take the sweeper's lock (an automatic sweep at the same
/// time does no harm: every stage has its own lock); it writes the stamp
/// the same way, whole, so it cannot damage it.
pub fn sweep(ctx: &Context, cfg: &Config) -> Report {
    let before = match read_stamp(&ctx.paths.sweep_stamp()) {
        StampRead::Read(s) => s,
        _ => Stamp::default(),
    };
    run(ctx, &Keep::of(cfg), before, None, &|| false)
}

/// Whether the time is up: `end` is when (`None`: never).
pub fn time_is_up(end: Option<Instant>, now: Instant) -> bool {
    end.is_some_and(|end| now >= end)
}

/// What is left of a sweep's allowance.
struct Allowance<'a> {
    left: usize,
    /// How long a stage may look, and how long it may remove
    /// ([`slice_of`]; `None`: no budget).
    slice: Option<std::time::Duration>,
    /// When the stage that is running must stop looking, once it has
    /// begun to.
    look: Option<Instant>,
    /// When it must stop removing, once it has begun to.
    act: Option<Instant>,
    stop: &'a dyn Fn() -> bool,
    /// Something was left undone.
    short: bool,
}

impl Allowance<'_> {
    /// A stage begins: its time for looking starts with its first look,
    /// its time for removing with its first removal.
    fn begin(&mut self) {
        self.look = None;
        self.act = None;
    }

    /// Whether there is time left until `end`, which is set at the first
    /// call, and nobody asked for a stop. Notes when not.
    fn within(&mut self, looking: bool) -> bool {
        let now = Instant::now();
        let slice = self.slice;
        let end = if looking {
            &mut self.look
        } else {
            &mut self.act
        };
        if end.is_none() {
            *end = slice.map(|s| now + s);
        }
        if time_is_up(*end, now) || (self.stop)() {
            self.short = true;
            return false;
        }
        true
    }

    /// Whether the sweep may look at its next item.
    fn go(&mut self) -> bool {
        self.within(true)
    }

    /// Whether one more action may be done; notes when it may not.
    fn take(&mut self) -> bool {
        if !self.within(false) {
            return false;
        }
        if self.left == 0 {
            self.short = true;
            return false;
        }
        self.left -= 1;
        true
    }
}

struct Errors {
    shown: Vec<String>,
    more: usize,
}

impl Errors {
    fn note(&mut self, what: impl fmt::Display) {
        if self.shown.len() < MAX_ERRORS {
            self.shown.push(what.to_string());
        } else {
            self.more += 1;
        }
    }

    fn ok<T>(&mut self, name: &str, res: Result<T>) -> Option<T> {
        res.map_err(|e| self.note(format_args!("{name}: {e}"))).ok()
    }

    fn done(mut self) -> Vec<String> {
        if self.more > 0 {
            self.shown.push(format!("and {} more", self.more));
        }
        self.shown
    }
}

/// The sweep. `budget`: `None` is `gc` (wait for the locks, no limits).
fn run(
    ctx: &Context,
    own: &Keep,
    before: Stamp,
    budget: Option<std::time::Duration>,
    stop: &dyn Fn() -> bool,
) -> Report {
    let auto = budget.is_some();
    let now = ctx.clock.now();
    let path = ctx.paths.sweep_stamp();
    // Before the work, so that a process arriving meanwhile stays away.
    let mut stamp = Stamp {
        complete: before.complete,
        attempt: Some(now),
        managed_cursor: before.managed_cursor.clone(),
        managed_done: before.managed_done,
    };
    let mut stamp_error = write_stamp(&path, &stamp).err();

    let mut r = Report::default();
    let mut errors = Errors {
        shown: Vec::new(),
        more: 0,
    };
    let keep = own.at_least(&file_keep(ctx, &mut errors));
    let mut allow = Allowance {
        left: if auto { AUTO_MAX_ACTIONS } else { usize::MAX },
        slice: budget.map(slice_of),
        look: None,
        act: None,
        stop,
        short: false,
    };

    // Stage 1: dead ledger entries, leases nobody has, managed receipts.
    // What may go is found first, without any lock (the listing, the reads
    // and the parsing); the ledger lock is then held only to look at each
    // of those again and remove it, which the allowance bounds.
    allow.begin();
    let leases = lock::old_lease_ids(ctx, &mut || allow.go());
    // `managed/` has its own time for looking (see `SWEEP_SLICES`).
    allow.begin();
    // `gc` (no budget) always looks through all of `managed/`; an automatic
    // sweep goes on where the last one stopped, or does not look through
    // `managed/` at all when the last one did and was kept from finishing
    // by another stage.
    let skip_managed = auto && before.managed_done;
    let (sidecars, resume) = if skip_managed {
        (Vec::new(), None)
    } else {
        managed::sidecar_candidates(
            ctx,
            keep.managed_keep_days,
            before.managed_cursor.as_ref().filter(|_| auto),
            &mut || allow.go(),
        )
    };
    // Where the next sweep goes on, and whether `managed/` is done for this
    // round. Unchanged when the ledger could not be used.
    let mut next_cursor = before.managed_cursor.clone();
    let mut next_done = before.managed_done;
    if !auto {
        lock::refresh_verdicts(ctx);
    }
    let guard = if auto {
        errors
            .ok("ledger", lock::try_acquire(&ctx.paths.ledger_lock()))
            .flatten()
    } else {
        errors.ok("ledger", lock::ledger(ctx))
    };
    let mut ledger: Option<Ledger> = None;
    match guard {
        None => allow.short = true,
        Some(_guard) => {
            if let Some((l, reaped)) = errors.ok("ledger", reap(ctx)) {
                r.reaped = reaped;
                lock::remove_orphan_leases(ctx, &l, &leases, &mut || allow.take());
                let (removed, dealt) = managed::remove_sidecars_locked(
                    ctx,
                    &l,
                    &sidecars,
                    keep.managed_keep_days,
                    &mut || allow.take(),
                );
                r.receipts_removed = removed;
                if dealt == sidecars.len() {
                    // All dealt with: on from where the looking stopped.
                    next_done = resume.is_none();
                    next_cursor = resume;
                } else if dealt > 0 {
                    // Cut short: on after the last one dealt with. One that
                    // could not be removed is passed too (and looked at
                    // again in the next round), so that a round always
                    // gets further.
                    next_done = false;
                    next_cursor = Some(sidecars[dealt - 1].clone());
                }
                ledger = Some(l);
            }
        }
    }
    // The stray files only need to know which ids have an
    // entry. With the lock busy the ledger is read as it is (it is replaced
    // whole, never written in place): an entry added since is a command
    // that holds its lease, which is asked before anything of it goes.
    let ledger = ledger.or_else(|| errors.ok("ledger", Ledger::load(&ctx.paths.ledger_file())));

    // Stage 2: the history and the measurement markers, under the history
    // lock. One rewrite of the history is one item.
    allow.begin();
    if allow.go() {
        let guard = if auto {
            errors
                .ok("history", lock::try_acquire(&ctx.paths.history_lock()))
                .flatten()
        } else {
            errors.ok(
                "history",
                lock::acquire(&ctx.paths.history_lock(), ctx.ledger_lock_timeout),
            )
        };
        match guard {
            None => allow.short = true,
            Some(_guard) => {
                r.history_dropped = errors
                    .ok(
                        "history",
                        managed::trim_history_locked(
                            ctx,
                            usize::try_from(keep.history_keep).unwrap_or(usize::MAX),
                            // No cutoff when the number of days is beyond
                            // the calendar: no key is then too old.
                            days_before(now, keep.history_keep_days),
                        ),
                    )
                    .unwrap_or(0);
                if allow.go() {
                    r.markers_removed = errors
                        .ok("measurements", managed::gc_measurements_locked(ctx))
                        .unwrap_or(0);
                }
            }
        }
    }

    if let Some(ledger) = &ledger {
        allow.begin();
        sweep_strays(ctx, &keep, ledger, &mut r, &mut errors, &mut allow);
    } else {
        allow.short = true;
    }

    r.complete = !allow.short;
    if r.complete {
        stamp.complete = Some(now);
        stamp.attempt = None;
        // A complete sweep looked at every file: the next starts anew.
        next_cursor = None;
        next_done = false;
    }
    if r.complete || next_cursor != stamp.managed_cursor || next_done != stamp.managed_done {
        stamp.managed_cursor = next_cursor;
        stamp.managed_done = next_done;
        if let Err(e) = write_stamp(&path, &stamp) {
            stamp_error = Some(e);
        }
    }
    if let Some(e) = stamp_error {
        errors.note(format_args!(
            "{}: {e}; the cleanup ran, and runs again after the next command until this file \
             can be written",
            path.display()
        ));
    }
    r.errors = errors.done();
    r
}

/// Reap dead ledger entries. Returns the ledger as it is now and how many
/// entries were reaped. The caller holds the ledger lock.
fn reap(ctx: &Context) -> Result<(Ledger, usize)> {
    let mut ledger = Ledger::load(&ctx.paths.ledger_file())?;
    let dead = lock::reap_dead(ctx, &mut ledger);
    if !dead.is_empty() {
        ledger.save(&ctx.paths.ledger_file())?;
    }
    Ok((ledger, dead.len()))
}

// ------------------------------------------------------------- sidecars

/// What a `managed/<id>.json` says.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SidecarKind {
    /// Its command ended then.
    Ended(DateTime<Utc>),
    /// Registered and never launched: with no ledger entry, what a crash
    /// between writing the sidecar and saving the ledger left.
    NeverLaunched,
    /// Not JSON at all: a write that was cut short.
    Unparseable,
    /// A launch was begun, or the file is another version's. With a
    /// ledger entry it is the reaper's or `resolve`'s to settle; without
    /// one nothing ever looks at it again.
    Other,
}

/// What the sweep knows about one `managed/<id>.json`.
#[derive(Debug, Clone, PartialEq)]
pub struct SidecarView {
    pub kind: SidecarKind,
    /// The ledger has an entry for it.
    pub in_ledger: bool,
    /// Its owner holds the lease.
    pub lease_held: bool,
    /// The child (or its process group's leader) it records is running, or
    /// cannot be told apart from a running one ([`pid_alive`]). Only asked
    /// for [`SidecarKind::Other`].
    pub child_alive: bool,
    pub modified: DateTime<Utc>,
}

/// Whether a managed sidecar goes. Never while the ledger has its entry or
/// its owner holds the lease. One that records an end goes
/// `managed_keep_days` after it (a repeated registration finds the outcome
/// until then). One that was never launched, or is not JSON, goes once the
/// file is [`STRAY_AFTER_SECS`] old: nothing was started for it. One whose
/// launch was begun, or that another version wrote, goes when the file was
/// last written `managed_keep_days` ago: with an entry it is held for
/// `resolve`, but without one (the ledger was lost, or the release could
/// not be written down) nothing charges for it or settles it any more, and
/// the same time a finished one is remembered is given to it. Even then it
/// stays while the child it records is still running.
///
/// The caller asks for the lease last, and only for a sidecar that would
/// go with `lease_held` false: looking at a lease locks it for an instant,
/// which a released version that is taking it does not forgive.
pub fn sidecar_due(v: &SidecarView, now: DateTime<Utc>, keep_days: u64) -> bool {
    if v.in_ledger || v.lease_held {
        return false;
    }
    // The command may still run with its ledger lost: removing the sidecar
    // would let the same id be registered and run twice.
    if v.kind == SidecarKind::Other && v.child_alive {
        return false;
    }
    let kept_days = |t: DateTime<Utc>| days_before(now, keep_days).is_some_and(|cutoff| t < cutoff);
    match v.kind {
        SidecarKind::Ended(t) => kept_days(t),
        SidecarKind::NeverLaunched | SidecarKind::Unparseable => {
            age_at_least(v.modified, now, STRAY_AFTER_SECS)
        }
        SidecarKind::Other => kept_days(v.modified),
    }
}

// ------------------------------------------------------------- strays

/// One file in a directory the sweep looks at.
#[derive(Debug, Clone, PartialEq)]
pub struct FileInfo {
    pub name: String,
    pub modified: DateTime<Utc>,
}

fn old_enough(f: &FileInfo, now: DateTime<Utc>) -> bool {
    age_at_least(f.modified, now, STRAY_AFTER_SECS)
}

/// Whose temporary file a name is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TempOwner {
    /// Ours, made by this process id ([`crate::paths::TEMP_PREFIX`]).
    Pid(u32),
    /// Ours by its prefix, but the rest says nothing: kept.
    Unknown,
    /// The name released versions gave their temporary files (`.tmp` and
    /// six letters or digits). It names no owner.
    Legacy,
}

/// `None` for a name that is not a temporary file of this tool.
pub fn temp_owner(name: &str) -> Option<TempOwner> {
    if let Some(rest) = name.strip_prefix(crate::paths::TEMP_PREFIX) {
        return Some(
            rest.split_once('.')
                .and_then(|(pid, _)| pid.parse().ok())
                .map_or(TempOwner::Unknown, TempOwner::Pid),
        );
    }
    let rest = name.strip_prefix(".tmp")?;
    (!rest.is_empty() && rest.bytes().all(|b| b.is_ascii_alphanumeric()))
        .then_some(TempOwner::Legacy)
}

/// Temporary files of an interrupted atomic write that nothing can still
/// be using: [`STRAY_AFTER_SECS`] old, and their writer gone (`alive` says
/// whether a pid is; a writer stopped for longer than that hour keeps its
/// file). A name with no readable pid is kept. A released version's file
/// names no owner and goes by age alone, and only where `legacy` allows
/// (the tool's own directories). Any other name is kept.
pub fn stale_temp_files(
    files: &[FileInfo],
    alive: &dyn Fn(u32) -> bool,
    legacy: bool,
    now: DateTime<Utc>,
) -> Vec<String> {
    files
        .iter()
        .filter(|f| {
            old_enough(f, now)
                && match temp_owner(&f.name) {
                    Some(TempOwner::Pid(pid)) => !alive(pid),
                    Some(TempOwner::Legacy) => legacy,
                    Some(TempOwner::Unknown) | None => false,
                }
        })
        .map(|f| f.name.clone())
        .collect()
}

/// Whether the process `pid` exists, asked with signal 0 only. A pid that
/// must never be signalled (0, 1, or one that would wrap to a negative
/// number and so name a group or everything) counts as alive.
pub fn pid_alive(pid: u32) -> bool {
    if pid <= 1 || pid > i32::MAX as u32 {
        return true;
    }
    // SAFETY: signal 0 delivers nothing; the pid is a single process.
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    rc == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// The ids in the legacy `jobs/` directory ([`crate::Paths::legacy_jobs_dir`])
/// whose newest file (`<id>.json`, `.log`, `.exit`, `.waiter`) was last
/// changed more than `keep_days` days ago ([`legacy_jobs_keep_days`]: what
/// the versions that wrote them kept a finished job for). Whether the job
/// is live is for the caller to ask. Files with any other name are not
/// looked at.
pub fn legacy_job_ids(files: &[FileInfo], now: DateTime<Utc>, keep_days: u64) -> Vec<String> {
    let Some(cutoff) = days_before(now, keep_days) else {
        return Vec::new();
    };
    // Per id: the newest change.
    let mut newest: BTreeMap<&str, DateTime<Utc>> = BTreeMap::new();
    for f in files {
        let Some(id) = legacy_job_id_of(&f.name) else {
            continue;
        };
        let t = newest.entry(id).or_insert(f.modified);
        *t = (*t).max(f.modified);
    }
    newest
        .into_iter()
        .filter(|(_, t)| *t < cutoff)
        .map(|(id, _)| id.to_string())
        .collect()
}

/// The job id of a file name of a job of the versions before 0.14.0
/// (`<id>.json`, `.log`, `.exit` or `.waiter`); `None` for any other name.
fn legacy_job_id_of(name: &str) -> Option<&str> {
    let (id, ext) = name.rsplit_once('.')?;
    (!id.is_empty() && matches!(ext, "json" | "log" | "exit" | "waiter")).then_some(id)
}

/// The days the versions before 0.14.0 kept a finished job for, by their
/// rule: `jobs_keep_days` (1 when unset), 0 counting as 1, at most 3650.
pub fn legacy_jobs_keep_days(configured: Option<u64>) -> u64 {
    configured.unwrap_or(1).clamp(1, 3650)
}

/// The plain files of `dir` whose name is `wanted`. Only those are looked
/// at (`stat`): a directory of many other files costs its listing alone.
fn list_files(dir: &Path, wanted: &dyn Fn(&str) -> bool) -> Vec<FileInfo> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    rd.flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            if !wanted(&name) {
                return None;
            }
            let m = e.metadata().ok()?;
            if !m.is_file() {
                return None;
            }
            Some(FileInfo {
                name,
                modified: DateTime::<Utc>::from(m.modified().ok()?),
            })
        })
        .collect()
}

/// Whether somebody may still use legacy job `id`, by the rules of the
/// versions that wrote it: a ledger entry, a `wait` holding its waiter lock,
/// or its lease held by a runner. The ledger is looked at first (it costs
/// nothing) and the locks last: looking at a lock locks it for an instant.
fn legacy_job_is_live(ctx: &Context, ledger: &Ledger, id: &str) -> bool {
    ledger.find(id).is_some()
        || !legacy_job_files_are_plain(ctx, id)
        || lock::is_held(&legacy_job_file(ctx, id, "waiter"))
        || lock::lease_is_held(ctx, id)
}

/// Whether each file of legacy job `id` that exists is a regular file. A
/// symbolic link (or anything else) under one of its names keeps the job:
/// the sweep opens and empties these files, and must not do so through a
/// link to something outside `jobs/`.
fn legacy_job_files_are_plain(ctx: &Context, id: &str) -> bool {
    ["json", "log", "exit", "waiter"].iter().all(|ext| {
        match std::fs::symlink_metadata(legacy_job_file(ctx, id, ext)) {
            Ok(m) => m.file_type().is_file(),
            Err(e) => e.kind() == std::io::ErrorKind::NotFound,
        }
    })
}

/// Open `path` for writing without following a symbolic link at its last
/// component (`create`: make it when it is missing).
fn open_no_follow(path: &Path, create: bool) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(false)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

fn legacy_job_file(ctx: &Context, id: &str, ext: &str) -> std::path::PathBuf {
    ctx.paths.legacy_jobs_dir().join(format!("{id}.{ext}"))
}

/// Remove the files of legacy job `id` while holding its waiter lock
/// (taken without waiting), so no `wait` of an older version can be reading
/// them or start to; the waiter lock goes last. False when somebody holds
/// it and nothing was removed.
fn remove_legacy_job(ctx: &Context, id: &str) -> bool {
    use fs2::FileExt;
    // Looked at again here, and every file below is opened without
    // following a link: nothing outside `jobs/` is ever opened or changed.
    if !legacy_job_files_are_plain(ctx, id) {
        return false;
    }
    let waiter = legacy_job_file(ctx, id, "waiter");
    let Ok(held) = open_no_follow(&waiter, true) else {
        return false;
    };
    if held.try_lock_exclusive().is_err() {
        return false;
    }
    // The log is emptied first, in place: a process the job left behind
    // may still hold it open, and would otherwise keep its space until it
    // exits.
    let log = legacy_job_file(ctx, id, "log");
    if let Ok(f) = open_no_follow(&log, false) {
        let _ = f.set_len(0);
    }
    for ext in ["log", "exit", "json"] {
        let _ = std::fs::remove_file(legacy_job_file(ctx, id, ext));
    }
    let _ = std::fs::remove_file(waiter);
    drop(held);
    true
}

/// Leftover temporary files and what the background jobs of versions
/// before 0.14.0 left. Temporary files: in the state directory, the legacy
/// `jobs/` and `managed/`, and, by this version's own name only, in the
/// directory of a history file kept elsewhere (that directory is not ours).
/// In `jobs/`, the files of each job [`legacy_job_ids`] finds, and then the
/// directory itself once it is empty (a directory with anything else in it
/// stays).
fn sweep_strays(
    ctx: &Context,
    keep: &Keep,
    ledger: &Ledger,
    r: &mut Report,
    errors: &mut Errors,
    allow: &mut Allowance,
) {
    let now = ctx.clock.now();
    let state = ctx.paths.state_dir().to_path_buf();
    let mut dirs = vec![
        (state.clone(), true),
        (ctx.paths.legacy_jobs_dir(), true),
        (ctx.paths.managed_dir(), true),
    ];
    if let Some(dir) = ctx.paths.history_file().parent() {
        if dir != state {
            dirs.push((dir.to_path_buf(), false));
        }
    }
    for (dir, legacy) in dirs {
        // A listing is an item of the stage's time: the directories after
        // it wait for the next sweep. Only names of temporary files are
        // looked at further (`managed/` holds a sidecar per command).
        if !allow.go() {
            return;
        }
        let temps = list_files(&dir, &|name| temp_owner(name).is_some());
        for name in stale_temp_files(&temps, &pid_alive, legacy, now) {
            if !allow.take() {
                return;
            }
            match std::fs::remove_file(dir.join(&name)) {
                Ok(()) => r.strays_removed += 1,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => errors.note(format_args!("{}: {e}", dir.join(&name).display())),
            }
        }
    }
    let jobs_dir = ctx.paths.legacy_jobs_dir();
    // A `jobs` that is a symbolic link (or not a directory) is not ours to
    // empty.
    if !std::fs::symlink_metadata(&jobs_dir).is_ok_and(|m| m.file_type().is_dir()) {
        return;
    }
    if !allow.go() {
        return;
    }
    let job_files = list_files(&jobs_dir, &|name| legacy_job_id_of(name).is_some());
    for id in legacy_job_ids(&job_files, now, keep.legacy_jobs_keep_days) {
        if !allow.go() {
            return;
        }
        if legacy_job_is_live(ctx, ledger, &id) {
            continue;
        }
        if !allow.take() {
            return;
        }
        if remove_legacy_job(ctx, &id) {
            r.strays_removed += 1;
        }
    }
    // Fails, and so keeps it, while anything is left in it.
    let _ = std::fs::remove_dir(&jobs_dir);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + secs, 0).unwrap()
    }

    const DAY: i64 = 86_400;

    fn stamp(complete: Option<i64>, attempt: Option<i64>) -> StampRead {
        StampRead::Read(Stamp {
            complete: complete.map(t),
            attempt: attempt.map(t),
            managed_cursor: None,
            managed_done: false,
        })
    }

    #[test]
    fn only_an_absent_stamp_arms_the_clock_and_an_unreadable_one_is_due() {
        assert_eq!(due(&StampRead::Absent, t(0)), Due::Arm);
        assert_eq!(due(&StampRead::Unreadable, t(0)), Due::Sweep);
        // Readable, but it never recorded a complete sweep.
        assert_eq!(due(&stamp(None, None), t(0)), Due::Sweep);
        assert_eq!(parse_stamp(""), None);
        assert_eq!(parse_stamp("2026-01-01T00:00:00Z"), None);
        assert_eq!(parse_stamp("{\"complete\":\"2026-01-"), None);
        assert_eq!(parse_stamp(" {} \n"), Some(Stamp::default()));
    }

    #[test]
    fn the_sweep_is_due_exactly_after_the_interval_or_from_a_future_stamp() {
        let now = t(0);
        assert_eq!(due(&stamp(Some(-SWEEP_EVERY_SECS + 1), None), now), Due::No);
        assert_eq!(due(&stamp(Some(-SWEEP_EVERY_SECS), None), now), Due::Sweep);
        assert_eq!(due(&stamp(Some(0), None), now), Due::No);
        assert_eq!(due(&stamp(Some(1), None), now), Due::Sweep);
    }

    #[test]
    fn an_unfinished_sweep_is_tried_again_after_the_retry_time_and_not_before() {
        let now = t(0);
        let old = Some(-2 * SWEEP_EVERY_SECS);
        assert_eq!(due(&stamp(old, Some(-RETRY_AFTER_SECS + 1)), now), Due::No);
        assert_eq!(due(&stamp(old, Some(-RETRY_AFTER_SECS)), now), Due::Sweep);
        assert_eq!(due(&stamp(None, Some(0)), now), Due::No);
        // A try recorded in the future (the clock went back) holds nothing.
        assert_eq!(due(&stamp(old, Some(1)), now), Due::Sweep);
        // A recent try does not make a fresh complete sweep due.
        assert_eq!(due(&stamp(Some(-5), Some(-RETRY_AFTER_SECS)), now), Due::No);
    }

    #[test]
    fn each_number_is_the_larger_of_the_callers_and_the_files() {
        let own = Keep {
            history_keep: 10,
            history_keep_days: 20,
            managed_keep_days: 50,
            legacy_jobs_keep_days: 2,
        };
        let file = Keep {
            history_keep: 11,
            history_keep_days: 19,
            managed_keep_days: 51,
            legacy_jobs_keep_days: 3,
        };
        let both = Keep {
            history_keep: 11,
            history_keep_days: 20,
            managed_keep_days: 51,
            legacy_jobs_keep_days: 3,
        };
        assert_eq!(own.at_least(&file), both);
        assert_eq!(file.at_least(&own), both);
        assert_eq!(own.at_least(&own), own);
    }

    #[test]
    fn the_time_is_up_at_the_end_and_never_without_one() {
        let now = Instant::now();
        let ms = std::time::Duration::from_millis;
        assert!(!time_is_up(None, now));
        assert!(!time_is_up(Some(now + ms(1)), now));
        assert!(time_is_up(Some(now), now));
        assert!(time_is_up(Some(now), now + ms(1)));
    }

    #[test]
    fn the_budget_is_split_in_eight_equal_parts() {
        let ms = std::time::Duration::from_millis;
        assert_eq!(slice_of(SWEEP_BUDGET), ms(25));
        assert_eq!(slice_of(ms(8)), ms(1));
        assert_eq!(slice_of(ms(0)), ms(0));
    }

    /// Looking and removing each have their own time in a stage, counted
    /// from the first look and the first removal: what was found can be
    /// removed even when looking took all its time.
    #[test]
    fn a_stage_that_ran_out_of_time_looking_still_removes() {
        let mut allow = Allowance {
            left: 2,
            slice: Some(std::time::Duration::from_secs(3600)),
            look: None,
            act: None,
            stop: &|| false,
            short: false,
        };
        assert!(allow.go());
        // Its time for looking is over.
        allow.look = Some(Instant::now());
        assert!(!allow.go());
        assert!(allow.short);
        // Removing has not begun: it has its whole time, and its count.
        assert!(allow.take() && allow.take());
        assert!(!allow.take());
        // The next stage starts afresh; a stop ends everything.
        allow.begin();
        assert!(allow.go());
        allow.left = 1;
        allow.act = Some(Instant::now());
        assert!(!allow.take());
        assert_eq!(allow.left, 1);
        allow.begin();
        allow.stop = &|| true;
        assert!(!allow.go() && !allow.take());
        // No budget: never out of time.
        allow.stop = &|| false;
        allow.slice = None;
        allow.begin();
        assert!(allow.go() && allow.take());
        assert_eq!((allow.look, allow.act), (None, None));
    }

    #[test]
    fn no_number_of_days_can_make_the_date_arithmetic_fail() {
        let now = t(0);
        assert_eq!(days_before(now, 0), Some(now));
        assert_eq!(days_before(now, 1), Some(t(-DAY)));
        assert_eq!(days_before(now, u64::MAX), None);
        assert_eq!(days_before(now, i64::MAX as u64), None);
        assert_eq!(days_before(now, 200_000_000), None);
        // Nothing is old enough then: kept, not removed, and no panic.
        let s = sidecar(Some(-3000 * DAY), false, false, 3000 * DAY);
        assert!(!sidecar_due(&s, now, u64::MAX));
    }

    fn sidecar(ended: Option<i64>, in_ledger: bool, lease_held: bool, age: i64) -> SidecarView {
        SidecarView {
            kind: ended.map_or(SidecarKind::NeverLaunched, |s| SidecarKind::Ended(t(s))),
            in_ledger,
            lease_held,
            child_alive: false,
            modified: t(-age),
        }
    }

    #[test]
    fn a_sidecar_goes_by_its_end_or_by_its_age_when_it_never_got_an_entry() {
        let now = t(0);
        // Ended: keep_days after the end, whatever the file's age.
        assert!(!sidecar_due(
            &sidecar(Some(-7 * DAY), false, false, 9 * DAY),
            now,
            7
        ));
        assert!(sidecar_due(
            &sidecar(Some(-7 * DAY - 1), false, false, 0),
            now,
            7
        ));
        // No end recorded (or unreadable): an hour after it was written.
        assert!(!sidecar_due(
            &sidecar(None, false, false, STRAY_AFTER_SECS - 1),
            now,
            7
        ));
        assert!(sidecar_due(
            &sidecar(None, false, false, STRAY_AFTER_SECS),
            now,
            7
        ));
        let of = |kind, age| SidecarView {
            kind,
            ..sidecar(None, false, false, age)
        };
        assert!(!sidecar_due(
            &of(SidecarKind::Unparseable, STRAY_AFTER_SECS - 1),
            now,
            7
        ));
        assert!(sidecar_due(
            &of(SidecarKind::Unparseable, STRAY_AFTER_SECS),
            now,
            7
        ));
        // A launch that was begun, or another version's file: keep_days
        // after it was last written.
        assert!(!sidecar_due(&of(SidecarKind::Other, 7 * DAY), now, 7));
        assert!(sidecar_due(&of(SidecarKind::Other, 7 * DAY + 1), now, 7));
        for held in [(true, false), (false, true)] {
            let v = SidecarView {
                kind: SidecarKind::Other,
                ..sidecar(None, held.0, held.1, 900 * DAY)
            };
            assert!(!sidecar_due(&v, now, 7));
        }
        // Never with an entry or a held lease.
        assert!(!sidecar_due(&sidecar(None, true, false, 9 * DAY), now, 7));
        assert!(!sidecar_due(&sidecar(None, false, true, 9 * DAY), now, 7));
        assert!(!sidecar_due(
            &sidecar(Some(-9 * DAY), true, false, 9 * DAY),
            now,
            7
        ));
        assert!(!sidecar_due(
            &sidecar(Some(-9 * DAY), false, true, 9 * DAY),
            now,
            7
        ));
    }

    /// Looking at a lease locks it for an instant, which a released
    /// version that is just taking it takes for an owner. So a sweep looks
    /// at no lease at all unless age, ledger and exit record have already
    /// said that something goes.
    #[test]
    fn a_sweep_with_nothing_due_looks_at_no_lease() {
        use crate::{FakeClock, FixedBoot, FixedLive, Paths};
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(FakeClock::new(Utc::now()));
        let mut ctx = Context::new(Paths::new(dir.path().join("s"), dir.path().join("c.toml")))
            .with_live(Arc::new(FixedLive(None)))
            .with_boot(Arc::new(FixedBoot(Some("b".into()))))
            .with_clock(clock.clone());
        ctx.sweep_budget = std::time::Duration::from_secs(3600);
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 86400);
        let age = |p: std::path::PathBuf| {
            std::fs::File::options()
                .write(true)
                .open(p)
                .unwrap()
                .set_modified(old)
                .unwrap();
        };
        // A legacy job's file that is not a day old, and lease files as a
        // released version leaves them.
        let jobs_dir = ctx.paths.legacy_jobs_dir();
        std::fs::create_dir_all(&jobs_dir).unwrap();
        std::fs::write(jobs_dir.join("young.log"), "out\n").unwrap();
        std::fs::create_dir_all(ctx.paths.leases_dir()).unwrap();
        for id in ["done", "young", "fresh"] {
            std::fs::write(ctx.paths.lease_file(id), "").unwrap();
        }
        // A sidecar that is being written (not JSON yet, not an hour old).
        std::fs::create_dir_all(ctx.paths.managed_dir()).unwrap();
        std::fs::write(ctx.paths.managed_file("fresh"), "{").unwrap();
        std::fs::write(
            ctx.paths.sweep_stamp(),
            r#"{"complete":"2000-01-01T00:00:00Z"}"#,
        )
        .unwrap();
        lock::LEASE_LOOKS.with(|n| n.set(0));
        let report = sweep_if_due(&ctx, &Config::default()).expect("due");
        assert!(report.complete, "{report:?}");
        assert_eq!(lock::LEASE_LOOKS.with(|n| n.get()), 0);
        assert!(jobs_dir.join("young.log").exists());

        // Something is due (a legacy job's files all two days old, a sidecar
        // nobody finished writing an hour ago): now, and only for those,
        // the lease is asked, and a held one keeps both.
        std::fs::write(jobs_dir.join("dead.log"), "out\n").unwrap();
        age(jobs_dir.join("dead.log"));
        std::fs::write(ctx.paths.managed_file("cut"), "{").unwrap();
        age(ctx.paths.managed_file("cut"));
        let held = [
            lock::take_lease(&ctx, "dead").unwrap(),
            lock::take_lease(&ctx, "cut").unwrap(),
        ];
        lock::LEASE_LOOKS.with(|n| n.set(0));
        let report = sweep(&ctx, &Config::default());
        assert_eq!((report.strays_removed, report.receipts_removed), (0, 0));
        assert_eq!(lock::LEASE_LOOKS.with(|n| n.get()), 2);
        drop(held);
        let report = sweep(&ctx, &Config::default());
        assert_eq!((report.strays_removed, report.receipts_removed), (1, 1));
        assert!(!jobs_dir.join("dead.log").exists());
    }

    fn file(name: &str, age: i64) -> FileInfo {
        FileInfo {
            name: name.into(),
            modified: t(-age),
        }
    }

    #[test]
    fn a_temp_name_says_whose_it_is() {
        assert_eq!(temp_owner(".ttc-tmp.123.AbC"), Some(TempOwner::Pid(123)));
        assert_eq!(temp_owner(".ttc-tmp.0.x"), Some(TempOwner::Pid(0)));
        assert_eq!(temp_owner(".ttc-tmp.x.AbC"), Some(TempOwner::Unknown));
        assert_eq!(temp_owner(".ttc-tmp.123"), Some(TempOwner::Unknown));
        assert_eq!(temp_owner(".ttc-tmp.-5.x"), Some(TempOwner::Unknown));
        assert_eq!(temp_owner(".ttc-tmp."), Some(TempOwner::Unknown));
        assert_eq!(temp_owner(".tmpAbC123"), Some(TempOwner::Legacy));
        assert_eq!(temp_owner(".tmp"), None);
        assert_eq!(temp_owner(".tmp.x"), None);
        assert_eq!(temp_owner("tmpAbC123"), None);
        assert_eq!(temp_owner("ledger.json"), None);
    }

    #[test]
    fn temp_files_go_at_the_age_limit_when_their_writer_is_gone_and_other_names_stay() {
        let now = t(0);
        let alive = |pid: u32| pid == 7;
        let files = [
            file(".ttc-tmp.8.gone", STRAY_AFTER_SECS),
            file(".ttc-tmp.8.young", STRAY_AFTER_SECS - 1),
            file(".ttc-tmp.7.stopped", 10 * DAY),
            file(".ttc-tmp.x.unknown", 10 * DAY),
            file(".tmpAbC123", STRAY_AFTER_SECS),
            file(".tmpYoung1", STRAY_AFTER_SECS - 1),
            file("ledger.json", 10 * DAY),
            file("tmp-not-ours", 10 * DAY),
        ];
        assert_eq!(
            stale_temp_files(&files, &alive, true, now),
            vec![".ttc-tmp.8.gone", ".tmpAbC123"]
        );
        // Where the directory is not ours, only names of this version go.
        assert_eq!(
            stale_temp_files(&files, &alive, false, now),
            vec![".ttc-tmp.8.gone"]
        );
    }

    #[test]
    fn a_pid_that_must_not_be_signalled_counts_as_alive() {
        assert!(pid_alive(0));
        assert!(pid_alive(1));
        assert!(pid_alive(u32::MAX));
        assert!(pid_alive(i32::MAX as u32 + 1));
        assert!(pid_alive(std::process::id()));
        // A child that has exited and been reaped is gone.
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        assert!(!pid_alive(pid));
    }

    #[test]
    fn legacy_job_files_go_when_the_newest_is_older_than_the_old_keep_period() {
        let now = t(0);
        let files = [
            file("gone.log", DAY + 1),
            file("gone.exit", DAY + 1),
            file("gone.waiter", 2 * DAY),
            file("whole.json", 9 * DAY),
            file("whole.log", 9 * DAY),
            // One young file keeps the whole id: a runner still appends,
            // or one stalled between its start and its lease.
            file("young.log", 9 * DAY),
            file("young.json", DAY - 1),
            // A finished job younger than the keep period: an old `wait`
            // may still come for its result.
            file("done.exit", DAY - 1),
            file("done.log", DAY - 1),
            // Other names are not job files.
            file("notes.txt", 9 * DAY),
            file("README", 9 * DAY),
            file(".log", 9 * DAY),
        ];
        assert_eq!(legacy_job_ids(&files, now, 1), vec!["gone", "whole"]);
        assert_eq!(legacy_job_ids(&files, now, 3), vec!["whole"]);
        assert!(legacy_job_ids(&files, now, u64::MAX).is_empty());
    }

    #[test]
    fn the_old_keep_period_is_read_as_the_old_versions_read_it() {
        assert_eq!(legacy_jobs_keep_days(None), 1);
        assert_eq!(legacy_jobs_keep_days(Some(0)), 1);
        assert_eq!(legacy_jobs_keep_days(Some(5)), 5);
        assert_eq!(legacy_jobs_keep_days(Some(u64::MAX)), 3650);
        let cfg = Config::parse("jobs_keep_days = 5").unwrap();
        assert_eq!(Keep::of(&cfg).legacy_jobs_keep_days, 5);
        assert_eq!(Keep::of(&Config::default()).legacy_jobs_keep_days, 1);
    }

    /// A context on a temporary state directory, its clock now, and a way
    /// to set a file's last change that many seconds back.
    fn legacy_ctx(dir: &Path) -> Context {
        use crate::{FakeClock, FixedBoot, FixedLive, Paths};
        use std::sync::Arc;
        let mut ctx = Context::new(Paths::new(dir.join("s"), dir.join("c.toml")))
            .with_live(Arc::new(FixedLive(None)))
            .with_boot(Arc::new(FixedBoot(Some("b".into()))))
            .with_clock(Arc::new(FakeClock::new(Utc::now())));
        ctx.sweep_budget = std::time::Duration::from_secs(3600);
        std::fs::create_dir_all(ctx.paths.state_dir()).unwrap();
        ctx
    }

    fn set_age(p: &Path, secs: u64) {
        let when = std::time::SystemTime::now() - std::time::Duration::from_secs(secs);
        std::fs::File::options()
            .write(true)
            .open(p)
            .unwrap()
            .set_modified(when)
            .unwrap();
    }

    fn legacy_job(ctx: &Context, id: &str, age_secs: u64) {
        let jobs = ctx.paths.legacy_jobs_dir();
        std::fs::create_dir_all(&jobs).unwrap();
        for ext in ["json", "log", "exit"] {
            let p = jobs.join(format!("{id}.{ext}"));
            std::fs::write(&p, "x").unwrap();
            set_age(&p, age_secs);
        }
    }

    #[test]
    fn a_finished_legacy_job_stays_for_the_keep_period_from_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = legacy_ctx(dir.path());
        let jobs = ctx.paths.legacy_jobs_dir();
        legacy_job(&ctx, "young", 2 * 3600);
        legacy_job(&ctx, "old", 2 * 86400);
        legacy_job(&ctx, "older", 4 * 86400);
        let report = sweep(&ctx, &Config::default());
        assert_eq!(report.strays_removed, 2, "{report:?}");
        assert!(jobs.join("young.exit").exists());
        assert!(!jobs.join("old.exit").exists() && !jobs.join("older.exit").exists());

        // `jobs_keep_days` in the configuration file is honoured.
        legacy_job(&ctx, "old", 2 * 86400);
        legacy_job(&ctx, "older", 4 * 86400);
        std::fs::write(ctx.paths.config_file(), "jobs_keep_days = 3\n").unwrap();
        let report = sweep(&ctx, &Config::default());
        assert_eq!(report.strays_removed, 1, "{report:?}");
        assert!(jobs.join("old.exit").exists() && !jobs.join("older.exit").exists());
    }

    #[test]
    fn a_legacy_job_with_a_linked_file_is_left_and_the_target_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = legacy_ctx(dir.path());
        let jobs = ctx.paths.legacy_jobs_dir();
        let outside = dir.path().join("outside.txt");
        std::fs::write(&outside, "keep me").unwrap();
        legacy_job(&ctx, "linklog", 4 * 86400);
        std::fs::remove_file(jobs.join("linklog.log")).unwrap();
        std::os::unix::fs::symlink(&outside, jobs.join("linklog.log")).unwrap();
        legacy_job(&ctx, "linkwait", 4 * 86400);
        let missing = dir.path().join("made-by-sweep");
        std::os::unix::fs::symlink(&missing, jobs.join("linkwait.waiter")).unwrap();
        let report = sweep(&ctx, &Config::default());
        assert_eq!(report.strays_removed, 0, "{report:?}");
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "keep me");
        assert!(!missing.exists());
        assert!(jobs.join("linklog.json").exists() && jobs.join("linkwait.json").exists());
        // Removing a job looks again, so a link that appears after the
        // listing still keeps it.
        assert!(!remove_legacy_job(&ctx, "linklog"));
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "keep me");
    }

    #[test]
    fn a_linked_jobs_directory_is_not_swept() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = legacy_ctx(dir.path());
        let real = dir.path().join("elsewhere");
        std::fs::create_dir_all(&real).unwrap();
        for ext in ["json", "log", "exit"] {
            let p = real.join(format!("j.{ext}"));
            std::fs::write(&p, "x").unwrap();
            set_age(&p, 4 * 86400);
        }
        std::os::unix::fs::symlink(&real, ctx.paths.legacy_jobs_dir()).unwrap();
        let report = sweep(&ctx, &Config::default());
        assert_eq!(report.strays_removed, 0, "{report:?}");
        for ext in ["json", "log", "exit"] {
            assert!(real.join(format!("j.{ext}")).exists());
        }
        assert_eq!(std::fs::read_to_string(real.join("j.log")).unwrap(), "x");
    }

    #[test]
    fn a_ledger_entry_without_a_lease_keeps_a_legacy_job() {
        use crate::admit::State;
        use crate::ledger::Entry;
        let dir = tempfile::tempdir().unwrap();
        let ctx = legacy_ctx(dir.path());
        legacy_job(&ctx, "entered", 4 * 86400);
        let mut ledger = Ledger::default();
        ledger.entries.push(Entry {
            id: "entered".into(),
            pid: 1,
            state: State::Waiting,
            front: false,
            weight: 1,
            predicted_rss: 0,
            expected_secs: None,
            repo: String::new(),
            subdir: String::new(),
            argv: "x".into(),
            key: "k".into(),
            seq: 1,
            enqueued_at: Utc::now(),
            started_at: None,
            using: None,
            backfilled: false,
            short_lane_ok: false,
            short_lane: false,
            label: None,
            worktree: None,
            branch: None,
            parent: None,
            nested_cpu_secs: 0.0,
            extra: Default::default(),
        });
        assert!(!lock::lease_is_held(&ctx, "entered"));
        assert!(legacy_job_is_live(&ctx, &ledger, "entered"));
        assert!(!legacy_job_is_live(&ctx, &Ledger::default(), "entered"));
    }

    /// A directory with more files than one sweep may look at is looked at
    /// to its end over several sweeps, and the sweep that gets there is
    /// recorded as complete. Before the cursor, the files looked at first
    /// were the same ones every time and no sweep ever finished.
    #[test]
    fn a_sweep_that_runs_out_of_time_goes_on_where_it_stopped_and_then_completes() {
        use std::cell::Cell;
        const N: usize = 7;
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = Context::new(crate::Paths::new(
            dir.path().join("state"),
            dir.path().join("config.toml"),
        ));
        ctx.sweep_budget = std::time::Duration::from_secs(3600);
        std::fs::create_dir_all(ctx.paths.managed_dir()).unwrap();
        // Young and cut short: nothing here is due, so no file is removed
        // and only the looking is left to do.
        for i in 0..N {
            std::fs::write(ctx.paths.managed_file(&format!("m{i}")), "{").unwrap();
        }
        let cfg = Config::default();
        // The next try is due again, with the cursor as the last sweep left it.
        let due_again = |c: &Context| {
            let kept = match read_stamp(&c.paths.sweep_stamp()) {
                StampRead::Read(s) => s.managed_cursor,
                _ => None,
            };
            let stamp = Stamp {
                complete: Some(t(0)),
                attempt: None,
                managed_cursor: kept,
                managed_done: false,
            };
            write_stamp(&c.paths.sweep_stamp(), &stamp).unwrap();
        };
        let stamp_of = |c: &Context| match read_stamp(&c.paths.sweep_stamp()) {
            StampRead::Read(s) => s,
            other => panic!("{other:?}"),
        };
        let mut seen: Vec<Cursor> = Vec::new();
        let mut rounds = 0;
        loop {
            due_again(&ctx);
            // A stop asked for at the third question (the first is the
            // sweep's own, then one before each file looked at: one file
            // is looked at before the stop), until the last file is next.
            let cut_at = if seen.len() + 1 < N { 3 } else { 0 };
            let asked = Cell::new(0);
            let stop = || {
                asked.set(asked.get() + 1);
                asked.get() == cut_at
            };
            let report = sweep_if_due_keep(&ctx, &Keep::of(&cfg), &stop).expect("due");
            assert!(report.errors.is_empty(), "{:?}", report.errors);
            rounds += 1;
            assert!(rounds <= N, "never complete after {rounds} sweeps");
            let stamp = stamp_of(&ctx);
            if report.complete {
                assert_eq!(stamp.managed_cursor, None);
                assert_eq!(stamp.attempt, None);
                break;
            }
            // Not complete: it says where to go on, and that is further
            // than any sweep before got.
            let cursor = stamp.managed_cursor.expect("a cursor");
            assert!(seen
                .last()
                .is_none_or(|c| (&c.at, &c.id) < (&cursor.at, &cursor.id)));
            seen.push(cursor);
        }
        assert!(rounds > 1, "the stop was real: {rounds}");
        assert_eq!(count_files(&ctx.paths.managed_dir()), N);
    }

    /// What was found but not removed (the sweep was stopped first) is not
    /// passed by: the cursor stays, and the next sweep finds it again.
    #[test]
    fn the_cursor_does_not_pass_what_was_found_and_not_removed() {
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = Context::new(crate::Paths::new(
            dir.path().join("state"),
            dir.path().join("config.toml"),
        ));
        ctx.sweep_budget = std::time::Duration::from_secs(3600);
        std::fs::create_dir_all(ctx.paths.managed_dir()).unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(10_000);
        for i in 0..3 {
            let p = ctx.paths.managed_file(&format!("m{i}"));
            std::fs::write(&p, "{").unwrap();
            let f = std::fs::OpenOptions::new().write(true).open(&p).unwrap();
            f.set_modified(old + std::time::Duration::from_secs(i))
                .unwrap();
        }
        std::fs::write(
            ctx.paths.sweep_stamp(),
            r#"{"complete":"2000-01-01T00:00:00Z"}"#,
        )
        .unwrap();
        // The sweep's own question, then one file looked at, then stopped
        // for good: found, not removed, looking not at its end.
        let asked = std::cell::Cell::new(0);
        let stop = || {
            asked.set(asked.get() + 1);
            asked.get() >= 3
        };
        let report = sweep_if_due_keep(&ctx, &Keep::of(&Config::default()), &stop).unwrap();
        assert!(!report.complete);
        assert_eq!(report.receipts_removed, 0);
        assert_eq!(count_files(&ctx.paths.managed_dir()), 3);
        match read_stamp(&ctx.paths.sweep_stamp()) {
            StampRead::Read(s) => assert_eq!(s.managed_cursor, None),
            other => panic!("{other:?}"),
        }
    }

    /// A state directory whose `managed/` holds `n` unparseable files, each
    /// written long ago (so each is due), `m0` the oldest.
    fn due_files(n: u64) -> (tempfile::TempDir, Context) {
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = Context::new(crate::Paths::new(
            dir.path().join("state"),
            dir.path().join("config.toml"),
        ));
        ctx.sweep_budget = std::time::Duration::from_secs(3600);
        std::fs::create_dir_all(ctx.paths.managed_dir()).unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(10_000);
        for i in 0..n {
            let p = ctx.paths.managed_file(&format!("m{i}"));
            std::fs::write(&p, "{").unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&p)
                .unwrap()
                .set_modified(old + std::time::Duration::from_secs(i))
                .unwrap();
        }
        (dir, ctx)
    }

    fn stamp_on_disk(ctx: &Context) -> Stamp {
        match read_stamp(&ctx.paths.sweep_stamp()) {
            StampRead::Read(s) => s,
            other => panic!("{other:?}"),
        }
    }

    /// The next sweep is due again, with the rest of the stamp as it was.
    fn due_again(ctx: &Context) {
        let stamp = match read_stamp(&ctx.paths.sweep_stamp()) {
            StampRead::Read(s) => s,
            _ => Stamp::default(),
        };
        let stamp = Stamp {
            complete: Some(t(0)),
            attempt: None,
            ..stamp
        };
        write_stamp(&ctx.paths.sweep_stamp(), &stamp).unwrap();
    }

    /// One automatic sweep that is stopped at the `cut_at`th question and
    /// from then on. Questions: the sweep's own, one before each file
    /// looked at, one before each removal.
    fn round(ctx: &Context, cut_at: usize) -> Report {
        let asked = std::cell::Cell::new(0);
        let stop = || {
            asked.set(asked.get() + 1);
            asked.get() >= cut_at
        };
        sweep_if_due_keep(ctx, &Keep::of(&Config::default()), &stop).expect("due")
    }

    /// The question at which a round that looks at `remaining` files stops
    /// after it dealt with `dealt` of them; never when all are dealt with.
    fn cut_after(remaining: usize, dealt: usize) -> usize {
        if remaining > dealt {
            1 + remaining + dealt + 1
        } else {
            usize::MAX
        }
    }

    /// Files that cannot be removed: the directory may not be written.
    struct ReadOnly(std::path::PathBuf);
    impl ReadOnly {
        /// `None` when the directory can be written all the same (root).
        fn new(dir: &Path) -> Option<Self> {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
            let guard = ReadOnly(dir.to_path_buf());
            let probe = dir.join("probe");
            if std::fs::write(&probe, "").is_ok() {
                let _ = std::fs::remove_file(&probe);
                return None;
            }
            Some(guard)
        }
    }
    impl Drop for ReadOnly {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    const LONG_AGO: &str = r#"{"complete":"2000-01-01T00:00:00Z"}"#;

    /// A removal that is cut short moves the cursor after what it dealt
    /// with, and not at all when it dealt with nothing.
    #[test]
    fn a_cut_removal_moves_the_cursor_after_what_it_dealt_with() {
        let (_dir, ctx) = due_files(4);
        let Some(_ro) = ReadOnly::new(&ctx.paths.managed_dir()) else {
            return;
        };
        std::fs::write(ctx.paths.sweep_stamp(), LONG_AGO).unwrap();
        // Four looked at, two dealt with (none can be removed).
        let report = round(&ctx, cut_after(4, 2));
        assert!(!report.complete);
        assert_eq!(report.receipts_removed, 0);
        let cursor = stamp_on_disk(&ctx).managed_cursor.expect("a cursor");
        assert_eq!(cursor.id, "m1");
        // From the cursor: two are left to look at, and none is dealt with.
        due_again(&ctx);
        let report = round(&ctx, cut_after(2, 0));
        assert!(!report.complete);
        let stamp = stamp_on_disk(&ctx);
        assert_eq!(stamp.managed_cursor, Some(cursor));
        assert!(!stamp.managed_done);
    }

    /// Files that are due and cannot be removed do not keep a round from
    /// getting further: each round passes what it dealt with, and the last
    /// completes.
    #[test]
    fn files_that_cannot_be_removed_do_not_stop_the_rounds_from_completing() {
        const N: usize = 5;
        const DEALT: usize = 2;
        let (_dir, ctx) = due_files(N as u64);
        let Some(_ro) = ReadOnly::new(&ctx.paths.managed_dir()) else {
            return;
        };
        std::fs::write(ctx.paths.sweep_stamp(), LONG_AGO).unwrap();
        let mut passed = 0;
        let mut rounds = 0;
        loop {
            due_again(&ctx);
            rounds += 1;
            assert!(rounds <= N, "never complete after {rounds} rounds");
            let report = round(&ctx, cut_after(N - passed, DEALT));
            assert_eq!(report.receipts_removed, 0);
            if report.complete {
                let stamp = stamp_on_disk(&ctx);
                assert_eq!(stamp.managed_cursor, None);
                assert!(!stamp.managed_done);
                break;
            }
            let cursor = stamp_on_disk(&ctx).managed_cursor.expect("a cursor");
            passed += DEALT;
            assert_eq!(cursor.id, format!("m{}", passed - 1));
        }
        assert_eq!(rounds, 3);
        assert_eq!(count_files(&ctx.paths.managed_dir()), N);
    }

    /// Due files are removed while the cursor goes on, and after some
    /// rounds the sweep is complete with nothing left.
    #[test]
    fn expired_files_are_removed_while_the_cursor_goes_on_until_the_sweep_completes() {
        const N: usize = 6;
        const DEALT: usize = 2;
        let (_dir, ctx) = due_files(N as u64);
        std::fs::write(ctx.paths.sweep_stamp(), LONG_AGO).unwrap();
        let mut left = N;
        let mut rounds = 0;
        loop {
            due_again(&ctx);
            rounds += 1;
            assert!(rounds <= N, "never complete after {rounds} rounds");
            let report = round(&ctx, cut_after(left, DEALT));
            assert!(report.errors.is_empty(), "{:?}", report.errors);
            assert_eq!(report.receipts_removed, left.min(DEALT));
            left -= left.min(DEALT);
            assert_eq!(count_files(&ctx.paths.managed_dir()), left);
            if report.complete {
                assert_eq!(stamp_on_disk(&ctx).managed_cursor, None);
                break;
            }
            assert!(stamp_on_disk(&ctx).managed_cursor.is_some());
        }
        assert_eq!((rounds, left), (3, 0));
    }

    /// `gc` looks through all of `managed/` whatever the cursor and the
    /// done mark say.
    #[test]
    fn gc_ignores_the_cursor_and_the_done_mark() {
        let (_dir, ctx) = due_files(4);
        let after_m2 = Stamp {
            complete: Some(t(0)),
            attempt: None,
            managed_cursor: Some(Cursor {
                at: DateTime::from_timestamp(4_000_000_000, 0).unwrap(),
                id: "m2".to_string(),
            }),
            managed_done: false,
        };
        write_stamp(&ctx.paths.sweep_stamp(), &after_m2).unwrap();
        let report = sweep(&ctx, &Config::default());
        assert!(report.complete);
        assert_eq!(report.receipts_removed, 4);
        assert_eq!(count_files(&ctx.paths.managed_dir()), 0);
        let (_dir, ctx) = due_files(3);
        let done = Stamp {
            managed_cursor: None,
            managed_done: true,
            ..after_m2
        };
        write_stamp(&ctx.paths.sweep_stamp(), &done).unwrap();
        let report = sweep(&ctx, &Config::default());
        assert_eq!(report.receipts_removed, 3);
        assert_eq!(stamp_on_disk(&ctx).managed_cursor, None);
        assert!(!stamp_on_disk(&ctx).managed_done);
    }

    /// With the ledger lock busy nothing can be dealt with, so the cursor
    /// stays where it was.
    #[test]
    fn the_cursor_stays_while_the_ledger_lock_is_busy() {
        let (_dir, ctx) = due_files(3);
        let before = Stamp {
            complete: Some(t(0)),
            attempt: None,
            managed_cursor: Some(Cursor {
                at: DateTime::from_timestamp(4_000_000_000, 0).unwrap(),
                id: "m0".to_string(),
            }),
            managed_done: false,
        };
        write_stamp(&ctx.paths.sweep_stamp(), &before).unwrap();
        let held = lock::ledger(&ctx).unwrap();
        let report = sweep_if_due_keep(&ctx, &Keep::of(&Config::default()), &|| false).unwrap();
        assert!(!report.complete);
        assert_eq!(report.receipts_removed, 0);
        let stamp = stamp_on_disk(&ctx);
        assert_eq!(stamp.managed_cursor, before.managed_cursor);
        assert!(!stamp.managed_done);
        drop(held);
    }

    /// `managed/` looked at to its end while another stage is short: the
    /// next sweep does not look through it again, and the sweep that
    /// completes clears the mark.
    #[test]
    fn a_sweep_held_up_by_another_stage_does_not_look_through_managed_again() {
        let (_dir, ctx) = due_files(2);
        std::fs::write(ctx.paths.sweep_stamp(), LONG_AGO).unwrap();
        // The history is in use: that stage is short.
        let held = lock::acquire(&ctx.paths.history_lock(), ctx.ledger_lock_timeout).unwrap();
        let report = sweep_if_due_keep(&ctx, &Keep::of(&Config::default()), &|| false).unwrap();
        assert!(!report.complete);
        assert_eq!(report.receipts_removed, 2);
        let stamp = stamp_on_disk(&ctx);
        assert_eq!(stamp.managed_cursor, None);
        assert!(stamp.managed_done);
        drop(held);
        // A file that became due since is not looked at by the next sweep.
        let p = ctx.paths.managed_file("late");
        std::fs::write(&p, "{").unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&p)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(10_000))
            .unwrap();
        due_again(&ctx);
        let report = sweep_if_due_keep(&ctx, &Keep::of(&Config::default()), &|| false).unwrap();
        assert!(report.complete);
        assert_eq!(report.receipts_removed, 0);
        assert!(p.exists());
        assert!(!stamp_on_disk(&ctx).managed_done);
        // The one after starts anew.
        due_again(&ctx);
        let report = sweep_if_due_keep(&ctx, &Keep::of(&Config::default()), &|| false).unwrap();
        assert!(report.complete);
        assert_eq!(report.receipts_removed, 1);
    }

    #[test]
    fn a_broken_cursor_or_an_unknown_field_is_read_as_far_as_it_can_be() {
        // A cursor that is not one: the stamp cannot be understood.
        for bad in [
            r#"{"managed_cursor":"m1"}"#,
            r#"{"managed_cursor":{"at":"yesterday","id":"m1"}}"#,
            r#"{"managed_cursor":{"at":"2026-01-01T00:00:00Z"}}"#,
            r#"{"managed_done":"yes"}"#,
        ] {
            assert_eq!(parse_stamp(bad), None, "{bad}");
        }
        // One that is, and a field a later version may add.
        let s = parse_stamp(
            r#"{"managed_cursor":{"at":"2026-01-01T00:00:00Z","id":"m1"},"managed_done":true,"later":[1]}"#,
        )
        .unwrap();
        assert_eq!(s.managed_cursor.unwrap().id, "m1");
        assert!(s.managed_done);
        // Without them: no cursor, not done, and nothing written for them.
        let plain = parse_stamp(r#"{"complete":"2026-01-01T00:00:00Z"}"#).unwrap();
        assert_eq!(plain.managed_cursor, None);
        assert!(!plain.managed_done);
        let text = serde_json::to_string(&plain).unwrap();
        assert!(!text.contains("managed"), "{text}");
        // An unreadable stamp means a sweep is due, and it is run.
        let (_dir, ctx) = due_files(1);
        std::fs::write(ctx.paths.sweep_stamp(), r#"{"managed_cursor":"m1"}"#).unwrap();
        assert_eq!(due(&read_stamp(&ctx.paths.sweep_stamp()), t(0)), Due::Sweep);
        let report = sweep_if_due_keep(&ctx, &Keep::of(&Config::default()), &|| false).unwrap();
        assert_eq!(report.receipts_removed, 1);
    }

    fn count_files(dir: &Path) -> usize {
        std::fs::read_dir(dir).map_or(0, |rd| rd.count())
    }

    #[test]
    fn candidates_resume_after_the_cursor_and_report_where_they_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::new(crate::Paths::new(
            dir.path().join("state"),
            dir.path().join("config.toml"),
        ));
        std::fs::create_dir_all(ctx.paths.managed_dir()).unwrap();
        let base = std::time::SystemTime::now() - std::time::Duration::from_secs(10_000);
        // Old unparseable files are all due. Ids sort against the file
        // times, so a tie in time is broken by the id.
        for (i, id) in ["a", "b", "c", "d"].iter().enumerate() {
            let p = ctx.paths.managed_file(id);
            std::fs::write(&p, "{").unwrap();
            let when = if i < 2 {
                base
            } else {
                base + std::time::Duration::from_secs(i as u64)
            };
            std::fs::OpenOptions::new()
                .write(true)
                .open(&p)
                .unwrap()
                .set_modified(when)
                .unwrap();
        }
        let mut left = 2;
        let mut go = || {
            left -= 1;
            left >= 0
        };
        let (found, next) = managed::sidecar_candidates(&ctx, 7, None, &mut go);
        assert_eq!(
            found.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            ["a", "b"]
        );
        let next = next.expect("stopped");
        assert_eq!(next.id, "b");
        // Stopped before any file: the cursor given comes back.
        let (found, again) = managed::sidecar_candidates(&ctx, 7, Some(&next), &mut || false);
        assert!(found.is_empty());
        assert_eq!(again, Some(next.clone()));
        // Goes on after `b` and reaches the end.
        let (found, end) = managed::sidecar_candidates(&ctx, 7, Some(&next), &mut || true);
        assert_eq!(
            found.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            ["c", "d"]
        );
        assert_eq!(end, None);
    }

    #[test]
    fn a_listing_looks_only_at_the_wanted_names() {
        let dir = tempfile::tempdir().unwrap();
        for name in [".tmpAAAAAA", "x.json", ".ttc-tmp.1.a"] {
            std::fs::write(dir.path().join(name), "").unwrap();
        }
        std::fs::create_dir(dir.path().join(".tmpBBBBBB")).unwrap();
        let mut names: Vec<String> = list_files(dir.path(), &|n| temp_owner(n).is_some())
            .into_iter()
            .map(|f| f.name)
            .collect();
        names.sort();
        // Not the sidecar, and not a directory with a wanted name.
        assert_eq!(names, [".tmpAAAAAA", ".ttc-tmp.1.a"]);
        assert_eq!(list_files(&dir.path().join("none"), &|_| true), []);
        assert_eq!(legacy_job_id_of("j1.exit"), Some("j1"));
        assert_eq!(legacy_job_id_of(".log"), None);
        assert_eq!(legacy_job_id_of("j1.lock"), None);
        assert_eq!(legacy_job_id_of("j1"), None);
    }

    /// Each listing of the stray-file stage is an item of its time: a stop
    /// keeps the directories after it for the next sweep, which then goes
    /// on to them.
    #[test]
    fn the_stray_stage_lists_no_directory_past_its_time_and_the_next_sweep_gets_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::new(crate::Paths::new(
            dir.path().join("state"),
            dir.path().join("config.toml"),
        ));
        std::fs::create_dir_all(ctx.paths.managed_dir()).unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(10 * 86_400);
        let stray = |d: &Path| {
            let p = d.join(".tmpAAAAAA");
            std::fs::write(&p, "").unwrap();
            std::fs::File::options()
                .write(true)
                .open(&p)
                .unwrap()
                .set_modified(old)
                .unwrap();
            p
        };
        let in_state = stray(ctx.paths.state_dir());
        let in_managed = stray(&ctx.paths.managed_dir());
        let keep = Keep::of(&Config::default());
        let ledger = Ledger::default();
        let sweep = |calls_allowed: usize| {
            let calls = std::cell::Cell::new(0);
            let stop = || {
                calls.set(calls.get() + 1);
                calls.get() > calls_allowed
            };
            let mut allow = Allowance {
                left: usize::MAX,
                slice: None,
                look: None,
                act: None,
                stop: &stop,
                short: false,
            };
            let mut r = Report::default();
            let mut errors = Errors {
                shown: Vec::new(),
                more: 0,
            };
            sweep_strays(&ctx, &keep, &ledger, &mut r, &mut errors, &mut allow);
            (r.strays_removed, allow.short)
        };
        // The state directory's listing and its one removal, then a stop
        // before the next listing (the legacy `jobs/`, which is missing).
        assert_eq!(sweep(2), (1, true));
        assert!(!in_state.exists() && in_managed.exists());
        assert_eq!(sweep(usize::MAX), (1, false));
        assert!(!in_managed.exists());
    }
}
