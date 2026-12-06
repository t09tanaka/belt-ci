//! Spec 25.7 (b): the references to the toolchain roots and their removal.
//!
//! Who uses or writes a root holds a row in `toolchain_ref` of the worker
//! DB for as long as it may: an attempt or a warm-up from its bind (after
//! it verified the install, before it uses it; what it read before the
//! bind is checked again after it: the receipt must be the one verified)
//! to its end; a builder from before it starts
//! (a tool installer before its helper runs, a setup builder with the roots
//! of its execution binding) until its directory is removed, which happens
//! only after its supervisor and everything it started (the install helper
//! is a node of that supervisor, in a process group the supervisor recorded)
//! are confirmed stopped (`supervised` with `SETTLED`, `settle_in_process`,
//! `reap`, `settle_old`); a template made on a root as long as the template
//! is there.
//!
//! A pass removes at most one root: one not referenced, not used for
//! [`ROOT_MAX_AGE_MS`], or, while the measured roots are more than
//! [`ROOT_MAX_BYTES`], the least recently used. It claims the removal in one
//! transaction with the check (`evicting`, with the claim's number), then
//! renames the root into the trash and removes it, and forgets the row; a
//! claim left by a crash is finished by the next pass. A removal that fails
//! in a way waiting does not cure (another device, an unsafe directory, a
//! rename refused) puts the root back to `live`, counted as used now, and is
//! counted for `doctor`; only a busy `install.lock` keeps the claim for the
//! next pass.
//!
//! There is one remover at a time in the process ([`Remover`]): a pass, a
//! tool builder that finishes the removal of its root, or a consumer that
//! found its root modified. Holding the root's `install.lock`, it renames the
//! root only while the row is still `evicting` with the number it read, and
//! forgets or puts back only that claim: a remover that comes after the root
//! was removed, installed again and claimed again changes nothing.

use super::*;

/// Unused this long, a root goes (the number of the setup templates: both are
/// a cache that makes the next run faster).
pub(crate) const ROOT_MAX_AGE_MS: u64 = 14 * 24 * 3600 * 1000;
/// Above this many bytes of roots, the least recently used unreferenced one goes.
pub(crate) const ROOT_MAX_BYTES: u64 = 20 << 30;
/// The agent's tick runs a pass at most this often (spec 25.11).
const PASS_EVERY_MS: u64 = 60_000;
/// How long a tool builder waits for a removal of its root to finish.
const EVICTION_WAIT_MS: u64 = 60_000;

/// A pass that stops this long for the same reason is told by `doctor`.
pub(crate) const HELD_NOTICE_MS: u64 = 3600 * 1000;

/// How often a tool builder waiting for a removal of its root tries to
/// finish that removal itself.
const EVICTION_FINISH_EVERY_MS: u64 = 1_000;

/// A tool builder of this process between the making of its directory and
/// the writing of its reference (see `Setups::holding_roots`): its directory
/// holds no removal meanwhile. Ends when dropped.
pub(super) struct Holding<'a> {
    setups: &'a Setups,
    id: String,
}

impl<'a> Holding<'a> {
    pub(super) fn begin(setups: &'a Setups, id: &BuilderId) -> Self {
        lock(&setups.holding_roots).insert(id.as_str().to_string());
        Self {
            setups,
            id: id.as_str().to_string(),
        }
    }
}

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        lock(&self.setups.holding_roots).remove(&self.id);
    }
}

/// The one remover of roots of this process, for as long as it is held (see
/// the module).
pub(super) struct Remover<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for Remover<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Another remover is at work: nothing could be claimed now.
pub(super) struct RemoverBusy;

/// What a bind found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RootBind {
    Bound,
    /// No `live` row: the root is treated as not there.
    Absent,
    /// The worker DB cannot be opened now: nothing is used (asked again).
    NoDatabase,
}

/// Why a pass did nothing: another remover (a consumer's or an installer's)
/// is at work. Never recorded for `doctor`: the pass did not run.
pub(crate) const REMOVER_BUSY: &str = "remover_busy";

/// What a pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RootPass {
    pub removed: Vec<String>,
    /// Why nothing was removed, if a gate stopped the pass.
    pub held: Option<&'static str>,
}

/// The roots a binding runs from: every path component of its environment
/// that is a root directly inside `toolchains`.
pub(crate) fn roots_of(binding: &ExecutionBinding, toolchains: &Path) -> Vec<String> {
    roots_in(&binding.activation.environment, toolchains)
}

fn roots_in(environment: &BTreeMap<String, String>, toolchains: &Path) -> Vec<String> {
    let mut found = BTreeSet::new();
    for value in environment.values() {
        for entry in std::env::split_paths(std::ffi::OsStr::new(value)) {
            // Both sides canonical: a link in the state directory's path
            // (macOS `/var`) is not a different place.
            let canonical = std::fs::canonicalize(&entry).ok();
            let Some(rest) = entry
                .strip_prefix(toolchains)
                .ok()
                .or_else(|| canonical.as_deref()?.strip_prefix(toolchains).ok())
            else {
                continue;
            };
            if let Some(name) = rest.components().next() {
                let name = name.as_os_str().to_string_lossy();
                if is_identity(&name) {
                    found.insert(name.into_owned());
                }
            }
        }
    }
    found.into_iter().collect()
}

fn is_identity(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl Setups {
    /// The toolchain directory, canonical (as the bindings' paths are, which
    /// come from `private_tool_root`).
    pub(super) fn toolchains(&self) -> PathBuf {
        std::fs::canonicalize(&self.cfg.state_dir)
            .unwrap_or_else(|_| self.cfg.state_dir.clone())
            .join("toolchains")
    }

    /// The worker DB, opened at the first use (the agent's first tick or the
    /// first bind, whichever comes first): the roots installed before these
    /// tables get a row (once), and the warm-ups of an earlier start are let
    /// go. A failed open is not kept: the next use tries again, and until
    /// then nothing binds, installs or removes.
    pub(super) fn db(&self) -> Option<&WorkerStore> {
        if let Some(db) = self.roots.get() {
            return Some(db);
        }
        let _opening = lock(&self.roots_opening);
        if let Some(db) = self.roots.get() {
            return Some(db);
        }
        let db = WorkerStore::open(&self.cfg.state_dir, &self.cfg.worker_id).ok()?;
        self.open_roots(&db);
        let _ = self.roots.set(db);
        self.roots.get()
    }

    fn open_roots(&self, db: &WorkerStore) {
        if !db.toolchain_roots_seeded().unwrap_or(true) {
            let found = std::fs::read_dir(self.toolchains())
                .map(|rd| {
                    rd.flatten()
                        .filter_map(|e| e.file_name().into_string().ok())
                        .filter(|n| is_identity(n))
                        .filter(|n| {
                            std::fs::symlink_metadata(
                                self.toolchains().join(n).join("receipt.json"),
                            )
                            .is_ok_and(|m| m.is_file())
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let _ = db.seed_toolchain_roots(found, platform::wall_ms());
        }
        let _ = db.toolchain_release_kind("warmup");
    }

    /// The bind of `consumer` to the root of `plan`, after its install was
    /// verified and before it is used.
    pub(super) fn bind_root(&self, consumer: &AttemptId, root: &Path) -> RootBind {
        let Some(db) = self.db() else {
            return RootBind::NoDatabase;
        };
        let Some(identity) = root.file_name().and_then(|n| n.to_str()) else {
            return RootBind::Absent;
        };
        match db.toolchain_bind(identity, consumer.as_str(), platform::wall_ms()) {
            Ok(crate::storage::Bind::Bound) => RootBind::Bound,
            Ok(crate::storage::Bind::Absent) => RootBind::Absent,
            Err(_) => RootBind::NoDatabase,
        }
    }

    /// The consumers waiting for the tool builder `id` are bound to the root
    /// it installed before the builder's own reference goes: no pass can
    /// take the root between the install and their next poll. Under
    /// `inner`, so a consumer released at the same time either is not bound
    /// here or has its reference let go by its release afterwards. The root
    /// is kept in the flight: [`Self::release_tool_roots`] binds the ones
    /// that joined since.
    pub(super) fn hand_off_root(&self, id: &BuilderId, root: &Path) {
        let (Some(db), Some(identity)) = (self.db(), root.file_name().and_then(|n| n.to_str()))
        else {
            return;
        };
        let failed = {
            let mut inner = lock(&self.inner);
            let Some(flight) = inner.flights.get_mut(id) else {
                return;
            };
            flight.root = Some(identity.to_string());
            Self::bind_waiting(&inner, db, id, identity)
        };
        if failed {
            self.count_failed_hand_off(db, identity);
        }
    }

    /// Bind the consumers waiting at `id` to `identity`; `true` when the
    /// write failed. Called with `inner` held (the caller passes its guard's
    /// content): the write is one short transaction, and the consumers
    /// cannot change while it runs.
    fn bind_waiting(inner: &Inner, db: &WorkerStore, id: &BuilderId, identity: &str) -> bool {
        let Some(flight) = inner.flights.get(id) else {
            return false;
        };
        let consumers: Vec<String> = flight
            .refs
            .iter()
            .filter(|c| inner.consumers.contains_key(*c))
            .filter_map(|c| c.rsplit_once("/tool:").map(|(a, _)| a.to_string()))
            .collect();
        !consumers.is_empty()
            && db
                .toolchain_bind_all(identity, consumers, platform::wall_ms())
                .is_err()
    }

    /// A hand-off that could not be written (the database stayed busy): the
    /// consumers are bound by their own next poll, so nothing is lost but the
    /// guarantee that no pass runs in between. Said once on stderr and
    /// counted for `doctor` (best effort: the count is in the same database).
    fn count_failed_hand_off(&self, db: &WorkerStore, identity: &str) {
        let _ = writeln!(
            std::io::stderr(),
            "belt: the waiting consumers were not bound to the toolchain root {identity} (the worker database is busy); each binds at its next poll"
        );
        let _ = db.toolchain_count_hand_off_failure();
    }

    /// The tool builder `id` has removed its directory: its references go.
    /// First, in the one `inner` section, the consumers that joined since the
    /// hand-off are bound and no more join (a later one is bound by its own
    /// poll); the builder's reference goes after, so no consumer waits on
    /// this builder without holding the root. When that bind cannot be
    /// written, the builder's reference stays (the next pass lets it go, as
    /// it does for any builder whose directory is gone).
    pub(super) fn release_tool_roots(&self, id: &BuilderId) {
        let Some(db) = self.db() else {
            return;
        };
        let bound = {
            let mut inner = lock(&self.inner);
            let root = inner.flights.get_mut(id).and_then(|flight| {
                flight.closed = true;
                flight.root.clone()
            });
            match root {
                Some(identity) if Self::bind_waiting(&inner, db, id, &identity) => Err(identity),
                _ => Ok(()),
            }
        };
        match bound {
            Ok(()) => self.release_builder_roots(id),
            Err(identity) => self.count_failed_hand_off(db, &identity),
        }
    }

    /// A tool preparation that finds the worker DB closed waits (the next
    /// poll asks again), for [`SetupConfig::deadline_ms`] (the bound every
    /// builder has, 30 minutes by default); then it fails with the reason
    /// named, instead of staying pending without a word. `now_ms` is monotonic.
    pub(super) fn database_wait(&self, now_ms: u64) -> Option<String> {
        let mut since = lock(&self.roots_unopened_since);
        let begun = *since.get_or_insert(now_ms);
        (now_ms.saturating_sub(begun) >= self.cfg.deadline_ms).then(|| {
            "the worker database (worker.db) cannot be opened (another worker, permissions, or a newer schema); see belt doctor".to_string()
        })
    }

    /// A tool builder references the root it installs into before its helper
    /// starts; while the root is being removed it waits (bounded). A
    /// removal that is claimed but not done (its remover found the root's
    /// `install.lock` busy, or crashed) is finished by the waiting builder
    /// itself, under the gates of a pass, so the wait never depends on when
    /// the next pass comes.
    pub(super) fn hold_root_for_install(&self, id: &BuilderId, root: &Path) -> Result<(), String> {
        let Some(db) = self.db() else {
            return Err("the worker database cannot be opened".into());
        };
        let identity = root
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or("tool root has no name")?;
        let begun = platform::monotonic_ms();
        let mut finish_at = begun;
        loop {
            match db.toolchain_hold_for_install(identity, id.as_str()) {
                Ok(true) => return Ok(()),
                Ok(false) if platform::monotonic_ms().saturating_sub(begun) < EVICTION_WAIT_MS => {
                    if platform::monotonic_ms() >= finish_at {
                        finish_at = platform::monotonic_ms() + EVICTION_FINISH_EVERY_MS;
                        let _ = self.finish_eviction(db, identity);
                        continue;
                    }
                    if self.wanted(id).0 == 0 {
                        return Err("tool preparation cancelled".into());
                    }
                    std::thread::sleep(Duration::from_millis(self.cfg.poll_ms.clamp(1, 100)));
                }
                Ok(false) => return Err("the toolchain root is being removed; try again".into()),
                Err(e) => return Err(e.to_string()),
            }
        }
    }

    pub(super) fn root_installed(&self, root: &Path) {
        if let (Some(db), Some(identity)) = (self.db(), root.file_name().and_then(|n| n.to_str())) {
            let mut installs = lock(&self.installs);
            let _ = db.toolchain_installed(identity, platform::wall_ms());
            *installs.entry(identity.to_string()).or_default() += 1;
        }
    }

    /// How many times this process installed the root `identity`.
    pub(super) fn install_generation(&self, identity: &str) -> u64 {
        lock(&self.installs).get(identity).copied().unwrap_or(0)
    }

    /// `consumer` lets go of the root `identity` it bound (it uses it not).
    pub(super) fn release_consumer_root(&self, consumer: &AttemptId, identity: &str) {
        if let Some(db) = self.db() {
            let _ = db.toolchain_unbind(identity, consumer.as_str());
        }
    }

    /// References of a builder or template to the roots it is made with,
    /// each of which must be `live` (one transaction). `false`: a root is
    /// being removed or the database cannot be written; the build fails.
    pub(super) fn add_root_refs(
        &self,
        identities: Vec<String>,
        kind: &'static str,
        holder: &str,
    ) -> bool {
        if identities.is_empty() {
            return true;
        }
        let Some(db) = self.db() else {
            return false;
        };
        db.toolchain_add_refs(identities, kind, holder)
            .unwrap_or(false)
    }

    /// The builder's directory is gone (so is everything it started): its
    /// references go.
    pub(super) fn release_builder_roots(&self, id: &BuilderId) {
        if let Some(db) = self.db() {
            let _ = db.toolchain_release("builder", id.as_str());
        }
    }

    pub(super) fn release_warmup_roots(&self, consumer: &AttemptId) {
        if let Some(db) = self.db() {
            let _ = db.toolchain_release("warmup", consumer.as_str());
        }
    }

    /// The one remover (see the module), if no other is at work now.
    pub(super) fn remover(&self) -> Option<Remover<'_>> {
        (!self.roots_passing.swap(true, Ordering::SeqCst)).then_some(Remover(&self.roots_passing))
    }

    /// From the agent's tick, at most every [`PASS_EVERY_MS`].
    /// The pass runs on its own thread: measuring or removing a large root
    /// never holds up the tick (or a stop that waits for it).
    pub fn roots_tick(self: &Arc<Self>) {
        let now = platform::monotonic_ms();
        let last = self.last_roots_pass.load(Ordering::SeqCst);
        if last != 0 && now.saturating_sub(last) < PASS_EVERY_MS {
            return;
        }
        if self.roots_passing.load(Ordering::SeqCst) {
            return;
        }
        let stamp = now.max(1);
        self.last_roots_pass.store(stamp, Ordering::SeqCst);
        let me = self.clone();
        let _ = std::thread::Builder::new()
            .name("toolchain-roots".into())
            .spawn(move || {
                me.tick_pass(stamp, last, platform::wall_ms());
            });
    }

    /// The pass a tick started at `stamp` (the one before it at `last`). A
    /// pass that found another remover at work did nothing and does not
    /// count: the tick's stamp is put back, so the next tick (not this
    /// thread, which ends) tries again.
    pub(super) fn tick_pass(&self, stamp: u64, last: u64, now_ms: u64) -> RootPass {
        let pass = self.roots_pass(now_ms);
        if pass.held == Some(REMOVER_BUSY) {
            let _ = self.last_roots_pass.compare_exchange(
                stamp,
                last,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        pass
    }

    /// One pass (see the module): release what is provably over, then
    /// remove at most one root. Nothing while another remover is at work
    /// ([`REMOVER_BUSY`]; a pass from the tick does not count then, and the
    /// next tick tries again).
    pub(crate) fn roots_pass(&self, now_ms: u64) -> RootPass {
        let Some(_remover) = self.remover() else {
            return RootPass {
                held: Some(REMOVER_BUSY),
                ..RootPass::default()
            };
        };
        let Some(db) = self.db() else {
            return RootPass {
                held: Some("no_database"),
                ..RootPass::default()
            };
        };
        let pass = self.roots_pass_on(db, now_ms);
        // For `doctor` (L3): a pass that keeps stopping says why.
        let _ = db.toolchain_set_held(pass.held, now_ms);
        pass
    }

    fn roots_pass_on(&self, db: &WorkerStore, now_ms: u64) -> RootPass {
        let mut pass = RootPass::default();
        // 25.1 principle 8: nothing is removed while an upgrade is on trial.
        if crate::worker::control::in_trial(&self.cfg.state_dir) {
            pass.held = Some("trial");
            return pass;
        }
        // References whose holder is provably gone: a builder whose directory
        // is removed, a template that is no longer in the store.
        for holder in db.toolchain_holders("builder").unwrap_or_default() {
            if !self.cfg.builders().join(&holder).exists() {
                let _ = db.toolchain_release("builder", &holder);
            }
        }
        for holder in db.toolchain_holders("template").unwrap_or_default() {
            if !self.store.holds(&holder) {
                let _ = db.toolchain_release("template", &holder);
            }
        }
        if let Some(held) = self.unproven_references(db) {
            pass.held = Some(held);
            return pass;
        }
        let Ok(rows) = db.toolchain_roots() else {
            pass.held = Some("database");
            return pass;
        };
        // A claim a crash left, first.
        if let Some(row) = rows.iter().find(|r| r.evicting) {
            if self.evict_claimed(db, &row.identity, row.claim, now_ms) == Ok(true) {
                pass.removed.push(row.identity.clone());
            }
            return pass;
        }
        // 14 days unused (a clock that went back makes nothing old).
        let old = now_ms.checked_sub(ROOT_MAX_AGE_MS);
        if let Some(before) = old {
            for row in rows.iter().filter(|r| r.last_used_ms < before) {
                if let Ok(Some(claim)) = db.toolchain_claim(&row.identity, Some(before)) {
                    if self.evict_claimed(db, &row.identity, Some(claim), now_ms) == Ok(true) {
                        pass.removed.push(row.identity.clone());
                    }
                    return pass;
                }
            }
        }
        // Over the size: measure one unmeasured root a pass (the one tried
        // longest ago; a failure stamps the time too, so it does not keep the
        // others unmeasured), not one an installer is writing now, and judge
        // by what is measured (an unmeasured root counts nothing).
        let toolchains = self.toolchains();
        if let Some(row) = rows
            .iter()
            .filter(|r| r.bytes.is_none() && !r.evicting)
            .filter(|r| !adapters::root_install_busy(&toolchains, &r.identity))
            .min_by_key(|r| r.measured_ms)
        {
            let bytes = adapters::root_bytes(&toolchains.join(&row.identity)).ok();
            let _ = db.toolchain_set_bytes(&row.identity, bytes, now_ms);
        }
        let Ok(rows) = db.toolchain_roots() else {
            return pass;
        };
        let total: u64 = rows.iter().filter_map(|r| r.bytes).sum();
        if total > ROOT_MAX_BYTES {
            for row in &rows {
                if let Ok(Some(claim)) = db.toolchain_claim(&row.identity, None) {
                    if self.evict_claimed(db, &row.identity, Some(claim), now_ms) == Ok(true) {
                        pass.removed.push(row.identity.clone());
                    }
                    return pass;
                }
            }
        }
        pass
    }

    /// Finish the claimed removal of `identity`, as the pass that finds a
    /// claim left would (the same gates), unless another remover is at work.
    /// What [`Self::evict_claimed`] answered, if it ran.
    fn finish_eviction(
        &self,
        db: &WorkerStore,
        identity: &str,
    ) -> Option<Result<bool, &'static str>> {
        let _remover = self.remover()?;
        let claim = db
            .toolchain_roots()
            .ok()?
            .into_iter()
            .find(|r| r.identity == identity && r.evicting)?
            .claim;
        if crate::worker::control::in_trial(&self.cfg.state_dir)
            || self.unproven_references(db).is_some()
        {
            return None;
        }
        Some(self.evict_claimed(db, identity, claim, platform::wall_ms()))
    }

    /// Why a root without references may still be used now (the references
    /// do not prove it is not), if it may.
    fn unproven_references(&self, db: &WorkerStore) -> Option<&'static str> {
        // An attempt accepted before the first start with these tables holds
        // no reference to the roots it runs from: nothing goes until it ends.
        if db.toolchain_attempt_from_before().unwrap_or(true) {
            return Some("attempt_from_before");
        }
        if lock(&self.inner).unknown_builder {
            return Some("unknown_builder");
        }
        // A builder directory with no reference row may be one of a version
        // that records none (or one of this version before its first row, or
        // a setup builder with no toolchain): it may use any root, so nothing
        // goes while one is there. A directory is removed only once its
        // builder and what that started are settled. A tool builder of this
        // process that has not written its reference yet started nothing
        // (it may be waiting for this very removal): not counted.
        let mut referenced: BTreeSet<String> = db
            .toolchain_holders("builder")
            .unwrap_or_default()
            .into_iter()
            .collect();
        referenced.extend(lock(&self.holding_roots).iter().cloned());
        let unrecorded = std::fs::read_dir(self.cfg.builders())
            .map(|rd| {
                rd.flatten()
                    .any(|e| !referenced.contains(e.file_name().to_string_lossy().as_ref()))
            })
            .or_else(|e| match e.kind() {
                // No builders directory: no builder.
                std::io::ErrorKind::NotFound => Ok(false),
                _ => Err(e),
            })
            .unwrap_or(true);
        unrecorded.then_some("builder_without_references")
    }

    /// The install in the root of `plan` is not what its receipt names
    /// (`why`: a task wrote into it), as `consumer` found it when the root
    /// was installed `generation` times by this process: it is discarded,
    /// so that the consumer's next poll installs it again, once per
    /// preparation. The consumer only claims the removal (`evicting` in the
    /// worker DB, with a number), as the one remover of the process
    /// ([`Remover`]): the templates made on the root are taken out of the
    /// store while nothing can install it again, and the root is removed
    /// as a pass removes a claimed one ([`Self::evict_claimed`]); a removal
    /// that cannot be done now (its `install.lock` is busy) is finished by
    /// the installer the next poll starts, which waits for it. The claim is
    /// made only while no other attempt, warm-up or builder references the
    /// root and no gate of a pass holds: an install another task may run
    /// from is not removed, and the preparation fails with a reason to
    /// retry. The consumers bound to the root by the same installer's
    /// hand-off that have not been given it yet do not hold it: their
    /// references go with the claim and they leave that installer, so all of
    /// them get the one new install. A root claimed by another consumer
    /// first (or installed again since this one looked), or another remover
    /// at work, is waited for: the consumer is pending, and its next poll
    /// installs (an installer waits for a removal under way) or looks again.
    #[cfg(test)]
    pub(super) fn discard_modified(
        &self,
        consumer: &AttemptId,
        request: &PreparationRequest,
        plan: &adapters::InstallPlan,
        why: &'static str,
        generation: u64,
    ) -> ToolPreparationPoll {
        self.try_discard_modified(consumer, request, plan, why, generation)
            .unwrap_or(ToolPreparationPoll::Pending)
    }

    /// [`Self::discard_modified`], but `Err` when another remover is at
    /// work: nothing was claimed, and the root is still the modified one
    /// (not missing, not being removed), so the consumer must look again
    /// rather than install into it.
    pub(super) fn try_discard_modified(
        &self,
        consumer: &AttemptId,
        request: &PreparationRequest,
        plan: &adapters::InstallPlan,
        why: &'static str,
        generation: u64,
    ) -> Result<ToolPreparationPoll, RemoverBusy> {
        let remover = self.remover().ok_or(RemoverBusy)?;
        Ok(self.discard_modified_as(remover, consumer, request, plan, why, generation))
    }

    fn discard_modified_as(
        &self,
        remover: Remover<'_>,
        consumer: &AttemptId,
        request: &PreparationRequest,
        plan: &adapters::InstallPlan,
        why: &'static str,
        generation: u64,
    ) -> ToolPreparationPoll {
        let what = format!(
            "the installed {} {} was modified ({why})",
            request.tool.as_str(),
            request.evidence.concrete
        );
        let failed =
            |more: &str| ToolPreparationPoll::Failed(PreparationFailure(format!("{what}{more}")));
        let key = format!("{consumer}/tool:{}", request.tool.as_str());
        let retry = "; it is discarded and installed again when that ends: retry";
        let (Some(db), Some(identity)) =
            (self.db(), plan.root().file_name().and_then(|n| n.to_str()))
        else {
            return failed("");
        };
        // Nothing is removed by another remover while this one claims and
        // takes the templates out: they are the ones made on this install.
        let claim = {
            // No install of this root is recorded while the claim is made.
            let installs = lock(&self.installs);
            if installs.get(identity).copied().unwrap_or(0) != generation
                || !db.toolchain_live(identity).unwrap_or(false)
            {
                // Installed again since this consumer looked, or claimed by
                // another: it looks again (or installs) at the next poll.
                None
            } else {
                match lock(&self.inner).consumers.get(&key) {
                    // Installed again already, and modified again.
                    Some(c) if c.discarded => {
                        return failed(" again after it was installed again");
                    }
                    Some(_) => {}
                    None => return failed(""),
                }
                if crate::worker::control::in_trial(&self.cfg.state_dir) {
                    return failed(&format!(" and an upgrade is on trial{retry}"));
                }
                // (It looks at `inner` itself.)
                if let Some(held) = self.unproven_references(db) {
                    return failed(&format!(
                        " and may still be in use ({}){retry}",
                        held_meaning(held)
                    ));
                }
                let mut inner = lock(&self.inner);
                let peers = Self::unhanded_peers(&inner, &key, identity);
                let claim = db.toolchain_claim_modified(
                    identity,
                    consumer.as_str(),
                    peers.iter().map(|(_, attempt)| attempt.clone()).collect(),
                );
                if matches!(claim, Ok(crate::storage::ModifiedClaim::Claimed { .. })) {
                    if let Some(c) = inner.consumers.get_mut(&key) {
                        c.discarded = true;
                    }
                    // The peers were not given the root: they leave their
                    // installer (a validation of theirs under way is then
                    // not used) and install again with this consumer.
                    for (peer, _) in &peers {
                        if let Some(id) =
                            inner.consumers.get_mut(peer).and_then(|c| c.builder.take())
                        {
                            Self::drop_ref(&mut inner, &id, peer);
                        }
                    }
                }
                Some(claim)
            }
        };
        let (claim, templates) = match claim {
            None | Some(Ok(crate::storage::ModifiedClaim::Absent)) => {
                drop(remover);
                self.leave_finished_installer(&key);
                return ToolPreparationPoll::Pending;
            }
            Some(Ok(crate::storage::ModifiedClaim::Held)) => {
                return failed(&format!(" and another task still uses it{retry}"))
            }
            Some(Err(e)) => return failed(&format!("; the worker database: {e}")),
            Some(Ok(crate::storage::ModifiedClaim::Claimed { claim, templates })) => {
                (claim, templates)
            }
        };
        // Made on a modified install: not used again. Moved out of the store
        // now (nothing can install the root again while this remover holds
        // it), removed after. (A crash before this leaves them in the store
        // without references to the root; the template refuses nothing then,
        // see docs/spec.md 25.7 (b).)
        let retired: Vec<PathBuf> = templates
            .iter()
            .filter_map(|name| self.store.retire_named(name))
            .collect();
        let _ = writeln!(
            std::io::stderr(),
            "belt: {what}; the install at {} is discarded and installed again",
            plan.root().display()
        );
        let removed = if crate::worker::control::in_trial(&self.cfg.state_dir)
            || self.unproven_references(db).is_some()
        {
            // A gate closed since the claim: the claim stays, and the
            // installer the next poll starts finishes it (as a pass would).
            Ok(false)
        } else {
            self.evict_claimed(db, identity, Some(claim), platform::wall_ms())
        };
        drop(remover);
        for path in retired {
            let _ = crate::setup::store::remove_tree(&path);
        }
        if let Err(e) = removed {
            // Put back to `live` (by `evict_claimed`): the consumer did not
            // get a new install, so a later modified one is not "again".
            if let Some(c) = lock(&self.inner).consumers.get_mut(&key) {
                c.discarded = false;
            }
            return failed(&format!("; it could not be removed: {e}"));
        }
        self.leave_finished_installer(&key);
        ToolPreparationPoll::Pending
    }

    /// The consumers other than `key` that wait at an installer whose root
    /// is `identity` (bound to it by its hand-off) and were not given the
    /// root yet, with their attempts: none of them runs from it. An attempt
    /// one of whose consumers was given the root is not one. Called with
    /// `inner` held, which [`Setups::poll_tool`] holds when it gives a
    /// consumer its root (and records it), so none of these is given it
    /// while the caller claims.
    fn unhanded_peers(inner: &Inner, key: &str, identity: &str) -> Vec<(String, String)> {
        let own = key.rsplit_once("/tool:").map(|(a, _)| a);
        let given = |attempt: &str| {
            inner.consumers.iter().any(|(k, c)| {
                k.rsplit_once("/tool:").map(|(a, _)| a) == Some(attempt)
                    && c.using.as_deref() == Some(identity)
            })
        };
        inner
            .consumers
            .iter()
            .filter(|(k, _)| k.as_str() != key)
            .filter(|(_, c)| {
                c.builder
                    .as_ref()
                    .and_then(|id| inner.flights.get(id))
                    .is_some_and(|f| f.root.as_deref() == Some(identity))
            })
            .filter_map(|(k, _)| {
                let (attempt, _) = k.rsplit_once("/tool:")?;
                (Some(attempt) != own && !given(attempt)).then(|| (k.clone(), attempt.to_string()))
            })
            .collect()
    }

    /// A finished installer's receipt is not looked at again by consumer
    /// `key`: its next poll installs (or joins an installer).
    fn leave_finished_installer(&self, key: &str) {
        let mut inner = lock(&self.inner);
        if let Some(id) = inner.consumers.get_mut(key).and_then(|c| c.builder.take()) {
            Self::drop_ref(&mut inner, &id, key);
        }
    }

    /// Remove the root of the claim `claim` and forget its row, as the one
    /// remover (the caller holds the [`Remover`]). Holding the root's
    /// `install.lock`, the root is renamed only while the row is still
    /// `evicting` with that claim; a root that is gone already was removed,
    /// and its row is forgotten (with that claim). `Ok(true)` only when this
    /// call renamed the root or forgot the claimed row: a root gone and a
    /// row forgotten by another is `Ok(false)`. `Ok(false)` too when nothing
    /// was removed and the claim stays as it is: a busy `install.lock` (the
    /// next pass, or a waiting installer, tries again), or a claim that is
    /// not the one read any more (it is another remover's). Any other
    /// failure puts the root back to `live`, used now (only that claim).
    fn evict_claimed(
        &self,
        db: &WorkerStore,
        identity: &str,
        claim: crate::storage::Claim,
        now_ms: u64,
    ) -> Result<bool, &'static str> {
        let still = || db.toolchain_claimed(identity, claim).unwrap_or(false);
        match adapters::evict_root(&self.toolchains(), identity, still) {
            Ok(renamed) => {
                let forgot = db.toolchain_forget(identity, claim).unwrap_or(false);
                Ok(renamed || forgot)
            }
            Err("install_lock_busy" | adapters::STALE_CLAIM) => Ok(false),
            Err(e) => {
                let _ = db.toolchain_unclaim(identity, claim, now_ms);
                Err(e)
            }
        }
    }
}

/// The notices of the roots for `doctor`, from the worker DB of
/// `state_dir` (read only): a pass that has stopped for an hour or more for
/// the same reason, and removals that failed.
pub(crate) fn doctor_notices(
    state_dir: &Path,
    worker_id: &crate::ids::WorkerId,
    now_ms: u64,
) -> Vec<String> {
    if !state_dir.join("worker.db").is_file() {
        return Vec::new();
    }
    // `open_read_only` does not compare the worker: the worker's own open
    // does, and refuses a database that belongs to another.
    let Ok(status) = WorkerStore::open_read_only(state_dir).and_then(|db| {
        if db.worker_id() != worker_id {
            return Err(crate::storage::StorageError::Invalid(
                "database belongs to another worker".into(),
            ));
        }
        db.toolchain_status()
    }) else {
        // The worker reads the same file: while it cannot, no root is bound,
        // installed into or removed, and a tool preparation fails after its
        // deadline.
        return vec![
            "the worker database (worker.db) cannot be opened (another worker, permissions, or a newer schema); tool installs and the cleaning of toolchain roots wait for it".to_string(),
        ];
    };
    let mut out = Vec::new();
    if let Some((reason, since)) = status.held {
        if now_ms.saturating_sub(since) >= HELD_NOTICE_MS {
            out.push(format!(
                "the toolchain roots have not been cleaned for {} hour(s): {}",
                now_ms.saturating_sub(since) / 3_600_000,
                held_meaning(&reason)
            ));
        }
    }
    if status.evict_failures > 0 {
        out.push(format!(
            "{} removal(s) of a toolchain root failed (another device, an unsafe directory or a refused rename); the root was kept and is tried again later",
            status.evict_failures
        ));
    }
    if status.hand_off_failures > 0 {
        out.push(format!(
            "{} hand-off(s) of a toolchain root to the consumers waiting for its install could not be written (the worker database was busy); each consumer binds at its next poll",
            status.hand_off_failures
        ));
    }
    out
}

fn held_meaning(reason: &str) -> &'static str {
    match reason {
        "trial" => "an upgrade is on trial; it ends with its commit or rollback",
        "attempt_from_before" => {
            "an attempt accepted before this version is not finished; it clears when that attempt ends"
        }
        "unknown_builder" => {
            "a setup builder left by an earlier start could not be identified; it clears at the next start that settles it"
        }
        "builder_without_references" => {
            "a setup builder directory without references is there (a builder that is running, or one of an earlier version); it clears when that builder ends and its directory is removed"
        }
        "database" | "no_database" => "the worker database could not be read",
        _ => "a gate stopped the pass",
    }
}

#[cfg(test)]
mod tests;
