//! Live machine snapshot via `sysinfo` (spec "Live guards").

use crate::admit::LiveSnapshot;
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use sysinfo::{MemoryRefreshKind, RefreshKind, System};

/// Two CPU samples this far apart give the busy fraction "right now". Used
/// when the process has no recent sample to measure from.
pub const CPU_SAMPLE_INTERVAL: Duration = Duration::from_millis(300);

/// A previous sample older than this is not used as the start of the
/// interval: the average over a long stretch would dilute "right now".
pub const CPU_SAMPLE_MAX_AGE: Duration = Duration::from_secs(5);

/// What to do for the CPU figure, given how long ago this process last
/// sampled the CPU (`None`: never).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CpuPlan {
    /// The last sample is too recent for the counters to have moved
    /// meaningfully: return the figure computed then.
    Reuse,
    /// Sample once, without waiting: the busy fraction since the last sample.
    Refresh,
    /// No usable last sample: sample, wait [`CPU_SAMPLE_INTERVAL`], sample.
    Resample,
}

fn cpu_plan(age: Option<Duration>, min: Duration, max: Duration) -> CpuPlan {
    match age {
        Some(age) if age < min => CpuPlan::Reuse,
        Some(age) if age <= max => CpuPlan::Refresh,
        _ => CpuPlan::Resample,
    }
}

/// CPU counters that report the busy fraction (0.0..=1.0) since the
/// previous `sample` call (the first call only sets the starting point).
trait CpuProbe {
    fn sample(&mut self) -> f64;
}

struct SysinfoCpu(System);

impl SysinfoCpu {
    fn new() -> Self {
        Self(System::new_with_specifics(RefreshKind::nothing()))
    }
}

impl CpuProbe for SysinfoCpu {
    fn sample(&mut self) -> f64 {
        self.0.refresh_cpu_usage();
        (self.0.global_cpu_usage() as f64 / 100.0).clamp(0.0, 1.0)
    }
}

/// The CPU counters of this process and the last figure computed from them.
struct CpuState<P> {
    probe: P,
    /// When the last sample was taken, and the busy fraction it gave.
    last: Option<(Instant, f64)>,
    /// Shortest interval the probe can measure over.
    min: Duration,
}

impl<P: CpuProbe> CpuState<P> {
    fn new(probe: P, min: Duration) -> Self {
        Self {
            probe,
            last: None,
            min,
        }
    }
}

/// A last figure older than this is too old to hand out while a fresh one is
/// measured in the background: the caller waits for the measurement instead.
pub const CPU_SAMPLE_STALE_LIMIT: Duration = Duration::from_secs(60);

struct CpuInner<P> {
    state: Option<CpuState<P>>,
    /// A two-sample measurement is under way (its wait is not under the
    /// lock). Nobody else touches the probe meanwhile: a sample in between
    /// would move the start of the interval being measured.
    resampling: bool,
}

/// The CPU state shared by every caller of a process. Only quick things are
/// done under the lock (reading the clock, one probe sample); the wait of a
/// measurement is not, so a caller never blocks behind someone else's wait
/// unless it has no figure at all to answer with.
struct CpuShared<P> {
    inner: Mutex<CpuInner<P>>,
    /// Signalled when a measurement ends.
    done: Condvar,
}

impl<P: CpuProbe> CpuShared<P> {
    const fn new() -> Self {
        Self {
            inner: Mutex::new(CpuInner {
                state: None,
                resampling: false,
            }),
            done: Condvar::new(),
        }
    }

    /// A panic while sampling leaves nothing half-written that matters: the
    /// next call measures again from whatever the counters hold.
    fn lock(&self) -> MutexGuard<'_, CpuInner<P>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The busy fraction "now", made by `init` on the first call. `now` is
    /// read before a sample to decide and after it to stamp, so an interval
    /// judged long enough here is never shorter on the clock the probe keeps
    /// for itself.
    ///
    /// - A recent figure is returned as it is; a slightly older one is
    ///   brought up to date with one sample and no wait.
    /// - A figure too old to measure from (but not older than
    ///   `stale_limit`) is returned at once, and `kick` is called to run
    ///   [`Self::finish_resample`] on another thread. With `stale_limit` at
    ///   [`CPU_SAMPLE_MAX_AGE`] no such figure exists: nothing older than
    ///   that is ever returned.
    /// - With no usable figure the caller measures itself (sample, `sleep`,
    ///   sample) without holding the lock. Callers arriving meanwhile wait for
    ///   that measurement, or take the older figure if it is not older than
    ///   `stale_limit`, so one measurement serves all of them.
    fn busy(
        &self,
        stale_limit: Duration,
        init: impl Fn() -> CpuState<P>,
        now: impl Fn() -> Instant,
        sleep: impl FnOnce(Duration),
        kick: impl FnOnce(),
    ) -> f64 {
        let mut guard = self.lock();
        loop {
            if guard.state.is_none() {
                guard.state = Some(init());
            }
            let in_flight = guard.resampling;
            let state = guard.state.as_mut().expect("set above");
            match (state.last, in_flight) {
                (Some((at, busy)), true) if now().saturating_duration_since(at) <= stale_limit => {
                    return busy
                }
                (_, true) => {
                    guard = self.done.wait(guard).unwrap_or_else(|e| e.into_inner());
                    continue;
                }
                _ => {}
            }
            let age = state
                .last
                .map(|(at, _)| now().saturating_duration_since(at));
            match (cpu_plan(age, state.min, CPU_SAMPLE_MAX_AGE), state.last) {
                (CpuPlan::Reuse, Some((_, busy))) => return busy,
                (CpuPlan::Refresh, _) => {
                    let busy = state.probe.sample();
                    state.last = Some((now(), busy));
                    return busy;
                }
                (CpuPlan::Resample, Some((_, busy))) if age.is_some_and(|a| a <= stale_limit) => {
                    guard.resampling = true;
                    drop(guard);
                    kick();
                    return busy;
                }
                _ => {
                    guard.resampling = true;
                    drop(guard);
                    return self.finish_resample(now, sleep);
                }
            }
        }
    }

    /// Start a measurement for [`Self::finish_resample`] on another thread
    /// when a snapshot would have to wait for one (see [`needs_resample`]),
    /// unless one is already under way. `kick` must lead to `finish_resample`
    /// (or [`Self::release`] if it cannot).
    fn prepare(&self, init: impl Fn() -> CpuState<P>, now: Instant, kick: impl FnOnce()) {
        let mut guard = self.lock();
        if guard.state.is_none() {
            guard.state = Some(init());
        }
        let last = guard.state.as_ref().and_then(|s| s.last).map(|(at, _)| at);
        if guard.resampling || !needs_resample(last, now) {
            return;
        }
        guard.resampling = true;
        drop(guard);
        kick();
    }

    /// The measurement a caller claimed by setting `resampling`: sample, wait,
    /// sample, with the lock held for neither the wait nor longer than a
    /// sample takes. Always ends the claim, also on a panic.
    fn finish_resample(&self, now: impl Fn() -> Instant, sleep: impl FnOnce(Duration)) -> f64 {
        struct Release<'a, P: CpuProbe>(&'a CpuShared<P>);
        impl<P: CpuProbe> Drop for Release<'_, P> {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        let _release = Release(self);
        let wait = {
            let mut guard = self.lock();
            let state = guard.state.as_mut().expect("claimed after init");
            state.probe.sample();
            CPU_SAMPLE_INTERVAL.max(state.min)
        };
        sleep(wait);
        let mut guard = self.lock();
        let state = guard.state.as_mut().expect("claimed after init");
        let busy = state.probe.sample();
        state.last = Some((now(), busy));
        busy
    }

    /// End a claim and wake the callers waiting for its figure.
    fn release(&self) {
        self.lock().resampling = false;
        self.done.notify_all();
    }
}

/// One per process, so a long-lived caller pays the sampling wait once.
static CPU: CpuShared<SysinfoCpu> = CpuShared::new();

fn cpu_init() -> CpuState<SysinfoCpu> {
    CpuState::new(SysinfoCpu::new(), sysinfo::MINIMUM_CPU_UPDATE_INTERVAL)
}

/// Run a claimed measurement on a thread of its own. The claim is given back
/// when the thread cannot be started, so later callers measure themselves.
fn spawn_resample() {
    let spawned = std::thread::Builder::new()
        .name("cpu-sample".into())
        .spawn(|| {
            CPU.finish_resample(Instant::now, std::thread::sleep);
        });
    if spawned.is_err() {
        CPU.release();
    }
}

fn cpu_busy(stale_limit: Duration) -> f64 {
    CPU.busy(
        stale_limit,
        cpu_init,
        Instant::now,
        std::thread::sleep,
        spawn_resample,
    )
}

/// Take the CPU sample [`snapshot`] would wait for, on a thread of its own,
/// when this process has none recent enough to measure from. A snapshot
/// asked meanwhile takes the older figure when there is one, and otherwise
/// waits for that sample, instead of starting its own wait: the launch of a
/// command no longer waits [`CPU_SAMPLE_INTERVAL`] after its admission. The
/// figure still covers a stretch before the start.
pub fn prepare_cpu() {
    CPU.prepare(cpu_init, Instant::now(), spawn_resample);
}

/// Whether a snapshot taken at `now` would have to resample, that is wait
/// [`CPU_SAMPLE_INTERVAL`]: no sample was taken (`last`), or the last one is
/// too old to measure from (as [`cpu_plan`] judges it).
fn needs_resample(last: Option<Instant>, now: Instant) -> bool {
    last.is_none_or(|at| now.saturating_duration_since(at) > CPU_SAMPLE_MAX_AGE)
}

/// The machine right now, for a decision (admission). Memory and load
/// average are read on every call. The CPU figure is the busy fraction since
/// this process last sampled it when that was between
/// `sysinfo::MINIMUM_CPU_UPDATE_INTERVAL` and [`CPU_SAMPLE_MAX_AGE`] ago, and
/// the previous figure when it was more recent. It is never older than
/// [`CPU_SAMPLE_MAX_AGE`]: otherwise two samples [`CPU_SAMPLE_INTERVAL`] apart
/// are taken (or the measurement already under way is waited for), which
/// blocks for that long, without holding the lock.
pub fn snapshot() -> Option<LiveSnapshot> {
    snapshot_with(CPU_SAMPLE_MAX_AGE)
}

/// [`snapshot`] for a caller that only reports the machine (inspect, top,
/// status, and so belt's Forecast and heartbeat): a CPU figure up to
/// [`CPU_SAMPLE_STALE_LIMIT`] old is answered at once, with a fresh
/// measurement started in the background. Never use it to admit work: an old
/// "idle" figure would let a start in on a busy machine.
pub fn snapshot_for_report() -> Option<LiveSnapshot> {
    snapshot_with(CPU_SAMPLE_STALE_LIMIT)
}

fn snapshot_with(stale_limit: Duration) -> Option<LiveSnapshot> {
    let sys = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    if sys.total_memory() == 0 {
        return None;
    }
    let cpu_busy = cpu_busy(stale_limit);
    Some(LiveSnapshot {
        available_memory: available_memory().unwrap_or_else(|| sys.available_memory()),
        cpu_busy,
        load_avg: System::load_average().one.max(0.0),
    })
}

/// Memory a new command can get without swapping: free (which includes
/// speculative), inactive and purgeable pages. `sysinfo` 0.33 also
/// subtracts the pages the compressor occupies, which are none of these, so
/// with a few tens of GiB compressed it reports 0 and holds every command
/// that does not run alone.
#[cfg(target_os = "macos")]
fn available_memory() -> Option<u64> {
    let mut stat: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
    let mut count = libc::HOST_VM_INFO64_COUNT;
    #[allow(deprecated)]
    let host = unsafe { libc::mach_host_self() };
    let ok = unsafe {
        libc::host_statistics64(
            host,
            libc::HOST_VM_INFO64,
            &mut stat as *mut libc::vm_statistics64 as *mut _,
            &mut count,
        )
    } == libc::KERN_SUCCESS;
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if !ok || page <= 0 {
        return None;
    }
    Some(pages_available(&stat).saturating_mul(page as u64))
}

#[cfg(target_os = "macos")]
fn pages_available(stat: &libc::vm_statistics64) -> u64 {
    u64::from(stat.free_count)
        .saturating_add(u64::from(stat.inactive_count))
        .saturating_add(u64::from(stat.purgeable_count))
}

#[cfg(not(target_os = "macos"))]
fn available_memory() -> Option<u64> {
    None
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;

    #[test]
    fn compressed_pages_do_not_shrink_what_is_available() {
        let mut stat: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
        stat.free_count = 85_000;
        stat.inactive_count = 1_800_000;
        stat.purgeable_count = 4_000;
        stat.compressor_page_count = 2_100_000;
        assert_eq!(pages_available(&stat), 1_889_000);
    }

    #[test]
    fn reads_the_machine() {
        let bytes = available_memory().expect("host_statistics64");
        assert!(bytes > 0);
    }
}

#[cfg(test)]
mod cpu_tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    const MIN: Duration = Duration::from_millis(200);

    /// Returns the queued figures in order and counts the calls.
    struct Scripted {
        figures: Vec<f64>,
        calls: usize,
    }

    impl CpuProbe for Scripted {
        fn sample(&mut self) -> f64 {
            self.calls += 1;
            self.figures.remove(0)
        }
    }

    /// A clock that only moves when told to, and a sleep that moves it.
    struct Harness {
        start: Instant,
        offset: Cell<Duration>,
        sleeps: RefCell<Vec<Duration>>,
        /// Background measurements asked for. They are not run by themselves:
        /// a test runs one with `run_kick`, when it wants it to have happened.
        kicks: Cell<usize>,
    }

    impl Harness {
        fn new() -> Self {
            Self {
                start: Instant::now(),
                offset: Cell::new(Duration::ZERO),
                sleeps: RefCell::new(Vec::new()),
                kicks: Cell::new(0),
            }
        }

        fn advance(&self, by: Duration) {
            self.offset.set(self.offset.get() + by);
        }

        fn now(&self) -> Instant {
            self.start + self.offset.get()
        }

        fn sleep(&self, d: Duration) {
            self.sleeps.borrow_mut().push(d);
            self.advance(d);
        }

        fn busy(&self, s: &CpuShared<Scripted>) -> f64 {
            self.busy_within(s, CPU_SAMPLE_STALE_LIMIT)
        }

        /// What admission asks: nothing older than the freshness limit.
        fn busy_fresh(&self, s: &CpuShared<Scripted>) -> f64 {
            self.busy_within(s, CPU_SAMPLE_MAX_AGE)
        }

        fn busy_within(&self, s: &CpuShared<Scripted>, stale_limit: Duration) -> f64 {
            s.busy(
                stale_limit,
                || unreachable!("the state is made up front"),
                || self.now(),
                |d| self.sleep(d),
                || self.kicks.set(self.kicks.get() + 1),
            )
        }

        fn run_kick(&self, s: &CpuShared<Scripted>) -> f64 {
            s.finish_resample(|| self.now(), |d| self.sleep(d))
        }
    }

    fn shared(figures: &[f64]) -> CpuShared<Scripted> {
        let s = CpuShared::new();
        s.lock().state = Some(state(figures));
        s
    }

    fn calls(s: &CpuShared<Scripted>) -> usize {
        s.lock().state.as_ref().unwrap().probe.calls
    }

    fn state(figures: &[f64]) -> CpuState<Scripted> {
        CpuState::new(
            Scripted {
                figures: figures.to_vec(),
                calls: 0,
            },
            MIN,
        )
    }

    #[test]
    fn only_a_missing_or_too_old_sample_is_prepared() {
        let now = Instant::now() + CPU_SAMPLE_MAX_AGE * 2;
        let ms = Duration::from_millis(1);
        assert!(needs_resample(None, now));
        assert!(!needs_resample(Some(now), now));
        assert!(!needs_resample(Some(now - CPU_SAMPLE_MAX_AGE), now));
        assert!(needs_resample(Some(now - CPU_SAMPLE_MAX_AGE - ms), now));
        // Agrees with what a snapshot would do with the same sample.
        for age in [
            Duration::ZERO,
            MIN,
            CPU_SAMPLE_MAX_AGE,
            CPU_SAMPLE_MAX_AGE + ms,
        ] {
            assert_eq!(
                needs_resample(Some(now - age), now),
                cpu_plan(Some(age), MIN, CPU_SAMPLE_MAX_AGE) == CpuPlan::Resample,
                "{age:?}"
            );
        }
    }

    #[test]
    fn the_machine_s_provider_prepares_a_sample_to_measure_from() {
        use crate::context::LiveProvider;
        crate::context::SystemLive.prepare();
        // Waits for the prepared sample when its thread got the lock first,
        // and takes one of its own otherwise: either way one is kept.
        assert!(snapshot().is_some());
        assert!(CPU.lock().state.as_ref().and_then(|s| s.last).is_some());
    }

    #[test]
    fn plan_boundaries() {
        let max = CPU_SAMPLE_MAX_AGE;
        let ms = Duration::from_millis(1);
        assert_eq!(cpu_plan(None, MIN, max), CpuPlan::Resample);
        assert_eq!(cpu_plan(Some(Duration::ZERO), MIN, max), CpuPlan::Reuse);
        assert_eq!(cpu_plan(Some(MIN - ms), MIN, max), CpuPlan::Reuse);
        assert_eq!(cpu_plan(Some(MIN), MIN, max), CpuPlan::Refresh);
        assert_eq!(cpu_plan(Some(max), MIN, max), CpuPlan::Refresh);
        assert_eq!(cpu_plan(Some(max + ms), MIN, max), CpuPlan::Resample);
    }

    #[test]
    fn first_call_waits_the_sample_interval_between_two_samples() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4]);
        assert_eq!(h.busy(&s), 0.4);
        assert_eq!(calls(&s), 2);
        assert_eq!(*h.sleeps.borrow(), vec![CPU_SAMPLE_INTERVAL]);
        assert_eq!(h.kicks.get(), 0);
        assert!(!s.lock().resampling);
    }

    #[test]
    fn the_wait_is_never_shorter_than_the_probe_can_measure() {
        let h = Harness::new();
        let long = CPU_SAMPLE_INTERVAL * 2;
        let s = CpuShared::new();
        s.lock().state = Some(CpuState::new(
            Scripted {
                figures: vec![0.0, 0.4],
                calls: 0,
            },
            long,
        ));
        h.busy(&s);
        assert_eq!(*h.sleeps.borrow(), vec![long]);
    }

    #[test]
    fn a_call_right_after_returns_the_last_figure_without_sampling() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4]);
        h.busy(&s);
        h.advance(MIN - Duration::from_millis(1));
        assert_eq!(h.busy(&s), 0.4);
        assert_eq!(calls(&s), 2);
        assert_eq!(h.sleeps.borrow().len(), 1);
    }

    #[test]
    fn reusing_does_not_move_the_start_of_the_interval() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4, 0.7]);
        h.busy(&s);
        // Two calls 150 ms apart: the second is 300 ms after the sample, so
        // it measures even though it is only 150 ms after the reuse.
        h.advance(Duration::from_millis(150));
        assert_eq!(h.busy(&s), 0.4);
        h.advance(Duration::from_millis(150));
        assert_eq!(h.busy(&s), 0.7);
        assert_eq!(h.sleeps.borrow().len(), 1);
    }

    #[test]
    fn a_later_call_samples_once_without_waiting() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4, 0.7, 0.2]);
        h.busy(&s);
        h.advance(MIN);
        assert_eq!(h.busy(&s), 0.7);
        h.advance(CPU_SAMPLE_MAX_AGE);
        assert_eq!(h.busy(&s), 0.2);
        assert_eq!(calls(&s), 4);
        assert_eq!(h.sleeps.borrow().len(), 1);
        assert_eq!(h.kicks.get(), 0);
    }

    #[test]
    fn a_stale_sample_is_answered_at_once_and_measured_again_in_the_background() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4, 0.9, 0.1]);
        h.busy(&s);
        h.advance(CPU_SAMPLE_MAX_AGE + Duration::from_millis(1));
        // The last figure comes back without a wait and without touching the
        // probe; one background measurement is asked for.
        assert_eq!(h.busy(&s), 0.4);
        assert_eq!(h.sleeps.borrow().len(), 1);
        assert_eq!(calls(&s), 2);
        assert_eq!(h.kicks.get(), 1);
        // Asked again while that measurement is under way: same answer, no
        // second measurement.
        assert_eq!(h.busy(&s), 0.4);
        assert_eq!(h.kicks.get(), 1);
        // The background measurement throws away the first sample of its pair
        // (0.9, the average over the stale stretch).
        assert_eq!(h.run_kick(&s), 0.1);
        assert_eq!(calls(&s), 4);
        assert_eq!(
            *h.sleeps.borrow(),
            vec![CPU_SAMPLE_INTERVAL, CPU_SAMPLE_INTERVAL]
        );
        assert!(!s.lock().resampling);
        assert_eq!(h.busy(&s), 0.1);
        assert_eq!(h.kicks.get(), 1);
    }

    #[test]
    fn a_sample_too_old_to_hand_out_is_waited_for() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4, 0.9, 0.1]);
        h.busy(&s);
        h.advance(CPU_SAMPLE_STALE_LIMIT + Duration::from_millis(1));
        assert_eq!(h.busy(&s), 0.1);
        assert_eq!(h.kicks.get(), 0);
        assert_eq!(h.sleeps.borrow().len(), 2);
    }

    #[test]
    fn admission_never_gets_a_figure_past_the_freshness_limit() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4, 0.9, 0.2, 0.1]);
        h.busy_fresh(&s);
        // Right at the limit the figure is brought up to date with one sample.
        h.advance(CPU_SAMPLE_MAX_AGE);
        assert_eq!(h.busy_fresh(&s), 0.9);
        // Past it, where a report would take the old figure at once, admission
        // measures: no background kick, a full wait.
        h.advance(CPU_SAMPLE_MAX_AGE + Duration::from_millis(1));
        assert_eq!(h.busy_fresh(&s), 0.1);
        assert_eq!(h.kicks.get(), 0);
        assert_eq!(h.sleeps.borrow().len(), 2);
    }

    #[test]
    fn admission_waits_for_the_measurement_in_flight_past_the_freshness_limit() {
        let start = Instant::now();
        let late = start + CPU_SAMPLE_MAX_AGE + Duration::from_millis(1);
        let s = shared(&[0.9, 0.1]);
        {
            let mut g = s.lock();
            g.state.as_mut().unwrap().last = Some((start, 0.4));
            g.resampling = true;
        }
        let got = std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                s.busy(
                    CPU_SAMPLE_MAX_AGE,
                    || unreachable!(),
                    || late,
                    |_| panic!("a second wait"),
                    || panic!("a second measurement"),
                )
            });
            assert_eq!(s.finish_resample(|| late, |_| {}), 0.1);
            waiter.join().unwrap()
        });
        // Not the 0.4 a report would have been given.
        assert_eq!(got, 0.1);
    }

    #[test]
    fn the_wait_is_not_under_the_lock() {
        let h = Harness::new();
        let s = shared(&[0.0, 0.4, 0.9, 0.1]);
        h.busy(&s);
        h.advance(CPU_SAMPLE_STALE_LIMIT + Duration::from_millis(1));
        let slept = Cell::new(false);
        let busy = s.busy(
            CPU_SAMPLE_STALE_LIMIT,
            || unreachable!(),
            || h.now(),
            |d| {
                slept.set(true);
                // The lock is free during the wait, so a caller arriving now
                // is not held up by it.
                assert!(s.inner.try_lock().is_ok());
                h.sleep(d);
            },
            || panic!("the caller measures itself"),
        );
        assert!(slept.get());
        assert_eq!(busy, 0.1);
    }

    #[test]
    fn a_figure_too_old_to_hand_out_waits_for_the_measurement_in_flight() {
        let start = Instant::now();
        let late = start + CPU_SAMPLE_STALE_LIMIT + Duration::from_secs(1);
        let s = shared(&[0.9, 0.1]);
        // A figure from `start` and a measurement under way (claimed by
        // another caller), read at a time the figure is too old to hand out.
        {
            let mut g = s.lock();
            g.state.as_mut().unwrap().last = Some((start, 0.4));
            g.resampling = true;
        }
        let got = std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                s.busy(
                    CPU_SAMPLE_STALE_LIMIT,
                    || unreachable!(),
                    || late,
                    |_| panic!("a second wait"),
                    || panic!("a second measurement"),
                )
            });
            // Either order gives the same answer: a caller that arrives
            // while the measurement runs waits for it, one that arrives
            // after finds the new figure fresh.
            std::thread::sleep(Duration::from_millis(20));
            assert_eq!(s.finish_resample(|| late, |_| {}), 0.1);
            waiter.join().unwrap()
        });
        assert_eq!(got, 0.1);
    }

    #[test]
    fn a_caller_that_panicked_during_a_measurement_does_not_stop_the_next() {
        let start = Instant::now();
        let s = CpuShared::new();
        let panicked = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    s.busy(
                        CPU_SAMPLE_STALE_LIMIT,
                        || state(&[]),
                        || start,
                        |_| {},
                        || {},
                    )
                })
                .join()
                .is_err()
        });
        assert!(panicked);
        // The claim was given back, so this caller measures from scratch on
        // a refilled probe instead of waiting for the one that died.
        s.lock().state.as_mut().unwrap().probe.figures = vec![0.0, 0.3];
        assert!(!s.lock().resampling);
        assert_eq!(
            s.busy(
                CPU_SAMPLE_STALE_LIMIT,
                || unreachable!(),
                || start,
                |_| {},
                || {}
            ),
            0.3
        );
    }

    #[test]
    fn prepare_starts_one_measurement_only_when_a_snapshot_would_wait() {
        let h = Harness::new();
        let s = CpuShared::new();
        let init = || state(&[0.0, 0.4, 0.9, 0.1]);
        let kicks = Cell::new(0);
        s.prepare(init, h.now(), || kicks.set(kicks.get() + 1));
        // Under way: a second prepare does not start another.
        s.prepare(init, h.now(), || kicks.set(kicks.get() + 1));
        assert_eq!(kicks.get(), 1);
        h.run_kick(&s);
        // Fresh: nothing to prepare.
        s.prepare(init, h.now(), || kicks.set(kicks.get() + 1));
        assert_eq!(kicks.get(), 1);
        h.advance(CPU_SAMPLE_MAX_AGE + Duration::from_millis(1));
        s.prepare(init, h.now(), || kicks.set(kicks.get() + 1));
        assert_eq!(kicks.get(), 2);
    }

    #[test]
    fn concurrent_callers_share_one_measurement() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

        // The clock stands still, so every caller after the one that
        // measures finds a sample taken "just now" and reuses it. A probe
        // asked for a third figure would panic. The wait is the first
        // caller's alone; the others wait for its figure without the lock.
        let shared: CpuShared<Scripted> = CpuShared::new();
        let start = Instant::now();
        let slept_ms = AtomicU64::new(0);
        let sleeps = AtomicUsize::new(0);
        let inits = AtomicUsize::new(0);
        let figures: Vec<f64> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        shared.busy(
                            CPU_SAMPLE_STALE_LIMIT,
                            || {
                                inits.fetch_add(1, Ordering::SeqCst);
                                state(&[0.0, 0.4])
                            },
                            || start,
                            |d| {
                                // No lock check here: other threads may hold it
                                // briefly on their way to the wait. The test above
                                // shows the wait is outside the lock.
                                sleeps.fetch_add(1, Ordering::SeqCst);
                                slept_ms.fetch_add(d.as_millis() as u64, Ordering::SeqCst);
                            },
                            || panic!("no older figure to hand out"),
                        )
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(figures, vec![0.4; 8]);
        assert_eq!(inits.load(Ordering::SeqCst), 1);
        assert_eq!(sleeps.load(Ordering::SeqCst), 1);
        assert_eq!(
            slept_ms.load(Ordering::SeqCst),
            CPU_SAMPLE_INTERVAL.as_millis() as u64
        );
        assert_eq!(calls(&shared), 2);
    }
}
