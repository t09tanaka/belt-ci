//! The versions the user's mise can install, per tool, kept by the worker
//! for the resident's lifetime (spec 22.1). A toolchain question never waits
//! for a listing longer than [`WAIT`]: a listing runs on its own thread, a
//! fresh one answers at once, an old one answers while the next is fetched,
//! and a failure is kept for [`FAILURE_TTL`] so a worker without a network
//! does not run mise for every question.
use node_semver::Version;
use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// How long a listing answers before it is fetched again.
pub const TTL: Duration = Duration::from_secs(6 * 60 * 60);
/// How long a failed listing answers before it is tried again.
pub const FAILURE_TTL: Duration = Duration::from_secs(60);
/// How long a question waits for a listing it started.
pub const WAIT: Duration = Duration::from_millis(1_500);
/// How long one listing may run.
pub const RUN_DEADLINE: Duration = Duration::from_secs(30);
/// Bytes of a listing's output read at most.
pub const MAX_LISTING_BYTES: u64 = 512 * 1024;
/// Tools listed at most (the four mise installs for belt).
const MAX_TOOLS: usize = 8;
/// What a question gets while the first listing of a tool runs.
pub const PENDING: &str = "mise is still listing the versions it can install; ask again";

/// Lists the versions of one tool. Runs on a thread of its own.
pub type Fetch = Arc<dyn Fn(&str) -> Result<Vec<Version>, String> + Send + Sync>;

type Answer = Result<Arc<Vec<Version>>, String>;

#[derive(Default)]
struct Entry {
    answer: Option<(Instant, Answer)>,
    fetching: bool,
}

pub struct Listings {
    fetch: Fetch,
    entries: Mutex<BTreeMap<String, Entry>>,
    changed: Condvar,
}

impl Listings {
    pub fn new(fetch: Fetch) -> Arc<Self> {
        Arc::new(Self {
            fetch,
            entries: Mutex::new(BTreeMap::new()),
            changed: Condvar::new(),
        })
    }

    /// Starts a listing of `tool` unless a fresh one is kept or one runs.
    pub fn prefetch(self: &Arc<Self>, tool: &str) {
        let mut entries = self.lock();
        if let Some(entry) = Self::entry(&mut entries, tool) {
            if !fresh(entry) {
                self.start(entry, tool);
            }
        }
    }

    /// The versions of `tool`, waiting at most `wait` for a listing when
    /// none is kept. An old listing answers at once and a new one is started.
    pub fn versions(self: &Arc<Self>, tool: &str, wait: Duration) -> Answer {
        let deadline = Instant::now() + wait;
        let mut entries = self.lock();
        let Some(entry) = Self::entry(&mut entries, tool) else {
            return Err("too many tools are listed".into());
        };
        if !fresh(entry) {
            self.start(entry, tool);
        }
        loop {
            let entry = entries.get(tool).expect("kept above");
            match &entry.answer {
                Some((_, Ok(versions))) => return Ok(versions.clone()),
                // A failure that is not being tried again answers.
                Some((_, Err(e))) if !entry.fetching => return Err(e.clone()),
                _ => {}
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(match &entry.answer {
                    Some((_, Err(e))) => e.clone(),
                    _ => PENDING.into(),
                });
            }
            entries = match self.changed.wait_timeout(entries, left) {
                Ok((guard, _)) => guard,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn entry<'a>(entries: &'a mut BTreeMap<String, Entry>, tool: &str) -> Option<&'a mut Entry> {
        if !entries.contains_key(tool) && entries.len() >= MAX_TOOLS {
            return None;
        }
        Some(entries.entry(tool.to_string()).or_default())
    }

    fn start(self: &Arc<Self>, entry: &mut Entry, tool: &str) {
        if entry.fetching {
            return;
        }
        entry.fetching = true;
        let this = self.clone();
        let name = tool.to_string();
        let spawned = std::thread::Builder::new()
            .name("version-listing".into())
            .spawn(move || {
                let answer = (this.fetch)(&name).map(Arc::new);
                let mut entries = this.lock();
                if let Some(entry) = entries.get_mut(&name) {
                    entry.answer = Some((Instant::now(), answer));
                    entry.fetching = false;
                }
                this.changed.notify_all();
            });
        if spawned.is_err() {
            entry.fetching = false;
            entry.answer = Some((Instant::now(), Err("no thread for the listing".into())));
        }
    }
}

/// Lists through the user's mise that `registry` found
/// ([`super::registry::Registry::listing_command`]), in belt's own listing
/// directory, bounded in time and output.
pub fn mise_fetch(registry: super::registry::Registry) -> Fetch {
    Arc::new(move |tool| {
        let id = super::versions::ToolId::parse(tool).map_err(str::to_string)?;
        let command = registry
            .listing_command(&id)
            .ok_or_else(|| format!("mise does not install {tool} on this worker"))?;
        let dir = registry.listing_dir();
        for sub in ["home", "config", "cache", "data", "state", "tmp"] {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir.join(sub))
                .map_err(|e| format!("listing directory: {e}"))?;
        }
        let output = super::profile::run_listing(
            &command.program,
            &command.argv,
            &command.env,
            &command.cwd,
            RUN_DEADLINE,
            MAX_LISTING_BYTES,
        )
        .map_err(|e| format!("`mise ls-remote {tool}`: {e}"))?;
        Ok(super::listing::parse(&output))
    })
}

/// Whether `entry` keeps an answer that is not due to be fetched again.
fn fresh(entry: &Entry) -> bool {
    match &entry.answer {
        Some((at, Ok(_))) => at.elapsed() < TTL,
        Some((at, Err(_))) => at.elapsed() < FAILURE_TTL,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    fn v(text: &str) -> Version {
        Version::parse(text).unwrap()
    }

    #[test]
    fn a_listing_is_fetched_once_and_then_kept() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let listings = Listings::new(Arc::new(move |tool| {
            counted.fetch_add(1, Ordering::SeqCst);
            assert_eq!(tool, "python");
            Ok(vec![v("3.13.1")])
        }));
        let first = listings
            .versions("python", Duration::from_secs(30))
            .unwrap();
        assert_eq!(*first, [v("3.13.1")]);
        let again = listings.versions("python", Duration::ZERO).unwrap();
        assert_eq!(*again, [v("3.13.1")]);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_slow_listing_is_pending_and_answers_the_next_question() {
        let (release, gate) = mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let listings = Listings::new(Arc::new(move |_| {
            gate.lock().unwrap().recv().unwrap();
            Ok(vec![v("22.1.0")])
        }));
        assert_eq!(
            listings.versions("node", Duration::ZERO).unwrap_err(),
            PENDING
        );
        release.send(()).unwrap();
        let got = listings.versions("node", Duration::from_secs(30)).unwrap();
        assert_eq!(*got, [v("22.1.0")]);
    }

    #[test]
    fn a_failure_is_said_and_kept_for_a_while() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let listings = Listings::new(Arc::new(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            Err("offline".into())
        }));
        assert_eq!(
            listings
                .versions("go", Duration::from_secs(30))
                .unwrap_err(),
            "offline"
        );
        assert_eq!(
            listings
                .versions("go", Duration::from_secs(30))
                .unwrap_err(),
            "offline"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_prefetched_listing_answers_without_a_wait() {
        let (done, finished) = mpsc::channel();
        let done = Mutex::new(done);
        let listings = Listings::new(Arc::new(move |_| {
            let _ = done.lock().unwrap().send(());
            Ok(vec![v("3.3.0")])
        }));
        listings.prefetch("ruby");
        finished.recv().unwrap();
        // The listing thread stores its answer right after it sends.
        let got = listings.versions("ruby", Duration::from_secs(30)).unwrap();
        assert_eq!(*got, [v("3.3.0")]);
        listings.prefetch("ruby");
    }

    #[test]
    fn only_a_few_tools_are_listed() {
        let listings = Listings::new(Arc::new(|_| Ok(Vec::new())));
        for i in 0..MAX_TOOLS {
            listings
                .versions(&format!("t{i}"), Duration::from_secs(30))
                .unwrap();
        }
        assert!(listings
            .versions("one-more", Duration::from_secs(30))
            .is_err());
    }
}
