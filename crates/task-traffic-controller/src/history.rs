//! Append-only measurement history (`history.jsonl`).

use crate::error::Result;
use crate::weight::Measurement;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::SystemTime;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Record {
    pub key: String,
    pub repo: String,
    #[serde(default)]
    pub subdir: String,
    pub argv: String,
    /// What the run was keyed by, when that is not `argv` (a command found
    /// inside `sh -c` or a temporary script).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub key_argv: String,
    pub started_at: DateTime<Utc>,
    pub wall_secs: f64,
    pub cpu_secs: f64,
    pub max_rss_bytes: u64,
    pub exit_code: i32,
    pub weight_used: u32,
    /// CPU was above the threshold when the run started.
    #[serde(default)]
    pub contended: bool,
    /// Set by `managed::record_measurement`: the id that applied this
    /// record. History written before it existed has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measurement_id: Option<String>,
    /// Fields this binary does not know, kept so that rewriting the file
    /// does not drop what a newer binary wrote.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl Record {
    pub fn measurement(&self) -> Measurement {
        Measurement {
            wall_secs: self.wall_secs,
            cpu_secs: self.cpu_secs,
            max_rss_bytes: self.max_rss_bytes,
            contended: self.contended,
        }
    }
}

/// Estimated duration for admission. Subsecond runs are too short to learn
/// CPU weight, but repeated successful finishes establish a short duration.
pub(crate) fn expected_duration(records: &[Record]) -> Option<f64> {
    let walls: Vec<_> = records.iter().map(|r| r.wall_secs).collect();
    crate::eta::expected_wall(&walls).or_else(|| {
        let [.., previous, latest] = records else {
            return None;
        };
        let short_success = |r: &Record| r.exit_code == 0 && r.wall_secs > 0.0 && r.wall_secs < 1.0;
        (short_success(previous) && short_success(latest)).then_some(1.0)
    })
}

/// How many of the newest records [`short_lane_eligible`] looks at.
const SHORT_LANE_WINDOW: usize = 5;

/// Whether a command may start through the short lane: at least two of its
/// newest records (`records` is oldest first) exist, and every one of the
/// newest five succeeded in at most `max_secs`. One long or failed run in
/// that window closes the lane until it has aged out, so a command that
/// turns out slow is charged the budget again from its next run.
pub(crate) fn short_lane_eligible(records: &[Record], max_secs: f64) -> bool {
    let recent = &records[records.len().saturating_sub(SHORT_LANE_WINDOW)..];
    max_secs > 0.0
        && recent.len() >= 2
        && recent
            .iter()
            .all(|r| r.exit_code == 0 && r.wall_secs <= max_secs)
}

/// How long an append or a trim waits for the other on the history file
/// itself. Both hold it for a few system calls only.
const FILE_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(1);
const FILE_LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(2);

/// Append `rec` as one line. The append holds a shared lock on the file it
/// writes to, and writes only once that file is still the one `path`
/// names: a trim replaces the file under an exclusive lock on the old one
/// taken before its last look ([`trim_collect`]), so an append either lands
/// before that last look and is carried over, or finds the file replaced
/// and goes to the new one. This holds with or without the history lock.
///
/// An append never writes without that lock: written to a file a trim is
/// about to replace, the record would be lost without a trace. When the
/// lock cannot be had within [`FILE_LOCK_WAIT`] (a trim stopped inside its
/// window, or a caller starved under load), the record is dropped instead,
/// counted in [`dropped_appends`], warned about on stderr, and reported as
/// an error, so the command that produced it is never held up.
pub fn append(path: &Path, rec: &Record) -> Result<()> {
    append_as(path, rec, crate::context::PROGRAM)
}

/// [`append`], with the warning about a dropped record starting with
/// `program:` (see [`crate::Context::program`]).
pub fn append_as(path: &Path, rec: &Record, program: &str) -> Result<()> {
    append_with(path, rec, FILE_LOCK_WAIT, program, &mut || {})
}

static DROPPED_APPENDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many records [`append`] dropped in this process because the history
/// file stayed locked.
pub fn dropped_appends() -> u64 {
    DROPPED_APPENDS.load(std::sync::atomic::Ordering::Relaxed)
}

/// [`append`], waiting at most `wait` for the file lock, and calling
/// `after_open` once the file is open and before it is locked (seams for
/// tests).
fn append_with(
    path: &Path,
    rec: &Record,
    wait: std::time::Duration,
    program: &str,
    after_open: &mut dyn FnMut(),
) -> Result<()> {
    use fs2::FileExt;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut line = serde_json::to_string(rec)?;
    line.push('\n');
    let start = std::time::Instant::now();
    loop {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        after_open();
        loop {
            match FileExt::try_lock_shared(&f) {
                Ok(()) => break,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if start.elapsed() >= wait {
                        let n =
                            DROPPED_APPENDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                        eprintln!(
                            "{program}: warning: dropped a history record for `{}`: \
                             {} stayed locked for {:?} ({n} dropped by this process)",
                            rec.key,
                            path.display(),
                            wait
                        );
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "history file stayed locked; record dropped",
                        )
                        .into());
                    }
                    std::thread::sleep(FILE_LOCK_POLL);
                }
                Err(e) => return Err(e.into()),
            }
        }
        if !crate::lock::names(&f, path) {
            // Replaced (or removed) by a trim since it was opened.
            let _ = FileExt::unlock(&f);
            continue;
        }
        let out = f.write_all(line.as_bytes());
        // Explicitly: a child forked meanwhile holds a copy of the fd.
        let _ = FileExt::unlock(&f);
        out?;
        return Ok(());
    }
}

/// All records, oldest first. Malformed lines are skipped. Not cached: the
/// result is the whole file, and a reader that wants it all reads it once.
pub fn read_all(path: &Path) -> Result<Vec<Record>> {
    read_cached(None, path, Query::All)
}

/// Records whose logical command starts with the supplied prefix. A missing
/// key_argv defaults to the empty string. Escaped strings can encode a
/// matching prefix without containing its literal bytes.
///
/// A process that asks again finds the answer kept ([`HistoryCache`]): an
/// unchanged file is not read, a file that only grew is read from where the
/// last look ended.
pub fn for_argv_prefix(path: &Path, prefix: &str) -> Result<Vec<Record>> {
    read_cached(Some(&CACHE), path, Query::ArgvPrefix(prefix.to_string()))
}

/// Records of one key, in file order. Kept like [`for_argv_prefix`]. The
/// writer emits the key first, so unrelated rows usually need no JSON
/// decoding. Other valid JSON layouts, including escaped keys, use the
/// ordinary decoder.
pub fn for_key(path: &Path, key: &str) -> Result<Vec<Record>> {
    read_cached(Some(&CACHE), path, Query::Key(key.to_string()))
}

/// Records of any of `keys`, in file order. Not kept: for a reader that asks
/// once.
pub(crate) fn for_keys<'a>(
    path: &Path,
    keys: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<Record>> {
    let keys = keys.into_iter().map(str::to_string).collect();
    read_cached(None, path, Query::Keys(keys))
}

/// Which records a read wants. A line is decoded only when `candidate` says
/// it may hold one; the decoded record is kept when `matches` says so.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Query {
    All,
    Key(String),
    /// Any of these keys.
    Keys(BTreeSet<String>),
    ArgvPrefix(String),
}

impl Query {
    fn candidate(&self, line: &str) -> bool {
        match self {
            Query::All => true,
            Query::Key(key) => line
                .strip_prefix(r#"{"key":""#)
                .and_then(|rest| rest.split_once('"'))
                .is_none_or(|(k, _)| k.contains('\\') || k == key),
            Query::Keys(keys) => line
                .strip_prefix(r#"{"key":""#)
                .and_then(|rest| rest.split_once('"'))
                .is_none_or(|(k, _)| k.contains('\\') || keys.contains(k)),
            Query::ArgvPrefix(prefix) => line.contains(prefix.as_str()) || line.contains('\\'),
        }
    }

    fn matches(&self, record: &Record) -> bool {
        match self {
            Query::All => true,
            Query::Key(key) => record.key == *key,
            Query::Keys(keys) => keys.contains(&record.key),
            Query::ArgvPrefix(prefix) => record.key_argv.starts_with(prefix.as_str()),
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Lines handed to the JSON decoder by this thread.
    static DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn decode(line: &str) -> Option<Record> {
    #[cfg(test)]
    DECODES.with(|d| d.set(d.get() + 1));
    serde_json::from_str::<Record>(line).ok()
}

/// How many bytes before the end of what was read are kept to tell, on the
/// next look, that the file still continues what was read (see
/// [`CacheEntry::anchor`]).
const ANCHOR_LEN: usize = 32;

/// How many bytes of the file's first line are kept to tell, on the next
/// look, that it is still the file that was read (see [`CacheEntry::head`]).
/// The anchor alone only proves a line ends there: the ends of the records
/// look alike. A first line carries its record's own time and figures.
const HEAD_LEN: usize = 4096;

/// How many (path, query) answers are kept. The history file of a process is
/// one path; a few queries (the CI step prefix, the keys of the commands
/// being admitted) share it.
const CACHE_ENTRIES: usize = 4;

/// An answer with more records than this is not kept: the memory would cost
/// more than the read it saves.
const CACHE_MAX_RECORDS: usize = 50_000;

/// Which file a path pointed to when it was read. A trim replaces the file,
/// so the number changes; where the platform has none, size and time decide.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId {
    dev: u64,
    ino: u64,
}

fn file_id(meta: &std::fs::Metadata) -> FileId {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        FileId {
            dev: meta.dev(),
            ino: meta.ino(),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        FileId { dev: 0, ino: 0 }
    }
}

/// What a read found in a file, kept for the next read of the same query.
struct CacheEntry {
    path: PathBuf,
    query: Query,
    file: FileId,
    /// How far the file was read (the end of the last line seen, whole or
    /// not) and its modification time then.
    size: u64,
    mtime: Option<SystemTime>,
    /// Where the next read starts: the end of the last whole line. A line
    /// still being written is read again, never counted as done.
    offset: u64,
    /// The last bytes before `offset`. A file that was emptied and written
    /// again under the same number, and grew past `size`, no longer has
    /// them there.
    anchor: Vec<u8>,
    /// The first line of the file (up to [`HEAD_LEN`] bytes). A file written
    /// again with other records no longer starts with it.
    head: Vec<u8>,
    /// The matching records of the whole lines before `offset`.
    records: Vec<Record>,
}

impl CacheEntry {
    fn empty(path: &Path, query: Query) -> Self {
        Self {
            path: path.to_path_buf(),
            query,
            file: FileId { dev: 0, ino: 0 },
            size: 0,
            mtime: None,
            offset: 0,
            anchor: Vec::new(),
            head: Vec::new(),
            records: Vec::new(),
        }
    }

    /// Whether this entry is a start for reading the file `meta` describes:
    /// the same file, not shorter than what was consumed, and either
    /// unchanged or grown. The same length with a new time means the file
    /// was rewritten: read it again.
    fn continues(&self, meta: &std::fs::Metadata) -> bool {
        let len = meta.len();
        self.file == file_id(meta)
            && len >= self.offset
            && (len > self.size || (len == self.size && meta.modified().ok() == self.mtime))
    }
}

/// The answers kept for the history files read in this process, the most
/// recently used last. Bounded by [`CACHE_ENTRIES`] and
/// [`CACHE_MAX_RECORDS`].
pub(crate) struct HistoryCache {
    entries: Vec<CacheEntry>,
}

impl HistoryCache {
    const fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// The entry for `path` and `query`, handed out so that nobody else
    /// extends it while its owner reads the file (the lock is not held for
    /// that). A reader that finds none reads from the start.
    fn take(&mut self, path: &Path, query: &Query) -> Option<CacheEntry> {
        let i = self
            .entries
            .iter()
            .position(|e| e.path == path && e.query == *query)?;
        Some(self.entries.remove(i))
    }

    fn put(&mut self, entry: CacheEntry) {
        if entry.records.len() > CACHE_MAX_RECORDS {
            return;
        }
        self.entries
            .retain(|e| !(e.path == entry.path && e.query == entry.query));
        self.entries.push(entry);
        if self.entries.len() > CACHE_ENTRIES {
            self.entries.remove(0);
        }
    }

    fn forget(&mut self, path: &Path) {
        self.entries.retain(|e| e.path != path);
    }
}

static CACHE: Mutex<HistoryCache> = Mutex::new(HistoryCache::new());

fn lock(cache: &Mutex<HistoryCache>) -> std::sync::MutexGuard<'_, HistoryCache> {
    // The entries are replaced whole, so one left by a panic is still valid.
    cache.lock().unwrap_or_else(|e| e.into_inner())
}

/// The records of `path` that `query` wants, in file order. With a `cache`,
/// reads only what the file gained since the last look at it for the same
/// query (nothing when it did not change), and the whole file when it was
/// replaced, shrank, or no longer continues what was read.
///
/// A last line without its newline is decoded for this answer, but not
/// counted as read: the next look starts at its beginning.
fn read_cached(
    cache: Option<&Mutex<HistoryCache>>,
    path: &Path,
    query: Query,
) -> Result<Vec<Record>> {
    let mut f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if let Some(cache) = cache {
                lock(cache).forget(path);
            }
            return Ok(Vec::new());
        }
        Err(e) => return Err(e.into()),
    };
    let meta = f.metadata()?;
    let prior = cache
        .and_then(|c| lock(c).take(path, &query))
        .filter(|e| e.continues(&meta));
    let unchanged = prior
        .as_ref()
        .is_some_and(|e| e.offset == e.size && meta.len() == e.size);
    let mut entry = prior.unwrap_or_else(|| CacheEntry::empty(path, query));
    let mut tail = Vec::new();
    if !unchanged {
        tail = absorb(&mut f, &mut entry)?;
    }
    let mut out = entry.records.clone();
    out.extend(tail);
    if let Some(cache) = cache {
        lock(cache).put(entry);
    }
    Ok(out)
}

/// Read `f` from where `entry` stopped and add what matches to it. Returns
/// the matches of a last line that is not finished.
fn absorb(f: &mut std::fs::File, entry: &mut CacheEntry) -> Result<Vec<Record>> {
    use std::io::{Read, Seek, SeekFrom};
    if !entry.anchor.is_empty() {
        let holds = |f: &mut std::fs::File, at: u64, want: &[u8]| {
            let mut seen = vec![0u8; want.len()];
            f.seek(SeekFrom::Start(at)).is_ok() && f.read_exact(&mut seen).is_ok() && seen == want
        };
        let back = entry.offset - entry.anchor.len() as u64;
        if !(holds(f, 0, &entry.head) && holds(f, back, &entry.anchor)) {
            *entry = CacheEntry::empty(&entry.path, entry.query.clone());
        }
    }
    f.seek(SeekFrom::Start(entry.offset))?;
    let mut reader = BufReader::new(&mut *f);
    let mut line = Vec::new();
    let mut read_to = entry.offset;
    let mut tail = Vec::new();
    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        read_to += n as u64;
        let whole = line.ends_with(b"\n");
        let text = std::str::from_utf8(&line)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let found = entry
            .query
            .candidate(text)
            .then(|| decode(text))
            .flatten()
            .filter(|r| entry.query.matches(r));
        if !whole {
            tail.extend(found);
            break;
        }
        entry.records.extend(found);
        if entry.offset == 0 {
            entry.head = line[..line.len().min(HEAD_LEN)].to_vec();
        }
        entry.offset = read_to;
        entry.anchor.extend_from_slice(&line);
        if entry.anchor.len() > ANCHOR_LEN {
            entry.anchor.drain(..entry.anchor.len() - ANCHOR_LEN);
        }
    }
    drop(reader);
    let meta = f.metadata()?;
    entry.file = file_id(&meta);
    entry.size = read_to;
    entry.mtime = meta.modified().ok();
    Ok(tail)
}

/// Keep only the newest `keep` records per key. Returns records dropped.
pub fn trim(path: &Path, keep: usize) -> Result<usize> {
    trim_aged(path, keep, None)
}

/// [`trim`], and with `cutoff` also drop every record of a key whose newest
/// record started before it (a command nobody has run since). A key that
/// was seen after `cutoff` keeps its newest `keep` records whatever their
/// age. Returns records dropped.
pub fn trim_aged(path: &Path, keep: usize, cutoff: Option<DateTime<Utc>>) -> Result<usize> {
    Ok(trim_collect(path, keep, cutoff)?.0)
}

/// Which of `all` (oldest first) a trim keeps, as indexes, and the
/// `measurement_id`s that no kept record carries any more. An id that a
/// kept record still carries is not returned, even when another record with
/// it is dropped: its marker is what stops the measurement from being
/// applied again.
pub fn trim_plan(
    all: &[Record],
    keep: usize,
    cutoff: Option<DateTime<Utc>>,
) -> (Vec<usize>, Vec<String>) {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    let mut newest: HashMap<&str, DateTime<Utc>> = HashMap::new();
    for r in all {
        *counts.entry(r.key.as_str()).or_default() += 1;
        let t = newest.entry(r.key.as_str()).or_insert(r.started_at);
        if r.started_at > *t {
            *t = r.started_at;
        }
    }
    let mut seen: HashMap<&str, usize> = HashMap::new();
    let mut kept = Vec::new();
    let mut dropped = Vec::new();
    for (i, r) in all.iter().enumerate() {
        let n = seen.entry(r.key.as_str()).or_default();
        *n += 1;
        let stale = cutoff.is_some_and(|c| newest[r.key.as_str()] < c);
        if !stale && counts[r.key.as_str()] - *n < keep {
            kept.push(i);
        } else {
            dropped.push(i);
        }
    }
    let still: std::collections::HashSet<&str> = kept
        .iter()
        .filter_map(|&i| all[i].measurement_id.as_deref())
        .collect();
    let mut gone: Vec<String> = Vec::new();
    for i in dropped {
        if let Some(id) = all[i].measurement_id.as_deref() {
            if !still.contains(id) && !gone.iter().any(|g| g == id) {
                gone.push(id.to_string());
            }
        }
    }
    (kept, gone)
}

fn parse(bytes: &[u8]) -> Vec<Record> {
    bytes
        .split(|&b| b == b'\n')
        .filter_map(|line| serde_json::from_slice::<Record>(line).ok())
        .collect()
}

/// How many of `bytes` are whole lines: up to and including the last
/// newline. The rest is a line that is not finished.
pub fn whole_lines(bytes: &[u8]) -> usize {
    bytes.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1)
}

/// What was appended to `path` after its first `from` bytes.
fn appended_since(path: &Path, from: u64) -> Result<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(path)?;
    f.seek(SeekFrom::Start(from))?;
    let mut out = Vec::new();
    f.read_to_end(&mut out)?;
    Ok(out)
}

/// [`trim_aged`], also returning the `measurement_id` of every record it
/// dropped for good ([`trim_plan`]), so the caller can remove their markers
/// at once. A history left with no record is removed, not kept as an empty
/// file.
///
/// The file is replaced by a new one. What was appended while the new file
/// was being written is carried over: the last look is taken under an
/// exclusive lock on the old file, held until it is replaced, so an
/// [`append`] of this version cannot land after it (it waits, sees the file
/// replaced and writes to the new one), with or without the history lock.
/// When an append holds that lock for [`FILE_LOCK_WAIT`] the trim does
/// nothing. A released version appends without the file lock: its append
/// that lands between the last look and the rename is lost, and its line
/// still half written at the last look is cut off (its writer holds the old
/// file, so nothing could finish it).
pub fn trim_collect(
    path: &Path,
    keep: usize,
    cutoff: Option<DateTime<Utc>>,
) -> Result<(usize, Vec<String>)> {
    trim_collect_with(path, keep, cutoff, &mut || {}, &mut || {})
}

/// [`trim_collect`], calling `before_last_look` after the kept lines are
/// written and before what was appended meanwhile is carried over (a seam
/// for tests), and `before_replace` after that last look, with the old file
/// locked, before it is replaced.
fn trim_collect_with(
    path: &Path,
    keep: usize,
    cutoff: Option<DateTime<Utc>>,
    before_last_look: &mut dyn FnMut(),
    before_replace: &mut dyn FnMut(),
) -> Result<(usize, Vec<String>)> {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((0, Vec::new())),
        Err(e) => return Err(e.into()),
    };
    // Only whole lines are records. What follows the last newline is a
    // line somebody is still writing (a released version appends without
    // the lock): it is carried over with whatever comes after, as far as it
    // is whole at the last look.
    let whole = whole_lines(&bytes);
    let all = parse(&bytes[..whole]);
    let (kept, gone_ids) = trim_plan(&all, keep, cutoff);
    let dropped = all.len() - kept.len();
    if dropped == 0 {
        return Ok((0, gone_ids));
    }
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = crate::paths::temp_file_in(dir)?;
    // How much of `tmp` is written, and how much of it ends at a newline.
    let mut written = 0u64;
    for &i in &kept {
        let mut line = serde_json::to_string(&all[i])?;
        line.push('\n');
        tmp.write_all(line.as_bytes())?;
        written += line.len() as u64;
    }
    let mut cut = written;
    before_last_look();
    // From here until the file is replaced, no append of this version can
    // write to it ([`append`]): what the last look sees is everything.
    let Some(old) = lock_exclusive_named(path)? else {
        // An append holds it longer than it ever should: trim another time.
        return Ok((0, Vec::new()));
    };
    let mut at = whole as u64;
    loop {
        let more = appended_since(path, at)?;
        if more.is_empty() {
            break;
        }
        tmp.write_all(&more)?;
        if let Some(i) = more.iter().rposition(|&b| b == b'\n') {
            cut = written + i as u64 + 1;
        }
        written += more.len() as u64;
        at += more.len() as u64;
    }
    // Nothing can complete a line that is still half written here: its
    // writer holds the old file. Left in, it would merge with the next
    // append into one malformed line and lose that record too.
    if cut < written {
        tmp.as_file_mut().set_len(cut)?;
    }
    before_replace();
    if cut == 0 {
        std::fs::remove_file(path)?;
    } else {
        tmp.persist(path).map_err(|e| e.error)?;
    }
    let _ = fs2::FileExt::unlock(&old);
    Ok((dropped, gone_ids))
}

/// An exclusive lock on the file `path` names, waiting at most
/// [`FILE_LOCK_WAIT`]; `None` when it stays busy or `path` is gone.
fn lock_exclusive_named(path: &Path) -> Result<Option<std::fs::File>> {
    use fs2::FileExt;
    let f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let start = std::time::Instant::now();
    loop {
        match FileExt::try_lock_exclusive(&f) {
            Ok(()) => break,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if start.elapsed() >= FILE_LOCK_WAIT {
                    return Ok(None);
                }
                std::thread::sleep(FILE_LOCK_POLL);
            }
            Err(e) => return Err(e.into()),
        }
    }
    // Under the history lock nobody else replaces it; a released version
    // does not take this lock, and then the file may already be another.
    if !crate::lock::names(&f, path) {
        let _ = FileExt::unlock(&f);
        return Ok(None);
    }
    Ok(Some(f))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(key: &str, wall: f64) -> Record {
        Record {
            key: key.into(),
            repo: String::new(),
            subdir: String::new(),
            argv: "x".into(),
            key_argv: String::new(),
            started_at: Utc::now(),
            wall_secs: wall,
            cpu_secs: 1.0,
            max_rss_bytes: 1,
            exit_code: 0,
            weight_used: 1,
            contended: false,
            measurement_id: None,
            extra: Default::default(),
        }
    }

    #[test]
    fn admission_learns_repeated_short_successes_without_displacing_longer_history() {
        let short = rec("a", 0.4);
        let mut failed = short.clone();
        failed.exit_code = 1;
        assert_eq!(expected_duration(std::slice::from_ref(&short)), None);
        assert_eq!(expected_duration(&[short.clone(), failed]), None);
        assert_eq!(expected_duration(&[short.clone(), rec("a", 0.0)]), None);
        assert_eq!(
            expected_duration(&[short.clone(), short.clone()]),
            Some(1.0)
        );
        assert_eq!(
            expected_duration(&[rec("a", 75.0), short.clone(), short]),
            Some(75.0)
        );
    }

    #[test]
    fn append_read_filter() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("h/history.jsonl");
        append(&p, &rec("a", 1.0)).unwrap();
        append(&p, &rec("b", 2.0)).unwrap();
        append(&p, &rec("a", 3.0)).unwrap();
        let a = for_key(&p, "a").unwrap();
        assert_eq!(a.len(), 2);
        assert_eq!(a[1].wall_secs, 3.0);
        assert!(read_all(&d.path().join("missing")).unwrap().is_empty());
    }

    #[test]
    fn filtered_history_accepts_reordered_fields_and_escaped_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.jsonl");
        let mut record = rec("a", 1.0);
        record.key_argv = "belt:step".into();
        let canonical = serde_json::to_string(&record).unwrap();
        let escaped = canonical
            .replacen(r#""a""#, r#""\u0061""#, 1)
            .replace("belt:", r"belt\u003a")
            .replace("key_argv", r"key_\u0061rgv");
        let reordered = serde_json::to_string(&serde_json::to_value(&record).unwrap()).unwrap();
        std::fs::write(&path, format!("{escaped}\n{reordered}\ninvalid\n")).unwrap();
        let expected = [record.clone(), record];
        assert_eq!(for_argv_prefix(&path, "belt:").unwrap(), expected);
        assert!(for_argv_prefix(&path, "other:").unwrap().is_empty());
        assert_eq!(for_key(&path, "a").unwrap(), expected);
        assert!(for_key(&path, "b").unwrap().is_empty());
    }

    #[test]
    fn history_without_a_measurement_id_still_reads_and_none_is_not_written() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("history.jsonl");
        let old = r#"{"key":"k","repo":"r","argv":"x","started_at":"2026-01-01T00:00:00Z","wall_secs":1.0,"cpu_secs":1.0,"max_rss_bytes":1,"exit_code":0,"weight_used":1}"#;
        std::fs::write(&p, format!("{old}\n")).unwrap();
        let all = read_all(&p).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].measurement_id, None);
        append(&p, &rec("a", 1.0)).unwrap();
        let text = std::fs::read_to_string(&p).unwrap();
        assert!(!text.contains("measurement_id"), "{text}");
        let mut with_id = rec("b", 1.0);
        with_id.measurement_id = Some("m-1".into());
        append(&p, &with_id).unwrap();
        let back = read_all(&p).unwrap();
        assert_eq!(back[2].measurement_id.as_deref(), Some("m-1"));
    }

    #[test]
    fn malformed_lines_are_skipped() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("history.jsonl");
        std::fs::write(&p, "garbage\n\n").unwrap();
        append(&p, &rec("a", 1.0)).unwrap();
        assert_eq!(read_all(&p).unwrap().len(), 1);
    }

    #[test]
    fn trim_keeps_fields_it_does_not_know() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("h.jsonl");
        let mut v = serde_json::to_value(rec("k", 1.0)).unwrap();
        v["future"] = serde_json::json!({"a": [1]});
        for _ in 0..3 {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&p)
                .unwrap()
                .write_all(format!("{v}\n").as_bytes())
                .unwrap();
        }
        assert_eq!(trim(&p, 2).unwrap(), 1);
        let text = std::fs::read_to_string(&p).unwrap();
        assert_eq!(text.lines().count(), 2);
        for line in text.lines() {
            let got: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(got, v);
        }
    }

    #[test]
    fn a_dropped_record_keeps_its_marker_while_a_kept_record_has_the_same_id() {
        let with = |key: &str, id: Option<&str>| {
            let mut r = rec(key, 1.0);
            r.measurement_id = id.map(str::to_string);
            r
        };
        // "dup" was appended twice (a resend that slipped through): the
        // older copy is dropped, the newer one is kept, so its marker stays.
        // "old" is only in a dropped record. "kept" is only in a kept one.
        let all = [
            with("a", Some("dup")),
            with("a", Some("old")),
            with("a", Some("old")),
            with("a", None),
            with("a", Some("dup")),
            with("a", Some("kept")),
        ];
        let (kept, gone) = trim_plan(&all, 2, None);
        assert_eq!(kept, [4, 5]);
        assert_eq!(gone, ["old"]);
        // Nothing dropped, nothing gone.
        assert_eq!(trim_plan(&all, 6, None), ((0..6).collect(), vec![]));
    }

    #[test]
    fn trim_carries_over_what_was_appended_without_the_lock_and_keeps_such_a_file() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("history.jsonl");
        append(&p, &rec("a", 1.0)).unwrap();
        append(&p, &rec("a", 2.0)).unwrap();
        let len = std::fs::metadata(&p).unwrap().len();
        append(&p, &rec("a", 3.0)).unwrap();
        let more = appended_since(&p, len).unwrap();
        assert_eq!(parse(&more).len(), 1);
        assert_eq!(parse(&more)[0].wall_secs, 3.0);
        assert!(appended_since(&p, std::fs::metadata(&p).unwrap().len())
            .unwrap()
            .is_empty());
    }

    #[test]
    fn whole_lines_end_at_the_last_newline() {
        assert_eq!(whole_lines(b""), 0);
        assert_eq!(whole_lines(b"abc"), 0);
        assert_eq!(whole_lines(b"abc\n"), 4);
        assert_eq!(whole_lines(b"abc\nde"), 4);
        assert_eq!(whole_lines(b"\n"), 1);
    }

    /// The tail of a line that was half written when the trim looked, and
    /// arrives before the trim's last look, is carried over whole.
    #[test]
    fn a_line_caught_half_written_is_carried_over_whole() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("h.jsonl");
        for w in [1.0, 2.0, 3.0] {
            append(&p, &rec("k", w)).unwrap();
        }
        let mut line = serde_json::to_string(&rec("k", 4.0)).unwrap();
        line.push('\n');
        let (head, tail) = line.split_at(line.len() / 2);
        let add = |text: &str| {
            let mut f = std::fs::OpenOptions::new().append(true).open(&p).unwrap();
            f.write_all(text.as_bytes()).unwrap();
        };
        add(head);
        let (dropped, _) = trim_collect_with(&p, 1, None, &mut || add(tail), &mut || {}).unwrap();
        assert_eq!(dropped, 2);
        let walls: Vec<f64> = read_all(&p).unwrap().iter().map(|r| r.wall_secs).collect();
        assert_eq!(walls, vec![3.0, 4.0]);
        let text = std::fs::read_to_string(&p).unwrap();
        assert_eq!(text.lines().count(), 2, "{text}");

        // A file of whole lines that are all dropped is removed.
        let r = dir.path().join("r.jsonl");
        append(&r, &rec("k", 1.0)).unwrap();
        assert_eq!(trim(&r, 0).unwrap(), 1);
        assert!(!r.exists());
    }

    /// An append that opened the file before a trim's last look and writes
    /// after it, while the trim has not replaced the file yet, is not lost:
    /// it waits for the replacement and writes to the new file.
    #[test]
    fn an_append_between_the_last_look_and_the_replacement_goes_to_the_new_file() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("h.jsonl");
        for w in [1.0, 2.0, 3.0] {
            append(&p, &rec("k", w)).unwrap();
        }
        let mut writer = None;
        let (dropped, _) = trim_collect_with(&p, 1, None, &mut || {}, &mut || {
            // The writer opens the old file now, past the last look, and
            // writes whenever it can.
            let (opened_tx, opened_rx) = std::sync::mpsc::channel();
            let path = p.clone();
            writer = Some(std::thread::spawn(move || {
                append_with(
                    &path,
                    &rec("late", 9.0),
                    FILE_LOCK_WAIT,
                    "task-traffic-controller",
                    &mut || {
                        let _ = opened_tx.send(());
                    },
                )
                .unwrap();
            }));
            opened_rx.recv().unwrap();
        })
        .unwrap();
        writer.unwrap().join().unwrap();
        assert_eq!(dropped, 2);
        let walls: Vec<f64> = read_all(&p).unwrap().iter().map(|r| r.wall_secs).collect();
        assert_eq!(walls, vec![3.0, 9.0]);
    }

    /// An append that cannot get the file lock while a trim holds the old
    /// file past its last look must not write to that file: the rename
    /// would lose the record silently. It is dropped, counted and reported.
    #[test]
    fn an_append_that_times_out_inside_the_trim_window_is_dropped_visibly_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("h.jsonl");
        for w in [1.0, 2.0, 3.0] {
            append(&p, &rec("k", w)).unwrap();
        }
        let before = dropped_appends();
        let mut result = None;
        let (dropped, _) = trim_collect_with(&p, 1, None, &mut || {}, &mut || {
            // The trim is stopped here, old file locked, longer than the
            // writer waits: the writer gives up before the rename.
            let path = p.clone();
            result = Some(
                std::thread::spawn(move || {
                    append_with(
                        &path,
                        &rec("late", 9.0),
                        std::time::Duration::from_millis(20),
                        "task-traffic-controller",
                        &mut || {},
                    )
                })
                .join()
                .unwrap(),
            );
        })
        .unwrap();
        assert_eq!(dropped, 2);
        let walls: Vec<f64> = read_all(&p).unwrap().iter().map(|r| r.wall_secs).collect();
        let r = result.unwrap();
        // Either it is in the history, or the caller was told it is not.
        assert!(r.is_err(), "append reported success, history: {walls:?}");
        assert_eq!(walls, vec![3.0]);
        assert!(dropped_appends() > before);
    }

    /// A half line nobody finishes (a writer that died, or one whose tail
    /// lands in the old file after the trim's last look) must not be
    /// persisted: the next append would merge with it and be lost.
    #[test]
    fn a_half_line_nobody_finishes_is_not_kept() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("h.jsonl");
        for w in [1.0, 2.0, 3.0] {
            append(&p, &rec("k", w)).unwrap();
        }
        let mut line = serde_json::to_string(&rec("k", 4.0)).unwrap();
        line.push('\n');
        let head = &line[..line.len() / 2];
        let mut f = std::fs::OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(head.as_bytes()).unwrap();
        drop(f);
        assert_eq!(trim(&p, 1).unwrap(), 2);
        let text = std::fs::read_to_string(&p).unwrap();
        assert!(text.ends_with('\n'), "{text:?}");
        append(&p, &rec("k", 5.0)).unwrap();
        let walls: Vec<f64> = read_all(&p).unwrap().iter().map(|r| r.wall_secs).collect();
        assert_eq!(walls, vec![3.0, 5.0]);

        // With nothing kept, the half line alone does not keep the file.
        let q = dir.path().join("q.jsonl");
        append(&q, &rec("k", 1.0)).unwrap();
        let mut f = std::fs::OpenOptions::new().append(true).open(&q).unwrap();
        f.write_all(head.as_bytes()).unwrap();
        drop(f);
        assert_eq!(trim(&q, 0).unwrap(), 1);
        assert!(!q.exists());
    }

    #[test]
    fn trim_keeps_newest_per_key() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("history.jsonl");
        for i in 0..5 {
            append(&p, &rec("a", i as f64)).unwrap();
        }
        append(&p, &rec("b", 9.0)).unwrap();
        assert_eq!(trim(&p, 2).unwrap(), 3);
        let a = for_key(&p, "a").unwrap();
        assert_eq!(
            a.iter().map(|r| r.wall_secs).collect::<Vec<_>>(),
            [3.0, 4.0]
        );
        assert_eq!(for_key(&p, "b").unwrap().len(), 1);
        assert_eq!(trim(&p, 2).unwrap(), 0);
    }

    #[test]
    fn trim_aged_drops_keys_not_seen_since_the_cutoff_and_nothing_else() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("history.jsonl");
        let at = |days_ago: i64| Utc::now() - chrono::Duration::days(days_ago);
        let put = |key: &str, days_ago: i64| {
            let mut r = rec(key, 1.0);
            r.started_at = at(days_ago);
            append(&p, &r).unwrap();
        };
        // "old": every record before the cutoff. "mixed": one old, one new
        // (the key is still in use, so both stay). "new": recent.
        put("old", 200);
        put("old", 100);
        put("mixed", 200);
        put("mixed", 1);
        put("new", 2);
        let cutoff = Some(at(90));
        assert_eq!(trim_aged(&p, 200, cutoff).unwrap(), 2);
        assert!(for_key(&p, "old").unwrap().is_empty());
        assert_eq!(for_key(&p, "mixed").unwrap().len(), 2);
        assert_eq!(for_key(&p, "new").unwrap().len(), 1);
        assert_eq!(trim_aged(&p, 200, cutoff).unwrap(), 0);
    }

    #[test]
    fn trim_aged_keeps_a_key_whose_newest_record_is_exactly_the_cutoff() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("history.jsonl");
        let cutoff = Utc::now();
        let mut r = rec("edge", 1.0);
        r.started_at = cutoff;
        append(&p, &r).unwrap();
        assert_eq!(trim_aged(&p, 200, Some(cutoff)).unwrap(), 0);
        r.started_at = cutoff - chrono::Duration::seconds(1);
        let q = d.path().join("h2.jsonl");
        append(&q, &r).unwrap();
        assert_eq!(trim_aged(&q, 200, Some(cutoff)).unwrap(), 1);
    }

    #[test]
    fn the_short_lane_needs_two_recent_short_successes() {
        let at = |walls: &[f64]| {
            let recs: Vec<Record> = walls.iter().map(|w| rec("a", *w)).collect();
            short_lane_eligible(&recs, 5.0)
        };
        assert!(!at(&[]));
        // One record is not enough.
        assert!(!at(&[2.0]));
        assert!(at(&[2.0, 3.0]));
        assert!(at(&[5.0, 5.0]));
        // A long run among the newest five closes the lane...
        assert!(!at(&[2.0, 60.0, 2.0, 2.0]));
        assert!(!at(&[2.0, 2.0, 5.1]));
        // ...until it has aged out of the window.
        assert!(at(&[60.0, 2.0, 2.0, 2.0, 2.0, 2.0]));
        // A failed run closes it too.
        let mut recs = vec![rec("a", 1.0), rec("a", 1.0)];
        recs[1].exit_code = 1;
        assert!(!short_lane_eligible(&recs, 5.0));
        // 0 disables.
        assert!(!short_lane_eligible(&[rec("a", 1.0), rec("a", 1.0)], 0.0));
    }

    mod cache {
        use super::*;

        const PREFIX: &str = "cargo step ";

        fn step(n: u32) -> Record {
            Record {
                key_argv: format!("{PREFIX}{n}"),
                argv: format!("{PREFIX}{n}"),
                ..rec("k", f64::from(n))
            }
        }

        fn line(r: &Record) -> String {
            format!("{}\n", serde_json::to_string(r).unwrap())
        }

        fn add(path: &Path, text: &str) {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap()
                .write_all(text.as_bytes())
                .unwrap();
        }

        fn decodes() -> usize {
            DECODES.with(|d| d.get())
        }

        fn query() -> Query {
            Query::ArgvPrefix(PREFIX.into())
        }

        fn cached(cache: &Mutex<HistoryCache>, path: &Path) -> Vec<Record> {
            read_cached(Some(cache), path, query()).unwrap()
        }

        fn fresh(path: &Path) -> Vec<Record> {
            read_cached(None, path, query()).unwrap()
        }

        fn walls(records: &[Record]) -> Vec<f64> {
            records.iter().map(|r| r.wall_secs).collect()
        }

        fn setup(n: u32) -> (tempfile::TempDir, PathBuf, Mutex<HistoryCache>) {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("history.jsonl");
            for i in 1..=n {
                add(&path, &line(&step(i)));
            }
            (dir, path, Mutex::new(HistoryCache::new()))
        }

        #[test]
        fn an_unchanged_file_is_not_decoded_again() {
            let (_d, path, cache) = setup(3);
            let before = decodes();
            let first = cached(&cache, &path);
            assert_eq!(decodes() - before, 3);
            let again = cached(&cache, &path);
            assert_eq!(decodes() - before, 3);
            assert_eq!(first, again);
            assert_eq!(first, fresh(&path));
        }

        #[test]
        fn an_append_decodes_only_the_new_lines() {
            let (_d, path, cache) = setup(3);
            cached(&cache, &path);
            add(&path, &(line(&step(4)) + &line(&step(5))));
            let before = decodes();
            let got = cached(&cache, &path);
            assert_eq!(decodes() - before, 2);
            assert_eq!(walls(&got), vec![1.0, 2.0, 3.0, 4.0, 5.0]);
            assert_eq!(got, fresh(&path));
        }

        #[test]
        fn a_rewritten_file_is_read_again_from_the_start() {
            let (_d, path, cache) = setup(4);
            cached(&cache, &path);
            // A trim replaces the file by a new one.
            trim(&path, 2).unwrap();
            let before = decodes();
            let got = cached(&cache, &path);
            assert_eq!(decodes() - before, 2);
            assert_eq!(walls(&got), vec![3.0, 4.0]);
            assert_eq!(got, fresh(&path));
        }

        #[test]
        fn a_file_emptied_in_place_and_grown_past_the_old_size_is_read_again() {
            let (_d, path, cache) = setup(2);
            cached(&cache, &path);
            let old = std::fs::metadata(&path).unwrap().len();
            // Same file (same number), other content, longer than before.
            let mut text = String::new();
            for i in 10..20 {
                text += &line(&step(i));
            }
            assert!(text.len() as u64 > old);
            std::fs::write(&path, text).unwrap();
            let got = cached(&cache, &path);
            assert_eq!(walls(&got), (10..20).map(f64::from).collect::<Vec<_>>());
            assert_eq!(got, fresh(&path));
        }

        #[test]
        fn a_file_rewritten_in_place_with_the_same_end_is_read_again() {
            let (_d, path, cache) = setup(2);
            cached(&cache, &path);
            // Same file, other first record of the same length, the same
            // bytes where the last read stopped, then more.
            let first = line(&step(7));
            assert_eq!(first.len(), line(&step(1)).len());
            std::fs::write(&path, first + &line(&step(2)) + &line(&step(8))).unwrap();
            let got = cached(&cache, &path);
            assert_eq!(walls(&got), vec![7.0, 2.0, 8.0]);
            assert_eq!(got, fresh(&path));
        }

        #[test]
        fn a_shorter_file_is_read_again() {
            let (_d, path, cache) = setup(3);
            cached(&cache, &path);
            std::fs::write(&path, line(&step(9))).unwrap();
            assert_eq!(walls(&cached(&cache, &path)), vec![9.0]);
        }

        #[test]
        fn a_line_still_being_written_is_not_counted_as_read() {
            let (_d, path, cache) = setup(1);
            let whole = line(&step(2));
            let (head, rest) = whole.split_at(whole.len() - 10);
            add(&path, head);
            // Half a line is not a record; the same answer as a fresh read.
            let got = cached(&cache, &path);
            assert_eq!(walls(&got), vec![1.0]);
            assert_eq!(got, fresh(&path));
            // Finished, it is there, once, and nothing before it was decoded
            // again.
            add(&path, rest);
            let before = decodes();
            let got = cached(&cache, &path);
            assert_eq!(walls(&got), vec![1.0, 2.0]);
            assert_eq!(decodes() - before, 1);
            assert_eq!(got, fresh(&path));
        }

        #[test]
        fn a_last_line_without_its_newline_still_counts_as_the_file_always_did() {
            let (_d, path, cache) = setup(1);
            add(&path, line(&step(2)).trim_end());
            assert_eq!(walls(&cached(&cache, &path)), vec![1.0, 2.0]);
            // Not kept as read: the newline arrives and nothing doubles.
            add(&path, "\n");
            add(&path, &line(&step(3)));
            assert_eq!(walls(&cached(&cache, &path)), vec![1.0, 2.0, 3.0]);
        }

        #[test]
        fn a_missing_file_has_no_records_and_no_entry() {
            let (_d, path, cache) = setup(1);
            cached(&cache, &path);
            std::fs::remove_file(&path).unwrap();
            assert!(cached(&cache, &path).is_empty());
            assert!(lock(&cache).entries.is_empty());
        }

        #[test]
        fn the_cache_does_not_grow_with_the_paths_read() {
            let dir = tempfile::tempdir().unwrap();
            let cache = Mutex::new(HistoryCache::new());
            for i in 0..(CACHE_ENTRIES * 3) {
                let path = dir.path().join(format!("h{i}.jsonl"));
                add(&path, &line(&step(1)));
                cached(&cache, &path);
            }
            assert_eq!(lock(&cache).entries.len(), CACHE_ENTRIES);
        }

        #[test]
        fn queries_on_one_file_are_kept_apart() {
            let (_d, path, cache) = setup(2);
            let by_prefix = cached(&cache, &path);
            let by_key = read_cached(Some(&cache), &path, Query::Key("k".into())).unwrap();
            let none = read_cached(Some(&cache), &path, Query::Key("other".into())).unwrap();
            assert_eq!(by_prefix, by_key);
            assert!(none.is_empty());
            let all = read_cached(None, &path, Query::All).unwrap();
            assert_eq!(all, by_prefix);
        }

        #[test]
        fn a_non_utf8_line_is_still_an_error() {
            let (_d, path, cache) = setup(1);
            add(&path, "\u{0}\n");
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            f.write_all(&[0xff, 0xfe, b'\n']).unwrap();
            assert!(read_cached(Some(&cache), &path, query()).is_err());
            assert!(read_cached(None, &path, query()).is_err());
        }
    }
}
