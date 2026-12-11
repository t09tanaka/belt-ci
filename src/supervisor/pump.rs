//! Carrying a command's output into the log spool.
//!
//! task-traffic-controller starts the command and can only append its stdout
//! and stderr to a path, so the path it is given is a FIFO the supervisor
//! made and reads: the bytes never rest in a file of their own, and what the
//! spool drops at its limit is dropped, not kept somewhere else. One thread
//! per running command reads the FIFO and appends to the spool. It never
//! stops reading while the command may still write (also after the spool
//! failed or reached its limit), so the command is never blocked on its
//! output by anything but the local disk.
//!
//! Secret values are replaced before the bytes reach the spool
//! ([`StreamMasker`]): a value cut by a read is still found, and what the
//! masker holds back is stored when the command is over.
//!
//! Before that, GitHub Actions' `::add-mask::<value>` workflow command is
//! honoured ([`OutputMask`]): the command line is stored as
//! `::add-mask::***`, and the value is masked from the next line on and in
//! the later commands of the attempt (the caller seeds each command's masker
//! with what the earlier ones registered).
//!
//! Both of the command's streams arrive through the one descriptor, so they
//! are stored as one stream, in the order they were written.

use super::spool::StreamWriter;
use crate::ids::AttemptId;
use crate::secrets::mask::StreamMasker;
use local_ci::output_mask::OutputMasker;
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind, Read};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How long to wait before looking again while no writer has the FIFO open
/// (the command has not opened it yet, or every writer is gone): `select(2)`
/// cannot tell those states apart from a writer that has nothing to say yet.
const IDLE: Duration = Duration::from_millis(5);
/// The longest a read waits for output while a writer has the FIFO open.
/// Output wakes it at once; this only bounds how late `done` is noticed.
const WAIT: Duration = Duration::from_millis(50);
/// How long the last drain may go on once the command is known to be over: a
/// process that escaped the stop and keeps writing must not hold the
/// supervisor.
const LAST_DRAIN: Duration = Duration::from_secs(2);
const CHUNK: usize = 64 * 1024;

/// What a command's output passes through: `::add-mask::` first (its values
/// and its command lines), then the attempt's secret values.
pub(crate) struct OutputMask {
    add: OutputMasker,
    vault: StreamMasker,
}

impl OutputMask {
    /// `vault` after a reader of `::add-mask::` that already masks
    /// `registered`, the values earlier commands of the attempt registered.
    pub fn new(vault: StreamMasker, registered: &[Vec<u8>]) -> Self {
        OutputMask {
            add: OutputMasker::new([], registered.iter().cloned()),
            vault,
        }
    }

    fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        let b = self.add.push(chunk);
        self.vault.push(&b)
    }

    /// The rest of the output, and every value registered, also by a last
    /// command line not ended by a line break.
    fn finish(self) -> (Vec<u8>, Vec<Vec<u8>>) {
        let mut vault = self.vault;
        let (rest, registered) = self.add.finish();
        let mut out = vault.push(&rest);
        out.extend(vault.finish());
        (out, registered)
    }
}

/// Only the secret values: no value was registered before.
impl From<StreamMasker> for OutputMask {
    fn from(vault: StreamMasker) -> Self {
        OutputMask::new(vault, &[])
    }
}

/// The reading end of a command's output pipe. The FIFO is removed when this
/// is dropped: it is the supervisor's own, made for one command.
#[derive(Debug)]
pub(crate) struct Pipe {
    file: File,
    path: PathBuf,
}

impl Pipe {
    /// Where the FIFO of node `index` of `attempt` lives: beside its spool.
    pub fn path_for(root: &Path, attempt: &AttemptId, index: usize) -> PathBuf {
        super::spool::logs_dir(root, attempt).join(format!("node-{index}.pipe"))
    }

    /// Make the FIFO (one that a crash left is used again; anything else at
    /// the path is refused) and open its reading end without waiting for a
    /// writer. The directory exists: the spool was opened first.
    pub fn open(path: &Path) -> io::Result<Self> {
        let c = CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: `c` is a valid NUL-terminated path for the call's duration.
        if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
            let e = io::Error::last_os_error();
            if e.kind() != ErrorKind::AlreadyExists {
                return Err(e);
            }
        }
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
            .open(path)?;
        if !file.metadata()?.file_type().is_fifo() {
            return Err(io::Error::other(format!(
                "{} is not a FIFO",
                path.display()
            )));
        }
        Ok(Pipe {
            file,
            path: path.to_path_buf(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Read `pipe` into `out` until `done` is set and the pipe is empty (or
/// [`LAST_DRAIN`] has passed since). The first failure to store goes to
/// `error`, where the supervisor's heartbeat finds it; reading goes on.
/// Everything passes through `mask` on its way to `out` (and to `tee`, a
/// file that gets the same masked bytes appended, best effort). Returns the
/// values `::add-mask::` registered, the earlier ones included.
pub(crate) fn pump(
    pipe: &Pipe,
    out: &StreamWriter,
    mask: impl Into<OutputMask>,
    done: &AtomicBool,
    error: &Mutex<Option<String>>,
    tee: Option<&std::fs::File>,
) -> Vec<Vec<u8>> {
    pump_with(
        pipe,
        out,
        mask,
        done,
        error,
        tee,
        WAIT,
        &AtomicUsize::new(0),
    )
}

/// Wait up to `wait` for the FIFO to become readable or to lose its last
/// writer. `select(2)` and not `poll(2)`: on macOS `poll` never reports a
/// FIFO whose writer has closed, so the end of a command would go unnoticed
/// until the timeout; `select` does report it. A descriptor `select` cannot
/// hold is waited for by sleeping a short while instead.
fn wait_readable(pipe: &Pipe, wait: Duration) {
    let fd = pipe.file.as_raw_fd();
    if fd < 0 || fd as usize >= libc::FD_SETSIZE {
        std::thread::sleep(IDLE.min(wait));
        return;
    }
    let mut timeout = libc::timeval {
        tv_sec: wait.as_secs().min(i32::MAX as u64) as libc::time_t,
        tv_usec: wait.subsec_micros() as libc::suseconds_t,
    };
    // SAFETY: an all-zero fd_set is the empty set; `fd` is below FD_SETSIZE
    // and open. An interrupted or failed wait just returns early: the caller
    // reads again either way.
    unsafe {
        let mut set: libc::fd_set = std::mem::zeroed();
        libc::FD_ZERO(&mut set);
        libc::FD_SET(fd, &mut set);
        libc::select(
            fd + 1,
            &mut set,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut timeout,
        );
    }
}

/// [`pump`] with its wait made explicit; `passes` counts the loop's
/// iterations (how often the thread woke).
#[allow(clippy::too_many_arguments)]
pub(crate) fn pump_with(
    pipe: &Pipe,
    out: &StreamWriter,
    mask: impl Into<OutputMask>,
    done: &AtomicBool,
    error: &Mutex<Option<String>>,
    tee: Option<&std::fs::File>,
    wait: Duration,
    passes: &AtomicUsize,
) -> Vec<Vec<u8>> {
    let mut mask = mask.into();
    let mut buf = vec![0u8; CHUNK];
    let mut failed = false;
    let fail = |why: String| {
        error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(why);
    };
    let mut store = |bytes: Vec<u8>| {
        if let Some(mut copy) = tee {
            // A copy for whoever reads the step's log beside the spool:
            // the same masked bytes. The spool is the record; a copy that
            // cannot be written loses nothing of it.
            let _ = std::io::Write::write_all(&mut copy, &bytes);
        }
        if !failed {
            if let Err(e) = out.append(&bytes) {
                failed = true;
                fail(e.to_string());
            }
        }
    };
    let mut deadline: Option<Instant> = None;
    loop {
        passes.fetch_add(1, Ordering::Relaxed);
        // Looked at before the read: after `done`, one more read is always
        // made, so nothing written before the command ended is left behind.
        let finishing = done.load(Ordering::SeqCst);
        if finishing && deadline.is_none() {
            deadline = Some(Instant::now() + LAST_DRAIN);
        }
        match (&pipe.file).read(&mut buf) {
            Ok(n) if n > 0 => {
                store(mask.push(&buf[..n]));
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    break;
                }
            }
            // No writer (yet, or any more), or nothing to read right now.
            Ok(_) => {
                if finishing {
                    break;
                }
                std::thread::sleep(IDLE);
            }
            // A writer has the FIFO open and has written nothing: wait for
            // it to write (or close) instead of looking again and again.
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if finishing {
                    break;
                }
                wait_readable(pipe, wait);
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => {
                fail(format!("reading the command's output: {e}"));
                break;
            }
        }
    }
    // The end of this command's output: what was held back for a secret
    // that might have continued.
    let (rest, registered) = mask.finish();
    store(rest);
    registered
}
