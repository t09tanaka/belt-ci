//! One bounded, replayable artifact message at a time between the supervisor
//! and the agent. The exchange directory is private to the accepted attempt.
use crate::ids::Digest;
use crate::wire::{
    ArtifactAction, ArtifactAnswer, ArtifactExchangeResult, Bytes, WorkflowArtifactCommand,
};
use anyhow::{bail, ensure, Context, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub(crate) mod cache;
pub(crate) mod worker;
pub(crate) const CHUNK: usize = 128 * 1024;
// Leaves room for base64 and the enclosing JSON in a 1 MiB exchange message.
pub(crate) const MAX_FETCH_BYTES: u32 = 640 * 1024;
pub(crate) const MAX_MESSAGE: usize = 1024 * 1024;
/// The largest receipt sent as its own object. A receipt at the transfer
/// limits (`MAX_FILES` files whose paths are `MAX_PATH_BYTES` of characters
/// JSON escapes) is under 9 MiB.
pub(crate) const MAX_RECEIPT_BYTES: u64 = 16 * 1024 * 1024;

fn hex(id: &Digest) -> &str {
    id.as_str()
        .strip_prefix("sha256:")
        .expect("validated digest")
}
fn response_path(root: &Path, key: &Digest) -> PathBuf {
    root.join(format!("{}.answer", hex(key)))
}
fn read_json<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    read_json_within(path, MAX_MESSAGE as u64)
}
fn read_json_within<T: DeserializeOwned>(path: &Path, limit: u64) -> Result<Option<T>> {
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    ensure!(
        file.metadata()?.is_file(),
        "artifact message is not a regular file"
    );
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= limit, "artifact message is too large");
    Ok(Some(serde_json::from_slice(&bytes)?))
}
/// Put a message (an action, an answer) in its place. A message lives only
/// as long as the step that waits for it, in this attempt's private
/// directory, and is read by processes of this machine: it is written whole
/// under a temporary name and renamed, so no reader sees it half written,
/// but it is not synced. A machine that stops takes the waiting step with
/// it, and the message has no reader after that (spec 25.10: the exchange
/// directory goes with the attempt).
fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(bytes.len() <= MAX_MESSAGE, "artifact message is too large");
    passing_bytes(path, &bytes)
}
/// Write `bytes` as `path` whole (a temporary file renamed over it), and
/// make the file and its name durable.
fn atomic_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().context("artifact message parent")?;
    let mut tmp = crate::platform::owned_temp::file_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}
/// [`atomic_bytes`] for a file that does not outlive the step that writes
/// it: whole, but not synced.
fn passing_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().context("artifact message parent")?;
    let mut tmp = crate::platform::owned_temp::file_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.persist(path)?;
    Ok(())
}

/// What a chunk read needs of the pending action: the rest of it (the
/// receipt) is skipped, not built.
#[derive(serde::Deserialize)]
struct PendingHead {
    key: Digest,
    intent: PendingKind,
}
#[derive(serde::Deserialize)]
struct PendingKind {
    kind: String,
}

/// How long [`WorkflowArtifactCommand::AnswerNext`] waits for the step to
/// ask its next action. The step looks for its answer within a few
/// milliseconds of it being written (it waits 1 ms, then twice as long, up to
/// 40 ms, while there is none) and asks the next chunk at once: a step that
/// asked nothing new by then is left to the next poll.
const NEXT_WAIT: Duration = Duration::from_millis(100);
/// The longest nap between two looks at the pending action in that wait.
const NEXT_NAP: Duration = Duration::from_millis(5);

/// Write `answer` as the reply to the pending action `key`. The same answer
/// again (a replay) is accepted; another one, or one to an action that is no
/// longer pending, is refused.
fn put_answer(root: &Path, pending: &Path, key: &Digest, answer: &ArtifactAnswer) -> Result<()> {
    let action: Option<ArtifactAction> = read_json(pending)?;
    let dest = response_path(root, key);
    if let Some(prior) = read_json::<ArtifactAnswer>(&dest)? {
        ensure!(&prior == answer, "conflicting action replay");
    } else {
        ensure!(
            action.as_ref().is_some_and(|a| &a.key == key),
            "artifact action no longer pending"
        );
        atomic_json(&dest, answer)?;
    }
    Ok(())
}

/// The action the step asks after `answered`, if it asks one within `wait`.
fn next_action(
    pending: &Path,
    answered: &Digest,
    wait: Duration,
) -> Result<Option<ArtifactAction>> {
    let deadline = Instant::now() + wait;
    let mut nap = Duration::from_millis(1);
    loop {
        if let Some(action) = read_json::<ArtifactAction>(pending)? {
            if &action.key != answered {
                return Ok(Some(action));
            }
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(None);
        }
        std::thread::sleep(nap.min(deadline - now));
        nap = (nap * 2).min(NEXT_NAP);
    }
}

pub(crate) fn respond(root: &Path, cmd: WorkflowArtifactCommand) -> Result<ArtifactExchangeResult> {
    let pending = root.join("pending.json");
    match cmd {
        WorkflowArtifactCommand::Poll => Ok(ArtifactExchangeResult::Pending {
            action: read_json(&pending)?,
        }),
        WorkflowArtifactCommand::Answer { key, answer } => {
            put_answer(root, &pending, &key, &answer)?;
            Ok(ArtifactExchangeResult::Accepted)
        }
        WorkflowArtifactCommand::AnswerNext { key, answer } => {
            put_answer(root, &pending, &key, &answer)?;
            Ok(ArtifactExchangeResult::Pending {
                action: next_action(&pending, &key, NEXT_WAIT)?,
            })
        }
        WorkflowArtifactCommand::Read {
            key,
            digest,
            offset,
        } => {
            let head = read_json::<PendingHead>(&pending)?
                .filter(|a| a.key == key)
                .context("stale artifact read")?;
            ensure!(head.intent.kind == "upload", "not an upload");
            // The step put under the action's key the files its receipt
            // declares and the receipt itself, each named by its digest,
            // and nothing else: what is there is what may be read. The
            // parent checks the length of every chunk and the digest of
            // the whole.
            let mut file = match OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(root.join(hex(&key)).join(hex(&digest)))
            {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    bail!("undeclared upload digest")
                }
                Err(e) => return Err(e.into()),
            };
            let meta = file.metadata()?;
            ensure!(meta.is_file(), "staged upload is not a file");
            let size = meta.len();
            ensure!(offset < size, "invalid chunk offset");
            file.seek(SeekFrom::Start(offset))?;
            let mut data = vec![0; (size - offset).min(CHUNK as u64) as usize];
            file.read_exact(&mut data)?;
            Ok(ArtifactExchangeResult::Chunk { data: Bytes(data) })
        }
    }
}
