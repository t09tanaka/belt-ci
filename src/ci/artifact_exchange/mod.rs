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
fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(bytes.len() <= MAX_MESSAGE, "artifact message is too large");
    atomic_bytes(path, &bytes)
}
/// Write `bytes` to `path` whole or not at all, for a reader that polls for
/// the file. Not synced, on purpose: every file of an exchange (the pending
/// action, its answer, the staged blobs, the receipt of a download) is in the
/// scratch directory of one running step, which the start of the next step
/// removes once its owner is gone (`scratch_in`), so nothing in it is read
/// after a crash of the machine, and a flush of a file and its directory
/// (a full flush of the disk on macOS) per message was the cost of every chunk
/// of a transfer.
fn atomic_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().context("artifact message parent")?;
    let mut tmp = crate::platform::owned_temp::file_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.persist(path)?;
    Ok(())
}

/// [`atomic_bytes`], synced with its directory: for the one file of an
/// exchange that outlives the step (the record of an upload, in the area
/// of the attempt, once per upload).
fn durable_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().context("artifact message parent")?;
    let mut tmp = crate::platform::owned_temp::file_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    File::open(dir)?.sync_all()?;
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

pub(crate) fn respond(root: &Path, cmd: WorkflowArtifactCommand) -> Result<ArtifactExchangeResult> {
    let pending = root.join("pending.json");
    match cmd {
        WorkflowArtifactCommand::Poll => Ok(ArtifactExchangeResult::Pending {
            action: read_json(&pending)?,
        }),
        WorkflowArtifactCommand::Answer { key, answer } => {
            let action: Option<ArtifactAction> = read_json(&pending)?;
            let dest = response_path(root, &key);
            if let Some(prior) = read_json::<ArtifactAnswer>(&dest)? {
                ensure!(prior == answer, "conflicting action replay");
            } else {
                ensure!(
                    action.as_ref().is_some_and(|a| a.key == key),
                    "artifact action no longer pending"
                );
                atomic_json(&dest, &answer)?;
            }
            Ok(ArtifactExchangeResult::Accepted)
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
