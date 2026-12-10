//! Resumable blob and log transfer over a [`Client`].
//!
//! The offset and digest rules are in [`super::chunk`]; these helpers only turn
//! them into requests. A transfer cut by a disconnect is resumed by calling the
//! helper again on a new connection with what is already held.

use super::chunk::{
    chunk_at, clamp_chunk, ChunkError, ChunkReceiver, EventCursor, EventError, LogCursor, LogError,
    MAX_CHUNK_BYTES,
};
use super::mux::{CallError, Client};
use crate::ids::{AttemptId, CoordinatorEpoch, Digest, NodeId, RequestId, SourceId};
use crate::wire::{
    AttemptEvent, BlobBatchObject, BlobGetRequest, BlobPutBatchRequest, BlobPutBatchResponse,
    BlobPutRequest, BlobPutResponse, Bytes, LogStream, ReadLogRequest, Request, Response,
    SchemaVersion, SourceBlobKind, WatchEventsRequest,
};
use std::time::Duration;
use thiserror::Error;

/// Answers that do not advance the transfer before it is given up.
const MAX_STALLS: u32 = 3;
/// Times the worker may report a `received` below what it already reported over
/// one upload before the transfer is given up. An honest worker loses progress
/// at most when it restarts and drops a partial blob (once, maybe twice);
/// a worker that keeps going back and forth would otherwise keep the upload
/// running forever, each forward step resetting the stall counter.
const MAX_REGRESSIONS: u32 = 2;

#[derive(Debug, Error)]
pub enum TransferError {
    #[error(transparent)]
    Call(#[from] CallError),
    #[error(transparent)]
    Chunk(#[from] ChunkError),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Event(#[from] EventError),
    /// The peer keeps answering without making progress.
    #[error("transfer is not advancing")]
    Stalled,
    #[error("unexpected answer: {0}")]
    Unexpected(&'static str),
    /// The peer announced a blob larger than the caller allows.
    #[error("blob of {total} bytes is larger than the allowed {max}")]
    TooLarge { total: u64, max: u64 },
    /// The peer announced a size other than the one the caller knows.
    #[error("blob size is {actual}, expected {expected}")]
    SizeMismatch { expected: u64, actual: u64 },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    ReaderTask(#[from] tokio::task::JoinError),
}

/// Send several whole small files of a source in one request
/// (`blob_batch_v1`). The answer says per object whether it was taken; a
/// refused object is the caller's to deal with, the others stay taken. The
/// request is not sent when it is over what a worker accepts
/// ([`crate::wire::BLOB_BATCH_MAX_OBJECTS`], [`crate::wire::BLOB_BATCH_MAX_BYTES`]).
pub async fn put_blob_batch(
    client: &Client,
    coordinator_epoch: CoordinatorEpoch,
    source_id: &SourceId,
    objects: Vec<BlobBatchObject>,
    timeout: Duration,
) -> Result<BlobPutBatchResponse, TransferError> {
    let bytes: usize = objects.iter().map(|o| o.data.0.len()).sum();
    if objects.len() > crate::wire::BLOB_BATCH_MAX_OBJECTS {
        return Err(TransferError::TooLarge {
            total: objects.len() as u64,
            max: crate::wire::BLOB_BATCH_MAX_OBJECTS as u64,
        });
    }
    if bytes > crate::wire::BLOB_BATCH_MAX_BYTES {
        return Err(TransferError::TooLarge {
            total: bytes as u64,
            max: crate::wire::BLOB_BATCH_MAX_BYTES as u64,
        });
    }
    let digests: Vec<Digest> = objects.iter().map(|o| o.digest.clone()).collect();
    let request = Request::BlobPutBatch(BlobPutBatchRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch,
        source_id: source_id.clone(),
        objects,
    });
    let Response::BlobPutBatch(resp) = client.call(request, timeout).await? else {
        return Err(TransferError::Unexpected(
            "blob_put_batch answered with another operation",
        ));
    };
    let same = resp.results.len() == digests.len()
        && resp
            .results
            .iter()
            .zip(&digests)
            .all(|(r, d)| &r.digest == d);
    if !same {
        return Err(TransferError::Unexpected(
            "blob_put_batch answered for other objects",
        ));
    }
    Ok(resp)
}

/// Send `data` as blob `source_id`, starting at offset `start` (what a previous
/// attempt already delivered; 0 for a fresh one). The worker's `received` steers
/// the next chunk, so a worker that already holds more, or less, is followed.
/// Returns once the worker reports the blob complete and its digest verified.
pub async fn put_blob(
    client: &Client,
    coordinator_epoch: CoordinatorEpoch,
    source_id: &SourceId,
    data: &[u8],
    start: u64,
    chunk_bytes: usize,
    timeout: Duration,
) -> Result<BlobPutResponse, TransferError> {
    let kind = SourceBlobKind::Content;
    put_blob_as(
        client,
        coordinator_epoch,
        source_id,
        kind,
        data,
        start,
        chunk_bytes,
        timeout,
    )
    .await
}

/// [`put_blob`] for any kind of blob of a source (its manifests and its
/// bundle go the same way as its files).
#[allow(clippy::too_many_arguments)]
pub async fn put_blob_as(
    client: &Client,
    coordinator_epoch: CoordinatorEpoch,
    source_id: &SourceId,
    kind: SourceBlobKind,
    data: &[u8],
    start: u64,
    chunk_bytes: usize,
    timeout: Duration,
) -> Result<BlobPutResponse, TransferError> {
    let digest = Digest::of_bytes(data);
    let total_size = data.len() as u64;
    let chunk_bytes = chunk_bytes.clamp(1, MAX_CHUNK_BYTES);
    let mut offset = start.min(total_size);
    let mut stalls = 0;
    let mut regressions = 0;
    let mut highest = offset;
    loop {
        let chunk = chunk_at(data, offset, chunk_bytes);
        let request = Request::BlobPut(BlobPutRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            coordinator_epoch,
            source_id: source_id.clone(),
            kind,
            digest: digest.clone(),
            total_size,
            offset,
            data: Bytes(chunk.to_vec()),
        });
        let Response::BlobPut(resp) = client.call(request, timeout).await? else {
            return Err(TransferError::Unexpected(
                "blob_put answered with another operation",
            ));
        };
        if resp.complete {
            return Ok(resp);
        }
        if resp.received < highest {
            regressions += 1;
            if regressions > MAX_REGRESSIONS {
                return Err(TransferError::Stalled);
            }
        }
        highest = highest.max(resp.received.min(total_size));
        if resp.received > offset {
            stalls = 0;
        } else {
            stalls += 1;
            if stalls > MAX_STALLS {
                return Err(TransferError::Stalled);
            }
        }
        offset = resp.received.min(total_size);
    }
}

/// Maximum allocation/read request of a file-backed upload, independent of file size.
/// This is the chunk of a peer that did not agree on `blob_window_v1`.
pub const UPLOAD_READ_BYTES: usize = 64 * 1024;

/// Chunks of one upload that may be on the wire at once when both sides agreed
/// on `blob_window_v1`. A chunk of [`MAX_CHUNK_BYTES`] is about 350 KiB in
/// base64, so four are about 1.4 MiB: the longest round trip measured on a LAN
/// (34 ms at 16 MB/s, about 0.5 MiB) fits twice in that, while the worker's
/// inbound bulk queue (16 requests, 8 MiB) keeps three quarters of its room
/// for logs and other blobs.
pub const BLOB_WINDOW: usize = 4;

/// `count` bytes of a blob of `total_size` bytes from `offset`, with the
/// reader at `at` when that is known. The size is checked (a seek to the end)
/// before a read that does not continue from where the reader is, after the
/// last chunk, and when a read comes up short: a file that grew or was cut
/// while it was sent is a [`TransferError::SizeMismatch`], and the chunks in
/// between are read without a seek. (The worker checks the digest of the
/// whole: bytes changed in place are refused there.)
fn read_chunk<R: std::io::Read + std::io::Seek>(
    reader: &mut R,
    at: Option<u64>,
    offset: u64,
    count: usize,
    total_size: u64,
) -> Result<Vec<u8>, TransferError> {
    use std::io::SeekFrom;
    let size_is_total = |reader: &mut R| -> Result<(), TransferError> {
        let size = reader.seek(SeekFrom::End(0))?;
        if size != total_size {
            return Err(TransferError::SizeMismatch {
                expected: total_size,
                actual: size,
            });
        }
        Ok(())
    };
    if at != Some(offset) {
        size_is_total(reader)?;
        reader.seek(SeekFrom::Start(offset))?;
    }
    let mut data = vec![0; count];
    if let Err(e) = reader.read_exact(&mut data) {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            size_is_total(reader)?;
        }
        return Err(e.into());
    }
    if offset + count as u64 == total_size {
        size_is_total(reader)?;
    }
    Ok(data)
}

/// Send a seekable reader with the already verified digest and exact size.
/// Disk seek/read happens on blocking threads. The receiver's offset may move
/// backwards or ahead, exactly as with `put_blob_as`; each read is bounded.
/// The receiver verifies the original digest, so changed bytes cannot publish.
///
/// A client whose peer agreed on `blob_window_v1` sends chunks of up to
/// [`MAX_CHUNK_BYTES`] with [`BLOB_WINDOW`] in flight, at contiguous offsets;
/// any other client sends [`UPLOAD_READ_BYTES`] and waits for each answer. The
/// worker takes only the chunk that starts where it stands, so a chunk that
/// overtook another is answered with where the worker is. The sender then stops
/// sending, lets the chunks in flight answer, and starts again from the
/// furthest offset any of them reported: the upload stays right whatever the
/// order of arrival, and only loses time when the order is broken.
#[allow(clippy::too_many_arguments)]
pub async fn put_blob_reader_as<R: std::io::Read + std::io::Seek + Send + 'static>(
    client: &Client,
    coordinator_epoch: CoordinatorEpoch,
    source_id: &SourceId,
    kind: SourceBlobKind,
    mut reader: R,
    digest: Digest,
    total_size: u64,
    start: u64,
    chunk_bytes: usize,
    timeout: Duration,
) -> Result<BlobPutResponse, TransferError> {
    let (window, cap) = if client.blob_window() {
        (BLOB_WINDOW, MAX_CHUNK_BYTES)
    } else {
        (1, UPLOAD_READ_BYTES)
    };
    let chunk_bytes = chunk_bytes.clamp(1, cap) as u64;
    let mut round_start = start.min(total_size);
    // The next offset to send, the chunks sent since the round began, and the
    // furthest `received` the round has been told.
    let mut next = round_start;
    let mut sent = 0usize;
    let mut furthest = round_start;
    let mut told = false;
    // A chunk of this round was not taken at its offset: send no more of it.
    let mut gap = false;
    let mut stalls = 0;
    let mut regressions = 0;
    let mut inflight = tokio::task::JoinSet::new();
    // Where the reader is, when that is known: the chunks of a round follow
    // one another, and the next is read from where the last ended, without
    // a seek.
    let mut at: Option<u64> = None;
    loop {
        while !gap && inflight.len() < window && (next < total_size || sent == 0) {
            let offset = next;
            let (returned, end_at, data) =
                tokio::task::spawn_blocking(move || -> Result<_, TransferError> {
                    let count = (total_size - offset).min(chunk_bytes) as usize;
                    read_chunk(&mut reader, at, offset, count, total_size)
                        .map(|data| (reader, offset + count as u64, data))
                })
                .await??;
            reader = returned;
            at = Some(end_at);
            let end = offset + data.len() as u64;
            let request = Request::BlobPut(BlobPutRequest {
                schema_version: SchemaVersion::CURRENT,
                request_id: RequestId::generate(),
                coordinator_epoch,
                source_id: source_id.clone(),
                kind,
                digest: digest.clone(),
                total_size,
                offset,
                data: Bytes(data),
            });
            let client = client.clone();
            inflight.spawn(async move { (end, client.call(request, timeout).await) });
            next = end;
            sent += 1;
        }
        let Some(joined) = inflight.join_next().await else {
            // Nothing is in flight and nothing more is sent: the round is over
            // and did not complete the blob. Begin again where the worker is.
            if furthest < round_start {
                regressions += 1;
                if regressions > MAX_REGRESSIONS {
                    return Err(TransferError::Stalled);
                }
            }
            if furthest > round_start {
                stalls = 0;
            } else {
                stalls += 1;
                if stalls > MAX_STALLS {
                    return Err(TransferError::Stalled);
                }
            }
            round_start = furthest;
            next = furthest;
            sent = 0;
            told = false;
            gap = false;
            continue;
        };
        let (end, answer) = joined?;
        let Response::BlobPut(resp) = answer? else {
            return Err(TransferError::Unexpected(
                "blob_put answered with another operation",
            ));
        };
        if resp.digest != digest {
            return Err(TransferError::Unexpected(
                "blob_put answered for another digest",
            ));
        }
        if resp.complete {
            if resp.received != total_size {
                return Err(TransferError::Unexpected(
                    "blob_put completed at another size",
                ));
            }
            // The chunks still in flight are dropped with `inflight`.
            return Ok(resp);
        }
        if resp.received > total_size {
            return Err(TransferError::Unexpected(
                "blob_put offset exceeds total size",
            ));
        }
        // Answers of one round come in any order; a round that started over
        // knows only what its own chunks were told.
        furthest = if told {
            furthest.max(resp.received)
        } else {
            resp.received
        };
        told = true;
        if resp.received < end {
            gap = true;
        }
    }
}

/// Fetch the artifact `digest` of `attempt_id`. `prefix` is what an earlier, interrupted fetch already
/// verified into place (empty for a fresh one). The result is checked against
/// the digest before it is returned.
///
/// The announced `total_size` is the peer's word, and the result is held in
/// memory: a size above `max_total` is refused before any byte is kept, and so
/// is one that differs from `expected_size` when the caller knows it (the
/// manifest says how big the blob is). The size must not change mid-transfer.
#[allow(clippy::too_many_arguments)]
pub async fn get_blob(
    client: &Client,
    attempt_id: &AttemptId,
    digest: &Digest,
    prefix: Vec<u8>,
    max_bytes: u32,
    max_total: u64,
    expected_size: Option<u64>,
    timeout: Duration,
) -> Result<Vec<u8>, TransferError> {
    let mut buf = prefix;
    let mut receiver: Option<ChunkReceiver> = None;
    let mut stalls = 0;
    loop {
        let offset = receiver.as_ref().map_or(buf.len() as u64, |r| r.received());
        let request = Request::BlobGet(BlobGetRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: attempt_id.clone(),
            digest: digest.clone(),
            offset,
            max_bytes: clamp_chunk(max_bytes) as u32,
        });
        let Response::BlobGet(resp) = client.call(request, timeout).await? else {
            return Err(TransferError::Unexpected(
                "blob_get answered with another operation",
            ));
        };
        if resp.digest != *digest {
            return Err(TransferError::Unexpected(
                "blob_get answered for another digest",
            ));
        }
        check_total(resp.total_size, max_total, expected_size)?;
        let rcv = match receiver.as_mut() {
            Some(r) => {
                if r.total_size() != resp.total_size {
                    return Err(TransferError::Unexpected("blob size changed mid-transfer"));
                }
                r
            }
            None => {
                let mut r = ChunkReceiver::new(digest.clone(), resp.total_size);
                if !buf.is_empty() {
                    r.accept(0, &buf)?;
                }
                receiver.insert(r)
            }
        };
        let accepted = rcv.accept(resp.offset, &resp.data.0)?;
        buf.extend_from_slice(accepted.fresh);
        if accepted.complete {
            return Ok(buf);
        }
        if accepted.fresh.is_empty() {
            stalls += 1;
            if stalls > MAX_STALLS || resp.eof {
                return Err(TransferError::Stalled);
            }
        } else {
            stalls = 0;
        }
    }
}

fn check_total(total: u64, max: u64, expected: Option<u64>) -> Result<(), TransferError> {
    if total > max {
        return Err(TransferError::TooLarge { total, max });
    }
    match expected {
        Some(expected) if expected != total => Err(TransferError::SizeMismatch {
            expected,
            actual: total,
        }),
        _ => Ok(()),
    }
}

/// One `read_log` round: the new bytes (never a byte twice), and the cursor
/// moved past them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRead {
    pub fresh: Vec<u8>,
    pub eof: bool,
    pub log_truncated: bool,
    pub dropped_bytes: u64,
}

pub async fn read_log(
    client: &Client,
    attempt_id: &AttemptId,
    node_id: &NodeId,
    stream: LogStream,
    cursor: &mut LogCursor,
    max_bytes: u32,
    timeout: Duration,
) -> Result<LogRead, TransferError> {
    let request = Request::ReadLog(ReadLogRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        attempt_id: attempt_id.clone(),
        node_id: node_id.clone(),
        stream,
        offset: cursor.next_offset(),
        max_bytes: clamp_chunk(max_bytes) as u32,
    });
    let Response::ReadLog(resp) = client.call(request, timeout).await? else {
        return Err(TransferError::Unexpected(
            "read_log answered with another operation",
        ));
    };
    let fresh = cursor
        .apply(
            resp.offset,
            &resp.data.0,
            resp.next_offset,
            resp.log_truncated,
        )?
        .to_vec();
    Ok(LogRead {
        fresh,
        eof: resp.eof,
        log_truncated: resp.log_truncated,
        dropped_bytes: resp.dropped_bytes,
    })
}

/// One `watch_events` round for the cursor's attempt: the events not seen
/// before. `seq` is per attempt, so the watch is always scoped to one.
pub async fn watch_events(
    client: &Client,
    cursor: &mut EventCursor,
    limit: u32,
    timeout: Duration,
) -> Result<Vec<AttemptEvent>, TransferError> {
    let request = Request::WatchEvents(WatchEventsRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        attempt_id: Some(cursor.attempt_id().clone()),
        after_seq: cursor.after_seq(),
        limit,
    });
    let Response::WatchEvents(resp) = client.call(request, timeout).await? else {
        return Err(TransferError::Unexpected(
            "watch_events answered with another operation",
        ));
    };
    Ok(cursor
        .fresh(&resp.events, resp.next_seq)?
        .into_iter()
        .cloned()
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Read, Seek, SeekFrom};

    /// A reader that counts its seeks and can be cut or grown between reads.
    struct Counted {
        inner: Cursor<Vec<u8>>,
        seeks: usize,
    }
    impl Read for Counted {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.inner.read(buf)
        }
    }
    impl Seek for Counted {
        fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
            self.seeks += 1;
            self.inner.seek(to)
        }
    }
    fn counted(bytes: &[u8]) -> Counted {
        Counted {
            inner: Cursor::new(bytes.to_vec()),
            seeks: 0,
        }
    }

    #[test]
    fn chunks_that_follow_one_another_are_read_without_a_seek() {
        let bytes: Vec<u8> = (0..10u8).collect();
        let mut r = counted(&bytes);
        // The first: the size, then the offset.
        assert_eq!(read_chunk(&mut r, None, 0, 4, 10).unwrap(), &bytes[..4]);
        assert_eq!(r.seeks, 2);
        // The next one where the last ended: no seek.
        assert_eq!(read_chunk(&mut r, Some(4), 4, 4, 10).unwrap(), &bytes[4..8]);
        assert_eq!(r.seeks, 2);
        // The last: the size is checked after it.
        assert_eq!(read_chunk(&mut r, Some(8), 8, 2, 10).unwrap(), &bytes[8..]);
        assert_eq!(r.seeks, 3);
        // Another offset than where the reader is (a new round): checked and
        // moved there.
        assert_eq!(
            read_chunk(&mut r, Some(10), 2, 4, 10).unwrap(),
            &bytes[2..6]
        );
        assert_eq!(r.seeks, 5);
        // An empty blob is its own last chunk.
        let mut empty = counted(b"");
        assert!(read_chunk(&mut empty, None, 0, 0, 0).unwrap().is_empty());
    }

    #[test]
    fn a_file_cut_or_grown_while_it_is_sent_is_a_size_mismatch() {
        let bytes: Vec<u8> = (0..10u8).collect();
        // Cut after the first chunk: the next read comes up short.
        let mut r = counted(&bytes);
        read_chunk(&mut r, None, 0, 4, 10).unwrap();
        r.inner.get_mut().truncate(6);
        let e = read_chunk(&mut r, Some(4), 4, 4, 10).unwrap_err();
        assert!(
            matches!(
                e,
                TransferError::SizeMismatch {
                    expected: 10,
                    actual: 6
                }
            ),
            "{e:?}"
        );
        // Grown: found after the last chunk.
        let mut r = counted(&bytes);
        read_chunk(&mut r, None, 0, 8, 10).unwrap();
        r.inner.get_mut().push(10);
        let e = read_chunk(&mut r, Some(8), 8, 2, 10).unwrap_err();
        assert!(
            matches!(
                e,
                TransferError::SizeMismatch {
                    expected: 10,
                    actual: 11
                }
            ),
            "{e:?}"
        );
        // Of another size from the start: found before a byte is read.
        let mut r = counted(&bytes);
        let e = read_chunk(&mut r, None, 0, 4, 12).unwrap_err();
        assert!(
            matches!(
                e,
                TransferError::SizeMismatch {
                    expected: 12,
                    actual: 10
                }
            ),
            "{e:?}"
        );
        assert_eq!(r.inner.position(), 10);
    }
}
