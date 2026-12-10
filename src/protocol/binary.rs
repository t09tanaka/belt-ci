//! The binary frame (spec 11: `binary_frame_v1`, `zstd_frame_v1`).
//!
//! The bulk bytes of a frame (a blob chunk, log bytes, an artifact chunk)
//! travel beside its JSON instead of inside it as base64. Inside the usual
//! length prefix, the payload of such a frame is:
//!
//! ```text
//! 0x00 | u32 envelope length | envelope | section ...
//! section: 0x00 | u32 length | bytes                       (raw)
//!          0x01 | u32 length | u32 decoded length | zstd   (compressed)
//! ```
//!
//! A JSON payload starts with `{`, so the first byte tells the two apart. The
//! envelope is the frame's JSON with those byte fields empty; the sections
//! fill them, one each, in the order [`sections`] gives. Lengths are
//! big-endian. A section is compressed only on a connection that agreed on
//! `zstd_frame_v1`, when it is at least [`COMPRESS_MIN_BYTES`], does not start
//! like a format that is compressed already, and comes out smaller.
//!
//! What a frame decodes to (its envelope and its sections, decoded) may not be
//! more than the frame limit: each section's decoded length is checked against
//! what is left of it before anything is allocated, and a compressed section
//! must decompress to exactly that length. Pure: no I/O.

use super::frame::{check_len, decode_payload, Body, Frame, FrameError, HEADER_LEN};
use crate::wire::{
    ArtifactAnswer, ArtifactExchangeResult, Message, Request, Response, WorkflowArtifactCommand,
    BINARY_FRAME_FEATURE, ZSTD_FRAME_FEATURE,
};

/// The first byte of a binary payload.
pub const TAG: u8 = 0;

/// Sections shorter than this are sent raw: compressing them saves little and
/// costs a call.
pub const COMPRESS_MIN_BYTES: usize = 1024;

/// The zstd level: the fastest, since a frame is compressed on the way out
/// of every chunk and the gain of higher levels on logs and sources is small.
pub const LEVEL: i32 = 1;

const RAW: u8 = 0;
const ZSTD: u8 = 1;
/// Bytes before an envelope: the tag and the envelope length.
const LEAD: usize = 5;

/// How the payloads of formats that are compressed already begin. A section
/// that begins so is sent raw without trying. Later chunks of such a file
/// begin anywhere; for them, a result that is not smaller is the rule.
const COMPRESSED_MAGIC: &[&[u8]] = &[
    b"\x1f\x8b",           // gzip, .tar.gz
    b"\x28\xb5\x2f\xfd",   // zstd, .tar.zst
    b"PK\x03\x04",         // zip
    b"\x89PNG",            // png
    b"\xff\xd8\xff",       // jpeg
    b"\xfd7zXZ\x00",       // xz
    b"BZh",                // bzip2
    b"7z\xbc\xaf\x27\x1c", // 7z
    b"\x04\x22\x4d\x18",   // lz4
    b"GIF8",               // gif
    b"PACK",               // git pack
    b"# v2 git bundle\n",  // git bundle
    b"# v3 git bundle\n",  // git bundle
];

/// How a connection writes, and reads, the frames that carry bulk bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Codec {
    /// JSON with the bytes in base64: the peer did not agree on
    /// `binary_frame_v1`. A binary frame read from it is refused.
    #[default]
    Json,
    /// Binary frames, every section raw.
    Binary,
    /// Binary frames, sections compressed where that pays.
    Zstd,
}

impl Codec {
    /// The codec of a connection with these agreed features.
    pub fn agreed(features: &[String]) -> Codec {
        let has = |name: &str| features.iter().any(|f| f == name);
        match (has(BINARY_FRAME_FEATURE), has(ZSTD_FRAME_FEATURE)) {
            (false, _) => Codec::Json,
            (true, false) => Codec::Binary,
            (true, true) => Codec::Zstd,
        }
    }
}

/// The byte fields of a frame that travel as sections, in their order. A
/// secret bundle is not among them: it stays JSON, so no secret is ever
/// compressed (its compressed size would say something about it).
fn sections(frame: &mut Frame) -> Vec<&mut Vec<u8>> {
    let Body::Message(message) = &mut frame.body else {
        return Vec::new();
    };
    match message {
        Message::Request(Request::BlobPut(r)) => vec![&mut r.data.0],
        Message::Request(Request::BlobPutBatch(r)) => {
            r.objects.iter_mut().map(|o| &mut o.data.0).collect()
        }
        Message::Request(Request::WorkflowArtifact(r)) => match &mut r.command {
            WorkflowArtifactCommand::Answer {
                answer: ArtifactAnswer::Chunk { data },
                ..
            } => vec![&mut data.0],
            _ => Vec::new(),
        },
        Message::Response { response, .. } => match response {
            Response::BlobGet(r) => vec![&mut r.data.0],
            Response::ReadLog(r) => vec![&mut r.data.0],
            Response::WorkflowArtifact(r) => match &mut r.result {
                ArtifactExchangeResult::Chunk { data } => vec![&mut data.0],
                _ => Vec::new(),
            },
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

/// Whether `bytes` begin like a format that is compressed already.
pub fn looks_compressed(bytes: &[u8]) -> bool {
    COMPRESSED_MAGIC
        .iter()
        .any(|magic| bytes.starts_with(magic))
}

/// Whether compressing `bytes` is worth a try.
pub fn worth_trying(bytes: &[u8]) -> bool {
    bytes.len() >= COMPRESS_MIN_BYTES && !looks_compressed(bytes)
}

/// Whether a section of `raw` bytes is sent as the `compressed` bytes it
/// compressed to: a compressed section carries 4 bytes more (its decoded
/// length), and is sent only when it is smaller even so.
pub fn pays(raw: usize, compressed: usize) -> bool {
    compressed + 4 < raw
}

/// `bytes` compressed, when that is worth a try and pays; a failed
/// compression is one that does not pay.
fn compressed(bytes: &[u8]) -> Option<Vec<u8>> {
    worth_trying(bytes)
        .then(|| zstd::bulk::compress(bytes, LEVEL).ok())
        .flatten()
        .filter(|z| pays(bytes.len(), z.len()))
}

fn put_u32(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&(n as u32).to_be_bytes());
}

fn put_section(out: &mut Vec<u8>, bytes: &[u8], compress: bool) {
    match compress.then(|| compressed(bytes)).flatten() {
        Some(z) => {
            out.push(ZSTD);
            put_u32(out, z.len());
            put_u32(out, bytes.len());
            out.extend_from_slice(&z);
        }
        None => {
            out.push(RAW);
            put_u32(out, bytes.len());
            out.extend_from_slice(bytes);
        }
    }
}

/// The bytes to put on the wire for `frame` on a connection that writes with
/// `codec`: the length prefix and the payload. A frame without byte fields,
/// and every frame of [`Codec::Json`], is the JSON frame of
/// [`super::frame::encode`]. The limit binds the payload as it is sent and
/// what it decodes to (the peer refuses more, see [`decode`]); the second is
/// checked before anything is compressed.
pub fn encode(mut frame: Frame, max: usize, codec: Codec) -> Result<Vec<u8>, FrameError> {
    let data: Vec<Vec<u8>> = match codec {
        Codec::Json => Vec::new(),
        Codec::Binary | Codec::Zstd => sections(&mut frame)
            .into_iter()
            .map(std::mem::take)
            .collect(),
    };
    if data.is_empty() {
        return super::frame::encode(&frame, max);
    }
    let bulk: usize = data.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(HEADER_LEN + LEAD + 512 + bulk);
    out.extend_from_slice(&[0; HEADER_LEN]);
    out.push(TAG);
    put_u32(&mut out, 0);
    serde_json::to_writer(&mut out, &frame)?;
    let envelope = out.len() - HEADER_LEN - LEAD;
    check_len(envelope + bulk, max)?;
    out[HEADER_LEN + 1..HEADER_LEN + LEAD].copy_from_slice(&(envelope as u32).to_be_bytes());
    for bytes in &data {
        put_section(&mut out, bytes, codec == Codec::Zstd);
    }
    let len = check_len(out.len() - HEADER_LEN, max)?;
    out[..HEADER_LEN].copy_from_slice(&(len as u32).to_be_bytes());
    Ok(out)
}

/// The frame of a payload read from a connection that reads with `codec`,
/// and what it holds once decoded (the JSON; or the envelope and the decoded
/// sections). The caller's budget counts that, not the bytes on the wire. A
/// binary payload is refused on a [`Codec::Json`] connection, a compressed
/// section on one that did not agree on `zstd_frame_v1`.
pub fn decode(payload: &[u8], max: usize, codec: Codec) -> Result<(Frame, usize), FrameError> {
    let Some((&TAG, rest)) = payload.split_first() else {
        return Ok((decode_payload(payload)?, payload.len()));
    };
    if codec == Codec::Json {
        return Err(FrameError::Binary(
            "a binary frame on a connection that did not agree on binary_frame_v1",
        ));
    }
    let mut cursor = Cursor { rest };
    let envelope = cursor.u32()?;
    let mut frame: Frame = serde_json::from_slice(cursor.take(envelope)?)?;
    let mut cost = envelope;
    for slot in sections(&mut frame) {
        if !slot.is_empty() {
            return Err(FrameError::Binary(
                "bytes given both in the envelope and in a section",
            ));
        }
        *slot = cursor.section(&mut cost, max, codec == Codec::Zstd)?;
    }
    if !cursor.rest.is_empty() {
        return Err(FrameError::Binary("bytes after the last section"));
    }
    Ok((frame, cost))
}

struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], FrameError> {
        if n > self.rest.len() {
            return Err(FrameError::Binary("a binary frame cut short"));
        }
        let (head, rest) = self.rest.split_at(n);
        self.rest = rest;
        Ok(head)
    }

    fn u32(&mut self) -> Result<usize, FrameError> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize)
    }

    /// One section, decoded. Its decoded length is added to `cost`, which may
    /// not pass `max`; that is checked before the section is allocated or
    /// decompressed.
    fn section(&mut self, cost: &mut usize, max: usize, zstd: bool) -> Result<Vec<u8>, FrameError> {
        let codec = self.take(1)?[0];
        let stored = self.u32()?;
        let size = match codec {
            RAW => stored,
            ZSTD if zstd => self.u32()?,
            _ => {
                return Err(FrameError::Binary(
                    "a section in a codec the connection did not agree on",
                ))
            }
        };
        *cost = cost.saturating_add(size);
        if *cost > max {
            return Err(FrameError::TooLarge { len: *cost, max });
        }
        let bytes = self.take(stored)?;
        if codec == RAW {
            return Ok(bytes.to_vec());
        }
        match zstd::bulk::decompress(bytes, size) {
            Ok(out) if out.len() == size => Ok(out),
            _ => Err(FrameError::Binary(
                "a compressed section that does not decompress to its stated length",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{ApiError, ErrorCode};
    use crate::ids::*;
    use crate::protocol::frame::{decode_header, MAX_FRAME_LEN};
    use crate::wire::*;

    const SV: SchemaVersion = SchemaVersion::CURRENT;

    /// Bytes that do not compress (a fixed pseudo-random sequence).
    fn noise(n: usize) -> Vec<u8> {
        let mut x: u32 = 0x9e37_79b9;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x as u8
            })
            .collect()
    }

    /// Text that compresses well.
    fn text(n: usize) -> Vec<u8> {
        b"line 42: test result ok\n"
            .iter()
            .copied()
            .cycle()
            .take(n)
            .collect()
    }

    fn response(response: Response) -> Frame {
        Frame::message(
            3,
            Message::Response {
                request_id: RequestId::generate(),
                response,
            },
        )
    }

    fn blob_get(data: Vec<u8>) -> Frame {
        response(Response::BlobGet(BlobGetResponse {
            schema_version: SV,
            digest: Digest::of_bytes(b"blob"),
            offset: 7,
            total_size: 9_000_000,
            data: Bytes(data),
            eof: false,
        }))
    }

    fn read_log(data: Vec<u8>) -> Frame {
        response(Response::ReadLog(ReadLogResponse {
            schema_version: SV,
            offset: 0,
            next_offset: data.len() as u64,
            data: Bytes(data),
            eof: true,
            log_truncated: false,
            dropped_bytes: 0,
        }))
    }

    fn blob_put(data: Vec<u8>) -> Frame {
        Frame::message(
            5,
            Message::Request(Request::BlobPut(BlobPutRequest {
                schema_version: SV,
                request_id: RequestId::generate(),
                coordinator_epoch: CoordinatorEpoch(2),
                source_id: SourceId::generate(),
                kind: SourceBlobKind::Content,
                digest: Digest::of_bytes(&data),
                total_size: data.len() as u64,
                offset: 0,
                data: Bytes(data),
            })),
        )
    }

    fn blob_put_batch(objects: Vec<Vec<u8>>) -> Frame {
        Frame::message(
            6,
            Message::Request(Request::BlobPutBatch(BlobPutBatchRequest {
                schema_version: SV,
                request_id: RequestId::generate(),
                coordinator_epoch: CoordinatorEpoch(2),
                source_id: SourceId::generate(),
                objects: objects
                    .into_iter()
                    .map(|data| BlobBatchObject {
                        digest: Digest::of_bytes(&data),
                        data: Bytes(data),
                    })
                    .collect(),
            })),
        )
    }

    fn artifact_request(command: WorkflowArtifactCommand) -> Frame {
        Frame::message(
            8,
            Message::Request(Request::WorkflowArtifact(WorkflowArtifactRequest {
                schema_version: SV,
                request_id: RequestId::generate(),
                coordinator_epoch: CoordinatorEpoch(2),
                attempt_id: AttemptId::generate(),
                generation: Generation(1),
                command,
            })),
        )
    }

    fn artifact_response(result: ArtifactExchangeResult) -> Frame {
        response(Response::WorkflowArtifact(WorkflowArtifactResponse {
            schema_version: SV,
            result,
        }))
    }

    /// Every message that carries bulk bytes, with `data` in each field.
    fn carriers(data: &[u8]) -> Vec<Frame> {
        vec![
            blob_get(data.to_vec()),
            read_log(data.to_vec()),
            blob_put(data.to_vec()),
            blob_put_batch(vec![data.to_vec(), data[..data.len() / 2].to_vec()]),
            artifact_request(WorkflowArtifactCommand::Answer {
                key: Digest::of_bytes(b"k"),
                answer: ArtifactAnswer::Chunk {
                    data: Bytes(data.to_vec()),
                },
            }),
            artifact_response(ArtifactExchangeResult::Chunk {
                data: Bytes(data.to_vec()),
            }),
        ]
    }

    /// Frames with no bulk bytes: what is sent as JSON whatever the codec.
    fn others() -> Vec<Frame> {
        vec![
            Frame::ping(1),
            Frame::message(
                2,
                Message::Error(ErrorResponse {
                    schema_version: SV,
                    request_id: None,
                    error: ApiError::new(ErrorCode::Internal, "x"),
                }),
            ),
            blob_put_batch(Vec::new()),
            artifact_request(WorkflowArtifactCommand::Poll),
            artifact_request(WorkflowArtifactCommand::Answer {
                key: Digest::of_bytes(b"k"),
                answer: ArtifactAnswer::Uploaded { version: 1 },
            }),
            artifact_response(ArtifactExchangeResult::Accepted),
            response(Response::BlobPut(BlobPutResponse {
                schema_version: SV,
                digest: Digest::of_bytes(b""),
                received: 0,
                complete: false,
            })),
        ]
    }

    fn json_len(frame: &Frame) -> usize {
        serde_json::to_vec(frame).unwrap().len()
    }

    /// Encode and decode back through the length prefix.
    fn round_trip(frame: &Frame, codec: Codec) -> (Vec<u8>, Frame, usize) {
        let bytes = encode(frame.clone(), MAX_FRAME_LEN, codec).unwrap();
        let header: [u8; HEADER_LEN] = bytes[..HEADER_LEN].try_into().unwrap();
        let len = decode_header(header, MAX_FRAME_LEN).unwrap();
        assert_eq!(len, bytes.len() - HEADER_LEN, "prefix is the payload size");
        let (back, cost) = decode(&bytes[HEADER_LEN..], MAX_FRAME_LEN, codec).unwrap();
        (bytes, back, cost)
    }

    /// A binary payload put together by hand: the envelope, then sections.
    fn assemble(envelope: &[u8], sections: &[&[u8]]) -> Vec<u8> {
        let mut out = vec![TAG];
        put_u32(&mut out, envelope.len());
        out.extend_from_slice(envelope);
        for s in sections {
            out.extend_from_slice(s);
        }
        out
    }

    fn raw_section(bytes: &[u8]) -> Vec<u8> {
        let mut out = vec![RAW];
        put_u32(&mut out, bytes.len());
        out.extend_from_slice(bytes);
        out
    }

    fn zstd_section(compressed: &[u8], decoded: usize) -> Vec<u8> {
        let mut out = vec![ZSTD];
        put_u32(&mut out, compressed.len());
        put_u32(&mut out, decoded);
        out.extend_from_slice(compressed);
        out
    }

    /// The envelope of `frame`: its JSON with the byte fields emptied.
    fn envelope(frame: &Frame) -> Vec<u8> {
        let mut f = frame.clone();
        for slot in sections(&mut f) {
            slot.clear();
        }
        serde_json::to_vec(&f).unwrap()
    }

    /// What a binary frame error says; any other error says something else.
    fn message(e: FrameError) -> String {
        e.to_string().replace("malformed binary frame: ", "")
    }

    #[test]
    fn the_layout_is_fixed_byte_for_byte() {
        // A peer of another build reads these bytes: the tag, the codes and
        // the lengths are the wire format, not names.
        let mut out = Vec::new();
        put_section(&mut out, b"ab", true);
        assert_eq!(out, [0, 0, 0, 0, 2, b'a', b'b']);
        let zeros = vec![0u8; 2048];
        let mut out = Vec::new();
        put_section(&mut out, &zeros, true);
        let z = zstd::bulk::compress(&zeros, 1).unwrap();
        let mut want = vec![1];
        want.extend((z.len() as u32).to_be_bytes());
        want.extend([0, 0, 8, 0]);
        want.extend(&z);
        assert_eq!(out, want);
        let bytes = encode(blob_get(b"xy".to_vec()), MAX_FRAME_LEN, Codec::Binary).unwrap();
        let env = envelope(&blob_get(Vec::new()));
        assert_eq!(bytes[4], 0);
        assert_eq!(bytes[5..9], (env.len() as u32).to_be_bytes());
        assert_eq!(bytes[bytes.len() - 7..], [0, 0, 0, 0, 2, b'x', b'y']);
    }

    #[test]
    fn the_codec_follows_the_agreed_features() {
        let f = |names: &[&str]| -> Vec<String> { names.iter().map(|n| n.to_string()).collect() };
        assert_eq!(Codec::agreed(&f(&[])), Codec::Json);
        assert_eq!(Codec::agreed(&f(&[ZSTD_FRAME_FEATURE])), Codec::Json);
        assert_eq!(Codec::agreed(&f(&[BINARY_FRAME_FEATURE])), Codec::Binary);
        assert_eq!(
            Codec::agreed(&f(&["x", ZSTD_FRAME_FEATURE, BINARY_FRAME_FEATURE])),
            Codec::Zstd
        );
        assert_eq!(Codec::default(), Codec::Json);
    }

    #[test]
    fn every_carrier_round_trips_without_base64_in_either_binary_codec() {
        let data = noise(3000);
        for codec in [Codec::Binary, Codec::Zstd] {
            for frame in carriers(&data) {
                let (bytes, back, cost) = round_trip(&frame, codec);
                assert_eq!(back, frame, "{codec:?}");
                assert_eq!(bytes[HEADER_LEN], TAG, "{frame:?}");
                // base64 alone would add a third of the bulk bytes.
                assert!(bytes.len() + 900 < json_len(&frame), "{frame:?}");
                // Noise does not compress: what is decoded is what was sent,
                // less the tag, the lengths and the section headers.
                let sections = if matches!(
                    frame.body,
                    Body::Message(Message::Request(Request::BlobPutBatch(_)))
                ) {
                    2
                } else {
                    1
                };
                assert_eq!(cost, bytes.len() - HEADER_LEN - LEAD - 5 * sections);
            }
        }
    }

    #[test]
    fn json_is_kept_for_a_json_peer_and_for_frames_without_bulk_bytes() {
        let data = text(4096);
        for frame in carriers(&data) {
            let bytes = encode(frame.clone(), MAX_FRAME_LEN, Codec::Json).unwrap();
            assert_eq!(
                bytes,
                crate::protocol::frame::encode(&frame, MAX_FRAME_LEN).unwrap()
            );
            // And a binary reader still takes JSON: control frames stay JSON.
            let (back, cost) = decode(&bytes[HEADER_LEN..], MAX_FRAME_LEN, Codec::Zstd).unwrap();
            assert_eq!((back, cost), (frame.clone(), bytes.len() - HEADER_LEN));
        }
        for codec in [Codec::Json, Codec::Binary, Codec::Zstd] {
            for frame in others() {
                let bytes = encode(frame.clone(), MAX_FRAME_LEN, codec).unwrap();
                assert_eq!(
                    bytes,
                    crate::protocol::frame::encode(&frame, MAX_FRAME_LEN).unwrap()
                );
                let (back, _) = decode(&bytes[HEADER_LEN..], MAX_FRAME_LEN, codec).unwrap();
                assert_eq!(back, frame);
            }
        }
    }

    #[test]
    fn text_is_compressed_under_zstd_and_sent_raw_under_binary() {
        let data = text(256 * 1024);
        let frame = read_log(data.clone());
        let (zstd, back, cost) = round_trip(&frame, Codec::Zstd);
        assert_eq!(back, frame);
        assert_eq!(cost, envelope(&frame).len() + data.len());
        // Logs compress well: far more than base64 costs.
        assert!(zstd.len() * 20 < data.len(), "{} bytes", zstd.len());
        let at = HEADER_LEN + LEAD + envelope(&frame).len();
        assert_eq!(zstd[at], ZSTD);
        let (raw, back, _) = round_trip(&frame, Codec::Binary);
        assert_eq!(back, frame);
        assert_eq!(raw[at], RAW);
        assert_eq!(raw.len(), at + 5 + data.len());
    }

    #[test]
    fn small_compressed_looking_and_incompressible_sections_go_raw() {
        let zeros = |n| vec![0u8; n];
        let codec_of = |data: Vec<u8>| {
            let frame = blob_get(data);
            let bytes = encode(frame.clone(), MAX_FRAME_LEN, Codec::Zstd).unwrap();
            let (back, _) = decode(&bytes[HEADER_LEN..], MAX_FRAME_LEN, Codec::Zstd).unwrap();
            assert_eq!(back, frame);
            bytes[HEADER_LEN + LEAD + envelope(&frame).len()]
        };
        // The threshold binds at its byte.
        assert_eq!(codec_of(zeros(COMPRESS_MIN_BYTES - 1)), RAW);
        assert_eq!(codec_of(zeros(COMPRESS_MIN_BYTES)), ZSTD);
        // Compressible bytes behind a gzip magic are not tried.
        let mut gz = b"\x1f\x8b".to_vec();
        gz.extend(zeros(8192));
        assert_eq!(codec_of(gz), RAW);
        let mut bundle = b"# v2 git bundle\n".to_vec();
        bundle.extend(zeros(8192));
        assert_eq!(codec_of(bundle), RAW);
        // Tried, and not smaller.
        assert_eq!(codec_of(noise(64 * 1024)), RAW);
        assert_eq!(codec_of(Vec::new()), RAW);
    }

    #[test]
    fn the_rules_of_what_is_compressed() {
        for magic in COMPRESSED_MAGIC {
            let mut bytes = magic.to_vec();
            bytes.extend(vec![b'a'; 2048]);
            assert!(looks_compressed(&bytes), "{magic:?}");
            assert!(!worth_trying(&bytes), "{magic:?}");
            // The magic must be at the start.
            assert!(!looks_compressed(&bytes[1..]), "{magic:?}");
        }
        assert!(!looks_compressed(b""));
        assert!(!looks_compressed(b"\x1f"));
        assert!(worth_trying(&[b'a'; COMPRESS_MIN_BYTES]));
        assert!(!worth_trying(&[b'a'; COMPRESS_MIN_BYTES - 1]));
        // Four bytes of decoded length ride with a compressed section.
        assert!(!pays(10, 6));
        assert!(pays(11, 6));
        assert!(!pays(5, 9));
        assert!(compressed(&text(4096)).is_some());
        assert!(compressed(&noise(4096)).is_none());
        assert!(compressed(&text(100)).is_none());
    }

    #[test]
    fn a_cut_or_padded_binary_payload_is_refused() {
        let frame = blob_put_batch(vec![text(3000), noise(2000)]);
        let bytes = encode(frame, MAX_FRAME_LEN, Codec::Zstd).unwrap();
        let payload = &bytes[HEADER_LEN..];
        for cut in 0..payload.len() {
            let decoded = decode(&payload[..cut], MAX_FRAME_LEN, Codec::Zstd);
            assert!(decoded.is_err(), "cut {cut}");
        }
        let mut padded = payload.to_vec();
        padded.push(0);
        let e = decode(&padded, MAX_FRAME_LEN, Codec::Zstd).unwrap_err();
        assert_eq!(message(e), "bytes after the last section");
        let e = decode(&payload[..3], MAX_FRAME_LEN, Codec::Zstd).unwrap_err();
        assert_eq!(message(e), "a binary frame cut short");
    }

    #[test]
    fn a_binary_payload_needs_the_codec_it_uses() {
        let frame = read_log(text(8192));
        let zstd = encode(frame.clone(), MAX_FRAME_LEN, Codec::Zstd).unwrap();
        let raw = encode(frame.clone(), MAX_FRAME_LEN, Codec::Binary).unwrap();
        for bytes in [&zstd, &raw] {
            let e = decode(&bytes[HEADER_LEN..], MAX_FRAME_LEN, Codec::Json).unwrap_err();
            assert!(message(e).contains("binary_frame_v1"));
        }
        // A compressed section on a connection without zstd_frame_v1.
        let e = decode(&zstd[HEADER_LEN..], MAX_FRAME_LEN, Codec::Binary).unwrap_err();
        assert!(message(e).contains("codec"));
        // Raw sections are read under either.
        let (back, _) = decode(&raw[HEADER_LEN..], MAX_FRAME_LEN, Codec::Zstd).unwrap();
        assert_eq!(back, frame);
        // A codec byte nobody knows.
        let env = envelope(&frame);
        let mut section = raw_section(b"abc");
        section[0] = 7;
        let e = decode(&assemble(&env, &[&section]), MAX_FRAME_LEN, Codec::Zstd).unwrap_err();
        assert!(message(e).contains("codec"));
    }

    #[test]
    fn bytes_given_twice_or_sections_missing_are_refused() {
        let frame = blob_get(b"inline".to_vec());
        // The JSON envelope still holds the bytes, and a section comes too.
        let json = serde_json::to_vec(&frame).unwrap();
        let e = decode(
            &assemble(&json, &[&raw_section(b"x")]),
            MAX_FRAME_LEN,
            Codec::Zstd,
        )
        .unwrap_err();
        assert_eq!(
            message(e),
            "bytes given both in the envelope and in a section"
        );
        // Fewer sections than byte fields.
        let env = envelope(&frame);
        let e = decode(&assemble(&env, &[]), MAX_FRAME_LEN, Codec::Zstd).unwrap_err();
        assert_eq!(message(e), "a binary frame cut short");
        // A garbled envelope is malformed JSON.
        assert!(matches!(
            decode(&assemble(b"{]", &[]), MAX_FRAME_LEN, Codec::Zstd),
            Err(FrameError::Malformed(_))
        ));
        // An empty section is an empty field.
        let (back, cost) = decode(
            &assemble(&env, &[&raw_section(b"")]),
            MAX_FRAME_LEN,
            Codec::Zstd,
        )
        .unwrap();
        assert_eq!(back, blob_get(Vec::new()).with_request_id_of(&frame));
        assert_eq!(cost, env.len());
    }

    #[test]
    fn what_a_frame_decodes_to_is_bounded_before_it_is_allocated() {
        let frame = blob_get(Vec::new());
        let env = envelope(&frame);
        // A small section that claims to decode to more than the limit: it is
        // refused before decompression (and before any allocation).
        let bomb = zstd::bulk::compress(&vec![0u8; 3 * MAX_FRAME_LEN], LEVEL).unwrap();
        assert!(bomb.len() < 1024, "{}", bomb.len());
        let payload = assemble(&env, &[&zstd_section(&bomb, 3 * MAX_FRAME_LEN)]);
        let e = decode(&payload, MAX_FRAME_LEN, Codec::Zstd).unwrap_err();
        let refused = matches!(e, FrameError::TooLarge { max, .. } if max == MAX_FRAME_LEN);
        assert!(refused, "{e:?}");
        // The same bomb under a modest claim: decompression stops at the
        // claimed length, and the claim is a lie.
        let payload = assemble(&env, &[&zstd_section(&bomb, 1000)]);
        let e = decode(&payload, MAX_FRAME_LEN, Codec::Zstd).unwrap_err();
        assert!(message(e).contains("stated length"));
        // Decoding to less than claimed is refused as well.
        let small = zstd::bulk::compress(&[7u8; 100], LEVEL).unwrap();
        let payload = assemble(&env, &[&zstd_section(&small, 200)]);
        let e = decode(&payload, MAX_FRAME_LEN, Codec::Zstd).unwrap_err();
        assert!(message(e).contains("stated length"));
        // Garbage that is not zstd at all.
        let payload = assemble(&env, &[&zstd_section(b"not zstd", 100)]);
        assert!(decode(&payload, MAX_FRAME_LEN, Codec::Zstd).is_err());
        // The limit counts the envelope and every section together, and binds
        // at its byte.
        let fine = zstd::bulk::compress(&[7u8; 100], LEVEL).unwrap();
        let payload = assemble(&env, &[&zstd_section(&fine, 100)]);
        let limit = env.len() + 100;
        let (back, cost) = decode(&payload, limit, Codec::Zstd).unwrap();
        assert_eq!(cost, limit);
        assert_eq!(back, blob_get(vec![7u8; 100]).with_request_id_of(&frame));
        let e = decode(&payload, limit - 1, Codec::Zstd).unwrap_err();
        assert!(matches!(e, FrameError::TooLarge { len, max } if len == limit && max == limit - 1));
        // Raw sections count as well: a batch whose second section passes
        // what the first one left.
        let batch = blob_put_batch(vec![Vec::new(), Vec::new()]);
        let env = envelope(&batch);
        let payload = assemble(&env, &[&zstd_section(&fine, 100), &raw_section(b"ab")]);
        let limit = env.len() + 101;
        let e = decode(&payload, limit, Codec::Zstd).unwrap_err();
        assert!(matches!(e, FrameError::TooLarge { len, .. } if len == limit + 1));
        assert!(decode(&payload, limit + 1, Codec::Zstd).is_ok());
    }

    #[test]
    fn the_frame_limit_binds_what_is_sent_and_what_it_decodes_to() {
        // Noise: the bytes on the wire are the larger, and bind.
        let frame = blob_get(noise(5000));
        let bytes = encode(frame.clone(), MAX_FRAME_LEN, Codec::Zstd).unwrap();
        let len = bytes.len() - HEADER_LEN;
        assert!(encode(frame.clone(), len, Codec::Zstd).is_ok());
        let e = encode(frame, len - 1, Codec::Zstd).unwrap_err();
        assert!(matches!(e, FrameError::TooLarge { len: l, .. } if l == len));
        // Text: it compresses to far less, but what it decodes to binds, as
        // the reader would refuse more.
        let frame = read_log(text(64 * 1024));
        let decoded = envelope(&frame).len() + 64 * 1024;
        let bytes = encode(frame.clone(), decoded, Codec::Zstd).unwrap();
        assert!(bytes.len() * 10 < decoded);
        let e = encode(frame, decoded - 1, Codec::Zstd).unwrap_err();
        assert!(matches!(e, FrameError::TooLarge { len, .. } if len == decoded));
    }

    trait SameRequest {
        fn with_request_id_of(self, other: &Frame) -> Frame;
    }

    impl SameRequest for Frame {
        /// This frame answering the request `other` answers.
        fn with_request_id_of(mut self, other: &Frame) -> Frame {
            if let (
                Body::Message(Message::Response { request_id, .. }),
                Body::Message(Message::Response { request_id: id, .. }),
            ) = (&mut self.body, &other.body)
            {
                *request_id = id.clone();
            }
            self
        }
    }
}
