//! The executor waits at the artifact step while the parent verifies the
//! uploaded bytes or supplies a workflow-scoped download.
use super::cache::LOCK_WAIT;
use super::*;
use crate::ids::AttemptId;
use crate::secrets::{mask::Masker, place::FileIdentity};
use crate::storage::WorkflowArtifact;
use crate::wire::{ArtifactIntent, CatalogReceiptObject, ReceiptObject};
use local_ci::{
    artifact,
    artifact_io::{Area, Receipt},
    step_executor::ArtifactRequest,
};
use sha2::{Digest as _, Sha256};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const SCRATCH_PREFIX: &str = ".belt-xchg.";

/// The working directory of one artifact step in `root`
/// (`attempts/<attempt>/ci/exchange/`). The one of a step whose supervisor
/// was killed stays until the attempt's directory goes, which is days for an
/// attempt that waits for its collection: the start of the next step removes
/// those whose marker proves the owner gone (spec 25.4 (a)).
fn scratch_in(root: &Path) -> std::io::Result<crate::platform::owned_temp::OwnedTemp> {
    crate::platform::owned_temp::sweep(root, SCRATCH_PREFIX);
    crate::platform::owned_temp::OwnedTemp::new_in(root, SCRATCH_PREFIX)
}

/// The first wait, and the longest, between looks at the reply file of an
/// action. A look is one failed open: a short longest wait costs next to
/// nothing, and an answer that came over the network from the parent (tens
/// of milliseconds after the action) is taken within a few milliseconds
/// instead of up to 40 later, every chunk.
const POLL_FIRST: Duration = Duration::from_millis(1);
const POLL_LAST: Duration = Duration::from_millis(8);

/// The wait after `wait` when the reply is still not there.
fn next_wait(wait: Duration) -> Duration {
    (wait * 2).min(POLL_LAST)
}

/// What a download fetched, for its note.
#[derive(Default)]
struct Fetched {
    elapsed: Duration,
    chunks: u64,
    bytes: u64,
    /// Files placed from this worker's cache, not fetched.
    cached_files: u64,
    cached_bytes: u64,
}

/// Place the bytes `sha256` from `cache` at `path`, hashed: `false` (and
/// nothing at `path`) when the cache does not hold them, they do not hash to
/// their name (they go), or the cache fails. The cache only saves fetches:
/// whatever goes wrong with it, the file is fetched.
fn from_cache(cache: &super::cache::Cache, sha256: &str, size: u64, path: &Path) -> bool {
    match cache.place(sha256, size, path) {
        Ok(true) => {}
        Ok(false) => return false,
        Err(e) => {
            eprintln!("artifact file not taken from the worker's cache: {e}");
            // A partial copy goes before the fetch.
            let _ = fs::remove_file(path);
            return false;
        }
    }
    match sha256_of(path) {
        Ok(hash) if hash == sha256 => return true,
        Ok(_) => cache.evict(sha256),
        Err(e) => eprintln!("artifact file from the worker's cache not read: {e}"),
    }
    let _ = fs::remove_file(path);
    false
}

/// The hex SHA-256 of the file at `path`.
fn sha256_of(path: &Path) -> std::io::Result<String> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buf = vec![0; 1 << 20];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(format!("{:x}", hash.finalize()));
        }
        hash.update(&buf[..n]);
    }
}

/// Bytes the parent holds under a workflow artifact version.
struct Source<'a> {
    producer: &'a AttemptId,
    name: &'a str,
    version: u32,
    digest: &'a Digest,
    size: u64,
}

/// The upload action of `receipt`. A receipt that fits in one exchange
/// message goes in it, as it always has; a larger one is put next to the
/// files under `blobs`, named by its digest, and the parent reads it from
/// there like a file.
fn upload_intent(
    key: &Digest,
    blobs: &Path,
    receipt: &Receipt,
    overwrite: bool,
) -> Result<ArtifactIntent> {
    let inline = ArtifactIntent::Upload {
        receipt: serde_json::to_value(receipt)?,
        overwrite,
        receipt_object: None,
    };
    let action = ArtifactAction {
        key: key.clone(),
        intent: inline,
    };
    if serde_json::to_vec(&action)?.len() <= MAX_MESSAGE {
        return Ok(action.intent);
    }
    let bytes = serde_json::to_vec(receipt)?;
    ensure!(
        bytes.len() as u64 <= MAX_RECEIPT_BYTES,
        "artifact receipt exceeds transfer limits"
    );
    let digest = Digest::of_bytes(&bytes);
    // Read by the parent while the action waits, and removed once it is
    // answered.
    passing_bytes(&blobs.join(hex(&digest)), &bytes)?;
    Ok(ArtifactIntent::Upload {
        receipt: serde_json::Value::Null,
        overwrite,
        receipt_object: Some(ReceiptObject {
            digest,
            size: bytes.len() as u64,
        }),
    })
}

pub(crate) struct Host {
    pub root: PathBuf,
    pub workflow: Option<String>,
    pub secret_files: Vec<FileIdentity>,
    pub secret_paths: Vec<String>,
    pub masker: Masker,
    pub serial: Mutex<()>,
    /// The worker's cache of downloaded artifact files; `None` keeps none.
    pub cache: Option<super::cache::Cache>,
}
impl Host {
    pub fn run(&self, req: &ArtifactRequest<'_>) -> Result<String> {
        let _guard = self.serial.lock().unwrap_or_else(|e| e.into_inner());
        ensure!(
            self.workflow.as_deref() == Some(req.workflow),
            "workflow artifact exchange is not authorized for this task"
        );
        fs::create_dir_all(&self.root)?;
        let key = Digest::of_bytes(&serde_json::to_vec(&(
            req.workflow,
            &req.who.job,
            req.variant,
            req.step_index,
        ))?);
        let option = |n: &str| {
            req.with
                .iter()
                .find(|(k, _)| k == n)
                .map(|(_, v)| v.as_str())
                .filter(|v| !v.trim().is_empty())
        };
        let scratch = scratch_in(&self.root)?;
        let area = Area {
            root: scratch.path().join("artifacts"),
            plan_digest: req.area.plan_digest.clone(),
            attempt: req.area.attempt.clone(),
        };
        match req.kind {
            artifact::Kind::Upload => {
                let name = artifact::runtime_name(option("name").unwrap_or("artifact"))
                    .map_err(anyhow::Error::msg)?;
                let overwrite = artifact::parse_bool("overwrite", option("overwrite"))
                    .map_err(anyhow::Error::msg)?;
                let mut total = 0u64;
                let mut count = 0usize;
                // The scratch area is handed to the parent and then removed
                // or moved: its files are not synced one by one.
                let note = local_ci::artifact_io::upload_checked_to_scratch(
                    &area,
                    req.who,
                    req.workspace,
                    req.with,
                    |path, meta, bytes| {
                        count += 1;
                        total = total.saturating_add(bytes.len() as u64);
                        if count > crate::outputs::MAX_FILES
                            || total > crate::outputs::MAX_BUNDLE_BYTES
                        {
                            return Err("artifact exceeds transfer limits".into());
                        }
                        if self.secret_paths.iter().any(|p| p == path)
                            || self.secret_files.contains(&FileIdentity::of(meta))
                            || self.masker.contains(bytes)
                        {
                            return Err("artifact contains secret material".into());
                        }
                        Ok(())
                    },
                )
                .map_err(anyhow::Error::msg)?;
                let version = area.root.join(&name).join("v1");
                let Some(receipt) =
                    read_json_within::<Receipt>(&version.join("receipt.json"), MAX_RECEIPT_BYTES)?
                else {
                    return Ok(note);
                };
                let blobs = self.root.join(hex(&key));
                fs::create_dir_all(&blobs)?;
                for f in &receipt.files {
                    let digest = Digest::parse(&format!("sha256:{}", f.sha256))?;
                    ensure!(crate::outputs::valid_path(&f.path), "invalid upload path");
                    let dest = blobs.join(hex(&digest));
                    match fs::hard_link(version.join("files").join(&f.path), dest) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                        Err(e) => return Err(e.into()),
                    }
                }
                let intent = upload_intent(&key, &blobs, &receipt, overwrite)?;
                let staged = match &intent {
                    ArtifactIntent::Upload {
                        receipt_object: Some(object),
                        ..
                    } => Some(blobs.join(hex(&object.digest))),
                    _ => None,
                };
                let answer = self.ask(req, &key, intent);
                // The copy of the receipt was only for the parent to read.
                if let Some(staged) = staged {
                    match fs::remove_file(staged) {
                        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                        _ => {}
                    }
                }
                let answer = answer?;
                let ArtifactAnswer::Uploaded { version: published } = answer else {
                    bail!("invalid upload acknowledgement")
                };
                let mut receipt = receipt;
                receipt.version = published;
                atomic_bytes(
                    &version.join("receipt.json"),
                    &serde_json::to_vec(&receipt)?,
                )?;
                let names = req.area.root.join(&name);
                fs::create_dir_all(&names)?;
                let published_dir = names.join(format!("v{published}"));
                fs::rename(&version, &published_dir)?;
                // The parent verified and published these bytes: a later
                // step on this worker that downloads them (another shard of
                // the job, a later job) places them from the cache instead
                // of fetching back what this worker sent. A step hashes what
                // it places.
                self.keep_uploaded(
                    &receipt,
                    &published_dir.join("files"),
                    &scratch.path().join("keep"),
                );
                Ok(format!(
                    "uploaded `{name}` v{published}: {count} files, {total} bytes"
                ))
            }
            artifact::Kind::Download => {
                let catalog_start = Instant::now();
                let answer = self.ask(
                    req,
                    &key,
                    ArtifactIntent::Catalog {
                        name: option("name").map(str::to_owned),
                        pattern: option("pattern").map(str::to_owned),
                        receipt_objects: true,
                    },
                )?;
                let catalog_elapsed = catalog_start.elapsed();
                let ArtifactAnswer::Catalog { artifacts } = answer else {
                    bail!("invalid artifact catalog")
                };
                let mut fetched = Fetched::default();
                let mut kept_any = false;
                for item in artifacts {
                    let item = match serde_json::from_value::<CatalogReceiptObject>(item.clone()) {
                        Ok(listed) => self.fetch_receipt(req, &key, listed, &mut fetched)?,
                        Err(_) => serde_json::from_value::<WorkflowArtifact>(item)?,
                    };
                    let r = &item.receipt;
                    artifact::validate_name(&r.name).map_err(anyhow::Error::msg)?;
                    ensure!(
                        r.plan_digest == area.plan_digest,
                        "artifact is from another plan"
                    );
                    let vdir = area.root.join(&r.name).join(format!("v{}", r.version));
                    for f in &r.files {
                        ensure!(
                            crate::outputs::valid_path(&f.path)
                                && f.size <= crate::outputs::MAX_BUNDLE_BYTES,
                            "invalid download file"
                        );
                        let digest = Digest::parse(&format!("sha256:{}", f.sha256))?;
                        let path = vdir.join("files").join(&f.path);
                        fs::create_dir_all(path.parent().context("file parent")?)?;
                        // Held while the file is taken from the cache or
                        // fetched: another step on this worker that wants
                        // the same bytes waits, then takes them from here.
                        let _held = match &self.cache {
                            Some(cache) => {
                                let cancelled = || req.cancel.is_cancelled();
                                match cache.lock(&f.sha256, LOCK_WAIT, cancelled) {
                                    Ok(held) => held,
                                    Err(e) => {
                                        eprintln!("artifact cache lock not taken: {e}");
                                        None
                                    }
                                }
                            }
                            None => None,
                        };
                        if req.cancel.is_cancelled() {
                            bail!("artifact action cancelled");
                        }
                        if let Some(cache) = &self.cache {
                            if from_cache(cache, &f.sha256, f.size, &path) {
                                fetched.cached_files += 1;
                                fetched.cached_bytes += f.size;
                                continue;
                            }
                        }
                        let mut file = File::create_new(&path)?;
                        let mut hash = Sha256::new();
                        let source = Source {
                            producer: &item.producer,
                            name: &r.name,
                            version: r.version,
                            digest: &digest,
                            size: f.size,
                        };
                        self.fetch(req, &key, source, &mut fetched, |data| {
                            file.write_all(data)?;
                            hash.update(data);
                            Ok(())
                        })?;
                        ensure!(
                            format!("{:x}", hash.finalize()) == f.sha256,
                            "downloaded artifact failed verification"
                        );
                        drop(file);
                        if let Some(cache) = &self.cache {
                            // Only saves later fetches: a file not kept is
                            // fetched again by the next step.
                            match cache.keep(&f.sha256, &path) {
                                Ok(()) => kept_any = true,
                                Err(e) => {
                                    eprintln!("artifact file not kept in the worker's cache: {e}")
                                }
                            }
                        }
                    }
                    // The scratch area this download places from.
                    passing_bytes(&vdir.join("receipt.json"), &serde_json::to_vec(r)?)?;
                }
                if let Some(cache) = self.cache.as_ref().filter(|_| kept_any) {
                    if let Err(e) = cache.sweep(std::time::SystemTime::now()) {
                        eprintln!("could not apply the artifact cache bounds: {e}");
                    }
                }
                let Fetched {
                    elapsed: fetch_elapsed,
                    chunks,
                    bytes,
                    cached_files,
                    cached_bytes,
                } = fetched;
                let place_start = Instant::now();
                let note = local_ci::artifact_io::download(&area, req.workspace, req.with)
                    .map_err(anyhow::Error::msg)?;
                Ok(format!(
                    "{note} (catalog {} ms, {chunks} chunk requests for {bytes} bytes in {} ms, {cached_files} files of {cached_bytes} bytes from this worker's cache, verified placement {} ms)",
                    catalog_elapsed.as_millis(),
                    fetch_elapsed.as_millis(),
                    place_start.elapsed().as_millis()
                ))
            }
        }
    }

    /// Keep the files of an upload the parent accepted (`receipt`, under
    /// `files`) in the worker's cache, then apply its bounds. Like a kept
    /// download, it only saves later fetches: a file not kept is fetched.
    ///
    /// What is kept is a copy made in `staging` (the step's scratch, which
    /// goes with the step) the way a fetched file is made: a new file with
    /// the mode a new file gets. The uploaded files keep their workspace
    /// mode (the executable bits of a binary), and the download places a
    /// file with the mode of what it places from: a link to them would place
    /// a file from the cache with other bits than the same file fetched.
    fn keep_uploaded(&self, receipt: &Receipt, files: &Path, staging: &Path) {
        let Some(cache) = &self.cache else { return };
        let mut kept_any = false;
        for f in &receipt.files {
            if cache.holds(&f.sha256, f.size) {
                continue;
            }
            let kept = fs::create_dir_all(staging)
                .and_then(|()| {
                    let copy = staging.join(&f.sha256);
                    let mut to = File::create_new(&copy)?;
                    std::io::copy(&mut File::open(files.join(&f.path))?, &mut to)?;
                    Ok(copy)
                })
                .and_then(|copy| cache.keep(&f.sha256, &copy));
            match kept {
                Ok(()) => kept_any = true,
                // Two files of the same bytes: the first is kept.
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => eprintln!("uploaded artifact file not kept in the worker's cache: {e}"),
            }
        }
        if kept_any {
            if let Err(e) = cache.sweep(std::time::SystemTime::now()) {
                eprintln!("could not apply the artifact cache bounds: {e}");
            }
        }
    }

    /// The receipt a catalog listed as an object, fetched and checked
    /// against its digest before it is read.
    fn fetch_receipt(
        &self,
        req: &ArtifactRequest<'_>,
        key: &Digest,
        listed: CatalogReceiptObject,
        fetched: &mut Fetched,
    ) -> Result<WorkflowArtifact> {
        let object = &listed.receipt_object;
        ensure!(
            object.size > 0 && object.size <= MAX_RECEIPT_BYTES,
            "invalid artifact receipt size"
        );
        let mut bytes = Vec::with_capacity(object.size as usize);
        let source = Source {
            producer: &listed.producer,
            name: &listed.name,
            version: listed.version,
            digest: &object.digest,
            size: object.size,
        };
        self.fetch(req, key, source, fetched, |data| {
            bytes.extend_from_slice(data);
            Ok(())
        })?;
        ensure!(
            Digest::of_bytes(&bytes) == object.digest,
            "downloaded artifact receipt failed verification"
        );
        let receipt: Receipt = serde_json::from_slice(&bytes)?;
        ensure!(
            receipt.name == listed.name && receipt.version == listed.version,
            "artifact receipt is not the listed one"
        );
        Ok(WorkflowArtifact {
            producer: listed.producer,
            receipt,
        })
    }

    /// Fetch the `size` bytes of `source` from the parent in chunks, each
    /// handed to `sink` in order.
    fn fetch(
        &self,
        req: &ArtifactRequest<'_>,
        key: &Digest,
        source: Source<'_>,
        fetched: &mut Fetched,
        mut sink: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut offset = 0;
        while offset < source.size {
            let part_key = Digest::of_bytes(&serde_json::to_vec(&(
                key,
                source.producer,
                source.name,
                source.version,
                source.digest,
                offset,
            ))?);
            let fetch_start = Instant::now();
            let reply = self.ask(
                req,
                &part_key,
                ArtifactIntent::Fetch {
                    producer: source.producer.clone(),
                    name: source.name.to_owned(),
                    version: source.version,
                    digest: source.digest.clone(),
                    offset,
                    max_bytes: Some(MAX_FETCH_BYTES),
                },
            )?;
            fetched.elapsed += fetch_start.elapsed();
            let ArtifactAnswer::Chunk { data } = reply else {
                bail!("invalid artifact download chunk")
            };
            ensure!(
                !data.0.is_empty()
                    && data.0.len() as u64
                        <= (source.size - offset).min(u64::from(MAX_FETCH_BYTES)),
                "invalid artifact chunk length"
            );
            sink(&data.0)?;
            offset += data.0.len() as u64;
            fetched.bytes += data.0.len() as u64;
            fetched.chunks += 1;
        }
        Ok(())
    }

    fn ask(
        &self,
        req: &ArtifactRequest<'_>,
        key: &Digest,
        intent: ArtifactIntent,
    ) -> Result<ArtifactAnswer> {
        let pending = self.root.join("pending.json");
        let reply = response_path(&self.root, key);
        atomic_json(
            &pending,
            &ArtifactAction {
                key: key.clone(),
                intent,
            },
        )?;
        // The answer of a chunk usually comes within a few milliseconds: a
        // fixed wait of 40 ms per poll capped a download at 25 chunks a
        // second. The wait grows to [`POLL_LAST`] while there is no answer.
        let mut wait = POLL_FIRST;
        let outcome = loop {
            if req.cancel.is_cancelled() {
                break Err(anyhow::anyhow!("artifact action cancelled"));
            }
            if let Some(answer) = read_json(&reply)? {
                break match answer {
                    ArtifactAnswer::Failed { reason } => Err(anyhow::anyhow!(reason)),
                    ok => Ok(ok),
                };
            }
            std::thread::sleep(wait);
            wait = next_wait(wait);
        };
        fs::remove_file(pending)?;
        if reply.exists() {
            fs::remove_file(reply)?;
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platform::owned_temp::testing::marker_dir;
    use std::collections::BTreeMap;

    /// The scratch of a step whose supervisor was killed goes at the next
    /// step; the one of a live owner stays.
    #[test]
    fn a_step_starts_by_removing_the_scratch_of_a_killed_one() {
        let root = crate::test_tmp::tempdir().unwrap();
        let dead = marker_dir(root.path(), SCRATCH_PREFIX, true);
        let live = marker_dir(root.path(), SCRATCH_PREFIX, false);
        let other = marker_dir(root.path(), "pending.", true);
        let scratch = scratch_in(root.path()).unwrap();
        assert!(scratch.outer().starts_with(root.path()));
        let name = scratch.outer().file_name().unwrap().to_str().unwrap();
        assert!(name.starts_with(SCRATCH_PREFIX), "{name}");
        assert!(!dead.exists(), "the scratch of a killed step is left");
        assert!(live.exists() && other.exists() && scratch.path().is_dir());
    }

    /// A step with an exchange directory, and what its parent holds.
    struct Step {
        tmp: tempfile::TempDir,
        host: Host,
    }

    fn step() -> Step {
        let tmp = crate::test_tmp::tempdir().unwrap();
        let host = Host {
            root: tmp.path().join("exchange"),
            workflow: Some("ci.yml".into()),
            secret_files: Vec::new(),
            secret_paths: Vec::new(),
            masker: Masker::new(Vec::<Vec<u8>>::new()),
            serial: Mutex::new(()),
            cache: None,
        };
        Step { tmp, host }
    }

    /// A step of the worker whose state directory is `state`, with its cache.
    fn cached_step(state: &Path) -> Step {
        let mut step = step();
        step.host.cache = Some(super::super::cache::Cache::of_worker(state));
        step
    }

    impl Step {
        fn ws(&self) -> PathBuf {
            self.tmp.path().join("ws")
        }
        /// Run an artifact step while `parent` answers the actions it asks
        /// (by the exchange calls of the agent); what `parent` answers
        /// `None` to stays pending.
        fn run(
            &self,
            kind: artifact::Kind,
            parent: &mut dyn FnMut(&Path, ArtifactAction) -> Option<ArtifactAnswer>,
        ) -> Result<String> {
            self.run_with(kind, false, parent)
        }

        /// [`Self::run`]; `batched` answers with `AnswerNext` (a worker that
        /// agreed the batch feature) and takes the next action from its
        /// reply when the step asked one in time.
        fn run_with(
            &self,
            kind: artifact::Kind,
            batched: bool,
            parent: &mut dyn FnMut(&Path, ArtifactAction) -> Option<ArtifactAnswer>,
        ) -> Result<String> {
            let area = Area {
                root: self.tmp.path().join("area"),
                plan_digest: "plan".into(),
                attempt: "attempt".into(),
            };
            let who = local_ci::artifact_io::Who {
                job: "ci.yml::test".into(),
                display: "test".into(),
                task: None,
            };
            let with = vec![
                ("name".to_string(), "coverage".to_string()),
                ("path".to_string(), "coverage".to_string()),
            ];
            let cancel = local_ci::context::CancelHandle::new();
            let ws = self.ws();
            let req = ArtifactRequest {
                kind,
                workflow: "ci.yml",
                area: &area,
                who: &who,
                workspace: &ws,
                with: &with,
                step_index: 0,
                variant: None,
                cancel: &cancel,
            };
            let root = self.host.root.clone();
            std::thread::scope(|scope| {
                let step = scope.spawn(|| self.host.run(&req));
                let mut handed: Option<ArtifactAction> = None;
                while !step.is_finished() {
                    let action = match handed.take() {
                        Some(action) => Some(action),
                        None => {
                            let ArtifactExchangeResult::Pending { action } =
                                respond(&root, WorkflowArtifactCommand::Poll).unwrap()
                            else {
                                panic!("poll answers what is pending")
                            };
                            action
                        }
                    };
                    let Some(action) = action else {
                        std::thread::yield_now();
                        continue;
                    };
                    let key = action.key.clone();
                    if let Some(answer) = parent(&root, action) {
                        let command = if batched {
                            WorkflowArtifactCommand::AnswerNext {
                                key: key.clone(),
                                answer,
                            }
                        } else {
                            WorkflowArtifactCommand::Answer {
                                key: key.clone(),
                                answer,
                            }
                        };
                        match respond(&root, command).unwrap() {
                            ArtifactExchangeResult::Accepted => assert!(!batched),
                            ArtifactExchangeResult::Pending { action } => {
                                assert!(batched);
                                if let Some(next) = action {
                                    // The step took the answer and asked anew.
                                    assert_ne!(next.key, key);
                                    handed = Some(next);
                                    continue;
                                }
                            }
                            other => panic!("{other:?}"),
                        }
                        // The step takes the answer after it removes the
                        // action, so once the answer is gone the next poll
                        // sees the next action (whatever its key) or none.
                        while !step.is_finished() && response_path(&root, &key).exists() {
                            std::thread::yield_now();
                        }
                    }
                }
                step.join().unwrap()
            })
        }
    }

    /// All the bytes of `digest` under the upload action `key`, read the way
    /// the parent reads them; and how many reads that took.
    fn read_all(root: &Path, key: &Digest, digest: &Digest) -> (Vec<u8>, usize) {
        let (mut bytes, mut reads) = (Vec::new(), 0);
        loop {
            let read = respond(
                root,
                WorkflowArtifactCommand::Read {
                    key: key.clone(),
                    digest: digest.clone(),
                    offset: bytes.len() as u64,
                },
            );
            match read {
                Ok(ArtifactExchangeResult::Chunk { data }) => {
                    assert!(!data.0.is_empty() && data.0.len() <= CHUNK);
                    bytes.extend_from_slice(&data.0);
                    reads += 1;
                }
                Err(e) if e.to_string() == "invalid chunk offset" => return (bytes, reads),
                other => panic!("{other:?}"),
            }
        }
    }

    /// A coverage report of many files with long paths has a receipt over
    /// one exchange message (it failed with "artifact message is too
    /// large"): the receipt is staged as an object, read in chunks and
    /// checked against its digest, and every declared file is read too.
    #[test]
    fn a_receipt_over_one_message_is_uploaded_as_an_object_read_in_chunks() {
        let step = step();
        let long = |c: char| c.to_string().repeat(240);
        let dir = step
            .ws()
            .join("coverage")
            .join(long('a'))
            .join(long('b'))
            .join(long('c'));
        fs::create_dir_all(&dir).unwrap();
        let count = 1250;
        for i in 0..count {
            fs::write(
                dir.join(format!("{i}-{}.html", "n".repeat(100))),
                format!("<p>{i}</p>"),
            )
            .unwrap();
        }
        let mut uploads = 0;
        let mut object_reads = 0;
        let mut files = BTreeMap::new();
        let mut staged = None;
        let note = step
            .run(artifact::Kind::Upload, &mut |root, action| {
                let ArtifactIntent::Upload {
                    receipt,
                    receipt_object: Some(object),
                    ..
                } = action.intent
                else {
                    panic!("not an upload of an object: {action:?}")
                };
                uploads += 1;
                assert_eq!(receipt, serde_json::Value::Null);
                staged = Some(root.join(hex(&action.key)).join(hex(&object.digest)));
                let (bytes, reads) = read_all(root, &action.key, &object.digest);
                object_reads += reads;
                assert_eq!(bytes.len() as u64, object.size);
                assert!(object.size > MAX_MESSAGE as u64);
                assert_eq!(Digest::of_bytes(&bytes), object.digest);
                let receipt: Receipt = serde_json::from_slice(&bytes).unwrap();
                for f in &receipt.files {
                    let digest = Digest::parse(&format!("sha256:{}", f.sha256)).unwrap();
                    let (bytes, _) = read_all(root, &action.key, &digest);
                    assert_eq!(Digest::of_bytes(&bytes), digest);
                    files.insert(f.path.clone(), bytes);
                }
                Some(ArtifactAnswer::Uploaded { version: 3 })
            })
            .unwrap();
        assert_eq!(uploads, 1);
        assert_eq!(files.len(), count);
        assert!(object_reads > 1, "{object_reads}");
        assert!(note.starts_with("uploaded `coverage` v3"), "{note}");
        let receipt: Receipt = serde_json::from_slice(
            &fs::read(step.tmp.path().join("area/coverage/v3/receipt.json")).unwrap(),
        )
        .unwrap();
        assert_eq!((receipt.version, receipt.files.len()), (3, count));
        // The copy of the receipt goes once the upload is answered.
        let staged = staged.unwrap();
        assert!(staged.parent().unwrap().is_dir() && !staged.exists());
    }

    /// A small receipt goes in the action as it always has: a parent before
    /// receipt objects takes it.
    #[test]
    fn a_receipt_that_fits_in_one_message_is_sent_in_the_action() {
        let step = step();
        fs::create_dir_all(step.ws().join("coverage")).unwrap();
        fs::write(step.ws().join("coverage/lcov.info"), "TN:").unwrap();
        let note = step
            .run(artifact::Kind::Upload, &mut |root, action| {
                let ArtifactIntent::Upload {
                    receipt,
                    receipt_object: None,
                    ..
                } = action.intent
                else {
                    panic!("{action:?}")
                };
                let receipt: Receipt = serde_json::from_value(receipt).unwrap();
                let digest = Digest::parse(&format!("sha256:{}", receipt.files[0].sha256)).unwrap();
                assert_eq!(read_all(root, &action.key, &digest).0, b"TN:");
                // An undeclared digest is not served.
                let other = respond(
                    root,
                    WorkflowArtifactCommand::Read {
                        key: action.key.clone(),
                        digest: Digest::of_bytes(b"other"),
                        offset: 0,
                    },
                );
                assert_eq!(other.unwrap_err().to_string(), "undeclared upload digest");
                Some(ArtifactAnswer::Uploaded { version: 1 })
            })
            .unwrap();
        assert!(
            note.starts_with("uploaded `coverage` v1: 1 files"),
            "{note}"
        );
    }

    /// A catalog entry listed as an object is fetched in chunks, checked
    /// against its digest and then used like an inline one; one whose bytes
    /// are not the digest's fails the step.
    #[test]
    fn a_receipt_listed_as_an_object_is_fetched_and_checked_before_it_is_used() {
        for corrupt in [false, true] {
            let step = step();
            fs::create_dir_all(step.ws()).unwrap();
            let producer = AttemptId::generate();
            let body = b"<html>covered</html>".to_vec();
            let files: Vec<_> = (0..3)
                .map(|i| local_ci::artifact_io::FileEntry {
                    path: format!("{i}/{}.html", "p".repeat(200)),
                    size: body.len() as u64,
                    sha256: format!("{:x}", Sha256::digest(&body)),
                })
                .collect();
            let receipt = Receipt {
                name: "coverage".into(),
                version: 2,
                files,
                plan_digest: "plan".into(),
                attempt_id: "other".into(),
                job: "ci.yml::produce".into(),
                display: "produce".into(),
                task: None,
                retention_days: None,
                compression_level: None,
                restored_from: None,
            };
            let raw = serde_json::to_vec(&receipt).unwrap();
            let listed = CatalogReceiptObject {
                producer: producer.clone(),
                name: "coverage".into(),
                version: 2,
                receipt_object: ReceiptObject {
                    digest: Digest::of_bytes(&raw),
                    size: raw.len() as u64,
                },
            };
            let mut receipt_fetches = 0;
            let out = step.run(artifact::Kind::Download, &mut |_, action| {
                Some(match action.intent {
                    ArtifactIntent::Catalog {
                        receipt_objects, ..
                    } => {
                        assert!(receipt_objects);
                        ArtifactAnswer::Catalog {
                            artifacts: vec![serde_json::to_value(&listed).unwrap()],
                        }
                    }
                    ArtifactIntent::Fetch {
                        digest,
                        offset,
                        max_bytes,
                        ..
                    } => {
                        let max = max_bytes.unwrap() as usize;
                        let source = if digest == listed.receipt_object.digest {
                            receipt_fetches += 1;
                            // Smaller chunks than asked: more than one fetch.
                            let mut raw = raw.clone();
                            if corrupt {
                                raw[1] ^= 1;
                            }
                            (raw, 100)
                        } else {
                            (body.clone(), max)
                        };
                        let from = offset as usize;
                        let to = source.0.len().min(from + source.1.min(max));
                        ArtifactAnswer::Chunk {
                            data: Bytes(source.0[from..to].to_vec()),
                        }
                    }
                    other => panic!("{other:?}"),
                })
            });
            assert_eq!(receipt_fetches, raw.len().div_ceil(100));
            if corrupt {
                let e = out.unwrap_err().to_string();
                assert_eq!(e, "downloaded artifact receipt failed verification");
                continue;
            }
            out.unwrap();
            for i in 0..3 {
                let at = step
                    .ws()
                    .join(format!("coverage/{i}/{}.html", "p".repeat(200)));
                assert_eq!(fs::read(at).unwrap(), body);
            }
        }
    }

    #[test]
    fn the_wait_for_a_reply_doubles_from_a_millisecond_up_to_eight() {
        let mut wait = POLL_FIRST;
        let mut waits = Vec::new();
        for _ in 0..8 {
            waits.push(wait.as_millis());
            wait = next_wait(wait);
        }
        assert_eq!(waits, [1, 2, 4, 8, 8, 8, 8, 8]);
    }

    /// A download of many files, one fetch each: every file is written whole,
    /// and the exchange does not hold a step up for longer than the parent
    /// takes to answer. `BENCH_FILES=200` times 200 files of 512 KiB.
    #[test]
    fn a_download_of_many_files_places_each_and_waits_only_for_the_answers() {
        let count: usize = std::env::var("BENCH_FILES")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(20);
        let step = step();
        fs::create_dir_all(step.ws()).unwrap();
        let producer = AttemptId::generate();
        let bodies: Vec<Vec<u8>> = (0..count)
            .map(|i| {
                (0..512 * 1024usize)
                    .map(|j| (i.wrapping_mul(31) + j) as u8 ^ (j >> 9) as u8)
                    .collect()
            })
            .collect();
        let files: Vec<_> = bodies
            .iter()
            .enumerate()
            .map(|(i, b)| local_ci::artifact_io::FileEntry {
                path: format!("d{}/f{i}.bin", i / 20),
                size: b.len() as u64,
                sha256: format!("{:x}", Sha256::digest(b)),
            })
            .collect();
        let receipt = Receipt {
            name: "coverage".into(),
            version: 1,
            files,
            plan_digest: "plan".into(),
            attempt_id: "other".into(),
            job: "ci.yml::produce".into(),
            display: "produce".into(),
            task: None,
            retention_days: None,
            compression_level: None,
            restored_from: None,
        };
        let item = serde_json::to_value(WorkflowArtifact {
            producer,
            receipt: receipt.clone(),
        })
        .unwrap();
        let mut fetches = 0;
        let start = Instant::now();
        let out = step.run(artifact::Kind::Download, &mut |_, action| {
            Some(match action.intent {
                ArtifactIntent::Catalog { .. } => ArtifactAnswer::Catalog {
                    artifacts: vec![item.clone()],
                },
                ArtifactIntent::Fetch { digest, offset, .. } => {
                    fetches += 1;
                    let hex = digest.as_str().strip_prefix("sha256:").unwrap();
                    let i = receipt.files.iter().position(|f| f.sha256 == hex).unwrap();
                    let from = offset as usize;
                    ArtifactAnswer::Chunk {
                        data: Bytes(bodies[i][from..].to_vec()),
                    }
                }
                other => panic!("{other:?}"),
            })
        });
        eprintln!(
            "BENCH download of {count} files, {fetches} fetches: {:?}",
            start.elapsed()
        );
        out.unwrap();
        assert_eq!(fetches, count);
        for (i, body) in bodies.iter().enumerate() {
            let at = step.ws().join(format!("coverage/d{}/f{i}.bin", i / 20));
            assert_eq!(&fs::read(at).unwrap(), body);
        }
    }

    /// A receipt at the transfer limits fits in a receipt object.
    #[test]
    fn a_receipt_at_the_transfer_limits_fits_in_an_object() {
        let path = "\"".repeat(crate::outputs::MAX_PATH_BYTES);
        let entry = local_ci::artifact_io::FileEntry {
            path,
            size: crate::outputs::MAX_BUNDLE_BYTES,
            sha256: "f".repeat(64),
        };
        let receipt = Receipt {
            name: "n".repeat(256),
            version: u32::MAX,
            files: vec![entry; crate::outputs::MAX_FILES],
            plan_digest: "p".repeat(1024),
            attempt_id: "a".repeat(1024),
            job: "j".repeat(1024),
            display: "d".repeat(1024),
            task: Some("t".repeat(1024)),
            retention_days: Some(90),
            compression_level: Some(9),
            restored_from: Some("r".repeat(1024)),
        };
        let size = serde_json::to_vec(&receipt).unwrap().len() as u64;
        assert!(size <= MAX_RECEIPT_BYTES, "{size}");
    }

    /// The step's next action is handed with the answer when it asks one in
    /// time; the answered action itself, or none, is not.
    #[test]
    fn answer_next_hands_over_only_an_action_asked_after_the_answer() {
        let root = crate::test_tmp::tempdir().unwrap();
        let pending = root.path().join("pending.json");
        let action = |key: &[u8]| ArtifactAction {
            key: Digest::of_bytes(key),
            intent: ArtifactIntent::Catalog {
                name: None,
                pattern: None,
                receipt_objects: true,
            },
        };
        let (a, b) = (action(b"a"), action(b"b"));
        let wait = Duration::from_millis(5);
        assert_eq!(next_action(&pending, &a.key, wait).unwrap(), None);
        atomic_json(&pending, &a).unwrap();
        assert_eq!(next_action(&pending, &a.key, wait).unwrap(), None);
        atomic_json(&pending, &b).unwrap();
        assert_eq!(next_action(&pending, &a.key, wait).unwrap(), Some(b));

        // Through `respond`: the answer is written, and a step that asks
        // nothing new in time leaves the next action to a poll.
        atomic_json(&pending, &a).unwrap();
        let answer = ArtifactAnswer::Chunk {
            data: Bytes(b"bytes".to_vec()),
        };
        let start = Instant::now();
        let got = respond(
            root.path(),
            WorkflowArtifactCommand::AnswerNext {
                key: a.key.clone(),
                answer: answer.clone(),
            },
        )
        .unwrap();
        assert_eq!(got, ArtifactExchangeResult::Pending { action: None });
        assert!(start.elapsed() >= NEXT_WAIT);
        let written: Option<ArtifactAnswer> =
            read_json(&response_path(root.path(), &a.key)).unwrap();
        assert_eq!(written, Some(answer));
    }

    /// A download answered with `AnswerNext`, in chunks smaller than asked,
    /// is placed whole: the step never sees a difference.
    #[test]
    fn a_download_answered_with_the_next_action_is_placed_whole() {
        let step = step();
        fs::create_dir_all(step.ws()).unwrap();
        let body: Vec<u8> = (0..3 * CHUNK + 11).map(|i| (i % 253) as u8).collect();
        let receipt = Receipt {
            name: "coverage".into(),
            version: 1,
            files: vec![local_ci::artifact_io::FileEntry {
                path: "big.bin".into(),
                size: body.len() as u64,
                sha256: format!("{:x}", Sha256::digest(&body)),
            }],
            plan_digest: "plan".into(),
            attempt_id: "other".into(),
            job: "ci.yml::produce".into(),
            display: "produce".into(),
            task: None,
            retention_days: None,
            compression_level: None,
            restored_from: None,
        };
        let item = serde_json::to_value(WorkflowArtifact {
            producer: AttemptId::generate(),
            receipt,
        })
        .unwrap();
        let mut fetches = 0;
        step.run_with(artifact::Kind::Download, true, &mut |_, action| {
            Some(match action.intent {
                ArtifactIntent::Catalog { .. } => ArtifactAnswer::Catalog {
                    artifacts: vec![item.clone()],
                },
                ArtifactIntent::Fetch {
                    offset, max_bytes, ..
                } => {
                    assert_eq!(max_bytes, Some(MAX_FETCH_BYTES));
                    fetches += 1;
                    let from = offset as usize;
                    ArtifactAnswer::Chunk {
                        data: Bytes(body[from..body.len().min(from + CHUNK)].to_vec()),
                    }
                }
                other => panic!("{other:?}"),
            })
        })
        .unwrap();
        assert_eq!(fetches, 4);
        assert_eq!(fs::read(step.ws().join("coverage/big.bin")).unwrap(), body);
    }

    /// The catalog item of one file `big.bin` holding `body`.
    fn one_file(body: &[u8]) -> serde_json::Value {
        serde_json::to_value(WorkflowArtifact {
            producer: AttemptId::generate(),
            receipt: Receipt {
                name: "coverage".into(),
                version: 1,
                files: vec![local_ci::artifact_io::FileEntry {
                    path: "big.bin".into(),
                    size: body.len() as u64,
                    sha256: format!("{:x}", Sha256::digest(body)),
                }],
                plan_digest: "plan".into(),
                attempt_id: "other".into(),
                job: "ci.yml::produce".into(),
                display: "produce".into(),
                task: None,
                retention_days: None,
                compression_level: None,
                restored_from: None,
            },
        })
        .unwrap()
    }

    /// Download `item` in `step`, the parent serving `body`; how many fetches
    /// it asked, and the step's note.
    fn download(step: &Step, item: &serde_json::Value, body: &[u8]) -> (usize, String) {
        fs::create_dir_all(step.ws()).unwrap();
        let mut fetches = 0;
        let note = step
            .run(artifact::Kind::Download, &mut |_, action| {
                Some(match action.intent {
                    ArtifactIntent::Catalog { .. } => ArtifactAnswer::Catalog {
                        artifacts: vec![item.clone()],
                    },
                    ArtifactIntent::Fetch { offset, .. } => {
                        fetches += 1;
                        let from = offset as usize;
                        ArtifactAnswer::Chunk {
                            data: Bytes(body[from..body.len().min(from + CHUNK)].to_vec()),
                        }
                    }
                    other => panic!("{other:?}"),
                })
            })
            .unwrap();
        assert_eq!(fs::read(step.ws().join("coverage/big.bin")).unwrap(), body);
        (fetches, note)
    }

    /// The second step on a worker that downloads the same bytes takes them
    /// from the worker's cache and asks the parent for no chunk.
    #[test]
    fn a_second_download_on_the_worker_is_placed_from_its_cache() {
        let state = crate::test_tmp::tempdir().unwrap();
        let body: Vec<u8> = (0..2 * CHUNK + 3).map(|i| (i % 241) as u8).collect();
        let item = one_file(&body);
        let (fetches, _) = download(&cached_step(state.path()), &item, &body);
        assert_eq!(fetches, 3);
        let (fetches, note) = download(&cached_step(state.path()), &item, &body);
        assert_eq!(fetches, 0, "{note}");
        assert!(
            note.contains(&format!(
                "1 files of {} bytes from this worker's cache",
                body.len()
            )),
            "{note}"
        );
        // A step without the cache fetches as before.
        assert_eq!(download(&step(), &item, &body).0, 3);
    }

    /// Upload `body` as `coverage/big.bin` (an executable) from `step`, the
    /// parent accepting it as `answer`; the step's note.
    fn upload(step: &Step, body: &[u8], answer: ArtifactAnswer) -> Result<String> {
        use std::os::unix::fs::PermissionsExt;
        fs::create_dir_all(step.ws().join("coverage")).unwrap();
        let file = step.ws().join("coverage/big.bin");
        fs::write(&file, body).unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o755)).unwrap();
        step.run(artifact::Kind::Upload, &mut |_, action| {
            assert!(
                matches!(action.intent, ArtifactIntent::Upload { .. }),
                "{action:?}"
            );
            Some(answer.clone())
        })
    }

    /// The worker that uploaded a file keeps it: the next step on it that
    /// downloads the same bytes (another shard of the job) asks the parent
    /// for no chunk, and places the file with the mode a fetched one gets
    /// (not the executable bits of the uploaded one). An upload the parent
    /// refused keeps nothing.
    #[test]
    fn a_download_after_an_upload_on_the_same_worker_fetches_nothing() {
        use std::os::unix::fs::PermissionsExt;
        let placed_mode = |step: &Step| {
            fs::metadata(step.ws().join("coverage/big.bin"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        let body: Vec<u8> = (0..2 * CHUNK + 5).map(|i| (i % 227) as u8).collect();
        let item = one_file(&body);

        let state = crate::test_tmp::tempdir().unwrap();
        upload(
            &cached_step(state.path()),
            &body,
            ArtifactAnswer::Uploaded { version: 1 },
        )
        .unwrap();
        let from_cache = cached_step(state.path());
        let (fetches, note) = download(&from_cache, &item, &body);
        assert_eq!(fetches, 0, "{note}");
        assert!(
            note.contains(&format!(
                "1 files of {} bytes from this worker's cache",
                body.len()
            )),
            "{note}"
        );
        let fetched = step();
        assert_eq!(download(&fetched, &item, &body).0, 3);
        assert_eq!(placed_mode(&from_cache), placed_mode(&fetched));
        assert_eq!(placed_mode(&from_cache) & 0o111, 0);
        // A second upload of the same bytes leaves the kept file as it is.
        upload(
            &cached_step(state.path()),
            &body,
            ArtifactAnswer::Uploaded { version: 1 },
        )
        .unwrap();
        assert_eq!(download(&cached_step(state.path()), &item, &body).0, 0);

        let refused = crate::test_tmp::tempdir().unwrap();
        let failed = upload(
            &cached_step(refused.path()),
            &body,
            ArtifactAnswer::Failed {
                reason: "refused".into(),
            },
        );
        assert!(failed.is_err());
        assert_eq!(download(&cached_step(refused.path()), &item, &body).0, 3);
    }

    /// A cached file that does not hash to its name is not placed: the step
    /// fetches the file again and keeps the good bytes in its place.
    #[test]
    fn a_corrupt_cached_file_is_fetched_again_and_replaced() {
        let state = crate::test_tmp::tempdir().unwrap();
        let body: Vec<u8> = (0..CHUNK + 9).map(|i| (i % 239) as u8).collect();
        let item = one_file(&body);
        assert_eq!(download(&cached_step(state.path()), &item, &body).0, 2);
        let kept = state
            .path()
            .join(super::super::cache::DIR)
            .join("objects")
            .join(format!("{:x}", Sha256::digest(&body)));
        let mut bad = body.clone();
        bad[7] ^= 1;
        fs::write(&kept, &bad).unwrap();
        assert_eq!(download(&cached_step(state.path()), &item, &body).0, 2);
        assert_eq!(fs::read(&kept).unwrap(), body);
        assert_eq!(download(&cached_step(state.path()), &item, &body).0, 0);
    }

    /// Two steps that download the same bytes at once fetch them once: the
    /// second waits for the first and takes them from the cache.
    #[test]
    fn steps_downloading_the_same_bytes_at_once_fetch_them_once() {
        let state = crate::test_tmp::tempdir().unwrap();
        let body: Vec<u8> = (0..CHUNK + 1).map(|i| (i % 233) as u8).collect();
        let item = one_file(&body);
        let (a, b) = (cached_step(state.path()), cached_step(state.path()));
        let (x, y) = std::thread::scope(|scope| {
            let x = scope.spawn(|| download(&a, &item, &body).0);
            let y = scope.spawn(|| download(&b, &item, &body).0);
            (x.join().unwrap(), y.join().unwrap())
        });
        assert_eq!(x + y, 2, "one of them fetched both chunks: {x} {y}");
    }
}
