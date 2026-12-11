//! `belt self-update`: replace this executable with a release of belt.
//!
//! The decisions are in [`plan`]; this module downloads (with `curl`),
//! checks, unpacks and renames. The archive is checked against the release's
//! `.sha256` before it is opened, its one entry is unpacked into a private
//! directory next to the executable, the new executable must report the
//! version asked for, and only then is it renamed over this one. The
//! `.sha256` comes from the same release, so it proves the download intact,
//! not who built it (`gh attestation verify` checks the build provenance).
//!
//! The resident runs its own copy of the executable, so replacing this file
//! leaves it as it was; `belt upgrade` moves it to the new build.

pub mod plan;

use crate::error::{ApiError, ErrorCode};
use plan::{Decision, EntryKind, Refusal, Release, Version};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime};

/// How long the downloaded executable may take to print its version.
const VERSION_DEADLINE: Duration = Duration::from_secs(30);

/// `belt self-update` options.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Report whether an update exists; download nothing.
    pub check: bool,
    /// The version to install (`1.2.3` or `v1.2.3`) instead of the newest.
    pub version: Option<String>,
    /// Replace without asking.
    pub yes: bool,
}

/// What `self-update` found and did.
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub current: Version,
    pub release: Version,
    pub target: &'static str,
    pub decision: Decision,
    /// Whether the executable was replaced.
    pub updated: bool,
    pub executable: PathBuf,
    /// The command that moves this machine's resident to the new build.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub then: Option<&'static str>,
}

/// Downloads over HTTPS.
pub trait Fetch {
    /// The body of `url`, at most `max` bytes.
    fn text(&self, url: &str, max: u64) -> anyhow::Result<String>;
    /// The body of `url` into the new file `dest`, at most `max` bytes.
    fn file(&self, url: &str, dest: &Path, max: u64) -> anyhow::Result<()>;
}

/// `curl` from the absolute entries of `PATH`.
pub struct Curl {
    program: PathBuf,
}

impl Curl {
    /// A relative `PATH` entry would be resolved against the working
    /// directory, which may be a repository's: only absolute ones count.
    pub fn find(path: Option<&OsStr>) -> Option<Self> {
        std::env::split_paths(path?)
            .filter(|dir| dir.is_absolute())
            .map(|dir| dir.join("curl"))
            .find(|p| {
                std::fs::metadata(p)
                    .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
            })
            .map(|program| Curl { program })
    }

    fn command(&self, url: &str, max: u64) -> Command {
        let mut command = Command::new(&self.program);
        command
            .args(["--fail", "--silent", "--show-error", "--location"])
            .args(["--proto", "=https", "--proto-redir", "=https", "--tlsv1.2"])
            .args([
                "--retry",
                "3",
                "--connect-timeout",
                "15",
                "--max-time",
                "600",
            ])
            .args(["--max-filesize", &max.to_string()]);
        if url.starts_with("https://api.github.com/") {
            command.args(["--header", "Accept: application/vnd.github+json"]);
        }
        command.stdin(Stdio::null()).stderr(Stdio::piped());
        command
    }

    fn failed(url: &str, output: &std::process::Output) -> anyhow::Error {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let reason: String = stderr.trim().chars().take(500).collect();
        anyhow::anyhow!("could not download {url}: {reason}")
    }
}

impl Fetch for Curl {
    fn text(&self, url: &str, max: u64) -> anyhow::Result<String> {
        let output = self
            .command(url, max)
            .arg("--")
            .arg(url)
            .stdout(Stdio::piped())
            .output()?;
        if !output.status.success() {
            return Err(Self::failed(url, &output));
        }
        anyhow::ensure!(output.stdout.len() as u64 <= max, "{url} is too large");
        Ok(String::from_utf8(output.stdout)?)
    }

    fn file(&self, url: &str, dest: &Path, max: u64) -> anyhow::Result<()> {
        // curl writes into a file this process created, in its private directory.
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dest)?;
        let output = self
            .command(url, max)
            .arg("--output")
            .arg(dest)
            .arg("--")
            .arg(url)
            .stdout(Stdio::null())
            .output()?;
        if !output.status.success() {
            return Err(Self::failed(url, &output));
        }
        anyhow::ensure!(std::fs::metadata(dest)?.len() <= max, "{url} is too large");
        Ok(())
    }
}

/// What `self-update` runs against.
pub struct Host<'a> {
    pub current: Version,
    pub target: &'static str,
    /// The running executable, symlinks resolved.
    pub executable: PathBuf,
    pub fetch: &'a dyn Fetch,
    /// Asked before replacing (unless `--yes`); answers whether to go on.
    pub confirm: &'a mut dyn FnMut(&str) -> Result<bool, ApiError>,
    pub now: SystemTime,
}

fn refused(refusal: Refusal) -> ApiError {
    let code = match refusal {
        Refusal::NoRelease | Refusal::NotABeltRelease(_) | Refusal::MissingAsset { .. } => {
            ErrorCode::NotFound
        }
        Refusal::BadChecksumFile(_) | Refusal::ChecksumMismatch { .. } | Refusal::BadArchive(_) => {
            ErrorCode::Conflict
        }
    };
    ApiError::new(code, format!("self-update: {refusal}; nothing was changed"))
}

fn failed(error: impl std::fmt::Display) -> ApiError {
    ApiError::new(
        ErrorCode::CommandFailed,
        format!("self-update: {error:#}; nothing was changed"),
    )
}

/// The release to consider and its version.
fn find_release(
    fetch: &dyn Fetch,
    wanted: Option<Version>,
) -> Result<(Version, Release), ApiError> {
    match wanted {
        Some(wanted) => {
            let body = fetch
                .text(&plan::release_url(wanted), plan::MAX_METADATA_BYTES)
                .map_err(failed)?;
            let release: Release = serde_json::from_str(&body).map_err(failed)?;
            let version = plan::exact(&release, wanted).map_err(refused)?;
            Ok((version, release))
        }
        None => {
            let body = fetch
                .text(&plan::releases_url(), plan::MAX_METADATA_BYTES)
                .map_err(failed)?;
            let listing: Vec<Release> = serde_json::from_str(&body).map_err(failed)?;
            let (version, release) = plan::newest(&listing).map_err(refused)?;
            Ok((version, release.clone()))
        }
    }
}

/// Run `self-update` against `host`.
pub fn run(options: &Options, host: &mut Host<'_>) -> Result<Report, ApiError> {
    let wanted = match &options.version {
        Some(text) => Some(Version::parse(text).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidInput,
                format!("self-update: --version {text:?} is not X.Y.Z"),
            )
        })?),
        None => None,
    };
    let (version, release) = find_release(host.fetch, wanted)?;
    let decision = plan::decide(host.current, version, wanted.is_some());
    let mut report = Report {
        current: host.current,
        release: version,
        target: host.target,
        decision,
        updated: false,
        executable: host.executable.clone(),
        then: None,
    };
    if decision != Decision::Install {
        return Ok(report);
    }
    // An update is only offered when this machine's archive is there.
    let files = plan::assets(&release, version, host.target).map_err(refused)?;
    if options.check {
        return Ok(report);
    }
    if let Some(owner) = plan::managed_by(&host.executable.to_string_lossy()) {
        return Err(ApiError::new(
            ErrorCode::Conflict,
            format!(
                "self-update: {} is managed by {owner}; nothing was changed",
                host.executable.display()
            ),
        ));
    }
    let dir = host
        .executable
        .parent()
        .ok_or_else(|| failed("the executable has no directory"))?
        .to_path_buf();
    check_directory(&dir)?;
    sweep_stale_work(&dir, host.now);
    let question = format!(
        "replace {} (belt {}) with belt {version}?",
        host.executable.display(),
        host.current
    );
    if !options.yes && !(host.confirm)(&question)? {
        return Err(ApiError::new(
            ErrorCode::InvalidInput,
            "self-update: not confirmed; nothing was changed",
        ));
    }
    let new = download_and_unpack(host.fetch, &files, version, &dir)?;
    std::fs::rename(new.path.as_path(), &host.executable)
        .map_err(|e| failed(format!("cannot replace {}: {e}", host.executable.display())))?;
    // The rename is durable once the directory is.
    if let Ok(directory) = std::fs::File::open(&dir) {
        let _ = directory.sync_all();
    }
    drop(new);
    report.updated = true;
    report.then = Some("belt upgrade");
    Ok(report)
}

/// A directory others may write to without the sticky bit lets them swap
/// the files this process works with.
fn check_directory(dir: &Path) -> Result<(), ApiError> {
    let meta = std::fs::metadata(dir)
        .map_err(|e| failed(format!("cannot read {}: {e}", dir.display())))?;
    let mode = meta.permissions().mode();
    if mode & 0o002 != 0 && mode & 0o1000 == 0 {
        return Err(ApiError::new(
            ErrorCode::Conflict,
            format!(
                "self-update: {} is writable by every user; nothing was changed",
                dir.display()
            ),
        ));
    }
    Ok(())
}

/// Remove work directories an interrupted update left a day or more ago.
fn sweep_stale_work(dir: &Path, now: SystemTime) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Ok(meta) = entry.metadata() else { continue };
        let age = meta
            .modified()
            .ok()
            .and_then(|m| now.duration_since(m).ok())
            .map_or(0, |d| d.as_secs());
        // `entry.metadata` does not follow a symlink: only a real directory goes.
        if meta.is_dir() && plan::stale_work(name, age) {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

/// The checked executable, in a private directory next to the destination
/// (removed when this is dropped).
struct Unpacked {
    _work: tempfile::TempDir,
    path: PathBuf,
}

fn download_and_unpack(
    fetch: &dyn Fetch,
    files: &plan::Files,
    version: Version,
    dir: &Path,
) -> Result<Unpacked, ApiError> {
    let work = tempfile::Builder::new()
        .prefix(plan::WORK_PREFIX)
        .tempdir_in(dir)
        .map_err(|e| failed(format!("cannot write to {}: {e}", dir.display())))?;
    let sums = fetch
        .text(&files.checksum_url, plan::MAX_METADATA_BYTES)
        .map_err(failed)?;
    let expected = plan::parse_checksum(&sums, &files.archive).map_err(refused)?;
    let archive = work.path().join("archive.tar.gz");
    fetch
        .file(&files.archive_url, &archive, plan::MAX_ARCHIVE_BYTES)
        .map_err(failed)?;
    let actual = sha256_file(&archive).map_err(failed)?;
    plan::verify(&expected, &actual).map_err(refused)?;
    let path = work.path().join("belt");
    unpack(&archive, &path)?;
    let output = run_version(&path).map_err(failed)?;
    if !plan::version_line_matches(&output, version) {
        return Err(failed(format!(
            "the downloaded belt reports {:?}, not belt {version}",
            output.trim_end()
        )));
    }
    Ok(Unpacked { _work: work, path })
}

fn sha256_file(path: &Path) -> std::io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut file, &mut hasher)?;
    Ok(hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Unpack the archive's one entry, `belt`, into the new file `dest`.
fn unpack(archive: &Path, dest: &Path) -> Result<(), ApiError> {
    let file = std::fs::File::open(archive).map_err(failed)?;
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(file));
    let mut count = 0;
    for (index, entry) in tar.entries().map_err(failed)?.enumerate() {
        let entry =
            entry.map_err(|e| refused(Refusal::BadArchive(format!("cannot be read: {e}"))))?;
        let header = entry.header();
        let kind = if header.entry_type().is_file() {
            EntryKind::Regular
        } else {
            EntryKind::Other
        };
        let size = header.size().map_err(failed)?;
        plan::entry(index, &entry.path_bytes(), kind, size).map_err(refused)?;
        let mut out = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(dest)
            .map_err(failed)?;
        let written =
            std::io::copy(&mut entry.take(plan::MAX_EXECUTABLE_BYTES), &mut out).map_err(failed)?;
        if written != size {
            return Err(refused(Refusal::BadArchive("ends inside belt".to_string())));
        }
        out.flush().map_err(failed)?;
        out.set_permissions(std::fs::Permissions::from_mode(0o755))
            .map_err(failed)?;
        out.sync_all().map_err(failed)?;
        count += 1;
    }
    if count == 0 {
        return Err(refused(Refusal::BadArchive("is empty".to_string())));
    }
    Ok(())
}

/// `<executable> --version`, within [`VERSION_DEADLINE`].
fn run_version(executable: &Path) -> anyhow::Result<String> {
    let mut child = Command::new(executable)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| anyhow::anyhow!("the downloaded belt does not run on this machine: {e}"))?;
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if started.elapsed() > VERSION_DEADLINE {
            let _ = child.kill();
            let _ = child.wait();
            anyhow::bail!("the downloaded belt did not print its version");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut output = String::new();
    if let Some(mut stdout) = child.stdout.take() {
        stdout.by_ref().take(4096).read_to_string(&mut output)?;
    }
    anyhow::ensure!(status.success(), "the downloaded belt failed: {status}");
    Ok(output)
}

fn no_terminal() -> ApiError {
    ApiError::new(
        ErrorCode::InvalidInput,
        "self-update: no terminal to confirm on; pass --yes to replace without asking",
    )
}

/// Ask on the terminal; without one, `--yes` is required.
fn ask(question: &str) -> Result<bool, ApiError> {
    use std::io::IsTerminal;
    if !std::io::stdin().is_terminal() {
        return Err(no_terminal());
    }
    eprint!("{question} [y/N] ");
    let _ = std::io::stderr().flush();
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer).map_err(failed)?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes" | "Yes" | "YES"))
}

/// The host this process runs on.
fn this_host<'a>(
    fetch: &'a dyn Fetch,
    confirm: &'a mut dyn FnMut(&str) -> Result<bool, ApiError>,
) -> Result<Host<'a>, ApiError> {
    let current = Version::parse(env!("CARGO_PKG_VERSION"))
        .ok_or_else(|| failed("this build has no release version"))?;
    let target = plan::target(std::env::consts::OS, std::env::consts::ARCH).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidInput,
            format!(
                "self-update: belt is not released for {} {}",
                std::env::consts::OS,
                std::env::consts::ARCH
            ),
        )
    })?;
    let executable = std::env::current_exe()
        .and_then(std::fs::canonicalize)
        .map_err(|e| failed(format!("cannot locate this executable: {e}")))?;
    Ok(Host {
        current,
        target,
        executable,
        fetch,
        confirm,
        now: SystemTime::now(),
    })
}

/// `belt self-update`; returns the exit code.
pub fn command(options: &Options, json: bool) -> i32 {
    use std::io::IsTerminal;
    // Say it before downloading anything rather than after.
    let unattended = !options.check && !options.yes && !std::io::stdin().is_terminal();
    let result = Curl::find(std::env::var_os("PATH").as_deref())
        .ok_or_else(|| failed("curl is required and was not found on PATH"))
        .and_then(|curl| {
            if unattended {
                Err(no_terminal())
            } else {
                Ok(curl)
            }
        })
        .and_then(|curl| {
            let mut confirm = ask;
            let mut host = this_host(&curl, &mut confirm)?;
            run(options, &mut host)
        });
    match result {
        Ok(report) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":report})
                );
            } else {
                println!("{}", describe(&report, options.check));
                if report.updated {
                    eprintln!(
                        "if this machine runs the belt resident, `belt upgrade` moves it to this build"
                    );
                }
            }
            crate::error::exit::SUCCESS
        }
        Err(error) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":error})
                );
            } else {
                eprintln!("error: {}", error.message);
            }
            error.code.exit_code()
        }
    }
}

fn describe(report: &Report, check: bool) -> String {
    let (current, release) = (report.current, report.release);
    match report.decision {
        Decision::Current => format!("belt {current} is the newest release"),
        Decision::Ahead => format!("belt {current} is newer than the newest release, {release}"),
        Decision::Install if report.updated => format!(
            "updated {} from belt {current} to belt {release}",
            report.executable.display()
        ),
        Decision::Install if check => {
            format!("belt {release} is available (this is {current}); run `belt self-update`")
        }
        Decision::Install => format!("belt {release} was not installed"),
    }
}

#[cfg(test)]
mod tests;
