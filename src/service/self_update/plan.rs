//! Pure decisions of `belt self-update`: versions, the release to take, the
//! archive of this machine, the published checksum and the archive's one
//! entry. Nothing here reads the network, files, the clock or the
//! environment.
//!
//! The release contract is the one `.github/workflows/belt-release.yml`
//! writes: `belt-v<VER>-<TARGET>.tar.gz` holding the executable `belt` alone,
//! and `<archive>.sha256` as `<hex>  <archive>`.

use serde::{Deserialize, Serialize};
use std::fmt;

/// The repository whose releases carry belt.
pub const REPOSITORY: &str = "t09tanaka/belt-ci";
/// The most a release archive may weigh.
pub const MAX_ARCHIVE_BYTES: u64 = 256 << 20;
/// The most the unpacked executable may weigh.
pub const MAX_EXECUTABLE_BYTES: u64 = 512 << 20;
/// The most a release listing or a checksum file may weigh.
pub const MAX_METADATA_BYTES: u64 = 8 << 20;

/// A belt release version, `MAJOR.MINOR.PATCH` (no pre-release).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    major: u64,
    minor: u64,
    patch: u64,
}

impl Version {
    /// `1.2.3` or `v1.2.3`.
    pub fn parse(text: &str) -> Option<Self> {
        Self::parse_bare(text.strip_prefix('v').unwrap_or(text))
    }

    /// A release tag: `v1.2.3` only. The workspace crates release under
    /// their own prefixes (`portool-v1.2.3`), which are not belt releases.
    pub fn parse_tag(tag: &str) -> Option<Self> {
        Self::parse_bare(tag.strip_prefix('v')?)
    }

    fn parse_bare(text: &str) -> Option<Self> {
        let mut parts = text.split('.');
        let mut number = || {
            let part = parts.next()?;
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            part.parse().ok()
        };
        let version = Version {
            major: number()?,
            minor: number()?,
            patch: number()?,
        };
        parts.next().is_none().then_some(version)
    }

    pub fn tag(&self) -> String {
        format!("v{self}")
    }

    /// The release archive of `target`.
    pub fn archive(&self, target: &str) -> String {
        format!("belt-{}-{target}.tar.gz", self.tag())
    }

    /// Where a file of this release is downloaded from. Built from the tag
    /// and the name, not taken from the listing.
    pub fn download_url(&self, name: &str) -> String {
        format!(
            "https://github.com/{REPOSITORY}/releases/download/{}/{name}",
            self.tag()
        )
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

impl Serialize for Version {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

/// The release target of `os` and `arch` (`std::env::consts`), if belt is
/// built for it.
pub fn target(os: &str, arch: &str) -> Option<&'static str> {
    match (os, arch) {
        ("macos", "aarch64") => Some("aarch64-apple-darwin"),
        ("macos", "x86_64") => Some("x86_64-apple-darwin"),
        ("linux", "aarch64") => Some("aarch64-unknown-linux-gnu"),
        ("linux", "x86_64") => Some("x86_64-unknown-linux-gnu"),
        _ => None,
    }
}

/// The API URL of the release listing (newest first).
pub fn releases_url() -> String {
    format!("https://api.github.com/repos/{REPOSITORY}/releases?per_page=100")
}

/// The API URL of the release of one version.
pub fn release_url(version: Version) -> String {
    format!(
        "https://api.github.com/repos/{REPOSITORY}/releases/tags/{}",
        version.tag()
    )
}

/// One release of the GitHub API, the fields read here.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Release {
    pub tag_name: String,
    #[serde(default)]
    pub draft: bool,
    #[serde(default)]
    pub prerelease: bool,
    #[serde(default)]
    pub assets: Vec<Asset>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Asset {
    pub name: String,
}

/// Why no update can be planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// The listing holds no published `vX.Y.Z` release.
    NoRelease,
    /// The release is not the version asked for, or not a published belt release.
    NotABeltRelease(String),
    /// The release does not carry the archive or its checksum for this target.
    MissingAsset { tag: String, name: String },
    /// The checksum file is not `<hex>  <archive>`.
    BadChecksumFile(String),
    /// The archive's digest is not the published one.
    ChecksumMismatch { expected: String, actual: String },
    /// The archive holds something besides one regular file `belt`.
    BadArchive(String),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refusal::NoRelease => write!(
                f,
                "no belt release (vX.Y.Z) with an archive for this machine was found in {REPOSITORY}"
            ),
            Refusal::NotABeltRelease(tag) => write!(f, "{tag} is not a published belt release"),
            Refusal::MissingAsset { tag, name } => write!(
                f,
                "release {tag} has no {name} (it may still be building; --version picks another release)"
            ),
            Refusal::BadChecksumFile(why) => write!(f, "the checksum file {why}"),
            Refusal::ChecksumMismatch { expected, actual } => write!(
                f,
                "checksum mismatch: the release says {expected}, the download is {actual}"
            ),
            Refusal::BadArchive(why) => write!(f, "the release archive {why}"),
        }
    }
}

fn published(release: &Release) -> Option<Version> {
    if release.draft || release.prerelease {
        return None;
    }
    Version::parse_tag(&release.tag_name)
}

/// The newest published belt release of a listing that carries the archive
/// of `target` and its checksum: a release whose archives are still being
/// built is not offered yet.
pub fn newest<'a>(
    releases: &'a [Release],
    target: &str,
) -> Result<(Version, &'a Release), Refusal> {
    releases
        .iter()
        .filter_map(|r| Some((published(r)?, r)))
        .filter(|(version, r)| assets(r, *version, target).is_ok())
        .max_by_key(|(version, _)| *version)
        .ok_or(Refusal::NoRelease)
}

/// The release asked for by version: it must be that published release.
pub fn exact(release: &Release, wanted: Version) -> Result<Version, Refusal> {
    match published(release) {
        Some(version) if version == wanted => Ok(version),
        _ => Err(Refusal::NotABeltRelease(release.tag_name.clone())),
    }
}

/// The archive of `target` and its checksum file, both carried by the release.
pub fn assets(release: &Release, version: Version, target: &str) -> Result<Files, Refusal> {
    let files = files(version, target);
    for name in [files.archive.clone(), format!("{}.sha256", files.archive)] {
        if !release.assets.iter().any(|a| a.name == name) {
            return Err(Refusal::MissingAsset {
                tag: release.tag_name.clone(),
                name,
            });
        }
    }
    Ok(files)
}

/// The archive of `target` in the release of `version` and its checksum
/// file, by the names the release workflow gives them. A missing one is
/// found when it is downloaded.
pub fn files(version: Version, target: &str) -> Files {
    let archive = version.archive(target);
    Files {
        archive_url: version.download_url(&archive),
        checksum_url: version.download_url(&format!("{archive}.sha256")),
        archive,
    }
}

/// The files to download for one target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Files {
    pub archive: String,
    pub archive_url: String,
    pub checksum_url: String,
}

/// What `self-update` does from `current` given the release found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    /// Already this version: nothing to do.
    Current,
    /// The newest release is older than this build: nothing to do.
    Ahead,
    /// Install the release.
    Install,
}

/// `explicit` is whether the version was asked for: an explicit version is
/// installed even when it is older; the newest release only when newer.
pub fn decide(current: Version, release: Version, explicit: bool) -> Decision {
    match release.cmp(&current) {
        std::cmp::Ordering::Equal => Decision::Current,
        std::cmp::Ordering::Greater => Decision::Install,
        std::cmp::Ordering::Less if explicit => Decision::Install,
        std::cmp::Ordering::Less => Decision::Ahead,
    }
}

/// The lowercase digest a `.sha256` file gives for `archive`: one line,
/// `<hex>  <name>`, `<hex> *<name>` or `<hex>` alone.
pub fn parse_checksum(text: &str, archive: &str) -> Result<String, Refusal> {
    let bad = |why: &str| Refusal::BadChecksumFile(why.to_string());
    let mut lines = text.lines().filter(|l| !l.trim().is_empty());
    let line = lines.next().ok_or_else(|| bad("is empty"))?;
    if lines.next().is_some() {
        return Err(bad("has more than one line"));
    }
    let mut fields = line.split_whitespace();
    let digest = fields.next().unwrap_or_default();
    if let Some(name) = fields.next() {
        if name.strip_prefix('*').unwrap_or(name) != archive {
            return Err(bad(&format!("is for {name}, not {archive}")));
        }
    }
    if fields.next().is_some() {
        return Err(bad("is not '<sha256>  <name>'"));
    }
    if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad("does not hold a SHA-256 digest"));
    }
    Ok(digest.to_ascii_lowercase())
}

/// The archive's digest against the published one.
pub fn verify(expected: &str, actual: &str) -> Result<(), Refusal> {
    if expected.eq_ignore_ascii_case(actual) {
        Ok(())
    } else {
        Err(Refusal::ChecksumMismatch {
            expected: expected.to_string(),
            actual: actual.to_string(),
        })
    }
}

/// The kind of one archive entry, as the tar header gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    Regular,
    Other,
}

/// Accept the entries of an archive one by one: the first must be the
/// regular file `belt` at the root, and nothing may follow it. A path with
/// a directory, `.`, `..` or a leading `/`, a link and a second entry are all
/// refused.
pub fn entry(index: usize, path: &[u8], kind: EntryKind, size: u64) -> Result<(), Refusal> {
    let bad = |why: String| Err(Refusal::BadArchive(why));
    if index > 0 {
        return bad("holds more than the belt executable".to_string());
    }
    if path != b"belt" {
        return bad(format!(
            "holds {}, not belt",
            String::from_utf8_lossy(path).escape_debug()
        ));
    }
    if kind != EntryKind::Regular {
        return bad("holds belt as something other than a regular file".to_string());
    }
    if size > MAX_EXECUTABLE_BYTES {
        return bad(format!("holds a belt of {size} bytes"));
    }
    Ok(())
}

/// What `belt --version` of the downloaded executable must print.
pub fn version_line_matches(output: &str, version: Version) -> bool {
    output.trim_end() == format!("belt {version}")
}

/// The package manager that owns an executable at `path`, whose upgrade
/// path to use instead of replacing the file under it.
pub fn managed_by(path: &str) -> Option<&'static str> {
    if path.contains("/Cellar/") || path.starts_with("/home/linuxbrew/") {
        Some("Homebrew (brew upgrade belt)")
    } else if path.starts_with("/nix/store/") {
        Some("Nix")
    } else {
        None
    }
}

/// The name prefix of an update's work directory in the install directory
/// (an owned temporary directory: swept once its owner is gone).
pub const WORK_PREFIX: &str = ".belt-self-update-";

#[cfg(test)]
mod tests {
    use super::*;

    fn v(text: &str) -> Version {
        Version::parse(text).unwrap()
    }

    fn release(tag: &str, assets: &[&str]) -> Release {
        Release {
            tag_name: tag.to_string(),
            draft: false,
            prerelease: false,
            assets: assets
                .iter()
                .map(|name| Asset {
                    name: name.to_string(),
                })
                .collect(),
        }
    }

    #[test]
    fn versions_parse_strictly() {
        assert_eq!(v("1.2.3"), v("v1.2.3"));
        assert_eq!(v("0.10.0").to_string(), "0.10.0");
        assert_eq!(v("0.6.0").tag(), "v0.6.0");
        for bad in [
            "",
            "v",
            "1",
            "1.2",
            "1.2.3.4",
            "1.2.x",
            "1..3",
            "-1.2.3",
            "+1.2.3",
            "1.2.3-rc.1",
            "vv1.2.3",
            " 1.2.3",
            "99999999999999999999.0.0",
        ] {
            assert_eq!(Version::parse(bad), None);
        }
        assert_eq!(Version::parse_tag("v1.2.3"), Some(v("1.2.3")));
        assert_eq!(Version::parse_tag("1.2.3"), None);
        assert_eq!(Version::parse_tag("portool-v1.2.3"), None);
    }

    #[test]
    fn versions_order_numerically() {
        assert!(v("0.10.0") > v("0.9.9"));
        assert!(v("1.0.0") > v("0.99.99"));
        assert!(v("0.6.1") > v("0.6.0"));
        assert!(v("0.7.0") > v("0.6.9"));
        assert_eq!(
            serde_json::to_value(v("0.6.1")).unwrap(),
            serde_json::json!("0.6.1")
        );
    }

    #[test]
    fn names_and_urls_follow_the_release_workflow() {
        let version = v("0.6.1");
        assert_eq!(
            version.archive("aarch64-apple-darwin"),
            "belt-v0.6.1-aarch64-apple-darwin.tar.gz"
        );
        assert_eq!(
            version.download_url("x"),
            "https://github.com/t09tanaka/belt-ci/releases/download/v0.6.1/x"
        );
        assert_eq!(
            releases_url(),
            "https://api.github.com/repos/t09tanaka/belt-ci/releases?per_page=100"
        );
        assert_eq!(
            release_url(version),
            "https://api.github.com/repos/t09tanaka/belt-ci/releases/tags/v0.6.1"
        );
        // The archive of a target and its checksum, by name alone.
        assert_eq!(
            files(version, "x86_64-unknown-linux-gnu"),
            Files {
                archive: "belt-v0.6.1-x86_64-unknown-linux-gnu.tar.gz".into(),
                archive_url: "https://github.com/t09tanaka/belt-ci/releases/download/v0.6.1/belt-v0.6.1-x86_64-unknown-linux-gnu.tar.gz".into(),
                checksum_url: "https://github.com/t09tanaka/belt-ci/releases/download/v0.6.1/belt-v0.6.1-x86_64-unknown-linux-gnu.tar.gz.sha256".into(),
            }
        );
    }

    #[test]
    fn each_built_machine_has_a_target() {
        assert_eq!(target("macos", "aarch64"), Some("aarch64-apple-darwin"));
        assert_eq!(target("macos", "x86_64"), Some("x86_64-apple-darwin"));
        assert_eq!(
            target("linux", "aarch64"),
            Some("aarch64-unknown-linux-gnu")
        );
        assert_eq!(target("linux", "x86_64"), Some("x86_64-unknown-linux-gnu"));
        assert_eq!(target("windows", "x86_64"), None);
        assert_eq!(target("linux", "riscv64"), None);
        assert_eq!(target("macos", "arm"), None);
    }

    #[test]
    fn the_newest_published_belt_release_with_this_archive_is_taken() {
        let target = "aarch64-apple-darwin";
        let built = |tag: &str| {
            let version = Version::parse_tag(tag).unwrap();
            let archive = version.archive(target);
            release(tag, &[&archive, &format!("{archive}.sha256")])
        };
        let mut draft = built("v9.0.0");
        draft.draft = true;
        let mut pre = built("v8.0.0");
        pre.prerelease = true;
        let listing = vec![
            release("portool-v99.0.0", &[]),
            built("v0.9.0"),
            draft,
            pre,
            built("v0.10.0"),
            // Still building: no archive of this target yet.
            release("v0.11.0", &["belt-v0.11.0-x86_64-apple-darwin.tar.gz"]),
            release("v0.10.0-rc.1", &[]),
        ];
        let (version, found) = newest(&listing, target).unwrap();
        assert_eq!(version, v("0.10.0"));
        assert_eq!(found.tag_name, "v0.10.0");
        assert_eq!(
            newest(&listing, "x86_64-apple-darwin"),
            Err(Refusal::NoRelease)
        );
        assert_eq!(newest(&listing[..1], target), Err(Refusal::NoRelease));
        assert_eq!(newest(&[], target), Err(Refusal::NoRelease));
    }

    #[test]
    fn an_exact_release_must_be_that_published_version() {
        assert_eq!(exact(&release("v0.6.1", &[]), v("0.6.1")), Ok(v("0.6.1")));
        assert_eq!(
            exact(&release("v0.6.2", &[]), v("0.6.1")),
            Err(Refusal::NotABeltRelease("v0.6.2".into()))
        );
        let mut pre = release("v0.6.1", &[]);
        pre.prerelease = true;
        assert_eq!(
            exact(&pre, v("0.6.1")),
            Err(Refusal::NotABeltRelease("v0.6.1".into()))
        );
    }

    #[test]
    fn both_files_of_the_target_must_be_in_the_release() {
        let target = "x86_64-unknown-linux-gnu";
        let archive = "belt-v0.6.1-x86_64-unknown-linux-gnu.tar.gz";
        let sums = "belt-v0.6.1-x86_64-unknown-linux-gnu.tar.gz.sha256";
        let files = assets(&release("v0.6.1", &[archive, sums]), v("0.6.1"), target).unwrap();
        assert_eq!(files.archive, archive);
        assert_eq!(
            files.archive_url,
            format!("https://github.com/t09tanaka/belt-ci/releases/download/v0.6.1/{archive}")
        );
        assert_eq!(
            files.checksum_url,
            format!("https://github.com/t09tanaka/belt-ci/releases/download/v0.6.1/{sums}")
        );
        assert_eq!(
            assets(&release("v0.6.1", &[sums]), v("0.6.1"), target),
            Err(Refusal::MissingAsset {
                tag: "v0.6.1".into(),
                name: archive.into()
            })
        );
        assert_eq!(
            assets(&release("v0.6.1", &[archive]), v("0.6.1"), target),
            Err(Refusal::MissingAsset {
                tag: "v0.6.1".into(),
                name: sums.into()
            })
        );
    }

    #[test]
    fn bounds_are_pinned() {
        assert_eq!(MAX_ARCHIVE_BYTES, 268_435_456);
        assert_eq!(MAX_EXECUTABLE_BYTES, 536_870_912);
        assert_eq!(MAX_METADATA_BYTES, 8_388_608);
    }

    #[test]
    fn decisions() {
        let (old, cur, new) = (v("0.5.0"), v("0.6.0"), v("0.7.0"));
        assert_eq!(decide(cur, cur, false), Decision::Current);
        assert_eq!(decide(cur, cur, true), Decision::Current);
        assert_eq!(decide(cur, new, false), Decision::Install);
        assert_eq!(decide(cur, new, true), Decision::Install);
        assert_eq!(decide(cur, old, false), Decision::Ahead);
        assert_eq!(decide(cur, old, true), Decision::Install);
        assert_eq!(
            serde_json::to_value(Decision::Install).unwrap(),
            serde_json::json!("install")
        );
    }

    #[test]
    fn checksum_files() {
        let archive = "belt-v0.6.1-aarch64-apple-darwin.tar.gz";
        let hex = "ab".repeat(32);
        let upper = hex.to_ascii_uppercase();
        for text in [
            format!("{hex}  {archive}\n"),
            format!("{hex} *{archive}"),
            format!("{upper}\n"),
            format!("\n{hex}  {archive}\n\n"),
        ] {
            assert_eq!(parse_checksum(&text, archive), Ok(hex.clone()));
        }
        let refused = |text: &str| parse_checksum(text, archive).unwrap_err();
        assert_eq!(refused(""), Refusal::BadChecksumFile("is empty".into()));
        assert_eq!(
            refused(&format!("{hex}\n{hex}\n")),
            Refusal::BadChecksumFile("has more than one line".into())
        );
        assert_eq!(
            refused(&format!("{hex}  other.tar.gz")),
            Refusal::BadChecksumFile(format!("is for other.tar.gz, not {archive}"))
        );
        assert_eq!(
            refused(&format!("{hex}  {archive} extra")),
            Refusal::BadChecksumFile("is not '<sha256>  <name>'".into())
        );
        assert_eq!(
            refused(&hex[1..]),
            Refusal::BadChecksumFile("does not hold a SHA-256 digest".into())
        );
        assert_eq!(
            refused(&format!("{hex}0")),
            Refusal::BadChecksumFile("does not hold a SHA-256 digest".into())
        );
        assert_eq!(
            refused(&format!("{}g", &hex[1..])),
            Refusal::BadChecksumFile("does not hold a SHA-256 digest".into())
        );
    }

    #[test]
    fn digests_must_match() {
        let hex = "ab".repeat(32);
        assert_eq!(verify(&hex, &hex.to_ascii_uppercase()), Ok(()));
        let other = "cd".repeat(32);
        assert_eq!(
            verify(&hex, &other),
            Err(Refusal::ChecksumMismatch {
                expected: hex.clone(),
                actual: other.clone()
            })
        );
    }

    #[test]
    fn only_one_regular_belt_at_the_root_is_accepted() {
        assert_eq!(entry(0, b"belt", EntryKind::Regular, 10), Ok(()));
        assert_eq!(
            entry(0, b"belt", EntryKind::Regular, MAX_EXECUTABLE_BYTES),
            Ok(())
        );
        let refused = |index, path: &[u8], kind, size| entry(index, path, kind, size).unwrap_err();
        assert_eq!(
            refused(1, b"belt", EntryKind::Regular, 1),
            Refusal::BadArchive("holds more than the belt executable".into())
        );
        for path in [
            &b"./belt"[..],
            b"/belt",
            b"../belt",
            b"bin/belt",
            b"belt/",
            b"Belt",
        ] {
            assert_eq!(
                refused(0, path, EntryKind::Regular, 1),
                Refusal::BadArchive(
                    (format!("holds {}, not belt", String::from_utf8_lossy(path))).to_string()
                )
            );
        }
        assert_eq!(
            refused(0, b"\x1b[2J", EntryKind::Regular, 1),
            Refusal::BadArchive("holds \\u{1b}[2J, not belt".into())
        );
        assert_eq!(
            refused(0, b"belt", EntryKind::Other, 1),
            Refusal::BadArchive("holds belt as something other than a regular file".into())
        );
        assert_eq!(
            refused(0, b"belt", EntryKind::Regular, MAX_EXECUTABLE_BYTES + 1),
            Refusal::BadArchive(format!(
                "holds a belt of {} bytes",
                MAX_EXECUTABLE_BYTES + 1
            ))
        );
    }

    #[test]
    fn the_downloaded_belt_must_say_its_version() {
        assert!(version_line_matches("belt 0.6.1\n", v("0.6.1")));
        assert!(version_line_matches("belt 0.6.1", v("0.6.1")));
        assert!(!version_line_matches("belt 0.6.10\n", v("0.6.1")));
        assert!(!version_line_matches("portool 0.6.1\n", v("0.6.1")));
        assert!(!version_line_matches(" belt 0.6.1\n", v("0.6.1")));
    }

    #[test]
    fn package_managed_installs_are_named() {
        assert_eq!(
            managed_by("/opt/homebrew/Cellar/belt/0.6.0/bin/belt"),
            Some("Homebrew (brew upgrade belt)")
        );
        assert_eq!(
            managed_by("/home/linuxbrew/.linuxbrew/bin/belt"),
            Some("Homebrew (brew upgrade belt)")
        );
        assert_eq!(managed_by("/nix/store/abc-belt/bin/belt"), Some("Nix"));
        assert_eq!(managed_by("/home/me/.local/bin/belt"), None);
        assert_eq!(managed_by("/x/nix/store/belt"), None);
        assert_eq!(managed_by("/x/home/linuxbrew/belt"), None);
    }

    #[test]
    fn refusals_say_what_to_do() {
        let cases = [
            (
                Refusal::NoRelease,
                "no belt release (vX.Y.Z) with an archive for this machine was found in t09tanaka/belt-ci",
            ),
            (
                Refusal::NotABeltRelease("v1.0.0".into()),
                "v1.0.0 is not a published belt release",
            ),
            (
                Refusal::MissingAsset {
                    tag: "v1.0.0".into(),
                    name: "a.tar.gz".into(),
                },
                "release v1.0.0 has no a.tar.gz (it may still be building; --version picks another release)",
            ),
            (
                Refusal::BadChecksumFile("is empty".into()),
                "the checksum file is empty",
            ),
            (
                Refusal::ChecksumMismatch {
                    expected: "a".into(),
                    actual: "b".into(),
                },
                "checksum mismatch: the release says a, the download is b",
            ),
            (
                Refusal::BadArchive("holds x, not belt".into()),
                "the release archive holds x, not belt",
            ),
        ];
        for (refusal, text) in cases {
            assert_eq!(refusal.to_string(), text);
        }
    }

    #[test]
    fn listings_parse_from_the_api_shape() {
        let listing: Vec<Release> = serde_json::from_str(
            r#"[{"tag_name":"v0.6.1","draft":false,"prerelease":false,"assets":[{"name":"a","size":1}],"body":"x"},
                {"tag_name":"v0.6.0"}]"#,
        )
        .unwrap();
        assert_eq!(listing[0], release("v0.6.1", &["a"]));
        assert_eq!(listing[1], release("v0.6.0", &[]));
    }
}
