//! The whole update against a fake release server: local archives, no network.
use super::*;
use std::cell::RefCell;
use std::collections::BTreeMap;

const TARGET: &str = "x86_64-unknown-linux-gnu";

fn v(text: &str) -> Version {
    Version::parse(text).unwrap()
}

/// Serves URLs from memory and records each request.
#[derive(Default)]
struct Server {
    bodies: BTreeMap<String, Vec<u8>>,
    asked: RefCell<Vec<String>>,
}

impl Server {
    fn body(&self, url: &str, max: u64) -> anyhow::Result<Vec<u8>> {
        self.asked.borrow_mut().push(url.to_string());
        let body = self
            .bodies
            .get(url)
            .ok_or_else(|| anyhow::anyhow!("404 for {url}"))?;
        anyhow::ensure!(body.len() as u64 <= max, "too large");
        Ok(body.clone())
    }

    fn asked(&self) -> Vec<String> {
        self.asked.borrow().clone()
    }

    /// A published release `tag` with this target's archive and checksum.
    fn publish(&mut self, tag: &str, archive: Vec<u8>, sums: Option<String>) {
        let version = Version::parse_tag(tag).unwrap();
        let name = version.archive(TARGET);
        let sums = sums.unwrap_or_else(|| format!("{}  {name}\n", hex(&archive)));
        self.bodies
            .insert(version.download_url(&format!("{name}.sha256")), sums.into());
        self.bodies.insert(version.download_url(&name), archive);
        let release = serde_json::json!({
            "tag_name": tag,
            "assets": [{"name": name}, {"name": format!("{name}.sha256")}],
        });
        self.bodies
            .insert(plan::release_url(version), release.to_string().into_bytes());
        let mut listing: Vec<serde_json::Value> = self
            .bodies
            .get(&plan::releases_url())
            .map(|b| serde_json::from_slice(b).unwrap())
            .unwrap_or_default();
        listing.push(release);
        self.bodies
            .insert(plan::releases_url(), serde_json::to_vec(&listing).unwrap());
    }
}

impl Fetch for Server {
    fn text(&self, url: &str, max: u64) -> anyhow::Result<String> {
        Ok(String::from_utf8(self.body(url, max)?)?)
    }
    fn file(&self, url: &str, dest: &Path, max: u64) -> anyhow::Result<()> {
        let body = self.body(url, max)?;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dest)?;
        file.write_all(&body)?;
        Ok(())
    }
}

fn hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn program(version: &str) -> Vec<u8> {
    format!("#!/bin/sh\necho 'belt {version}'\n").into_bytes()
}

enum Member<'a> {
    File(&'a str, Vec<u8>),
    Link(&'a str, &'a str),
}

fn archive(members: Vec<Member<'_>>) -> Vec<u8> {
    let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut tar = tar::Builder::new(gz);
    for member in members {
        let mut header = tar::Header::new_gnu();
        match member {
            Member::File(name, data) => {
                header.set_entry_type(tar::EntryType::Regular);
                header.set_size(data.len() as u64);
                header.set_mode(0o644);
                // Set the name bytes directly: `set_path` refuses `..`.
                header.as_old_mut().name[..name.len()].copy_from_slice(name.as_bytes());
                header.set_cksum();
                tar.append(&header, &data[..]).unwrap();
            }
            Member::Link(name, to) => {
                header.set_entry_type(tar::EntryType::Symlink);
                header.set_size(0);
                header.as_old_mut().name[..name.len()].copy_from_slice(name.as_bytes());
                header.set_link_name(to).unwrap();
                header.set_cksum();
                tar.append(&header, std::io::empty()).unwrap();
            }
        }
    }
    tar.into_inner().unwrap().finish().unwrap()
}

fn good(version: &str) -> Vec<u8> {
    archive(vec![Member::File("belt", program(version))])
}

struct Machine {
    _dir: tempfile::TempDir,
    executable: PathBuf,
}

impl Machine {
    fn new() -> Self {
        Self::at(&["bin"])
    }

    fn at(parts: &[&str]) -> Self {
        let dir = crate::test_tmp::tempdir().unwrap();
        let mut bin = std::fs::canonicalize(dir.path()).unwrap();
        for part in parts {
            bin.push(part);
        }
        std::fs::create_dir_all(&bin).unwrap();
        let executable = bin.join("belt");
        std::fs::write(&executable, "old").unwrap();
        Machine {
            _dir: dir,
            executable,
        }
    }

    fn bin(&self) -> &Path {
        self.executable.parent().unwrap()
    }

    fn contents(&self) -> Vec<u8> {
        std::fs::read(&self.executable).unwrap()
    }

    /// Everything in the install directory besides belt.
    fn leftovers(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.bin())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != "belt")
            .collect();
        names.sort();
        names
    }

    fn update(&self, server: &Server, options: &Options) -> Result<Report, ApiError> {
        self.update_answering(server, options, true)
    }

    fn update_answering(
        &self,
        server: &Server,
        options: &Options,
        answer: bool,
    ) -> Result<Report, ApiError> {
        let mut confirm = move |_: &str| Ok(answer);
        let mut host = Host {
            current: v("0.6.0"),
            target: TARGET,
            executable: self.executable.clone(),
            fetch: server,
            confirm: &mut confirm,
        };
        run(options, &mut host)
    }
}

fn yes() -> Options {
    Options {
        yes: true,
        ..Options::default()
    }
}

fn explicit(version: &str) -> Options {
    Options {
        version: Some(version.into()),
        yes: true,
        ..Options::default()
    }
}

#[test]
fn installs_the_newest_release_over_this_executable() {
    let machine = Machine::new();
    let mut server = Server::default();
    server.publish("v0.6.1", good("0.6.1"), None);
    server.publish("v0.7.0", good("0.7.0"), None);
    let report = machine.update(&server, &yes()).unwrap();
    assert!(report.updated);
    assert_eq!(report.release, v("0.7.0"));
    assert_eq!(report.decision, Decision::Install);
    assert_eq!(report.then, Some("belt upgrade"));
    assert_eq!(machine.contents(), program("0.7.0"));
    let mode = std::fs::metadata(&machine.executable)
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o755);
    assert_eq!(machine.leftovers(), Vec::<String>::new());
    assert_eq!(
        describe(&report, false),
        format!(
            "updated {} from belt 0.6.0 to belt 0.7.0",
            machine.executable.display()
        )
    );
}

#[test]
fn check_downloads_nothing() {
    let machine = Machine::new();
    let mut server = Server::default();
    server.publish("v0.7.0", good("0.7.0"), None);
    let options = Options {
        check: true,
        ..Options::default()
    };
    let report = machine.update_answering(&server, &options, false).unwrap();
    assert!(!report.updated);
    assert_eq!(report.decision, Decision::Install);
    assert_eq!(server.asked(), vec![plan::releases_url()]);
    assert_eq!(machine.contents(), b"old");
    assert_eq!(
        describe(&report, true),
        "belt 0.7.0 is available (this is 0.6.0); run `belt self-update`"
    );
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["release"], "0.7.0");
    assert_eq!(json["decision"], "install");
    assert!(json.get("then").is_none());
}

#[test]
fn the_newest_release_or_an_older_one_changes_nothing() {
    let machine = Machine::new();
    for (tag, decision, text) in [
        (
            "v0.6.0",
            Decision::Current,
            "belt 0.6.0 is the newest release",
        ),
        (
            "v0.5.9",
            Decision::Ahead,
            "belt 0.6.0 is newer than the newest release, 0.5.9",
        ),
    ] {
        let mut server = Server::default();
        server.publish(tag, good(&tag[1..]), None);
        let report = machine.update(&server, &yes()).unwrap();
        assert_eq!(report.decision, decision);
        assert!(!report.updated);
        assert_eq!(describe(&report, false), text);
        assert_eq!(server.asked().len(), 1);
        assert_eq!(machine.contents(), b"old");
    }
}

#[test]
fn an_explicit_version_may_go_back() {
    let machine = Machine::new();
    let mut server = Server::default();
    server.publish("v0.5.0", good("0.5.0"), None);
    server.publish("v0.7.0", good("0.7.0"), None);
    let report = machine.update(&server, &explicit("v0.5.0")).unwrap();
    assert!(report.updated);
    assert_eq!(machine.contents(), program("0.5.0"));
    assert_eq!(server.asked()[0], plan::release_url(v("0.5.0")));
    assert!(!server.asked().contains(&plan::releases_url()));
}

#[test]
fn a_malformed_version_is_refused_before_any_download() {
    let machine = Machine::new();
    let server = Server::default();
    let error = machine.update(&server, &explicit("latest")).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidInput);
    assert!(server.asked().is_empty());
}

#[test]
fn a_tampered_archive_changes_nothing() {
    let machine = Machine::new();
    let mut server = Server::default();
    let name = v("0.7.0").archive(TARGET);
    let sums = format!("{}  {name}\n", hex(&good("0.7.0")));
    server.publish("v0.7.0", good("6.6.6"), Some(sums));
    let error = machine.update(&server, &yes()).unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(
        error.message.contains("checksum mismatch"),
        "{}",
        error.message
    );
    assert!(error.message.ends_with("nothing was changed"));
    assert_eq!(machine.contents(), b"old");
    assert_eq!(machine.leftovers(), Vec::<String>::new());
}

#[test]
fn a_checksum_file_for_another_archive_is_refused() {
    let machine = Machine::new();
    let mut server = Server::default();
    let archive = good("0.7.0");
    let sums = format!(
        "{}  belt-v0.7.0-aarch64-apple-darwin.tar.gz\n",
        hex(&archive)
    );
    server.publish("v0.7.0", archive, Some(sums));
    let error = machine.update(&server, &yes()).unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(
        error.message.contains("is for belt-v0.7.0-aarch64"),
        "{}",
        error.message
    );
    assert_eq!(machine.contents(), b"old");
}

#[test]
fn archives_with_anything_but_one_belt_are_refused() {
    let cases = [
        vec![
            Member::File("belt", program("0.7.0")),
            Member::File("../escape", b"x".to_vec()),
        ],
        vec![Member::File("../belt", program("0.7.0"))],
        vec![Member::File("./belt", program("0.7.0"))],
        vec![Member::File("bin/belt", program("0.7.0"))],
        vec![Member::Link("belt", "/bin/sh")],
        vec![],
    ];
    for members in cases {
        let machine = Machine::new();
        let mut server = Server::default();
        server.publish("v0.7.0", archive(members), None);
        let error = machine.update(&server, &yes()).unwrap_err();
        assert_eq!(error.code, ErrorCode::Conflict, "{}", error.message);
        assert!(
            error.message.contains("the release archive"),
            "{}",
            error.message
        );
        assert_eq!(machine.contents(), b"old");
        assert_eq!(machine.leftovers(), Vec::<String>::new());
        assert!(!machine.bin().join("../escape").exists());
    }
}

#[test]
fn a_belt_that_reports_another_version_is_refused() {
    let machine = Machine::new();
    let mut server = Server::default();
    server.publish("v0.7.0", good("0.6.9"), None);
    let error = machine.update(&server, &yes()).unwrap_err();
    assert_eq!(error.code, ErrorCode::CommandFailed);
    assert!(
        error
            .message
            .contains("reports \"belt 0.6.9\", not belt 0.7.0"),
        "{}",
        error.message
    );
    assert_eq!(machine.contents(), b"old");
    assert_eq!(machine.leftovers(), Vec::<String>::new());
}

#[test]
fn a_release_still_being_built_is_not_offered() {
    let machine = Machine::new();
    let mut server = Server::default();
    server.publish("v0.6.0", good("0.6.0"), None);
    // The newest release has no archive of this target yet.
    let mut listing: Vec<serde_json::Value> =
        serde_json::from_slice(&server.bodies[&plan::releases_url()]).unwrap();
    listing.push(serde_json::json!({"tag_name": "v0.7.0", "assets": []}));
    server
        .bodies
        .insert(plan::releases_url(), serde_json::to_vec(&listing).unwrap());
    server.bodies.insert(
        plan::release_url(v("0.7.0")),
        br#"{"tag_name":"v0.7.0","assets":[]}"#.to_vec(),
    );
    let check = Options {
        check: true,
        ..Options::default()
    };
    let report = machine.update(&server, &check).unwrap();
    assert_eq!(report.decision, Decision::Current);
    assert_eq!(report.release, v("0.6.0"));
    // Asked for by version, it says what is missing.
    let error = machine.update(&server, &explicit("0.7.0")).unwrap_err();
    assert_eq!(error.code, ErrorCode::NotFound);
    assert!(error
        .message
        .contains("release v0.7.0 has no belt-v0.7.0-x86_64"));
    assert_eq!(machine.contents(), b"old");
}

#[test]
fn unreachable_or_unreadable_listings_fail_plainly() {
    let machine = Machine::new();
    let error = machine.update(&Server::default(), &yes()).unwrap_err();
    assert_eq!(error.code, ErrorCode::CommandFailed);
    let mut server = Server::default();
    server
        .bodies
        .insert(plan::releases_url(), b"<html>".to_vec());
    assert_eq!(
        machine.update(&server, &yes()).unwrap_err().code,
        ErrorCode::CommandFailed
    );
    server.bodies.insert(plan::releases_url(), b"[]".to_vec());
    assert_eq!(
        machine.update(&server, &yes()).unwrap_err().code,
        ErrorCode::NotFound
    );
    let mut server = Server::default();
    server.bodies.insert(
        plan::release_url(v("0.7.0")),
        br#"{"tag_name":"v0.7.1"}"#.to_vec(),
    );
    assert_eq!(
        machine
            .update(&server, &explicit("0.7.0"))
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
}

#[test]
fn not_confirmed_changes_nothing() {
    let machine = Machine::new();
    let mut server = Server::default();
    server.publish("v0.7.0", good("0.7.0"), None);
    let options = Options::default();
    let error = machine
        .update_answering(&server, &options, false)
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidInput);
    assert_eq!(server.asked(), vec![plan::releases_url()]);
    assert_eq!(machine.contents(), b"old");
    machine.update_answering(&server, &options, true).unwrap();
    assert_eq!(machine.contents(), program("0.7.0"));
}

#[test]
fn package_managed_executables_are_left_to_their_manager() {
    let machine = Machine::at(&["Cellar", "belt", "0.6.0", "bin"]);
    let mut server = Server::default();
    server.publish("v0.7.0", good("0.7.0"), None);
    let error = machine.update(&server, &yes()).unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(
        error.message.contains("brew upgrade belt"),
        "{}",
        error.message
    );
    assert_eq!(machine.contents(), b"old");
}

#[test]
fn a_directory_every_user_may_write_is_refused() {
    let machine = Machine::new();
    let mut server = Server::default();
    server.publish("v0.7.0", good("0.7.0"), None);
    std::fs::set_permissions(machine.bin(), std::fs::Permissions::from_mode(0o777)).unwrap();
    let error = machine.update(&server, &yes()).unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("writable by every user"));
    assert_eq!(machine.contents(), b"old");
    // With the sticky bit, others cannot remove or rename this user's files.
    std::fs::set_permissions(machine.bin(), std::fs::Permissions::from_mode(0o1777)).unwrap();
    machine.update(&server, &yes()).unwrap();
    assert_eq!(machine.contents(), program("0.7.0"));
}

#[test]
fn work_directories_are_owned_and_only_proven_leftovers_are_swept() {
    let machine = Machine::new();
    // Without an owner record nothing proves it abandoned: it stays.
    let unknown = machine.bin().join(".belt-self-update-unknown");
    std::fs::create_dir(&unknown).unwrap();
    // A work directory of this live process stays too.
    let live =
        crate::platform::owned_temp::OwnedTemp::new_in(machine.bin(), plan::WORK_PREFIX).unwrap();
    let mut server = Server::default();
    server.publish("v0.7.0", good("0.7.0"), None);
    machine.update(&server, &yes()).unwrap();
    let live_name = live
        .outer()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let mut expected = vec![".belt-self-update-unknown".to_string(), live_name];
    expected.sort();
    assert_eq!(machine.leftovers(), expected);
    drop(live);
    assert_eq!(
        machine.leftovers(),
        vec![".belt-self-update-unknown".to_string()]
    );
}

#[test]
fn curl_is_taken_from_absolute_path_entries_only() {
    let dir = crate::test_tmp::tempdir().unwrap();
    let bin = dir.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let curl = bin.join("curl");
    std::fs::write(&curl, "#!/bin/sh\n").unwrap();
    assert!(
        Curl::find(Some(bin.as_os_str())).is_none(),
        "not executable"
    );
    std::fs::set_permissions(&curl, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(Curl::find(Some(bin.as_os_str())).unwrap().program, curl);
    assert!(Curl::find(Some(OsStr::new("bin"))).is_none());
    assert!(Curl::find(None).is_none());
}

#[test]
fn curl_is_asked_for_https_only_with_bounds() {
    let curl = Curl {
        program: PathBuf::from("/usr/bin/curl"),
    };
    let args = |url: &str| -> Vec<String> {
        curl.command(url, 42)
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    };
    let download = args("https://github.com/x");
    for pair in [
        ["--proto", "=https"],
        ["--proto-redir", "=https"],
        ["--max-filesize", "42"],
        ["--max-time", "600"],
    ] {
        assert!(download.windows(2).any(|w| w == pair), "{pair:?}");
    }
    assert!(download.contains(&"--fail".to_string()));
    assert!(!download.iter().any(|a| a.starts_with("Accept:")));
    let api = args("https://api.github.com/repos/x");
    assert!(api.contains(&"Accept: application/vnd.github+json".to_string()));
}
