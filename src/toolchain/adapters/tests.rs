use super::*;
use crate::toolchain::versions::{Declaration, Location, MatchPolicy, Scope};
use std::os::unix::fs::{symlink, PermissionsExt};
/// Install where the fixture put the root: its parent is the toolchain
/// directory. The tests of a root elsewhere name the directory themselves.
fn install_admitted(
    plan: &InstallPlan,
    executor: &mut impl AdmittedExecutor,
) -> Result<InstallationReceipt> {
    super::install_admitted(plan, plan.root.parent().unwrap(), executor)
}
fn base_env(plan: &InstallPlan) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("HOME".into(), text(plan.root.parent().unwrap()).unwrap()),
        (
            "PATH".into(),
            text(plan.external[0].path.parent().unwrap()).unwrap(),
        ),
        ("XDG_CONFIG_HOME".into(), "/private/worker-config".into()),
        ("TMPDIR".into(), "/private/worker-tmp".into()),
    ])
}
fn executable(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}
struct Fixture {
    _temp: tempfile::TempDir,
    plan: InstallPlan,
    shell: FileIdentity,
    /// What the plan was made from.
    made: (ResolutionEvidence, PathBuf, HostTools),
}
fn fixture(kind: AdapterKind, tool: &str) -> Fixture {
    fixture_for_host(kind, tool, "aarch64-apple-darwin")
}
/// A Rust host triple with an underscore, such as the one belt derives on
/// x86_64 Linux, plans a Rustup install.
#[test]
fn an_x86_64_rust_host_with_an_underscore_plans_a_rustup_install() {
    let f = fixture_for_host(AdapterKind::Rustup, "rust", "x86_64-unknown-linux-gnu");
    assert!(f.plan.commands[0]
        .argv
        .iter()
        .any(|a| a == "1.2.3-x86_64-unknown-linux-gnu"));
}
#[test]
fn the_fixture_host_tools_end_at_once_and_never_call_themselves() {
    let f = fixture(AdapterKind::Corepack, "pnpm");
    let hostdir = f.made.2.search_path[0].clone();
    for name in ["manager", "node", "node-build", "shell", "shim.js"] {
        let started = std::time::Instant::now();
        let out = std::process::Command::new(hostdir.join(name))
            .arg("--version")
            .env_clear()
            .env("PATH", &hostdir)
            .output()
            .unwrap();
        assert!(out.status.success(), "{name}: {out:?}");
        assert!(
            out.stdout.is_empty() && out.stderr.is_empty(),
            "{name}: {out:?}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{name}"
        );
    }
}
fn fixture_for_host(kind: AdapterKind, tool: &str, rust_host: &str) -> Fixture {
    fixture_with(kind, tool, rust_host, &[])
}
/// [`fixture_for_host`] with these host files grown (sparse) to these sizes.
fn fixture_with(kind: AdapterKind, tool: &str, rust_host: &str, grown: &[(&str, u64)]) -> Fixture {
    let temp = crate::test_tmp::tempdir().unwrap();
    let state = fs::canonicalize(temp.path()).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let hostdir = state.join("host");
    fs::create_dir(&hostdir).unwrap();
    for name in ["manager", "node", "node-build", "shell", "shim.js"] {
        // A body that names the file itself (`node` in `host/node`) is run by
        // `/bin/sh` when exec refuses it, finds itself on the PATH and calls
        // itself again, until fork fails for every test of the run.
        executable(
            &hostdir.join(name),
            format!("#!/bin/sh\n# {name}\nexit 0\n").as_bytes(),
        );
    }
    for (name, len) in grown {
        File::options()
            .write(true)
            .open(hostdir.join(name))
            .unwrap()
            .set_len(*len)
            .unwrap();
    }
    let tool = ToolId::parse(tool).unwrap();
    let scope = Scope::project("");
    let decl = Declaration {
        tool: tool.clone(),
        constraint: Constraint::parse("1.2.3").unwrap(),
        scope: scope.clone(),
        location: Location {
            path: "captured".into(),
            first_line: 1,
            last_line: 1,
        },
    };
    let frozen = FrozenToolchains::freeze(
        Digest::of_bytes(b"source"),
        Digest::of_bytes(b"profile"),
        scope,
        &[decl],
        &[],
        &BTreeMap::new(),
        MatchPolicy::Exact,
    )
    .unwrap();
    let evidence = ResolutionEvidence {
        contract: frozen.digest(),
        tool: tool.clone(),
        concrete: Version::parse("1.2.3").unwrap(),
        catalog: Digest::of_bytes(b"authenticated-catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    let frozen = resolve(&frozen, &evidence).unwrap();
    let host = HostTools {
        manager: FileIdentity::capture(&hostdir.join("manager")).unwrap(),
        dependencies: ["node", "node-build", "shim.js"]
            .iter()
            .map(|p| FileIdentity::capture(&hostdir.join(p)).unwrap())
            .collect(),
        search_path: vec![hostdir.clone()],
        rust_host: rust_host.into(),
    };
    let plan = plan(kind, &frozen, &tool, &evidence, &state, &host).unwrap();
    let shell = FileIdentity::capture(&hostdir.join("shell")).unwrap();
    Fixture {
        _temp: temp,
        plan,
        shell,
        made: (evidence, state, host),
    }
}
#[derive(Default)]
struct Fake {
    expected: Vec<CommandSpec>,
    calls: Vec<CommandSpec>,
    populate: Option<InstallPlan>,
    wrong: bool,
    fail: bool,
    /// Leave group writable files, as an archive's own modes do.
    group_writable: bool,
    /// With `group_writable`: the payload itself is 0755 (a tool that makes
    /// its own directory), only what is in it is group writable.
    private_payload: bool,
}
impl Fake {
    fn for_plan(plan: &InstallPlan) -> Self {
        Self {
            expected: plan
                .commands
                .iter()
                .cloned()
                .chain(plan.probes.iter().map(|(_, p)| p.clone()))
                .collect(),
            populate: Some(plan.clone()),
            ..Self::default()
        }
    }
}
impl AdmittedExecutor for Fake {
    fn execute(&mut self, command: &CommandSpec) -> Result<CommandOutput> {
        assert_eq!(Some(command), self.expected.get(self.calls.len()));
        self.calls.push(command.clone());
        if self.fail {
            return Err("fake_cancelled");
        }
        let p = self.populate.as_ref().unwrap();
        if self.calls.len() == 1 {
            fs::create_dir_all(&p.payload).unwrap();
            for (_, probe) in &p.probes {
                executable(&probe.program, b"private-concrete-tool");
            }
            if self.group_writable {
                let dir = p.payload.join("include");
                fs::create_dir_all(&dir).unwrap();
                fs::write(dir.join("marshal.h"), b"h").unwrap();
                fs::set_permissions(dir.join("marshal.h"), fs::Permissions::from_mode(0o664))
                    .unwrap();
                fs::set_permissions(&dir, fs::Permissions::from_mode(0o775)).unwrap();
                let payload = if self.private_payload { 0o755 } else { 0o775 };
                fs::set_permissions(&p.payload, fs::Permissions::from_mode(payload)).unwrap();
                for (_, probe) in &p.probes {
                    fs::set_permissions(&probe.program, fs::Permissions::from_mode(0o775)).unwrap();
                }
            }
        }
        let name = p
            .probes
            .iter()
            .find(|(_, probe)| probe == command)
            .map(|(name, _)| name.as_str());
        let version = if self.wrong { "9.9.9" } else { "1.2.3" };
        let stdout = match name {
            Some("flutter") => format!("{{\"frameworkVersion\":\"{version}\"}}"),
            Some("rustc") => format!("rustc {version} (fixture)"),
            Some("cargo") => format!("cargo {version} (fixture)"),
            Some("python3") => format!("Python {version}"),
            Some("go") => format!("go version go{version} fixture"),
            Some("ruby") => format!("ruby {version} (fixture)"),
            Some(_) => version.into(),
            None => String::new(),
        };
        Ok(CommandOutput {
            success: true,
            stdout: stdout.into_bytes(),
        })
    }
}
#[test]
fn all_five_closed_lifecycles_and_identical_setup_consumer_environment() {
    for (kind, tool) in [
        (AdapterKind::Nodenv, "node"),
        (AdapterKind::Rustup, "rust"),
        (AdapterKind::Mise, "python"),
        (AdapterKind::Fvm, "flutter"),
        (AdapterKind::Corepack, "pnpm"),
    ] {
        let f = fixture(kind, tool);
        let p = &f.plan;
        assert_eq!(detect(p), Availability::Missing);
        for c in p.commands() {
            assert_eq!(c.cwd, p.root);
            assert!(c.env["HOME"].starts_with(p.root.to_str().unwrap()));
            assert!(!c
                .argv
                .iter()
                .any(|a| matches!(a.as_str(), "use" | "global" | "default")));
        }
        let mut fake = Fake::for_plan(p);
        let receipt = install_admitted(p, &mut fake).unwrap();
        assert_eq!(fake.calls, fake.expected);
        assert_eq!(
            detect(p),
            Availability::Installed(Box::new(receipt.clone()))
        );
        let base = Digest::of_bytes(b"base");
        let setup = Digest::of_bytes(b"setup");
        let activation = activate(
            p,
            &receipt,
            base.clone(),
            &base_env(p),
            setup.clone(),
            &f.shell,
        )
        .unwrap();
        assert_eq!(activation.environment["HOME"], base_env(p)["HOME"]);
        assert_eq!(
            activation.environment["XDG_CONFIG_HOME"],
            base_env(p)["XDG_CONFIG_HOME"]
        );
        assert_eq!(activation.environment["TMPDIR"], base_env(p)["TMPDIR"]);
        assert_eq!(activation.base_profile, base);
        assert_ne!(activation.execution_fingerprint, base);
        assert_eq!(
            activation,
            activate(
                p,
                &receipt,
                base.clone(),
                &base_env(p),
                setup.clone(),
                &f.shell
            )
            .unwrap()
        );
        let changed = activate(
            p,
            &receipt,
            base,
            &base_env(p),
            Digest::of_bytes(b"new-policy"),
            &f.shell,
        )
        .unwrap();
        assert_ne!(
            changed.execution_fingerprint,
            activation.execution_fingerprint
        );
        let mut never = Fake::default();
        assert_eq!(install_admitted(p, &mut never).unwrap(), receipt);
        assert!(never.calls.is_empty());
        unseal_install(p);
        executable(&p.probes[0].1.program, b"drift");
        assert!(matches!(
            detect(p),
            Availability::Unknown("installation_tree_drift")
        ));
        assert!(activate(
            p,
            &receipt,
            Digest::of_bytes(b"base"),
            &base_env(p),
            setup,
            &f.shell
        )
        .is_err());
    }
}
#[test]
fn crashes_and_wrong_versions_never_publish_success() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let mut fake = Fake::for_plan(&f.plan);
    fake.wrong = true;
    assert_eq!(
        install_admitted(&f.plan, &mut fake),
        Err("installed_version_mismatch")
    );
    assert!(!f.plan.root.join("receipt.json").exists());
    assert_eq!(detect(&f.plan), Availability::Unknown(UNRECEIPTED));
    let f = fixture(AdapterKind::Fvm, "flutter");
    let mut fake = Fake::for_plan(&f.plan);
    fake.fail = true;
    assert_eq!(install_admitted(&f.plan, &mut fake), Err("fake_cancelled"));
    assert_eq!(detect(&f.plan), Availability::Unknown(UNRECEIPTED));
}
/// Everything below `root` except the lock, as sorted relative names. Links
/// are named, never entered.
fn listing(root: &Path) -> Vec<String> {
    let mut todo = vec![root.to_path_buf()];
    let mut out = vec![];
    while let Some(dir) = todo.pop() {
        for e in fs::read_dir(&dir).unwrap() {
            let e = e.unwrap();
            let m = fs::symlink_metadata(e.path()).unwrap();
            out.push(
                e.path()
                    .strip_prefix(root)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned(),
            );
            if m.is_dir() {
                todo.push(e.path());
            }
        }
    }
    out.retain(|n| n != "install.lock");
    out.sort();
    out
}
/// (released by `LOCK_UN` on drop, not by the last close: a child that a
/// parallel test forks meanwhile does not keep it held)
fn held_lock(plan: &InstallPlan) -> crate::platform::flock::HeldLock {
    mkdir(&plan.root).unwrap();
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(plan.root.join("install.lock"))
        .unwrap();
    crate::platform::flock::HeldLock::lock(lock).unwrap()
}
/// H1: an install that failed or was stopped leaves a root without a
/// receipt. The next install of the same version clears it and succeeds.
#[test]
fn a_failed_or_stopped_install_is_cleared_and_the_same_version_installs_again() {
    for stopped in [false, true] {
        let f = fixture(AdapterKind::Nodenv, "node");
        let mut fake = Fake::for_plan(&f.plan);
        if stopped {
            // Stopped at the first command: only the skeleton is there.
            fake.fail = true;
            assert_eq!(install_admitted(&f.plan, &mut fake), Err("fake_cancelled"));
        } else {
            // Ran to the end with the wrong version: a payload is there.
            fake.wrong = true;
            assert_eq!(
                install_admitted(&f.plan, &mut fake),
                Err("installed_version_mismatch")
            );
            assert!(f.plan.payload.exists());
        }
        // What a killed installer may leave: a half-written receipt, a
        // sealed directory, a file nobody may write.
        fs::write(f.plan.root.join("receipt.pending"), b"{").unwrap();
        let sealed = f.plan.root.join("cache/sealed/deep");
        fs::create_dir_all(&sealed).unwrap();
        fs::write(sealed.join("left"), b"partial").unwrap();
        fs::set_permissions(sealed.join("left"), fs::Permissions::from_mode(0o400)).unwrap();
        // Sealed as a read-only tree is (a module cache): it can be read,
        // not written. One nobody may read is another test.
        for dir in [&sealed, sealed.parent().unwrap()] {
            fs::set_permissions(dir, fs::Permissions::from_mode(0o500)).unwrap();
        }
        fs::write(f.plan.root.join("home/stale"), b"old").unwrap();
        let lock_inode = fs::metadata(f.plan.root.join("install.lock"))
            .unwrap()
            .ino();
        let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
        assert_eq!(detect(&f.plan), Availability::Installed(Box::new(receipt)));
        // Nothing of the earlier installer is reused.
        assert!(!f.plan.root.join("receipt.pending").exists());
        assert!(!f.plan.root.join("cache/sealed").exists());
        assert!(!f.plan.root.join("home/stale").exists());
        assert!(trash(f.plan.root.parent().unwrap()).is_empty());
        // The lock is the same file: its inode is the exclusion.
        assert_eq!(
            fs::metadata(f.plan.root.join("install.lock"))
                .unwrap()
                .ino(),
            lock_inode
        );
    }
}
#[test]
fn clearing_a_partial_root_unlinks_links_and_never_follows_them() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let state = f.plan.root.parent().unwrap().to_path_buf();
    // Outside the root: a directory and files that must survive.
    let outside = state.join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("sentinel"), b"keep").unwrap();
    fs::create_dir(outside.join("sub")).unwrap();
    fs::write(outside.join("sub/sentinel"), b"keep").unwrap();
    let mut fake = Fake::for_plan(&f.plan);
    fake.fail = true;
    assert_eq!(install_admitted(&f.plan, &mut fake), Err("fake_cancelled"));
    // Links at the top of the root and deep inside it: to a directory, to a
    // file, to the root's own parent, to nothing.
    symlink(&outside, f.plan.root.join("link-to-dir")).unwrap();
    symlink(outside.join("sentinel"), f.plan.root.join("link-to-file")).unwrap();
    symlink(&state, f.plan.root.join("cache/up")).unwrap();
    fs::create_dir_all(f.plan.root.join("data/a/b")).unwrap();
    symlink(outside.join("sub"), f.plan.root.join("data/a/b/deep")).unwrap();
    symlink("/nonexistent/target", f.plan.root.join("dangling")).unwrap();
    // Hard links to files outside, one of them in a sealed directory: the
    // names go, the files and their modes stay.
    for (name, mode) in [("locked", 0o400), ("closed", 0o000)] {
        let file = outside.join(name);
        fs::write(&file, b"keep").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(mode)).unwrap();
    }
    fs::hard_link(outside.join("locked"), f.plan.root.join("cache/hard")).unwrap();
    let sealed = f.plan.root.join("data/sealed");
    fs::create_dir(&sealed).unwrap();
    fs::hard_link(outside.join("closed"), sealed.join("hard")).unwrap();
    fs::hard_link(outside.join("sentinel"), sealed.join("plain")).unwrap();
    fs::set_permissions(&sealed, fs::Permissions::from_mode(0o500)).unwrap();
    let before = listing(&outside);
    let host = listing(&state.join("host"));
    let modes = |p: &Path| fs::metadata(p).unwrap().mode();
    let (dir_mode, file_mode) = (modes(&outside), modes(&outside.join("sentinel")));
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert_eq!(listing(&outside), before);
    assert_eq!(listing(&state.join("host")), host);
    assert_eq!(fs::read(outside.join("sentinel")).unwrap(), b"keep");
    assert_eq!(fs::read(outside.join("sub/sentinel")).unwrap(), b"keep");
    assert_eq!(modes(&outside), dir_mode);
    assert_eq!(modes(&outside.join("sentinel")), file_mode);
    assert_eq!(modes(&outside.join("locked")) & 0o7777, 0o400);
    assert_eq!(modes(&outside.join("closed")) & 0o7777, 0o000);
    assert_eq!(fs::metadata(outside.join("sentinel")).unwrap().nlink(), 1);
    assert_eq!(fs::metadata(outside.join("locked")).unwrap().nlink(), 1);
    assert_eq!(fs::metadata(outside.join("closed")).unwrap().nlink(), 1);
    for gone in [
        "link-to-dir",
        "link-to-file",
        "cache/up",
        "data/a",
        "dangling",
        "cache/hard",
        "data/sealed",
    ] {
        assert!(
            fs::symlink_metadata(f.plan.root.join(gone)).is_err(),
            "{gone}"
        );
    }
}
#[test]
fn a_root_with_a_receipt_is_never_cleared_valid_or_not() {
    // A valid receipt: the answer as it is, nothing runs, nothing is removed.
    let f = fixture(AdapterKind::Nodenv, "node");
    let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    let before = listing(&f.plan.root);
    assert!(before.len() > 2);
    let mut never = Fake::default();
    assert_eq!(install_admitted(&f.plan, &mut never).unwrap(), receipt);
    assert!(never.calls.is_empty());
    assert_eq!(listing(&f.plan.root), before);
    // A receipt that cannot be trusted (invalid, open to others, a link, a
    // directory): an error, and nothing is removed either.
    type Spoil = fn(&Path);
    let cases: [(&str, Spoil); 4] = [
        ("receipt_invalid", |r| fs::write(r, b"{}").unwrap()),
        ("unsafe_receipt", |r| {
            fs::set_permissions(r, fs::Permissions::from_mode(0o644)).unwrap()
        }),
        ("receipt_open", |r| {
            let kept = r.with_extension("kept");
            fs::rename(r, &kept).unwrap();
            symlink(&kept, r).unwrap()
        }),
        ("unsafe_receipt", |r| {
            fs::remove_file(r).unwrap();
            fs::create_dir(r).unwrap();
            fs::set_permissions(r, fs::Permissions::from_mode(0o700)).unwrap()
        }),
    ];
    for (error, spoil) in cases {
        let f = fixture(AdapterKind::Nodenv, "node");
        install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
        spoil(&f.plan.root.join("receipt.json"));
        let before = listing(&f.plan.root);
        let mut never = Fake::default();
        assert_eq!(install_admitted(&f.plan, &mut never), Err(error));
        assert!(never.calls.is_empty(), "{error}");
        assert_eq!(listing(&f.plan.root), before, "{error}");
    }
}
/// What the check of a root says for the toolchain directory `toolchains`.
fn checked(plan: &InstallPlan, toolchains: &Path) -> Result<()> {
    managed_root(plan, toolchains).map(|_| ())
}
/// Check the root, then clear it, as an installer holding the lock does.
fn cleared(plan: &InstallPlan, toolchains: &Path) -> Result<()> {
    clear_unreceipted(&managed_root(plan, toolchains)?)
}
/// The trash directories in the toolchain directory.
fn trash(state: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(state)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with(".trash-"))
        .collect();
    names.sort();
    names
}
#[test]
fn a_root_that_is_not_where_a_managed_root_must_be_is_refused_untouched() {
    // The root is a link to a directory elsewhere.
    let f = fixture(AdapterKind::Nodenv, "node");
    let state = f.plan.root.parent().unwrap().to_path_buf();
    let elsewhere = state.join("elsewhere");
    mkdir(&elsewhere).unwrap();
    fs::write(elsewhere.join("sentinel"), b"keep").unwrap();
    symlink(&elsewhere, &f.plan.root).unwrap();
    let mut never = Fake::default();
    assert_eq!(
        install_admitted(&f.plan, &mut never),
        Err("unsafe_private_directory")
    );
    assert!(never.calls.is_empty());
    assert_eq!(cleared(&f.plan, &state), Err("unsafe_private_directory"));
    assert_eq!(listing(&elsewhere), ["sentinel"]);
    fs::remove_file(&f.plan.root).unwrap();
    // The check itself. Each root below holds something; none of it goes.
    let placed = |root: PathBuf| InstallPlan {
        root,
        ..f.plan.clone()
    };
    mkdir(&f.plan.root).unwrap();
    assert_eq!(checked(&f.plan, &state), Ok(()));
    fs::write(f.plan.root.join("left"), b"partial").unwrap();
    // Not named by a plan identity: too short, too long, not lower hex.
    let name = f
        .plan
        .root
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(name.len(), 64);
    for bad in [
        name[1..].to_owned(),
        format!("{name}0"),
        format!("g{}", &name[1..]),
        format!("A{}", &name[1..]),
        format!("/{}", &name[1..]).replace('/', ":"),
    ] {
        let other = state.join(&bad);
        mkdir(&other).unwrap();
        fs::write(other.join("left"), b"partial").unwrap();
        assert_eq!(
            checked(&placed(other.clone()), &state),
            Err("private_root_misplaced"),
            "{bad}"
        );
        assert_eq!(
            cleared(&placed(other.clone()), &state),
            Err("private_root_misplaced")
        );
        assert!(other.join("left").exists(), "{bad}");
    }
    // Reached through a link: the same directory by another path. It is not
    // in the expected directory, and a link is no toolchain directory either.
    let alias = state.join("alias");
    symlink(&state, &alias).unwrap();
    let through = placed(alias.join(&name));
    assert_eq!(checked(&through, &state), Err("private_root_misplaced"));
    assert_eq!(checked(&through, &alias), Err("unsafe_private_directory"));
    assert_eq!(cleared(&through, &alias), Err("unsafe_private_directory"));
    assert!(f.plan.root.join("left").exists());
    // Outside the expected toolchain directory. Every directory looks right
    // where it is named (owned, private, a plan identity), and the root is
    // still refused: only the directory the caller names holds roots.
    let deeper = state.join("deeper");
    mkdir(&deeper).unwrap();
    let outside = placed(deeper.join(&name));
    mkdir(&outside.root).unwrap();
    fs::write(outside.root.join("left"), b"partial").unwrap();
    assert_eq!(checked(&outside, &state), Err("private_root_misplaced"));
    assert_eq!(cleared(&outside, &state), Err("private_root_misplaced"));
    let mut never = Fake::default();
    assert_eq!(
        super::install_admitted(&outside, &state, &mut never),
        Err("private_root_misplaced")
    );
    assert!(never.calls.is_empty());
    assert_eq!(listing(&outside.root), ["left"]);
    assert!(!outside.root.join("install.lock").exists());
    // Nothing is made for a root outside that is not there yet.
    let first = if name.starts_with("0") { "1" } else { "0" };
    let absent = placed(deeper.join(format!("{first}{}", &name[1..])));
    assert_eq!(
        super::install_admitted(&absent, &state, &mut never),
        Err("private_root_misplaced")
    );
    assert!(!absent.root.exists());
    // The expected directory is a parent of the parent, or a sibling.
    assert_eq!(
        checked(&outside, state.parent().unwrap()),
        Err("private_root_misplaced")
    );
    assert_eq!(checked(&f.plan, &deeper), Err("private_root_misplaced"));
    // The link is further up: the path is not the one the root really has.
    let far = placed(alias.join("deeper").join(&name));
    assert_eq!(
        checked(&far, &alias.join("deeper")),
        Err("private_root_misplaced")
    );
    assert_eq!(
        cleared(&far, &alias.join("deeper")),
        Err("private_root_misplaced")
    );
    assert!(outside.root.join("left").exists());
    // Not a clean absolute path, or no parent and no name.
    for bad in [
        PathBuf::from(&name),
        state.join("x").join("..").join(&name),
        PathBuf::from("/"),
    ] {
        let parent = bad.parent().unwrap_or(&state).to_path_buf();
        assert_eq!(
            checked(&placed(bad.clone()), &parent),
            Err("private_root_misplaced"),
            "{}",
            bad.display()
        );
    }
    // A parent others may enter, then a root others may enter.
    fs::set_permissions(&state, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(checked(&f.plan, &state), Err("unsafe_private_directory"));
    assert_eq!(cleared(&f.plan, &state), Err("unsafe_private_directory"));
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&f.plan.root, fs::Permissions::from_mode(0o750)).unwrap();
    assert_eq!(cleared(&f.plan, &state), Err("unsafe_private_directory"));
    fs::set_permissions(&f.plan.root, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(f.plan.root.join("left").exists());
    // A receipt that is there is never removed, and stops the removal
    // before anything else moves.
    fs::write(f.plan.root.join("receipt.json"), b"{}").unwrap();
    assert_eq!(
        cleared(&f.plan, &state),
        Err("installation_receipt_present")
    );
    assert_eq!(listing(&f.plan.root), ["left", "receipt.json"]);
    assert!(trash(&state).is_empty());
    fs::remove_file(f.plan.root.join("receipt.json")).unwrap();
    // And the plain case: everything but the lock goes, trash included.
    fs::write(f.plan.root.join("install.lock"), b"").unwrap();
    assert_eq!(cleared(&f.plan, &state), Ok(()));
    assert!(listing(&f.plan.root).is_empty());
    assert!(f.plan.root.join("install.lock").exists());
    assert!(trash(&state).is_empty());
    // A root that holds only the lock: nothing to do, no trash is made.
    assert_eq!(cleared(&f.plan, &state), Ok(()));
    assert!(trash(&state).is_empty());
}
/// The check and the removal are tied by descriptors: a root (or its parent
/// entry) that is replaced by a link after the check sends the removal
/// nowhere else.
#[test]
fn a_root_replaced_by_a_link_after_the_check_sends_the_removal_nowhere_else() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let state = f.plan.root.parent().unwrap().to_path_buf();
    let victim = state.join("victim");
    fs::create_dir_all(victim.join("sub")).unwrap();
    fs::write(victim.join("sub/sentinel"), b"keep").unwrap();
    fs::write(victim.join("sentinel"), b"keep").unwrap();
    mkdir(&f.plan.root).unwrap();
    fs::create_dir(f.plan.root.join("home")).unwrap();
    fs::write(f.plan.root.join("home/partial"), b"partial").unwrap();
    let managed = managed_root(&f.plan, &state).unwrap();
    // After the check: the checked directory is moved aside and its name is
    // a link to a directory that must survive.
    let aside = state.join("aside");
    fs::rename(&f.plan.root, &aside).unwrap();
    symlink(&victim, &f.plan.root).unwrap();
    let before = listing(&victim);
    assert_eq!(clear_unreceipted(&managed), Ok(()));
    assert_eq!(listing(&victim), before);
    assert_eq!(fs::read(victim.join("sub/sentinel")).unwrap(), b"keep");
    // What was checked is what was emptied.
    assert!(listing(&aside).is_empty());
    assert!(trash(&state).is_empty());
    // The descriptor and the path must name the same directory: one that
    // was opened and then replaced at its path is not the checked one.
    let moved = state.join("moved");
    fs::create_dir(&moved).unwrap();
    fs::set_permissions(&moved, fs::Permissions::from_mode(0o700)).unwrap();
    let opened = open_dir_at(CWD, &moved).unwrap();
    assert!(owned_open_dir(&opened, &moved).is_ok());
    fs::rename(&moved, state.join("moved-aside")).unwrap();
    assert_eq!(
        owned_open_dir(&opened, &moved).map(|_| ()),
        Err("private_directory_missing")
    );
    fs::create_dir(&moved).unwrap();
    fs::set_permissions(&moved, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        owned_open_dir(&opened, &moved).map(|_| ()),
        Err("private_root_misplaced")
    );
    assert!(owned_open_dir(&opened, &state.join("moved-aside")).is_ok());
    fs::set_permissions(&moved, fs::Permissions::from_mode(0o750)).unwrap();
    let open_to_others = open_dir_at(CWD, &moved).unwrap();
    assert_eq!(
        owned_open_dir(&open_to_others, &moved).map(|_| ()),
        Err("unsafe_private_directory")
    );
    // The walk itself opens a directory without following: a name that was a
    // directory when it was looked at and is a link when it is opened is
    // refused, not entered.
    let dir = open_dir_at(CWD, &state).unwrap();
    assert!(open_dir_at(&dir, "victim").is_ok());
    let name = f.plan.root.file_name().unwrap();
    assert!(open_dir_at(&dir, name).is_err());
    symlink("victim/sentinel", state.join("to-file")).unwrap();
    assert!(open_dir_at(&dir, "to-file").is_err());
    // Removing the link by name unlinks it; the directory behind it stays.
    let dev = fstat(&dir).unwrap().st_dev;
    let link = CString::new(name.as_encoded_bytes()).unwrap();
    assert_eq!(remove_at(dir.as_fd(), &link, dev), Ok(()));
    assert!(fs::symlink_metadata(&f.plan.root).is_err());
    assert_eq!(listing(&victim), before);
}
/// Nothing on another device is entered. A mount cannot be made here, so the
/// walk is told the root is on another device than the tree really is.
#[test]
fn a_directory_on_another_device_stops_the_removal_before_anything_in_it_goes() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let state = f.plan.root.parent().unwrap().to_path_buf();
    let tree = state.join("tree");
    fs::create_dir_all(tree.join("a/b")).unwrap();
    fs::write(tree.join("a/b/file"), b"x").unwrap();
    fs::write(tree.join("file"), b"x").unwrap();
    let before = listing(&tree);
    let dir = open_dir_at(CWD, &state).unwrap();
    let dev = fstat(&dir).unwrap().st_dev;
    let name = CString::new("tree").unwrap();
    assert_eq!(remove_at(dir.as_fd(), &name, dev + 1), Err(Errno::XDEV));
    assert_eq!(listing(&tree), before);
    // A file is not entered: it is unlinked whatever device is expected.
    let file = CString::new("file").unwrap();
    let inner = open_dir_at(&dir, "tree").unwrap();
    assert_eq!(remove_at(inner.as_fd(), &file, dev + 1), Ok(()));
    assert!(!tree.join("file").exists());
    // On the device of the root everything goes.
    assert_eq!(remove_at(dir.as_fd(), &name, dev), Ok(()));
    assert!(!tree.exists());
    // Something that is not there is an error, not a success.
    assert_eq!(remove_at(dir.as_fd(), &name, dev), Err(Errno::NOENT));

    // The same through a clear: the entries are renamed aside first, so the
    // root is empty; the removal of the trash stops, the clear fails, and
    // the trash stays as it is for the next clear.
    mkdir(&f.plan.root).unwrap();
    fs::create_dir_all(f.plan.root.join("home/deep")).unwrap();
    fs::write(f.plan.root.join("home/deep/partial"), b"partial").unwrap();
    fs::write(f.plan.root.join("install.lock"), b"").unwrap();
    let mut managed = managed_root(&f.plan, &state).unwrap();
    managed.dev += 1;
    assert_eq!(clear_unreceipted(&managed), Err(OTHER_DEVICE));
    assert!(listing(&f.plan.root).is_empty());
    assert!(f.plan.root.join("install.lock").exists());
    let left = trash(&state);
    assert_eq!(left.len(), 1);
    assert_eq!(
        listing(&state.join(&left[0])),
        ["home", "home/deep", "home/deep/partial"]
    );
    // The next clear of the same root removes what was left.
    assert_eq!(cleared(&f.plan, &state), Ok(()));
    assert!(trash(&state).is_empty());
}
#[test]
fn trash_names_belong_to_one_root() {
    let root = "0123456789abcdef".repeat(4);
    assert_eq!(trash_prefix(&root), format!(".trash-{root}-"));
    assert_eq!(trash_owner(&format!(".trash-{root}-01J")), Some(&*root));
    assert_eq!(trash_owner(&format!(".trash-{root}-x")), Some(&*root));
    for bad in [
        format!(".trash-{root}-"),
        format!(".trash-{root}"),
        format!(".trash-{root}x1"),
        format!(".trash-{}-1", &root[1..]),
        format!(".trash-G{}-1", &root[1..]),
        format!("trash-{root}-1"),
        format!("{root}-1"),
        root.clone(),
        ".trash-".into(),
        String::new(),
    ] {
        assert_eq!(trash_owner(&bad), None, "{bad}");
    }
}
/// Trash that an earlier clear left (the installer died between the rename
/// and the removal) goes with the next clear of the same root, and at the
/// start of the worker. Trash of a root an installer works in is left alone.
#[test]
fn trash_left_behind_goes_with_the_next_clear_and_at_the_start() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let state = f.plan.root.parent().unwrap().to_path_buf();
    let name = f
        .plan
        .root
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let first = if name.starts_with("0") { "1" } else { "0" };
    let other = format!("{first}{}", &name[1..]);
    let fill = |dir: &Path| {
        fs::create_dir_all(dir.join("sealed/deep")).unwrap();
        fs::write(dir.join("sealed/deep/left"), b"partial").unwrap();
        fs::set_permissions(dir.join("sealed"), fs::Permissions::from_mode(0o500)).unwrap();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    };
    let mine = state.join(format!(".trash-{name}-01A"));
    let theirs = state.join(format!(".trash-{other}-01B"));
    let unrelated = state.join(".trash-not-a-root");
    for dir in [&mine, &theirs, &unrelated] {
        fill(dir);
    }
    // A clear of this root removes its own trash and no other, also when the
    // root itself holds nothing.
    mkdir(&f.plan.root).unwrap();
    assert_eq!(cleared(&f.plan, &state), Ok(()));
    assert!(!mine.exists());
    assert!(theirs.exists() && unrelated.exists());
    // An install does the same.
    fill(&mine);
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert!(!mine.exists());
    assert!(theirs.exists() && unrelated.exists());

    // The start of the worker. `theirs` has no root: nobody clears it now.
    fill(&mine);
    let held = held_lock(&f.plan);
    sweep_trash(&state);
    assert!(mine.exists(), "an installer holds the lock of this root");
    assert!(!theirs.exists());
    assert!(unrelated.exists(), "not a trash name: never touched");
    assert!(f.plan.root.join("receipt.json").exists());
    drop(held);
    sweep_trash(&state);
    assert!(!mine.exists());
    assert!(unrelated.exists());
    assert!(f.plan.root.join("receipt.json").exists());
    // A root without a lock file, or with one that cannot be trusted, is
    // not swept at the start: the lock is what says nobody works there.
    let bare = state.join(&other);
    mkdir(&bare).unwrap();
    fill(&theirs);
    sweep_trash(&state);
    assert!(theirs.exists());
    assert!(!bare.join("install.lock").exists(), "nothing is created");
    fs::write(bare.join("install.lock"), b"").unwrap();
    fs::set_permissions(bare.join("install.lock"), fs::Permissions::from_mode(0o644)).unwrap();
    sweep_trash(&state);
    assert!(theirs.exists());
    fs::set_permissions(bare.join("install.lock"), fs::Permissions::from_mode(0o600)).unwrap();
    sweep_trash(&state);
    assert!(!theirs.exists());
    // A toolchain directory that is not there, or not private: nothing.
    sweep_trash(&state.join("absent"));
    fill(&mine);
    fs::set_permissions(&state, fs::Permissions::from_mode(0o755)).unwrap();
    sweep_trash(&state);
    assert!(mine.exists());
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
}
/// A rename that fails is the failure, and nothing is removed. A directory
/// that cannot be read is never opened up by its path: empty it goes, with
/// something in it the removal stops.
#[test]
fn a_clear_that_cannot_rename_removes_nothing_and_an_unreadable_directory_is_not_forced() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let state = f.plan.root.parent().unwrap().to_path_buf();
    mkdir(&f.plan.root).unwrap();
    fs::create_dir_all(f.plan.root.join("home/deep")).unwrap();
    fs::write(f.plan.root.join("home/deep/partial"), b"partial").unwrap();
    let before = listing(&f.plan.root);
    // No trash directory can be made: nothing in the root moves.
    fs::set_permissions(&state, fs::Permissions::from_mode(0o500)).unwrap();
    assert_eq!(
        cleared(&f.plan, &state),
        Err("installation_partial_cleanup")
    );
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(listing(&f.plan.root), before);
    assert!(trash(&state).is_empty());

    // An empty directory nobody may read goes as it is.
    let empty = f.plan.root.join("home/deep/empty");
    fs::create_dir(&empty).unwrap();
    fs::set_permissions(&empty, fs::Permissions::from_mode(0o000)).unwrap();
    assert_eq!(cleared(&f.plan, &state), Ok(()));
    assert!(listing(&f.plan.root).is_empty());
    assert!(trash(&state).is_empty());

    // One with something in it: the root is empty afterwards (the rename
    // came first), so the clear is done; the trash keeps the directory with
    // its mode, and no later clear or install is held up by it.
    let closed = f.plan.root.join("closed");
    fs::create_dir(&closed).unwrap();
    fs::write(closed.join("left"), b"partial").unwrap();
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o300)).unwrap();
    assert_eq!(cleared(&f.plan, &state), Ok(()));
    assert!(listing(&f.plan.root).is_empty());
    let left = trash(&state);
    assert_eq!(left.len(), 1);
    let kept = state.join(&left[0]).join("closed");
    assert_eq!(fs::metadata(&kept).unwrap().mode() & 0o7777, 0o300);
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert_eq!(trash(&state), left);
    // So that the fixture can be removed.
    fs::set_permissions(&kept, fs::Permissions::from_mode(0o700)).unwrap();
}
#[test]
fn while_another_installer_holds_the_lock_nothing_is_removed_and_this_one_waits() {
    // The other installer holds the lock over a root it is filling.
    let f = fixture(AdapterKind::Rustup, "rust");
    let lock = held_lock(&f.plan);
    mkdir(&f.plan.root.join("home")).unwrap();
    fs::write(f.plan.root.join("home/in-progress"), b"theirs").unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let plan = f.plan.clone();
    let waiter = std::thread::spawn(move || {
        let done = install_admitted(&plan, &mut Fake::for_plan(&plan));
        let _ = tx.send(());
        done
    });
    // It does not come back and removes nothing while the lock is held.
    assert!(rx
        .recv_timeout(std::time::Duration::from_millis(300))
        .is_err());
    assert_eq!(
        fs::read(f.plan.root.join("home/in-progress")).unwrap(),
        b"theirs"
    );
    // The other one ends without a receipt: now this one clears and installs.
    drop(lock);
    let receipt = waiter.join().unwrap().unwrap();
    assert!(!f.plan.root.join("home/in-progress").exists());
    assert_eq!(detect(&f.plan), Availability::Installed(Box::new(receipt)));
    // The other one publishes while this one waits: its receipt is the
    // answer, and nothing runs here.
    let g = fixture(AdapterKind::Rustup, "rust");
    let lock = held_lock(&g.plan);
    let plan = g.plan.clone();
    let waiter = std::thread::spawn(move || {
        let mut never = Fake::default();
        let done = install_admitted(&plan, &mut never);
        (done, never.calls.len())
    });
    let held = managed_root(&g.plan, g.plan.root.parent().unwrap()).unwrap();
    let published = install_holding(&g.plan, &held, &mut Fake::for_plan(&g.plan)).unwrap();
    drop(lock);
    let (done, calls) = waiter.join().unwrap();
    assert_eq!(done.unwrap(), published);
    assert_eq!(calls, 0);
}
#[test]
fn symlink_escape_receipt_corruption_external_drift_and_manual_reasons() {
    let f = fixture(AdapterKind::Corepack, "pnpm");
    let mut fake = Fake::for_plan(&f.plan);
    let receipt = install_admitted(&f.plan, &mut fake).unwrap();
    unseal_install(&f.plan);
    fs::write(f.plan.payload.join("secret"), b"data").unwrap();
    assert!(receipt.validate(&f.plan).is_err());
    let f = fixture(AdapterKind::Mise, "node");
    let mut fake = Fake::for_plan(&f.plan);
    install_admitted(&f.plan, &mut fake).unwrap();
    unseal_install(&f.plan);
    fs::write(f.plan.root.join("receipt.json"), b"{}").unwrap();
    assert_eq!(detect(&f.plan), Availability::Unknown("receipt_invalid"));
    let f = fixture(AdapterKind::Nodenv, "node");
    mkdir(&f.plan.root).unwrap();
    symlink(&f.plan.external[0].path, &f.plan.payload).unwrap();
    assert_eq!(tree(&f.plan), Err("installation_link_escape"));
    let f = fixture(AdapterKind::Nodenv, "node");
    executable(&f.plan.external[0].path, b"manager-updated");
    assert_eq!(
        install_admitted(&f.plan, &mut Fake::default()),
        Err("tool_identity_drift")
    );
    for tool in ["xcode", "docker-desktop", "system-package"] {
        assert!(manual_requirement(tool).is_some());
    }
    assert!(manual_requirement("node").is_none());
}
#[test]
fn corepack_hash_descriptor_and_input_version_validation() {
    assert_eq!(
        output_version("node", b"v1.2.3\n").unwrap(),
        Version::parse("1.2.3").unwrap()
    );
    assert!(output_version("rustc", b"cargo 1.2.3").is_err());
    assert!(output_version("node", &vec![b'1'; 8193]).is_err());
    assert!(output_version("flutter", b"{}").is_err());
    let f = fixture(AdapterKind::Corepack, "pnpm");
    assert_eq!(
        f.plan.commands[0].argv,
        vec!["install", "--global", "pnpm@1.2.3"]
    );
    assert_eq!(f.plan.activation_env["COREPACK_ENABLE_PROJECT_SPEC"], "0");
    assert_eq!(f.plan.activation_env["COREPACK_ENABLE_NETWORK"], "0");
    assert_eq!(f.plan.commands[1].argv[0], "enable");
    let f = fixture(AdapterKind::Nodenv, "node");
    assert_eq!(
        f.plan.commands[0].program.file_name().unwrap(),
        "node-build"
    );
    assert_eq!(f.plan.commands[0].argv[0], "1.2.3");
}
#[test]
fn ruby_patchlevel_and_go_two_component_probe_versions_normalize() {
    let v = |s: &str| Version::parse(s).unwrap();
    assert_eq!(
        output_version("ruby", b"ruby 3.1.2p20 (2022-04-12 revision 4491bb740a)").unwrap(),
        v("3.1.2")
    );
    assert_eq!(
        output_version("ruby", b"ruby 3.3.0 (2023-12-25)").unwrap(),
        v("3.3.0")
    );
    assert_eq!(
        output_version("go", b"go version go1.20 darwin/arm64").unwrap(),
        v("1.20.0")
    );
    assert_eq!(
        output_version("go", b"go version go1.21.5 darwin/arm64").unwrap(),
        v("1.21.5")
    );
    for (tool, bytes) in [
        ("ruby", &b"ruby 3.1p20 x"[..]),
        ("go", b"go version go1 x"),
        ("go", b"go version go1.x x"),
        ("node", b"v1.2"),
    ] {
        assert!(output_version(tool, bytes).is_err(), "{tool} {bytes:?}");
    }
}
#[test]
fn complete_multi_tool_activation_fails_closed_for_missing_selection_and_baseline() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let state = f.plan.root.parent().unwrap();
    let scope = Scope::project("");
    let declarations = ["node", "pnpm"].map(|tool| Declaration {
        tool: ToolId::parse(tool).unwrap(),
        constraint: Constraint::parse("1.2.3").unwrap(),
        scope: scope.clone(),
        location: Location {
            path: "captured".into(),
            first_line: 1,
            last_line: 1,
        },
    });
    let initial = FrozenToolchains::freeze(
        Digest::of_bytes(b"source"),
        Digest::of_bytes(b"profile"),
        scope,
        &declarations,
        &[],
        &BTreeMap::new(),
        MatchPolicy::Exact,
    )
    .unwrap();
    let evidence = |tool: &str| ResolutionEvidence {
        contract: initial.digest(),
        tool: ToolId::parse(tool).unwrap(),
        concrete: Version::parse("1.2.3").unwrap(),
        catalog: Digest::of_bytes(b"catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    let node_evidence = evidence("node");
    let pm_evidence = evidence("pnpm");
    let frozen = resolve(&resolve(&initial, &node_evidence).unwrap(), &pm_evidence).unwrap();
    let host = HostTools {
        manager: f.plan.external[0].clone(),
        dependencies: f.plan.external[1..].to_vec(),
        search_path: vec![f.plan.external[0].path.parent().unwrap().into()],
        rust_host: "aarch64-apple-darwin".into(),
    };
    let node = plan(
        AdapterKind::Nodenv,
        &frozen,
        &node_evidence.tool,
        &node_evidence,
        state,
        &host,
    )
    .unwrap();
    let pm = plan(
        AdapterKind::Corepack,
        &frozen,
        &pm_evidence.tool,
        &pm_evidence,
        state,
        &host,
    )
    .unwrap();
    let nr = install_admitted(&node, &mut Fake::for_plan(&node)).unwrap();
    let pr = install_admitted(&pm, &mut Fake::for_plan(&pm)).unwrap();
    let base = Digest::of_bytes(b"base");
    let policy = Digest::of_bytes(b"policy");
    assert_eq!(
        activate(
            &node,
            &nr,
            base.clone(),
            &base_env(&node),
            policy.clone(),
            &f.shell
        ),
        Err("complete_activation_set_required")
    );
    let home = state.join("attempt-home");
    mkdir(&home).unwrap();
    let env = BTreeMap::from([
        ("PATH".into(), text(&host.search_path[0]).unwrap()),
        ("APP_ENV".into(), "test".into()),
        ("HOME".into(), text(&home).unwrap()),
    ]);
    let activate_pair = |pairs: &[(&InstallPlan, &InstallationReceipt)]| {
        activate_set(
            &frozen,
            pairs,
            base.clone(),
            &BTreeMap::new(),
            &env,
            policy.clone(),
            &f.shell,
        )
    };
    assert_eq!(
        activate_pair(&[(&node, &nr)]),
        Err("complete_activation_set_required")
    );
    let result = activate_pair(&[(&node, &nr), (&pm, &pr)]).unwrap();
    assert_eq!(result.environment["APP_ENV"], "test");
    assert_eq!(result.environment["HOME"], text(&home).unwrap());
    assert_eq!(
        result.environment["COREPACK_HOME"],
        text(&pm.payload).unwrap()
    );
    assert_eq!(result, activate_pair(&[(&pm, &pr), (&node, &nr)]).unwrap());
    assert_eq!(
        activate_pair(&[(&node, &nr), (&node, &nr)]),
        Err("activation_contract_mismatch")
    );
}
#[test]
fn corepack_external_shim_is_explicitly_bound_and_internal_links_are_validated() {
    let f = fixture(AdapterKind::Corepack, "pnpm");
    let mut fake = Fake::for_plan(&f.plan);
    let receipt = install_admitted(&f.plan, &mut fake).unwrap();
    unseal_install(&f.plan);
    let shim = &f.plan.probes[0].1.program;
    fs::remove_file(shim).unwrap();
    let trusted = &f
        .plan
        .external
        .iter()
        .find(|d| d.path.file_name().unwrap() == "shim.js")
        .unwrap()
        .path;
    symlink(trusted, shim).unwrap();
    let mut updated = receipt.clone();
    updated.tree = tree(&f.plan).unwrap();
    updated.validate(&f.plan).unwrap();
    executable(trusted, b"external-updated");
    assert_eq!(updated.validate(&f.plan), Err("tool_identity_drift"));
    let f = fixture(AdapterKind::Mise, "node");
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    unseal_install(&f.plan);
    let target = &f.plan.probes[0].1.program;
    symlink(target, f.plan.payload.join("tool-link")).unwrap();
    assert_eq!(tree(&f.plan).unwrap().links.len(), 1);
    fs::set_permissions(target, fs::Permissions::from_mode(0o777)).unwrap();
    assert_eq!(tree(&f.plan), Err("unsafe_installation_owner_or_mode"));
}
#[test]
fn cross_source_artifact_reuse_preserves_actual_identity_and_changes_binding() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let p = &f.plan;
    let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    let mut second = p.clone();
    second.frozen.source_manifest = Digest::of_bytes(b"other-source");
    second.frozen.selections.clear();
    let evidence = ResolutionEvidence {
        contract: second.frozen.digest(),
        tool: p.tool.clone(),
        concrete: p.version.clone(),
        catalog: Digest::of_bytes(b"catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    second.frozen = resolve(&second.frozen, &evidence).unwrap();
    assert_eq!(second.key(), p.key());
    receipt.validate(&second).unwrap();
    let mut never = Fake::default();
    assert_eq!(install_admitted(&second, &mut never).unwrap(), receipt);
    assert!(never.calls.is_empty());
    let base = Digest::of_bytes(b"base");
    let setup = Digest::of_bytes(b"setup");
    let first = activate(
        p,
        &receipt,
        base.clone(),
        &base_env(p),
        setup.clone(),
        &f.shell,
    )
    .unwrap();
    let next = activate(&second, &receipt, base, &base_env(p), setup, &f.shell).unwrap();
    assert_eq!(first.execution_fingerprint, next.execution_fingerprint);
    assert_ne!(first.binding_digest, next.binding_digest);
}

#[test]
fn frozen_distribution_integrity_and_resolution_authority_are_enforced() {
    let f = fixture(AdapterKind::Corepack, "pnpm");
    let state = f.plan.root.parent().unwrap();
    let host = HostTools {
        manager: f.plan.external[0].clone(),
        dependencies: f.plan.external[1..].to_vec(),
        search_path: vec![f.plan.external[0].path.parent().unwrap().into()],
        rust_host: "aarch64-apple-darwin".into(),
    };
    let mut frozen = f.plan.frozen.clone();
    frozen.selections.clear();
    let integrity = format!("sha512.{}", "a".repeat(128));
    frozen.requirements[0].constraints = vec![Constraint::Distribution {
        version: Version::parse("1.2.3").unwrap(),
        integrity: integrity.clone(),
    }];
    let mut evidence = ResolutionEvidence {
        contract: frozen.digest(),
        tool: f.plan.tool.clone(),
        concrete: Version::parse("1.2.3").unwrap(),
        catalog: Digest::of_bytes(b"catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    let selected = resolve(&frozen, &evidence).unwrap();
    let p = plan(
        AdapterKind::Corepack,
        &selected,
        &evidence.tool,
        &evidence,
        state,
        &host,
    )
    .unwrap();
    assert_eq!(
        p.commands[0].argv,
        vec!["install", "--global", &format!("pnpm@1.2.3+{integrity}")]
    );
    evidence.catalog = Digest::of_bytes(b"different-catalog");
    assert_eq!(
        plan(
            AdapterKind::Corepack,
            &selected,
            &evidence.tool,
            &evidence,
            state,
            &host
        )
        .unwrap_err(),
        "resolution_authority_mismatch"
    );
    let mut alias = f.plan.frozen.clone();
    alias.selections.clear();
    alias.requirements[0].constraints = vec![Constraint::Resolve("latest".into())];
    let mut evidence = ResolutionEvidence {
        contract: alias.digest(),
        tool: f.plan.tool.clone(),
        concrete: Version::parse("1.2.3").unwrap(),
        catalog: Digest::of_bytes(b"catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    assert_eq!(
        resolve(&alias, &evidence).unwrap_err(),
        "resolution_input_unproven"
    );
    evidence
        .resolved_inputs
        .insert("latest".into(), evidence.concrete.clone());
    assert!(resolve(&alias, &evidence).is_ok());
    evidence.contract = Digest::of_bytes(b"other-contract");
    assert_eq!(
        resolve(&alias, &evidence).unwrap_err(),
        "resolution_contract_mismatch"
    );
    let f = fixture(AdapterKind::Nodenv, "node");
    let mut frozen = f.plan.frozen.clone();
    frozen.selections.clear();
    frozen.requirements[0].constraints = vec![Constraint::Distribution {
        version: Version::parse("1.2.3").unwrap(),
        integrity,
    }];
    let evidence = ResolutionEvidence {
        contract: frozen.digest(),
        tool: f.plan.tool.clone(),
        concrete: Version::parse("1.2.3").unwrap(),
        catalog: Digest::of_bytes(b"catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    let selected = resolve(&frozen, &evidence).unwrap();
    let host = HostTools {
        manager: f.plan.external[0].clone(),
        dependencies: f.plan.external[1..].to_vec(),
        search_path: vec![],
        rust_host: String::new(),
    };
    assert_eq!(
        plan(
            AdapterKind::Nodenv,
            &selected,
            &evidence.tool,
            &evidence,
            f.plan.root.parent().unwrap(),
            &host
        )
        .unwrap_err(),
        "distribution_integrity_not_supported"
    );
}

#[test]
fn manager_recipes_are_exact_and_base_identity_policy_stays_separate() {
    let f = fixture(AdapterKind::Rustup, "rust");
    assert_eq!(
        f.plan.commands[0].argv,
        vec![
            "toolchain",
            "install",
            "1.2.3-aarch64-apple-darwin",
            "--profile",
            "minimal",
            "--no-self-update"
        ]
    );
    let f = fixture(AdapterKind::Mise, "node");
    assert_eq!(
        f.plan.commands[0].argv,
        vec![
            "install-into",
            "node@1.2.3",
            f.plan.payload.to_str().unwrap()
        ]
    );
    assert_eq!(f.plan.commands[0].env["MISE_NO_CONFIG"], "1");
    assert_eq!(f.plan.commands[0].env["MISE_NO_HOOKS"], "1");
    let f = fixture(AdapterKind::Fvm, "flutter");
    assert_eq!(
        f.plan.commands[0].argv,
        vec!["install", "1.2.3", "--skip-pub-get"]
    );
    assert_eq!(f.plan.probes[0].1.argv, vec!["--version", "--machine"]);
    let f = fixture(AdapterKind::Nodenv, "node");
    let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    let env = base_env(&f.plan);
    let base = Digest::of_bytes(b"base");
    let policy = Digest::of_bytes(b"policy");
    let original = activate(
        &f.plan,
        &receipt,
        base.clone(),
        &env,
        policy.clone(),
        &f.shell,
    )
    .unwrap();
    let mut changed_env = env.clone();
    changed_env.insert("APP_ENV".into(), "changed".into());
    let changed = activate(
        &f.plan,
        &receipt,
        base.clone(),
        &changed_env,
        policy.clone(),
        &f.shell,
    )
    .unwrap();
    assert_ne!(
        original.execution_fingerprint,
        changed.execution_fingerprint
    );
    let mut bad_env = env;
    bad_env.insert("PATH".into(), "relative".into());
    assert_eq!(
        activate(
            &f.plan,
            &receipt,
            base.clone(),
            &bad_env,
            policy.clone(),
            &f.shell
        ),
        Err("invalid_base_path")
    );
    let mut with_baseline = f.plan.clone();
    with_baseline
        .frozen
        .baseline
        .push(crate::toolchain::versions::Baseline {
            tool: ToolId::parse("git").unwrap(),
            version: crate::toolchain::versions::VersionObservation::Known(
                Version::parse("1.2.3").unwrap(),
            ),
            provenance: Location {
                path: "profile".into(),
                first_line: 1,
                last_line: 1,
            },
        });
    assert_eq!(
        activate_set(
            &with_baseline.frozen,
            &[(&with_baseline, &receipt)],
            base,
            &BTreeMap::new(),
            &base_env(&with_baseline),
            policy,
            &f.shell
        ),
        Err("activation_baseline_mismatch")
    );
}

#[test]
fn restored_invalid_integrity_never_reaches_installer() {
    let f = fixture(AdapterKind::Corepack, "pnpm");
    let mut frozen = f.plan.frozen.clone();
    frozen.selections.clear();
    frozen.requirements[0].constraints = vec![Constraint::Distribution {
        version: f.plan.version.clone(),
        integrity: "sha512.invalid".into(),
    }];
    let evidence = ResolutionEvidence {
        contract: frozen.digest(),
        tool: f.plan.tool.clone(),
        concrete: f.plan.version.clone(),
        catalog: Digest::of_bytes(b"catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    let frozen = resolve(&frozen, &evidence).unwrap();
    let host = HostTools {
        manager: f.plan.external[0].clone(),
        dependencies: f.plan.external[1..].to_vec(),
        search_path: vec![],
        rust_host: String::new(),
    };
    assert_eq!(
        plan(
            AdapterKind::Corepack,
            &frozen,
            &evidence.tool,
            &evidence,
            f.plan.root.parent().unwrap(),
            &host
        )
        .unwrap_err(),
        "invalid_distribution_integrity"
    );
}

#[test]
fn go_probe_and_consumer_cannot_switch_the_frozen_toolchain() {
    let f = fixture(AdapterKind::Mise, "go");
    let (_, probe) = &f.plan.probes[0];
    assert_eq!(probe.program.file_name().unwrap(), "go");
    assert_eq!(probe.argv, vec!["version"]);
    assert_eq!(probe.env["GOTOOLCHAIN"], "local");
    let mut fake = Fake::for_plan(&f.plan);
    let receipt = install_admitted(&f.plan, &mut fake).unwrap();
    assert_eq!(fake.calls.last().unwrap().argv, vec!["version"]);
    assert_eq!(fake.calls.last().unwrap().env["GOTOOLCHAIN"], "local");
    let mut expected = None;
    for setting in [None, Some("auto"), Some("go1.99.0+auto"), Some("go1.99.0")] {
        let mut env = base_env(&f.plan);
        if let Some(value) = setting {
            env.insert("GOTOOLCHAIN".into(), value.into());
        }
        let activation = activate(
            &f.plan,
            &receipt,
            Digest::of_bytes(b"base"),
            &env,
            Digest::of_bytes(b"policy"),
            &f.shell,
        )
        .unwrap();
        assert_eq!(activation.environment["GOTOOLCHAIN"], "local");
        assert_eq!(activation.environment["HOME"], env["HOME"]);
        if let Some(previous) = &expected {
            assert_eq!(previous, &activation.execution_fingerprint);
        } else {
            expected = Some(activation.execution_fingerprint);
        }
    }
    // A different observed Go version still cannot publish a valid receipt.
    let wrong = fixture(AdapterKind::Mise, "go");
    let mut fake = Fake::for_plan(&wrong.plan);
    fake.wrong = true;
    assert_eq!(
        install_admitted(&wrong.plan, &mut fake),
        Err("installed_version_mismatch")
    );
    assert!(!wrong.plan.root.join("receipt.json").exists());
    assert!(matches!(detect(&wrong.plan), Availability::Unknown(_)));
}

#[test]
fn preparation_probe_bounded_identity_detects_growth_race_and_never_follows_links() {
    let temp = crate::test_tmp::tempdir().unwrap();
    let path = temp.path().join("manager");
    fs::write(&path, b"small").unwrap();
    let before = FileIdentity::capture(&path).unwrap();
    assert_eq!(FileIdentity::capture_bounded(&path, 5).unwrap(), before);
    assert_eq!(
        FileIdentity::capture_bounded(&path, 4),
        Err("identity_not_bounded_regular")
    );
    assert_eq!(
        FileIdentity::capture_bounded_checked(&path, 8, || {
            fs::write(&path, vec![b'x'; 1024 * 1024]).unwrap();
        }),
        Err("identity_too_large")
    );
    let link = temp.path().join("link");
    symlink(&path, &link).unwrap();
    assert_eq!(FileIdentity::capture_bounded(&link, 8), Err(IDENTITY_GONE));
    assert!(FileIdentity::capture_bounded(&temp.path().join("absent"), 8).is_err());
}

#[test]
fn preparation_probe_total_fd_byte_budget_is_shared_across_files() {
    let temp = crate::test_tmp::tempdir().unwrap();
    let path = fs::canonicalize(temp.path()).unwrap().join("manager");
    fs::write(&path, vec![b'x'; 1024 * 1024]).unwrap();
    let budget = IdentityReadBudget::limited(1024 * 1024, 8 * 1024 * 1024);
    for _ in 0..7 {
        assert!(budget.capture(&path).is_ok());
    }
    // Reserve a growth sentinel; never begin an eighth full read at the boundary.
    assert!(budget.capture(&path).is_err());
    assert_eq!(budget.remaining.get(), 1024 * 1024);
}

#[test]
fn preparation_probe_complete_installation_matches_real_activation_and_detects_drift() {
    for (kind, tool) in [
        (AdapterKind::Nodenv, "node"),
        (AdapterKind::Rustup, "rust"),
        (AdapterKind::Mise, "python"),
        (AdapterKind::Fvm, "flutter"),
        (AdapterKind::Corepack, "pnpm"),
    ] {
        let f = fixture(kind, tool);
        let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
        unseal_install(&f.plan);
        let budget = IdentityReadBudget::probe();
        let verified = inspect_installation(f.plan.clone(), &budget).unwrap();
        assert_eq!(verified.digest(), hash(&(&f.plan.key(), &receipt.digest())));
        let base = Digest::of_bytes(b"actual-base");
        let policy = Digest::of_bytes(b"actual-setup");
        let actual = activate_set(
            &f.plan.frozen,
            &[(&f.plan, &receipt)],
            base.clone(),
            &BTreeMap::new(),
            &base_env(&f.plan),
            policy.clone(),
            &f.shell,
        )
        .unwrap();
        let sampled = prospective_activation(
            &f.plan.frozen,
            &[verified],
            &[],
            base,
            &BTreeMap::new(),
            &base_env(&f.plan),
            policy,
            &f.shell.path,
            &budget,
        )
        .unwrap();
        assert_eq!(sampled, actual);
        budget.finish().unwrap();
        // Same-size bytes and restored mtime still fail complete content checks.
        let file = &f.plan.probes[0].1.program;
        let prior = fs::metadata(file).unwrap();
        fs::write(file, vec![b'x'; prior.len() as usize]).unwrap();
        File::options()
            .write(true)
            .open(file)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(prior.modified().unwrap()))
            .unwrap();
        assert_eq!(
            fs::metadata(file).unwrap().modified().unwrap(),
            prior.modified().unwrap()
        );
        let changed = IdentityReadBudget::probe();
        assert!(inspect_installation(f.plan.clone(), &changed).is_err());
        assert!(budget.finish().is_err());
    }
}
#[test]
fn preparation_probe_complete_installation_never_accepts_partial_unsafe_or_replaced_tree() {
    for change in 0..9 {
        let f = fixture(AdapterKind::Nodenv, "node");
        install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
        unseal_install(&f.plan);
        let path = &f.plan.probes[0].1.program;
        match change {
            0 => fs::remove_file(path).unwrap(),
            1 => fs::write(f.plan.payload.join("unexpected"), b"extra").unwrap(),
            2 => {
                fs::set_permissions(path, fs::Permissions::from_mode(0o722)).unwrap();
            }
            3 => {
                fs::hard_link(path, f.plan.payload.join("hardlink")).unwrap();
            }
            4 => {
                fs::remove_file(path).unwrap();
                symlink(&f.shell.path, path).unwrap();
            }
            5 => {
                fs::write(f.plan.root.join("receipt.json"), b"{}").unwrap();
            }
            6 => {
                fs::set_permissions(
                    f.plan.root.join("receipt.json"),
                    fs::Permissions::from_mode(0o644),
                )
                .unwrap();
            }
            7 => {
                fs::set_permissions(&f.plan.root, fs::Permissions::from_mode(0o755)).unwrap();
            }
            _ => {
                fs::remove_dir_all(&f.plan.payload).unwrap();
                fs::create_dir_all(&f.plan.payload).unwrap();
            }
        }
        assert!(
            inspect_installation(f.plan, &IdentityReadBudget::probe()).is_err(),
            "change {change}"
        );
    }
    let f = fixture(AdapterKind::Nodenv, "node");
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    unseal_install(&f.plan);
    let b = IdentityReadBudget::probe();
    inspect_installation(f.plan.clone(), &b).unwrap();
    let old = f.plan.root.with_extension("old");
    fs::rename(&f.plan.root, &old).unwrap();
    fs::rename(&old, &f.plan.root).unwrap();
    assert!(b.finish().is_err());
}
#[test]
fn preparation_probe_complete_budgets_receipt_directory_and_content() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert!(inspect_installation(f.plan.clone(), &IdentityReadBudget::limited(4, 10)).is_err());
    fs::write(
        f.plan.root.join("receipt.json"),
        vec![b' '; 1024 * 1024 + 1],
    )
    .unwrap();
    assert!(inspect_installation(f.plan.clone(), &IdentityReadBudget::probe()).is_err());
    // Compact tree vector flooding is refused while deserializing, before a
    // complete candidate can allocate an unbounded inventory.
    let entries = vec!["/small"; 1025];
    let mut value = serde_json::to_value(receipt).unwrap();
    value["tree"]["directories"] = serde_json::to_value(entries).unwrap();
    fs::write(
        f.plan.root.join("receipt.json"),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
    assert!(inspect_installation(f.plan, &IdentityReadBudget::probe()).is_err());
}

#[test]
fn preparation_probe_directory_flood_and_receipt_replacement_never_publish_partial_proof() {
    let f = fixture(AdapterKind::Nodenv, "node");
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    unseal_install(&f.plan);
    let sampled = IdentityReadBudget::probe();
    inspect_installation(f.plan.clone(), &sampled).unwrap();
    let receipt = f.plan.root.join("receipt.json");
    let old = f.plan.root.join("receipt.old");
    fs::rename(&receipt, &old).unwrap();
    fs::copy(&old, &receipt).unwrap();
    fs::set_permissions(&receipt, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(sampled.finish().is_err());
    for i in 0..1025 {
        fs::write(f.plan.payload.join(format!("extra-{i}")), b"x").unwrap();
    }
    let flooded = IdentityReadBudget::probe();
    assert!(inspect_installation(f.plan, &flooded).is_err());
    assert!(flooded.snapshot.borrow().paths_len() <= 256);
    assert!(flooded.snapshot.borrow().visits() <= 1024);
}

#[test]
fn preparation_probe_activation_cannot_mix_verification_queries() {
    let f = fixture(AdapterKind::Nodenv, "node");
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    let first = IdentityReadBudget::probe();
    let verified = inspect_installation(f.plan.clone(), &first).unwrap();
    let second = IdentityReadBudget::probe();
    assert_eq!(
        prospective_activation(
            &f.plan.frozen,
            &[verified],
            &[],
            Digest::of_bytes(b"base"),
            &BTreeMap::new(),
            &base_env(&f.plan),
            Digest::of_bytes(b"policy"),
            &f.shell.path,
            &second
        ),
        Err("probe_verification_query_mismatch")
    );
}
/// A tool a mise, nodenv or fvm install leaves is a plain tree: the variables
/// that steered the install (private data directory, root, cache, no config,
/// no auto-install) never reach the activation, or the user's own shim of the
/// same manager (for another tool, node) would look in the private directory
/// and find nothing.
#[test]
fn an_activation_carries_none_of_the_install_time_variables_of_its_manager() {
    for (kind, tool, prefix) in [
        (AdapterKind::Mise, "python", "MISE_"),
        (AdapterKind::Nodenv, "node", "NODENV_"),
        (AdapterKind::Fvm, "flutter", "FVM_"),
    ] {
        let f = fixture(kind, tool);
        let install_only: Vec<_> = f
            .plan
            .activation_env
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        assert!(!install_only.is_empty(), "{prefix} is set at install");
        let mut fake = Fake::for_plan(&f.plan);
        let receipt = install_admitted(&f.plan, &mut fake).unwrap();
        let mut base = base_env(&f.plan);
        base.insert(format!("{prefix}USER"), "/user".into());
        let activation = activate(
            &f.plan,
            &receipt,
            Digest::of_bytes(b"base"),
            &base,
            Digest::of_bytes(b"setup"),
            &f.shell,
        )
        .unwrap();
        // The worker's own variable stays; none of the install's is added.
        assert_eq!(activation.environment[&format!("{prefix}USER")], "/user");
        for key in install_only {
            assert!(
                !activation.environment.contains_key(&key) || base.contains_key(&key),
                "{key} leaked into the {tool} activation"
            );
        }
    }
}
/// An adapter cannot move the worker's task-traffic-controller scope for the
/// commands that run under its activation.
#[test]
fn an_activation_never_replaces_the_xdg_scope_of_the_worker() {
    let mut f = fixture(AdapterKind::Corepack, "pnpm");
    for var in ["XDG_STATE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME"] {
        f.plan.activation_env.insert(var.into(), "/adapter".into());
    }
    let mut fake = Fake::for_plan(&f.plan);
    let receipt = install_admitted(&f.plan, &mut fake).unwrap();
    let mut base = base_env(&f.plan);
    base.insert("XDG_STATE_HOME".into(), "/private/worker-state".into());
    let activation = activate(
        &f.plan,
        &receipt,
        Digest::of_bytes(b"base"),
        &base,
        Digest::of_bytes(b"setup"),
        &f.shell,
    )
    .unwrap();
    assert_eq!(
        activation.environment["XDG_STATE_HOME"],
        base["XDG_STATE_HOME"]
    );
    assert_eq!(
        activation.environment["XDG_CONFIG_HOME"],
        base["XDG_CONFIG_HOME"]
    );
    assert!(!activation.environment.contains_key("XDG_DATA_HOME"));
}
/// The comparison a launch and a recovery make (`current != binding.activation`,
/// "accepted execution binding changed"), across the change that made a
/// worker carry `XDG_STATE_HOME` and hand both scope variables to every
/// command: the activation is made from the worker's toolchain environment
/// and its fingerprint, neither of which holds a scope variable, so a binding
/// accepted before is the one computed after. The command still gets the
/// worker's present scope.
#[test]
fn an_accepted_binding_stays_valid_when_the_worker_gains_scope_variables() {
    use crate::toolchain::contract::ExecutionBinding;
    use crate::toolchain::profile::Profile;
    let f = fixture(AdapterKind::Corepack, "pnpm");
    let mut fake = Fake::for_plan(&f.plan);
    let receipt = install_admitted(&f.plan, &mut fake).unwrap();
    let state = crate::test_tmp::tempdir().unwrap();
    let mut before = base_env(&f.plan);
    before.remove("XDG_CONFIG_HOME");
    let mut after = before.clone();
    after.insert("XDG_STATE_HOME".into(), "/private/worker-state".into());
    after.insert("XDG_CONFIG_HOME".into(), "/private/worker-config".into());
    let activation_of = |worker: &BTreeMap<String, String>| {
        let profile = Profile::load(state.path(), worker).unwrap();
        let activation = activate(
            &f.plan,
            &receipt,
            profile.startup_report().profile_fingerprint,
            profile.environment(),
            Digest::of_bytes(b"setup"),
            &f.shell,
        )
        .unwrap();
        (profile, activation)
    };
    let (_, accepted) = activation_of(&before);
    let (profile, current) = activation_of(&after);
    assert_eq!(current, accepted);
    assert!(!accepted.environment.contains_key("XDG_STATE_HOME"));
    assert!(!accepted.environment.contains_key("XDG_CONFIG_HOME"));
    // What a command of the accepted binding is started with now.
    let binding = ExecutionBinding {
        activation: accepted,
    };
    let env = profile
        .command_environment(Some(&binding), &BTreeMap::new())
        .unwrap();
    assert_eq!(env["XDG_STATE_HOME"], "/private/worker-state");
    assert_eq!(env["XDG_CONFIG_HOME"], "/private/worker-config");
    assert_eq!(env["PATH"], binding.activation.environment["PATH"]);
    // An ordinary variable is part of the binding as before.
    let mut other = before.clone();
    other.insert("ORDINARY".into(), "x".into());
    assert_ne!(activation_of(&other).1, binding.activation);
}

#[test]
fn a_native_selection_adds_no_private_path_and_its_identity_is_the_receipt() {
    use crate::toolchain::contract::NativeTool;
    use crate::toolchain::versions::VersionObservation;
    let f = fixture(AdapterKind::Nodenv, "node");
    let frozen = &f.plan.frozen;
    let env = base_env(&f.plan);
    let base = Digest::of_bytes(b"base");
    let policy = Digest::of_bytes(b"policy");
    let native = |tool: &ToolId, version: &str, identity: &[u8]| NativeTool {
        tool: tool.clone(),
        version: Version::parse(version).unwrap(),
        identity: Digest::of_bytes(identity),
        rustup: None,
        bin: None,
    };
    let seen =
        |version: &str| BTreeMap::from([(f.plan.tool.clone(), VersionObservation::parse(version))]);
    let activate = |native: &[NativeTool], observed: &BTreeMap<_, _>| {
        activate_with_native(
            frozen,
            &[],
            native,
            base.clone(),
            observed,
            &env,
            policy.clone(),
            &f.shell,
        )
    };
    let node = &f.plan.tool;
    let first = activate(&[native(node, "1.2.3", b"a")], &seen("1.2.3")).unwrap();
    // The attempt uses the tool of the profile path; nothing is put before it.
    assert_eq!(first.environment, env);
    assert_eq!(
        first.installation,
        hash(&vec![(node.clone(), Digest::of_bytes(b"a"))])
    );
    // The same version from another executable is another execution identity.
    let replaced = activate(&[native(node, "1.2.3", b"b")], &seen("1.2.3")).unwrap();
    assert_ne!(replaced.installation, first.installation);
    assert_ne!(replaced.binding_digest, first.binding_digest);
    assert_ne!(replaced.execution_fingerprint, first.execution_fingerprint);
    // The profile has to report the selected version when it is activated.
    for observed in [seen("1.2.4"), BTreeMap::new()] {
        assert_eq!(
            activate(&[native(node, "1.2.3", b"a")], &observed),
            Err("activation_native_mismatch")
        );
    }
    // A native tool stands only for its own selection, at its version, once.
    let other = ToolId::parse("go").unwrap();
    for (tools, observed) in [
        (vec![native(node, "1.2.4", b"a")], seen("1.2.4")),
        (
            vec![native(&other, "1.2.3", b"a")],
            BTreeMap::from([(other.clone(), VersionObservation::parse("1.2.3"))]),
        ),
    ] {
        assert_eq!(
            activate(&tools, &observed),
            Err("activation_native_mismatch")
        );
    }
    for tools in [
        vec![],
        vec![native(node, "1.2.3", b"a"), native(node, "1.2.3", b"a")],
    ] {
        assert_eq!(
            activate(&tools, &seen("1.2.3")),
            Err("complete_activation_set_required")
        );
    }
    // A managed install and a native tool cannot both claim one selection.
    let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert_eq!(
        activate_with_native(
            frozen,
            &[(&f.plan, &receipt)],
            &[native(node, "1.2.3", b"a")],
            base.clone(),
            &seen("1.2.3"),
            &env,
            policy.clone(),
            &f.shell,
        ),
        Err("complete_activation_set_required")
    );
}

/// An install whose directory also gets `ships`, as a real one arrives with
/// more programs than the tool itself (the receipt covers them).
struct Shipping<'a> {
    inner: Fake,
    bin: PathBuf,
    ships: &'a [&'a str],
}
impl AdmittedExecutor for Shipping<'_> {
    fn execute(&mut self, command: &CommandSpec) -> Result<CommandOutput> {
        let output = self.inner.execute(command)?;
        for program in self.ships {
            executable(&self.bin.join(program), b"shipped with the managed tool");
        }
        Ok(output)
    }
}
/// One contract of two pins: `managed` installed by its adapter (with `ships`
/// beside it), `native` served by the profile. Returns the contract, the
/// managed plan and its receipt.
fn managed_beside_native(
    f: &Fixture,
    kind: AdapterKind,
    managed: &str,
    native: &str,
    ships: &[&str],
) -> (FrozenToolchains, InstallPlan, InstallationReceipt) {
    let state = f.plan.root.parent().unwrap();
    let scope = Scope::project("");
    let declarations = [managed, native].map(|tool| Declaration {
        tool: ToolId::parse(tool).unwrap(),
        constraint: Constraint::parse("1.2.3").unwrap(),
        scope: scope.clone(),
        location: Location {
            path: "captured".into(),
            first_line: 1,
            last_line: 1,
        },
    });
    let initial = FrozenToolchains::freeze(
        Digest::of_bytes(b"source"),
        Digest::of_bytes(b"profile"),
        scope,
        &declarations,
        &[],
        &BTreeMap::new(),
        MatchPolicy::Exact,
    )
    .unwrap();
    let evidence = |tool: &str| ResolutionEvidence {
        contract: initial.digest(),
        tool: ToolId::parse(tool).unwrap(),
        concrete: Version::parse("1.2.3").unwrap(),
        catalog: Digest::of_bytes(b"catalog"),
        resolved_inputs: BTreeMap::new(),
    };
    let managed = evidence(managed);
    let frozen = resolve(&resolve(&initial, &managed).unwrap(), &evidence(native)).unwrap();
    let host = HostTools {
        manager: f.plan.external[0].clone(),
        dependencies: f.plan.external[1..].to_vec(),
        search_path: vec![f.plan.external[0].path.parent().unwrap().into()],
        rust_host: "aarch64-apple-darwin".into(),
    };
    let plan = plan(kind, &frozen, &managed.tool, &managed, state, &host).unwrap();
    let receipt = install_admitted(
        &plan,
        &mut Shipping {
            inner: Fake::for_plan(&plan),
            bin: plan.activation_bin.clone(),
            ships,
        },
    )
    .unwrap();
    (frozen, plan, receipt)
}

/// Every managed directory goes before the profile path, where the native
/// tool was measured. A managed install that ships a program of a native tool
/// would therefore run in its place: the activation is refused, and accepted
/// only while no managed directory holds such a program.
#[test]
fn a_managed_install_that_would_run_in_place_of_a_native_tool_is_refused() {
    use crate::toolchain::contract::NativeTool;
    use crate::toolchain::versions::VersionObservation;
    for (kind, managed, native, programs) in [
        // npm, npx and corepack come in the directory of a node install.
        (AdapterKind::Nodenv, "node", "npm", vec!["npm"]),
        // The flutter SDK has its own dart.
        (AdapterKind::Fvm, "flutter", "dart", vec!["dart"]),
        (AdapterKind::Nodenv, "node", "rust", vec!["rustc", "cargo"]),
        (AdapterKind::Nodenv, "node", "xcode", vec!["xcodebuild"]),
        // A tool no profile probe stands for is started by its own name.
        (AdapterKind::Nodenv, "node", "python", vec!["python"]),
    ] {
        let tool = ToolId::parse(native).unwrap();
        let served = [NativeTool {
            tool: tool.clone(),
            version: Version::parse("1.2.3").unwrap(),
            identity: Digest::of_bytes(b"measured on the profile path"),
            rustup: None,
            bin: None,
        }];
        let activate = |f: &Fixture,
                        frozen: &FrozenToolchains,
                        plan: &InstallPlan,
                        receipt: &InstallationReceipt| {
            activate_with_native(
                frozen,
                &[(plan, receipt)],
                &served,
                Digest::of_bytes(b"base"),
                &BTreeMap::from([(tool.clone(), VersionObservation::parse("1.2.3"))]),
                &base_env(plan),
                Digest::of_bytes(b"policy"),
                &f.shell,
            )
        };
        // No overlap (npx and corepack are not npm): the managed directory
        // first, then the profile path, on which the native tool is the first
        // of its name.
        let f = fixture(kind, managed);
        let (frozen, plan, receipt) =
            managed_beside_native(&f, kind, managed, native, &["npx", "corepack"]);
        let accepted = activate(&f, &frozen, &plan, &receipt)
            .unwrap_or_else(|e| panic!("{managed}+{native}: {e}"));
        assert_eq!(
            accepted.environment["PATH"],
            format!(
                "{}:{}",
                text(&plan.activation_bin).unwrap(),
                base_env(&plan)["PATH"]
            ),
            "{managed}+{native}"
        );
        // Both stand in the identity, by tool, whichever way they are served.
        let mut receipts = vec![
            (plan.tool.clone(), receipt.digest()),
            (tool.clone(), served[0].identity.clone()),
        ];
        receipts.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(accepted.installation, hash(&receipts));
        assert_eq!(shadowed_native(&served, &[&plan]), None);
        // The read-only forecast of this activation is this activation.
        let budget = IdentityReadBudget::probe();
        let verified = inspect_installation(plan.clone(), &budget).unwrap();
        let forecast = |native: &[NativeTool]| {
            prospective_activation(
                &frozen,
                std::slice::from_ref(&verified),
                native,
                Digest::of_bytes(b"base"),
                &BTreeMap::from([(tool.clone(), VersionObservation::parse("1.2.3"))]),
                &base_env(&plan),
                Digest::of_bytes(b"policy"),
                &f.shell.path,
                &budget,
            )
        };
        assert_eq!(forecast(&served).as_ref(), Ok(&accepted));
        assert_eq!(forecast(&[]), Err("complete_activation_set_required"));
        unseal_install(&plan);
        for program in programs {
            // What a shell would not start does not stand in the way.
            let shipped = plan.activation_bin.join(program);
            fs::create_dir(&shipped).unwrap();
            assert_eq!(shadowed_native(&served, &[&plan]), None, "{program}");
            fs::remove_dir(&shipped).unwrap();
            fs::write(&shipped, b"data").unwrap();
            fs::set_permissions(&shipped, fs::Permissions::from_mode(0o600)).unwrap();
            assert_eq!(shadowed_native(&served, &[&plan]), None, "{program}");
            fs::remove_file(&shipped).unwrap();
            // An install that came with the program: it would be the one run.
            let f = fixture(kind, managed);
            let (frozen, plan, receipt) =
                managed_beside_native(&f, kind, managed, native, &[program]);
            assert_eq!(
                activate(&f, &frozen, &plan, &receipt),
                Err("activation_native_mismatch"),
                "{managed} ships {program}"
            );
            let said = shadowed_native(&served, &[&plan]).unwrap();
            assert!(
                said.contains(&format!("native {native} 1.2.3"))
                    && said.contains(&format!("managed {managed} install has its own {program}")),
                "{said}"
            );
            // Under the managed tool's own selection the program is that
            // tool: with nothing native, nothing is refused.
            assert_eq!(shadowed_native(&[], &[&plan]), None);
        }
    }
}
#[test]
fn a_detected_rustup_toolchain_goes_first_on_the_path_and_is_named() {
    use crate::toolchain::contract::NativeTool;
    use crate::toolchain::versions::VersionObservation;
    let f = fixture(AdapterKind::Rustup, "rust");
    let frozen = &f.plan.frozen;
    let env = base_env(&f.plan);
    let selected = f.plan.version.clone();
    let bin = PathBuf::from("/fake-rustup/toolchains/x-host/bin");
    let detected = NativeTool {
        tool: f.plan.tool.clone(),
        version: selected.clone(),
        identity: Digest::of_bytes(b"detected"),
        rustup: Some((bin.clone(), "x-host".into())),
        bin: None,
    };
    // The profile's own rust is another version: the toolchain still serves.
    let observed = BTreeMap::from([(f.plan.tool.clone(), VersionObservation::parse("9.9.9"))]);
    let activate = |native: &[NativeTool]| {
        activate_with_native(
            frozen,
            &[],
            native,
            Digest::of_bytes(b"base"),
            &observed,
            &env,
            Digest::of_bytes(b"policy"),
            &f.shell,
        )
    };
    let receipt = activate(std::slice::from_ref(&detected)).unwrap();
    let path = &receipt.environment["PATH"];
    assert!(path.starts_with(&format!("{}:", bin.display())), "{path}");
    assert_eq!(receipt.environment["RUSTUP_TOOLCHAIN"], "x-host");
    // A tool of the profile path at another version is no match.
    let plain = NativeTool {
        rustup: None,
        bin: None,
        ..detected.clone()
    };
    assert_eq!(activate(&[plain]), Err("activation_native_mismatch"));
    // A relative bin is refused.
    let relative = NativeTool {
        rustup: Some(("bin".into(), "x-host".into())),
        bin: None,
        ..detected
    };
    assert_eq!(activate(&[relative]), Err("activation_native_mismatch"));
}
#[test]
fn a_detected_manager_install_goes_first_on_the_path() {
    use crate::toolchain::contract::NativeTool;
    use crate::toolchain::versions::VersionObservation;
    let f = fixture(AdapterKind::Nodenv, "node");
    let frozen = &f.plan.frozen;
    let env = base_env(&f.plan);
    let bin = PathBuf::from("/fake-nodenv/versions/20.11.1/bin");
    let detected = NativeTool {
        tool: f.plan.tool.clone(),
        version: f.plan.version.clone(),
        identity: Digest::of_bytes(b"detected"),
        rustup: None,
        bin: Some(bin.clone()),
    };
    // The profile's own node is another version: the install still serves.
    let observed = BTreeMap::from([(f.plan.tool.clone(), VersionObservation::parse("9.9.9"))]);
    let activate = |native: &[NativeTool]| {
        activate_with_native(
            frozen,
            &[],
            native,
            Digest::of_bytes(b"base"),
            &observed,
            &env,
            Digest::of_bytes(b"policy"),
            &f.shell,
        )
    };
    let receipt = activate(std::slice::from_ref(&detected)).unwrap();
    let path = &receipt.environment["PATH"];
    assert!(path.starts_with(&format!("{}:", bin.display())), "{path}");
    assert!(!receipt.environment.contains_key("RUSTUP_TOOLCHAIN"));
    let relative = NativeTool {
        bin: Some("bin".into()),
        ..detected
    };
    assert_eq!(activate(&[relative]), Err("activation_native_mismatch"));
}

/// A real mise is about 50 MB, more than the 16 MiB a probe reads of one
/// file: the manager is read under its own cap, outside the shared budget,
/// once per probe; every other file keeps the shared bounds (spec 22.1).
#[test]
fn preparation_probe_reads_a_large_manager_under_its_own_cap() {
    let large = 50 * 1024 * 1024;
    let f = fixture_with(
        AdapterKind::Mise,
        "python",
        "aarch64-apple-darwin",
        &[("manager", large)],
    );
    assert_eq!(f.plan.external[0].size, large);
    let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    let budget = IdentityReadBudget::probe();
    // Planning under the probe budget reads the manager as well.
    let (evidence, state, host) = &f.made;
    let planned = plan_with_limit(
        AdapterKind::Mise,
        &f.plan.frozen,
        &f.plan.tool,
        evidence,
        state,
        host,
        &budget,
    )
    .unwrap();
    assert_eq!(planned.key(), f.plan.key());
    let verified = inspect_installation(f.plan.clone(), &budget).unwrap();
    assert_eq!(verified.digest(), hash(&(&f.plan.key(), &receipt.digest())));
    // The shared pool paid for none of the manager's bytes.
    assert!(64 * 1024 * 1024 - budget.remaining.get() < 16 * 1024 * 1024);
    // A second look in the same probe reads it no more.
    let left = budget.manager_remaining.get();
    assert_eq!(
        super::probe::capture_manager(&f.plan.external[0].path, &budget).unwrap(),
        f.plan.external[0]
    );
    assert_eq!(budget.manager_remaining.get(), left);
    drop(verified);
    budget.finish().unwrap();
    // A dependency as large is still refused by the shared bounds.
    let f = fixture_with(
        AdapterKind::Mise,
        "python",
        "aarch64-apple-darwin",
        &[("node", large)],
    );
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert!(inspect_installation(f.plan.clone(), &IdentityReadBudget::probe()).is_err());
    // And a manager above its own cap is refused.
    let over = super::MAX_PROBE_MANAGER_BYTES + 1;
    let f = fixture_with(
        AdapterKind::Mise,
        "python",
        "aarch64-apple-darwin",
        &[("manager", over)],
    );
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert!(inspect_installation(f.plan.clone(), &IdentityReadBudget::probe()).is_err());
}
/// Runs each command for real, with exactly the plan's environment.
struct Spawn;
impl AdmittedExecutor for Spawn {
    fn execute(&mut self, command: &CommandSpec) -> Result<CommandOutput> {
        let out = std::process::Command::new(&command.program)
            .args(&command.argv)
            .env_clear()
            .envs(&command.env)
            .current_dir(&command.cwd)
            .output()
            .map_err(|_| "spawn")?;
        Ok(CommandOutput {
            success: out.status.success(),
            stdout: out.stdout,
        })
    }
}
/// A fake rust toolchain whose `cargo install --locked --root R NAME`
/// writes the script `R/bin/NAME`, and fills CARGO_HOME and the target
/// directory as a real build would.
fn fake_rust(dir: &Path) -> HostTools {
    let bin = dir.join("toolchain-bin");
    executable(
        &bin.join("cargo"),
        br#"#!/bin/sh
[ "$1" = install ] && [ "$2" = --locked ] && [ "$3" = --root ] || exit 3
mkdir -p "$4/bin" "$CARGO_HOME/registry" "$CARGO_TARGET_DIR" || exit 4
echo junk > "$CARGO_HOME/registry/index"
echo junk > "$CARGO_TARGET_DIR/build"
printf '#!/bin/sh\necho installed-%s\n' "$5" > "$4/bin/$5"
chmod 700 "$4/bin/$5"
"#,
    );
    executable(&bin.join("rustc"), b"#!/bin/sh\necho rustc\n");
    HostTools {
        manager: FileIdentity::capture(&bin.join("cargo")).unwrap(),
        dependencies: vec![FileIdentity::capture(&bin.join("rustc")).unwrap()],
        search_path: vec![bin, "/usr/bin".into(), "/bin".into()],
        rust_host: String::new(),
    }
}
#[test]
fn a_missing_cargo_tool_is_installed_into_a_private_root_and_put_on_path() {
    let f = fixture(AdapterKind::Rustup, "rust");
    let (evidence, state, _) = &f.made;
    let host = fake_rust(state);
    let tool = ToolId::parse("cargo-fake").unwrap();
    let plan = plan(
        AdapterKind::Cargo,
        &f.plan.frozen,
        &tool,
        evidence,
        state,
        &host,
    )
    .unwrap();
    assert!(plan.root.starts_with(state));
    assert_eq!(
        plan.commands[0].env["CARGO_HOME"],
        text(&plan.root.join("cargo")).unwrap()
    );
    assert_eq!(detect(&plan), Availability::Missing);
    let receipt = install_admitted(&plan, &mut Spawn).unwrap();
    assert_eq!(
        detect(&plan),
        Availability::Installed(Box::new(receipt.clone()))
    );
    // Only the executable stays: the registry and the build are gone.
    assert_eq!(fs::read_dir(plan.root.join("cargo")).unwrap().count(), 0);
    assert_eq!(fs::read_dir(plan.root.join("tmp")).unwrap().count(), 0);
    let base = ActivationReceipt {
        base_profile: Digest::of_bytes(b"p"),
        frozen: f.plan.frozen.digest(),
        setup_policy: Digest::of_bytes(b"s"),
        installation: Digest::of_bytes(b"i"),
        environment: BTreeMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
        shell: f.shell.clone(),
        binding_digest: Digest::of_bytes(b"b"),
        execution_fingerprint: Digest::of_bytes(b"e"),
        tools: Default::default(),
    };
    let activated = with_setup_tools(base.clone(), &[(&plan, &receipt)]).unwrap();
    assert_ne!(activated.execution_fingerprint, base.execution_fingerprint);
    let path = &activated.environment["PATH"];
    assert!(path.starts_with(plan.payload.join("bin").to_str().unwrap()));
    let out = std::process::Command::new("/bin/sh")
        .args(["-c", "cargo-fake"])
        .env_clear()
        .env("PATH", path)
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "installed-cargo-fake"
    );
    // Another rustc is another root.
    let mut other = host.clone();
    other.dependencies[0].digest = Digest::of_bytes(b"another rustc");
    let again = cargo_plan(&f.plan.frozen, &tool, &evidence.concrete, state, &other).unwrap();
    assert_ne!(again.root, plan.root);
    assert_eq!(
        cargo_plan(
            &f.plan.frozen,
            &ToolId::parse("protoc").unwrap(),
            &evidence.concrete,
            state,
            &host
        ),
        Err("manual_required_unsupported_adapter_tool")
    );
}
/// #220 L2: a failed `cargo install` leaves no registry or build behind.
#[test]
fn a_failed_cargo_install_leaves_no_registry_or_build() {
    let f = fixture(AdapterKind::Rustup, "rust");
    let (evidence, state, _) = &f.made;
    let host = fake_rust(state);
    executable(
        &host.manager.path,
        br#"#!/bin/sh
mkdir -p "$CARGO_HOME/registry" "$CARGO_TARGET_DIR" || exit 4
echo junk > "$CARGO_HOME/registry/index"
echo junk > "$CARGO_TARGET_DIR/build"
exit 101
"#,
    );
    let host = HostTools {
        manager: FileIdentity::capture(&host.manager.path).unwrap(),
        ..host
    };
    let tool = ToolId::parse("cargo-fake").unwrap();
    let plan = plan(
        AdapterKind::Cargo,
        &f.plan.frozen,
        &tool,
        evidence,
        state,
        &host,
    )
    .unwrap();
    assert!(install_admitted(&plan, &mut Spawn).is_err());
    assert!(!plan.root.join("cargo").exists());
    assert!(!plan.root.join("tmp").exists());
}

/// Every regular file and directory below `top`, not following links.
fn entries_below(top: &Path) -> Vec<(PathBuf, u32)> {
    let mut out = vec![];
    let mut todo = vec![top.to_path_buf()];
    while let Some(path) = todo.pop() {
        let m = fs::symlink_metadata(&path).unwrap();
        if m.is_dir() {
            for e in fs::read_dir(&path).unwrap() {
                todo.push(e.unwrap().path());
            }
        }
        if m.is_dir() || m.is_file() {
            out.push((path, m.mode() & 0o7777));
        }
    }
    out
}
/// What an install made before sealing looks like: everything writable by
/// its owner.
fn unseal(top: &Path) {
    for (path, mode) in entries_below(top) {
        fs::set_permissions(&path, fs::Permissions::from_mode(mode | 0o200)).unwrap();
    }
}
fn sealed_tops(plan: &InstallPlan) -> Vec<PathBuf> {
    let mut tops = vec![plan.payload.clone()];
    if plan.kind == AdapterKind::Corepack {
        tops.push(plan.activation_bin.clone());
    }
    tops
}
fn writable_entries(plan: &InstallPlan) -> Vec<PathBuf> {
    sealed_tops(plan)
        .iter()
        .flat_map(|top| entries_below(top))
        .filter(|(_, mode)| mode & 0o222 != 0)
        .map(|(path, _)| path)
        .collect()
}
/// A task that runs an installed tool cannot write into the install: a
/// finished install is sealed (no write bit anywhere in what its receipt
/// names), the root keeps its private mode, and the receipt still verifies.
#[test]
fn a_finished_install_is_sealed_so_a_task_cannot_write_into_it() {
    for (kind, tool) in [
        (AdapterKind::Nodenv, "node"),
        (AdapterKind::Rustup, "rust"),
        (AdapterKind::Mise, "python"),
        (AdapterKind::Corepack, "pnpm"),
    ] {
        let f = fixture(kind, tool);
        let p = &f.plan;
        let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
        assert_eq!(writable_entries(p), Vec::<PathBuf>::new(), "{tool}");
        assert_eq!(fs::metadata(&p.root).unwrap().mode() & 0o777, 0o700);
        receipt.validate(p).unwrap();
        // What a Python run by a task does with its bytecode cache, and an
        // in-place rewrite of an installed file.
        let program = &p.probes[0].1.program;
        let cache = program.parent().unwrap().join("__pycache__");
        // Root writes through any mode: the refusal is only asserted for
        // the user the worker runs as (never root in practice).
        let as_root = rustix::process::geteuid().is_root();
        let denied = |r: std::io::Result<()>| {
            if !as_root {
                assert_eq!(
                    r.unwrap_err().kind(),
                    std::io::ErrorKind::PermissionDenied,
                    "{tool}"
                )
            }
        };
        if !as_root {
            denied(fs::create_dir(&cache));
            denied(fs::write(p.payload.join("added.pyc"), b"x"));
            denied(OpenOptions::new().write(true).open(program).map(|_| ()));
        }
        receipt.validate(p).unwrap();
        assert_eq!(detect(p), Availability::Installed(Box::new(receipt)));
    }
}
/// An archive that brings group writable files (python-build-standalone does)
/// still installs: the install is sealed before its tree identity is taken,
/// so the tree check that refuses group and other write passes, for a sealed
/// kind and for Flutter's SDK (which keeps its owner write bits).
#[test]
fn an_archive_with_group_writable_files_installs_and_verifies() {
    for (kind, tool) in [
        (AdapterKind::Mise, "python"),
        (AdapterKind::Nodenv, "node"),
        (AdapterKind::Fvm, "flutter"),
    ] {
        let f = fixture(kind, tool);
        let p = &f.plan;
        let mut fake = Fake::for_plan(p);
        fake.group_writable = true;
        let receipt = install_admitted(p, &mut fake).unwrap();
        let group_or_other = entries_below(&p.payload)
            .into_iter()
            .filter(|(_, mode)| mode & 0o022 != 0)
            .count();
        assert_eq!(group_or_other, 0, "{kind:?}");
        receipt.validate(p).unwrap();
        assert_eq!(detect(p), Availability::Installed(Box::new(receipt)));
    }
}
/// Fvm only clears group and other write, and the payload its own tool made
/// is 0755: group-writable files inside it are still cleared (the walk is not
/// cut short by a top that has no bit to clear).
#[test]
fn a_private_payload_with_group_writable_files_inside_is_cleared() {
    for (kind, tool) in [(AdapterKind::Fvm, "flutter"), (AdapterKind::Mise, "python")] {
        let f = fixture(kind, tool);
        let p = &f.plan;
        let mut fake = Fake::for_plan(p);
        fake.group_writable = true;
        fake.private_payload = true;
        let receipt = install_admitted(p, &mut fake).unwrap();
        assert!(
            entries_below(&p.payload)
                .iter()
                .all(|(_, m)| m & 0o022 == 0),
            "{kind:?}"
        );
        receipt.validate(p).unwrap();
    }
}
/// The seal of an fvm install does not enter Flutter's cache (the tree does
/// not look there either); only the cache directory itself loses group and
/// other write.
#[test]
fn sealing_an_fvm_install_does_not_enter_flutters_cache() {
    let f = fixture(AdapterKind::Fvm, "flutter");
    let p = &f.plan;
    install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    let (_, cache) = flutter_sdk(p);
    fs::create_dir_all(cache.join("artifacts")).unwrap();
    fs::write(cache.join("artifacts/blob"), b"x").unwrap();
    fs::set_permissions(
        cache.join("artifacts/blob"),
        fs::Permissions::from_mode(0o666),
    )
    .unwrap();
    fs::set_permissions(cache.join("artifacts"), fs::Permissions::from_mode(0o777)).unwrap();
    fs::set_permissions(&cache, fs::Permissions::from_mode(0o775)).unwrap();
    seal_installation(p).unwrap();
    let mode = |path: &Path| fs::symlink_metadata(path).unwrap().mode() & 0o7777;
    assert_eq!(mode(&cache) & 0o022, 0);
    assert_eq!(mode(&cache.join("artifacts")), 0o777);
    assert_eq!(mode(&cache.join("artifacts/blob")), 0o666);
}
/// Flutter's SDK writes its own `bin/cache` on every command: it is not
/// sealed (it could not run at all).
#[test]
fn a_flutter_sdk_is_not_sealed() {
    let f = fixture(AdapterKind::Fvm, "flutter");
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    assert_ne!(writable_entries(&f.plan), Vec::<PathBuf>::new());
}
/// An install made by a version that did not seal is sealed by its next
/// verification: only modes change, so it is not drift and its receipt
/// stays the same. A sealed tree is left as it is.
#[test]
fn an_install_made_before_sealing_is_sealed_without_being_drift() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let p = &f.plan;
    let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    unseal(&p.payload);
    assert_ne!(writable_entries(p), Vec::<PathBuf>::new());
    receipt.validate(p).unwrap();
    seal_installation(p).unwrap();
    assert_eq!(writable_entries(p), Vec::<PathBuf>::new());
    receipt.validate(p).unwrap();
    assert_eq!(
        detect(p),
        Availability::Installed(Box::new(receipt.clone()))
    );
    // The change times: a chmod would move them.
    let ctimes = || {
        entries_below(&p.payload)
            .into_iter()
            .map(|(path, _)| {
                let m = fs::symlink_metadata(&path).unwrap();
                (m.ctime(), m.ctime_nsec())
            })
            .collect::<Vec<_>>()
    };
    let before = ctimes();
    seal_installation(p).unwrap();
    let after = ctimes();
    assert_eq!(before, after, "sealing a sealed tree changes nothing");
    // A tree a task did write into is drift, as before.
    unseal(&p.payload);
    fs::write(p.payload.join("added.pyc"), b"x").unwrap();
    assert_eq!(receipt.validate(p), Err("installation_tree_drift"));
    assert!(modified_installation("installation_tree_drift"));
    assert!(!modified_installation("installation_receipt_mismatch"));
    assert!(!modified_installation("external_identity_changed"));
}
/// An installer that sealed the tree and stopped before its receipt
/// leaves a root the next installer clears: the sealed directories move
/// into the trash and go, and the install is made again.
#[test]
fn a_sealed_root_without_a_receipt_is_cleared_and_installed_again() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let p = &f.plan;
    install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    fs::remove_file(p.root.join("receipt.json")).unwrap();
    assert_eq!(detect(p), Availability::Unknown(UNRECEIPTED));
    let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    receipt.validate(p).unwrap();
    assert_eq!(trash(p.root.parent().unwrap()), Vec::<String>::new());
    assert_eq!(writable_entries(p), Vec::<PathBuf>::new());
}
/// The removal of a root (spec 25.7 (b)) works on a sealed install and
/// leaves no trash.
#[test]
fn a_sealed_root_is_evicted_completely() {
    let f = fixture(AdapterKind::Corepack, "pnpm");
    let p = &f.plan;
    install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    assert_eq!(writable_entries(p), Vec::<PathBuf>::new());
    let toolchains = p.root.parent().unwrap();
    let name = p.root.file_name().unwrap().to_str().unwrap();
    // A claim that is not the one read any more renames nothing.
    assert_eq!(evict_root(toolchains, name, || false), Err(STALE_CLAIM));
    assert!(p.root.join("receipt.json").exists());
    assert_eq!(evict_root(toolchains, name, || true), Ok(true));
    assert!(!p.root.exists());
    assert_eq!(trash(toolchains), Vec::<String>::new());
    // Removed already (by another remover): nothing to do, not a failure.
    assert_eq!(evict_root(toolchains, name, || true), Ok(false));
}

/// Give back the write bits a finished install took away, for the tests that
/// change an installed tree on purpose (what a task cannot do any more).
fn unseal_install(plan: &InstallPlan) {
    for top in sealed_tops(plan) {
        if fs::symlink_metadata(&top).is_ok_and(|m| m.is_dir()) {
            unseal(&top);
        }
    }
}

/// The SDK of `plan` (fvm) and its `bin/cache`.
fn flutter_sdk(plan: &InstallPlan) -> (PathBuf, PathBuf) {
    let sdk = plan.payload.join("versions").join(plan.version.to_string());
    let cache = sdk.join("bin").join("cache");
    (sdk, cache)
}
/// Flutter writes into `versions/<v>/bin/cache` on every command (its
/// lockfile, stamps, downloaded artifacts): that is not drift, by the
/// verification of a consumer and by the preparation probe, and is not a
/// modified install. Anything else in the SDK still is.
#[test]
fn writing_into_flutters_own_cache_is_not_drift_but_the_rest_of_the_sdk_is() {
    let f = fixture(AdapterKind::Fvm, "flutter");
    let p = &f.plan;
    let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    let (sdk, cache) = flutter_sdk(p);
    assert!(sdk.join("bin").is_dir(), "{sdk:?}");
    fs::create_dir_all(cache.join("artifacts/engine")).unwrap();
    fs::write(cache.join("lockfile"), b"").unwrap();
    fs::write(cache.join("artifacts/engine/downloaded"), b"engine").unwrap();
    receipt.validate(p).unwrap();
    assert_eq!(
        detect(p),
        Availability::Installed(Box::new(receipt.clone()))
    );
    inspect_installation(p.clone(), &IdentityReadBudget::probe()).unwrap();
    // Flutter also replaces and removes what it put there.
    fs::write(cache.join("lockfile"), b"held").unwrap();
    fs::remove_file(cache.join("artifacts/engine/downloaded")).unwrap();
    receipt.validate(p).unwrap();
    fs::remove_dir_all(&cache).unwrap();
    receipt.validate(p).unwrap();
    // Not a cache of another directory, nor a file beside the cache.
    fs::write(sdk.join("bin/cached"), b"x").unwrap();
    let e = receipt.validate(p).unwrap_err();
    assert_eq!(e, "installation_tree_drift");
    assert!(modified_installation(e));
    assert_eq!(
        inspect_installation(p.clone(), &IdentityReadBudget::probe()).err(),
        Some("installation_tree_drift")
    );
}
/// A receipt written before Flutter's cache was left out lists what was in
/// `bin/cache` then: it is compared under today's rule (not written again,
/// its digest unchanged), so the change of the rule is no drift, and what
/// the cache holds now does not matter either.
#[test]
fn a_flutter_receipt_that_lists_its_cache_is_compared_without_it() {
    let f = fixture(AdapterKind::Fvm, "flutter");
    let p = &f.plan;
    let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    let (_, cache) = flutter_sdk(p);
    fs::create_dir_all(&cache).unwrap();
    fs::write(cache.join("flutter.version.json"), b"{}").unwrap();
    let mut old = receipt.clone();
    old.tree.directories.push(cache.clone());
    old.tree
        .files
        .push(FileIdentity::capture(&cache.join("flutter.version.json")).unwrap());
    old.tree.files.sort_by(|a, b| a.path.cmp(&b.path));
    old.tree.directories.sort();
    assert_ne!(old.digest(), receipt.digest());
    let path = p.root.join("receipt.json");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
    old.validate(p).unwrap();
    assert_eq!(detect(p), Availability::Installed(Box::new(old.clone())));
    inspect_installation(p.clone(), &IdentityReadBudget::probe()).unwrap();
    fs::write(cache.join("flutter.version.json"), b"{\"changed\":1}").unwrap();
    old.validate(p).unwrap();
    // The same left-out rule is the fvm adapter's only: elsewhere a
    // `versions/x/bin/cache` is an ordinary part of the install.
    let node = fixture(AdapterKind::Nodenv, "node");
    assert!(!node
        .plan
        .uncovered(&node.plan.payload.join("versions/1/bin/cache")));
    assert!(p.uncovered(&cache.join("x")));
    assert!(!p.uncovered(&cache.parent().unwrap().join("other")));
}
/// Only a path that is gone counts as a change of the install; a look that
/// fails for another reason (here a directory that cannot be searched)
/// fails the verification without calling it modified.
#[test]
fn an_unreadable_path_is_not_a_modified_install() {
    if rustix::process::geteuid().is_root() {
        // Root searches any directory: nothing to refuse.
        return;
    }
    let f = fixture(AdapterKind::Nodenv, "node");
    let p = &f.plan;
    let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    let dir = p.probes[0].1.program.parent().unwrap().to_path_buf();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o400)).unwrap();
    let e = receipt.validate(p).unwrap_err();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).unwrap();
    assert!(!modified_installation(e), "{e}");
    receipt.validate(p).unwrap();
    // A removed file is.
    unseal_install(p);
    fs::remove_file(&p.probes[0].1.program).unwrap();
    let e = receipt.validate(p).unwrap_err();
    assert!(modified_installation(e), "{e}");
}
/// Sealing never changes the mode of something a link names: a link (or a
/// name swapped for a link) is left as it is, and so is its target.
#[test]
fn sealing_does_not_follow_a_link_to_outside() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let p = &f.plan;
    install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    unseal_install(p);
    let outside = f._temp.path().join("outside");
    fs::write(&outside, b"not the install's").unwrap();
    fs::set_permissions(&outside, fs::Permissions::from_mode(0o644)).unwrap();
    let program = &p.probes[0].1.program;
    let name = program.parent().unwrap().join("swapped");
    symlink(&outside, &name).unwrap();
    seal_installation(p).unwrap();
    assert_eq!(fs::metadata(&outside).unwrap().mode() & 0o777, 0o644);
    assert_eq!(writable_entries(p), Vec::<PathBuf>::new());
}

/// Sealing changes a mode through the descriptor it opened, never by the
/// name: an entry swapped for a link to outside between the open and the
/// mode change leaves the outside file as it is, and the file that was
/// opened (now under another name) is the one sealed.
#[test]
fn sealing_changes_the_opened_file_not_what_its_name_is_by_then() {
    use std::ffi::{CStr, CString};
    let f = fixture(AdapterKind::Nodenv, "node");
    let p = &f.plan;
    install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    unseal_install(p);
    let outside = f._temp.path().join("outside");
    fs::write(&outside, b"not the install's").unwrap();
    fs::set_permissions(&outside, fs::Permissions::from_mode(0o644)).unwrap();
    let program = p.probes[0].1.program.clone();
    let away = program.with_file_name("moved-away");
    assert_ne!(fs::metadata(&program).unwrap().mode() & 0o200, 0);
    let target = CString::new(program.file_name().unwrap().to_str().unwrap().as_bytes()).unwrap();
    let (from, to, link) = (program.clone(), away.clone(), outside.clone());
    let mut swapped = false;
    SEAL_OPENED.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |name: &CStr| {
            if !swapped && name == target.as_c_str() {
                fs::rename(&from, &to).unwrap();
                symlink(&link, &from).unwrap();
                swapped = true;
            }
        }));
    });
    let sealed = seal_installation(p);
    SEAL_OPENED.with(|hook| *hook.borrow_mut() = None);
    sealed.unwrap();
    assert!(fs::symlink_metadata(&program)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(fs::metadata(&outside).unwrap().mode() & 0o777, 0o644);
    assert_eq!(fs::metadata(&away).unwrap().mode() & 0o222, 0);
}

/// Flutter's cache directory is recorded and must be an owned, real
/// directory of the install's device whenever it is there: one swapped for
/// a link to elsewhere, a FIFO or a file is a modified install (by a
/// consumer's verification and by the preparation probe). Its presence is
/// not compared, so receipts that list it and receipts that do not are both
/// verified, with the cache there or not.
#[test]
fn flutters_cache_directory_must_stay_a_real_directory_whatever_the_receipt_lists() {
    let f = fixture(AdapterKind::Fvm, "flutter");
    let p = &f.plan;
    let without = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    let (_, cache) = flutter_sdk(p);
    assert!(p.flutter_cache(&cache));
    assert!(!p.uncovered(&cache));
    assert!(p.uncovered(&cache.join("lockfile")));
    assert!(!p.flutter_cache(&cache.join("lockfile")));
    fs::create_dir_all(&cache).unwrap();
    // A receipt that lists the directory (as one written with the cache
    // there does) and one that does not: both verify, with it or without it.
    let mut with = without.clone();
    with.tree.directories.push(cache.clone());
    with.tree.directories.sort();
    let path = p.root.join("receipt.json");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    for receipt in [&without, &with] {
        fs::write(&path, serde_json::to_vec(receipt).unwrap()).unwrap();
        fs::create_dir_all(&cache).unwrap();
        receipt.validate(p).unwrap();
        inspect_installation(p.clone(), &IdentityReadBudget::probe()).unwrap();
        fs::remove_dir_all(&cache).unwrap();
        receipt.validate(p).unwrap();
        inspect_installation(p.clone(), &IdentityReadBudget::probe()).unwrap();
    }
    let elsewhere = f._temp.path().join("elsewhere");
    fs::create_dir_all(&elsewhere).unwrap();
    let fifo = std::ffi::CString::new(cache.as_os_str().as_encoded_bytes()).unwrap();
    let replacements: [&dyn Fn(); 3] = [
        &|| symlink(&elsewhere, &cache).unwrap(),
        &|| fs::write(&cache, b"x").unwrap(),
        // SAFETY: a valid C string; mkfifo only makes a node there.
        &|| assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0),
    ];
    for replace in replacements {
        replace();
        for receipt in [&without, &with] {
            let e = receipt.validate(p).unwrap_err();
            assert_eq!(e, "installation_flutter_cache_replaced");
            assert!(modified_installation(e));
        }
        assert!(inspect_installation(p.clone(), &IdentityReadBudget::probe()).is_err());
        fs::remove_file(&cache).unwrap();
    }
}

/// A cache directory the preparation probe cannot open for a reason other
/// than its being replaced (here: no permission) is unreadable, not a
/// modified install.
#[test]
fn a_flutter_cache_the_probe_cannot_open_is_unreadable_not_replaced() {
    if rustix::process::geteuid().is_root() {
        return;
    }
    let f = fixture(AdapterKind::Fvm, "flutter");
    let p = &f.plan;
    install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    let (_, cache) = flutter_sdk(p);
    fs::create_dir_all(&cache).unwrap();
    inspect_installation(p.clone(), &IdentityReadBudget::probe()).unwrap();
    fs::set_permissions(&cache, fs::Permissions::from_mode(0o000)).unwrap();
    let e = inspect_installation(p.clone(), &IdentityReadBudget::probe()).err();
    fs::set_permissions(&cache, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(e, Some(UNREADABLE));
    assert!(!modified_installation(UNREADABLE));
}

/// Every look at a path of an install says the same: a path that is gone
/// (or a link where a file was) is a change, a path that cannot be read for
/// another reason is not.
#[test]
fn a_directory_that_cannot_be_listed_is_unreadable_and_a_gone_file_is_modified() {
    let f = fixture(AdapterKind::Nodenv, "node");
    let p = &f.plan;
    let receipt = install_admitted(p, &mut Fake::for_plan(p)).unwrap();
    if !rustix::process::geteuid().is_root() {
        let dir = p.probes[0].1.program.parent().unwrap().to_path_buf();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o100)).unwrap();
        let e = receipt.validate(p).unwrap_err();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).unwrap();
        assert_eq!(e, UNREADABLE);
        assert!(!modified_installation(e));
    }
    assert_eq!(in_tree(IDENTITY_GONE), "installation_tree_missing");
    assert_eq!(in_tree("identity_open"), UNREADABLE);
    assert_eq!(in_tree("identity_changed"), "identity_changed");
    assert!(modified_installation(in_tree(IDENTITY_GONE)));
}

/// Rewrite `path` with bytes of the same size and give it back its
/// modification time: only the change time tells.
fn rewrite_keeping_size_and_mtime(path: &Path, bytes: &[u8]) {
    let before = fs::metadata(path).unwrap();
    assert_eq!(before.len(), bytes.len() as u64);
    let mode = before.permissions();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(path, bytes).unwrap();
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(before.modified().unwrap()))
        .unwrap();
    fs::set_permissions(path, mode.clone()).unwrap();
    // Linux stamps the change time from a coarse clock (a few ms), so a
    // rewrite right after the file was made can keep its change time. Touch
    // the inode again until the change time moves, as a later write would.
    use std::os::unix::fs::MetadataExt;
    let ctime = |m: &fs::Metadata| (m.ctime(), m.ctime_nsec());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while ctime(&fs::metadata(path).unwrap()) == ctime(&before) {
        assert!(
            std::time::Instant::now() < deadline,
            "the change time never moved"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        fs::set_permissions(path, mode.clone()).unwrap();
    }
    let after = fs::metadata(path).unwrap();
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
    assert_eq!(after.len(), before.len());
}

#[test]
fn one_attempt_hashes_less_and_still_sees_a_changed_tool() {
    let f = fixture(AdapterKind::Mise, "node");
    let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    let attempt = |checks: &[Recheck]| {
        let before = full_hashes();
        for check in checks {
            receipt.validate_with(&f.plan, *check).unwrap();
        }
        full_hashes() - before
    };
    // Before: the poll, the activation of the preparation, and `detect` and
    // the activation before the launch each verified everything.
    let old = attempt(&[Recheck::Full; 4]);
    // Now: the activation of the preparation reads the tree again but not
    // the files outside it, and the one before the launch stands on the
    // `detect` just before it.
    let new = attempt(&[
        Recheck::Full,
        Recheck::Recent,
        Recheck::Full,
        Recheck::Unchanged,
    ]);
    assert!(new < old, "{new} complete hashes, before {old}");
    let external = f.plan.external.len() as u64;
    assert!(old - new >= 2 * external.max(1), "{old} -> {new}");

    // A file of the install changed between the preparation and the launch:
    // the check before the launch sees it.
    receipt.validate_with(&f.plan, Recheck::Full).unwrap();
    receipt.validate_with(&f.plan, Recheck::Recent).unwrap();
    unseal_install(&f.plan);
    let file = tree(&f.plan).unwrap().files[0].path.clone();
    let len = fs::metadata(&file).unwrap().len() as usize;
    rewrite_keeping_size_and_mtime(&file, &vec![b'#'; len]);
    assert_eq!(
        detect(&f.plan),
        Availability::Unknown("installation_tree_drift")
    );
    assert_eq!(
        receipt.validate_with(&f.plan, Recheck::Recent),
        Err("installation_tree_drift")
    );
}

#[test]
fn a_recent_check_sees_a_changed_manager_and_a_replaced_receipt() {
    let f = fixture(AdapterKind::Mise, "node");
    let receipt = install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    receipt.validate(&f.plan).unwrap();
    let manager = f.plan.external[0].path.clone();
    let len = fs::metadata(&manager).unwrap().len() as usize;
    rewrite_keeping_size_and_mtime(&manager, &vec![b'#'; len]);
    assert_eq!(
        receipt.validate_with(&f.plan, Recheck::Recent),
        Err("tool_identity_drift")
    );
    // A receipt written since `detect` returned the one checked.
    let g = fixture(AdapterKind::Mise, "node");
    let receipt = install_admitted(&g.plan, &mut Fake::for_plan(&g.plan)).unwrap();
    assert_eq!(receipt.validate_with(&g.plan, Recheck::Unchanged), Ok(()));
    let mut other = receipt.clone();
    other
        .probe_outputs
        .values_mut()
        .for_each(|d| *d = Digest::of_bytes(b"x"));
    assert_eq!(
        other.validate_with(&g.plan, Recheck::Unchanged),
        Err("installation_receipt_changed")
    );
}

#[test]
fn a_recent_identity_is_hashed_once_again_after_a_change_and_the_oldest_go() {
    let temp = crate::test_tmp::tempdir().unwrap();
    let dir = fs::canonicalize(temp.path()).unwrap();
    let path = dir.join("manager");
    executable(&path, b"manager-one");
    let first = FileIdentity::capture_remembered(&path).unwrap();
    let before = full_hashes();
    assert_eq!(FileIdentity::capture_recent(&path).unwrap(), first);
    assert_eq!(full_hashes(), before, "the same file is not hashed again");
    // Same size, same modification time, other bytes: the change time moved.
    rewrite_keeping_size_and_mtime(&path, b"manager-two");
    let changed = FileIdentity::capture_recent(&path).unwrap();
    assert_eq!(full_hashes(), before + 1);
    assert_ne!(changed.digest, first.digest);
    // Another size is another key too.
    executable(&path, b"manager-three");
    assert_ne!(FileIdentity::capture_recent(&path).unwrap(), changed);
    assert_eq!(full_hashes(), before + 2);
    // A link is never followed, remembered or not.
    let link = dir.join("link");
    symlink(&path, &link).unwrap();
    assert_eq!(FileIdentity::capture_recent(&link), Err(IDENTITY_GONE));
    // Never more than the limit: the oldest goes first.
    for i in 0..recent::LIMIT {
        let other = dir.join(format!("other-{i}"));
        executable(&other, b"x");
        FileIdentity::capture_remembered(&other).unwrap();
        assert!(recent::len() <= recent::LIMIT);
    }
    assert_eq!(recent::len(), recent::LIMIT);
    let before = full_hashes();
    FileIdentity::capture_recent(&path).unwrap();
    assert_eq!(full_hashes(), before + 1, "pushed out, hashed again");
    let last = dir.join(format!("other-{}", recent::LIMIT - 1));
    let before = full_hashes();
    FileIdentity::capture_recent(&last).unwrap();
    assert_eq!(full_hashes(), before);
}

fn activation_with_tools(tools: &[(&str, &[u8])]) -> ActivationReceipt {
    ActivationReceipt {
        base_profile: Digest::of_bytes(b"p"),
        frozen: Digest::of_bytes(b"f"),
        setup_policy: Digest::of_bytes(b"s"),
        installation: Digest::of_bytes(b"i"),
        environment: BTreeMap::from([("PATH".into(), "/usr/bin".into())]),
        shell: FileIdentity {
            path: "/bin/sh".into(),
            digest: Digest::of_bytes(b"sh"),
            size: 1,
            executable: true,
        },
        binding_digest: Digest::of_bytes(b"b"),
        execution_fingerprint: Digest::of_bytes(b"e"),
        tools: tools
            .iter()
            .map(|(n, d)| (n.to_string(), Digest::of_bytes(d)))
            .collect(),
    }
}

#[test]
fn an_activation_recorded_without_tools_matches_the_one_built_with_them() {
    let current = activation_with_tools(&[("node", b"n")]);
    // The JSON an older worker wrote has no `tools` at all.
    let mut json = serde_json::to_value(&current).unwrap();
    json.as_object_mut().unwrap().remove("tools");
    let recorded: ActivationReceipt = serde_json::from_value(json).unwrap();
    assert!(recorded.tools.is_empty());
    assert!(current.matches_recorded(&recorded));
    // Everything else is still compared.
    let mut drifted = current.clone();
    drifted.installation = Digest::of_bytes(b"other");
    assert!(!drifted.matches_recorded(&recorded));
    let mut shell = current.clone();
    shell.shell.size = 2;
    assert!(!shell.matches_recorded(&recorded));
    // A record that has tools is compared with them.
    assert!(current.matches_recorded(&current.clone()));
    assert!(!activation_with_tools(&[("node", b"x")]).matches_recorded(&current));
    assert!(!activation_with_tools(&[]).matches_recorded(&current));
}

#[test]
fn a_file_changed_within_the_margin_of_the_start_is_not_remembered() {
    use std::time::{Duration, SystemTime};
    let begun = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let margin = recent::MARGIN;
    let at = |s: i64| (s, 0);
    // Changed long before: remembered.
    assert!(recent::is_settled(at(999_990), at(999_990), begun, margin));
    // Exactly the margin before the start: remembered.
    assert!(recent::is_settled(at(999_998), at(999_998), begun, margin));
    // Changed in the same second, or a moment before: not.
    assert!(!recent::is_settled(
        at(1_000_000),
        at(999_000),
        begun,
        margin
    ));
    assert!(!recent::is_settled(at(999_999), at(999_000), begun, margin));
    // Either time counts, and a time in the future does too.
    assert!(!recent::is_settled(at(999_000), at(999_999), begun, margin));
    assert!(!recent::is_settled(
        at(1_000_100),
        at(999_000),
        begun,
        margin
    ));
    // No margin: the start itself still stands.
    assert!(recent::is_settled(
        at(1_000_000),
        at(1_000_000),
        begun,
        Duration::ZERO
    ));

    // A file just made is not remembered under the real margin, and is
    // hashed again every time; with none it is.
    let temp = crate::test_tmp::tempdir().unwrap();
    let dir = fs::canonicalize(temp.path()).unwrap();
    let path = dir.join("fresh");
    executable(&path, b"fresh");
    recent::set_test_margin(recent::MARGIN);
    let first = FileIdentity::capture_remembered(&path).unwrap();
    assert_eq!(recent::len(), 0);
    let before = full_hashes();
    assert_eq!(FileIdentity::capture_recent(&path).unwrap(), first);
    assert_eq!(full_hashes(), before + 1);
    recent::set_test_margin(Duration::ZERO);
    FileIdentity::capture_remembered(&path).unwrap();
    assert_eq!(recent::len(), 1);
}

#[test]
fn the_process_wide_cache_serves_another_thread() {
    let temp = crate::test_tmp::tempdir().unwrap();
    let dir = fs::canonicalize(temp.path()).unwrap();
    let path = dir.join("shared-manager");
    executable(&path, b"shared-manager");
    let first = {
        let path = path.clone();
        std::thread::spawn(move || {
            recent::use_process_wide_cache();
            FileIdentity::capture_remembered(&path).unwrap()
        })
        .join()
        .unwrap()
    };
    let (second, hashed) = std::thread::spawn(move || {
        recent::use_process_wide_cache();
        let before = full_hashes();
        let identity = FileIdentity::capture_recent(&path).unwrap();
        (identity, full_hashes() - before)
    })
    .join()
    .unwrap();
    assert_eq!(second, first);
    assert_eq!(hashed, 0, "the other thread's hash stood for the file");
}

/// The check before each launch reads a sealed install again only where a
/// file's metadata changed since this process hashed it completely, and the
/// whole of it once that hash is older than the bound; a file rewritten
/// behind the same size, modification time and mode is still seen.
#[test]
fn the_check_before_a_launch_reads_a_sealed_install_only_where_it_changed() {
    let f = fixture(AdapterKind::Mise, "node");
    install_admitted(&f.plan, &mut Fake::for_plan(&f.plan)).unwrap();
    let files = tree(&f.plan).unwrap().files;
    assert!(!files.is_empty());
    let count = files.len() as u64;
    let hashes = |check: Recheck| {
        let before = full_hashes();
        let found = detect_with(&f.plan, check);
        assert!(matches!(found, Availability::Installed(_)), "{found:?}");
        full_hashes() - before
    };
    let full = hashes(Recheck::Full);
    assert!(full >= count, "{full} hashes for {count} files");
    let sealed = hashes(Recheck::Sealed);
    assert!(
        sealed + count <= full,
        "{sealed} hashes, a full check {full}"
    );
    // Past the bound each file of the tree is read whole again, once.
    recent::age_sealed(recent::SEALED_TTL);
    assert!(hashes(Recheck::Sealed) >= count);
    assert!(hashes(Recheck::Sealed) + count <= full);

    // Rewritten with its size, modification time and mode kept: the change
    // time moved, so it is hashed and the drift seen.
    let file = files[0].path.clone();
    let sealed_mode = fs::metadata(&file).unwrap().permissions();
    assert_eq!(sealed_mode.mode() & 0o222, 0);
    unseal_install(&f.plan);
    let len = fs::metadata(&file).unwrap().len() as usize;
    rewrite_keeping_size_and_mtime(&file, &vec![b'#'; len]);
    fs::set_permissions(&file, sealed_mode).unwrap();
    assert_eq!(
        detect_with(&f.plan, Recheck::Sealed),
        Availability::Unknown("installation_tree_drift")
    );
}

/// Only a file without a write bit is remembered or taken on its key.
#[test]
fn a_file_with_a_write_bit_is_never_taken_on_its_key() {
    let temp = crate::test_tmp::tempdir().unwrap();
    let dir = fs::canonicalize(temp.path()).unwrap();
    let path = dir.join("tool");
    executable(&path, b"tool");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    let before = recent::sealed_len();
    let (identity, key) = FileIdentity::capture_keyed(&path, MAX_TOTAL, || {}).unwrap();
    recent::remember_sealed(&identity, key.unwrap());
    assert_eq!(recent::sealed_len(), before);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o555)).unwrap();
    let (identity, key) = FileIdentity::capture_keyed(&path, MAX_TOTAL, || {}).unwrap();
    recent::remember_sealed(&identity, key.unwrap());
    assert_eq!(recent::sealed_len(), before + 1);
    let m = fs::symlink_metadata(&path).unwrap();
    assert_eq!(recent::lookup_sealed(&path, &m), Some(identity));
    // Given a write bit (its change time moves too): hashed again.
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    let m = fs::symlink_metadata(&path).unwrap();
    assert_eq!(recent::lookup_sealed(&path, &m), None);
    // Not a file: never.
    assert_eq!(
        recent::lookup_sealed(&dir, &fs::symlink_metadata(&dir).unwrap()),
        None
    );
}
