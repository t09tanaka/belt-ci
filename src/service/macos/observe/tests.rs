use super::*;
use crate::service::macos::policy::{render, Definition};
// Layout provenance: parent read-only observations of Apple standard GUI and
// UserName daemon jobs on 2026-11-14. All paths/names/counts below are generic.
// This tests the observed print grammar; actual managed install/stop is untested.
fn definition() -> Definition {
    Definition {
        label: "org.example.worker".into(),
        role: crate::service::macos::policy::Role::Worker,
        mode: Mode::User { uid: 501 },
        executable: "/opt/example/runner".into(),
        arguments: vec![
            "daemon".into(),
            "--input".into(),
            "/var/example/private/input.json".into(),
        ],
        working_directory: "/var/example".into(),
        environment: BTreeMap::from([("PATH".into(), "/usr/bin".into())]),
    }
}
fn fixture() -> String {
    concat!("gui/501/org.example.worker = {\n",
        "\tpath = /opt/example/org.example.worker.plist\n\ttype = LaunchAgent\n\tstate = running\n",
        "\tprogram = /opt/example/runner\n\targuments = {\n\t\t/opt/example/runner\n\t\tdaemon\n\t\t--input\n\t\t/var/example/private/input.json\n\t}\n",
        "\tinherited environment = {\n\t\tSSH_AUTH_SOCK => /var/run/com.apple.launchd.example/Listeners\n\t}\n",
        "\tdefault environment = {\n\t\tPATH => /usr/bin\n\t}\n",
        "\tenvironment = {\n\t\tXPC_SERVICE_NAME => org.example.worker\n\t}\n",
        "\tdomain = gui/501 [100001]\n\tasid = 100001\n\n",
        "\tsemaphores = {\n\t\tsuccessful exit => 0\n\t\tprovides events => 1\n\t}\n",
        "\tendpoints = {\n\t\t\"org.example.endpoint\" = {\n\t\t\tport = 0x100\n\t\t\tactive = 1\n\t\t\tmanaged = 1\n\t\t\treset = 0\n\t\t\thide = 0\n\t\t\twatching = 0\n\t\t}\n\t}\n",
        "\tpid-local endpoints = {\n\t}\n",
        "\tresource coalition = {\n\t\tID = 100\n\t\ttype = resource\n\t\tstate = active\n\t\tactive count = 1\n\t\tname = org.example.worker\n\t}\n",
        "\tjetsam coalition = {\n\t}\n",
        "\tresource limits = {\n\t\tmaxfiles (soft) => 512\n\t\tmaxfiles (hard) => 512\n\t}\n",
        "}\n").into()
}
fn parsed(s: &str) -> Observed {
    parse(s.as_bytes()).unwrap()
}
fn path() -> &'static Path {
    Path::new("/opt/example/org.example.worker.plist")
}
#[test]
fn observed_layout_and_identity() {
    let p = render(&definition()).unwrap();
    let f = fixture();
    let o = parsed(&f);
    assert_eq!(o.username(), None);
    assert_eq!(o.verify(&p, path(), None), Ok(()));
    assert_eq!(
        p.arguments(),
        [
            "/opt/example/runner",
            "daemon",
            "--input",
            "/var/example/private/input.json"
        ]
    );
    assert_eq!(p.environment(), &definition().environment);
    assert_eq!(p.mode(), &Mode::User { uid: 501 });
    assert_eq!(p.working_directory(), Path::new("/var/example"));
    assert_eq!(p.service_target(), "gui/501/org.example.worker");
    assert!(p.stop_arguments(Path::new("relative")).is_err());
    assert_eq!(o.arguments.len(), 4);
    assert_eq!(o.fields["path"], path().to_str().unwrap());
    assert_eq!(o.environment["XPC_SERVICE_NAME"], "org.example.worker");
    assert_eq!(o.defaults["PATH"], "/usr/bin");
    assert_eq!(
        o.inherited["SSH_AUTH_SOCK"],
        "/var/run/com.apple.launchd.example/Listeners"
    );
    let mut missing_domain = parsed(&f);
    missing_domain.fields.remove("domain");
    assert!(missing_domain.verify(&p, path(), None).is_err());
    let cwd = f.replace(
        "\tdomain =",
        "\tworking directory = /var/example\n\tdomain =",
    );
    assert_eq!(parsed(&cwd).verify(&p, path(), None), Ok(()));
    assert!(
        parsed(&cwd.replace("directory = /var/example", "directory = /foreign"))
            .verify(&p, path(), None)
            .is_err()
    );
    for (old, new) in [
        ("gui/501/org.example.worker", "gui/502/org.example.worker"),
        (
            "path = /opt/example/org.example.worker.plist",
            "path = /foreign.plist",
        ),
        ("program = /opt/example/runner", "program = /foreign"),
        ("\t\tdaemon\n", "\t\tforeign\n"),
        ("\t\t--input\n", "\t\t/var/example/private/input.json\n"),
        ("domain = gui/501 [100001]", "domain = gui/502 [100001]"),
        ("domain = gui/501 [100001]", "domain = gui/501"),
        ("[100001]", "[]"),
        ("[100001]", "[abc]"),
        ("asid = 100001", "asid = 100002"),
        ("PATH => /usr/bin", "PATH => /foreign"),
    ] {
        assert!(
            parsed(&f.replace(old, new))
                .verify(&p, path(), None)
                .is_err(),
            "{old}"
        );
    }
    for session in ["0", "0001", "4294967296"] {
        assert!(parsed(&f.replace("100001", session))
            .verify(&p, path(), None)
            .is_err());
    }
    for prefix in ["DYLD_", "LD_", "__XPC_DYLD_"] {
        for block in [
            "environment",
            "default environment",
            "inherited environment",
        ] {
            let bad = f.replace(
                &format!("\t{block} = {{\n"),
                &format!("\t{block} = {{\n\t\t{prefix}INJECT => x\n"),
            );
            assert!(parsed(&bad).verify(&p, path(), None).is_err());
        }
    }
    for block in ["environment", "inherited environment"] {
        let good = f.replace("\t\tPATH => /usr/bin\n", "").replace(
            &format!("\t{block} = {{\n"),
            &format!("\t{block} = {{\n\t\tPATH => /usr/bin\n"),
        );
        assert_eq!(parsed(&good).verify(&p, path(), None), Ok(()));
    }
    assert!(parsed(&f.replace("\t\tPATH => /usr/bin\n", ""))
        .verify(&p, path(), None)
        .is_err());
}
#[test]
fn user_identity_is_not_installer_identity() {
    let f = fixture().replace("\tdomain =", "\tusername = worker_user\n\tdomain =");
    let gui = render(&definition()).unwrap();
    let o = parsed(&f);
    assert_eq!(o.username(), Some("worker_user"));
    assert_eq!(o.verify(&gui, path(), Some(("worker_user", 501))), Ok(()));
    for user in [None, Some(("other", 501)), Some(("worker_user", 502))] {
        assert!(o.verify(&gui, path(), user).is_err());
    }
    let mut d = definition();
    d.mode = Mode::SystemUser {
        uid: 502,
        username: "worker_user".into(),
    };
    let system = render(&d).unwrap();
    let f = f
        .replace("gui/501/org.example.worker", "system/org.example.worker")
        .replace("domain = gui/501 [100001]", "domain = system")
        .replace("\tinherited environment = {\n\t\tSSH_AUTH_SOCK => /var/run/com.apple.launchd.example/Listeners\n\t}\n", "");
    let o = parsed(&f);
    assert_eq!(
        o.verify(&system, path(), Some(("worker_user", 502))),
        Ok(())
    );
    for user in [None, Some(("other", 502)), Some(("worker_user", 501))] {
        assert!(o.verify(&system, path(), user).is_err());
    }
    assert!(parsed(&f.replace("\tusername = worker_user\n", ""))
        .verify(&system, path(), Some(("worker_user", 502)))
        .is_err());
    assert!(
        parsed(&f.replace("domain = system", "domain = gui/502 [100001]"))
            .verify(&system, path(), Some(("worker_user", 502)))
            .is_err()
    );
    assert!(
        parsed(&f.replace("username = worker_user", "username = other"))
            .verify(&system, path(), Some(("worker_user", 502)))
            .is_err()
    );
}
#[test]
fn rejects_unknown_duplicate_truncated_and_ambiguous_data() {
    let f = fixture();
    for bad in [
        vec![b'x'; 65_537],
        vec![255, b'\n'],
        b"".to_vec(),
        b"\n".to_vec(),
        b"}\n".to_vec(),
        b" = {\n}\n".to_vec(),
        f.trim_end().as_bytes().to_vec(),
        f.replace("\n}", "\n").into_bytes(),
        format!("{f}}}\n").into_bytes(),
    ] {
        assert!(parse(&bad).is_err());
    }
    for (old, new) in [
        ("\tpath =", "path ="),
        ("\tpath =", "\tpath:"),
        ("\tstate = running", "\tstate = running\n\tstate = running"),
        ("\t\tdaemon\n", "\tdaemon\n"),
        ("\t\tPATH => /usr/bin", "\t\tPATH = /usr/bin"),
        ("\t\tPATH => /usr/bin", "\t\tBAD KEY => /usr/bin"),
        (
            "\t\tPATH => /usr/bin",
            "\t\tPATH => /usr/bin\n\t\tPATH => /usr/bin",
        ),
        ("\t\tdaemon\n", "\t\t\n"),
        ("\t\tdaemon\n", "\t\t daemon\n"),
        ("\t\tdaemon\n", "\t\tdaemon \n"),
        ("\t\tdaemon\n", "\t\t\"daemon\"\n"),
        ("\t\tdaemon\n", "\t\t\\daemon\n"),
        ("\t\tdaemon\n", "\t\tdaemon\r\n"),
        ("\t\tdaemon\n", "\t\tpath = {\n"),
        ("\t\t\tport = 0x100", "\t\tport = 0x100"),
        ("\t\tID = 100", "\tID = 100"),
    ] {
        assert!(
            parse(f.replace(old, new).as_bytes()).is_err(),
            "{old} -> {new}"
        );
    }
    for key in ["path", "program", "domain"] {
        let missing = f
            .lines()
            .filter(|line| !line.starts_with(&format!("\t{key} =")))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        assert!(parse(missing.as_bytes()).is_err());
    }
    for tail in [
        "\targuments = {\n",
        "\tendpoints = {\n",
        "\tendpoints = {\n\t\t\"name\" = {\n",
    ] {
        assert!(parse(format!("target = {{\n{tail}").as_bytes()).is_err());
    }
    // A job with no arguments block parses; belt's own plan always has
    // arguments, so verification refuses it as another job.
    let no_args = "gui/501/org.example.worker = {\n\tpath = /opt/example/org.example.worker.plist\n\tprogram = /opt/example/runner\n\tdomain = gui/501 [100001]\n\tasid = 100001\n}\n";
    let plan = render(&definition()).unwrap();
    assert_eq!(
        parsed(no_args).verify(&plan, path(), None),
        Err("loaded identity mismatch")
    );
    let mut bound = f.clone();
    bound.insert_str(bound.len() - 2, &"\n".repeat(65_536 - f.len()));
    assert_eq!(bound.len(), 65_536);
    assert!(parse(bound.as_bytes()).is_ok());
    bound.insert(bound.len() - 2, '\n');
    assert_eq!(bound.len(), 65_537);
    assert!(parse(bound.as_bytes()).is_err());
}
#[test]
fn unknown_scalar_fields_and_blocks_are_skipped_but_identity_still_verifies() {
    let plan = render(&definition()).unwrap();
    let extra = "\tbundle id = com.example.thing\n\tfuture field (x, y) = 1 {not a block}\n\
\tfuture = {\n\t\tinner = {\n\t\t\ta = 1\n\t\t\t\"quoted name\" = {\n\t\t\t\tb => 2\n\t\t\t}\n\t\t}\n\n\t\tc = 3\n\t}\n\
\tfuture field (x, y) = 2\n\tfuture field (x, y) = 3\n";
    for anchor in ["\tstate = running\n", "\tdomain = gui/501 [100001]\n"] {
        let f = fixture().replace(anchor, &format!("{anchor}{extra}"));
        let o = parsed(&f);
        assert_eq!(o.verify(&plan, path(), None), Ok(()), "{anchor}");
        assert_eq!(o.running_pid(), Err("missing running pid"));
    }
}
#[test]
fn malformed_structure_in_skipped_parts_is_still_rejected() {
    let f = fixture();
    let anchor = "\tstate = running\n";
    for extra in [
        // Never closed, or closed twice.
        "\tfuture = {\n\t\ta = 1\n",
        "\tfuture = {\n\t}\n\t}\n",
        "\tfuture = {\n\t\tinner = {\n\t\t}\n",
        // Wrong indentation inside, at the close, or on a field line.
        "\tfuture = {\n\ta = 1\n\t}\n",
        "\tfuture = {\n\t\t\ta = 1\n\t}\n",
        "\tfuture = {\n\t\ta = 1\n\t\t}\n",
        "\tfuture = {\n\t\t\n\t}\n",
        "\tfuture = {\n a = 1\n\t}\n",
        // A line that is neither a field nor a block.
        "\tfuture {\n",
        "\t future = 1\n",
        "future = 1\n",
        "\t = 1\n",
    ] {
        assert!(
            parse(f.replace(anchor, &format!("{anchor}{extra}")).as_bytes()).is_err(),
            "{extra:?}"
        );
    }
}
/// An unknown block of `nested` levels inside the top-level one, closed.
fn nested_block(nested: usize) -> String {
    let mut text = String::from("\tfuture = {\n");
    for level in 1..=nested {
        text.push_str(&format!("{}n = {{\n", "\t".repeat(level + 1)));
    }
    for level in (1..=nested).rev() {
        text.push_str(&format!("{}}}\n", "\t".repeat(level + 1)));
    }
    text.push_str("\t}\n");
    text
}
#[test]
fn skipped_blocks_nest_up_to_exactly_sixteen_levels() {
    let f = fixture();
    let anchor = "\tstate = running\n";
    let with = |nested| f.replace(anchor, &format!("{anchor}{}", nested_block(nested)));
    // The block itself is level one: fifteen more inside it is the limit.
    for nested in [0, 1, 3, 14, 15] {
        assert!(parse(with(nested).as_bytes()).is_ok(), "{nested}");
    }
    for nested in [16, 17] {
        assert_eq!(
            parse(with(nested).as_bytes()).err(),
            Some("block depth"),
            "{nested}"
        );
    }
}
/// Splices `block` into the fixture as an unknown top-level block.
fn with_block(block: &str) -> String {
    fixture().replace(
        "\tstate = running\n",
        &format!("\tstate = running\n{block}"),
    )
}
/// The `LWCR` layout macOS prints: a `[` closed inline on its element line,
/// whose tabs put the `]` at exactly the depth of the array.
const LWCR: &str = concat!(
    "\tLWCR = {\n",
    "\t\t\"reqs\" => {\n",
    "\t\t\t\"cdhash\" => {\n",
    "\t\t\t\t\"$in\" => [\n",
    "\t\t\t\t\t0 = \t\t\t\t]\n",
    "\t\t\t}\n",
    "\t\t}\n",
    "\t\t\"vers\" => 1\n",
    "\t}\n",
);
#[test]
fn lwcr_inline_array_close_is_accepted_and_verified() {
    let p = render(&definition()).unwrap();
    assert_eq!(parsed(&with_block(LWCR)).verify(&p, path(), None), Ok(()));
}
#[test]
fn multi_line_arrays_close_on_their_own_bracket() {
    let block = concat!(
        "\tLWCR = {\n",
        "\t\t\"reqs\" => [\n",
        "\t\t\t\"a\" => 1\n",
        "\t\t\t0 = {\n",
        "\t\t\t}\n",
        "\t\t\t\"list\" = [\n",
        "\t\t\t]\n",
        "\t\t]\n",
        "\t}\n",
    );
    assert!(parse(with_block(block).as_bytes()).is_ok());
    // A `]`-ended line inside a `{` block is not an inline close: it is a
    // plain scalar, so the block still needs its own `}`.
    assert!(parse(with_block("\tfuture = {\n\t\tx = \t]\n\t}\n").as_bytes()).is_ok());
}
#[test]
fn skipped_brackets_must_close_their_own_kind_at_their_depth() {
    for block in [
        // A `[` closed by `}`, or a `{` closed by `]`.
        "\tLWCR = {\n\t\t\"reqs\" => [\n\t\t}\n\t}\n",
        "\tLWCR = {\n\t\t\"reqs\" => {\n\t\t]\n\t}\n",
        // An inline close with one tab too few, or one too many.
        "\tLWCR = {\n\t\t\"reqs\" => [\n\t\t\t0 = \t]\n\t}\n",
        "\tLWCR = {\n\t\t\"reqs\" => [\n\t\t\t0 = \t\t\t]\n\t}\n",
        // An inline `]` with no tabs never closes the array.
        "\tLWCR = {\n\t\t\"reqs\" => [\n\t\t\t0 = ]\n\t}\n",
        // A `]` at the wrong depth.
        "\tLWCR = {\n\t\t\"reqs\" => [\n\t]\n\t}\n",
    ] {
        assert_eq!(
            parse(with_block(block).as_bytes()).err(),
            Some("block indent"),
            "{block:?}"
        );
    }
}
/// An unknown block of `nested` levels of `[` inside the top-level one, closed.
fn nested_arrays(nested: usize) -> String {
    let mut text = String::from("\tfuture = {\n");
    for level in 1..=nested {
        text.push_str(&format!("{}n => [\n", "\t".repeat(level + 1)));
    }
    for level in (1..=nested).rev() {
        text.push_str(&format!("{}]\n", "\t".repeat(level + 1)));
    }
    text.push_str("\t}\n");
    text
}
#[test]
fn skipped_arrays_count_toward_the_same_sixteen_level_limit() {
    for nested in [0, 1, 3, 14, 15] {
        assert!(
            parse(with_block(&nested_arrays(nested)).as_bytes()).is_ok(),
            "{nested}"
        );
    }
    for nested in [16, 17] {
        assert_eq!(
            parse(with_block(&nested_arrays(nested)).as_bytes()).err(),
            Some("block depth"),
            "{nested}"
        );
    }
}
#[test]
fn fields_belt_relies_on_stay_required_and_unambiguous() {
    let f = fixture();
    for (old, new) in [
        // Used scalars given as blocks, used blocks given as scalars.
        ("\tstate = running", "\tstate = {\n\t}"),
        ("\tprogram = /opt/example/runner", "\tprogram = {\n\t}"),
        (
            "\tdomain = gui/501 [100001]",
            "\tdomain = gui/501 [100001]\n\tdomain = gui/501 [100001]",
        ),
        ("\tasid = 100001", "\tasid = 100001\n\tasid = 100002"),
        (
            "\tstate = running",
            "\tstate = running\n\tpid = 1\n\tpid = 2",
        ),
        ("\tstate = running", "\tstate = running\n\targuments = x"),
        ("\tstate = running", "\tstate = running\n\tenvironment = x"),
        (
            "\tstate = running",
            "\tstate = running\n\targuments = {\n\t}",
        ),
        ("\tstate = running", "\tstate = \"running\""),
    ] {
        assert!(parse(f.replace(old, new).as_bytes()).is_err(), "{new:?}");
    }
    // A key that only looks like one belt reads is refused, not skipped.
    for key in [
        "username  ",
        "working  directory",
        "pid ",
        "state  ",
        "Environment",
        "environment variables",
        "extra environment",
        "argument count",
        "arguments list",
    ] {
        assert_eq!(
            parse(
                f.replace(
                    "\tstate = running",
                    &format!("\tstate = running\n\t{key} = x")
                )
                .as_bytes()
            )
            .err(),
            Some("ambiguous field"),
            "{key:?}"
        );
    }
    // A conflicting value for a field belt reads is never ignored.
    let plan = render(&definition()).unwrap();
    let other = f.replace("\tasid = 100001", "\tasid = 100002");
    assert_eq!(
        parsed(&other).verify(&plan, path(), None),
        Err("loaded domain mismatch")
    );
}
/// Real `launchctl print` output, captured read-only on macOS 27.2 with the
/// user name, home directory, label hash and socket token made neutral.
/// Each has fields (`bundle id`, `dynamic endpoints`, `bundle ID` in a
/// coalition) the old whitelist refused.
#[test]
fn captured_launchctl_output_parses() {
    let belt = parsed(include_str!("print_belt.txt"));
    assert_eq!(belt.running_pid(), Ok(81413));
    assert_eq!(
        belt.fields["working directory"],
        "/Users/example/.config/belt"
    );
    assert_eq!(belt.arguments.len(), 4);
    assert_eq!(belt.environment["HOME"], "/Users/example");
    // belt's own LaunchAgent verifies against the plan that installed it.
    let plan = render(&Definition {
        label: "org.example.belt.local.501.000000000000".into(),
        role: crate::service::macos::policy::Role::Worker,
        mode: Mode::User { uid: 501 },
        executable: "/Users/example/.config/belt/bin/0000/belt".into(),
        arguments: vec![
            "daemon".into(),
            "--input".into(),
            "/Users/example/.config/belt/coordinator.json".into(),
        ],
        working_directory: "/Users/example/.config/belt".into(),
        environment: BTreeMap::from([
            ("PATH".into(), "/usr/local/bin:/usr/bin:/bin".into()),
            ("HOME".into(), "/Users/example".into()),
            ("TMPDIR".into(), "/var/folders/xx/example/T/".into()),
        ]),
    })
    .unwrap();
    let plist = Path::new(
        "/Users/example/Library/LaunchAgents/org.example.belt.local.501.000000000000.plist",
    );
    assert_eq!(belt.verify(&plan, plist, None), Ok(()));

    let finder = parsed(include_str!("print_finder.txt"));
    assert_eq!(finder.running_pid(), Ok(12087));
    assert_eq!(finder.fields["domain"], "gui/501 [100019]");
    assert!(finder.arguments.is_empty());

    let dock = parsed(include_str!("print_dock.txt"));
    assert_eq!(dock.running_pid(), Ok(50306));
    assert_eq!(
        dock.fields["program"],
        "/System/Library/CoreServices/Dock.app/Contents/MacOS/Dock"
    );

    let logd = parsed(include_str!("print_logd.txt"));
    assert_eq!(logd.running_pid(), Ok(325));
    assert_eq!(logd.fields["domain"], "system");
    assert_eq!(logd.fields.get("asid"), None);
    // Includes a bare flag line (`panic on consecutive crashes (0)`).
    // Another job's output never verifies as belt's.
    assert!(finder.verify(&plan, plist, None).is_err());
}

#[test]
fn environment_extras_require_observed_os_provenance_and_exact_values() {
    let mut d = definition();
    d.environment.clear();
    let plan = render(&d).unwrap();
    let f = fixture().replace(
        "PATH => /usr/bin\n",
        "PATH => /usr/bin:/bin:/usr/sbin:/sbin\n",
    );
    assert_eq!(parsed(&f).verify(&plan, path(), None), Ok(()));
    let add = |text: &str, block: &str, key: &str, value: &str| {
        text.replace(
            &format!("\t{block} = {{\n"),
            &format!("\t{block} = {{\n\t\t{key} => {value}\n"),
        )
    };
    for key in ["BASH_ENV", "PYTHONPATH", "NODE_OPTIONS", "UNKNOWN_KEY"] {
        for block in [
            "environment",
            "default environment",
            "inherited environment",
        ] {
            assert!(
                parsed(&add(&f, block, key, "unapproved"))
                    .verify(&plan, path(), None)
                    .is_err(),
                "{block}/{key}"
            );
        }
    }
    for (key, value) in [
        ("OSLogRateLimit", "64"),
        ("MallocSpaceEfficient", "1"),
        ("MallocMaxMagazines", "1"),
    ] {
        assert_eq!(
            parsed(&add(&f, "environment", key, value)).verify(&plan, path(), None),
            Ok(())
        );
        for block in ["default environment", "inherited environment"] {
            assert!(parsed(&add(&f, block, key, value))
                .verify(&plan, path(), None)
                .is_err());
        }
        assert!(parsed(&add(&f, "environment", key, "2"))
            .verify(&plan, path(), None)
            .is_err());
    }
    for block in ["default environment", "inherited environment"] {
        assert!(
            parsed(&add(&f, block, "XPC_SERVICE_NAME", "org.example.worker"))
                .verify(&plan, path(), None)
                .is_err()
        );
    }
    assert!(parsed(&f.replace(
        "XPC_SERVICE_NAME => org.example.worker",
        "XPC_SERVICE_NAME => foreign"
    ))
    .verify(&plan, path(), None)
    .is_err());
    assert!(
        parsed(&f.replace("PATH => /usr/bin:/bin:/usr/sbin:/sbin", "PATH => /foreign"))
            .verify(&plan, path(), None)
            .is_err()
    );
    for block in ["environment", "default environment"] {
        assert!(parsed(&add(
            &f,
            block,
            "SSH_AUTH_SOCK",
            "/var/run/com.apple.launchd.example/Listeners"
        ))
        .verify(&plan, path(), None)
        .is_err());
    }
    for socket in [
        "/foreign/example/Listeners",
        "/var/run/com.apple.launchd.example/Other",
        "/var/run/com.apple.launchd./Listeners",
        "/var/run/com.apple.launchd.bad-token/Listeners",
    ] {
        assert!(
            parsed(&f.replace("/var/run/com.apple.launchd.example/Listeners", socket))
                .verify(&plan, path(), None)
                .is_err()
        );
    }
    let mut system_definition = d.clone();
    system_definition.mode = Mode::SystemUser {
        uid: 502,
        username: "worker_user".into(),
    };
    let system = render(&system_definition).unwrap();
    let system_observation = f
        .replace("gui/501/org.example.worker", "system/org.example.worker")
        .replace(
            "domain = gui/501 [100001]",
            "domain = system\n\tusername = worker_user",
        );
    assert!(parsed(&system_observation)
        .verify(&system, path(), Some(("worker_user", 502)))
        .is_err());
    // A lower OS default may differ, but the job's configured effective value
    // must be exact. Every unconfigured key above is checked in every layer.
    d.environment.insert("PATH".into(), "/configured".into());
    let plan = render(&d).unwrap();
    let f = add(&f, "environment", "PATH", "/configured");
    assert_eq!(parsed(&f).verify(&plan, path(), None), Ok(()));
    assert!(
        parsed(&f.replace("PATH => /configured", "PATH => /changed"))
            .verify(&plan, path(), None)
            .is_err()
    );
}

#[test]
fn running_process_requires_running_state_and_canonical_safe_pid() {
    let base = fixture();
    assert!(parsed(&base).running_pid().is_err());
    for text in ["0", "1", "2147483648", "4294967296", "unknown", "+2", "002"] {
        let sample = base.replacen(
            "\tstate = running\n",
            &format!("\tstate = running\n\tpid = {text}\n"),
            1,
        );
        assert!(parsed(&sample).running_pid().is_err(), "{text}");
    }
    let sample = base.replacen("\tstate = running\n", "\tstate = running\n\tpid = 42\n", 1);
    assert_eq!(parsed(&sample).running_pid(), Ok(42));
    assert!(
        parsed(&sample.replace("\tstate = running\n", "\tstate = waiting\n"))
            .running_pid()
            .is_err()
    );
    assert!(parsed(&sample.replace("\tstate = running\n", ""))
        .running_pid()
        .is_err());
}

/// The whole `launchctl print` of a running belt LaunchAgent on macOS 27.2.1
/// (2026-11-24), with names, paths and hashes made neutral. Without a memory
/// limit macOS 27 prints `jetsam memory limit (active) = (unlimited)` rather
/// than the `(active, soft)` form of the earlier observations.
#[test]
fn macos_27_print_of_a_running_agent_is_accepted_and_verified() {
    let text = include_str!("macos27_print.txt");
    let definition = Definition {
        label: "org.example.worker".into(),
        role: crate::service::macos::policy::Role::Worker,
        mode: Mode::User { uid: 501 },
        executable: "/Users/example/.config/runner/bin/0000/runner".into(),
        arguments: vec![
            "daemon".into(),
            "--input".into(),
            "/Users/example/.config/runner/input.json".into(),
        ],
        working_directory: "/Users/example/.config/runner".into(),
        environment: BTreeMap::from([
            ("PATH".into(), "/usr/local/bin:/usr/bin:/bin".into()),
            ("HOME".into(), "/Users/example".into()),
            ("TMPDIR".into(), "/var/folders/xx/example/T/".into()),
        ]),
    };
    let plan = render(&definition).unwrap();
    let o = parse(text.as_bytes()).unwrap();
    let plist = Path::new("/Users/example/Library/LaunchAgents/org.example.worker.plist");
    assert_eq!(o.verify(&plan, plist, None), Ok(()));
    assert_eq!(o.running_pid(), Ok(43544));
}
