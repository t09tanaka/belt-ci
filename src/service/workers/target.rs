//! Pure decisions about which binary the parent may send to a worker host.
//!
//! The parent sends its own binary only to a host of its own operating
//! system and architecture. Any other host needs a build made for it: named
//! with `--binary`, or, with `--download`, the release build of the parent's
//! version for the host's target, checked against the release's `.sha256`.
//! Nothing is downloaded unless asked, and a named build always wins (a host
//! without network access names one). Whatever is sent must report the
//! parent's version before anything on the host is switched to it.

/// An operating system a worker can run on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Os {
    Macos,
    Linux,
}

/// A processor architecture a worker can run on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arch {
    X86_64,
    Aarch64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Platform {
    pub os: Os,
    pub arch: Arch,
}

fn arch_of(name: &str) -> Option<Arch> {
    match name {
        "x86_64" | "amd64" => Some(Arch::X86_64),
        // macOS says `arm64`, Linux and Rust say `aarch64`.
        "arm64" | "aarch64" => Some(Arch::Aarch64),
        _ => None,
    }
}

impl Platform {
    /// From `uname -s` and `uname -m`, as a worker host prints them.
    pub fn from_uname(system: &str, machine: &str) -> Option<Platform> {
        let os = match system {
            "Darwin" => Os::Macos,
            "Linux" => Os::Linux,
            _ => return None,
        };
        Some(Platform {
            os,
            arch: arch_of(machine)?,
        })
    }

    /// From `std::env::consts::OS` and `ARCH`, as the parent knows itself.
    pub fn from_rust(os: &str, arch: &str) -> Option<Platform> {
        let os = match os {
            "macos" => Os::Macos,
            "linux" => Os::Linux,
            _ => return None,
        };
        Some(Platform {
            os,
            arch: arch_of(arch)?,
        })
    }

    /// The Rust target triple of a build that runs on this platform.
    pub fn triple(self) -> &'static str {
        match (self.os, self.arch) {
            (Os::Macos, Arch::Aarch64) => "aarch64-apple-darwin",
            (Os::Macos, Arch::X86_64) => "x86_64-apple-darwin",
            (Os::Linux, Arch::Aarch64) => "aarch64-unknown-linux-gnu",
            (Os::Linux, Arch::X86_64) => "x86_64-unknown-linux-gnu",
        }
    }
}

/// What a worker host answered to the staging probe: `uname -s`, `uname -m`,
/// whether the binary is already staged and whether the host has `gzip`, one
/// per line. A missing line is empty, only the exact word `staged` counts as
/// staged and only the exact word `gzip` counts as having gzip (a probe from
/// before that line existed means no gzip).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Probe<'a> {
    pub system: &'a str,
    pub machine: &'a str,
    pub staged: bool,
    pub gzip: bool,
}

pub fn parse_probe(text: &str) -> Probe<'_> {
    let mut lines = text.lines();
    let mut next = || lines.next().unwrap_or("").trim();
    Probe {
        system: next(),
        machine: next(),
        staged: next() == "staged",
        gzip: next() == "gzip",
    }
}

/// What a combined stage-and-version command printed after `marker`, the
/// line it prints right after the staged binary was published. `None` when
/// the line never appeared: staging itself failed, and nothing after it ran.
/// A remote login shell may print its own lines before it; only a line that
/// is the whole marker counts, and the answer starts after the first one.
pub fn after_marker<'a>(stdout: &'a [u8], marker: &str) -> Option<&'a [u8]> {
    let mut rest = stdout;
    for chunk in stdout.split_inclusive(|&b| b == b'\n') {
        rest = &rest[chunk.len()..];
        let line = chunk.strip_suffix(b"\n").unwrap_or(chunk);
        if line.trim_ascii() == marker.as_bytes() {
            return Some(rest);
        }
    }
    None
}

/// Whether the parent may send a binary to the worker, and to which
/// platform. `parent` is `None` when the parent itself runs on something no
/// worker runs on. `explicit` says a build was named with `--binary`. The
/// error is the message for the user: it names the triple that is needed
/// and the flag.
pub fn decide(
    parent: Option<Platform>,
    system: &str,
    machine: &str,
    explicit: bool,
) -> Result<Platform, String> {
    let Some(worker) = Platform::from_uname(system, machine) else {
        return Err(format!(
            "the worker is {system}/{machine}, which is not a platform a worker runs on (macOS or Linux, x86_64 or arm64); nothing was sent"
        ));
    };
    if explicit || parent == Some(worker) {
        return Ok(worker);
    }
    Err(format!(
        "the worker is {system}/{machine} and this parent's own binary does not run there; build belt of this version for {} and name it with --binary <path>, or add --download to fetch the release build; nothing was sent",
        worker.triple()
    ))
}

/// Whether `--download` has to fetch a release build for `worker`: the
/// parent's own binary goes only to its own platform, and a parent that is
/// not a worker platform has none to send.
pub fn needs_download(parent: Option<Platform>, worker: Platform) -> bool {
    parent != Some(worker)
}

/// What to say when the release build for `worker` could not be had.
pub fn download_failed(worker: Platform, version: &str, why: &str) -> String {
    let triple = worker.triple();
    format!(
        "could not get belt {version} for {triple} from its release ({why}); without network access, build or fetch belt {version} for {triple} and name it with --binary <path>; nothing was sent"
    )
}

/// Whether what the staged binary printed for `--version` is this parent's
/// version. Surrounding whitespace is not part of a version; an empty answer
/// never matches. A remote login shell may print its own lines first (a
/// `.zshenv` that echoes): the version is what the *last* lines say, so the
/// expected text must be the whole of them, line for line. Noise after the
/// version, or a different version after the noise, never matches.
pub fn version_matches(expected: &str, reported: &[u8]) -> bool {
    let expected = expected.trim().replace("\r\n", "\n");
    if expected.is_empty() {
        return false;
    }
    let Ok(reported) = std::str::from_utf8(reported) else {
        return false;
    };
    let reported = reported.trim().replace("\r\n", "\n");
    reported == expected || reported.ends_with(&format!("\n{expected}"))
}

/// The last non-empty line of a program's stderr (a cause comes last, after
/// any banner), without control characters and at most 200 characters.
/// `None` when it said nothing.
pub fn last_line(stderr: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(stderr);
    let line = text
        .lines()
        .map(|l| l.chars().filter(|c| !c.is_control()).collect::<String>())
        .map(|l| l.trim().to_string())
        .rfind(|l| !l.is_empty())?;
    let mut shown: String = line.chars().take(200).collect();
    if line.chars().count() > 200 {
        shown.push_str("...");
    }
    Some(shown)
}

/// What the other end's stderr says, for an error message, introduced by
/// `; the remote side said`. Empty when it said nothing.
pub fn shown_stderr(stderr: &[u8]) -> String {
    last_line(stderr).map_or(String::new(), |line| {
        format!("; the remote side said: {line}")
    })
}

/// A reported version for a message: the last non-empty line (the version
/// follows any output of the remote shell), no control characters, and short
/// enough that a wrong file cannot flood the terminal.
pub fn shown_version(reported: &[u8]) -> String {
    let text = String::from_utf8_lossy(reported);
    let line: String = text
        .lines()
        .rfind(|l| !l.trim().is_empty())
        .unwrap_or("")
        .chars()
        .filter(|c| !c.is_control())
        .take(80)
        .collect();
    if line.trim().is_empty() {
        "nothing".into()
    } else {
        line.trim().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAC_ARM: Platform = Platform {
        os: Os::Macos,
        arch: Arch::Aarch64,
    };
    const LINUX_X86: Platform = Platform {
        os: Os::Linux,
        arch: Arch::X86_64,
    };

    #[test]
    fn uname_and_rust_names_meet_in_one_platform() {
        assert_eq!(Platform::from_uname("Darwin", "arm64"), Some(MAC_ARM));
        assert_eq!(Platform::from_rust("macos", "aarch64"), Some(MAC_ARM));
        assert_eq!(Platform::from_uname("Linux", "x86_64"), Some(LINUX_X86));
        assert_eq!(Platform::from_rust("linux", "x86_64"), Some(LINUX_X86));
        assert_eq!(
            Platform::from_uname("Linux", "aarch64"),
            Platform::from_rust("linux", "aarch64")
        );
        assert_eq!(
            Platform::from_uname("Linux", "amd64").map(|p| p.arch),
            Some(Arch::X86_64)
        );
        assert_eq!(
            Platform::from_uname("Darwin", "x86_64").map(|p| p.os),
            Some(Os::Macos)
        );
        // The names of one side are not the names of the other.
        assert_eq!(Platform::from_uname("linux", "x86_64"), None);
        assert_eq!(Platform::from_uname("macos", "arm64"), None);
        assert_eq!(Platform::from_rust("Darwin", "aarch64"), None);
        assert_eq!(Platform::from_rust("Linux", "x86_64"), None);
        assert_eq!(Platform::from_uname("Linux", "riscv64"), None);
        assert_eq!(Platform::from_rust("linux", "riscv64"), None);
        assert_eq!(Platform::from_uname("FreeBSD", "x86_64"), None);
        assert_eq!(Platform::from_rust("windows", "x86_64"), None);
    }

    #[test]
    fn every_platform_has_its_own_triple() {
        let triple = |system, machine| Platform::from_uname(system, machine).unwrap().triple();
        assert_eq!(triple("Darwin", "arm64"), "aarch64-apple-darwin");
        assert_eq!(triple("Darwin", "x86_64"), "x86_64-apple-darwin");
        assert_eq!(triple("Linux", "aarch64"), "aarch64-unknown-linux-gnu");
        assert_eq!(triple("Linux", "x86_64"), "x86_64-unknown-linux-gnu");
    }

    #[test]
    fn a_probe_is_read_line_by_line_and_only_the_exact_word_is_staged() {
        assert_eq!(
            parse_probe("Linux\naarch64\nstaged\n"),
            Probe {
                system: "Linux",
                machine: "aarch64",
                staged: true,
                gzip: false
            }
        );
        assert!(!parse_probe("Linux\naarch64\nabsent\n").staged);
        assert!(!parse_probe("Linux\naarch64\n").staged);
        assert!(!parse_probe("Linux\naarch64\nstaged-not\n").staged);
        assert!(parse_probe("Darwin\r\narm64\r\n staged \r\n").staged);
        assert_eq!(
            parse_probe(""),
            Probe {
                system: "",
                machine: "",
                staged: false,
                gzip: false
            }
        );
        assert_eq!(parse_probe(" Darwin \n arm64 ").machine, "arm64");
        assert_eq!(parse_probe(" Darwin \n arm64 ").system, "Darwin");
    }

    #[test]
    fn only_the_exact_word_in_the_fourth_line_means_the_host_has_gzip() {
        let gzip = |text| parse_probe(text).gzip;
        assert!(gzip("Linux\nx86_64\nabsent\ngzip\n"));
        assert!(gzip("Linux\nx86_64\nstaged\n gzip \r\n"));
        assert!(!gzip("Linux\nx86_64\nabsent\nnogzip\n"));
        assert!(!gzip("Linux\nx86_64\nabsent\ngzip-not\n"));
        // An older probe has no such line.
        assert!(!gzip("Linux\nx86_64\nabsent\n"));
        assert!(!gzip(""));
        // The staged word is read from the third line whatever follows.
        assert!(parse_probe("Linux\nx86_64\nstaged\ngzip\n").staged);
        assert!(!parse_probe("Linux\nx86_64\nabsent\ngzip\n").staged);
    }

    #[test]
    fn the_marker_splits_what_staging_printed_from_the_version_answer() {
        let after = |text: &str| after_marker(text.as_bytes(), "ok").map(|b| b.to_vec());
        assert_eq!(after("ok\nbelt 1.2.3\n"), Some(b"belt 1.2.3\n".to_vec()));
        assert_eq!(after("ok\n"), Some(Vec::new()));
        assert_eq!(after("ok"), Some(Vec::new()));
        assert_eq!(after("ok\r\nbelt 1\n"), Some(b"belt 1\n".to_vec()));
        // Noise from a login shell comes first.
        assert_eq!(after("hello\nok\nbelt 1\n"), Some(b"belt 1\n".to_vec()));
        // The first marker line splits; later ones belong to the answer.
        assert_eq!(after("ok\nok\n"), Some(b"ok\n".to_vec()));
        // Never when the whole line is not the marker.
        assert_eq!(after(""), None);
        assert_eq!(after("okay\n"), None);
        assert_eq!(after("not ok\n"), None);
        assert_eq!(after("belt 1\n"), None);
    }

    #[test]
    fn the_own_binary_goes_only_to_the_parents_own_platform() {
        assert_eq!(decide(Some(MAC_ARM), "Darwin", "arm64", false), Ok(MAC_ARM));
        assert_eq!(
            decide(Some(LINUX_X86), "Linux", "x86_64", false),
            Ok(LINUX_X86)
        );
        // Another system, and the same system on another architecture.
        let refused = decide(Some(MAC_ARM), "Linux", "x86_64", false).unwrap_err();
        assert!(refused.contains("Linux/x86_64"), "{refused}");
        assert!(refused.contains("x86_64-unknown-linux-gnu"), "{refused}");
        assert!(refused.contains("--binary <path>"), "{refused}");
        let refused = decide(Some(MAC_ARM), "Darwin", "x86_64", false).unwrap_err();
        assert!(refused.contains("x86_64-apple-darwin"), "{refused}");
        let refused = decide(Some(LINUX_X86), "Linux", "aarch64", false).unwrap_err();
        assert!(refused.contains("aarch64-unknown-linux-gnu"), "{refused}");
        // A parent that is not a worker platform has no binary of its own to send.
        let refused = decide(None, "Linux", "x86_64", false).unwrap_err();
        assert!(refused.contains("--binary <path>"), "{refused}");
    }

    #[test]
    fn a_named_build_goes_to_any_worker_platform_and_to_nothing_else() {
        assert_eq!(
            decide(Some(MAC_ARM), "Linux", "x86_64", true),
            Ok(LINUX_X86)
        );
        assert_eq!(decide(None, "Darwin", "arm64", true), Ok(MAC_ARM));
        assert_eq!(decide(Some(MAC_ARM), "Darwin", "arm64", true), Ok(MAC_ARM));
        for explicit in [false, true] {
            let refused = decide(Some(MAC_ARM), "FreeBSD", "amd64", explicit).unwrap_err();
            assert!(refused.contains("FreeBSD/amd64"), "{refused}");
            assert!(refused.contains("not a platform"), "{refused}");
            assert!(!refused.contains("--binary"), "{refused}");
        }
    }

    #[test]
    fn only_another_platform_needs_a_downloaded_build() {
        let all = [
            Platform::from_uname("Darwin", "arm64").unwrap(),
            Platform::from_uname("Darwin", "x86_64").unwrap(),
            Platform::from_uname("Linux", "aarch64").unwrap(),
            Platform::from_uname("Linux", "x86_64").unwrap(),
        ];
        for parent in all {
            for worker in all {
                assert_eq!(needs_download(Some(parent), worker), parent != worker);
            }
            // A parent that is not a worker platform has no binary to send.
            assert!(needs_download(None, parent));
        }
    }

    /// The triple names the release archive: the same target self-update
    /// downloads for a machine of that OS and architecture.
    #[test]
    fn each_platform_names_the_release_target_of_its_machine() {
        for (os, arch) in [
            ("macos", "aarch64"),
            ("macos", "x86_64"),
            ("linux", "aarch64"),
            ("linux", "x86_64"),
        ] {
            let platform = Platform::from_rust(os, arch).unwrap();
            assert_eq!(
                Some(platform.triple()),
                crate::service::self_update::plan::target(os, arch)
            );
        }
    }

    #[test]
    fn a_failed_download_names_the_build_and_the_offline_way() {
        let linux = Platform::from_uname("Linux", "x86_64").unwrap();
        assert_eq!(
            download_failed(linux, "1.2.3", "no route to host"),
            "could not get belt 1.2.3 for x86_64-unknown-linux-gnu from its release (no route to host); without network access, build or fetch belt 1.2.3 for x86_64-unknown-linux-gnu and name it with --binary <path>; nothing was sent"
        );
    }

    #[test]
    fn a_version_matches_only_when_it_is_the_same_text() {
        let own = "belt 1.2.3\n";
        assert!(version_matches(own, b"belt 1.2.3\n"));
        assert!(version_matches(own, b"  belt 1.2.3\r\n"));
        assert!(!version_matches(own, b"belt 1.2.4\n"));
        assert!(!version_matches(own, b"belt 1.2.3 extra"));
        // A login shell's own output before the version is not the version.
        assert!(version_matches(own, b"welcome back\nbelt 1.2.3\n"));
        assert!(version_matches(own, b"a\r\nbelt 1.2.3\r\n"));
        assert!(!version_matches(own, b"belt 1.2.3\nwelcome back\n"));
        assert!(!version_matches(own, b"belt 1.2.3\nbelt 1.2.4\n"));
        assert!(!version_matches(own, b"xbelt 1.2.3\n"));
        assert!(!version_matches(own, b"not belt 1.2.3\n"));
        assert!(!version_matches(own, b""));
        assert!(!version_matches(own, &[0xff, 0xfe]));
        // Nothing matches a parent that knows no version of its own.
        assert!(!version_matches("", b""));
        assert!(!version_matches(" \n", b" \n"));
    }

    #[test]
    fn stderr_is_shown_as_its_last_line_bounded_and_plain() {
        assert_eq!(shown_stderr(b""), "");
        assert_eq!(shown_stderr(b" \n\n"), "");
        assert_eq!(
            shown_stderr(b"Warning: banner\nHost key verification failed.\n"),
            "; the remote side said: Host key verification failed."
        );
        assert_eq!(
            shown_stderr(b"a\x1b[31mb\n"),
            "; the remote side said: a[31mb"
        );
        let long = shown_stderr("x".repeat(500).as_bytes());
        assert_eq!(long.len(), "; the remote side said: ".len() + 203);
        assert!(long.ends_with("..."));
    }

    #[test]
    fn a_line_of_exactly_the_limit_is_not_marked_as_cut() {
        let exact = "y".repeat(200);
        assert_eq!(last_line(exact.as_bytes()), Some(exact.clone()));
        let over = "y".repeat(201);
        assert_eq!(last_line(over.as_bytes()), Some(format!("{exact}...")));
    }

    #[test]
    fn a_reported_version_is_shown_as_one_bounded_plain_line() {
        assert_eq!(shown_version(b"belt 0.1.0\nmore\n"), "more");
        assert_eq!(shown_version(b"hi\nbelt 0.1.0\n"), "belt 0.1.0");
        assert_eq!(shown_version(b""), "nothing");
        assert_eq!(shown_version(b"  \n"), "nothing");
        assert_eq!(shown_version(b" a\x1b[31mb \n"), "a[31mb");
        assert_eq!(shown_version("x".repeat(200).as_bytes()).len(), 80);
        assert_eq!(shown_version(&[b'v', 0xff]), "v\u{fffd}");
    }
}
