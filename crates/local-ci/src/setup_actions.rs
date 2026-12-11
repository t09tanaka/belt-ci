//! What a setup action asks of the host (`pnpm/action-setup`,
//! `oven-sh/setup-bun`, `astral-sh/setup-uv`, `jdx/mise-action`,
//! `dtolnay/rust-toolchain`, `actions/checkout`'s `path` and `submodules`).
//! Nothing is installed: a step of one of these checks that the tool is there
//! (and says which version it found against the one asked for). Pure: the
//! caller runs the probes.

/// A command whose first line of output tells the version of a tool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    pub bin: &'static str,
    pub args: &'static [&'static str],
    /// The version the workflow asks for, when it names one.
    pub want: Option<String>,
}

/// What a step of a setup action comes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// Check the tool (see [`Probe`]); then, for `dtolnay/rust-toolchain`,
    /// the components and targets it asks for.
    Check {
        probe: Probe,
        components: Vec<String>,
        targets: Vec<String>,
    },
    /// The step cannot be done here; the job fails with this.
    Refuse(String),
}

/// Inputs of a step: the `with:` value of a key (expanded, `None` when empty),
/// and the text of a file of the workspace.
pub struct Inputs<'a> {
    pub with: &'a dyn Fn(&str) -> Option<String>,
    pub read: &'a dyn Fn(&str) -> Option<String>,
}

/// Whether `name` (an action without its ref, in lower case) sets up a tool
/// on the machine: in a job container it has nothing to do (the image has
/// its tools).
pub fn sets_up_a_tool(name: &str) -> bool {
    name.starts_with("actions/setup-")
        || matches!(
            name,
            "ruby/setup-ruby"
                | "subosito/flutter-action"
                | "dart-lang/setup-dart"
                | "pnpm/action-setup"
                | "oven-sh/setup-bun"
                | "astral-sh/setup-uv"
                | "jdx/mise-action"
                | "dtolnay/rust-toolchain"
        )
}

/// A `with:` value that GitHub reads as true.
pub fn truthy(v: &str) -> bool {
    !matches!(
        v.trim().to_ascii_lowercase().as_str(),
        "" | "false" | "0" | "null" | "no" | "off"
    )
}

/// The items of a list input: separated by commas, spaces or lines.
pub fn list(v: &str) -> Vec<String> {
    v.split(|c: char| c == ',' || c.is_whitespace())
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect()
}

/// `latest`, `*` and the like ask for no version in particular.
fn version(v: Option<String>) -> Option<String> {
    v.map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty() && !matches!(v.as_str(), "latest" | "*" | "x"))
}

/// The version `package.json`'s `packageManager` gives `manager`
/// (`"pnpm@9.1.0+sha512.…"` → `9.1.0`).
pub fn package_manager_version(package_json: &str, manager: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(package_json).ok()?;
    let pm = v.get("packageManager")?.as_str()?;
    let rest = pm.strip_prefix(manager)?.strip_prefix('@')?;
    let ver = rest.split('+').next()?.trim();
    (!ver.is_empty()).then(|| ver.to_string())
}

/// Whether `have` (a tool's first line of output) is the version `want`
/// asks for: its first number starts with `want` without a leading `v` and a
/// trailing `.x` (`22` takes `v22.3.0`; `1.1` takes `1.1.4`).
pub fn version_matches(have: &str, want: &str) -> bool {
    let have = have.trim_start_matches(|c: char| !c.is_ascii_digit());
    let want = want.trim().trim_start_matches('v').trim_end_matches(".x");
    have.starts_with(want)
        && have[want.len()..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_ascii_digit())
}

/// Whether the `rustup component list --installed` output holds `component`
/// (`clippy` is `clippy-<host>`; `llvm-tools-preview` is `llvm-tools-<host>`).
pub fn component_installed(installed: &str, component: &str) -> bool {
    let c = component.trim_end_matches("-preview");
    installed
        .lines()
        .map(str::trim)
        .any(|l| l == c || l.strip_prefix(c).is_some_and(|r| r.starts_with('-')))
}

/// Whether the `rustup target list --installed` output holds `target`.
pub fn target_installed(installed: &str, target: &str) -> bool {
    installed.lines().any(|l| l.trim() == target)
}

/// The toolchain `dtolnay/rust-toolchain` is asked for: its `toolchain`
/// input, else the ref the action is used at (`@1.89`, `@stable`), unless
/// that is a commit.
pub fn rust_toolchain(uses: &str, input: Option<String>) -> Option<String> {
    input.or_else(|| {
        let r = uses.split_once('@')?.1;
        let commit = r.len() == 40 && r.chars().all(|c| c.is_ascii_hexdigit());
        (!commit && r != "master" && r != "main").then(|| r.to_string())
    })
}

/// The paths of the submodules a `.gitmodules` file declares.
pub fn submodule_paths(gitmodules: &str) -> Vec<String> {
    gitmodules
        .lines()
        .filter_map(|l| {
            let (k, v) = l.split_once('=')?;
            (k.trim() == "path").then(|| v.trim().to_string())
        })
        .filter(|p| !p.is_empty())
        .collect()
}

/// What a step of `name` (the action without its ref, in lower case) comes
/// to; `None` when it is not one of the actions this knows.
pub fn plan(name: &str, uses: &str, i: &Inputs) -> Option<Plan> {
    let check = |bin, args, want| Plan::Check {
        probe: Probe { bin, args, want },
        components: vec![],
        targets: vec![],
    };
    Some(match name {
        "pnpm/action-setup" => {
            if (i.with)("run_install").is_some_and(|v| truthy(&v)) {
                return Some(Plan::Refuse(
                    "pnpm/action-setup: run_install is not run here; install in a step of its own (`run: pnpm install`)".into(),
                ));
            }
            let want = version((i.with)("version")).or_else(|| {
                let file = (i.with)("package_json_file").unwrap_or_else(|| "package.json".into());
                package_manager_version(&(i.read)(&file)?, "pnpm")
            });
            check("pnpm", &["--version"], want)
        }
        "oven-sh/setup-bun" => check(
            "bun",
            &["--version"],
            version((i.with)("bun-version")).or_else(|| {
                let file = (i.with)("bun-version-file")?;
                let text = (i.read)(&file)?;
                // `.bun-version`, or `package.json`'s `packageManager`
                package_manager_version(&text, "bun")
                    .or_else(|| version(text.lines().next().map(String::from)))
            }),
        ),
        "astral-sh/setup-uv" => check("uv", &["--version"], version((i.with)("version"))),
        "jdx/mise-action" => check("mise", &["--version"], version((i.with)("version"))),
        "dtolnay/rust-toolchain" => {
            let toolchain = rust_toolchain(uses, (i.with)("toolchain"));
            Plan::Check {
                probe: Probe {
                    bin: "rustc",
                    args: &["--version"],
                    // a channel (`stable`, `nightly`) is not a version
                    want: toolchain.filter(|t| t.starts_with(|c: char| c.is_ascii_digit())),
                },
                components: (i.with)("components").map(|v| list(&v)).unwrap_or_default(),
                targets: (i.with)("targets")
                    .or_else(|| (i.with)("target"))
                    .map(|v| list(&v))
                    .unwrap_or_default(),
            }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn inputs<'a>(
        with: &'a HashMap<&str, &str>,
        files: &'a HashMap<&str, &str>,
    ) -> (
        impl Fn(&str) -> Option<String> + 'a,
        impl Fn(&str) -> Option<String> + 'a,
    ) {
        (
            move |k: &str| with.get(k).map(|v| v.to_string()).filter(|v| !v.is_empty()),
            move |f: &str| files.get(f).map(|v| v.to_string()),
        )
    }

    fn plan_of(
        name: &str,
        uses: &str,
        with: &[(&str, &str)],
        files: &[(&str, &str)],
    ) -> Option<Plan> {
        let with: HashMap<_, _> = with.iter().cloned().collect();
        let files: HashMap<_, _> = files.iter().cloned().collect();
        let (w, r) = inputs(&with, &files);
        plan(name, uses, &Inputs { with: &w, read: &r })
    }

    fn want(p: Option<Plan>) -> (&'static str, Option<String>) {
        match p.unwrap() {
            Plan::Check { probe, .. } => (probe.bin, probe.want),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn pnpm_from_input_or_package_json() {
        assert_eq!(
            want(plan_of(
                "pnpm/action-setup",
                "pnpm/action-setup@v4",
                &[("version", "9")],
                &[]
            )),
            ("pnpm", Some("9".into()))
        );
        let pkg = r#"{"packageManager": "pnpm@9.1.0+sha512.abc"}"#;
        assert_eq!(
            want(plan_of(
                "pnpm/action-setup",
                "x",
                &[],
                &[("package.json", pkg)]
            )),
            ("pnpm", Some("9.1.0".into()))
        );
        assert_eq!(
            want(plan_of(
                "pnpm/action-setup",
                "x",
                &[("package_json_file", "app/package.json")],
                &[("app/package.json", pkg)]
            )),
            ("pnpm", Some("9.1.0".into()))
        );
        assert_eq!(
            want(plan_of("pnpm/action-setup", "x", &[], &[])),
            ("pnpm", None)
        );
        assert!(matches!(
            plan_of("pnpm/action-setup", "x", &[("run_install", "true")], &[]),
            Some(Plan::Refuse(m)) if m.contains("run_install")
        ));
        assert_eq!(
            want(plan_of(
                "pnpm/action-setup",
                "x",
                &[("run_install", "false")],
                &[]
            )),
            ("pnpm", None)
        );
    }

    #[test]
    fn bun_uv_and_mise() {
        assert_eq!(
            want(plan_of(
                "oven-sh/setup-bun",
                "x",
                &[("bun-version", "1.1.4")],
                &[]
            )),
            ("bun", Some("1.1.4".into()))
        );
        assert_eq!(
            want(plan_of(
                "oven-sh/setup-bun",
                "x",
                &[("bun-version", "latest")],
                &[]
            )),
            ("bun", None)
        );
        assert_eq!(
            want(plan_of(
                "oven-sh/setup-bun",
                "x",
                &[("bun-version-file", ".bun-version")],
                &[(".bun-version", "1.2.0\n")]
            )),
            ("bun", Some("1.2.0".into()))
        );
        assert_eq!(
            want(plan_of(
                "oven-sh/setup-bun",
                "x",
                &[("bun-version-file", "package.json")],
                &[("package.json", r#"{"packageManager":"bun@1.1.30"}"#)]
            )),
            ("bun", Some("1.1.30".into()))
        );
        assert_eq!(
            want(plan_of(
                "oven-sh/setup-bun",
                "x",
                &[("bun-version-file", "none")],
                &[]
            )),
            ("bun", None)
        );
        assert_eq!(
            want(plan_of(
                "astral-sh/setup-uv",
                "x",
                &[("version", "0.5.1")],
                &[]
            )),
            ("uv", Some("0.5.1".into()))
        );
        assert_eq!(
            want(plan_of(
                "jdx/mise-action",
                "x",
                &[("version", "2024.12.1")],
                &[]
            )),
            ("mise", Some("2024.12.1".into()))
        );
        assert_eq!(plan_of("someone/else", "x", &[], &[]), None);
    }

    #[test]
    fn rust_toolchain_components_and_targets() {
        let p = plan_of(
            "dtolnay/rust-toolchain",
            "dtolnay/rust-toolchain@stable",
            &[
                ("components", "clippy, rustfmt"),
                ("targets", "wasm32-unknown-unknown"),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(
            p,
            Plan::Check {
                probe: Probe {
                    bin: "rustc",
                    args: &["--version"],
                    want: None
                },
                components: vec!["clippy".into(), "rustfmt".into()],
                targets: vec!["wasm32-unknown-unknown".into()],
            }
        );
        assert_eq!(
            want(plan_of(
                "dtolnay/rust-toolchain",
                "dtolnay/rust-toolchain@1.89",
                &[],
                &[]
            )),
            ("rustc", Some("1.89".into()))
        );
        assert_eq!(
            want(plan_of(
                "dtolnay/rust-toolchain",
                "dtolnay/rust-toolchain@stable",
                &[("toolchain", "1.85.0")],
                &[]
            )),
            ("rustc", Some("1.85.0".into()))
        );
        match plan_of("dtolnay/rust-toolchain", "x", &[("target", "a b")], &[]).unwrap() {
            Plan::Check { targets, .. } => assert_eq!(targets, vec!["a", "b"]),
            p => panic!("{p:?}"),
        }
    }

    #[test]
    fn toolchain_from_the_ref() {
        let sha = "39008827e6b4319a349e9a42dfc90579dd25f1ca";
        assert_eq!(rust_toolchain(&format!("d/r@{sha}"), None), None);
        assert_eq!(rust_toolchain("d/r@master", None), None);
        assert_eq!(rust_toolchain("d/r@main", None), None);
        assert_eq!(rust_toolchain("d/r", None), None);
        assert_eq!(
            rust_toolchain("d/r@nightly", None).as_deref(),
            Some("nightly")
        );
        assert_eq!(
            rust_toolchain("d/r@nightly", Some("1.2".into())).as_deref(),
            Some("1.2")
        );
        // 40 characters, not all hex: a branch name
        let not_sha = "g".repeat(40);
        assert_eq!(
            rust_toolchain(&format!("d/r@{not_sha}"), None),
            Some(not_sha.clone())
        );
        assert_eq!(
            rust_toolchain(&format!("d/r@{}", &sha[..39]), None).as_deref(),
            Some(&sha[..39])
        );
    }

    #[test]
    fn versions() {
        assert!(version_matches("v22.3.0", "22"));
        assert!(version_matches("v22.3.0", "v22.x"));
        assert!(version_matches("rustc 1.89.0 (abc 2025)", "1.89"));
        assert!(version_matches("1.1.4", "1.1.4"));
        assert!(!version_matches("1.10.0", "1.1"));
        assert!(!version_matches("2.0", "1"));
        assert!(version_matches("1.1", "1.1"));
    }

    #[test]
    fn components_and_targets() {
        let installed = "cargo-aarch64-apple-darwin\nclippy-aarch64-apple-darwin\nllvm-tools-aarch64-apple-darwin\nrust-src\n";
        assert!(component_installed(installed, "clippy"));
        assert!(component_installed(installed, "llvm-tools-preview"));
        assert!(component_installed(installed, "rust-src"));
        assert!(!component_installed(installed, "rustfmt"));
        assert!(!component_installed(installed, "clip"));
        assert!(target_installed(
            "aarch64-apple-darwin\nwasm32-wasip1\n",
            "wasm32-wasip1"
        ));
        assert!(!target_installed("wasm32-wasip1\n", "wasm32"));
    }

    #[test]
    fn tools_set_up() {
        for n in [
            "actions/setup-node",
            "actions/setup-python",
            "dtolnay/rust-toolchain",
            "jdx/mise-action",
            "ruby/setup-ruby",
            "subosito/flutter-action",
            "dart-lang/setup-dart",
            "pnpm/action-setup",
            "oven-sh/setup-bun",
            "astral-sh/setup-uv",
        ] {
            assert!(sets_up_a_tool(n), "{n}");
        }
        for n in ["actions/checkout", "actions/cache", "someone/setup-x"] {
            assert!(!sets_up_a_tool(n), "{n}");
        }
    }

    #[test]
    fn small_parsers() {
        assert!(truthy("true") && truthy("recursive") && truthy("TRUE"));
        for f in ["", "false", "0", "null", "no", "off", " False "] {
            assert!(!truthy(f), "{f}");
        }
        assert_eq!(list("a, b\nc  d,"), vec!["a", "b", "c", "d"]);
        assert_eq!(
            submodule_paths("[submodule \"x\"]\n\tpath = vendor/x\n\turl = u\n[submodule \"y\"]\n path=y\n path =\n"),
            vec!["vendor/x", "y"]
        );
        assert_eq!(package_manager_version("{}", "pnpm"), None);
        assert_eq!(package_manager_version("not json", "pnpm"), None);
        assert_eq!(
            package_manager_version(r#"{"packageManager":"yarn@4.0.0"}"#, "pnpm"),
            None
        );
        assert_eq!(
            package_manager_version(r#"{"packageManager":"pnpm@"}"#, "pnpm"),
            None
        );
        assert_eq!(
            package_manager_version(r#"{"packageManager":"pnpmx@1"}"#, "pnpm"),
            None
        );
        assert_eq!(version(Some(" * ".into())), None);
        assert_eq!(version(Some("x".into())), None);
    }
}
