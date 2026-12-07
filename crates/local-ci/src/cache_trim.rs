//! What the caches leave out of an entry and which old entries they let go,
//! decided from names alone (the file system is read by the callers).
//!
//! An entry of the build cache keeps what the next job finds Fresh: the
//! dependencies from outside the workspace. The workspace's own crates are
//! built again in every job anyway (cargo fingerprints them by the time of
//! their sources, and every worktree has new ones), so their outputs, the test
//! binaries and the debug info beside them only make the entry bigger. They
//! are cut out of `deps/` and `.fingerprint/` of each profile, as
//! Swatinem/rust-cache does. `build/` (build scripts and their `OUT_DIR`) is
//! kept whole.
//!
//! The newer layout of cargo (1.100) has neither directory: every unit is in
//! `build/<package>/<hash>/`, so there the directory of each of the
//! workspace's packages goes as a whole and the others stay whole.
//!
//! A cache keeps only the newest few generations of one scope: the entries of
//! one job whose key changed because its lock (or its toolchain) did, or of one
//! `actions/cache` key whose hash did. Older ones would never be asked for
//! again and only wait for the size cap.

use std::collections::BTreeSet;

/// What a manifest (`Cargo.toml`) tells of the workspace: the names of the
/// crates it builds itself, and the members it lists.
#[derive(Debug, Default, PartialEq)]
pub struct Manifest {
    /// `package.name`, `lib.name` and the names of the `bin`, `test`, `bench`
    /// and `example` targets, as written
    pub names: Vec<String>,
    /// `workspace.members` (patterns, relative to the manifest)
    pub members: Vec<String>,
    /// `workspace.exclude`
    pub exclude: Vec<String>,
}

/// Read a manifest. One that does not parse names nothing: nothing is cut
/// for it, which costs room and never a rebuild.
pub fn manifest(text: &str) -> Manifest {
    let Ok(v) = text.parse::<toml::Table>() else {
        return Manifest::default();
    };
    let name = |t: Option<&toml::Value>| {
        t.and_then(|t| t.get("name"))
            .and_then(|n| n.as_str())
            .map(String::from)
    };
    let strings = |t: Option<&toml::Value>, k: &str| -> Vec<String> {
        t.and_then(|t| t.get(k))
            .and_then(|a| a.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|s| s.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut names: Vec<String> = [name(v.get("package")), name(v.get("lib"))]
        .into_iter()
        .flatten()
        .collect();
    for kind in ["bin", "test", "bench", "example"] {
        if let Some(a) = v.get(kind).and_then(|a| a.as_array()) {
            names.extend(a.iter().filter_map(|t| name(Some(t))));
        }
    }
    Manifest {
        names,
        members: strings(v.get("workspace"), "members"),
        exclude: strings(v.get("workspace"), "exclude"),
    }
}

/// The name of a crate as it is in the names of files: `-` becomes `_`.
pub fn normalize(name: &str) -> String {
    name.replace('-', "_")
}

/// The set the names of a workspace are looked up in: each name as written
/// (the `.fingerprint/` directories carry the package name) and normalized
/// (the files of `deps/` carry the crate name).
pub fn name_set<'a>(names: impl IntoIterator<Item = &'a str>) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    for n in names {
        set.insert(n.to_string());
        set.insert(normalize(n));
    }
    set
}

/// `<name>-<hash>` (the part of a file name before its first `.`): the name,
/// when what follows the last `-` is cargo's hash (hex digits).
fn stem_name(file: &str) -> Option<&str> {
    let stem = file.split('.').next().unwrap_or(file);
    let (name, hash) = stem.rsplit_once('-')?;
    (!name.is_empty() && hash.len() >= 8 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
        .then_some(name)
}

/// The extensions of a library cargo writes as `lib<crate>-<hash>.<ext>`.
const LIB_EXTS: [&str; 5] = ["rlib", "rmeta", "a", "so", "dylib"];

/// Whether a file of `deps/` or a directory of `.fingerprint/` is the output
/// of one of the workspace's crates (`names`, see [`name_set`]). The name
/// must be one of them exactly: a dependency whose name starts like a
/// member's (`foo-utils` beside `foo`) is not one.
pub fn of_workspace(file: &str, names: &BTreeSet<String>) -> bool {
    let Some(name) = stem_name(file) else {
        return false;
    };
    let ext = file.rsplit_once('.').map(|(_, e)| e);
    let name = match ext {
        Some(e) if LIB_EXTS.contains(&e) => match name.strip_prefix("lib") {
            Some(n) => n,
            None => return false,
        },
        _ => name,
    };
    names.contains(name)
}

/// Where in a profile directory a name is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum In {
    Deps,
    Fingerprint,
    Build,
}

/// Whether an entry of the build cache leaves `name` out: in `deps/`, debug
/// info (`*.dSYM`), an executable (a test or bin target: a file with no
/// extension and an execute bit, `executable`) and the workspace's own
/// outputs; in `.fingerprint/`, the workspace's own. A dependency's proc-macro
/// (`.dylib`, `.so`) and everything else of the dependencies stay. In
/// `build/`, the directory named as a package of the workspace, without a hash
/// (the newer layout); the older layout's `<package>-<hash>` stays.
pub fn cut(dir: In, name: &str, executable: bool, names: &BTreeSet<String>) -> bool {
    match dir {
        In::Deps => {
            name.ends_with(".dSYM")
                || (executable && !name.contains('.'))
                || of_workspace(name, names)
        }
        In::Fingerprint => of_workspace(name, names),
        In::Build => names.contains(name),
    }
}

/// The ids of the entries of one scope (each with the time of its last use)
/// past the newest `keep_n`; `keep` (the one just saved) counts as the newest.
/// `keep_n` 0 keeps every generation.
pub fn older_generations<T: Ord + Copy>(
    entries: &[(String, T)],
    keep: &str,
    keep_n: usize,
) -> Vec<String> {
    if keep_n == 0 {
        return Vec::new();
    }
    let mut v: Vec<&(String, T)> = entries.iter().collect();
    v.sort_by(|a, b| {
        (b.0 == keep)
            .cmp(&(a.0 == keep))
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.0.cmp(&b.0))
    });
    v.into_iter().skip(keep_n).map(|e| e.0.clone()).collect()
}

/// The family of an `actions/cache` key: the key with its last run of 8 or
/// more hex digits (a `hashFiles()`, a commit, a run number) put as `*`. Keys
/// of one family are generations of one cache; a key without such a run is a
/// family of its own. Only the last run goes, so that a key with two hashes
/// is one family per value of the first.
pub fn key_family(key: &str) -> String {
    let b = key.as_bytes();
    let mut end = b.len();
    while end > 0 {
        if !b[end - 1].is_ascii_hexdigit() {
            end -= 1;
            continue;
        }
        let mut start = end;
        while start > 0 && b[start - 1].is_ascii_hexdigit() {
            start -= 1;
        }
        if end - start >= 8 {
            return format!("{}*{}", &key[..start], &key[end..]);
        }
        end = start;
    }
    key.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_names_its_package_and_targets_and_lists_its_members() {
        let m = manifest(
            r#"
[package]
name = "my-app"
[lib]
name = "my_core"
[[bin]]
name = "tool"
[[test]]
name = "it"
[[bench]]
name = "speed"
[[example]]
name = "demo"
[[bin]]
path = "src/unnamed.rs"
[workspace]
members = ["crates/*", "tools/x"]
exclude = ["crates/old"]
"#,
        );
        assert_eq!(
            m.names,
            ["my-app", "my_core", "tool", "it", "speed", "demo"]
        );
        assert_eq!(m.members, ["crates/*", "tools/x"]);
        assert_eq!(m.exclude, ["crates/old"]);
        // a virtual manifest names nothing of its own
        let v = manifest("[workspace]\nmembers = [\"a\", 1]\n");
        assert!(v.names.is_empty());
        assert_eq!(v.members, ["a"]);
        assert_eq!(manifest("not = [toml"), Manifest::default());
    }

    #[test]
    fn names_are_looked_up_as_written_and_normalized() {
        let s = name_set(["my-app", "core"]);
        assert_eq!(
            s.into_iter().collect::<Vec<_>>(),
            ["core", "my-app", "my_app"]
        );
    }

    #[test]
    fn only_the_workspace_s_own_outputs_are_its() {
        let ws = name_set(["foo", "my-app"]);
        for f in [
            "foo-0123456789abcdef",
            "foo-0123456789abcdef.d",
            "libfoo-0123456789abcdef.rlib",
            "libfoo-0123456789abcdef.rmeta",
            "libmy_app-0123456789abcdef.dylib",
            "my_app-0123456789abcdef",
            "my-app-0123456789abcdef",
            "foo-0123456789abcdef.dSYM",
        ] {
            assert!(of_workspace(f, &ws), "{f}");
        }
        for f in [
            // a dependency that starts like a member
            "foo-utils-0123456789abcdef",
            "libfoo_utils-0123456789abcdef.rlib",
            "foo_bar-0123456789abcdef.d",
            // `libc`, not `lib` + `c`
            "libc-0123456789abcdef.d",
            // a library file without its `lib`
            "foo-0123456789abcdef.rlib",
            // not a hash
            "foo-bar",
            "foo-0123456",
            "-0123456789abcdef",
            "foo",
        ] {
            assert!(!of_workspace(f, &ws), "{f}");
        }
        let c = name_set(["c"]);
        assert!(!of_workspace("liblibc-0123456789abcdef.rlib", &c));
        assert!(of_workspace("libc-0123456789abcdef.rlib", &c));
    }

    #[test]
    fn deps_lose_debug_info_executables_and_the_workspace() {
        let ws = name_set(["app"]);
        let deps = |n: &str, x: bool| cut(In::Deps, n, x, &ws);
        assert!(deps("serde-0123456789abcdef.dSYM", false));
        assert!(deps("integration-0123456789abcdef", true));
        assert!(deps("libapp-0123456789abcdef.rlib", false));
        // a dependency's proc-macro is executable and has an extension
        assert!(!deps("libserde_derive-0123456789abcdef.dylib", true));
        assert!(!deps("libserde_derive-0123456789abcdef.so", true));
        assert!(!deps("serde-0123456789abcdef.d", false));
        assert!(!deps("libserde-0123456789abcdef.rlib", false));
        // a file with no extension that is not executable
        assert!(!deps("serde-0123456789abcdef", false));
        let fp = |n: &str| cut(In::Fingerprint, n, false, &ws);
        assert!(fp("app-0123456789abcdef"));
        assert!(!fp("serde-0123456789abcdef"));
        assert!(!fp("integration-0123456789abcdef"));
        // the newer layout: a directory for each package, nothing in its name
        let build = |n: &str| cut(In::Build, n, false, &ws);
        assert!(build("app"));
        assert!(!build("serde"));
        assert!(!build("app-utils"));
        // the older layout keeps `build/` whole
        assert!(!build("app-0123456789abcdef"));
    }

    #[test]
    fn the_newest_generations_and_the_one_just_saved_stay() {
        let e = |k: &str, t: u32| (k.to_string(), t);
        let all = [e("a", 1), e("b", 5), e("c", 3), e("d", 4)];
        assert_eq!(older_generations(&all, "b", 2), ["c", "a"]);
        // the one just saved stays even when another was used later
        assert_eq!(older_generations(&all, "a", 2), ["d", "c"]);
        assert_eq!(older_generations(&all, "a", 1), ["b", "d", "c"]);
        assert!(older_generations(&all, "b", 0).is_empty());
        assert!(older_generations(&all, "b", 4).is_empty());
        // equal times: by id
        let tie = [e("y", 1), e("x", 1), e("z", 1)];
        assert_eq!(older_generations(&tie, "z", 2), ["y"]);
    }

    #[test]
    fn a_key_s_family_puts_its_last_hash_as_a_star() {
        let h = "0123456789abcdef0123456789abcdef";
        assert_eq!(key_family(&format!("npm-Linux-{h}")), "npm-Linux-*");
        assert_eq!(key_family(&format!("tsc-{h}-v2")), "tsc-*-v2");
        assert_eq!(key_family(&format!("x-{h}-deadbeef01")), format!("x-{h}-*"));
        assert_eq!(key_family("run-1234567890"), "run-*");
        // short hex runs (a version, a word) are part of the family
        assert_eq!(key_family("node-cafe-v20"), "node-cafe-v20");
        assert_eq!(key_family("tsc-main"), "tsc-main");
        assert_eq!(key_family(""), "");
        assert_eq!(key_family(h), "*");
    }
}
