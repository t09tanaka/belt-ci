//! Report the exact helper versions resolved for this binary.
//!
//! Cargo.lock is read, not the members' manifests: the published package
//! carries the lock file but not `crates/`. It is read with the standard
//! library only, so the build script has no dependency to compile.

/// One `[[package]]` table of Cargo.lock: name, version and the entries of
/// its `dependencies` array (`"name"` or `"name version"`).
#[derive(Default)]
struct Package {
    name: String,
    version: String,
    dependencies: Vec<String>,
}

fn unquote(value: &str) -> &str {
    value
        .trim()
        .trim_end_matches(',')
        .trim()
        .trim_matches('"')
}

fn packages(lock: &str) -> Vec<Package> {
    let mut packages = Vec::new();
    let mut current: Option<Package> = None;
    let mut in_dependencies = false;
    for line in lock.lines() {
        let line = line.trim();
        if in_dependencies {
            if line.starts_with(']') {
                in_dependencies = false;
            } else if let Some(p) = current.as_mut() {
                if !line.is_empty() {
                    p.dependencies.push(unquote(line).to_owned());
                }
            }
            continue;
        }
        if line.starts_with('[') {
            packages.extend(current.take());
            if line == "[[package]]" {
                current = Some(Package::default());
            }
            continue;
        }
        let (Some(p), Some((key, value))) = (current.as_mut(), line.split_once('=')) else {
            continue;
        };
        match key.trim() {
            "name" => p.name = unquote(value).to_owned(),
            "version" => p.version = unquote(value).to_owned(),
            "dependencies" => {
                let value = value.trim();
                let inline = value.strip_prefix('[').unwrap_or(value);
                if let Some(inline) = inline.strip_suffix(']') {
                    p.dependencies.extend(
                        inline
                            .split(',')
                            .map(unquote)
                            .filter(|d| !d.is_empty())
                            .map(str::to_owned),
                    );
                } else {
                    in_dependencies = true;
                }
            }
            _ => {}
        }
    }
    packages.extend(current);
    packages
}

fn main() {
    println!("cargo:rerun-if-changed=Cargo.lock");
    let lock = std::fs::read_to_string("Cargo.lock").expect("Cargo.lock");
    let packages = packages(&lock);
    let own = packages
        .iter()
        .find(|p| p.name == env!("CARGO_PKG_NAME"))
        .expect("belt package in Cargo.lock");
    for (name, key) in [
        ("fast-worktree", "FAST_WORKTREE"),
        ("portool", "PORTOOL"),
        ("local-ci", "LOCAL_CI"),
        ("task-traffic-controller", "TTC"),
    ] {
        // Cargo appends a version to the direct edge when more than one
        // release of a crate is present in the dependency graph.
        let wanted = own
            .dependencies
            .iter()
            .find_map(|d| {
                let mut parts = d.split_whitespace();
                (parts.next() == Some(name)).then(|| parts.next())
            })
            .expect("direct helper dependency");
        let package = packages
            .iter()
            .find(|p| p.name == name && wanted.is_none_or(|v| p.version == v))
            .expect("helper package in Cargo.lock");
        println!("cargo:rustc-env=BELT_{key}_VERSION={}", package.version);
    }
}
