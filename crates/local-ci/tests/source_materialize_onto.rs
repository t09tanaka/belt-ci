//! `materialize_onto`: laying a captured source over a directory that may
//! already hold it (a fresh checkout of the commit), writing only what is
//! missing or different.

#![allow(clippy::disallowed_methods)] // the tests build their own commands

mod common;
use local_ci::source::{
    capture_directory, default_store, materialize_from, materialize_onto, seal_manifest,
    LaidSource, ObjectStore, RelPath, SourceError, SourceManifest, SubmoduleRef,
};
use local_ci::ExecContext;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

struct Fx {
    _tmp: common::Tmp,
    root: PathBuf,
    ctx: ExecContext,
    store: ObjectStore,
}

fn fx() -> Fx {
    let tmp = common::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let home = root.join("home");
    let ctx = ExecContext::new(
        [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", home.to_str().unwrap()),
            ("LOCAL_CI_HOME", home.to_str().unwrap()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect(),
    );
    let store = default_store(&ctx).unwrap();
    Fx {
        _tmp: tmp,
        root,
        ctx,
        store,
    }
}

impl Fx {
    /// A source directory of `files` (a link when the content starts with
    /// `->`, executable when the name ends in `.sh`), captured.
    fn capture(&self, name: &str, files: &[(&str, &str)]) -> SourceManifest {
        let dir = self.root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        for (p, c) in files {
            let full = dir.join(p);
            std::fs::create_dir_all(full.parent().unwrap()).unwrap();
            if let Some(t) = c.strip_prefix("->") {
                symlink(t, &full).unwrap();
            } else {
                std::fs::write(&full, c).unwrap();
                if p.ends_with(".sh") {
                    std::fs::set_permissions(&full, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
            }
        }
        capture_directory(&self.ctx, &dir, &Default::default())
            .unwrap()
            .manifest
    }
    /// What a fresh checkout would be: the manifest materialized elsewhere.
    fn dest_of(&self, name: &str, m: &SourceManifest) -> PathBuf {
        let dest = self.root.join(name);
        materialize_from(&self.store, m, &dest).unwrap();
        dest
    }
    fn entries(&self, parent: &str) -> Vec<String> {
        let mut v: Vec<_> = std::fs::read_dir(self.root.join(parent))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }
}

fn mode(p: &Path) -> u32 {
    std::fs::symlink_metadata(p).unwrap().permissions().mode() & 0o777
}

fn age(p: &Path) {
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.set_modified(old).unwrap();
}

#[test]
fn an_identical_tree_is_left_alone_and_nothing_is_staged() {
    let f = fx();
    let big = "x".repeat(200_000);
    let m = f.capture(
        "src",
        &[
            ("a.txt", "a\n"),
            ("deep/er/b.txt", "b\n"),
            ("big.txt", &big),
            ("run.sh", "#!/bin/sh\n"),
            ("empty.txt", ""),
            ("l", "->a.txt"),
        ],
    );
    let dest = f.dest_of("ws", &m);
    let files = ["a.txt", "deep/er/b.txt", "big.txt", "run.sh", "empty.txt"];
    for p in files {
        age(&dest.join(p));
    }
    let ino: Vec<u64> = files
        .iter()
        .map(|p| std::fs::metadata(dest.join(p)).unwrap().ino())
        .collect();
    let before = f.entries("");
    let laid = materialize_onto(&f.store, &m, &dest).unwrap();
    assert_eq!(
        laid,
        LaidSource {
            kept: 6,
            written: 0
        }
    );
    for (p, i) in files.iter().zip(ino) {
        let md = std::fs::metadata(dest.join(p)).unwrap();
        assert_eq!(md.ino(), i, "{p} was rewritten");
        assert_eq!(
            md.modified().unwrap(),
            SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000),
            "{p} was touched"
        );
    }
    assert_eq!(f.entries(""), before, "something was staged next to dest");
}

#[test]
fn a_file_that_differs_in_any_way_is_replaced() {
    let f = fx();
    let mut big = vec![7u8; 200_000];
    f.capture(
        "src",
        &[
            ("same_len.txt", "one"),
            ("short.txt", "ab"),
            ("run.sh", "#!/bin/sh\n"),
            ("plain.txt", "plain"),
            ("gone.txt", "was deleted in dest"),
            ("d/missing.txt", "new dir"),
        ],
    );
    let big_m = {
        // a tail difference past the first read buffer
        std::fs::write(f.root.join("src/big.bin"), &big).unwrap();
        capture_directory(&f.ctx, &f.root.join("src"), &Default::default())
            .unwrap()
            .manifest
    };
    let dest = f.dest_of("ws", &big_m);
    std::fs::write(dest.join("same_len.txt"), "two").unwrap();
    std::fs::write(dest.join("short.txt"), "abc").unwrap();
    std::fs::set_permissions(dest.join("run.sh"), std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::set_permissions(
        dest.join("plain.txt"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::remove_file(dest.join("gone.txt")).unwrap();
    std::fs::remove_dir_all(dest.join("d")).unwrap();
    *big.last_mut().unwrap() = 8;
    std::fs::write(dest.join("big.bin"), &big).unwrap();
    // a file only the destination has stays
    std::fs::write(dest.join("extra.txt"), "prepared").unwrap();
    let hard = f.root.join("hard");
    std::fs::hard_link(dest.join("run.sh"), &hard).unwrap();

    let laid = materialize_onto(&f.store, &big_m, &dest).unwrap();
    assert_eq!(
        laid,
        LaidSource {
            kept: 0,
            written: 7
        }
    );
    assert_eq!(std::fs::read(dest.join("same_len.txt")).unwrap(), b"one");
    assert_eq!(std::fs::read(dest.join("short.txt")).unwrap(), b"ab");
    assert_eq!(
        std::fs::read(dest.join("gone.txt")).unwrap(),
        b"was deleted in dest"
    );
    assert_eq!(
        std::fs::read(dest.join("d/missing.txt")).unwrap(),
        b"new dir"
    );
    big[199_999] = 7;
    assert_eq!(std::fs::read(dest.join("big.bin")).unwrap(), big);
    assert_eq!(mode(&dest.join("run.sh")), 0o755);
    assert_eq!(mode(&dest.join("plain.txt")), 0o644);
    assert_eq!(std::fs::read(dest.join("extra.txt")).unwrap(), b"prepared");
    // the old inode (a clone of a cache file elsewhere) was not written to
    assert_eq!(mode(&hard), 0o644);
    // and the result is exactly the manifest
    let fresh = f.dest_of("fresh", &big_m);
    for p in [
        "same_len.txt",
        "short.txt",
        "run.sh",
        "plain.txt",
        "big.bin",
    ] {
        assert_eq!(
            std::fs::read(dest.join(p)).unwrap(),
            std::fs::read(fresh.join(p)).unwrap(),
            "{p}"
        );
    }
    // a second pass keeps everything
    assert_eq!(
        materialize_onto(&f.store, &big_m, &dest).unwrap(),
        LaidSource {
            kept: 7,
            written: 0
        }
    );
}

#[test]
fn links_and_files_swap_places_and_nothing_is_written_through_a_link() {
    let f = fx();
    let m = f.capture(
        "src",
        &[
            ("a", "->t1"),
            ("b", "->t2"),
            ("c", "->same"),
            ("e", "now a file"),
            ("link", "new"),
        ],
    );
    let dest = f.root.join("ws");
    std::fs::create_dir(&dest).unwrap();
    std::fs::write(dest.join("a"), "was a file").unwrap();
    symlink("old", dest.join("b")).unwrap();
    symlink("same", dest.join("c")).unwrap();
    symlink("/somewhere", dest.join("e")).unwrap();
    let outside = f.root.join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("victim"), "keep").unwrap();
    symlink(outside.join("victim"), dest.join("link")).unwrap();

    let laid = materialize_onto(&f.store, &m, &dest).unwrap();
    assert_eq!(
        laid,
        LaidSource {
            kept: 1,
            written: 4
        }
    );
    assert_eq!(std::fs::read_link(dest.join("a")).unwrap(), Path::new("t1"));
    assert_eq!(std::fs::read_link(dest.join("b")).unwrap(), Path::new("t2"));
    assert_eq!(
        std::fs::read_link(dest.join("c")).unwrap(),
        Path::new("same")
    );
    assert!(std::fs::symlink_metadata(dest.join("e")).unwrap().is_file());
    assert_eq!(std::fs::read(dest.join("e")).unwrap(), b"now a file");
    assert_eq!(std::fs::read(outside.join("victim")).unwrap(), b"keep");
    assert!(std::fs::symlink_metadata(dest.join("link"))
        .unwrap()
        .is_file());
}

#[test]
fn a_directory_in_the_way_or_a_link_above_is_refused_and_nothing_is_deleted() {
    let f = fx();
    let m = f.capture("src", &[("n", "file"), ("dir/x", "x")]);
    // a directory where a file belongs
    let dest = f.root.join("ws1");
    std::fs::create_dir_all(dest.join("n")).unwrap();
    std::fs::write(dest.join("n/keep"), "k").unwrap();
    let e = materialize_onto(&f.store, &m, &dest).unwrap_err();
    assert!(e.to_string().contains("is a directory"), "{e:#}");
    assert!(dest.join("n/keep").exists());
    // a link where a directory belongs
    let dest = f.root.join("ws2");
    let outside = f.root.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::create_dir(&dest).unwrap();
    symlink(&outside, dest.join("dir")).unwrap();
    let e = materialize_onto(&f.store, &m, &dest).unwrap_err();
    assert!(
        matches!(
            e.downcast_ref::<SourceError>(),
            Some(SourceError::UnsafePath { .. })
        ),
        "{e:#}"
    );
    assert!(!outside.join("x").exists());
    // a file where a directory belongs
    let dest = f.root.join("ws3");
    std::fs::create_dir(&dest).unwrap();
    std::fs::write(dest.join("dir"), "file").unwrap();
    let e = materialize_onto(&f.store, &m, &dest).unwrap_err();
    assert!(
        matches!(
            e.downcast_ref::<SourceError>(),
            Some(SourceError::UnsafePath { .. })
        ),
        "{e:#}"
    );
    assert_eq!(std::fs::read(dest.join("dir")).unwrap(), b"file");
    // dest itself must be a directory
    let e = materialize_onto(&f.store, &m, &f.root.join("absent")).unwrap_err();
    assert!(!e.to_string().is_empty());
}

#[test]
fn a_store_object_that_does_not_match_its_hash_is_refused() {
    let f = fx();
    let m = f.capture("src", &[("a.txt", "the bytes")]);
    let hash = &m.object_manifest.entries[0].hash;
    // damaged in place: the store trusts nothing it reads back
    let path = f.store.root().join("objects");
    let mut found = None;
    let mut todo = vec![path];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(d).unwrap() {
            let e = e.unwrap().path();
            if e.is_dir() {
                todo.push(e);
            } else if e.to_string_lossy().contains(&hash[2..]) {
                found = Some(e);
            }
        }
    }
    let obj = found.expect("the object file");
    std::fs::set_permissions(&obj, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::write(&obj, "the bytez").unwrap();
    let dest = f.root.join("ws");
    std::fs::create_dir(&dest).unwrap();
    let e = materialize_onto(&f.store, &m, &dest).unwrap_err();
    assert!(
        matches!(
            e.downcast_ref::<SourceError>(),
            Some(SourceError::Corrupt { .. })
        ),
        "{e:#}"
    );
}

#[test]
fn a_submodule_directory_that_exists_is_filled_from_its_own_manifest() {
    let f = fx();
    let nested = f.capture("subsrc", &[("lib.txt", "lib\n"), ("inner/z.txt", "z\n")]);
    let mut outer = f.capture("outer", &[("a.txt", "a\n")]);
    outer.submodules.push(SubmoduleRef {
        path: RelPath::new("vendor/lib"),
        revision: "0".repeat(40),
        source_id: Some(nested.source_id.clone()),
        dirty: true,
    });
    let outer = seal_manifest(outer);
    // the checkout left the (empty) submodule directory
    let dest = f.root.join("ws");
    std::fs::create_dir_all(dest.join("vendor/lib")).unwrap();
    let laid = materialize_onto(&f.store, &outer, &dest).unwrap();
    assert_eq!(
        laid,
        LaidSource {
            kept: 0,
            written: 3
        }
    );
    assert_eq!(
        std::fs::read(dest.join("vendor/lib/inner/z.txt")).unwrap(),
        b"z\n"
    );
    // and one that is missing is made
    let dest2 = f.root.join("ws2");
    std::fs::create_dir(&dest2).unwrap();
    assert_eq!(
        materialize_onto(&f.store, &outer, &dest2).unwrap(),
        LaidSource {
            kept: 0,
            written: 3
        }
    );
    // a file where the submodule's directory belongs is refused
    let dest3 = f.root.join("ws3");
    std::fs::create_dir_all(dest3.join("vendor")).unwrap();
    std::fs::write(dest3.join("vendor/lib"), "file").unwrap();
    assert!(materialize_onto(&f.store, &outer, &dest3).is_err());
    // an entry under a submodule's path is corrupt
    let mut bad = outer.clone();
    bad.object_manifest.entries = nested_entry_under(&outer, &nested);
    let dest4 = f.root.join("ws4");
    std::fs::create_dir(&dest4).unwrap();
    assert!(materialize_onto(&f.store, &seal_manifest(bad), &dest4).is_err());
}

fn nested_entry_under(
    outer: &SourceManifest,
    nested: &SourceManifest,
) -> Vec<local_ci::source::FileEntry> {
    let mut e = outer.object_manifest.entries.clone();
    let mut inner = nested.object_manifest.entries[0].clone();
    inner.path = RelPath::new("vendor/lib/lib.txt");
    e.push(inner);
    e.sort_by(|a, b| a.path.cmp(&b.path));
    e
}

#[test]
fn a_laid_tree_of_many_files_is_verified_in_parallel_and_any_changed_byte_is_refused() {
    // more files than one hashing thread takes, so the scan is spread out
    let names: Vec<String> = (0..200).map(|i| format!("d{}/f{i}.txt", i % 7)).collect();
    let contents: Vec<String> = (0..200).map(|i| format!("content {i}\n")).collect();
    let files: Vec<(&str, &str)> = names
        .iter()
        .zip(&contents)
        .map(|(n, c)| (n.as_str(), c.as_str()))
        .collect();
    let f = fx();
    let m = f.capture("src", &files);
    let dest = f.root.join("dest");
    std::fs::create_dir_all(&dest).unwrap();
    materialize_onto(&f.store, &m, &dest).unwrap();
    local_ci::source::verify_materialized_from(&f.store, &m, &dest).unwrap();
    // the same size, one byte changed, after the source was laid
    std::fs::write(dest.join("d3/f150.txt"), "content 15O\n").unwrap();
    assert!(local_ci::source::verify_materialized_from(&f.store, &m, &dest).is_err());
    std::fs::write(dest.join("d3/f150.txt"), "content 150\n").unwrap();
    local_ci::source::verify_materialized_from(&f.store, &m, &dest).unwrap();
    // a file the source does not have
    std::fs::write(dest.join("d0/extra"), "x").unwrap();
    assert!(local_ci::source::verify_materialized_from(&f.store, &m, &dest).is_err());
}
