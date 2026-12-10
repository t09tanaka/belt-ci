//! Copy-on-write directory clones.
//!
//! On macOS, `clonefile(2)` clones a whole directory tree in one syscall on
//! APFS. That single call is the point: cloning file by file (`cp -Rc`)
//! takes about as long as `npm ci` itself, while one call on the directory
//! is an order of magnitude faster. On Linux there is no call for a tree:
//! the files are cloned one by one with the `FICLONE` ioctl (Btrfs, XFS with
//! reflinks), which is cheap only on such a file system, so whether a
//! directory can be cloned is asked of its file system ([`available`]), once
//! per device. Where it cannot, the clone stages are skipped and `npm ci` is
//! the only path.

use std::fs;
use std::io;
use std::path::Path;

/// Whether directories under `dir` can be cloned cheaply: always on macOS
/// (as it was), on Linux when a file made there can be reflinked (decided
/// once per device and remembered), never elsewhere. `dir` must exist, or a
/// parent of what is to be made: a path that cannot be examined says no.
pub fn available(dir: &Path) -> bool {
    #[cfg(target_os = "macos")]
    {
        let _ = dir;
        true
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        // (the cache directory is made when first used: its nearest
        // existing parent is on the same device)
        let Some(dev) = dir
            .ancestors()
            .find_map(|d| fs::metadata(d).ok())
            .map(|m| m.dev())
        else {
            return false;
        };
        let probe_in = dir.ancestors().find(|d| d.is_dir()).unwrap_or(dir);
        cached(&PROBED, dev, || reflink_works(probe_in))
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = dir;
        false
    }
}

/// What was learned about each device: whether reflinks work on it.
#[cfg(target_os = "linux")]
static PROBED: std::sync::Mutex<Vec<(u64, bool)>> = std::sync::Mutex::new(Vec::new());

/// The answer remembered for `dev` in `known`, else `probe()`'s, remembered.
/// `None` is "could not tell" (no place to write the probe, say): it says
/// no for now and is asked again next time.
#[cfg(any(target_os = "linux", test))]
fn cached(
    known: &std::sync::Mutex<Vec<(u64, bool)>>,
    dev: u64,
    probe: impl FnOnce() -> Option<bool>,
) -> bool {
    let mut known = known.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, answer)) = known.iter().find(|(d, _)| *d == dev) {
        return *answer;
    }
    let Some(answer) = probe() else {
        return false;
    };
    known.push((dev, answer));
    answer
}

/// What a failed `FICLONE` says about the file system: `Some(false)` when
/// it cannot clone (the kernel's answers for that), `None` for anything else
/// (an interruption, no space, a permission): that is not about the device.
#[cfg(any(target_os = "linux", test))]
fn clone_refusal(e: &io::Error) -> Option<bool> {
    match e.raw_os_error() {
        Some(libc::EOPNOTSUPP | libc::EXDEV | libc::EINVAL | libc::ENOTTY) => Some(false),
        _ => None,
    }
}

/// Whether a file in `dir` can be cloned to another there; `None` when the
/// probe files could not be made or filled, which says nothing about reflinks.
#[cfg(target_os = "linux")]
fn reflink_works(dir: &Path) -> Option<bool> {
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let name = |side: &str| {
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        dir.join(format!(".reflink-probe-{}-{n}-{side}", std::process::id()))
    };
    let (from_path, to_path) = (name("from"), name("to"));
    let made = |p: &Path| {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(p)
    };
    let works = match (made(&from_path), made(&to_path)) {
        (Ok(mut from), Ok(to)) => match from.write_all(&[0u8; 4096]) {
            Ok(()) => match ficlone(&from, &to) {
                Ok(()) => Some(true),
                Err(e) => clone_refusal(&e),
            },
            Err(_) => None,
        },
        _ => None,
    };
    let _ = fs::remove_file(&from_path);
    let _ = fs::remove_file(&to_path);
    works
}

/// `FICLONE` (`_IOW(0x94, 9, int)`): make `to` share the data of `from`.
#[cfg(target_os = "linux")]
fn ficlone(from: &fs::File, to: &fs::File) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    const FICLONE: libc::c_ulong = 0x4004_9409;
    // SAFETY: both descriptors are open for the call; the ioctl takes the
    // source descriptor as its argument and keeps nothing.
    let rc = unsafe { libc::ioctl(to.as_raw_fd(), FICLONE as _, from.as_raw_fd()) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Clone the file or directory `src` to `dst` (which must not exist).
#[cfg(target_os = "macos")]
pub fn clone_dir(src: &Path, dst: &Path) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let s = CString::new(src.as_os_str().as_bytes())?;
    let d = CString::new(dst.as_os_str().as_bytes())?;
    // SAFETY: both arguments are valid NUL-terminated paths that outlive
    // the call; clonefile does not retain them.
    let rc = unsafe { libc::clonefile(s.as_ptr(), d.as_ptr(), 0) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Clone the file or directory `src` to `dst` (which must not exist): the
/// tree is walked and each regular file reflinked. Nothing is left at `dst`
/// when it fails.
#[cfg(target_os = "linux")]
pub fn clone_dir(src: &Path, dst: &Path) -> io::Result<()> {
    clone_tree(src, dst, &|from, to| {
        let (from, to) = (fs::File::open(from)?, to);
        ficlone(&from, to)
    })
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn clone_dir(_src: &Path, _dst: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "directory clones need macOS clonefile(2) or Linux FICLONE",
    ))
}

/// [`clone_dir`] for a platform with no call for a tree: the directories,
/// symlinks and file modes are made here, `file(from, to)` fills each new
/// regular file `to` from `from`. The tree is made beside `dst` and renamed
/// into place; a failure removes what was made, whatever its modes.
#[cfg(any(target_os = "linux", test))]
fn clone_tree(
    src: &Path,
    dst: &Path,
    file: &dyn Fn(&Path, &fs::File) -> io::Result<()>,
) -> io::Result<()> {
    if dst.symlink_metadata().is_ok() {
        // (not ours to remove)
        return Err(io::Error::from(io::ErrorKind::AlreadyExists));
    }
    // Built beside `dst` under a name of its own and renamed into place when
    // whole, so that nothing partial is ever at `dst`.
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let staging = {
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut name = std::ffi::OsString::from(".");
        name.push(dst.file_name().unwrap_or_default());
        name.push(format!(".cloning-{}-{n}", std::process::id()));
        dst.with_file_name(name)
    };
    let made = clone_into(src, &staging, file).and_then(|()| fs::rename(&staging, dst));
    if made.is_err() {
        remove_tree(&staging);
    }
    made
}

/// Remove what a failed clone made at `path`, read-only directories (a copy
/// of a module cache) included.
#[cfg(any(target_os = "linux", test))]
fn remove_tree(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    fn writable(path: &Path) {
        if let Ok(m) = path.symlink_metadata() {
            if m.is_dir() {
                let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
                if let Ok(entries) = fs::read_dir(path) {
                    entries.flatten().for_each(|e| writable(&e.path()));
                }
            }
        }
    }
    writable(path);
    let _ = match path.symlink_metadata() {
        Ok(m) if m.is_dir() => fs::remove_dir_all(path),
        Ok(_) => fs::remove_file(path),
        Err(_) => Ok(()),
    };
}

#[cfg(any(target_os = "linux", test))]
fn clone_into(
    src: &Path,
    dst: &Path,
    file: &dyn Fn(&Path, &fs::File) -> io::Result<()>,
) -> io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let meta = src.symlink_metadata()?;
    let kind = meta.file_type();
    if kind.is_symlink() {
        std::os::unix::fs::symlink(fs::read_link(src)?, dst)
    } else if kind.is_dir() {
        fs::create_dir(dst)?;
        for e in fs::read_dir(src)? {
            let e = e?;
            clone_into(&e.path(), &dst.join(e.file_name()), file)?;
        }
        // (last: a read-only directory is still filled)
        fs::set_permissions(dst, fs::Permissions::from_mode(meta.permissions().mode()))
    } else if kind.is_file() {
        let to = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(meta.permissions().mode() & 0o7777)
            .open(dst)?;
        file(src, &to)?;
        fs::set_permissions(dst, fs::Permissions::from_mode(meta.permissions().mode()))?;
        match meta.modified() {
            Ok(time) => to.set_modified(time),
            Err(_) => Ok(()),
        }
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "{} is neither a file, a directory nor a link",
                src.display()
            ),
        ))
    }
}

/// Copy `src` (a file, symlink or directory) to `dst`, which must not
/// exist: one clone where the platform can, else an ordinary recursive copy.
/// Symlinks are copied as symlinks.
pub fn copy_tree(src: &Path, dst: &Path) -> io::Result<()> {
    if dst.symlink_metadata().is_ok() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{} exists", dst.display()),
        ));
    }
    let meta = src.symlink_metadata()?;
    if meta.file_type().is_symlink() {
        return std::os::unix::fs::symlink(fs::read_link(src)?, dst);
    }
    if dst.parent().is_some_and(available) && clone_dir(src, dst).is_ok() {
        return Ok(());
    }
    if meta.is_dir() {
        fs::create_dir(dst)?;
        fs::set_permissions(dst, meta.permissions())?;
        for e in fs::read_dir(src)? {
            let e = e?;
            copy_tree(&e.path(), &dst.join(e.file_name()))?;
        }
        Ok(())
    } else {
        fs::copy(src, dst).map(|_| ())
    }
}

/// Whether any symlink under `dir` (not followed) has an absolute target.
/// This walks every directory, so it runs once per cache entry: when the
/// entry is stored, not each time it is cloned.
pub fn has_absolute_symlink(dir: &Path) -> bool {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let Ok(ft) = e.file_type() else { continue };
            if ft.is_symlink() {
                if fs::read_link(e.path()).is_ok_and(|t| t.is_absolute()) {
                    return true;
                }
            } else if ft.is_dir() {
                stack.push(e.path());
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn clones_a_tree_in_one_call() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("src");
        fs::create_dir_all(src.join("a/b")).unwrap();
        fs::write(src.join("a/b/f"), "x").unwrap();
        std::os::unix::fs::symlink("../a", src.join("link")).unwrap();
        let dst = t.path().join("dst");
        clone_dir(&src, &dst).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a/b/f")).unwrap(), "x");
        assert_eq!(fs::read_link(dst.join("link")).unwrap(), Path::new("../a"));
        // The clone is independent of its source.
        fs::write(dst.join("a/b/f"), "y").unwrap();
        assert_eq!(fs::read_to_string(src.join("a/b/f")).unwrap(), "x");
        assert!(clone_dir(&src, &dst).is_err(), "destination exists");
    }

    /// The tree is rebuilt from the walk where no call clones one: files
    /// (content, mode, time), directories, symlinks; a failure leaves nothing.
    #[test]
    fn a_tree_is_cloned_file_by_file() {
        use std::os::unix::fs::PermissionsExt;
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("src");
        fs::create_dir_all(src.join("a/b")).unwrap();
        fs::write(src.join("a/b/f"), "x").unwrap();
        fs::write(src.join("run"), "#!/bin/sh\n").unwrap();
        fs::set_permissions(src.join("run"), fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink("../a", src.join("link")).unwrap();
        fs::set_permissions(src.join("a"), fs::Permissions::from_mode(0o555)).unwrap();
        let copy = |from: &Path, to: &fs::File| -> io::Result<()> {
            use std::io::Write;
            (&*to).write_all(&fs::read(from)?)
        };
        let dst = t.path().join("dst");
        clone_tree(&src, &dst, &copy).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a/b/f")).unwrap(), "x");
        assert_eq!(fs::read_link(dst.join("link")).unwrap(), Path::new("../a"));
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode(&dst.join("run")), 0o755);
        assert_eq!(mode(&dst.join("a")), 0o555);
        assert_eq!(
            fs::metadata(dst.join("run")).unwrap().modified().unwrap(),
            fs::metadata(src.join("run")).unwrap().modified().unwrap()
        );
        assert!(clone_tree(&src, &dst, &copy).is_err(), "destination exists");
        assert!(dst.join("run").exists(), "what was there stays");
        fs::set_permissions(src.join("a"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(dst.join("a"), fs::Permissions::from_mode(0o755)).unwrap();
        // a file that cannot be cloned leaves nothing at the destination
        let refuse = |_: &Path, _: &fs::File| Err(io::Error::from(io::ErrorKind::Unsupported));
        let other = t.path().join("other");
        assert!(clone_tree(&src, &other, &refuse).is_err());
        assert!(other.symlink_metadata().is_err());
    }

    /// A read-only directory made before a later file fails does not keep
    /// the half-made tree: nothing is left, not even the staging name.
    #[test]
    fn a_failure_after_a_read_only_directory_leaves_nothing() {
        use std::os::unix::fs::PermissionsExt;
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("src");
        for d in ["a", "b"] {
            fs::create_dir_all(src.join(d)).unwrap();
            fs::write(src.join(d).join("f"), d).unwrap();
            fs::set_permissions(src.join(d), fs::Permissions::from_mode(0o555)).unwrap();
        }
        // The second file fails. Whichever directory read_dir gives first
        // holds the first file, so it is finished and read-only before then.
        let seen = std::cell::Cell::new(0);
        let fails_on_second = |from: &Path, to: &fs::File| -> io::Result<()> {
            use std::io::Write;
            seen.set(seen.get() + 1);
            if seen.get() == 2 {
                return Err(io::Error::from(io::ErrorKind::Unsupported));
            }
            (&*to).write_all(&fs::read(from)?)
        };
        let dst = t.path().join("dst");
        assert!(clone_tree(&src, &dst, &fails_on_second).is_err());
        assert_eq!(seen.get(), 2);
        let names: Vec<_> = fs::read_dir(t.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["src"], "nothing of the clone is left");
        // and a whole tree lands at dst with no staging left beside it
        let ok = |from: &Path, to: &fs::File| -> io::Result<()> {
            use std::io::Write;
            (&*to).write_all(&fs::read(from)?)
        };
        clone_tree(&src, &dst, &ok).unwrap();
        let mut names: Vec<_> = fs::read_dir(t.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["dst", "src"]);
        assert_eq!(
            fs::metadata(dst.join("a")).unwrap().permissions().mode() & 0o7777,
            0o555
        );
        for d in [src.join("a"), src.join("b"), dst.join("a"), dst.join("b")] {
            fs::set_permissions(d, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    /// A device is probed once; what was found stands.
    #[test]
    fn a_device_is_probed_once() {
        let known = std::sync::Mutex::new(Vec::new());
        let calls = std::cell::Cell::new(0);
        let calls = &calls;
        let probe = |answer| {
            move || {
                calls.set(calls.get() + 1);
                answer
            }
        };
        assert!(cached(&known, 7, probe(Some(true))));
        assert!(cached(&known, 7, probe(Some(false))));
        assert!(!cached(&known, 8, probe(Some(false))));
        assert!(!cached(&known, 8, probe(Some(true))));
        assert_eq!(calls.get(), 2);
    }

    /// "Could not tell" is not remembered; a refusal of the file system is.
    #[test]
    fn a_probe_that_could_not_tell_is_asked_again() {
        let known = std::sync::Mutex::new(Vec::new());
        assert!(!cached(&known, 9, || None));
        assert!(known.lock().unwrap().is_empty());
        assert!(
            cached(&known, 9, || Some(true)),
            "the next ask is a new probe"
        );
        let known = std::sync::Mutex::new(Vec::new());
        assert!(!cached(&known, 9, || Some(false)));
        assert!(!cached(&known, 9, || Some(true)), "a refusal stands");
        for code in [libc::EOPNOTSUPP, libc::EXDEV, libc::EINVAL, libc::ENOTTY] {
            assert_eq!(
                clone_refusal(&io::Error::from_raw_os_error(code)),
                Some(false)
            );
        }
        for code in [
            libc::EACCES,
            libc::ENOSPC,
            libc::EINTR,
            libc::EIO,
            libc::EROFS,
        ] {
            assert_eq!(clone_refusal(&io::Error::from_raw_os_error(code)), None);
        }
        assert_eq!(clone_refusal(&io::Error::from(io::ErrorKind::Other)), None);
    }

    #[test]
    fn a_directory_that_does_not_exist_yet_takes_its_parents_answer() {
        let t = tempfile::tempdir().unwrap();
        let later = t.path().join("not/yet/made");
        assert_eq!(available(&later), available(t.path()));
        if cfg!(target_os = "macos") {
            assert!(available(&later));
        }
    }

    #[test]
    fn copy_tree_copies_files_dirs_and_symlinks() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("src");
        fs::create_dir_all(src.join("a")).unwrap();
        fs::write(src.join("a/f"), "x").unwrap();
        std::os::unix::fs::symlink("a/f", src.join("link")).unwrap();
        let dst = t.path().join("dst");
        copy_tree(&src, &dst).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a/f")).unwrap(), "x");
        assert_eq!(fs::read_link(dst.join("link")).unwrap(), Path::new("a/f"));
        copy_tree(&src.join("a/f"), &t.path().join("one")).unwrap();
        assert_eq!(fs::read_to_string(t.path().join("one")).unwrap(), "x");
        let l = t.path().join("l2");
        copy_tree(&src.join("link"), &l).unwrap();
        assert!(l.symlink_metadata().unwrap().file_type().is_symlink());
        assert!(
            copy_tree(&src.join("a/f"), &t.path().join("one")).is_err(),
            "exists"
        );
    }

    #[test]
    fn finds_absolute_symlinks_without_following_links() {
        let t = tempfile::tempdir().unwrap();
        let nm = t.path().join("node_modules");
        fs::create_dir_all(nm.join("a/b")).unwrap();
        std::os::unix::fs::symlink("../a", nm.join("rel")).unwrap();
        assert!(!has_absolute_symlink(&nm));
        std::os::unix::fs::symlink("/tmp", nm.join("a/b/abs")).unwrap();
        assert!(has_absolute_symlink(&nm));
    }
}
