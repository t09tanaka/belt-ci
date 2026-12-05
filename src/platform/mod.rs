//! OS-dependent primitives (spec chapter 15): a monotonic clock that counts
//! suspend, the boot ID, process identity, and sleep inhibition.
//!
//! macOS and Linux each have an implementation behind the same functions, so
//! the supervisor and the worker agent keep one contract on both.

pub mod boot;
pub mod clock;
pub mod flock;
pub mod inhibit;
pub mod nofile;
pub mod owned_temp;
pub mod process;
pub mod process_read;

pub use boot::boot_id;
pub use clock::{monotonic_ms, wall_ms};
pub use inhibit::{Inhibit, SleepGuard};
pub use process::{
    process_cpu_ms, process_group_of, process_start_identity, read_process, signal_pid,
    signal_process_group, GroupSignal, ProcessRead, StartIdentity,
};

/// Stop this process from leaving a core dump (and, on Linux, from being
/// attached to by another process of the same user): a dump of a process that
/// holds secret files, or the cluster key, would write them to disk.
/// `RLIMIT_CORE` is set to 0 (soft and hard, so it cannot be raised again) on
/// macOS and Linux; Linux also clears `PR_SET_DUMPABLE`.
///
/// This changes the whole process, so it is for the supervisor and the worker
/// agent to call once at start (S10), not for a library function or a test
/// that shares a process.
pub fn disable_core_dumps() -> std::io::Result<()> {
    use rustix::process::{setrlimit, Resource, Rlimit};
    let zero = Rlimit {
        current: Some(0),
        maximum: Some(0),
    };
    setrlimit(Resource::Core, zero)?;
    #[cfg(target_os = "linux")]
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    Ok(())
}

/// Raise this process's soft open-file limit to [`nofile::target`] (never
/// lower it, never touch the hard limit), so every command started from here
/// inherits it. Returns the new soft limit, or `None` when it was already as
/// high. Like [`disable_core_dumps`], for the supervisor and the worker to
/// call once at start; a failure is theirs to report, not a reason to stop.
pub fn raise_open_files_limit() -> std::io::Result<Option<u64>> {
    use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};
    let now = getrlimit(Resource::Nofile);
    let Some(soft) = now.current else {
        return Ok(None);
    };
    let Some(want) = nofile::target(soft, now.maximum, max_files_per_process()) else {
        return Ok(None);
    };
    setrlimit(
        Resource::Nofile,
        Rlimit {
            current: Some(want),
            maximum: now.maximum,
        },
    )?;
    Ok(Some(want))
}

/// `kern.maxfilesperproc` on macOS; `None` elsewhere or when unreadable.
pub fn max_files_per_process() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        let mut value: libc::c_int = 0;
        let mut len: libc::size_t = std::mem::size_of::<libc::c_int>();
        // SAFETY: `value` and `len` are valid for the call; the name is NUL-terminated.
        let rc = unsafe {
            libc::sysctlbyname(
                c"kern.maxfilesperproc".as_ptr(),
                (&mut value as *mut libc::c_int).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        (rc == 0 && value > 0).then_some(value as u64)
    }
    #[cfg(not(target_os = "macos"))]
    {
        None
    }
}

/// The bytes of the file system that holds `path` an unprivileged process
/// may still write (the same call on macOS and Linux).
pub fn free_bytes(path: &std::path::Path) -> std::io::Result<u64> {
    let s = rustix::fs::statvfs(path)?;
    Ok(s.f_bavail.saturating_mul(s.f_frsize))
}

/// Open the file `rel` below the directory `base` for reading, without
/// following a symbolic link at any step: `base` and every directory of
/// `rel` are opened one by one (`O_DIRECTORY | O_NOFOLLOW`, each relative to
/// the one before), so what is opened is what was looked at, whatever is
/// renamed meanwhile. `rel` must be made of plain names.
pub fn open_beneath(
    base: &std::path::Path,
    rel: &std::path::Path,
) -> std::io::Result<std::fs::File> {
    use rustix::fs::{open, Mode, OFlags};
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let root: std::fs::File = open(base, flags, Mode::empty())?.into();
    open_beneath_dir(&root, rel)
}

/// Descriptor variant: the caller decides how to acquire its trusted root.
/// Every descendant is held open and refuses symlinks; a hostile FIFO leaf
/// cannot block this reader.
pub fn open_beneath_dir(
    base: &std::fs::File,
    rel: &std::path::Path,
) -> std::io::Result<std::fs::File> {
    use rustix::fs::{openat, Mode, OFlags};
    use std::path::Component;
    let mut names = vec![];
    for c in rel.components() {
        match c {
            Component::Normal(n) => names.push(n),
            _ => return Err(std::io::ErrorKind::InvalidInput.into()),
        }
    }
    let Some((last, dirs)) = names.split_last() else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    let dir_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut cur = openat(base, ".", dir_flags, Mode::empty())?;
    for d in dirs {
        cur = openat(&cur, *d, dir_flags, Mode::empty())?;
    }
    // non-blocking: a FIFO under that name must not hold the caller
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    Ok(std::fs::File::from(openat(
        &cur,
        *last,
        flags,
        Mode::empty(),
    )?))
}

/// The soft and hard `RLIMIT_CORE` of this process.
pub fn core_limit() -> (Option<u64>, Option<u64>) {
    let l = rustix::process::getrlimit(rustix::process::Resource::Core);
    (l.current, l.maximum)
}

/// The effective OS user's account name, independent of USER/LOGNAME.
pub fn current_username() -> std::io::Result<String> {
    let mut buffer = vec![0u8; 65536];
    let mut record = std::mem::MaybeUninit::uninit();
    let mut result = std::ptr::null_mut();
    // libc stores the record's strings in the caller-owned buffer. Copy before drop.
    let rc = unsafe {
        libc::getpwuid_r(
            rustix::process::geteuid().as_raw(),
            record.as_mut_ptr(),
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::from_raw_os_error(rc));
    }
    if result.is_null() {
        return Err(std::io::Error::other(
            "current user has no account record; specify --ssh",
        ));
    }
    let record = unsafe { record.assume_init() };
    let name = unsafe { std::ffi::CStr::from_ptr(record.pw_name) };
    name.to_str()
        .map(str::to_owned)
        .map_err(std::io::Error::other)
}

/// The OS hostname, without relying on shell environment variables.
pub fn hostname() -> std::io::Result<String> {
    let mut bytes = [0u8; 256];
    // The buffer is writable for its full length; check termination before decoding.
    if unsafe { libc::gethostname(bytes.as_mut_ptr().cast(), bytes.len()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let end = bytes
        .iter()
        .position(|b| *b == 0)
        .ok_or_else(|| std::io::Error::other("hostname too long"))?;
    String::from_utf8(bytes[..end].to_vec()).map_err(std::io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn the_free_space_of_a_disk_is_read() {
        let dir = crate::test_tmp::tempdir().unwrap();
        assert!(free_bytes(dir.path()).unwrap() > 0);
        assert!(free_bytes(&dir.path().join("nothing")).is_err());
    }

    #[test]
    fn a_file_is_opened_beneath_a_directory_through_no_link() {
        use std::io::Read;
        use std::os::unix::fs::symlink;
        use std::path::Path;
        let tmp = crate::test_tmp::tempdir().unwrap();
        let base = tmp.path().join("base");
        std::fs::create_dir_all(base.join("a/b")).unwrap();
        std::fs::write(base.join("a/b/f.txt"), "inside").unwrap();
        std::fs::write(base.join("top.txt"), "top").unwrap();
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(outside.join("b")).unwrap();
        std::fs::write(outside.join("b/f.txt"), "outside").unwrap();
        std::fs::write(outside.join("f.txt"), "outside").unwrap();
        let read = |base: &Path, rel: &str| {
            open_beneath(base, Path::new(rel)).map(|mut f| {
                let mut s = String::new();
                f.read_to_string(&mut s).unwrap();
                s
            })
        };
        assert_eq!(read(&base, "a/b/f.txt").unwrap(), "inside");
        assert_eq!(read(&base, "top.txt").unwrap(), "top");
        assert_eq!(
            read(&base, "a/none.txt").unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        // not a plain relative path
        for rel in [
            "",
            "/etc/hosts",
            "../outside/f.txt",
            "a/../top.txt",
            "./top.txt",
        ] {
            assert!(read(&base, rel).is_err(), "{rel}");
        }
        // a link in the place of the file, of a directory on the way, of the
        // first directory, and of the base itself
        symlink(outside.join("f.txt"), base.join("a/b/link.txt")).unwrap();
        assert!(read(&base, "a/b/link.txt").is_err());
        symlink(outside.join("b"), base.join("a/l")).unwrap();
        assert!(read(&base, "a/l/f.txt").is_err());
        symlink(&outside, base.join("o")).unwrap();
        assert!(read(&base, "o/b/f.txt").is_err());
        assert!(read(&base, "o/f.txt").is_err());
        let linked = tmp.path().join("linked");
        symlink(&base, &linked).unwrap();
        assert!(read(&linked, "top.txt").is_err());
    }

    /// Runs in a child process only (it changes the process): see
    /// `core_dumps_are_disabled_for_the_process_that_asks`.
    #[test]
    #[ignore = "runs in a child process"]
    fn child_disables_core_dumps() {
        disable_core_dumps().unwrap();
        assert_eq!(core_limit(), (Some(0), Some(0)));
        // idempotent, and the limit cannot be raised again
        disable_core_dumps().unwrap();
        assert!(rustix::process::setrlimit(
            rustix::process::Resource::Core,
            rustix::process::Rlimit {
                current: Some(1),
                maximum: Some(1)
            }
        )
        .is_err());
        #[cfg(target_os = "linux")]
        assert_eq!(
            rustix::process::dumpable_behavior().unwrap(),
            rustix::process::DumpableBehavior::NotDumpable
        );
    }

    #[test]
    fn core_dumps_are_disabled_for_the_process_that_asks() {
        let exe = std::env::current_exe().unwrap();
        let out = Command::new(exe)
            .args([
                "--ignored",
                "--exact",
                "platform::tests::child_disables_core_dumps",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
