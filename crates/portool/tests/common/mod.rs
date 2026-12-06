//! Shared by the integration tests that hand a fixed port range to portool.
//!
//! Those ranges are written into each test's config by hand, so two runs of
//! the suite on one machine (two checkouts, two partitions) would meet in the
//! same ports, and so would two tests whose ranges overlap. A claim makes
//! them wait for each other instead: before a test's config is written, an
//! exclusive `flock` is taken on one file per 10 ports of its range, in
//! ascending order, and held until the test's environment drops. The files
//! are empty and live in `/tmp/portool-test-ports` (at most one per 10
//! ports of the test ranges, a few hundred bytes of directory entries; the
//! directory is not removed because another run may hold a lock in it).
//! `flock` is per open file, so it also orders tests that are threads of one
//! process, and the kernel drops it when a test process dies.
#![allow(dead_code)]

use fs2::FileExt;
use std::fs::{self, File};
use std::path::Path;

/// The locks of one test's port ranges; released on drop.
#[derive(Default)]
pub struct PortClaim(std::collections::BTreeMap<u16, File>);

impl PortClaim {
    /// Also hold every 10-port block of the inclusive range `lo..=hi` that
    /// this claim does not hold yet (asking again for a held block is a
    /// no-op, not a self-deadlock).
    pub fn add(&mut self, lo: u16, hi: u16) {
        let dir = Path::new("/tmp/portool-test-ports");
        fs::create_dir_all(dir).unwrap();
        for block in lo / 10..=hi / 10 {
            if self.0.contains_key(&block) {
                continue;
            }
            let file = File::options()
                .create(true)
                .truncate(false)
                .write(true)
                .open(dir.join(format!("{block}.lock")))
                .unwrap();
            file.lock_exclusive().unwrap();
            self.0.insert(block, file);
        }
    }

    /// Hold the range a config text names (`range = [lo, hi]`), if it names one.
    pub fn add_config(&mut self, contents: &str) {
        if let Some((lo, hi)) = range_of(contents) {
            self.add(lo, hi);
        }
    }
}

fn range_of(contents: &str) -> Option<(u16, u16)> {
    let rest = contents
        .lines()
        .find_map(|l| l.trim().strip_prefix("range"))?;
    let rest = rest.trim_start().strip_prefix('=')?.trim();
    let inner = rest.strip_prefix('[')?.split(']').next()?;
    let (lo, hi) = inner.split_once(',')?;
    Some((lo.trim().parse().ok()?, hi.trim().parse().ok()?))
}
