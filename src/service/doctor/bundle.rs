//! `belt doctor --bundle <PATH>`.
//!
//! Skeleton: filled in by the doctor bundle work.

use crate::error::{ApiError, ErrorCode};
use std::path::Path;

pub fn command(_path: &Path, json: bool) -> i32 {
    crate::cli::not_yet(
        json,
        ApiError::new(ErrorCode::NotImplemented, "belt doctor --bundle"),
    )
}
