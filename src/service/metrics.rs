//! `belt metrics`.
//!
//! Skeleton: filled in by the metrics work.

use crate::cli::MetricsFormat;
use crate::error::{ApiError, ErrorCode};

pub fn command(format: MetricsFormat) -> i32 {
    crate::cli::not_yet(
        format == MetricsFormat::Json,
        ApiError::new(ErrorCode::NotImplemented, "belt metrics"),
    )
}
