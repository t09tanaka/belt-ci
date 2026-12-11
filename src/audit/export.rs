//! `belt audit export`.

use crate::cli::AuditExportArgs;
use crate::error::{ApiError, ErrorCode};

pub fn command(_args: &AuditExportArgs, json: bool) -> i32 {
    crate::cli::not_yet(
        json,
        ApiError::new(ErrorCode::NotImplemented, "belt audit export"),
    )
}
