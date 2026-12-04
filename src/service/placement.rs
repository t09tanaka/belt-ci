//! `belt ci plan --placement`: the tasks `belt ci` would submit for the
//! captured source, built by the same steps as its submit (requirements,
//! preparation, frozen toolchains), and the running owner's answer of which
//! members a placement would give each one to (spec 22.1).
//!
//! Read-only: the source is captured into a private planning draft that is
//! removed afterwards; no run is recorded, no owner is started (a resident
//! must already run), and the owner and its workers are only asked read
//! questions, so nothing is installed.
use super::context::Context;
use crate::ci::placement::Placement;
use crate::error::{ApiError, ErrorCode};
use crate::ids::Digest;

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, message)
}

/// What is said when no resident runs: this command starts none.
pub const NO_OWNER: &str = "no belt resident runs on this host to ask; `ci plan --placement` starts none: start it (`belt ci` or `belt exec` do) and ask again";
/// What is said when the running resident does not know the question.
pub const OLD_OWNER: &str = "the running belt resident did not answer the placement preview; restart it so it runs this build of belt, and ask again";

pub fn preview(
    context: Context,
    revision: Option<&str>,
    all: bool,
    base: Option<&str>,
) -> Result<Placement, ApiError> {
    let requirements = crate::toolchain::capability::ExecutionRequirements::parse(
        context.config.profile.value.clone(),
        &context.config.requires.value,
    )
    .map_err(invalid)?;
    let timeout = context
        .config
        .timeout_seconds
        .value
        .map(|s| {
            s.checked_mul(1000)
                .ok_or_else(|| invalid("command timeout overflow"))
        })
        .transpose()?;
    // The owner as `estimate` finds it: never started from here.
    let owner = super::bootstrap::read_only_store(&context.bootstrap)
        .ok()
        .and_then(|store| {
            super::resident::Client::load(context.state_dir(), store.cluster_id().clone()).ok()
        })
        .ok_or_else(|| ApiError::new(ErrorCode::CommunicationUnknown, NO_OWNER))?;
    let prepared = super::planning::prepare(context.clone(), revision, all, base)?;
    let result = (|| {
        let plan = prepared.plan().frozen();
        let manifest = prepared.manifest();
        let prepare = crate::toolchain::snapshot::read_captured_prepare_tools(
            prepared.source_store(),
            manifest,
        )
        .map_err(|e| invalid(format!("cannot read how the workspace is prepared: {e}")))?;
        let source =
            super::ci_run::source_requirements(&requirements, manifest.origin_base.is_some());
        // The digest `ci` keeps the plan under, without keeping it.
        let plan_digest =
            Digest::of_bytes(&serde_json::to_vec(plan).map_err(|e| invalid(e.to_string()))?);
        let manifest_digest = Digest::parse(&manifest.manifest_digest)
            .or_else(|_| Digest::parse(&format!("sha256:{}", manifest.manifest_digest)))
            .map_err(|e| invalid(e.to_string()))?;
        let mut specs =
            super::ci_run::task_specs(plan, &plan_digest, &manifest_digest, &source, timeout)?;
        super::ci_run::with_preparation(&mut specs, plan, &prepare, &requirements)?;
        let task_requirements: Vec<_> = specs.iter().map(|(_, s)| s.requirements.clone()).collect();
        let captured = crate::source::manifest::SourceManifest::from_ci(
            manifest,
            local_ci::source::SourceKind::Worktree,
        )
        .ok_or_else(|| invalid("captured planning input is unavailable"))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
        runtime.block_on(async {
            let toolchains = super::submit::freeze_draft_tasks(
                &context,
                &owner,
                &captured,
                &manifest_digest,
                &requirements,
                &task_requirements,
                plan,
                prepared.draft_dir(),
            )
            .await?;
            super::ci_run::with_toolchains(&mut specs, toolchains);
            ask(&owner, specs).await
        })
    })();
    prepared.close()?;
    result
}

async fn ask(
    owner: &super::resident::Client,
    tasks: Vec<(String, crate::coordinator::TaskSpec)>,
) -> Result<Placement, ApiError> {
    use super::resident::{Operation, Reply};
    let operation = Operation::PlacementPreview { tasks };
    let size = serde_json::to_vec(&operation)
        .map_err(|e| invalid(e.to_string()))?
        .len();
    if size > super::resident::MAX_REQUEST_BYTES {
        return Err(invalid(format!(
            "the plan is too large to preview in one question ({size} bytes); preview fewer workflows"
        )));
    }
    match owner.request(operation).await {
        Ok(Reply::Placement { placement }) => Ok(placement),
        Ok(Reply::ControlError { error }) => Err(error),
        _ => Err(ApiError::new(ErrorCode::CommunicationUnknown, OLD_OWNER)),
    }
}
