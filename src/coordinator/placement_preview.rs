//! `ci plan --placement`: for each task of a plan that was not submitted,
//! which attached members a placement would give it to, by the placement's
//! own rule ([`policy::capability_unmet`]). Read operations only: every
//! worker is inspected once and asked each distinct toolchain question once;
//! nothing is recorded, queued or installed.
use super::*;
use crate::ci::placement::{Answer, Member, MemberState, Placement, TaskPlacement, Verdict};

/// Members a preview looks at, as the owner's other read questions do.
const MAX_MEMBERS: usize = 32;
/// How long the whole preview may take: under the client's wait.
const DEADLINE: Duration = Duration::from_secs(30);

/// One member as the preview found it.
struct Looked {
    worker_id: WorkerId,
    link: Arc<dyn WorkerLink>,
    state: MemberState,
    capabilities: Option<crate::toolchain::capability::WorkerCapabilities>,
}

/// What one member said to each question: (member, question, answer).
type AskFuture<'a> = Pin<Box<dyn Future<Output = Vec<(usize, usize, Said)>> + Send + 'a>>;

/// What a member answered to one toolchain question.
enum Said {
    Eligible,
    Other,
    Refused(ApiError),
    Silent,
}

impl Said {
    fn verdict(&self) -> policy::ToolchainVerdict<'_> {
        match self {
            Said::Eligible => policy::ToolchainVerdict::Eligible,
            Said::Other => policy::ToolchainVerdict::Other,
            Said::Refused(e) => policy::ToolchainVerdict::Refused(e),
            Said::Silent => policy::ToolchainVerdict::Silent,
        }
    }
}

/// The tools of `spec` that `capabilities` holds no measured version of
/// (its probe gave no answer): a placement treats them as missing.
pub(super) fn not_measured(
    spec: &TaskSpec,
    capabilities: &crate::toolchain::capability::WorkerCapabilities,
) -> Vec<String> {
    use crate::toolchain::capability::{Requirement, ToolObservation};
    let mut tools: Vec<&str> = spec
        .requirements
        .requires
        .iter()
        .filter_map(|r| match r {
            Requirement::Tool(name) | Requirement::Prepare(name) => Some(name.as_str()),
            _ => None,
        })
        .collect();
    if let Some(bundle) = &spec.toolchains {
        tools.extend(bundle.frozen.baseline.iter().map(|b| b.tool.as_str()));
        tools.extend(bundle.frozen.requirements.iter().map(|r| r.tool.as_str()));
    }
    tools.sort_unstable();
    tools.dedup();
    tools
        .into_iter()
        .filter(|tool| capabilities.tools.get(*tool) == Some(&ToolObservation::Unknown))
        .map(str::to_string)
        .collect()
}

impl Coordinator {
    pub async fn placement_preview(
        &self,
        tasks: Vec<(String, TaskSpec)>,
    ) -> std::result::Result<Placement, ApiError> {
        for (_, spec) in &tasks {
            spec.requirements
                .validate()
                .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e))?;
        }
        let deadline = Instant::now() + DEADLINE;
        let mut workers: Vec<_> = self
            .workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(id, link)| (id.clone(), link.clone()))
            .collect();
        workers.sort_by(|a, b| a.0.cmp(&b.0));
        workers.truncate(MAX_MEMBERS);
        let wait = self.sched.forecast_wait();
        let looks: Vec<Pin<Box<dyn Future<Output = Looked> + Send + '_>>> = workers
            .into_iter()
            .map(|(worker_id, link)| {
                let look = async move {
                    let response = tokio::time::timeout(
                        wait,
                        link.read_only_call(Request::Inspect(crate::wire::InspectRequest {
                            preparation_observations: None,
                            schema_version: SchemaVersion::CURRENT,
                            request_id: RequestId::generate(),
                        })),
                    )
                    .await;
                    let (state, capabilities) = match response {
                        Ok(Ok(Response::Inspect(inspect))) if inspect.worker_id == worker_id => {
                            let measured = inspect.capabilities.as_ref().is_some_and(|c| {
                                c.validate()
                                    && c.features.contains(crate::toolchain::capability::FEATURE)
                            });
                            let state = match (inspect.draining, measured) {
                                (true, _) => MemberState::Draining,
                                (false, true) => MemberState::Measured,
                                (false, false) => MemberState::NotMeasured,
                            };
                            (state, inspect.capabilities)
                        }
                        _ => (MemberState::Offline, None),
                    };
                    Looked {
                        worker_id,
                        link,
                        state,
                        capabilities,
                    }
                };
                Box::pin(look) as Pin<Box<dyn Future<Output = Looked> + Send + '_>>
            })
            .collect();
        let looked = join_all(looks).await;
        // Each distinct toolchain question of the plan, asked of each
        // measured member once (as a placement asks once a tick).
        let mut questions: Vec<(
            crate::toolchain::contract::FrozenBundle,
            crate::toolchain::capability::ExecutionRequirements,
        )> = Vec::new();
        for (_, spec) in &tasks {
            if let Some(bundle) = &spec.toolchains {
                let question = (bundle.clone(), spec.requirements.clone());
                if !questions.contains(&question) {
                    questions.push(question);
                }
            }
        }
        // One question at a time per member, as a placement asks them; the
        // members in parallel. After a silence the member is not asked again.
        let questions = &questions;
        let mut asks: Vec<AskFuture<'_>> = Vec::new();
        for (member, worker) in looked.iter().enumerate() {
            if worker.state != MemberState::Measured {
                continue;
            }
            let link = Arc::clone(&worker.link);
            asks.push(Box::pin(async move {
                let mut answers = Vec::with_capacity(questions.len());
                let mut silent = false;
                for (index, (bundle, requirements)) in questions.iter().enumerate() {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if silent || left.is_zero() {
                        answers.push((member, index, Said::Silent));
                        continue;
                    }
                    let request =
                        Request::ResolveToolchains(crate::wire::ResolveToolchainsRequest {
                            schema_version: SchemaVersion::CURRENT,
                            request_id: RequestId::generate(),
                            bundle: bundle.clone(),
                            requirements: requirements.clone(),
                        });
                    let said =
                        match tokio::time::timeout(wait.min(left), link.read_only_call(request))
                            .await
                        {
                            Ok(Ok(Response::ResolveToolchains(r))) if r.bundle == *bundle => {
                                Said::Eligible
                            }
                            Ok(Ok(Response::ResolveToolchains(_))) => Said::Other,
                            Ok(Err(LinkError::Remote(e))) => Said::Refused(e),
                            Ok(Ok(other)) => Said::Refused(ApiError::new(
                                ErrorCode::Internal,
                                format!("unexpected answer to ResolveToolchains: {other:?}")
                                    .chars()
                                    .take(128)
                                    .collect::<String>(),
                            )),
                            Err(_) | Ok(Err(LinkError::Unconfirmed)) => {
                                silent = true;
                                Said::Silent
                            }
                        };
                    answers.push((member, index, said));
                }
                answers
            }));
        }
        let mut said: BTreeMap<(usize, usize), Said> = BTreeMap::new();
        for (member, index, answer) in join_all(asks).await.into_iter().flatten() {
            said.insert((member, index), answer);
        }
        let tasks = tasks
            .iter()
            .map(|(name, spec)| {
                let refused = spec.ci.as_ref().and_then(|ci| ci.unplaceable.clone());
                let question = spec.toolchains.as_ref().and_then(|b| {
                    questions
                        .iter()
                        .position(|(q, r)| q == b && r == &spec.requirements)
                });
                let verdicts = match refused {
                    Some(_) => Vec::new(),
                    None => looked
                        .iter()
                        .enumerate()
                        .filter(|(_, w)| w.state == MemberState::Measured)
                        .map(|(member, w)| {
                            let toolchain = question
                                .and_then(|q| said.get(&(member, q)))
                                .map_or(policy::ToolchainVerdict::Other, Said::verdict);
                            let unmet_ci = policy::unmet_ci(spec, w.link.as_ref());
                            let caps = w.capabilities.as_ref();
                            let unmet = policy::capability_unmet(spec, caps, unmet_ci, toolchain);
                            // Left out only for a toolchain answer that did
                            // not come: no answer, not a refusal (spec 5).
                            let silent_only = matches!(toolchain, policy::ToolchainVerdict::Silent)
                                && policy::capability_unmet(
                                    spec,
                                    caps,
                                    unmet_ci,
                                    policy::ToolchainVerdict::Eligible,
                                )
                                .is_none();
                            let answer = match unmet {
                                None => Answer::Accepts,
                                Some(_) if silent_only => Answer::NoAnswer,
                                Some(reasons) => Answer::Refuses {
                                    reasons,
                                    not_measured: w
                                        .capabilities
                                        .as_ref()
                                        .map(|c| not_measured(spec, c))
                                        .unwrap_or_default(),
                                },
                            };
                            Verdict {
                                member: w.worker_id.to_string(),
                                answer,
                            }
                        })
                        .collect(),
                };
                TaskPlacement {
                    task: name.clone(),
                    refused,
                    verdicts,
                }
            })
            .collect();
        let mut members: Vec<Member> = looked
            .iter()
            .map(|w| Member {
                name: w.worker_id.to_string(),
                state: w.state,
            })
            .collect();
        // A configured member that is not connected takes nothing now, but
        // a placement waits for it: listed as offline, never left out.
        let configured = self
            .configured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for worker in configured {
            let name = worker.to_string();
            if !members.iter().any(|m| m.name == name) {
                members.push(Member {
                    name,
                    state: MemberState::Offline,
                });
            }
        }
        members.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(Placement {
            schema_version: 1,
            members,
            tasks,
        })
    }
}
