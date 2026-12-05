//! The messages a worker gives when its own profile no longer matches the
//! one it started with ([`super::profile::Profile::identity_failure_message`]).
//! One list for the worker that says them and the coordinator that reads
//! them: such a refusal is about the worker, not the task.

pub const UNAVAILABLE: &str = "worker profile identity unavailable";
pub const FINGERPRINT_MISMATCH: &str = "worker configured profile fingerprint mismatch";
pub const GAINED_OBSERVATION: &str = "worker profile gained a native observation";
pub const CHANGED_OBSERVATION: &str = "worker profile native observation changed";
pub const CONTEXT_CHANGED: &str = "worker profile executable or context changed";

/// Every message the worker can give for an identity failure.
pub const ALL: [&str; 5] = [
    UNAVAILABLE,
    FINGERPRINT_MISMATCH,
    GAINED_OBSERVATION,
    CHANGED_OBSERVATION,
    CONTEXT_CHANGED,
];

/// Whether `message` is one of them.
pub fn is_identity_failure(message: &str) -> bool {
    ALL.contains(&message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_identity_failure_message_is_classified_and_another_refusal_is_not() {
        for message in ALL {
            assert!(is_identity_failure(message), "{message}");
        }
        assert!(!is_identity_failure(
            "worker capabilities changed or unmet: profile tool node"
        ));
        assert!(!is_identity_failure("worker profile"));
    }
}
