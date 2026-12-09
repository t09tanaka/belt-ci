//! What `belt ci` says when the input of its run keeps failing to reach a
//! worker: one line for each event `source_delivery_failed` the resident
//! writes (at the third failure in a row, and each time the count doubles).
//! Without it, a run whose source never arrives waits with nothing said.

/// The line to print, with `prefix` (`belt ci`), for the payload of one
/// event `source_delivery_failed`. A payload that lacks a field says it
/// unknown rather than nothing.
pub fn delivery_notice(prefix: &str, payload: &serde_json::Value) -> String {
    let text = |key: &str| payload[key].as_str().unwrap_or("(unknown)").to_owned();
    let failures = payload["failures"]
        .as_u64()
        .map_or_else(|| "several".to_owned(), |n| n.to_string());
    format!(
        "{prefix}: the source of the run has not reached worker {}: {failures} tries in a row failed, the last with: {} (the resident keeps trying; resident.log has each try)",
        text("worker"),
        text("reason"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_is_said_with_the_worker_the_count_and_the_reason() {
        let payload = serde_json::json!({
            "worker": "w-a", "source": "src-1", "failures": 3,
            "reason": "source bundle rebuild limit reached",
        });
        assert_eq!(
            delivery_notice("belt ci", &payload),
            "belt ci: the source of the run has not reached worker w-a: 3 tries in a row failed, the last with: source bundle rebuild limit reached (the resident keeps trying; resident.log has each try)"
        );
    }

    #[test]
    fn a_payload_without_its_fields_is_still_said() {
        let line = delivery_notice("belt ci", &serde_json::json!({}));
        assert!(line.starts_with("belt ci: "), "{line}");
        assert!(line.contains("worker (unknown)"), "{line}");
        assert!(line.contains("several tries"), "{line}");
    }
}
