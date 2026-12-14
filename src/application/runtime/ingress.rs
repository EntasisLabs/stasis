//! Broker-independent ingress decisions.
//!
//! A durable admit is acknowledged. A poison body is rejected without requeue so
//! the broker dead-letter exchange can apply. A storage or capacity failure is
//! not settled: the source keeps the message and redelivers it later.

use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::domain::runtime::inbound_trigger::InboundAccept;

/// Largest inbound body, including the JSON value after it is re-encoded.
///
/// Stasis rows are capped at 1 MiB. 256 KiB leaves room for the typed envelope.
pub const MAX_INGRESS_BYTES: usize = 256 * 1024;

/// Highest prefetch a receive source may request.
pub const MAX_PREFETCH: u16 = 32;

pub const BACKOFF_START: Duration = Duration::from_millis(250);
pub const BACKOFF_MAX: Duration = Duration::from_secs(8);

const MAX_ID_BYTES: usize = 128;

/// What the source does with a delivery after the inbox answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Settlement {
    /// Durable admit, including a duplicate. The source may ack.
    Ack,
    /// Terminal poison. Reject with `requeue = false` so the broker DLX applies.
    Reject,
    /// Storage or capacity failure. Do not ack. The broker redelivers.
    Release,
}

/// Why a delivery cannot become a job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Poison {
    MessageId,
    BodyLimit,
    Json,
}

pub fn poison_reason(poison: Poison) -> &'static str {
    match poison {
        Poison::MessageId => "message_id",
        Poison::BodyLimit => "body_limit",
        Poison::Json => "json",
    }
}

/// `rabbitmq-v1-` plus the hex sha256 of `namespace`, a NUL byte, and `message_id`.
pub fn rabbitmq_idempotency_key(namespace: &str, message_id: &str) -> String {
    let digest = Sha256::new()
        .chain_update(namespace.as_bytes())
        .chain_update([0u8])
        .chain_update(message_id.as_bytes())
        .finalize();
    format!("rabbitmq-v1-{}", hex::encode(digest))
}

pub fn valid_message_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_ID_BYTES
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:".contains(&byte))
}

/// Classify a broker body. `Ok` is the raw JSON bytes to wrap as a typed payload.
pub fn classify_body(message_id: Option<&str>, body: &[u8]) -> Result<Vec<u8>, Poison> {
    let id = message_id.filter(|id| valid_message_id(id)).ok_or(Poison::MessageId)?;
    let _ = id;
    if body.len() > MAX_INGRESS_BYTES {
        return Err(Poison::BodyLimit);
    }
    let payload: serde_json::Value = serde_json::from_slice(body).map_err(|_| Poison::Json)?;
    let normalized = serde_json::to_vec(&payload).map_err(|_| Poison::Json)?;
    if normalized.len() > MAX_INGRESS_BYTES {
        return Err(Poison::BodyLimit);
    }
    Ok(normalized)
}

pub fn settlement_for_admit(result: Result<InboundAccept, AdmitError>) -> Settlement {
    match result {
        Ok(_) => Settlement::Ack,
        Err(AdmitError::Poison(_)) => Settlement::Reject,
        Err(AdmitError::Unavailable(_)) => Settlement::Release,
    }
}

/// Failure class a receive source turns into a settlement.
#[derive(Debug)]
pub enum AdmitError {
    Poison(Poison),
    Unavailable(crate::domain::errors::StasisError),
}

pub fn next_backoff(current: Duration) -> Duration {
    let doubled = current.saturating_mul(2);
    if doubled > BACKOFF_MAX {
        BACKOFF_MAX
    } else if doubled < BACKOFF_START {
        BACKOFF_START
    } else {
        doubled
    }
}

/// Wrap a JSON payload in the typed job envelope consumers decode.
pub fn typed_envelope(version: u32, payload: &[u8]) -> Result<String, Poison> {
    let payload: serde_json::Value = serde_json::from_slice(payload).map_err(|_| Poison::Json)?;
    let encoded = serde_json::to_string(&serde_json::json!({
        "version": version,
        "payload": payload,
    }))
    .map_err(|_| Poison::Json)?;
    if encoded.len() > MAX_INGRESS_BYTES {
        return Err(Poison::BodyLimit);
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundDisposition};

    fn accepted() -> InboundAccept {
        InboundAccept {
            disposition: InboundDisposition::Accepted,
            job_id: "job-1".into(),
        }
    }

    #[test]
    fn durable_admit_and_duplicate_ack() {
        assert_eq!(settlement_for_admit(Ok(accepted())), Settlement::Ack);
        let duplicate = InboundAccept {
            disposition: InboundDisposition::Duplicate,
            job_id: "job-1".into(),
        };
        assert_eq!(settlement_for_admit(Ok(duplicate)), Settlement::Ack);
    }

    #[test]
    fn poison_rejects_and_storage_releases() {
        assert_eq!(
            settlement_for_admit(Err(AdmitError::Poison(Poison::MessageId))),
            Settlement::Reject
        );
        assert_eq!(
            settlement_for_admit(Err(AdmitError::Poison(Poison::Json))),
            Settlement::Reject
        );
        assert_eq!(
            settlement_for_admit(Err(AdmitError::Poison(Poison::BodyLimit))),
            Settlement::Reject
        );
        assert_eq!(
            settlement_for_admit(Err(AdmitError::Unavailable(
                crate::domain::errors::StasisError::PortFailure("disk full".into())
            ))),
            Settlement::Release
        );
    }

    #[test]
    fn missing_id_bad_json_and_oversize_are_poison() {
        assert_eq!(classify_body(None, b"{}"), Err(Poison::MessageId));
        assert_eq!(classify_body(Some(""), b"{}"), Err(Poison::MessageId));
        assert_eq!(classify_body(Some("has space"), b"{}"), Err(Poison::MessageId));
        assert_eq!(classify_body(Some("ok"), b"{"), Err(Poison::Json));
        assert_eq!(
            classify_body(Some("ok"), &vec![b' '; MAX_INGRESS_BYTES + 1]),
            Err(Poison::BodyLimit)
        );
        let body = br#"{"n":1}"#;
        assert_eq!(classify_body(Some("msg-1"), body).unwrap(), body);
    }

    #[test]
    fn expanded_json_hits_the_body_limit() {
        // A short float grows when it is parsed and written back out.
        let expanded = format!("[{}1e6]", "1e6,".repeat(MAX_INGRESS_BYTES / 4 - 2));
        assert!(expanded.len() <= MAX_INGRESS_BYTES);
        assert_eq!(
            classify_body(Some("msg-1"), expanded.as_bytes()),
            Err(Poison::BodyLimit)
        );
    }

    #[test]
    fn idempotency_key_is_namespaced_and_stable() {
        let key = rabbitmq_idempotency_key("orders", "msg-1");
        assert!(key.starts_with("rabbitmq-v1-"));
        assert_eq!(key.len(), "rabbitmq-v1-".len() + 64);
        assert_eq!(key, rabbitmq_idempotency_key("orders", "msg-1"));
        assert_ne!(key, rabbitmq_idempotency_key("billing", "msg-1"));
        assert_ne!(key, rabbitmq_idempotency_key("orders", "msg-2"));
    }

    #[test]
    fn backoff_grows_from_250ms_to_8s() {
        let mut delay = BACKOFF_START;
        assert_eq!(delay, Duration::from_millis(250));
        delay = next_backoff(delay);
        assert_eq!(delay, Duration::from_millis(500));
        for _ in 0..10 {
            delay = next_backoff(delay);
        }
        assert_eq!(delay, BACKOFF_MAX);
        assert_eq!(next_backoff(delay), BACKOFF_MAX);
    }
}
