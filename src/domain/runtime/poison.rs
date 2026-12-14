//! Durable record of a message a receive source refused.
//!
//! Poison is a bad message, not a storage failure. The broker or the HTTP client
//! is told to stop retrying, and this row is what an operator can read without
//! opening the broker.

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};

/// Newest records kept per runtime. Older rows are deleted on insert.
pub const POISON_RETENTION_CAP: usize = 1000;

/// Maximum bytes of the rejected body stored beside the hash.
pub const POISON_PREVIEW_BYTES: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoisonRecord {
    pub id: String,
    pub source: String,
    pub endpoint: String,
    pub reason: String,
    pub idempotency_key: Option<String>,
    pub message_id: Option<String>,
    pub body_sha256: String,
    pub body_preview: String,
    pub recorded_at: DateTime<Utc>,
}

pub fn body_fingerprint(body: &[u8]) -> (String, String) {
    let body_sha256 = hex::encode(Sha256::digest(body));
    let end = body.len().min(POISON_PREVIEW_BYTES);
    let body_preview = String::from_utf8_lossy(&body[..end]).to_string();
    (body_sha256, body_preview)
}
