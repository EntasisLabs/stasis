//! Outbox claims: one publisher owns a row, and a stale fence cannot settle it.
#![allow(clippy::disallowed_methods)]

use chrono::{Duration, TimeZone, Utc};
use stasis::application::runtime::in_memory_runtime::InMemoryOutboxStore;
use stasis::domain::runtime::outbox::{
    OutboxEvent, OutboxStatus, RuntimeEvent, RuntimeEventType,
};
use stasis::domain::runtime::provenance::ProvenanceRef;
use stasis::ports::outbound::runtime::outbox_store::OutboxStore;

fn epoch() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
}

fn pending(id: &str) -> OutboxEvent {
    OutboxEvent {
        event_id: id.into(),
        status: OutboxStatus::Pending,
        publish_attempts: 0,
        published_at: None,
        next_attempt_at: None,
        last_publish_error: None,
        claimed_by: None,
        claim_expires_at: None,
        claim_token: 0,
        event: RuntimeEvent {
            event_type: RuntimeEventType::JobSucceeded,
            job_id: "job-1".into(),
            thread_id: None,
            correlation_id: "c".into(),
            causation_id: "c".into(),
            trace_id: "t".into(),
            input_provenance: Some(ProvenanceRef::sttp("sttp:in:1")),
            output_provenance: None,
            execution_id: None,
            input_memory_query_id: None,
            input_memory_query_fingerprint: None,
            output_memory_node_id: None,
            retrieval_path: None,
            occurred_at: epoch(),
            message: None,
        },
    }
}

async fn stale_fence_loses<S: OutboxStore>(store: &S) {
    let now = epoch();
    store.insert(pending("evt")).await.unwrap();
    let first = store.claim_pending("publisher-a", now, 30, 10).await.unwrap();
    assert_eq!(first.len(), 1);
    let later = now + Duration::seconds(31);
    let second = store
        .claim_pending("publisher-b", later, 30, 10)
        .await
        .unwrap();
    assert_eq!(second.len(), 1);
    assert!(second[0].claim_token > first[0].claim_token);

    let mut stolen = first[0].event.clone();
    stolen.status = OutboxStatus::Published;
    stolen.claimed_by = None;
    stolen.claim_expires_at = None;
    assert!(
        !store
            .settle(stolen, first[0].claim_token)
            .await
            .unwrap()
    );

    let mut owned = second[0].event.clone();
    owned.status = OutboxStatus::Published;
    owned.claimed_by = None;
    owned.claim_expires_at = None;
    assert!(store.settle(owned, second[0].claim_token).await.unwrap());
    let stored = store.get("evt").await.unwrap().unwrap();
    assert_eq!(stored.status, OutboxStatus::Published);
    assert_eq!(stored.claimed_by, None);
    assert_eq!(stored.claim_token, second[0].claim_token);
}

#[tokio::test]
async fn memory_stale_publisher_cannot_settle_a_replaced_claim() {
    stale_fence_loses(&InMemoryOutboxStore::default()).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_stale_publisher_cannot_settle_a_replaced_claim() {
    use stasis::infrastructure::sqlite::outbox_store::SqliteOutboxStore;
    use stasis::infrastructure::sqlite::session::SqliteSession;

    let store = SqliteOutboxStore::new(SqliteSession::open(":memory:").unwrap());
    stale_fence_loses(&store).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn two_publishers_on_one_sqlite_file_claim_the_row_once() {
    use stasis::infrastructure::sqlite::outbox_store::SqliteOutboxStore;
    use stasis::infrastructure::sqlite::session::SqliteSession;

    let path = std::env::temp_dir().join(format!(
        "stasis-outbox-claim-{}.sqlite",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    let path = path.to_str().expect("utf8 path");
    let left = SqliteOutboxStore::new(SqliteSession::open(path).unwrap());
    let right = SqliteOutboxStore::new(SqliteSession::open(path).unwrap());
    left.insert(pending("evt")).await.unwrap();
    let now = epoch();
    let (left_claims, right_claims) = tokio::join!(
        left.claim_pending("publisher-a", now, 30, 10),
        right.claim_pending("publisher-b", now, 30, 10),
    );
    let left_claims = left_claims.unwrap();
    let right_claims = right_claims.unwrap();
    assert_eq!(
        left_claims.len() + right_claims.len(),
        1,
        "both publishers claimed the same row: {left_claims:?} {right_claims:?}"
    );
    let _ = std::fs::remove_file(path);
}

#[cfg(feature = "surreal-native")]
#[tokio::test]
async fn surreal_stale_publisher_cannot_settle_a_replaced_claim() {
    use stasis::infrastructure::runtime::surreal_outbox_store::SurrealOutboxStore;
    use surrealdb::Surreal;
    use surrealdb::engine::any::Any;

    let db = Surreal::<Any>::init();
    db.connect("mem://").await.expect("surreal mem");
    db.use_ns("test")
        .use_db("outbox_claim")
        .await
        .expect("ns");
    stale_fence_loses(&SurrealOutboxStore::new(db)).await;
}
