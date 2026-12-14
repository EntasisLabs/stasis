# Clusters

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer, SRE
- Stability: Evolving
- Last Verified: 2026-12-14
- Verified Against:
  - src/domain/runtime/cluster_node.rs
  - src/application/dto.rs
  - src/sdk/control_plane_sdk.rs
  - src/domain/runtime/remote_job_envelope.rs
  - src/application/runtime/coordinator_failover_job_handler.rs

A cluster is a set of nodes that heartbeat, own queues, and hand work to each other. This is not the outbound webhook router. Delivery endpoints and their routing policy are [Control plane and endpoint routing](./control-plane-endpoint-routing.md).

## Nodes

A node has an id, a role (`Coordinator`, `Scheduler`, or `Worker`), a region, the queues it owns, capability tags, and a lease. `RegisterClusterNodeRequest` is the registration document. `HeartbeatClusterNodeRequest` refreshes `heartbeat_at` and the lease.

```rust
use stasis::application::dto::RegisterClusterNodeRequest;
use stasis::domain::runtime::cluster_node::{ClusterNodeRole, QueueOwnershipMode};

fn registration() -> RegisterClusterNodeRequest {
    RegisterClusterNodeRequest {
        node_id: "worker-a".into(),
        role: ClusterNodeRole::Worker,
        region: "us-west".into(),
        queue_ownership: vec!["default".into()],
        capability_tags: vec!["cpu".into()],
        heartbeat_at: chrono::Utc::now(),
        lease_ttl_seconds: 30,
        queue_ownership_mode: Some(QueueOwnershipMode::SingleOwner),
        metadata: None,
    }
}

fn main() {
    let _ = registration();
}
```

`ControlPlaneSdk::heartbeat_cluster_node` writes the heartbeat. `list_queue_ownership_health` reports which queues have a live owner. `rebalance_queue_ownership` asks the configured command forwarder to move ownership. The forwarder is the in-memory one, or `HttpClusterCommandForwarder` when `http-client` is enabled.

`QueueOwnershipMode::SingleOwner` means one live node owns the queue. `MultiOwner` allows several. A node whose lease expires is `Offline`. The coordinator failover handler (`coordinator_failover`) records a new coordinator when the current one misses its lease.

## Signed hand-off

A job that runs on another runtime is a `RemoteJobEnvelope` (schema version 1). `sign_remote_job_envelope` and `verify_remote_job_envelope` use HMAC-SHA256 over the canonical bytes. The signature names an algorithm and a key id. `OriginAuthority` is the runtime that created the envelope. `TerminalDeliveryEndpoint` is where the terminal result goes back.

Federated signals and terminal results have their own sign and verify functions: `sign_federated_signal`, `verify_federated_signal`, `sign_federated_terminal_result`, and `verify_federated_terminal_result`.

Ownership of a queue between two nodes is a fenced handoff (`OwnershipHandoffStore`), not a second copy of the job row. The lease token must match or the handoff is rejected.
