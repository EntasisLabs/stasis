# SurrealDB Schema Specification

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer, SRE, Architect
- Stability: Stable
- Last Verified: 2026-06-05
- Verified Against:
  - src/infrastructure/runtime/surreal_job_store.rs
  - src/infrastructure/runtime/surreal_job_attempt_store.rs
  - src/infrastructure/runtime/surreal_outbox_store.rs
  - src/infrastructure/runtime/surreal_recurring_store.rs
  - src/infrastructure/runtime/surreal_thread_store.rs
  - src/infrastructure/runtime/surreal_cluster_forward_outcome_store.rs
  - src/infrastructure/memory/surreal_identity_memory_store.rs
  - tests/runtime_backend_parity.rs

## Purpose

Define the V1 SurrealDB schema and indexing strategy for Stasis durable job orchestration.

## Design Constraints

1. Fast lookup for due and lease-expired jobs.
2. Append-observable state transitions via events/outbox.
3. Small hot rows with reference-based payload model.
4. Explicit keys for correlation, causation, and idempotency.
5. First-class thread and lineage metadata for orchestration observability.

## Control Plane Extension Tables

Forwarded command outcomes can be persisted durably for distributed command-center operations.

```sql
DEFINE TABLE cluster_forward_outcome SCHEMAFULL;
DEFINE FIELD target_region ON TABLE cluster_forward_outcome TYPE string;
DEFINE FIELD command_name ON TABLE cluster_forward_outcome TYPE string;
DEFINE FIELD correlation_id ON TABLE cluster_forward_outcome TYPE option<string>;
DEFINE FIELD accepted ON TABLE cluster_forward_outcome TYPE bool;
DEFINE FIELD attempts ON TABLE cluster_forward_outcome TYPE int;
DEFINE FIELD error ON TABLE cluster_forward_outcome TYPE option<string>;
DEFINE FIELD completed_at ON TABLE cluster_forward_outcome TYPE datetime;

DEFINE INDEX idx_cluster_forward_outcome_completed_at
  ON TABLE cluster_forward_outcome COLUMNS completed_at;
DEFINE INDEX idx_cluster_forward_outcome_corr
  ON TABLE cluster_forward_outcome COLUMNS correlation_id;
```

## Logical Entity Relationship

```mermaid
erDiagram
  JOB ||--o{ JOB_ATTEMPT : has
  JOB ||--o{ OUTBOX_EVENT : emits
  RECURRING_DEFINITION ||--o{ JOB : materializes
  THREAD ||--o{ THREAD_EVENT : has
  THREAD ||--o{ THREAD : parent_of
  JOB ||--o| STTP_REFERENCE : consumes
  JOB ||--o| STTP_REFERENCE : produces

  JOB {
    string id PK
    string queue
    string job_type
    string state
    int priority
    int attempts
    int max_attempts
    string idempotency_key
    datetime scheduled_at
    datetime lease_expires_at
    datetime heartbeat_at
    datetime started_at
    datetime finished_at
    string correlation_id
    string causation_id
    string trace_id
    string sttp_input_node_id
    string sttp_output_node_id
  }

  JOB_ATTEMPT {
    string id PK
    string job_id FK
    int attempt_number
    datetime started_at
    datetime finished_at
    string outcome
    string error_message
    string sttp_output_node_id
    string execution_id
    string guardrail_code
    string policy_reason
    int duration_ms
    string diagnostics
  }

  RECURRING_DEFINITION {
    string id PK
    string queue
    string job_type
    string cron_expr
    string timezone
    int jitter_seconds
    bool enabled
    datetime next_run_at
    datetime last_run_at
    string lease_owner
    datetime lease_expires_at
  }

  OUTBOX_EVENT {
    string id PK
    string event_type
    string job_id
    string thread_id
    string correlation_id
    string causation_id
    string trace_id
    string sttp_input_node_id
    string sttp_output_node_id
    string execution_id
    string input_memory_query_id
    string input_memory_query_fingerprint
    string output_memory_node_id
    string retrieval_path
    datetime occurred_at
    string message
    string status
    datetime next_attempt_at
    string last_publish_error
    int publish_attempts
    datetime created_at
    datetime published_at
  }

  THREAD {
    string thread_id PK
    string parent_thread_id
    string branch_label
    datetime created_at
    datetime updated_at
  }

  THREAD_EVENT {
    string event_id PK
    string thread_id FK
    string event_kind
    string payload_ref
    datetime occurred_at
  }

  STTP_REFERENCE {
    string node_id PK
    string role
  }
```

## SurrealDB Tables

```sql
DEFINE TABLE job SCHEMAFULL;
DEFINE FIELD queue ON TABLE job TYPE string;
DEFINE FIELD job_type ON TABLE job TYPE string;
DEFINE FIELD payload_ref ON TABLE job TYPE string;
DEFINE FIELD state ON TABLE job TYPE string ASSERT $value INSIDE [
  'enqueued',
  'leased',
  'running',
  'succeeded',
  'failed',
  'dead_letter',
  'canceled'
];
DEFINE FIELD priority ON TABLE job TYPE int DEFAULT 100;
DEFINE FIELD attempts ON TABLE job TYPE int DEFAULT 0;
DEFINE FIELD max_attempts ON TABLE job TYPE int DEFAULT 10;
DEFINE FIELD backoff_policy ON TABLE job TYPE object;
DEFINE FIELD idempotency_key ON TABLE job TYPE string;
DEFINE FIELD correlation_id ON TABLE job TYPE string;
DEFINE FIELD causation_id ON TABLE job TYPE string;
DEFINE FIELD trace_id ON TABLE job TYPE string;
DEFINE FIELD sttp_input_node_id ON TABLE job TYPE string;
DEFINE FIELD sttp_output_node_id ON TABLE job TYPE option<string>;
DEFINE FIELD lease_owner ON TABLE job TYPE option<string>;
DEFINE FIELD lease_expires_at ON TABLE job TYPE option<datetime>;
DEFINE FIELD heartbeat_at ON TABLE job TYPE option<datetime>;
DEFINE FIELD scheduled_at ON TABLE job TYPE datetime;
DEFINE FIELD started_at ON TABLE job TYPE option<datetime>;
DEFINE FIELD finished_at ON TABLE job TYPE option<datetime>;
DEFINE FIELD last_error ON TABLE job TYPE option<object>;
DEFINE FIELD created_at ON TABLE job TYPE datetime DEFAULT time::now();
DEFINE FIELD updated_at ON TABLE job TYPE datetime VALUE time::now();

DEFINE INDEX idx_job_state_queue_sched ON TABLE job COLUMNS state, queue, scheduled_at;
DEFINE INDEX idx_job_lease_expiry ON TABLE job COLUMNS lease_expires_at;
DEFINE INDEX uq_job_idempotency ON TABLE job COLUMNS idempotency_key UNIQUE;
DEFINE INDEX idx_job_correlation ON TABLE job COLUMNS correlation_id;
DEFINE INDEX idx_job_trace ON TABLE job COLUMNS trace_id;
```

```sql
DEFINE TABLE job_attempt SCHEMAFULL;
DEFINE FIELD job_id ON TABLE job_attempt TYPE record<job>;
DEFINE FIELD attempt_number ON TABLE job_attempt TYPE int;
DEFINE FIELD worker_id ON TABLE job_attempt TYPE string;
DEFINE FIELD started_at ON TABLE job_attempt TYPE datetime;
DEFINE FIELD finished_at ON TABLE job_attempt TYPE datetime;
DEFINE FIELD outcome ON TABLE job_attempt TYPE string ASSERT $value INSIDE [
  'succeeded',
  'retryable_failure',
  'fatal_failure'
];
DEFINE FIELD error_message ON TABLE job_attempt TYPE option<string>;
DEFINE FIELD sttp_output_node_id ON TABLE job_attempt TYPE option<string>;
DEFINE FIELD execution_id ON TABLE job_attempt TYPE option<string>;
DEFINE FIELD guardrail_code ON TABLE job_attempt TYPE option<string>;
DEFINE FIELD policy_reason ON TABLE job_attempt TYPE option<string>;
DEFINE FIELD duration_ms ON TABLE job_attempt TYPE option<int>;
DEFINE FIELD diagnostics ON TABLE job_attempt TYPE option<string>;

DEFINE INDEX idx_attempt_job ON TABLE job_attempt COLUMNS job_id, attempt_number;
DEFINE INDEX idx_attempt_execution ON TABLE job_attempt COLUMNS execution_id;
DEFINE INDEX idx_attempt_guardrail ON TABLE job_attempt COLUMNS guardrail_code;
```

```sql
DEFINE TABLE recurring_definition SCHEMAFULL;
DEFINE FIELD queue ON TABLE recurring_definition TYPE string;
DEFINE FIELD job_type ON TABLE recurring_definition TYPE string;
DEFINE FIELD payload_template_ref ON TABLE recurring_definition TYPE string;
DEFINE FIELD cron_expr ON TABLE recurring_definition TYPE string;
DEFINE FIELD timezone ON TABLE recurring_definition TYPE string;
DEFINE FIELD jitter_seconds ON TABLE recurring_definition TYPE int DEFAULT 0;
DEFINE FIELD enabled ON TABLE recurring_definition TYPE bool DEFAULT true;
DEFINE FIELD next_run_at ON TABLE recurring_definition TYPE datetime;
DEFINE FIELD last_run_at ON TABLE recurring_definition TYPE option<datetime>;
DEFINE FIELD lease_owner ON TABLE recurring_definition TYPE option<string>;
DEFINE FIELD lease_expires_at ON TABLE recurring_definition TYPE option<datetime>;
DEFINE FIELD created_at ON TABLE recurring_definition TYPE datetime DEFAULT time::now();
DEFINE FIELD updated_at ON TABLE recurring_definition TYPE datetime VALUE time::now();

DEFINE INDEX idx_recurring_due ON TABLE recurring_definition COLUMNS enabled, next_run_at;
DEFINE INDEX idx_recurring_lease_expiry ON TABLE recurring_definition COLUMNS lease_expires_at;
```

```sql
DEFINE TABLE outbox_event SCHEMAFULL;
DEFINE FIELD event_type ON TABLE outbox_event TYPE string;
DEFINE FIELD job_id ON TABLE outbox_event TYPE string;
DEFINE FIELD thread_id ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD correlation_id ON TABLE outbox_event TYPE string;
DEFINE FIELD causation_id ON TABLE outbox_event TYPE string;
DEFINE FIELD trace_id ON TABLE outbox_event TYPE string;
DEFINE FIELD sttp_input_node_id ON TABLE outbox_event TYPE string;
DEFINE FIELD sttp_output_node_id ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD execution_id ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD input_memory_query_id ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD input_memory_query_fingerprint ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD output_memory_node_id ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD retrieval_path ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD occurred_at ON TABLE outbox_event TYPE datetime;
DEFINE FIELD message ON TABLE outbox_event TYPE option<string>;
DEFINE FIELD status ON TABLE outbox_event TYPE string ASSERT $value INSIDE [
  'pending',
  'published',
  'failed'
];
DEFINE FIELD created_at ON TABLE outbox_event TYPE datetime DEFAULT time::now();
DEFINE FIELD published_at ON TABLE outbox_event TYPE option<datetime>;
DEFINE FIELD publish_attempts ON TABLE outbox_event TYPE int DEFAULT 0;
DEFINE FIELD next_attempt_at ON TABLE outbox_event TYPE option<datetime>;
DEFINE FIELD last_publish_error ON TABLE outbox_event TYPE option<string>;

DEFINE INDEX idx_outbox_pending ON TABLE outbox_event COLUMNS status, occurred_at;
DEFINE INDEX idx_outbox_job ON TABLE outbox_event COLUMNS job_id;
DEFINE INDEX idx_outbox_execution ON TABLE outbox_event COLUMNS execution_id;
DEFINE INDEX idx_outbox_thread ON TABLE outbox_event COLUMNS thread_id;

DEFINE TABLE thread SCHEMAFULL;
DEFINE FIELD thread_id ON TABLE thread TYPE string;
DEFINE FIELD parent_thread_id ON TABLE thread TYPE option<string>;
DEFINE FIELD branch_label ON TABLE thread TYPE option<string>;
DEFINE FIELD created_at ON TABLE thread TYPE datetime;
DEFINE FIELD updated_at ON TABLE thread TYPE datetime;

DEFINE INDEX uq_thread_id ON TABLE thread COLUMNS thread_id UNIQUE;
DEFINE INDEX idx_thread_parent ON TABLE thread COLUMNS parent_thread_id;

DEFINE TABLE thread_event SCHEMAFULL;
DEFINE FIELD event_id ON TABLE thread_event TYPE string;
DEFINE FIELD thread_id ON TABLE thread_event TYPE string;
DEFINE FIELD event_kind ON TABLE thread_event TYPE string;
DEFINE FIELD payload_ref ON TABLE thread_event TYPE string;
DEFINE FIELD occurred_at ON TABLE thread_event TYPE datetime;

DEFINE INDEX uq_thread_event_id ON TABLE thread_event COLUMNS event_id UNIQUE;
DEFINE INDEX idx_thread_event_thread_time ON TABLE thread_event COLUMNS thread_id, occurred_at;
```

## Identity Memory Tables

Identity persistence uses schemafull Surreal tables for persona, user, **contact**, channel, policy profiles, relationship graph state, proposal workflow, and transition/version history.

`relationship_kind` is stored as a string matching the `RelationshipKind` enum (`assistant_user`, `knows`, `prefers`, `delegation`, `colleague`, `user_channel`, or legacy values).

See `docs/architecture/surrealdb-schema.md` for the full DDL. Key 0.4.0 additions:

```sql
DEFINE FIELD preferences ON TABLE identity_user TYPE object;

DEFINE TABLE identity_contact SCHEMAFULL;
DEFINE FIELD contact_id ON TABLE identity_contact TYPE string;
DEFINE FIELD display_name ON TABLE identity_contact TYPE string;
DEFINE FIELD aliases ON TABLE identity_contact TYPE array<string>;
DEFINE FIELD status ON TABLE identity_contact TYPE string;
DEFINE FIELD version ON TABLE identity_contact TYPE int;
DEFINE FIELD updated_at ON TABLE identity_contact TYPE datetime;
```

Bootstrap via `SurrealIdentityMemoryStore::ensure_schema()`.

## Leasing and Concurrency Notes

1. Lease updates should include compare-and-set predicates on state and current lease values.
2. Worker heartbeat should only update rows leased by the same worker identity.
3. Replay actions should emit explicit outbox events with causation lineage.
4. Thread ancestry reads should primarily use indexed thread and thread_event access paths.

## Retention and Archival Strategy

1. Keep active jobs in hot tables.
2. Move terminal jobs older than retention threshold to archive tables.
3. Preserve outbox and attempt records according to compliance retention windows.

## Step results

The live job store is schemaless. `job_step` holds one successful `ctx.step` result (`job_id`, `generation`, `name`, `result_json`, `idempotency_key`). `job_step_scope` holds the generation used in the provider key. See [Execution model](./execution-model.md).

## Open Migration Topics

1. Multi-tenant key strategy: single table with tenant_id vs per-tenant namespace.
2. Partitioning strategy for very high queue cardinality.
3. Event payload versioning and schema evolution process.
