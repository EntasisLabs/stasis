# Memory Operations Reference

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer, Architect, SRE
- Stability: Stable
- Last Verified: 2026-09-26
- Verified Against:
  - src/ports/outbound/memory/memory_operations.rs
  - src/ports/outbound/memory/memory_context_reader.rs
  - src/ports/outbound/memory/memory_context_writer.rs
  - src/ports/outbound/memory/memory_models.rs
  - src/infrastructure/memory/locus_node_store_factory.rs
  - src/application/runtime/memory_recall_job_handler.rs
  - src/application/runtime/memory_find_job_handler.rs
  - src/application/runtime/memory_evict_job_handler.rs
  - src/application/runtime/memory_graph_job_handler.rs
  - src/application/runtime/memory_aggregate_job_handler.rs
  - src/application/runtime/memory_transform_job_handler.rs
  - src/application/runtime/memory_rollup_job_handler.rs
  - src/application/runtime/memory_schema_job_handler.rs
  - src/application/runtime/memory_reflex_job_handler.rs
  - tests/locus_memory_adapters.rs

## Purpose

Document the nine Stasis memory operation workflows, their request/response contracts, default values, diagnostics keys, and the three memory port interfaces (`MemoryContextReader`, `MemoryContextWriter`, `MemoryOperations`).

## Invariants

1. All nine memory workflow handlers are durable jobs — they inherit retry, dead-letter, and lineage semantics from the runtime.
2. Memory handlers are only registered when a `MemoryContextReader` or `MemoryOperations` port is provided to the builder. Missing ports cause the handler to be silently skipped at build time.
3. Invalid payloads produce a `FatalFailure` with `guardrail_code: POLICY_VIOLATION` — they are not retried.
4. `MemoryTransformRequest` defaults to `dry_run: true`. Callers must explicitly set `dry_run: false` to apply changes.
5. `MemoryScope` fields are optional. An empty scope means no session, tier, or time filtering — operations apply globally.

---

## Memory Port Interfaces

### MemoryContextReader

Used by handlers that need to retrieve prior context before execution (prompt, tool loop, agent turn, agent session).

```rust
#[async_trait]
pub trait MemoryContextReader: Send + Sync {
    async fn recall(&self, request: &MemoryRecallRequest) -> Result<MemoryRecallResponse>;

    async fn find(&self, request: &MemoryFindRequest) -> Result<MemoryFindResponse>;

    async fn graph(&self, request: &MemoryGraphRequest) -> Result<MemoryGraphResponse>;
}
```

Custom implementations must provide all three methods. The default Locus adapter delegates `recall` to resonance/semantic retrieval, `find` to deterministic predicate-based inventory (no AVEC scoring), and `graph` to session topology and semantic link materialization.

### MemoryContextWriter

Used by handlers that need to persist execution output for future recall.

```rust
#[async_trait]
pub trait MemoryContextWriter: Send + Sync {
    async fn store_context(&self, request: &MemoryStoreRequest) -> Result<MemoryStoreResponse>;
}
```

### MemoryOperations

Used by the memory maintenance workflow handlers for aggregate, transform, rollup, schema, evict, and reflex operations.

```rust
#[async_trait]
pub trait MemoryOperations: Send + Sync {
    async fn aggregate(&self, request: &MemoryAggregateRequest) -> Result<MemoryAggregateResponse>;
    async fn transform(&self, request: &MemoryTransformRequest) -> Result<MemoryTransformResponse>;
    async fn rollup(&self, request: &MemoryRollupRequest) -> Result<MemoryRollupResponse>;
    async fn schema(&self) -> Result<MemorySchemaResponse>;
    async fn evict(&self, request: &MemoryEvictRequest) -> Result<MemoryEvictResponse>;
    async fn reflex(&self, request: &MemoryReflexRequest) -> Result<MemoryReflexResponse>;
}
```

---

## Shared Types

### MemoryScope

Filters applied to recall, find, aggregate, transform, and rollup operations.

| Field | Type | Description |
|---|---|---|
| `tenant_id` | `Option<String>` | Tenant scope (derived from session when omitted) |
| `session_ids` | `Option<Vec<String>>` | Restrict to specific session IDs. `None` = all sessions |
| `tiers` | `Option<Vec<String>>` | Restrict to specific memory tiers. `None` = all tiers |
| `from_utc` | `Option<DateTime<Utc>>` | Lower bound on node timestamp |
| `to_utc` | `Option<DateTime<Utc>>` | Upper bound on node timestamp |

### MemoryAvecState

AVEC scores used for resonance-based recall ranking.

| Field | Type | Description |
|---|---|---|
| `stability` | `f32` | Stability dimension (0.0–1.0) |
| `friction` | `f32` | Friction dimension (0.0–1.0) |
| `logic` | `f32` | Logic dimension (0.0–1.0) |
| `autonomy` | `f32` | Autonomy dimension (0.0–1.0) |

### MemoryFilter

Predicate filters for find operations (and available on the Locus SDK recall path via adapter defaults).

| Field | Type | Description |
|---|---|---|
| `has_embedding` | `Option<bool>` | Restrict to nodes with or without embeddings |
| `embedding_model` | `Option<String>` | Restrict to a specific embedding model |
| `psi` | `Option<MemoryMetricRange>` | Filter by psi range |
| `rho` | `Option<MemoryMetricRange>` | Filter by rho range |
| `kappa` | `Option<MemoryMetricRange>` | Filter by kappa range |
| `text_contains` | `Option<String>` | Substring match on node text |
| `tags_contains` | `Option<Vec<String>>` | Node must contain all listed semantic tags |
| `has_tag` | `Option<String>` | Node must include this semantic tag |
| `indexed_tags` | `Option<Vec<String>>` | Pre-filter via semantic tag index (requires indexed sync) |
| `tag_prefix` | `Option<String>` | Match tags by prefix via semantic index |
| `has_semantic_links` | `Option<bool>` | Filter nodes with/without semantic links |
| `link_rel` | `Option<String>` | Filter by semantic link relation |
| `link_target` | `Option<String>` | Filter by semantic link target |
| `links_to_ref` | `Option<String>` | Filter nodes linking to a ref target |

### MemoryMetricRange

| Field | Type | Description |
|---|---|---|
| `min` | `Option<f32>` | Inclusive lower bound |
| `max` | `Option<f32>` | Inclusive upper bound |

### MemorySortField / MemorySortDirection

Used by find operations for stable result ordering.

| Sort field | Values |
|---|---|
| `MemorySortField` | `Timestamp` (default), `UpdatedAt`, `Psi`, `Rho`, `Kappa` |
| `MemorySortDirection` | `Asc`, `Desc` (default) |

---

## Operation 1: Recall

**Job type:** `workflow.stasis.memory.recall`  
**Port:** `MemoryContextReader`

Retrieves memory nodes matching the provided scope and query parameters. Used inline by prompt/tool-loop/agent handlers and available as a standalone job.

### Request: `MemoryRecallRequest`

| Field | Type | Default | Description |
|---|---|---|---|
| `scope` | `MemoryScope` | empty | Scope filter |
| `filter` | `MemoryFilter` | empty | Predicate filters (including semantic tags) |
| `current_avec` | `Option<MemoryAvecState>` | `None` | AVEC state for resonance ranking |
| `query_text` | `Option<String>` | `None` | Natural-language query. Multi-word questions rank by content-term overlap; a single token still uses the exact-phrase fallback. |
| `limit` | `usize` | `20` | Maximum nodes to retrieve |
| `alpha` | `f32` | `0.7` | AVEC resonance weight |
| `beta` | `f32` | `0.3` | Semantic similarity weight |
| `gamma` | `f32` | `0.0` | Tag-embedding fusion weight (hybrid recall) |
| `fallback_policy` | `MemoryFallbackPolicy` | `OnEmpty` | Fallback behavior when results are empty |
| `strictness` | `MemoryStrictnessMode` | `Balanced` | Retrieval strictness |
| `include_explain` | `bool` | `false` | Include retrieval path explanation |

#### MemoryFallbackPolicy

| Variant | Behavior |
|---|---|
| `Never` | Return empty result if no matches found |
| `OnEmpty` (default) | Broaden query if initial result is empty |
| `Always` | Always attempt fallback broadening |

#### MemoryStrictnessMode

| Variant | Behavior |
|---|---|
| `Precision` | High precision, lower recall — only high-confidence matches |
| `Balanced` (default) | Balanced precision/recall |
| `Recall` | High recall, lower precision — broader matches |

### Response: `MemoryNode`

Each recalled or found node carries the full STTP payload and metadata (aligned with Locus `MemoryNodeDto`):

| Field | Type | Description |
|---|---|---|
| `raw` | `String` | Full STTP node text — the actual context payload |
| `session_id` | `String` | Session the node belongs to |
| `tier` | `String` | Memory tier (e.g. `raw`, `L1`) |
| `timestamp` | `DateTime<Utc>` | Node creation time |
| `compression_depth` | `i32` | Compression depth |
| `parent_node_id` | `Option<String>` | Parent node reference |
| `sync_key` | `String` | Canonical sync fingerprint |
| `context_summary` | `Option<String>` | Short summary when present |
| `semantic_tags` | `Option<Vec<String>>` | Canonical semantic tags (lowercase) |
| `semantic_links` | `Option<Vec<MemorySemanticLink>>` | Typed semantic link edges |
| `embedding_model` | `Option<String>` | Embedding model id |
| `embedding_dimensions` | `Option<usize>` | Embedding vector size |
| `embedded_at` | `Option<DateTime<Utc>>` | When embedding was computed |
| `rho` / `kappa` / `psi` | `f32` | Resonance metrics |
| `user_avec` / `model_avec` | `MemoryAvecState` | AVEC state snapshots |
| `compression_avec` | `Option<MemoryAvecState>` | Compression AVEC when present |
| `updated_at` | `DateTime<Utc>` | Last update time |

### Response: `MemoryRecallResponse`

| Field | Type | Description |
|---|---|---|
| `retrieved` | `usize` | Number of nodes returned |
| `next_cursor` | `Option<String>` | Cursor for pagination |
| `has_more` | `bool` | Whether more results are available |
| `retrieval_path` | `Option<String>` | Explanation of how results were retrieved |
| `fallback_triggered` | `bool` | Whether fallback broadening was activated |
| `fallback_reason` | `Option<String>` | Reason fallback was triggered |
| `nodes` | `Vec<MemoryNode>` | Full recalled nodes including `raw` STTP context |
| `node_sync_keys` | `Vec<String>` | Sync keys of returned nodes (derived from `nodes`) |

Memory-enabled runtime handlers prepend recalled node `raw` content into the user prompt before LLM execution (after identity snapshot, when nodes are non-empty).

---

## Operation 2: Find

**Job type:** `workflow.stasis.memory.find`  
**Port:** `MemoryContextReader`

Deterministic memory inventory: filters, sorts, and paginates nodes without AVEC resonance scoring. Use when you need stable predicate-based listing rather than semantic/recall ranking.

### Request: `MemoryFindRequest`

| Field | Type | Default | Description |
|---|---|---|---|
| `scope` | `MemoryScope` | empty | Scope filter |
| `filter` | `MemoryFilter` | empty | Predicate filters |
| `limit` | `usize` | `50` | Maximum nodes to retrieve |
| `cursor` | `Option<String>` | `None` | Pagination cursor from a prior response |
| `sort_field` | `MemorySortField` | `Timestamp` | Sort key |
| `sort_direction` | `MemorySortDirection` | `Desc` | Sort order |

### Job payload: `MemoryFindJobPayload`

JSON fields accepted by the find workflow handler (camelCase):

| Field | Type | Default | Description |
|---|---|---|---|
| `sessionIds` | `Option<Vec<String>>` | `None` | Session scope |
| `tiers` | `Option<Vec<String>>` | `None` | Tier scope |
| `fromUtc` / `toUtc` | `Option<DateTime<Utc>>` | `None` | Time bounds |
| `limit` | `Option<usize>` | `50` | Page size |
| `cursor` | `Option<String>` | `None` | Pagination cursor |
| `textContains` | `Option<String>` | `None` | Text substring filter |
| `indexedTags` | `Option<Vec<String>>` | `None` | Semantic tag index filter |
| `hasTag` | `Option<String>` | `None` | Single semantic tag match |
| `tagPrefix` | `Option<String>` | `None` | Tag prefix filter |
| `sortField` | `Option<String>` | `timestamp` | `timestamp`, `updated_at`, `psi`, `rho`, or `kappa` |
| `sortDirection` | `Option<String>` | `desc` | `asc` or `desc` |

### Response: `MemoryFindResponse`

| Field | Type | Description |
|---|---|---|
| `retrieved` | `usize` | Number of nodes returned |
| `has_more` | `bool` | Whether more results are available |
| `next_cursor` | `Option<String>` | Cursor for the next page |
| `nodes` | `Vec<MemoryNode>` | Full matched nodes including `raw` STTP context |
| `node_sync_keys` | `Vec<String>` | Sync keys of returned nodes (derived from `nodes`) |

### Diagnostics keys

| Key | Value |
|---|---|
| `provider` | `stasis-memory-find` |
| `status` | `success` or `failure` |
| `retrieved` | Result count |
| `has_more` | Pagination flag |
| `next_cursor` | Next page cursor when present |
| `node_sync_keys` | Returned node sync keys |
| `nodes` | Serialized node payloads (including `raw`) |

---

## Operation 3: Store Context

**Job type:** Inline only (no standalone job handler)  
**Port:** `MemoryContextWriter`

Persists a raw STTP node string to memory for future recall. Called automatically by memory-enabled handlers after successful execution.

### Request: `MemoryStoreRequest`

| Field | Type | Description |
|---|---|---|
| `session_id` | `String` | Session to associate the node with |
| `raw_node` | `String` | Raw STTP node JSON string |

### Response: `MemoryStoreResponse`

| Field | Type | Description |
|---|---|---|
| `node_id` | `String` | Assigned node ID |
| `psi` | `f32` | Node quality score (0.0–1.0) |
| `valid` | `bool` | Whether the node passed schema validation |
| `validation_error` | `Option<String>` | Validation failure reason if `valid` is false |

---

## Operation 4: Aggregate

**Job type:** `workflow.stasis.memory.aggregate`  
**Port:** `MemoryOperations`

Groups memory nodes within the scope and produces aggregate statistics. Used for memory health analysis and maintenance.

### Request: `MemoryAggregateRequest`

| Field | Type | Default | Description |
|---|---|---|---|
| `scope` | `MemoryScope` | empty | Scope filter |
| `max_groups` | `usize` | `30` | Maximum groups to produce |
| `max_nodes` | `usize` | `5000` | Maximum nodes to scan |

### Response: `MemoryAggregateResponse`

| Field | Type | Description |
|---|---|---|
| `total_groups` | `usize` | Number of groups produced |
| `scanned_nodes` | `usize` | Total nodes scanned |

### Diagnostics keys

| Key | Value |
|---|---|
| `provider` | `stasis-memory-aggregate` |
| `status` | `success` or `failure` |
| `total_groups` | Result group count |
| `scanned_nodes` | Nodes scanned |

---

## Operation 5: Transform

**Job type:** `workflow.stasis.memory.transform`  
**Port:** `MemoryOperations`

Applies a batch transformation operation to memory nodes (embedding backfill or reindex). Defaults to `dry_run: true` — the payload must explicitly set `dry_run: false` to apply changes.

### Request: `MemoryTransformRequest`

| Field | Type | Default | Description |
|---|---|---|---|
| `scope` | `MemoryScope` | empty | Scope filter |
| `operation` | `MemoryTransformOperation` | `EmbedBackfill` | Operation to apply |
| `dry_run` | `bool` | `true` | Preview only — no writes when `true` |
| `batch_size` | `usize` | `100` | Nodes processed per batch |
| `max_nodes` | `usize` | `5000` | Maximum nodes to process |
| `provider_id` | `Option<String>` | `None` | Embedding provider override |
| `model` | `Option<String>` | `None` | Embedding model override |

#### MemoryTransformOperation

| Variant | Description |
|---|---|
| `EmbedBackfill` (default) | Generate embeddings for nodes that are missing them |
| `ReindexEmbeddings` | Regenerate embeddings for all nodes in scope |
| `EmbedTagBackfill` | Generate embeddings for semantic tag index rows |
| `ReindexTagEmbeddings` | Reindex semantic tag embeddings |

### Response: `MemoryTransformResponse`

| Field | Type | Description |
|---|---|---|
| `scanned` | `usize` | Total nodes examined |
| `selected` | `usize` | Nodes selected for transformation |
| `updated` | `usize` | Nodes successfully transformed |
| `skipped` | `usize` | Nodes skipped (already up-to-date) |
| `failed` | `usize` | Nodes that failed transformation |
| `duplicate` | `usize` | Nodes skipped as duplicates |
| `failures` | `Vec<String>` | Error messages for failed nodes |

### Diagnostics keys

| Key | Value |
|---|---|
| `provider` | `stasis-memory-transform` |
| `status` | `success` or `failure` |
| `scanned` | Total nodes scanned |
| `selected` | Nodes selected |
| `updated` | Nodes updated |
| `failed` | Node failure count |

---

## Operation 6: Rollup

**Job type:** `workflow.stasis.memory.rollup`  
**Port:** `MemoryOperations`

Creates monthly checkpoint rollups from stored nodes to reduce retrieval noise over long timelines.

### Request: `MemoryRollupRequest`

| Field | Type | Default | Description |
|---|---|---|---|
| `scope` | `MemoryScope` | empty | Scope filter |
| `max_days` | `usize` | `30` | Maximum days of history to roll up |
| `max_nodes` | `usize` | `5000` | Maximum nodes to process |

### Response: `MemoryRollupResponse`

| Field | Type | Description |
|---|---|---|
| `total_groups` | `usize` | Number of rollup groups produced |
| `scanned_nodes` | `usize` | Total nodes scanned |

---

## Operation 7: Schema

**Job type:** `workflow.stasis.memory.schema`  
**Port:** `MemoryOperations`

Returns the current memory schema version and capability descriptor. No payload fields are required beyond the job envelope.

### Response: `MemorySchemaResponse`

| Field | Type | Description |
|---|---|---|
| `schema_version` | `String` | Current STTP schema version |
| `sort_fields` | `Vec<String>` | Fields available for result sorting |
| `filter_fields` | `Vec<String>` | Fields available for scope filtering |
| `group_by_fields` | `Vec<String>` | Fields available for grouping |
| `fallback_policies` | `Vec<String>` | Supported fallback policy names |
| `strictness_modes` | `Vec<String>` | Supported strictness mode names |
| `transform_operations` | `Vec<String>` | Supported transform operation names |
| `evict_operations` | `Vec<String>` | Supported eviction operation names |
| `reflex_actions` | `Vec<String>` | Reflex actions (`ignore`, `recall`, `find`, `persist`, `explain`, `aggregate`) |
| `decision_types` | `Vec<String>` | System 1 question types (`choice`, `score`, `noul`) |

### Diagnostics keys

| Key | Value |
|---|---|
| `provider` | `stasis-memory-schema` |
| `status` | `success` or `failure` |
| `schema_version` | Schema version string |
| `transform_operations` | List of supported operations |
| `evict_operations` | List of supported eviction modes |
| `reflex_actions` | Reflex action names |
| `decision_types` | System 1 decision types |

---

## Operation 8: Evict

**Job type:** `workflow.stasis.memory.evict`  
**Port:** `MemoryOperations`

Deletes memory nodes with reference safety and optional session purge. Defaults to `dry_run: true`.

### Modes: `MemoryEvictMode`

| Mode | Description |
|---|---|
| `BySyncKeys` (default) | Delete by sync key within scope |
| `ByNodeIds` | Delete by node id within scope |
| `ByFilter` | Delete nodes matching filter predicates |
| `PurgeSession` | Bulk delete all nodes in scoped sessions |

### Job payload highlights

| Field | Default | Description |
|---|---|---|
| `dryRun` | `true` | Preview deletes (`deleted` counts would-delete rows) |
| `force` | `false` | Bypass inbound parent/semantic reference blocking |
| `includeCalibration` | `false` | Also remove calibration rows on session purge |
| `includeCheckpoints` | `false` | Also remove sync checkpoints on session purge |

---

## Operation 9: Graph

**Job type:** `workflow.stasis.memory.graph`  
**Port:** `MemoryContextReader`

Materializes session topology, lineage, and semantic link edges for observability and tooling.

### Request highlights

| Field | Default | Description |
|---|---|---|
| `includeLineage` | `true` | Include parent/child lineage edges |
| `includeSemantic` | `true` | Include semantic link edges |
| `includeSessionTopology` | `true` | Include session-level topology |
| `limit` | `200` | Maximum edges/nodes returned |

---

## Semantic tags at store time

Embed tags in STTP provenance when storing context:

```text
prime: { ..., semantic_tags: ["grammar", "parser"], ... }
```

Or attach typed links at provenance level:

```text
semantic_links: [{ rel: "related_to", target: "concept:grammar-update", confidence: 0.88 }]
```

Stasis `.with_locus_memory()` syncs the semantic tag index on ingest. Use `has_tag`, `tags_contains`, or `indexed_tags` filters on find/recall; set `gamma > 0` on recall after running `embed_tag_backfill`.

---

## Operation 10: Reflex

**Job type:** `workflow.stasis.memory.reflex`  
**Port:** `MemoryOperations`

Turns one stimulus into a bus envelope. The handler does not recall, find, persist, or explain. Runnable hints are present only when `kind` is `dispatch`. The host publishes `topic` (`locus.memory.recall`, `locus.memory.persist`, `locus.memory.escalate`, and the other `locus.memory.*` names) on its own bus.

The default decider is the offline heuristic. Pass `system1Response` (a Laya / sys1 / Jev `POST /v1/systemone` body) to apply a forward pass the host already ran. On the `locus-http` feature (included in `full`), `system1Endpoint` posts the same catalog to that server. A supplied `system1Response` wins over the endpoint.

### Job payload highlights

| Field | Default | Description |
|---|---|---|
| `text` | required | Stimulus text. Blank text returns `kind=ignore`, `gate=blank_stimulus` |
| `role` | omitted | Optional speaker role copied onto a persist hint |
| `policy` | locus defaults | `minChoiceConfidence` 0.55, `minSalience` 0.34, `readFloor` / `writeFloor` 0.45, `escalateAt` 0.70, `pageLimit` 8 |
| `system1Endpoint` | omitted | Laya-compatible base URL. Requires `locus-http` |
| `system1Response` | omitted | Finished `/v1/systemone` body. The decider is not called |

### Response highlights

| Field | Description |
|---|---|
| `kind` | `dispatch`, `ignore`, or `escalate` |
| `action` | Chosen memory action |
| `topic` | Stable bus topic for the host |
| `gate` | Why the gate accepted, dropped, or held the choice |
| `recall` / `find` / `aggregate` / `persist` | Runnable hints when the gate dispatches |

---

## Non-Goals

- Memory operations do not perform agent execution. They are maintenance and retrieval workflows, not orchestration patterns.
- `MemoryContextReader` and `MemoryContextWriter` are separate interfaces from `MemoryOperations` by design — readers/writers can be wired without enabling bulk operation handlers.
- Embedding migration and sync coordination remain Locus-core capabilities; Stasis does not expose dedicated workflow handlers for them yet. Use custom `MemoryOperations` implementations or call Locus services directly in application code if needed.

## Locus dependency versions

Stasis pins Locus crates to prevent resolution drift:

- `locus-core-rs = 0.5.3`
- `locus-sdk = 0.5.1`
- `locus-surreal-adapter = 0.2.0` (`locus-persist`)
- `locus-sqlite-adapter = 0.1.0`
- memory schema `locus-sdk.memory.v4`

`.with_locus_memory()` stores nodes on the runtime backend. In-memory stays in memory. SQLite writes migration v4. Surreal writes the database the runtime already opened. Explicit `.with_memory_context_reader(...)`, `.with_memory_context_writer(...)`, or `.with_memory_operations(...)` replace that bootstrap. `locus-persist` remains the path for a Surreal endpoint that is not the runtime database. Persistent browser storage is `surrealkv://<name>` (origin private file system). `indxdb://<name>` still opens that engine.
