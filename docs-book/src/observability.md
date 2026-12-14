# Observability

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer, SRE
- Stability: Evolving
- Last Verified: 2026-12-14
- Verified Against:
  - src/application/telemetry/mod.rs
  - docs-book/src/lineage-observability.md
  - docs-book/src/opentelemetry.md

Two layers record what a job did.

**Lineage** is in the store: attempts, outbox events, and thread ancestry. `InvestigateRuntimeLineage::execute` reads them. The dashboard job inspector shows the same rows. See [Lineage and observability](./lineage-observability.md).

**OpenTelemetry** is optional. The `otel` feature exports traces and metrics. Without it, `with_otel_from_env` returns an error that names the feature. See [OpenTelemetry](./opentelemetry.md).

Poison rejections are a third record, not a trace. `list_poison_records` and `GET /inspect/poison` show messages the receive path refused. See [Receiving messages](./receiving-messages.md).
