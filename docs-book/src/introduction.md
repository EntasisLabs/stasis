# Introduction

## Document Metadata

- Document Type: Book Overview
- Audience: Engineer, Architect, Operator
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against: Stasis 0.18.0

Stasis is a durable job runtime for Rust. Jobs are plain structs. State lives in memory, SQLite, SurrealDB, or a Cloudflare Durable Object. LLM and agent work is one kind of job, behind the `ai` feature.

If you are new to Stasis, start with the [Quickstart](./getting-started.md). It compiles with the default features, which are empty.

This book covers:

1. How to define, schedule, wait, and receive jobs.
2. How the worker and the stores behave.
3. How to run the dashboard, `stasisd`, and a cluster.
4. How Grapheme, Locus, and WebAssembly plug in.
5. Feature flags, the changelog, and the ADRs.

## How to Read This Book

1. [Quickstart](./getting-started.md) and [Core concepts](./core-concepts.md).
2. The guides for jobs, scheduling, continuations, waits, steps, receive, and workers.
3. [Feature flags](./feature-flags.md) before enabling SQLite, SurrealDB, the dashboard, or AI.
4. [Architecture overview](./architecture-overview.md) and the ADRs when you need the rationale.

## Scope

This book documents the 0.18.0 runtime. Reference pages marked **Stable** are verified against that tree. SurrealDB is one store among several. The default build does not link it.
