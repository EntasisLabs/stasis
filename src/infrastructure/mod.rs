//! Adapters behind the outbound ports: stores, HTTP, RabbitMQ, and LLM clients.
pub mod agent;
pub mod llm;
pub mod memory;
pub mod persistence;
pub mod runtime;
pub mod sqlite;
pub mod telemetry;
