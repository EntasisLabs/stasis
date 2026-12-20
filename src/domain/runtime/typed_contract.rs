use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::runtime::job::BackoffPolicy;
use crate::domain::runtime::placement::PlacementConstraints;

/// Durable defaults for a typed job. Call-site builders override individual fields.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobDeclaration {
    pub queue: String,
    pub priority: i32,
    pub retry: RetryPolicy,
    pub placement: PlacementConstraints,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub timeout: Option<Duration>,
}

impl JobDeclaration {
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    pub fn placement(mut self, placement: PlacementConstraints) -> Self {
        self.placement = placement;
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

impl Default for JobDeclaration {
    fn default() -> Self {
        Self {
            queue: "default".into(),
            priority: 100,
            retry: RetryPolicy::default(),
            placement: PlacementConstraints::default(),
            description: None,
            timeout: None,
        }
    }
}

/// Portable metadata describing a registered typed job contract.
///
/// A `JobContract` describes the contract independently of whether any worker or
/// local consumer is registered in the current runtime.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobContract {
    pub name: String,
    pub version: u32,
    pub description: Option<String>,
    pub input_schema: Option<Value>,
    pub output_schema: Option<Value>,
    pub queue: String,
    pub priority: i32,
    pub retry: RetryPolicy,
    pub timeout: Option<Duration>,
    pub placement: PlacementConstraints,
}

impl JobContract {
    /// Builds a portable contract definition for a [`StasisJob`] type.
    pub fn from_job<T: StasisJob>() -> Self {
        let declaration = T::declaration();
        let description = declaration
            .description
            .clone()
            .or_else(|| T::description().map(str::to_string));
        Self {
            name: T::NAME.to_string(),
            version: T::VERSION,
            description,
            input_schema: T::input_schema(),
            output_schema: T::output_schema(),
            queue: declaration.queue,
            priority: declaration.priority,
            retry: declaration.retry,
            timeout: declaration.timeout,
            placement: declaration.placement,
        }
    }

    /// Attaches an explicit input JSON Schema to this contract definition.
    pub fn with_input_schema(mut self, schema: Value) -> Self {
        self.input_schema = Some(schema);
        self
    }

    /// Attaches an explicit output JSON Schema to this contract definition.
    pub fn with_output_schema(mut self, schema: Value) -> Self {
        self.output_schema = Some(schema);
        self
    }

    /// Attaches a human-readable description to this contract definition.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Reconciles an existing registered contract with an incoming registration under the
    /// same `(name, version)`.
    ///
    /// - Contract identity (`name`, `version`) and execution semantics (`queue`, `priority`,
    ///   `retry`, `timeout`, `placement`) must match strictly.
    /// - Optional schema and descriptive metadata (`input_schema`, `output_schema`,
    ///   `description`) compose deterministically: absent metadata is enriched by present
    ///   metadata, present metadata is preserved when the incoming registration omits it,
    ///   identical values are accepted, and conflicting values fail with
    ///   [`crate::domain::errors::StasisError::ContractConflict`].
    pub fn reconcile(&self, incoming: &JobContract) -> crate::domain::errors::Result<JobContract> {
        use crate::domain::errors::StasisError;

        let conflict = |field: &str| {
            StasisError::ContractConflict(format!(
                "incompatible job contract for '{}' version {}: conflicting {field}",
                self.name, self.version
            ))
        };

        if self.name != incoming.name || self.version != incoming.version {
            return Err(StasisError::ContractConflict(format!(
                "job contract identity mismatch: '{}' v{} vs '{}' v{}",
                self.name, self.version, incoming.name, incoming.version
            )));
        }
        if self.queue != incoming.queue {
            return Err(conflict("queue"));
        }
        if self.priority != incoming.priority {
            return Err(conflict("priority"));
        }
        if self.retry != incoming.retry {
            return Err(conflict("retry policy"));
        }
        if self.timeout != incoming.timeout {
            return Err(conflict("timeout"));
        }
        if self.placement != incoming.placement {
            return Err(conflict("placement constraints"));
        }

        let description = reconcile_optional(
            &self.description,
            &incoming.description,
            || conflict("description"),
        )?;
        let input_schema = reconcile_optional(
            &self.input_schema,
            &incoming.input_schema,
            || conflict("input_schema"),
        )?;
        let output_schema = reconcile_optional(
            &self.output_schema,
            &incoming.output_schema,
            || conflict("output_schema"),
        )?;

        Ok(JobContract {
            name: self.name.clone(),
            version: self.version,
            description,
            input_schema,
            output_schema,
            queue: self.queue.clone(),
            priority: self.priority,
            retry: self.retry.clone(),
            timeout: self.timeout,
            placement: self.placement.clone(),
        })
    }
}

fn reconcile_optional<T: Clone + PartialEq>(
    existing: &Option<T>,
    incoming: &Option<T>,
    on_conflict: impl FnOnce() -> crate::domain::errors::StasisError,
) -> crate::domain::errors::Result<Option<T>> {
    match (existing, incoming) {
        (None, None) => Ok(None),
        (None, Some(value)) | (Some(value), None) => Ok(Some(value.clone())),
        (Some(left), Some(right)) if left == right => Ok(Some(left.clone())),
        (Some(_), Some(_)) => Err(on_conflict()),
    }
}

/// Portable contract definition paired with local runtime consumer availability.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RegisteredJobContract {
    pub contract: JobContract,
    /// True only when an executable consumer for `(contract.name, contract.version)`
    /// is registered in this runtime process.
    pub has_local_consumer: bool,
}

/// Typed durable job payload. `NAME` is the runtime `job_type`.
pub trait StasisJob: Serialize + DeserializeOwned + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u32;
    type Output: Serialize + DeserializeOwned + Send;

    /// Queue, retry, priority, timeout, and placement used when a caller does not override them.
    fn declaration() -> JobDeclaration {
        JobDeclaration::default()
    }

    /// Optional human-readable description of this job contract.
    fn description() -> Option<&'static str> {
        None
    }

    /// Optional JSON Schema for this job's input payload.
    fn input_schema() -> Option<Value> {
        None
    }

    /// Optional JSON Schema for this job's typed output.
    fn output_schema() -> Option<Value> {
        None
    }

    /// Portable contract definition derived from this job type.
    fn contract() -> JobContract {
        JobContract::from_job::<Self>()
    }
}

/// Typed durable signal/event used with [`crate::application::runtime::job_context::JobContext::wait_for`].
pub trait StasisEvent: Serialize + DeserializeOwned + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u32;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff: BackoffPolicy,
}

impl RetryPolicy {
    pub fn exponential(max_attempts: u32) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            backoff: BackoffPolicy::default(),
        }
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::exponential(3)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TypedJobEnvelope<T> {
    pub version: u32,
    pub payload: T,
}

/// Extracts the contract version from a serialized [`TypedJobEnvelope`], if present.
pub fn extract_typed_envelope_version(payload_ref: &str) -> Option<u32> {
    let value: Value = serde_json::from_str(payload_ref).ok()?;
    let obj = value.as_object()?;
    if !obj.contains_key("payload") {
        return None;
    }
    let version = obj.get("version")?.as_u64()?;
    u32::try_from(version).ok()
}
