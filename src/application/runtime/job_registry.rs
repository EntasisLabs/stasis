//! Runtime-local job contract registry and read-only public discovery view.
//!
//! Contracts are keyed by `(name, version)`. Producer-only registration records a
//! portable [`JobContract`] without registering an executable consumer; consumer
//! registration validates or inserts the matching contract and marks local consumer
//! availability separately.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use schemars::JsonSchema;

use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::typed_contract::{JobContract, RegisteredJobContract, StasisJob};

#[derive(Clone, Debug)]
struct JobContractEntry {
    contract: JobContract,
    has_local_consumer: bool,
}

/// Authoritative runtime-local registry of known job contracts and local consumer presence.
#[derive(Clone, Default)]
pub struct JobContractRegistry {
    entries: Arc<RwLock<BTreeMap<(String, u32), JobContractEntry>>>,
}

impl JobContractRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a portable job contract without registering a local executable consumer.
    ///
    /// Compatible repeated registration enriches absent optional metadata (such as
    /// schemas or descriptions) while preserving existing metadata. An incompatible
    /// contract under the same `(name, version)` fails with [`StasisError::ContractConflict`]
    /// without mutating existing registry state.
    pub fn register_contract(&self, contract: JobContract) -> Result<()> {
        self.upsert_contract(contract, false)
    }

    /// Registers a typed job's contract without registering an executable consumer.
    pub fn register_typed<T: StasisJob>(&self) -> Result<()> {
        self.register_contract(T::contract())
    }

    /// Registers a typed job's contract, generating a complete root JSON Schema for the
    /// input type when [`StasisJob::input_schema`] did not already provide one.
    pub fn register_typed_with_schema<T: StasisJob + JsonSchema>(&self) -> Result<()> {
        let mut contract = T::contract();
        if contract.input_schema.is_none() {
            contract.input_schema =
                crate::application::orchestration::tools::json_schema_for::<T>();
        }
        self.register_contract(contract)
    }

    /// Registers (or reconciles) `contract` and marks local consumer availability.
    pub fn register_contract_with_consumer(&self, contract: JobContract) -> Result<()> {
        self.upsert_contract(contract, true)
    }

    fn upsert_contract(&self, contract: JobContract, mark_local_consumer: bool) -> Result<()> {
        if contract.name.trim().is_empty() {
            return Err(StasisError::ContractConflict(
                "job contract name must not be empty".into(),
            ));
        }
        let mut entries = self
            .entries
            .write()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        let key = (contract.name.clone(), contract.version);
        if let Some(existing) = entries.get_mut(&key) {
            let reconciled = existing.contract.reconcile(&contract)?;
            existing.contract = reconciled;
            if mark_local_consumer {
                existing.has_local_consumer = true;
            }
            return Ok(());
        }
        entries.insert(
            key,
            JobContractEntry {
                contract,
                has_local_consumer: mark_local_consumer,
            },
        );
        Ok(())
    }

    /// Returns a read-only discovery handle backed by this registry.
    pub fn view(&self) -> JobRegistryView {
        JobRegistryView {
            entries: self.entries.clone(),
        }
    }
}

/// Read-only public SDK view for discovering registered job contracts.
#[derive(Clone)]
pub struct JobRegistryView {
    entries: Arc<RwLock<BTreeMap<(String, u32), JobContractEntry>>>,
}

impl JobRegistryView {
    /// Lists all registered portable job contracts in deterministic `(name, version)` order.
    pub fn list(&self) -> Result<Vec<JobContract>> {
        let entries = self
            .entries
            .read()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        Ok(entries
            .values()
            .map(|entry| entry.contract.clone())
            .collect())
    }

    /// Lists all registered job contracts paired with local consumer availability.
    pub fn list_status(&self) -> Result<Vec<RegisteredJobContract>> {
        let entries = self
            .entries
            .read()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        Ok(entries
            .values()
            .map(|entry| RegisteredJobContract {
                contract: entry.contract.clone(),
                has_local_consumer: entry.has_local_consumer,
            })
            .collect())
    }

    /// Returns the portable contract definition for `(name, version)`, if registered.
    pub fn describe(&self, name: &str, version: u32) -> Result<Option<JobContract>> {
        let entries = self
            .entries
            .read()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        Ok(entries
            .get(&(name.to_string(), version))
            .map(|entry| entry.contract.clone()))
    }

    /// Returns the contract definition and local consumer status for `(name, version)`.
    pub fn describe_status(
        &self,
        name: &str,
        version: u32,
    ) -> Result<Option<RegisteredJobContract>> {
        let entries = self
            .entries
            .read()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        Ok(entries
            .get(&(name.to_string(), version))
            .map(|entry| RegisteredJobContract {
                contract: entry.contract.clone(),
                has_local_consumer: entry.has_local_consumer,
            }))
    }

    /// Returns all registered versions of `name` in ascending version order.
    pub fn versions(&self, name: &str) -> Result<Vec<JobContract>> {
        let entries = self
            .entries
            .read()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        Ok(entries
            .iter()
            .filter(|((entry_name, _), _)| entry_name == name)
            .map(|(_, entry)| entry.contract.clone())
            .collect())
    }

    /// Returns true if `(name, version)` has an executable consumer registered in this runtime.
    pub fn has_local_consumer(&self, name: &str, version: u32) -> Result<bool> {
        let entries = self
            .entries
            .read()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        Ok(entries
            .get(&(name.to_string(), version))
            .is_some_and(|entry| entry.has_local_consumer))
    }

    /// Returns true if a contract is registered for `(name, version)`.
    pub fn contains(&self, name: &str, version: u32) -> Result<bool> {
        let entries = self
            .entries
            .read()
            .map_err(|_| StasisError::PortFailure("job contract registry lock poisoned".into()))?;
        Ok(entries.contains_key(&(name.to_string(), version)))
    }
}
