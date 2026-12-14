//! Process-wide services handlers can resolve from [`JobContext`](super::job_context::JobContext).
//!
//! Values are stored by type. A second insert of the same type is an error.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use crate::domain::errors::{Result, StasisError};

/// Type-keyed service registry. Handlers resolve entries with [`JobContext::service`](super::job_context::JobContext::service).
#[derive(Clone, Default)]
pub struct ServiceMap {
    services: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl ServiceMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert<T>(&mut self, service: T) -> Result<()>
    where
        T: Send + Sync + 'static,
    {
        let id = TypeId::of::<T>();
        if self.services.contains_key(&id) {
            return Err(StasisError::PortFailure(format!(
                "service {} is already registered",
                std::any::type_name::<T>()
            )));
        }
        self.services.insert(id, Arc::new(service));
        Ok(())
    }

    pub fn get<T>(&self) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.services
            .get(&TypeId::of::<T>())
            .cloned()
            .and_then(|service| service.downcast::<T>().ok())
    }

    pub fn contains_id(&self, id: std::any::TypeId) -> bool {
        self.services.contains_key(&id)
    }

    pub fn require<T>(&self) -> Result<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.get::<T>().ok_or_else(|| {
            StasisError::PortFailure(format!(
                "service {} is not registered",
                std::any::type_name::<T>()
            ))
        })
    }
}

impl std::fmt::Debug for ServiceMap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceMap")
            .field("services", &self.services.len())
            .finish()
    }
}
