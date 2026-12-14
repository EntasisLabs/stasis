use std::future::Future;
use std::pin::Pin;

#[cfg(not(target_arch = "wasm32"))]
pub type AllocFuture<'a> =
    Pin<Box<dyn Future<Output = crate::domain::errors::Result<String>> + Send + 'a>>;

#[cfg(target_arch = "wasm32")]
pub type AllocFuture<'a> =
    Pin<Box<dyn Future<Output = crate::domain::errors::Result<String>> + 'a>>;

pub trait IdGenerator: Send + Sync {
    fn next_id(&self, prefix: &str) -> String;
    /// Durable allocators must surface storage errors, never reuse a fallback ID.
    fn try_next_id(&self, prefix: &str) -> crate::domain::errors::Result<String> {
        Ok(self.next_id(prefix))
    }

    /// Async allocation. SurrealDB overrides this. The default calls [`Self::try_next_id`].
    fn allocate<'a>(&'a self, prefix: &'a str) -> AllocFuture<'a> {
        Box::pin(async move { self.try_next_id(prefix) })
    }
}
