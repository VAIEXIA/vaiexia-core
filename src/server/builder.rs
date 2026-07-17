use crate::auth::Verifier;
use crate::protocol::Method;
use crate::server::registry::{HandlerResult, Registry};
use crate::server::Service;
use std::future::Future;
use std::sync::Arc;

pub struct ServiceBuilder {
    registry: Registry,
    verifier: Option<Arc<dyn Verifier>>,
}

impl ServiceBuilder {
    pub fn new() -> Self {
        Self { registry: Registry::default(), verifier: None }
    }
    pub fn verifier<V: Verifier + 'static>(mut self, v: V) -> Self {
        self.verifier = Some(Arc::new(v));
        self
    }
    pub fn method<F, Fut>(mut self, method: Method, f: F) -> Self
    where
        F: Fn(serde_json::Value, crate::auth::Subject) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.registry.insert(method, f);
        self
    }
    pub fn build(self) -> Service {
        Service {
            registry: self.registry,
            verifier: self.verifier.expect("Service requires a verifier"),
        }
    }
}

impl Default for ServiceBuilder {
    fn default() -> Self {
        Self::new()
    }
}
