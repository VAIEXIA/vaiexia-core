use crate::auth::Subject;
use crate::diagnostic::Diagnostic;
use crate::protocol::Method;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// A method handler: `(params, subject) -> Result<value, Diagnostic>`.
pub type HandlerResult = std::result::Result<serde_json::Value, Diagnostic>;
pub type BoxFuture = Pin<Box<dyn Future<Output = HandlerResult> + Send>>;
pub type Handler = Arc<dyn Fn(serde_json::Value, Subject) -> BoxFuture + Send + Sync>;

#[derive(Default)]
pub struct Registry {
    handlers: HashMap<Method, Handler>,
}

impl Registry {
    pub fn insert<F, Fut>(&mut self, method: Method, f: F)
    where
        F: Fn(serde_json::Value, Subject) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.handlers.insert(method, Arc::new(move |p, s| Box::pin(f(p, s))));
    }
    pub fn get(&self, method: &Method) -> Option<Handler> {
        self.handlers.get(method).cloned()
    }
}
