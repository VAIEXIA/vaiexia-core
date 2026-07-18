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

#[cfg(any(feature = "server-http", feature = "ws"))]
pub mod events {
    use tokio::sync::broadcast;

    pub type EventSource = broadcast::Sender<crate::protocol::Event>;

    #[derive(Default)]
    pub struct EventRegistry {
        sources: std::collections::HashMap<crate::protocol::Topic, EventSource>,
    }

    impl EventRegistry {
        pub fn source(&mut self, topic: crate::protocol::Topic) -> EventSource {
            self.sources.entry(topic).or_insert_with(|| broadcast::channel(256).0).clone()
        }
        pub fn get(&self, topic: &crate::protocol::Topic) -> Option<EventSource> {
            self.sources.get(topic).cloned()
        }
    }
}
