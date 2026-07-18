use crate::auth::Credentials;
use crate::client::cap_refresh::{CapabilitySource, RefreshOnUnauthorized};
use crate::client::interceptor::Interceptor;
use crate::client::metrics::MetricsSink;
use crate::client::Client;
use crate::transport::{Connection, Requester, Subscriber};
use std::sync::Arc;

pub struct ClientBuilder {
    credentials: Option<Arc<dyn Credentials>>,
    interceptors: Vec<Arc<dyn Interceptor>>,
    metrics: Option<Arc<dyn MetricsSink>>,
}

impl ClientBuilder {
    pub fn new() -> Self {
        Self {
            credentials: None,
            interceptors: Vec::new(),
            metrics: None,
        }
    }

    pub fn credentials<C: Credentials + 'static>(mut self, c: C) -> Self {
        self.credentials = Some(Arc::new(c));
        self
    }

    /// Add an interceptor to the chain (outermost first — first added wraps outermost).
    pub fn interceptor<I: Interceptor + 'static>(mut self, i: Arc<I>) -> Self {
        self.interceptors.push(i);
        self
    }

    /// Attach a [`MetricsSink`] to observe request outcomes and connection events.
    pub fn metrics<M: MetricsSink + 'static>(mut self, m: Arc<M>) -> Self {
        self.metrics = Some(m);
        self
    }

    /// Install a [`CapabilitySource`] that automatically refreshes and retries
    /// on `UNAUTHENTICATED` responses. Adds a `RefreshOnUnauthorized` interceptor.
    pub fn capability_source<S: CapabilitySource + 'static>(mut self, s: Arc<S>) -> Self {
        self.interceptors.push(Arc::new(RefreshOnUnauthorized::new(s)));
        self
    }

    /// Inject the transport (DIP): any type that is Requester + Subscriber + Connection.
    pub fn connect<T: Requester + Subscriber + Connection + 'static>(self, transport: T) -> Client {
        Client {
            transport: Arc::new(transport),
            credentials: self.credentials,
            interceptors: self.interceptors,
            metrics: self.metrics,
        }
    }
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}
