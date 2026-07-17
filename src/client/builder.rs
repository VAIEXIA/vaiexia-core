use crate::auth::Credentials;
use crate::client::Client;
use crate::transport::{Connection, Requester, Subscriber};
use std::sync::Arc;

pub struct ClientBuilder {
    credentials: Option<Arc<dyn Credentials>>,
}

impl ClientBuilder {
    pub fn new() -> Self {
        Self { credentials: None }
    }
    pub fn credentials<C: Credentials + 'static>(mut self, c: C) -> Self {
        self.credentials = Some(Arc::new(c));
        self
    }
    /// Inject the transport (DIP): any type that is Requester + Subscriber + Connection.
    pub fn connect<T: Requester + Subscriber + Connection + 'static>(self, transport: T) -> Client {
        Client {
            transport: Arc::new(transport),
            credentials: self.credentials,
        }
    }
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}
