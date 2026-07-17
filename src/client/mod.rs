mod builder;
pub use builder::ClientBuilder;

use crate::auth::Credentials;
use crate::error::Result;
use crate::protocol::{Method, Request, RequestId, Response, Topic};
use crate::transport::{Connection, ConnectionState, EventStream, Requester, Subscriber};
use crate::version::ProtoVersion;
use std::sync::Arc;

/// Object-safe bundle of the three transport traits for storage behind `Arc<dyn>`.
pub trait ClientTransport: Requester + Subscriber + Connection {}
impl<T: Requester + Subscriber + Connection> ClientTransport for T {}

/// A thin client over an injected transport. Attaches credentials, correlates
/// requests, and surfaces diagnostics to the caller.
pub struct Client {
    pub(crate) transport: Arc<dyn ClientTransport>,
    pub(crate) credentials: Option<Arc<dyn Credentials>>,
}

impl Client {
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    /// Send a unary request. Returns the full `Response` (including diagnostics).
    pub async fn call(&self, method: Method, params: serde_json::Value) -> Result<Response> {
        let capability = match &self.credentials {
            Some(c) => Some(c.capability().await?),
            None => None,
        };
        let req = Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method,
            params,
            capability,
        };
        self.transport.request(req).await
    }

    /// Subscribe to a server topic.
    pub async fn subscribe(&self, topic: &Topic) -> Result<EventStream> {
        self.transport.subscribe(topic).await
    }

    /// The transport's live connection state.
    pub fn state(&self) -> ConnectionState {
        self.transport.state()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Capability, StaticCredentials};
    use crate::protocol::{Method, Outcome, Response};
    use crate::transport::mock::MockTransport;
    use crate::version::ProtoVersion;

    #[tokio::test]
    async fn call_attaches_capability_and_returns_response() {
        let mock = MockTransport::new();
        mock.on_request(|r| {
            assert!(r.capability.is_some(), "capability must be attached");
            Ok(Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!("ok")),
                diagnostics: vec![],
            })
        });
        let client = Client::builder()
            .credentials(StaticCredentials(Capability::new("tok")))
            .connect(mock);
        let resp = client.call(Method::new("server.ping").unwrap(), serde_json::Value::Null).await.unwrap();
        assert!(matches!(resp.outcome, Outcome::Ok(_)));
    }
}
