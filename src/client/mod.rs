mod builder;
pub use builder::ClientBuilder;

use crate::auth::Credentials;
use crate::error::{CoreError, Result};
use crate::protocol::{Method, Outcome, Request, RequestId, Response, Topic};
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

    /// Send a unary request and deserialize the `Ok` payload into `R`.
    ///
    /// - `params` is any serializable value (use `serde_json::Value::Null` for none).
    /// - If the server returns `Outcome::Err`, propagates `CoreError::Remote`.
    /// - If serialization or deserialization fails, propagates `CoreError::Serialize`.
    pub async fn call_value<R: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        params: impl serde::Serialize,
    ) -> Result<R> {
        let params = serde_json::to_value(params)
            .map_err(|e| CoreError::Serialize(e.to_string()))?;
        let resp = self.call(method, params).await?;
        match resp.outcome {
            Outcome::Err(d) => Err(CoreError::Remote(d)),
            Outcome::Ok(v) => {
                serde_json::from_value::<R>(v).map_err(|e| CoreError::Serialize(e.to_string()))
            }
        }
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
    use crate::diagnostic::{codes, Diagnostic};
    use crate::error::CoreError;
    use crate::protocol::{Method, Outcome, Response};
    use crate::transport::mock::MockTransport;
    use crate::version::ProtoVersion;
    use serde::{Deserialize, Serialize};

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

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Pong { status: String }

    #[tokio::test]
    async fn call_value_deserializes_ok_payload() {
        let mock = MockTransport::new();
        mock.on_request(|r| {
            Ok(Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!({"status": "pong"})),
                diagnostics: vec![],
            })
        });
        let client = Client::builder().connect(mock);
        let pong: Pong = client
            .call_value(Method::new("server.ping").unwrap(), serde_json::Value::Null)
            .await
            .unwrap();
        assert_eq!(pong.status, "pong");
    }

    #[tokio::test]
    async fn call_value_maps_err_outcome_to_remote_error() {
        let mock = MockTransport::new();
        mock.on_request(|r| {
            Ok(Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Err(Diagnostic::error(codes::METHOD_NOT_FOUND, "gone")),
                diagnostics: vec![],
            })
        });
        let client = Client::builder().connect(mock);
        let err = client
            .call_value::<Pong>(Method::new("server.ping").unwrap(), serde_json::Value::Null)
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Remote(_)));
    }
}
