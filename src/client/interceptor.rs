//! Interceptor chain for `Client::call_with`.
//!
//! Each interceptor wraps the request/response cycle; it may short-circuit,
//! add headers/capabilities, log, retry, etc.

use crate::error::Result;
use crate::protocol::{Request, Response};
use crate::transport::Requester;
use crate::transport::{MaybeSend, MaybeSync};
use std::sync::Arc;

// ── Interceptor trait ────────────────────────────────────────────────────────

/// An interceptor can observe or short-circuit a request/response pair.
///
/// Implement `around`, call `next.call(req)` to continue the chain, or
/// return a `Response` (or error) directly to short-circuit.
///
/// The `cfg_attr` mirrors the transport trait pattern so wasm builds compile
/// without `Send` requirements.
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait Interceptor: MaybeSend + MaybeSync {
    async fn around(&self, req: Request, next: Next<'_>) -> Result<Response>;
}

// ── Next ─────────────────────────────────────────────────────────────────────

/// The continuation passed to an interceptor's `around` method.
/// Calling `next.call(req)` invokes the rest of the chain (and ultimately
/// the transport).
pub struct Next<'a> {
    pub(crate) interceptors: &'a [Arc<dyn Interceptor>],
    pub(crate) index: usize,
    pub(crate) transport: &'a dyn Requester,
}

impl<'a> Next<'a> {
    pub async fn call(self, req: Request) -> Result<Response> {
        if self.index < self.interceptors.len() {
            let current = &self.interceptors[self.index];
            let next = Next {
                interceptors: self.interceptors,
                index: self.index + 1,
                transport: self.transport,
            };
            current.around(req, next).await
        } else {
            self.transport.request(req).await
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Method, Outcome, RequestId, Response};
    use crate::transport::mock::MockTransport;
    use crate::version::ProtoVersion;

    struct ShortCircuit;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl Interceptor for ShortCircuit {
        async fn around(&self, req: Request, _next: Next<'_>) -> Result<Response> {
            // Short-circuit: never calls transport.
            Ok(Response {
                id: req.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!("intercepted")),
                diagnostics: vec![],
            })
        }
    }

    struct PassThrough;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl Interceptor for PassThrough {
        async fn around(&self, req: Request, next: Next<'_>) -> Result<Response> {
            next.call(req).await
        }
    }

    #[tokio::test]
    async fn short_circuit_interceptor_skips_transport() {
        let mock = MockTransport::new();
        // No handler set — if transport is hit it returns an error.
        let interceptors: Vec<Arc<dyn Interceptor>> = vec![Arc::new(ShortCircuit)];
        let next = Next {
            interceptors: &interceptors,
            index: 0,
            transport: &mock,
        };
        let req = crate::protocol::Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("test.method").unwrap(),
            params: serde_json::Value::Null,
            capability: None,
        };
        let resp = next.call(req).await.unwrap();
        assert!(matches!(resp.outcome, Outcome::Ok(v) if v == serde_json::json!("intercepted")));
    }

    #[tokio::test]
    async fn passthrough_interceptor_reaches_transport() {
        let mock = MockTransport::new();
        mock.on_request(|r| {
            Ok(Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!("from_transport")),
                diagnostics: vec![],
            })
        });
        let interceptors: Vec<Arc<dyn Interceptor>> = vec![Arc::new(PassThrough)];
        let next = Next {
            interceptors: &interceptors,
            index: 0,
            transport: &mock,
        };
        let req = crate::protocol::Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("test.method").unwrap(),
            params: serde_json::Value::Null,
            capability: None,
        };
        let resp = next.call(req).await.unwrap();
        assert!(matches!(resp.outcome, Outcome::Ok(v) if v == serde_json::json!("from_transport")));
    }
}
