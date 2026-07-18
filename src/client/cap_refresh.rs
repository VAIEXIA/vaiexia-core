//! Capability-refresh interceptor.
//!
//! `RefreshOnUnauthorized` watches for `UNAUTHENTICATED` responses, fetches a
//! fresh capability via a pluggable `CapabilitySource`, and retries the request
//! once with the new capability attached.

use crate::auth::Capability;
use crate::client::interceptor::{Interceptor, Next};
use crate::diagnostic::codes;
use crate::error::Result;
use crate::protocol::{Outcome, Request, Response};
use crate::transport::{MaybeSend, MaybeSync};
use std::sync::Arc;

// ── CapabilitySource trait ────────────────────────────────────────────────────

/// Produces a fresh [`Capability`] on demand (e.g. re-mints a JWT).
///
/// The `cfg_attr` mirrors the transport trait pattern so the trait is object-safe
/// on both native (`Send`) and wasm (`!Send`).
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait CapabilitySource: MaybeSend + MaybeSync {
    async fn fresh(&self) -> Result<Capability>;
}

// ── RefreshOnUnauthorized interceptor ─────────────────────────────────────────

/// An interceptor that retries a request ONCE after fetching a fresh capability
/// when the server returns `UNAUTHENTICATED`.
pub struct RefreshOnUnauthorized {
    source: Arc<dyn CapabilitySource>,
}

impl RefreshOnUnauthorized {
    pub fn new(source: Arc<dyn CapabilitySource>) -> Self {
        Self { source }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl Interceptor for RefreshOnUnauthorized {
    async fn around(&self, req: Request, next: Next<'_>) -> Result<Response> {
        // Clone the interceptors/transport slice from `next` so we can call
        // the chain again on retry. We do this by manually cloning the request
        // and calling `next` once, then – if needed – rebuilding a new call.
        //
        // NOTE: `Next` is not Clone (it holds a reference slice + &dyn Requester).
        // We need to call the rest-of-chain both on the initial attempt and on
        // the retry, but `Next` is consumed by `call`. The practical approach:
        // issue the first call, inspect the result, and if it was UNAUTHENTICATED
        // issue a second call via the transport directly (since this interceptor
        // sits outermost, the inner interceptors are still in the slice — we
        // advance the chain manually for the retry).
        //
        // To avoid the borrow issue we split into: first call uses `next.call(req)`,
        // then for retry we construct a new Next at the same index (this interceptor
        // is index 0, so the retry continues from index 1 of the same slice).
        let interceptors = next.interceptors;
        let index = next.index;
        let transport = next.transport;

        // First attempt.
        let first_next = Next { interceptors, index, transport };
        let resp = first_next.call(req.clone()).await?;

        // Check for UNAUTHENTICATED outcome.
        let is_unauth = matches!(
            &resp.outcome,
            Outcome::Err(d) if d.code == codes::UNAUTHENTICATED
        );
        if !is_unauth {
            return Ok(resp);
        }

        // Refresh the capability and retry once.
        let fresh_cap = self.source.fresh().await?;
        let mut retry_req = req;
        retry_req.capability = Some(fresh_cap);

        let retry_next = Next { interceptors, index, transport };
        retry_next.call(retry_req).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostic::{codes, Diagnostic};
    use crate::error::CoreError;
    use crate::protocol::{Method, Outcome, RequestId, Response};
    use crate::transport::mock::MockTransport;
    use crate::version::ProtoVersion;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// A CapabilitySource that returns a fixed token, counting how many times it's called.
    struct MockSource {
        token: String,
        calls: AtomicU32,
    }

    impl MockSource {
        fn new(token: &str) -> Arc<Self> {
            Arc::new(Self {
                token: token.to_owned(),
                calls: AtomicU32::new(0),
            })
        }
    }

    #[async_trait::async_trait]
    impl CapabilitySource for MockSource {
        async fn fresh(&self) -> Result<Capability> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(Capability::new(self.token.clone()))
        }
    }

    #[tokio::test]
    async fn first_call_succeeds_no_refresh() {
        let mock = MockTransport::new();
        mock.on_request(|r| {
            Ok(Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!("ok")),
                diagnostics: vec![],
            })
        });
        let source = MockSource::new("tok");
        let interceptors: Vec<Arc<dyn Interceptor>> =
            vec![Arc::new(RefreshOnUnauthorized::new(source.clone()))];
        let req = crate::protocol::Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("server.ping").unwrap(),
            params: serde_json::Value::Null,
            capability: None,
        };
        let next = Next { interceptors: &interceptors, index: 0, transport: &mock };
        let resp = next.call(req).await.unwrap();
        assert!(matches!(resp.outcome, Outcome::Ok(_)));
        assert_eq!(source.calls.load(Ordering::Relaxed), 0, "should not have refreshed");
    }

    #[tokio::test]
    async fn unauthenticated_triggers_refresh_and_retry() {
        // First call: UNAUTHENTICATED. Second call: ok.
        let mock = MockTransport::new();
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();
        mock.on_request(move |r| {
            let n = cc.fetch_add(1, Ordering::Relaxed);
            if n == 0 {
                Ok(Response {
                    id: r.id.clone(),
                    server_version: ProtoVersion::CURRENT,
                    outcome: Outcome::Err(Diagnostic::error(codes::UNAUTHENTICATED, "stale token")),
                    diagnostics: vec![],
                })
            } else {
                Ok(Response {
                    id: r.id.clone(),
                    server_version: ProtoVersion::CURRENT,
                    outcome: Outcome::Ok(serde_json::json!("ok after refresh")),
                    diagnostics: vec![],
                })
            }
        });
        let source = MockSource::new("fresh-tok");
        let interceptors: Vec<Arc<dyn Interceptor>> =
            vec![Arc::new(RefreshOnUnauthorized::new(source.clone()))];
        let req = crate::protocol::Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("server.ping").unwrap(),
            params: serde_json::Value::Null,
            capability: None,
        };
        let next = Next { interceptors: &interceptors, index: 0, transport: &mock };
        let resp = next.call(req).await.unwrap();
        assert!(
            matches!(resp.outcome, Outcome::Ok(ref v) if *v == serde_json::json!("ok after refresh")),
            "expected ok after refresh, got {:?}", resp.outcome
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 1, "should have refreshed once");
        assert_eq!(call_count.load(Ordering::Relaxed), 2, "transport should have been called twice");
    }

    #[tokio::test]
    async fn unauthenticated_twice_returns_last_response() {
        // Both calls return UNAUTHENTICATED — should return the second error, not retry again.
        let mock = MockTransport::new();
        mock.on_request(|r| {
            Ok(Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Err(Diagnostic::error(codes::UNAUTHENTICATED, "still stale")),
                diagnostics: vec![],
            })
        });
        let source = MockSource::new("fresh-tok");
        let interceptors: Vec<Arc<dyn Interceptor>> =
            vec![Arc::new(RefreshOnUnauthorized::new(source.clone()))];
        let req = crate::protocol::Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("server.ping").unwrap(),
            params: serde_json::Value::Null,
            capability: None,
        };
        let next = Next { interceptors: &interceptors, index: 0, transport: &mock };
        let resp = next.call(req).await.unwrap();
        // Should return the second UNAUTHENTICATED (not loop).
        assert!(matches!(resp.outcome, Outcome::Err(_)), "expected error outcome");
        assert_eq!(source.calls.load(Ordering::Relaxed), 1, "should have refreshed once only");
    }

    #[tokio::test]
    async fn capability_refresh_via_client_builder() {
        use crate::client::{Client, interceptor::Interceptor};
        use crate::transport::mock::MockTransport;

        let mock = MockTransport::new();
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();
        mock.on_request(move |r| {
            let n = cc.fetch_add(1, Ordering::Relaxed);
            if n == 0 {
                Ok(Response {
                    id: r.id.clone(),
                    server_version: ProtoVersion::CURRENT,
                    outcome: Outcome::Err(Diagnostic::error(codes::UNAUTHENTICATED, "stale")),
                    diagnostics: vec![],
                })
            } else {
                // Verify fresh capability was attached.
                assert_eq!(r.capability.as_ref().map(|c| c.reveal()), Some("fresh-tok"));
                Ok(Response {
                    id: r.id.clone(),
                    server_version: ProtoVersion::CURRENT,
                    outcome: Outcome::Ok(serde_json::json!("ok")),
                    diagnostics: vec![],
                })
            }
        });
        let source = MockSource::new("fresh-tok");
        let client = Client::builder()
            .interceptor(Arc::new(RefreshOnUnauthorized::new(source.clone())))
            .connect(mock);
        let resp = client
            .call(
                Method::new("server.ping").unwrap(),
                serde_json::Value::Null,
            )
            .await
            .unwrap();
        assert!(matches!(resp.outcome, Outcome::Ok(_)));
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(call_count.load(Ordering::Relaxed), 2);
    }
}
