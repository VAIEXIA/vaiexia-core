mod builder;
pub mod cancel;
pub mod call_opts;
pub mod cap_refresh;
pub mod interceptor;
pub mod metrics;

pub use builder::ClientBuilder;
pub use cancel::CancellationToken;
pub use call_opts::CallOptions;
pub use cap_refresh::{CapabilitySource, RefreshOnUnauthorized};
pub use interceptor::Interceptor;
pub use metrics::MetricsSink;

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
    pub(crate) interceptors: Vec<Arc<dyn Interceptor>>,
    pub(crate) metrics: Option<Arc<dyn MetricsSink>>,
}

impl Client {
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    /// Send a unary request. Returns the full `Response` (including diagnostics).
    pub async fn call(&self, method: Method, params: serde_json::Value) -> Result<Response> {
        self.call_with(method, params, CallOptions::default()).await
    }

    /// Send a unary request with [`CallOptions`] (timeout + cancellation).
    ///
    /// - If `opts.cancel` is already cancelled → `CoreError::Cancelled`.
    /// - If `opts.timeout` elapses before the transport responds → `CoreError::Timeout`.
    pub async fn call_with(
        &self,
        method: Method,
        params: serde_json::Value,
        opts: CallOptions,
    ) -> Result<Response> {
        // Fast-path: already cancelled.
        if let Some(ref token) = opts.cancel {
            if token.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
        }

        let capability = match &self.credentials {
            Some(c) => Some(c.capability().await?),
            None => None,
        };
        let req = Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: method.clone(),
            params,
            capability,
        };

        // Measure latency for MetricsSink.
        // Native with tokio: use std::time::Instant. Wasm: use Duration::ZERO.
        #[cfg(not(target_arch = "wasm32"))]
        let start = std::time::Instant::now();

        let result = self.run_chain_timed(req, opts).await;

        // Report to MetricsSink if one is configured.
        if let Some(ref sink) = self.metrics {
            #[cfg(not(target_arch = "wasm32"))]
            let latency = start.elapsed();
            #[cfg(target_arch = "wasm32")]
            let latency = std::time::Duration::ZERO;
            sink.on_request(&method, result.is_ok(), latency);
        }

        result
    }

    async fn run_chain_timed(
        &self,
        req: Request,
        opts: CallOptions,
    ) -> Result<Response> {
        let cancel = opts.cancel.clone();
        let chain_fut = self.run_chain(req, cancel);

        // Native with tokio: use tokio::time::timeout.
        #[cfg(all(
            not(target_arch = "wasm32"),
            any(feature = "http", feature = "ws", feature = "server-http")
        ))]
        {
            if let Some(duration) = opts.timeout {
                return tokio::time::timeout(duration, chain_fut)
                    .await
                    .map_err(|_| CoreError::Timeout)?;
            }
        }
        // wasm: race with gloo_timers.
        #[cfg(target_arch = "wasm32")]
        {
            if let Some(duration) = opts.timeout {
                use futures::future::FutureExt;
                let timeout_fut = gloo_timers::future::TimeoutFuture::new(
                    duration.as_millis() as u32,
                );
                futures::select! {
                    res = chain_fut.fuse() => return res,
                    _ = timeout_fut.fuse() => return Err(CoreError::Timeout),
                }
            }
        }

        chain_fut.await
    }

    /// Run the interceptor chain (then fall through to transport).
    async fn run_chain(
        &self,
        req: Request,
        cancel: Option<CancellationToken>,
    ) -> Result<Response> {
        // Check cancel just before dispatching.
        if let Some(ref token) = cancel {
            if token.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
        }

        if self.interceptors.is_empty() {
            return self.transport.request(req).await;
        }

        let next = interceptor::Next {
            interceptors: &self.interceptors,
            index: 0,
            transport: &*self.transport,
        };
        next.call(req).await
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

    /// Subscribe and deserialize each event payload into `E`.
    ///
    /// Deserialization errors surface as `CoreError::Serialize` stream items
    /// rather than terminating the stream.
    pub async fn subscribe_typed<E: serde::de::DeserializeOwned + 'static>(
        &self,
        topic: &Topic,
    ) -> Result<crate::transport::TypedEventStream<E>> {
        use futures::StreamExt;
        let raw = self.subscribe(topic).await?;
        let typed = raw.map(|item| match item {
            Err(e) => Err(e),
            Ok(ev) => serde_json::from_value::<E>(ev.payload)
                .map_err(|e| CoreError::Serialize(e.to_string())),
        });
        Ok(Box::pin(typed))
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

    // ── CancellationToken + CallOptions tests ─────────────────────────────────

    #[tokio::test]
    async fn pre_cancelled_token_returns_cancelled_error() {
        let mock = MockTransport::new();
        // No handler — if transport is hit we'd get an error, but we shouldn't reach it.
        let client = Client::builder().connect(mock);
        let token = CancellationToken::new();
        token.cancel();
        let err = client
            .call_with(
                Method::new("server.ping").unwrap(),
                serde_json::Value::Null,
                CallOptions::new().with_cancel(token),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Cancelled), "expected Cancelled, got {err:?}");
    }

    // ── subscribe_typed tests ─────────────────────────────────────────────────

    #[derive(Debug, Deserialize, PartialEq)]
    struct PeerStatus { connected: bool }

    #[tokio::test]
    async fn subscribe_typed_deserializes_event_payload() {
        use crate::protocol::{Event, Seq};
        use futures::StreamExt;

        let mock = MockTransport::new();
        let topic = Topic::new("vpn.peer");
        mock.push_events(vec![
            Ok(Event {
                topic: topic.clone(),
                seq: Seq(1),
                payload: serde_json::json!({ "connected": true }),
            }),
            Ok(Event {
                topic: topic.clone(),
                seq: Seq(2),
                payload: serde_json::json!({ "connected": false }),
            }),
        ]);
        let client = Client::builder().connect(mock);
        let mut stream = client.subscribe_typed::<PeerStatus>(&topic).await.unwrap();

        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first, PeerStatus { connected: true });

        let second = stream.next().await.unwrap().unwrap();
        assert_eq!(second, PeerStatus { connected: false });
    }

    #[tokio::test]
    async fn subscribe_typed_bad_payload_yields_serialize_error() {
        use crate::protocol::{Event, Seq};
        use futures::StreamExt;

        let mock = MockTransport::new();
        let topic = Topic::new("vpn.peer");
        // Payload is wrong shape for PeerStatus (missing `connected` field actually
        // deserializes to false by default in serde, so send a totally wrong type).
        mock.push_events(vec![
            Ok(Event {
                topic: topic.clone(),
                seq: Seq(1),
                payload: serde_json::json!("not an object"),
            }),
        ]);
        let client = Client::builder().connect(mock);
        let mut stream = client.subscribe_typed::<PeerStatus>(&topic).await.unwrap();
        let item = stream.next().await.unwrap();
        assert!(
            matches!(item, Err(CoreError::Serialize(_))),
            "expected Serialize error for bad payload, got {item:?}"
        );
    }

    // ── MetricsSink tests ─────────────────────────────────────────────────────

    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    struct CountingSink {
        calls: AtomicU32,
        last_ok: AtomicBool,
    }

    impl CountingSink {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicU32::new(0),
                last_ok: AtomicBool::new(false),
            })
        }
    }

    impl metrics::MetricsSink for CountingSink {
        fn on_request(&self, _method: &Method, ok: bool, _latency: std::time::Duration) {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.last_ok.store(ok, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn metrics_sink_observes_successful_call() {
        let mock = MockTransport::new();
        mock.on_request(|r| {
            Ok(Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!("ok")),
                diagnostics: vec![],
            })
        });
        let sink = CountingSink::new();
        let client = Client::builder()
            .metrics(sink.clone())
            .connect(mock);
        client
            .call(Method::new("server.ping").unwrap(), serde_json::Value::Null)
            .await
            .unwrap();
        assert_eq!(sink.calls.load(Ordering::Relaxed), 1, "sink should have seen one call");
        assert!(sink.last_ok.load(Ordering::Relaxed), "call should have been marked ok");
    }

    #[tokio::test]
    async fn metrics_sink_observes_failed_call() {
        let mock = MockTransport::new();
        mock.fail_next(CoreError::Disconnected);
        let sink = CountingSink::new();
        let client = Client::builder()
            .metrics(sink.clone())
            .connect(mock);
        let _ = client
            .call(Method::new("server.ping").unwrap(), serde_json::Value::Null)
            .await;
        assert_eq!(sink.calls.load(Ordering::Relaxed), 1, "sink should have seen one call");
        assert!(!sink.last_ok.load(Ordering::Relaxed), "call should have been marked not-ok");
    }

    // ── Interceptor chain tests ───────────────────────────────────────────────

    struct ShortCircuitInterceptor;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl interceptor::Interceptor for ShortCircuitInterceptor {
        async fn around(
            &self,
            req: crate::protocol::Request,
            _next: interceptor::Next<'_>,
        ) -> Result<Response> {
            Ok(Response {
                id: req.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!("intercepted")),
                diagnostics: vec![],
            })
        }
    }

    #[tokio::test]
    async fn short_circuit_interceptor_bypasses_transport() {
        let mock = MockTransport::new();
        // No handler — hitting transport returns error; interceptor should prevent this.
        let client = Client::builder()
            .interceptor(Arc::new(ShortCircuitInterceptor))
            .connect(mock);
        let resp = client
            .call(
                Method::new("test.method").unwrap(),
                serde_json::Value::Null,
            )
            .await
            .unwrap();
        assert!(
            matches!(&resp.outcome, Outcome::Ok(v) if *v == serde_json::json!("intercepted")),
            "expected intercepted response"
        );
    }

    struct PassThroughInterceptor;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl interceptor::Interceptor for PassThroughInterceptor {
        async fn around(
            &self,
            req: crate::protocol::Request,
            next: interceptor::Next<'_>,
        ) -> Result<Response> {
            next.call(req).await
        }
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
        let client = Client::builder()
            .interceptor(Arc::new(PassThroughInterceptor))
            .connect(mock);
        let resp = client
            .call(
                Method::new("test.method").unwrap(),
                serde_json::Value::Null,
            )
            .await
            .unwrap();
        assert!(
            matches!(&resp.outcome, Outcome::Ok(v) if *v == serde_json::json!("from_transport")),
            "expected transport response through passthrough interceptor"
        );
    }

    // Timeout test only runs when tokio-enabled features are present (the timeout
    // implementation uses `tokio::time::timeout` which requires the tokio runtime).
    #[cfg(any(feature = "http", feature = "ws", feature = "server-http"))]
    #[tokio::test]
    async fn timeout_elapses_returns_timeout_error() {
        let mock2 = SlowMockTransport::new(std::time::Duration::from_millis(200));
        let client = Client::builder().connect(mock2);
        let err = client
            .call_with(
                Method::new("server.ping").unwrap(),
                serde_json::Value::Null,
                CallOptions::new().with_timeout(std::time::Duration::from_millis(20)),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Timeout), "expected Timeout, got {err:?}");
    }

    /// A transport that sleeps before responding — for timeout tests.
    #[cfg(any(feature = "http", feature = "ws", feature = "server-http"))]
    struct SlowMockTransport {
        delay: std::time::Duration,
    }

    #[cfg(any(feature = "http", feature = "ws", feature = "server-http"))]
    impl SlowMockTransport {
        fn new(delay: std::time::Duration) -> Self {
            Self { delay }
        }
    }

    #[cfg(any(feature = "http", feature = "ws", feature = "server-http"))]
    #[async_trait::async_trait]
    impl Requester for SlowMockTransport {
        async fn request(&self, req: Request) -> Result<Response> {
            tokio::time::sleep(self.delay).await;
            Ok(Response {
                id: req.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: Outcome::Ok(serde_json::json!("late")),
                diagnostics: vec![],
            })
        }
    }

    #[cfg(any(feature = "http", feature = "ws", feature = "server-http"))]
    #[async_trait::async_trait]
    impl Subscriber for SlowMockTransport {
        async fn subscribe(&self, _topic: &Topic) -> Result<EventStream> {
            Err(CoreError::Transport("no stream".into()))
        }
    }

    #[cfg(any(feature = "http", feature = "ws", feature = "server-http"))]
    impl Connection for SlowMockTransport {
        fn state(&self) -> ConnectionState {
            ConnectionState::Connected
        }
    }
}
