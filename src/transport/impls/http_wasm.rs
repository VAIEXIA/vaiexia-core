//! `HttpTransport` for wasm32: unary request/response over HTTP `POST {base}/rpc`
//! using the browser Fetch API via `gloo-net`.
//! (Subscriptions require a WebSocket — use `WsTransport`.)

use crate::error::{CoreError, Result};
use crate::protocol::{Request, Response, ServerHello, Topic};
use crate::transport::proxy::ProxyConfig;
use crate::transport::{Connection, ConnectionState, EventStream, Requester, Subscriber};
use std::time::Duration;

// ── Builder ─────────────────────────────────────────────────────────────────

/// Builder for [`HttpTransport`] (wasm32 target).
///
/// `timeout` and `proxy` are accepted for API parity with the native builder
/// but are **ignored at runtime** — the browser controls both via its own
/// fetch/proxy infrastructure.
pub struct HttpTransportBuilder {
    base: String,
    /// Stored but ignored on wasm — the browser fetch API controls timeouts.
    #[allow(dead_code)]
    timeout: Option<Duration>,
    /// Stored but ignored on wasm — the browser controls proxy configuration.
    #[allow(dead_code)]
    proxy: Option<ProxyConfig>,
}

impl HttpTransportBuilder {
    pub fn base(mut self, base: impl Into<String>) -> Self {
        self.base = base.into();
        self
    }

    /// Accepted for API parity with the native builder; ignored on wasm
    /// (the browser controls request timeouts via AbortController / fetch options).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Accepted for API parity with the native builder; ignored on wasm
    /// (the browser routes requests through its own proxy settings).
    pub fn proxy(mut self, proxy: ProxyConfig) -> Self {
        self.proxy = Some(proxy);
        self
    }

    pub fn build(self) -> Result<HttpTransport> {
        Ok(HttpTransport { base: self.base })
    }
}

// ── Transport ────────────────────────────────────────────────────────────────

pub struct HttpTransport {
    pub(crate) base: String,
}

impl HttpTransport {
    /// Start a new builder.
    pub fn builder() -> HttpTransportBuilder {
        HttpTransportBuilder { base: String::new(), timeout: None, proxy: None }
    }

    /// Shortcut: `builder().base(base).build()`.
    pub fn new(base: impl Into<String>) -> Self {
        Self { base: base.into() }
    }

    /// GET `{base}/health`. Returns `Ok(true)` on 2xx, `Ok(false)` on any
    /// other HTTP status, `Err` on network failure.
    pub async fn health(&self) -> Result<bool> {
        let url = format!("{}/health", self.base.trim_end_matches('/'));
        let resp = gloo_net::http::Request::get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Transport(e.to_string()))?;
        Ok(resp.ok())
    }

    /// GET `{base}/hello`. Returns the server's [`ServerHello`] (version + features).
    pub async fn hello(&self) -> Result<ServerHello> {
        let url = format!("{}/hello", self.base.trim_end_matches('/'));
        let resp = gloo_net::http::Request::get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Transport(e.to_string()))?;
        if !resp.ok() {
            return Err(CoreError::Transport(format!("hello: http {}", resp.status())));
        }
        resp.json::<ServerHello>()
            .await
            .map_err(|e| CoreError::Serialize(e.to_string()))
    }
}

#[async_trait::async_trait(?Send)]
impl Requester for HttpTransport {
    async fn request(&self, req: Request) -> Result<Response> {
        let url = format!("{}/rpc", self.base.trim_end_matches('/'));
        let resp = gloo_net::http::Request::post(&url)
            .json(&req)
            .map_err(|e| CoreError::Serialize(e.to_string()))?
            .send()
            .await
            .map_err(|e| CoreError::Transport(e.to_string()))?;
        if !resp.ok() {
            return Err(CoreError::Transport(format!("http {}", resp.status())));
        }
        resp.json::<Response>()
            .await
            .map_err(|e| CoreError::Serialize(e.to_string()))
    }
}

#[async_trait::async_trait(?Send)]
impl Subscriber for HttpTransport {
    async fn subscribe(&self, _topic: &Topic) -> Result<EventStream> {
        Err(CoreError::Transport(crate::transport::ERR_NO_STREAM.into()))
    }
}

impl Connection for HttpTransport {
    fn state(&self) -> ConnectionState {
        ConnectionState::Connected
    }
}
