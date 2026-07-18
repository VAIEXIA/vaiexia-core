//! `HttpTransport`: unary request/response over HTTP `POST {base}/rpc` with JSON.
//! (Subscriptions require a WebSocket — use `WsTransport`.)

use crate::error::{CoreError, Result};
use crate::protocol::{Request, Response, ServerHello, Topic};
use crate::transport::{ConnectionState, Connection, EventStream, Requester, Subscriber};
use async_trait::async_trait;
use std::time::Duration;

// ── Builder ─────────────────────────────────────────────────────────────────

/// Builder for [`HttpTransport`].
pub struct HttpTransportBuilder {
    base: String,
    timeout: Option<Duration>,
    proxy: Option<String>,
}

impl HttpTransportBuilder {
    pub fn base(mut self, base: impl Into<String>) -> Self {
        self.base = base.into();
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    /// Build the transport, configuring a `reqwest::Client` with the requested
    /// timeout and proxy.
    pub fn build(self) -> Result<HttpTransport> {
        let mut cb = reqwest::Client::builder();
        if let Some(t) = self.timeout {
            cb = cb.timeout(t);
        }
        if let Some(url) = self.proxy {
            let p = reqwest::Proxy::all(&url)
                .map_err(|e| CoreError::Transport(format!("proxy: {e}")))?;
            cb = cb.proxy(p);
        }
        let client = cb
            .build()
            .map_err(|e| CoreError::Transport(format!("client build: {e}")))?;
        Ok(HttpTransport { base: self.base, client })
    }
}

// ── Transport ────────────────────────────────────────────────────────────────

pub struct HttpTransport {
    pub(crate) base: String,
    pub(crate) client: reqwest::Client,
}

impl HttpTransport {
    /// Start a new builder.
    pub fn builder() -> HttpTransportBuilder {
        HttpTransportBuilder { base: String::new(), timeout: None, proxy: None }
    }

    /// Shortcut: `builder().base(base).build()`.
    ///
    /// # Panics
    /// Never panics — the builder with no proxy/timeout always succeeds.
    pub fn new(base: impl Into<String>) -> Self {
        Self::builder()
            .base(base)
            .build()
            .expect("HttpTransport::new: client build should never fail without proxy/timeout")
    }

    /// GET `{base}/health`. Returns `Ok(true)` on 2xx, `Ok(false)` on any other
    /// HTTP status, `Err` on network failure.
    pub async fn health(&self) -> Result<bool> {
        let url = format!("{}/health", self.base.trim_end_matches('/'));
        let resp = self.client
            .get(&url)
            .send()
            .await
            .map_err(|e| if e.is_timeout() { CoreError::Timeout } else { CoreError::Transport(e.to_string()) })?;
        Ok(resp.status().is_success())
    }

    /// GET `{base}/hello`. Returns the server's [`ServerHello`] (version + features).
    pub async fn hello(&self) -> Result<ServerHello> {
        let url = format!("{}/hello", self.base.trim_end_matches('/'));
        #[cfg(feature = "tracing")]
        tracing::debug!(%url, "hello");
        let resp = self.client
            .get(&url)
            .send()
            .await
            .map_err(|e| if e.is_timeout() { CoreError::Timeout } else { CoreError::Transport(e.to_string()) })?;
        if !resp.status().is_success() {
            return Err(CoreError::Transport(format!("hello: http {}", resp.status())));
        }
        resp.json::<ServerHello>().await.map_err(|e| CoreError::Serialize(e.to_string()))
    }
}

#[async_trait]
impl Requester for HttpTransport {
    async fn request(&self, req: Request) -> Result<Response> {
        let url = format!("{}/rpc", self.base.trim_end_matches('/'));
        #[cfg(feature = "tracing")]
        tracing::debug!(%url, "http request");
        let resp = self.client.post(&url).json(&req).send().await
            .map_err(|e| {
                #[cfg(feature = "tracing")]
                tracing::warn!(%url, error = %e, "http request failed");
                if e.is_timeout() { CoreError::Timeout } else { CoreError::Transport(e.to_string()) }
            })?;
        if !resp.status().is_success() {
            return Err(CoreError::Transport(format!("http {}", resp.status())));
        }
        resp.json::<Response>().await.map_err(|e| CoreError::Serialize(e.to_string()))
    }
}

#[async_trait]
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
