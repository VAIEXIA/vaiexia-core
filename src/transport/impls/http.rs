//! `HttpTransport`: unary request/response over HTTP `POST {base}/rpc` with JSON.
//! (Subscriptions require a WebSocket — use `WsTransport`.)

use crate::error::{CoreError, Result};
use crate::protocol::{Request, Response, Topic};
use crate::transport::{ConnectionState, Connection, EventStream, Requester, Subscriber};
use async_trait::async_trait;

pub struct HttpTransport {
    base: String,
    client: reqwest::Client,
}

impl HttpTransport {
    /// `base` is the server origin, e.g. `http://127.0.0.1:8080`.
    pub fn new(base: impl Into<String>) -> Self {
        Self { base: base.into(), client: reqwest::Client::new() }
    }
}

#[async_trait]
impl Requester for HttpTransport {
    async fn request(&self, req: Request) -> Result<Response> {
        let url = format!("{}/rpc", self.base.trim_end_matches('/'));
        let resp = self.client.post(&url).json(&req).send().await
            .map_err(|e| if e.is_timeout() { CoreError::Timeout } else { CoreError::Transport(e.to_string()) })?;
        if !resp.status().is_success() {
            return Err(CoreError::Transport(format!("http {}", resp.status())));
        }
        resp.json::<Response>().await.map_err(|e| CoreError::Serialize(e.to_string()))
    }
}

#[async_trait]
impl Subscriber for HttpTransport {
    async fn subscribe(&self, _topic: &Topic) -> Result<EventStream> {
        Err(CoreError::Transport("HttpTransport does not stream; use WsTransport".into()))
    }
}

impl Connection for HttpTransport {
    fn state(&self) -> ConnectionState {
        ConnectionState::Connected
    }
}
