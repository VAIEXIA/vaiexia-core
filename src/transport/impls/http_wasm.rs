//! `HttpTransport` for wasm32: unary request/response over HTTP `POST {base}/rpc`
//! using the browser Fetch API via `gloo-net`.
//! (Subscriptions require a WebSocket — use `WsTransport`.)

use crate::error::{CoreError, Result};
use crate::protocol::{Request, Response, Topic};
use crate::transport::{Connection, ConnectionState, EventStream, Requester, Subscriber};

pub struct HttpTransport {
    base: String,
}

impl HttpTransport {
    /// `base` is the server origin, e.g. `http://127.0.0.1:8080`.
    pub fn new(base: impl Into<String>) -> Self {
        Self { base: base.into() }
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
        Err(CoreError::Transport(
            "HttpTransport does not stream; use WsTransport".into(),
        ))
    }
}

impl Connection for HttpTransport {
    fn state(&self) -> ConnectionState {
        ConnectionState::Connected
    }
}
