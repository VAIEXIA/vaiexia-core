//! An in-memory transport for tests: configurable responses, event streams, and
//! injectable faults (disconnect, timeout, forced error, stream interruption,
//! connection flap).

use crate::error::{CoreError, Result};
use crate::protocol::{Event, Request, Response, Topic};
use crate::transport::{Connection, ConnectionState, EventStream, Requester, Subscriber};
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

type ResponseFn = Arc<dyn Fn(&Request) -> Result<Response> + Send + Sync>;

#[derive(Default)]
struct Inner {
    handler: Option<ResponseFn>,
    faults: VecDeque<CoreError>,
    state: Option<ConnectionState>,
    events: Vec<Result<Event>>,
}

/// Test transport. Clone-cheap (shared inner).
#[derive(Clone, Default)]
pub struct MockTransport {
    inner: Arc<Mutex<Inner>>,
}

impl MockTransport {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the response handler used when no fault is queued.
    pub fn on_request<F>(&self, f: F)
    where
        F: Fn(&Request) -> Result<Response> + Send + Sync + 'static,
    {
        self.inner.lock().unwrap().handler = Some(Arc::new(f));
    }

    /// Queue a fault to be returned by the next `request` (FIFO).
    pub fn fail_next(&self, err: CoreError) {
        self.inner.lock().unwrap().faults.push_back(err);
    }

    /// Force the reported connection state.
    pub fn set_state(&self, state: ConnectionState) {
        self.inner.lock().unwrap().state = Some(state);
    }

    /// Queue events (or errors) delivered by the next `subscribe`.
    pub fn push_events(&self, events: Vec<Result<Event>>) {
        self.inner.lock().unwrap().events = events;
    }
}

#[async_trait]
impl Requester for MockTransport {
    async fn request(&self, req: Request) -> Result<Response> {
        let (fault, handler) = {
            let mut g = self.inner.lock().unwrap();
            (g.faults.pop_front(), g.handler.clone())
        };
        if let Some(err) = fault {
            return Err(err);
        }
        match handler {
            Some(h) => h(&req),
            None => Err(CoreError::Transport("no mock handler configured".into())),
        }
    }
}

#[async_trait]
impl Subscriber for MockTransport {
    async fn subscribe(&self, _topic: &Topic) -> Result<EventStream> {
        let events = std::mem::take(&mut self.inner.lock().unwrap().events);
        let stream = futures::stream::iter(events);
        Ok(Box::pin(stream))
    }
}

impl Connection for MockTransport {
    fn state(&self) -> ConnectionState {
        self.inner
            .lock()
            .unwrap()
            .state
            .unwrap_or(ConnectionState::Connected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CoreError;
    use crate::protocol::{Method, RequestId};
    use crate::version::ProtoVersion;

    fn req() -> crate::protocol::Request {
        crate::protocol::Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("server.ping").unwrap(),
            params: serde_json::Value::Null,
            capability: None,
        }
    }

    #[tokio::test]
    async fn echoes_a_configured_response() {
        let mock = MockTransport::new();
        mock.on_request(|r| {
            Ok(crate::protocol::Response {
                id: r.id.clone(),
                server_version: ProtoVersion::CURRENT,
                outcome: crate::protocol::Outcome::Ok(serde_json::json!("pong")),
                diagnostics: vec![],
            })
        });
        let resp = crate::transport::Requester::request(&mock, req())
            .await
            .unwrap();
        assert!(matches!(resp.outcome, crate::protocol::Outcome::Ok(_)));
    }

    #[tokio::test]
    async fn injects_a_disconnect() {
        let mock = MockTransport::new();
        mock.fail_next(CoreError::Disconnected);
        let err = crate::transport::Requester::request(&mock, req())
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Disconnected));
    }
}
