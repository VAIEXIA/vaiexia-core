//! An axum listener that serves a `Service` over HTTP (`POST /rpc`, unary) and
//! WebSocket (`GET /ws`, event streams).

use crate::protocol::{Request, Response};
use crate::server::Service;
use crate::transport::frame::Frame;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::oneshot;

/// A running server: its bound address + a shutdown trigger.
pub struct ServeHandle {
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
}

impl ServeHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

/// Bind and serve `service` on `addr` (e.g. `"127.0.0.1:0"`). Returns once bound.
pub async fn serve(service: Arc<Service>, addr: &str) -> crate::error::Result<ServeHandle> {
    let app = Router::new()
        .route("/rpc", post(rpc))
        .route("/ws", get(ws_upgrade))
        .with_state(service);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| crate::error::CoreError::Transport(format!("bind: {e}")))?;
    let bound = listener
        .local_addr()
        .map_err(|e| crate::error::CoreError::Transport(e.to_string()))?;

    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });

    Ok(ServeHandle { addr: bound, shutdown: Some(tx) })
}

async fn rpc(State(svc): State<Arc<Service>>, Json(req): Json<Request>) -> Json<Response> {
    Json(svc.handle(req).await)
}

async fn ws_upgrade(
    State(svc): State<Arc<Service>>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| ws_conn(socket, svc))
}

/// Minimal WS loop: echoes Ping→Pong and accepts Subscribe/Unsubscribe frames.
/// Event fan-out from registered event sources arrives in a later task; this
/// task establishes the socket + frame handling so `WsTransport` can connect.
async fn ws_conn(mut socket: WebSocket, _svc: Arc<Service>) {
    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            Message::Text(txt) => {
                if let Ok(frame) = serde_json::from_str::<Frame>(txt.as_str()) {
                    match frame {
                        Frame::Ping => {
                            let pong = serde_json::to_string(&Frame::Pong).unwrap();
                            let _ = socket.send(Message::Text(pong.into())).await;
                        }
                        Frame::Subscribe { .. } | Frame::Unsubscribe { .. } => {
                            // accepted; events wired in a later task
                        }
                        _ => {}
                    }
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
}
