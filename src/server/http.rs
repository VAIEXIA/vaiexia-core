//! An axum listener that serves a `Service` over HTTP (`POST /rpc`, unary) and
//! WebSocket (`GET /ws`, event streams).

use crate::protocol::{Request, Response};
use crate::server::Service;
use crate::transport::frame::Frame;
use crate::version::ProtoVersion;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tokio::task::AbortHandle;

/// Shared axum state: the service plus a shutdown signal that live WebSocket
/// connections listen on so they close promptly when the server stops.
#[derive(Clone)]
struct AppState {
    svc: Arc<Service>,
    shutdown: broadcast::Sender<()>,
}

/// A running server: its bound address + a shutdown trigger that stops the
/// listener AND force-closes live connections (models a server restart — clients
/// reconnect rather than hang on a half-open socket).
pub struct ServeHandle {
    addr: SocketAddr,
    task: AbortHandle,
    shutdown: broadcast::Sender<()>,
}

impl ServeHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop the server: signal live connections to close, then drop the listener.
    pub fn shutdown(self) {
        let _ = self.shutdown.send(());
        self.task.abort();
    }
}

/// Bind and serve `service` on `addr` (e.g. `"127.0.0.1:0"`). Returns once bound.
pub async fn serve(service: Arc<Service>, addr: &str) -> crate::error::Result<ServeHandle> {
    let (shutdown, _) = broadcast::channel::<()>(1);
    let state = AppState { svc: service, shutdown: shutdown.clone() };

    let app = Router::new()
        .route("/rpc", post(rpc))
        .route("/ws", get(ws_upgrade))
        .route("/health", get(health))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| crate::error::CoreError::Transport(format!("bind: {e}")))?;
    let bound = listener
        .local_addr()
        .map_err(|e| crate::error::CoreError::Transport(e.to_string()))?;

    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    Ok(ServeHandle { addr: bound, task: task.abort_handle(), shutdown })
}

async fn rpc(State(state): State<AppState>, Json(req): Json<Request>) -> Json<Response> {
    #[cfg(feature = "tracing")]
    {
        let method = req.method.as_str().to_owned();
        let id = req.id.as_str().to_owned();
        tracing::debug!(method = %method, id = %id, "rpc");
    }
    Json(state.svc.handle(req).await)
}

#[derive(serde::Serialize)]
struct HealthBody {
    status: &'static str,
    version: ProtoVersion,
}

async fn health() -> Json<HealthBody> {
    Json(HealthBody { status: "ok", version: ProtoVersion::CURRENT })
}

async fn ws_upgrade(State(state): State<AppState>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(move |socket| ws_conn(socket, state))
}

/// WS loop: echoes Ping→Pong, wires Subscribe frames to registered event sources,
/// forwards broadcast events to the client, and closes promptly on server shutdown.
async fn ws_conn(socket: WebSocket, state: AppState) {
    let (mut sink, mut stream) = socket.split();

    // Channel used by subscription forwarder tasks to write to the shared sink.
    let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Message>();

    // Dedicated writer task — owns the sink so multiple tasks can send.
    let writer = tokio::spawn(async move {
        while let Some(msg) = write_rx.recv().await {
            if sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    let mut sub_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    let mut shutdown_rx = state.shutdown.subscribe();

    loop {
        tokio::select! {
            // Server is stopping — close this connection so the client reconnects.
            _ = shutdown_rx.recv() => break,

            incoming = stream.next() => {
                let Some(Ok(msg)) = incoming else { break };
                match msg {
                    Message::Text(txt) => {
                        if let Ok(frame) = serde_json::from_str::<Frame>(txt.as_str()) {
                            match frame {
                                Frame::Ping => {
                                    let pong = crate::transport::frame_text(&Frame::Pong);
                                    let _ = write_tx.send(Message::Text(pong.into()));
                                }
                                Frame::Subscribe { topic } => {
                                    if let Some(source) = state.svc.event_source(&topic) {
                                        let mut rx = source.subscribe();
                                        let wtx = write_tx.clone();
                                        let handle = tokio::spawn(async move {
                                            while let Ok(ev) = rx.recv().await {
                                                let frame = Frame::Event(ev);
                                                let txt = crate::transport::frame_text(&frame);
                                                if wtx.send(Message::Text(txt.into())).is_err() {
                                                    break;
                                                }
                                            }
                                        });
                                        sub_handles.push(handle);
                                    }
                                }
                                Frame::Unsubscribe { .. } => {
                                    for h in sub_handles.drain(..) {
                                        h.abort();
                                    }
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
    }

    // Cleanup on disconnect / shutdown.
    for h in sub_handles {
        h.abort();
    }
    writer.abort();
}
