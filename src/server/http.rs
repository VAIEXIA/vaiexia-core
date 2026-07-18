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
use futures_util::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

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

/// WS loop: echoes Ping→Pong, wires Subscribe frames to registered event sources,
/// and forwards broadcast events to the client.
async fn ws_conn(socket: WebSocket, svc: Arc<Service>) {
    let (mut sink, mut stream) = socket.split();

    // Channel used by subscription forwarder tasks to write to the shared sink.
    let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Message>();

    // Dedicated writer task — owns the sink so multiple tasks can send.
    tokio::spawn(async move {
        while let Some(msg) = write_rx.recv().await {
            if sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    let mut sub_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    while let Some(Ok(msg)) = stream.next().await {
        match msg {
            Message::Text(txt) => {
                if let Ok(frame) = serde_json::from_str::<Frame>(txt.as_str()) {
                    match frame {
                        Frame::Ping => {
                            let pong = serde_json::to_string(&Frame::Pong).unwrap();
                            let _ = write_tx.send(Message::Text(pong.into()));
                        }
                        Frame::Subscribe { topic } => {
                            if let Some(source) = svc.event_source(&topic) {
                                let mut rx = source.subscribe();
                                let wtx = write_tx.clone();
                                let handle = tokio::spawn(async move {
                                    while let Ok(ev) = rx.recv().await {
                                        let frame = Frame::Event(ev);
                                        let txt = serde_json::to_string(&frame).unwrap();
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

    // Cleanup subscription tasks on disconnect.
    for h in sub_handles {
        h.abort();
    }
}
