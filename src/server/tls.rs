//! TLS-terminated server: `serve_tls` mirrors `serve` but wraps the axum
//! router in a rustls acceptor via `axum-server`.

use crate::auth::Capability;
use crate::diagnostic::{codes, Diagnostic};
use crate::error::{CoreError, Result};
use crate::protocol::{Request, Response, ServerHello};
use crate::server::Service;
use crate::transport::frame::Frame;
use crate::version::ProtoVersion;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use axum_server::tls_rustls::RustlsConfig;
use futures_util::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tokio::task::AbortHandle;

// ── TlsServerConfig ──────────────────────────────────────────────────────────

/// Configuration for TLS-terminating server.
#[derive(Clone)]
pub struct TlsServerConfig {
    /// PEM-encoded certificate chain (leaf + intermediates).
    pub cert_pem: Vec<u8>,
    /// PEM-encoded private key.
    pub key_pem: Vec<u8>,
    /// If set, reserved for future mutual-TLS client-cert verification.
    /// Not yet wired — field accepted for API completeness.
    pub client_ca_pem: Option<Vec<u8>>,
}

impl std::fmt::Debug for TlsServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsServerConfig")
            .field("cert_pem", &format!("<{} bytes>", self.cert_pem.len()))
            .field("key_pem", &"<redacted>")
            .field(
                "client_ca_pem",
                &self
                    .client_ca_pem
                    .as_ref()
                    .map(|b| format!("<{} bytes>", b.len())),
            )
            .finish()
    }
}

// ── ServeHandle (TLS) ─────────────────────────────────────────────────────────

/// Handle to a running TLS server.  Mirrors the plain [`crate::server::ServeHandle`].
pub struct TlsServeHandle {
    addr: SocketAddr,
    task: AbortHandle,
    shutdown: broadcast::Sender<()>,
    ax_handle: axum_server::Handle<SocketAddr>,
}

impl TlsServeHandle {
    /// Return the actual bound address (useful when port 0 was requested).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop the server gracefully.
    pub fn shutdown(self) {
        let _ = self.shutdown.send(());
        self.ax_handle.shutdown();
        self.task.abort();
    }
}

// ── Shared axum state ─────────────────────────────────────────────────────────

#[derive(Clone)]
struct AppState {
    svc: Arc<Service>,
    shutdown: broadcast::Sender<()>,
}

// ── serve_tls ─────────────────────────────────────────────────────────────────

/// Bind and serve `service` on `addr` with TLS termination.
///
/// Provides the same routes as [`crate::server::serve`]:
/// - `POST /rpc`    — unary JSON-RPC
/// - `GET  /ws`     — WebSocket event stream
/// - `GET  /health` — liveness probe
/// - `GET  /hello`  — server capabilities handshake
pub async fn serve_tls(
    service: Arc<Service>,
    addr: &str,
    tls: TlsServerConfig,
) -> Result<TlsServeHandle> {
    // The dependency tree can contain more than one rustls crypto provider
    // (reqwest→ring, axum-server→aws-lc-rs), which disables auto-selection and
    // would make building the server config fail at runtime. Install ring as the
    // process default (idempotent; no-op if a provider is already installed).
    let _ = rustls::crypto::ring::default_provider().install_default();

    let rustls_config = RustlsConfig::from_pem(tls.cert_pem, tls.key_pem)
        .await
        .map_err(|e| CoreError::Transport(format!("tls config: {e}")))?;

    let (shutdown_tx, _) = broadcast::channel::<()>(1);
    let state = AppState {
        svc: service,
        shutdown: shutdown_tx.clone(),
    };

    let app = Router::new()
        .route("/rpc", post(rpc))
        .route("/ws", get(ws_upgrade))
        .route("/health", get(health))
        .route("/hello", get(hello_handler))
        .with_state(state);

    let socket_addr: SocketAddr = addr
        .parse()
        .map_err(|e| CoreError::Transport(format!("addr parse: {e}")))?;

    let ax_handle: axum_server::Handle<SocketAddr> = axum_server::Handle::new();
    let ax_handle_clone = ax_handle.clone();

    let task = tokio::spawn(async move {
        let _ = axum_server::bind_rustls(socket_addr, rustls_config)
            .handle(ax_handle_clone)
            .serve(app.into_make_service())
            .await;
    });

    // Wait for axum-server to report its actual bound address.
    let bound = ax_handle
        .listening()
        .await
        .ok_or_else(|| CoreError::Transport("tls server did not start".into()))?;

    Ok(TlsServeHandle {
        addr: bound,
        task: task.abort_handle(),
        shutdown: shutdown_tx,
        ax_handle,
    })
}

// ── Route handlers ────────────────────────────────────────────────────────────

#[derive(serde::Serialize)]
struct HealthBody {
    status: &'static str,
    version: ProtoVersion,
}

async fn health() -> Json<HealthBody> {
    Json(HealthBody {
        status: "ok",
        version: ProtoVersion::CURRENT,
    })
}

/// Features advertised by the TLS build (same set as the plain HTTP server).
const HELLO_FEATURES: &[&str] = &[
    "typed-events",
    "cancellation",
    "topic-filter",
    "interceptors",
    "metrics",
    "capability-refresh",
    "tls",
];

async fn hello_handler() -> Json<ServerHello> {
    Json(ServerHello {
        server_version: ProtoVersion::CURRENT,
        features: HELLO_FEATURES.iter().map(|s| s.to_string()).collect(),
    })
}

async fn rpc(State(state): State<AppState>, Json(req): Json<Request>) -> Json<Response> {
    Json(state.svc.handle(req).await)
}

#[derive(serde::Deserialize, Default)]
struct WsQuery {
    cap: Option<String>,
}

async fn ws_upgrade(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let cap: Option<Capability> = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|tok| Capability::new(tok.to_owned()))
        .or_else(|| query.cap.map(Capability::new));

    ws.on_upgrade(move |socket| ws_conn(socket, state, cap))
}

async fn ws_conn(socket: WebSocket, state: AppState, cap: Option<Capability>) {
    let (mut sink, mut stream) = socket.split();
    let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Message>();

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
                                Frame::Subscribe { topic, .. } => {
                                    match state.svc.verify_topic(cap.as_ref(), &topic) {
                                        Err(err) => {
                                            let diag = match err {
                                                crate::error::CoreError::Auth(d) => d,
                                                _ => Diagnostic::error(
                                                    codes::FORBIDDEN,
                                                    "subscription denied",
                                                ),
                                            };
                                            let error_frame = Frame::SubscribeError { topic, error: diag };
                                            let txt = crate::transport::frame_text(&error_frame);
                                            let _ = write_tx.send(Message::Text(txt.into()));
                                        }
                                        Ok(_subject) => {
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

    for h in sub_handles {
        h.abort();
    }
    writer.abort();
}
