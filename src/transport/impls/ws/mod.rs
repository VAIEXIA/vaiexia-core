//! `WsTransport`: event subscriptions over a WebSocket, multiplexed with `Frame`.
//!
//! A single supervised background task (`reconnect::supervise`) owns the socket
//! lifecycle. On connection failure it automatically reconnects (with exponential
//! backoff) and replays all active subscription topics before resuming the pump.
//!
//! Heartbeat: the pump sends a `Frame::Ping` every [`heartbeat::PING_INTERVAL`]
//! and drops the socket if no inbound traffic arrives within
//! [`heartbeat::LIVENESS_WINDOW`] after the ping, forcing a reconnect.

mod heartbeat;
mod reconnect;

use crate::error::{CoreError, Result};
use crate::protocol::{Event, Topic};
use crate::transport::frame::Frame;
use crate::transport::{BackoffPolicy, Connection, ConnectionState, EventStream, Requester, Subscriber};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reconnect::Shared;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::Message;

pub struct WsTransport {
    /// Outbound frame channel: callers push frames; the supervise task drains them.
    tx: mpsc::UnboundedSender<Frame>,
    /// Shared state between the transport and the supervise task.
    shared: Arc<Shared>,
}

impl WsTransport {
    /// Connect to a WebSocket server and start the supervised connection loop.
    ///
    /// The initial connection is made synchronously so that callers know whether
    /// the server is reachable at construction time. Subsequent reconnects are
    /// handled transparently in the background.
    pub async fn connect(url: impl Into<String>) -> Result<Self> {
        let url = url.into();

        // Make the initial connection eagerly so `connect` surfaces errors.
        let (ws, _) = tokio_tungstenite::connect_async(&url)
            .await
            .map_err(|e| CoreError::Transport(format!("ws connect: {e}")))?;

        let (ev_tx, _) = broadcast::channel::<Event>(256);

        let shared = Arc::new(Shared {
            url,
            active: Mutex::new(HashSet::new()),
            state: Mutex::new(ConnectionState::Connected),
            events: ev_tx,
            backoff: BackoffPolicy {
                base: std::time::Duration::from_millis(200),
                factor: 2.0,
                max: std::time::Duration::from_secs(30),
                jitter: false, // deterministic in tests
            },
        });

        // The outbound channel: WsTransport holds the Sender, supervise holds the Receiver.
        // Dropping WsTransport drops the Sender → `outbound.recv()` returns None → task exits.
        let (tx, rx) = mpsc::unbounded_channel::<Frame>();

        // Hand the already-open socket to the supervise task so it doesn't have
        // to reconnect immediately. We do this by running the pump inline for the
        // first socket, then letting supervise reconnect on failure.
        // Simplest: give supervise the rx and let it own the whole lifecycle, but
        // seed it with the already-open socket via the pump-first approach.
        //
        // Implementation: we spawn a thin wrapper that drives the first socket
        // directly, then falls into the normal supervise loop on failure.
        let shared2 = shared.clone();
        tokio::spawn(run_supervised(shared2, rx, Some(ws)));

        Ok(Self { tx, shared })
    }
}

// ── Supervised runner ───────────────────────────────────────────────────────

type WsStream = tokio_tungstenite::WebSocketStream<
    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
>;

/// Top-level supervised task. If `first_ws` is `Some`, pump it immediately;
/// on failure reconnect. If `first_ws` is `None`, connect first.
async fn run_supervised(
    shared: Arc<Shared>,
    mut outbound: mpsc::UnboundedReceiver<Frame>,
    first_ws: Option<WsStream>,
) {
    let mut attempt = 0u32;
    let mut maybe_ws: Option<WsStream> = first_ws;

    loop {
        // ── acquire a socket ──────────────────────────────────────────────────
        let ws = if let Some(ws) = maybe_ws.take() {
            ws
        } else {
            match tokio_tungstenite::connect_async(&shared.url).await {
                Ok((ws, _)) => ws,
                Err(_) => {
                    // connect failed → backoff and retry
                    attempt = attempt.saturating_add(1);
                    *shared.state.lock().unwrap() = ConnectionState::Reconnecting { attempt };
                    tokio::time::sleep(shared.backoff.delay(attempt)).await;
                    if outbound.is_closed() {
                        return;
                    }
                    continue;
                }
            }
        };

        // ── connected ─────────────────────────────────────────────────────────
        attempt = 0;
        *shared.state.lock().unwrap() = ConnectionState::Connected;

        let (mut writer, mut reader) = ws.split();

        // Replay active subscriptions so the (possibly new) server session knows
        // what this client wants BEFORE we start processing outbound/inbound.
        {
            let topics: Vec<Topic> = shared.active.lock().unwrap().iter().cloned().collect();
            for topic in topics {
                let txt = serde_json::to_string(&Frame::Subscribe { topic }).unwrap();
                if writer.send(Message::Text(txt.into())).await.is_err() {
                    break;
                }
            }
        }

        // ── pump ──────────────────────────────────────────────────────────────
        let broke = pump(
            &shared,
            &mut outbound,
            &mut writer,
            &mut reader,
        ).await;

        if !broke {
            // `outbound` returned None → transport dropped → stop supervising.
            return;
        }

        // ── reconnect with backoff ────────────────────────────────────────────
        attempt = attempt.saturating_add(1);
        *shared.state.lock().unwrap() = ConnectionState::Reconnecting { attempt };
        tokio::time::sleep(shared.backoff.delay(attempt)).await;

        if outbound.is_closed() {
            return;
        }
    }
}

/// The inner pump loop. Drives one socket until it breaks or the transport is dropped.
///
/// Returns `true` if the socket broke (reconnect needed) or `false` if the transport
/// was dropped (`outbound` returned `None`).
async fn pump(
    shared: &Arc<Shared>,
    outbound: &mut mpsc::UnboundedReceiver<Frame>,
    writer: &mut futures_util::stream::SplitSink<WsStream, Message>,
    reader: &mut futures_util::stream::SplitStream<WsStream>,
) -> bool {
    use heartbeat::{Liveness, PING_INTERVAL};
    use tokio::time::{interval, Interval};

    let mut ping_timer: Interval = interval(PING_INTERVAL);
    ping_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediately-ready first tick so we don't ping on entry.
    ping_timer.tick().await;

    let mut liveness = Liveness::new();

    loop {
        tokio::select! {
            // ── outbound frame ────────────────────────────────────────────────
            out = outbound.recv() => match out {
                Some(frame) => {
                    let txt = serde_json::to_string(&frame).unwrap();
                    if writer.send(Message::Text(txt.into())).await.is_err() {
                        return true; // socket broken
                    }
                }
                None => return false, // transport dropped
            },

            // ── inbound message ───────────────────────────────────────────────
            inc = reader.next() => {
                liveness.record_inbound();
                match inc {
                    Some(Ok(Message::Text(txt))) => {
                        match serde_json::from_str::<Frame>(&txt) {
                            Ok(Frame::Event(ev)) => { let _ = shared.events.send(ev); }
                            Ok(Frame::Pong) => {} // liveness already recorded above
                            _ => {}
                        }
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                        return true; // socket closed or broken
                    }
                    _ => {} // binary / raw ping-pong frames: ignore
                }
            },

            // ── heartbeat tick ────────────────────────────────────────────────
            _ = ping_timer.tick() => {
                if liveness.is_dead() {
                    // No Pong received in the liveness window — socket is stale.
                    return true;
                }
                let txt = serde_json::to_string(&Frame::Ping).unwrap();
                if writer.send(Message::Text(txt.into())).await.is_err() {
                    return true;
                }
                liveness.record_ping_sent();
            },
        }
    }
}

// ── Trait implementations ───────────────────────────────────────────────────

#[async_trait]
impl Subscriber for WsTransport {
    async fn subscribe(&self, topic: &Topic) -> Result<EventStream> {
        // Record the topic FIRST so reconnect replays it even if the send below races.
        self.shared.active.lock().unwrap().insert(topic.clone());

        self.tx
            .send(Frame::Subscribe { topic: topic.clone() })
            .map_err(|_| CoreError::Disconnected)?;

        let mut rx = self.shared.events.subscribe();
        let want = topic.clone();
        let stream = async_stream::stream! {
            // Dedup / ordering: reconnect + at-least-once delivery can replay an
            // event, so only surface strictly-newer sequence numbers per topic.
            let mut last_seq: Option<crate::protocol::Seq> = None;
            loop {
                match rx.recv().await {
                    Ok(ev) if ev.topic == want => {
                        if last_seq.is_none_or(|ls| ev.seq > ls) {
                            last_seq = Some(ev.seq);
                            yield Ok(ev);
                        }
                    }
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => { yield Err(CoreError::Disconnected); break; }
                }
            }
        };
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl Requester for WsTransport {
    async fn request(&self, _req: crate::protocol::Request) -> Result<crate::protocol::Response> {
        Err(CoreError::Transport(
            "WsTransport unary not implemented; use HttpTransport".into(),
        ))
    }
}

impl Connection for WsTransport {
    fn state(&self) -> ConnectionState {
        *self.shared.state.lock().unwrap()
    }
}
