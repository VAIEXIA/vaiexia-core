//! `WsTransport` for wasm32: browser WebSocket subscription transport via `gloo-net`.
//!
//! Uses a single supervised background task (`spawn_local`) that owns the socket
//! lifecycle. On connection failure it reconnects with exponential backoff and
//! replays all active subscriptions before resuming the pump.
//!
//! Unary `Requester::request` is unsupported — use `HttpTransport` for RPC.

use crate::error::{CoreError, Result};
use crate::protocol::{Event, Topic};
use crate::transport::frame::Frame;
use crate::transport::{
    BackoffPolicy, Connection, ConnectionState, EventStream, Requester, Subscriber,
};
use futures::channel::mpsc::{self, UnboundedReceiver, UnboundedSender};
use futures::stream::FusedStream;
use futures_util::{SinkExt, StreamExt};
use gloo_net::websocket::{futures::WebSocket, Message};
use gloo_timers::future::TimeoutFuture;
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::rc::Rc;
use wasm_bindgen_futures::spawn_local;

// ── Shared state ─────────────────────────────────────────────────────────────

struct WsShared {
    url: String,
    /// Topics that should remain active across reconnects.
    active: RefCell<HashSet<Topic>>,
    /// Current connection state.
    state: Cell<ConnectionState>,
    /// Per-subscriber event senders. Each `subscribe` call appends one entry.
    subs: RefCell<Vec<(Topic, UnboundedSender<Event>)>>,
    /// Exponential backoff policy for reconnect delays.
    backoff: BackoffPolicy,
    /// Outbound frame channel: callers push frames; the supervise task drains them.
    out_tx: UnboundedSender<Frame>,
}

// ── Public transport struct ───────────────────────────────────────────────────

pub struct WsTransport {
    shared: Rc<WsShared>,
}

impl WsTransport {
    /// Open a browser WebSocket connection and start the supervised loop.
    ///
    /// `WebSocket::open` is synchronous (it registers JS event handlers), so
    /// errors here indicate a bad URL or blocked port, not a network failure.
    /// Reconnect logic is handled inside the background task.
    pub async fn connect(url: impl Into<String>) -> Result<Self> {
        let url = url.into();

        // Open the initial socket; surface connection-setup errors early.
        let ws = WebSocket::open(&url)
            .map_err(|e| CoreError::Transport(format!("ws open: {e}")))?;

        let (out_tx, out_rx) = mpsc::unbounded::<Frame>();

        let shared = Rc::new(WsShared {
            url,
            active: RefCell::new(HashSet::new()),
            state: Cell::new(ConnectionState::Connected),
            subs: RefCell::new(Vec::new()),
            backoff: BackoffPolicy::default(),
            out_tx,
        });

        // Spawn the supervise task. It takes ownership of the already-open socket
        // and `out_rx`, and holds a clone of `shared`.
        let shared2 = Rc::clone(&shared);
        spawn_local(run_supervised(shared2, out_rx, Some(ws)));

        Ok(Self { shared })
    }
}

// ── Supervised runner ─────────────────────────────────────────────────────────

/// Top-level supervised task.
///
/// If `first_ws` is `Some`, pumps it immediately; on failure reconnects. The loop
/// exits when `out_rx` is closed (i.e. the `WsTransport` is dropped).
async fn run_supervised(
    shared: Rc<WsShared>,
    mut out_rx: UnboundedReceiver<Frame>,
    first_ws: Option<WebSocket>,
) {
    let mut attempt: u32 = 0;
    let mut maybe_ws: Option<WebSocket> = first_ws;

    loop {
        // ── acquire a socket ──────────────────────────────────────────────────
        let ws = if let Some(ws) = maybe_ws.take() {
            ws
        } else {
            match WebSocket::open(&shared.url) {
                Ok(ws) => ws,
                Err(_) => {
                    attempt = attempt.saturating_add(1);
                    shared.state.set(ConnectionState::Reconnecting { attempt });
                    let delay_ms = shared.backoff.delay(attempt).as_millis() as u32;
                    TimeoutFuture::new(delay_ms).await;
                    if out_rx.is_terminated() {
                        return;
                    }
                    continue;
                }
            }
        };

        // ── connected ─────────────────────────────────────────────────────────
        attempt = 0;
        shared.state.set(ConnectionState::Connected);

        let (mut sink, mut stream) = ws.split();

        // Replay active subscriptions so the server session sees them.
        {
            let topics: Vec<Topic> = shared.active.borrow().iter().cloned().collect();
            for topic in topics {
                let txt = serde_json::to_string(&Frame::Subscribe { topic }).unwrap();
                if sink.send(Message::Text(txt)).await.is_err() {
                    // Socket already broken before we even started pumping.
                    attempt = attempt.saturating_add(1);
                    shared.state.set(ConnectionState::Reconnecting { attempt });
                    let delay_ms = shared.backoff.delay(attempt).as_millis() as u32;
                    TimeoutFuture::new(delay_ms).await;
                    if out_rx.is_terminated() {
                        return;
                    }
                    continue;
                }
            }
        }

        // ── pump ──────────────────────────────────────────────────────────────
        // Run inbound and outbound concurrently by interleaving them.
        // wasm is single-threaded, so we process one item at a time via `select`.
        let broke = pump(&shared, &mut out_rx, &mut sink, &mut stream).await;

        if !broke {
            // `out_rx` returned `None` → transport dropped → stop.
            return;
        }

        // ── reconnect ────────────────────────────────────────────────────────
        attempt = attempt.saturating_add(1);
        shared.state.set(ConnectionState::Reconnecting { attempt });
        let delay_ms = shared.backoff.delay(attempt).as_millis() as u32;
        TimeoutFuture::new(delay_ms).await;

        if out_rx.is_terminated() {
            return;
        }
    }
}

/// Inner pump: drives one WebSocket until it breaks or the transport is dropped.
///
/// Returns `true` if the socket broke (reconnect needed), `false` if the
/// transport was dropped (`out_rx` returned `None`).
async fn pump(
    shared: &Rc<WsShared>,
    out_rx: &mut UnboundedReceiver<Frame>,
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    stream: &mut futures_util::stream::SplitStream<WebSocket>,
) -> bool {
    use futures::future::{self, Either};

    loop {
        // Poll outbound and inbound concurrently with `select`.
        match future::select(out_rx.next(), stream.next()).await {
            // ── outbound frame ────────────────────────────────────────────────
            Either::Left((Some(frame), _)) => {
                let txt = serde_json::to_string(&frame).unwrap();
                if sink.send(Message::Text(txt)).await.is_err() {
                    return true; // socket broken
                }
            }
            Either::Left((None, _)) => {
                return false; // transport dropped
            }

            // ── inbound message ───────────────────────────────────────────────
            Either::Right((Some(Ok(Message::Text(txt))), _)) => {
                match serde_json::from_str::<Frame>(&txt) {
                    Ok(Frame::Event(ev)) => dispatch(shared, ev),
                    Ok(Frame::Ping) => {
                        // Respond with Pong.
                        let pong = serde_json::to_string(&Frame::Pong).unwrap();
                        let _ = sink.send(Message::Text(pong)).await;
                    }
                    Ok(_) | Err(_) => {} // Pong, Subscribe/Unsubscribe echoes, parse errors
                }
            }
            Either::Right((Some(Ok(Message::Bytes(_))), _)) => {
                // Binary frames not used in this protocol.
            }
            Either::Right((Some(Err(_)), _)) => {
                return true; // socket error
            }
            Either::Right((None, _)) => {
                return true; // socket closed
            }
        }
    }
}

/// Push an inbound event to all matching subscribers, removing closed channels.
fn dispatch(shared: &Rc<WsShared>, ev: Event) {
    let mut subs = shared.subs.borrow_mut();
    subs.retain(|(topic, tx)| {
        if *topic == ev.topic {
            tx.unbounded_send(ev.clone()).is_ok()
        } else {
            true // keep mismatched-topic senders regardless
        }
    });
}

// ── Trait implementations ─────────────────────────────────────────────────────

#[async_trait::async_trait(?Send)]
impl Subscriber for WsTransport {
    async fn subscribe(&self, topic: &Topic) -> Result<EventStream> {
        // Record the topic FIRST so reconnect replays it even if the channel send races.
        self.shared.active.borrow_mut().insert(topic.clone());

        self.shared
            .out_tx
            .unbounded_send(Frame::Subscribe { topic: topic.clone() })
            .map_err(|_| CoreError::Disconnected)?;

        let (tx, rx) = mpsc::unbounded::<Event>();
        self.shared.subs.borrow_mut().push((topic.clone(), tx));

        let want = topic.clone();
        // Wrap the raw mpsc receiver in a dedup stream (only yield strictly-newer seqs).
        let stream = async_stream::stream! {
            let mut rx = rx;
            let mut last_seq: Option<crate::protocol::Seq> = None;
            while let Some(ev) = rx.next().await {
                if ev.topic == want {
                    if last_seq.is_none_or(|ls| ev.seq > ls) {
                        last_seq = Some(ev.seq);
                        yield Ok(ev);
                    }
                }
            }
            // Channel closed (transport dropped or subscriber removed).
            yield Err(CoreError::Disconnected);
        };

        Ok(Box::pin(stream))
    }
}

#[async_trait::async_trait(?Send)]
impl Requester for WsTransport {
    async fn request(&self, _req: crate::protocol::Request) -> Result<crate::protocol::Response> {
        Err(CoreError::Transport(
            "WsTransport unary not implemented; use HttpTransport".into(),
        ))
    }
}

impl Connection for WsTransport {
    fn state(&self) -> ConnectionState {
        self.shared.state.get()
    }
}
