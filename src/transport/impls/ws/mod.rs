//! `WsTransport`: event subscriptions over a WebSocket, multiplexed with `Frame`.

use crate::error::{CoreError, Result};
use crate::protocol::{Event, Topic};
use crate::transport::frame::Frame;
use crate::transport::{Connection, ConnectionState, EventStream, Requester, Subscriber};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

pub struct WsTransport {
    #[allow(dead_code)]
    url: String,
    tx: mpsc::UnboundedSender<Frame>,
    events: Arc<tokio::sync::broadcast::Sender<Event>>,
    state: Arc<Mutex<ConnectionState>>,
}

impl WsTransport {
    pub async fn connect(url: impl Into<String>) -> Result<Self> {
        let url = url.into();
        let (ws, _) = tokio_tungstenite::connect_async(&url).await
            .map_err(|e| CoreError::Transport(format!("ws connect: {e}")))?;
        let (mut writer, mut reader) = ws.split();
        let (tx, mut rx) = mpsc::unbounded_channel::<Frame>();
        let (ev_tx, _) = tokio::sync::broadcast::channel::<Event>(256);
        let ev_tx = Arc::new(ev_tx);
        let state = Arc::new(Mutex::new(ConnectionState::Connected));

        // writer task: receives Frame values, serialises, sends over the socket
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let txt = serde_json::to_string(&frame).unwrap();
                if writer.send(Message::Text(txt.into())).await.is_err() {
                    break;
                }
            }
        });

        // reader task: deserialises incoming frames, fans out Event frames
        let ev_tx2 = ev_tx.clone();
        tokio::spawn(async move {
            while let Some(Ok(msg)) = reader.next().await {
                if let Message::Text(txt) = msg {
                    if let Ok(Frame::Event(ev)) = serde_json::from_str::<Frame>(&txt) {
                        let _ = ev_tx2.send(ev);
                    }
                }
            }
        });

        Ok(Self { url, tx, events: ev_tx, state })
    }
}

#[async_trait]
impl Subscriber for WsTransport {
    async fn subscribe(&self, topic: &Topic) -> Result<EventStream> {
        self.tx.send(Frame::Subscribe { topic: topic.clone() })
            .map_err(|_| CoreError::Disconnected)?;
        let mut rx = self.events.subscribe();
        let want = topic.clone();
        let stream = async_stream::stream! {
            loop {
                match rx.recv().await {
                    Ok(ev) if ev.topic == want => yield Ok(ev),
                    Ok(_) => continue,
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
        Err(CoreError::Transport("WsTransport unary not implemented; use HttpTransport".into()))
    }
}

impl Connection for WsTransport {
    fn state(&self) -> ConnectionState {
        *self.state.lock().unwrap()
    }
}
