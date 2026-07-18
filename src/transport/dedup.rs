//! Stream adapter that filters events to a topic and deduplicates by sequence
//! number, yielding only strictly-increasing `seq` values.
//!
//! Both the native WS transport (tokio broadcast → async-stream adapter) and the
//! wasm WS transport (futures mpsc → already a Stream) route their receiver
//! through `dedup_by_seq` so the logic lives in exactly one place.

use crate::error::Result;
use crate::protocol::{Event, Seq, Topic};
use futures::Stream;

/// Wrap `stream` so that only events matching `topic` are surfaced, and only
/// when their `seq` is strictly greater than the previous yielded `seq`.
///
/// Any event whose `seq` is ≤ the last seen `seq` is silently dropped (handles
/// at-least-once delivery / reconnect replays). Gaps (e.g. seq jumps from 1→3)
/// are tolerated — the missing seq 2 is simply never present in the stream.
pub fn dedup_by_seq<S>(stream: S, topic: Topic) -> impl Stream<Item = Result<Event>>
where
    S: Stream<Item = Result<Event>>,
{
    async_stream::stream! {
        let mut last_seq: Option<Seq> = None;
        futures::pin_mut!(stream);
        loop {
            let item = futures::StreamExt::next(&mut stream).await;
            match item {
                None => break,
                Some(Err(e)) => {
                    yield Err(e);
                    break;
                }
                Some(Ok(ev)) => {
                    if ev.topic != topic {
                        continue;
                    }
                    if last_seq.is_none_or(|ls| ev.seq > ls) {
                        last_seq = Some(ev.seq);
                        yield Ok(ev);
                    }
                    // else: duplicate / older seq — drop silently
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CoreError;
    use crate::protocol::{Event, Seq, Topic};
    use futures::StreamExt;

    fn make_event(topic: &Topic, seq: u64) -> Event {
        Event { topic: topic.clone(), seq: Seq(seq), payload: serde_json::json!(seq) }
    }

    fn wrap(events: Vec<Event>, topic: Topic) -> impl Stream<Item = Result<Event>> {
        let items: Vec<Result<Event>> = events.into_iter().map(Ok).collect();
        let raw = futures::stream::iter(items);
        dedup_by_seq(raw, topic)
    }

    #[tokio::test]
    async fn in_order_yields_all() {
        let t = Topic::new("metrics.cpu");
        let events = vec![
            make_event(&t, 1),
            make_event(&t, 2),
            make_event(&t, 3),
        ];
        let result: Vec<_> = wrap(events, t).collect().await;
        let seqs: Vec<u64> = result.iter().map(|r| r.as_ref().unwrap().seq.0).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn duplicate_seq_is_dropped() {
        let t = Topic::new("metrics.cpu");
        let events = vec![
            make_event(&t, 1),
            make_event(&t, 1), // duplicate — should be dropped
            make_event(&t, 2),
        ];
        let result: Vec<_> = wrap(events, t).collect().await;
        let seqs: Vec<u64> = result.iter().map(|r| r.as_ref().unwrap().seq.0).collect();
        assert_eq!(seqs, vec![1, 2]);
    }

    #[tokio::test]
    async fn older_seq_is_dropped() {
        let t = Topic::new("metrics.cpu");
        let events = vec![
            make_event(&t, 5),
            make_event(&t, 3), // older — should be dropped
            make_event(&t, 6),
        ];
        let result: Vec<_> = wrap(events, t).collect().await;
        let seqs: Vec<u64> = result.iter().map(|r| r.as_ref().unwrap().seq.0).collect();
        assert_eq!(seqs, vec![5, 6]);
    }

    #[tokio::test]
    async fn wrong_topic_is_filtered() {
        let want = Topic::new("metrics.cpu");
        let other = Topic::new("metrics.mem");
        let events = vec![
            make_event(&want, 1),
            make_event(&other, 2), // wrong topic — filtered out
            make_event(&want, 3),
        ];
        let result: Vec<_> = wrap(events, want).collect().await;
        let seqs: Vec<u64> = result.iter().map(|r| r.as_ref().unwrap().seq.0).collect();
        assert_eq!(seqs, vec![1, 3]);
    }

    #[tokio::test]
    async fn gap_in_seq_is_tolerated() {
        let t = Topic::new("metrics.cpu");
        let events = vec![
            make_event(&t, 1),
            make_event(&t, 3), // gap: seq 2 is missing — tolerated
            make_event(&t, 5),
        ];
        let result: Vec<_> = wrap(events, t).collect().await;
        let seqs: Vec<u64> = result.iter().map(|r| r.as_ref().unwrap().seq.0).collect();
        assert_eq!(seqs, vec![1, 3, 5]);
    }

    #[tokio::test]
    async fn error_item_is_propagated() {
        let t = Topic::new("metrics.cpu");
        let items: Vec<Result<Event>> = vec![
            Ok(make_event(&t, 1)),
            Err(CoreError::Disconnected),
        ];
        let raw = futures::stream::iter(items);
        let result: Vec<_> = dedup_by_seq(raw, t).collect().await;
        assert_eq!(result.len(), 2);
        assert!(result[0].is_ok());
        assert!(matches!(result[1], Err(CoreError::Disconnected)));
    }
}
