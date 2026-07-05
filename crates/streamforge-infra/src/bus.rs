//! A broadcast event bus implementing both write-side [`EventSink`] and
//! read-side [`StreamEventStream`] (CQRS), backed by a Tokio broadcast channel.

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::StreamExt;
use streamforge_core::{EventSink, StreamEvent, StreamEventStream};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

/// An in-process broadcast bus.
#[derive(Clone)]
pub struct BroadcastEventBus {
    tx: broadcast::Sender<StreamEvent>,
}

impl BroadcastEventBus {
    /// Creates a bus with the given per-subscriber buffer capacity.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (tx, _rx) = broadcast::channel(capacity.max(1));
        Self { tx }
    }

    /// Current number of active subscribers.
    #[must_use]
    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

impl Default for BroadcastEventBus {
    fn default() -> Self {
        Self::new(1024)
    }
}

#[async_trait]
impl EventSink for BroadcastEventBus {
    async fn publish(&self, event: StreamEvent) {
        // A send error only means there are no subscribers; not fatal.
        let _ = self.tx.send(event);
    }
}

impl StreamEventStream for BroadcastEventBus {
    fn subscribe(&self) -> BoxStream<'static, StreamEvent> {
        BroadcastStream::new(self.tx.subscribe())
            .filter_map(|r| async move { r.ok() })
            .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[tokio::test]
    async fn publish_reaches_subscriber() {
        let bus = BroadcastEventBus::new(8);
        let mut stream = bus.subscribe();
        bus.publish(StreamEvent::BatchAccepted {
            count: 2,
            at: Utc::now(),
        })
        .await;
        let evt = stream.next().await.unwrap();
        assert_eq!(evt.kind(), "batch_accepted");
    }

    #[tokio::test]
    async fn publish_without_subscribers_is_ok() {
        let bus = BroadcastEventBus::new(8);
        assert_eq!(bus.subscriber_count(), 0);
        bus.publish(StreamEvent::BatchRejected {
            reason: "throttled".into(),
            at: Utc::now(),
        })
        .await;
    }
}
