use nx_sync::OpKind;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

const CAPACITY: usize = 64;

#[derive(Default, Clone)]
pub(crate) struct RemoteEvents(watch::Sender<Option<Subscription>>);

#[derive(Clone)]
pub(crate) struct Subscription {
    key: Arc<str>,
    sender: mpsc::Sender<u32>,
}

impl RemoteEvents {
    pub(crate) fn subscribe(&self, key: String) -> mpsc::Receiver<u32> {
        let (sender, receiver) = mpsc::channel(CAPACITY);
        self.0.send_replace(Some(Subscription {
            key: key.into(),
            sender,
        }));
        receiver
    }

    pub(crate) fn close(&self) {
        self.0.send_replace(None);
    }

    pub(crate) fn current(&self) -> Option<Subscription> {
        self.0.borrow().clone()
    }
}

impl Subscription {
    pub(crate) fn matching_kind(&self, kind: &OpKind) -> Option<u32> {
        let (key, id) = match kind {
            OpKind::GCounterIncrement { key, .. } => (key, 1),
            OpKind::PNCounterIncrement { key, .. } => (key, 2),
            OpKind::PNCounterDecrement { key, .. } => (key, 3),
            OpKind::LwwRegisterSet { key, .. } => (key, 4),
            OpKind::LwwMapSet { key, .. } => (key, 5),
            OpKind::LwwMapRemove { key, .. } => (key, 6),
            OpKind::ORSetAdd { key, .. } => (key, 7),
            OpKind::ORSetRemove { key, .. } => (key, 8),
            OpKind::RgaInsert { key, .. } => (key, 9),
            OpKind::RgaDelete { key, .. } => (key, 10),
        };
        (key.as_str() == self.key.as_ref()).then_some(id)
    }

    pub(crate) fn enqueue(&self, kind: u32) -> bool {
        matches!(
            self.sender.try_send(kind),
            Err(mpsc::error::TrySendError::Full(_))
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_queue_drops_incoming_event_and_preserves_order() {
        let events = RemoteEvents::default();
        let mut receiver = events.subscribe("key".into());
        let subscription = events.current().unwrap();
        for id in 0..CAPACITY as u32 {
            assert!(!subscription.enqueue(id));
        }
        assert!(subscription.enqueue(100));
        for id in 0..CAPACITY as u32 {
            assert_eq!(receiver.try_recv().unwrap(), id);
        }
        assert!(receiver.try_recv().is_err());
    }
}
