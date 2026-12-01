use nx_sync::OpKind;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

const CAPACITY: usize = 64;

#[derive(Default, Clone)]
pub(crate) struct RemoteEvents(
    watch::Sender<Option<Subscription>>,
    watch::Sender<Option<NetworkSubscription>>,
);

#[derive(Clone, Default)]
pub(crate) struct NetworkFilter {
    pub connected: bool,
    pub disconnected: bool,
    pub topic: Option<String>,
}

#[derive(Clone)]
struct NetworkSubscription {
    filter: NetworkFilter,
    sender: mpsc::Sender<NetworkEvent>,
}

pub(crate) enum NetworkEvent {
    Connected(String),
    Disconnected(String),
    Message(Vec<u8>),
}

#[derive(Clone)]
pub(crate) struct Subscription {
    key: Arc<str>,
    sender: mpsc::Sender<u32>,
}

impl RemoteEvents {
    pub(crate) fn subscribe_network(
        &self,
        filter: NetworkFilter,
    ) -> Option<mpsc::Receiver<NetworkEvent>> {
        if !filter.connected && !filter.disconnected && filter.topic.is_none() {
            return None;
        }
        let (sender, receiver) = mpsc::channel(CAPACITY);
        self.1
            .send_replace(Some(NetworkSubscription { filter, sender }));
        Some(receiver)
    }

    pub(crate) fn peer(&self, id: &str, connected: bool) -> bool {
        let subscription = self.1.borrow();
        let Some(sub) = subscription.as_ref() else {
            return false;
        };
        if !(if connected {
            sub.filter.connected
        } else {
            sub.filter.disconnected
        }) {
            return false;
        }
        if id.len() > 8192 {
            return true;
        }
        let event = if connected {
            NetworkEvent::Connected(id.to_owned())
        } else {
            NetworkEvent::Disconnected(id.to_owned())
        };
        matches!(
            sub.sender.try_send(event),
            Err(mpsc::error::TrySendError::Full(_))
        )
    }

    pub(crate) fn message(&self, topic: &str, payload: Vec<u8>) -> bool {
        let subscription = self.1.borrow();
        let Some(sub) = subscription.as_ref() else {
            return false;
        };
        sub.filter.topic.as_deref() == Some(topic)
            && matches!(
                sub.sender.try_send(NetworkEvent::Message(payload)),
                Err(mpsc::error::TrySendError::Full(_))
            )
    }
    pub(crate) fn subscribe(&self, key: String) -> mpsc::Receiver<u32> {
        let (sender, receiver) = mpsc::channel(CAPACITY);
        self.0.send_replace(Some(Subscription {
            key: key.into(),
            sender,
        }));
        receiver
    }

    pub(crate) fn close(&self) {
        self.1.send_replace(None);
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

    #[tokio::test]
    async fn guest_ingress_never_waits_for_replica_or_replays_before_subscription() {
        use nx_net::{Node, NodeConfig, NodeEvent};
        use nx_sync::NodeId;
        use tokio::time::{Duration, timeout};
        let events = RemoteEvents::default();
        let sink = events.clone();
        let (seen, mut read) = mpsc::channel(1);
        let server_id = NodeId::new("server");
        let mut server = Node::new(
            NodeConfig::new(server_id.clone(), "127.0.0.1:0").with_event_channel_capacity(1),
        );
        server.set_guest_message_sink(move |topic, bytes| {
            assert!(!sink.message(topic, bytes));
            seen.try_send(()).unwrap();
        });
        let mut replica = server.take_event_receiver().unwrap();
        let addr = server.start_listener().await.unwrap().to_string();
        let client = Node::new(NodeConfig::new(NodeId::new("client"), "127.0.0.1:0"));
        client.connect_to_peer(&addr).await.unwrap();
        let send = |value| {
            let client = &client;
            let id = &server_id;
            async move {
                let frame = client
                    .prepare_guest_message(id, "topic".into(), vec![value])
                    .await
                    .unwrap();
                client.send_prepared_frame(frame).await.unwrap();
            }
        };
        send(1).await;
        timeout(Duration::from_secs(3), read.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replica.capacity(), 0);
        let mut guest = events
            .subscribe_network(NetworkFilter {
                topic: Some("topic".into()),
                ..Default::default()
            })
            .unwrap();
        send(2).await;
        timeout(Duration::from_secs(3), read.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(guest.try_recv(), Ok(NetworkEvent::Message(bytes)) if bytes == [2]));
        assert!(guest.try_recv().is_err());
        assert!(matches!(
            replica.try_recv(),
            Ok(NodeEvent::PeerConnected { .. })
        ));
        assert!(replica.try_recv().is_err());
        client.shutdown().await;
        server.shutdown().await;
    }

    #[test]
    fn network_queue_filters_before_admission_and_drops_only_incoming() {
        let events = RemoteEvents::default();
        let mut receiver = events
            .subscribe_network(NetworkFilter {
                connected: false,
                disconnected: true,
                topic: Some("exact".into()),
            })
            .unwrap();
        for _ in 0..CAPACITY {
            assert!(!events.peer("unused", true));
            assert!(!events.message("exact-other", vec![]));
        }
        for value in 0..CAPACITY as u8 {
            assert!(!events.message("exact", vec![value]));
        }
        assert!(events.peer("last", false));
        for value in 0..CAPACITY as u8 {
            assert!(
                matches!(receiver.try_recv(),Ok(NetworkEvent::Message(bytes)) if bytes == [value])
            );
        }
        events.close();
        assert!(!events.message("exact", vec![]));
        assert!(receiver.try_recv().is_err());
    }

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
