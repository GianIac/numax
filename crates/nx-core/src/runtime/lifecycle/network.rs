use super::{GuestCall, HostState};
use crate::remote_events::{NetworkEvent, NetworkFilter};
use anyhow::{Context, Result, ensure};
use wasmtime::{Instance, Store, TypedFunc};

pub(super) struct Callbacks {
    pub filter: NetworkFilter,
    connected: Option<TypedFunc<u32, ()>>,
    disconnected: Option<TypedFunc<u32, ()>>,
    message: Option<TypedFunc<u32, ()>>,
}

impl Callbacks {
    pub async fn resolve(instance: &Instance, store: &mut Store<HostState>) -> Result<Self> {
        let mut optional = |name| -> Result<_> {
            instance
                .get_export(&mut *store, name)
                .map(|_| {
                    instance
                        .get_typed_func::<u32, ()>(&mut *store, name)
                        .map_err(|error| anyhow::anyhow!("expected {name}: (i32) -> (): {error}"))
                })
                .transpose()
        };
        let connected = optional("on_peer_connected")?;
        let disconnected = optional("on_peer_disconnected")?;
        let message = optional("on_message")?;
        let descriptor = instance.get_export(&mut *store, "nx_message_topic");
        ensure!(
            descriptor.is_some() == message.is_some(),
            "on_message requires nx_message_topic and vice versa"
        );
        let topic = if message.is_some() {
            let descriptor = instance
                .get_typed_func::<(), u64>(&mut *store, "nx_message_topic")
                .map_err(|error| anyhow::anyhow!("invalid nx_message_topic: {error}"))?
                .call_async(&mut *store, ())
                .await
                .map_err(|error| anyhow::anyhow!("nx_message_topic failed: {error}"))?;
            let len = descriptor as u32 as usize;
            ensure!(
                (1..=nx_net::MAX_GUEST_TOPIC).contains(&len),
                "invalid guest topic size"
            );
            let memory = instance
                .get_memory(&mut *store, "memory")
                .context("missing guest memory")?;
            let bytes = memory
                .data(store)
                .get((descriptor >> 32) as usize..)
                .and_then(|tail| tail.get(..len))
                .context("topic outside guest memory")?;
            Some(
                std::str::from_utf8(bytes)
                    .context("topic must be UTF-8")?
                    .to_owned(),
            )
        } else {
            None
        };
        Ok(Self {
            filter: NetworkFilter {
                connected: connected.is_some(),
                disconnected: disconnected.is_some(),
                topic,
            },
            connected,
            disconnected,
            message,
        })
    }

    pub fn call(&self, event: NetworkEvent) -> Option<GuestCall> {
        let (name, function, bytes) = match event {
            NetworkEvent::Connected(id) => (
                "on_peer_connected",
                self.connected.as_ref()?,
                id.into_bytes(),
            ),
            NetworkEvent::Disconnected(id) => (
                "on_peer_disconnected",
                self.disconnected.as_ref()?,
                id.into_bytes(),
            ),
            NetworkEvent::Message(payload) => ("on_message", self.message.as_ref()?, payload),
        };
        Some(GuestCall::Network(name, function.clone(), bytes))
    }
}
