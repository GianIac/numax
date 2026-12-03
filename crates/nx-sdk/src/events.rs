/// Stable callback IDs, independent of the wire representation of an operation.
#[repr(u32)]
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RemoteOpKind {
    GCounterIncrement = 1,
    PNCounterIncrement = 2,
    PNCounterDecrement = 3,
    LwwRegisterSet = 4,
    LwwMapSet = 5,
    LwwMapRemove = 6,
    ORSetAdd = 7,
    ORSetRemove = 8,
    RgaInsert = 9,
    RgaDelete = 10,
}

impl TryFrom<u32> for RemoteOpKind {
    type Error = ();

    fn try_from(id: u32) -> Result<Self, Self::Error> {
        Ok(match id {
            1 => Self::GCounterIncrement,
            2 => Self::PNCounterIncrement,
            3 => Self::PNCounterDecrement,
            4 => Self::LwwRegisterSet,
            5 => Self::LwwMapSet,
            6 => Self::LwwMapRemove,
            7 => Self::ORSetAdd,
            8 => Self::ORSetRemove,
            9 => Self::RgaInsert,
            10 => Self::RgaDelete,
            _ => return Err(()),
        })
    }
}

/// Subscribe a reactive module to new remote operations on one exact UTF-8 key.
#[macro_export]
macro_rules! on_remote_op {
    ($key:expr, $handler:path) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn nx_remote_op_key() -> u64 {
            let key: &'static str = const { $key };
            ((key.as_ptr() as u32 as u64) << 32) | key.len() as u64
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn on_remote_op(kind: u32) {
            if let Ok(kind) =
                <$crate::events::RemoteOpKind as ::core::convert::TryFrom<u32>>::try_from(kind)
            {
                $handler(const { $key }, kind);
            }
        }
    };
}

#[doc(hidden)]
pub fn read_event(len: u32) -> Option<crate::__alloc::vec::Vec<u8>> {
    if len > 16384 {
        return None;
    }
    let mut bytes = crate::__alloc::vec![0; len as usize];
    let read = unsafe { crate::ffi::event_read(bytes.as_mut_ptr() as u32, len) };
    (read == len as i32).then_some(bytes)
}

#[macro_export]
macro_rules! on_tick {
    ($period:expr, $handler:path) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn nx_tick_period_ms() -> u32 {
            const { $period }
        }
        #[unsafe(no_mangle)]
        pub extern "C" fn on_tick(elapsed: u64) {
            $handler(elapsed);
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __nx_peer_callback {
    ($name:ident, $handler:path) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $name(len: u32) {
            if let Some(bytes) = $crate::events::read_event(len)
                && let Ok(peer) = ::core::str::from_utf8(&bytes)
            {
                $handler(peer);
            }
        }
    };
}

#[macro_export]
macro_rules! on_peer_connected {
    ($handler:path) => {
        $crate::__nx_peer_callback!(on_peer_connected, $handler);
    };
}

#[macro_export]
macro_rules! on_peer_disconnected {
    ($handler:path) => {
        $crate::__nx_peer_callback!(on_peer_disconnected, $handler);
    };
}

#[macro_export]
macro_rules! on_message {
    ($topic:expr, $handler:path) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn nx_message_topic() -> u64 {
            let topic: &'static str = const { $topic };
            ((topic.as_ptr() as u32 as u64) << 32) | topic.len() as u64
        }
        #[unsafe(no_mangle)]
        pub extern "C" fn on_message(len: u32) {
            if let Some(bytes) = $crate::events::read_event(len) {
                $handler(const { $topic }, &bytes);
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_ids_roundtrip_and_unknown_ids_are_rejected() {
        for id in 1..=10 {
            assert_eq!(RemoteOpKind::try_from(id).unwrap() as u32, id);
        }
        assert!(RemoteOpKind::try_from(0).is_err());
        assert!(RemoteOpKind::try_from(11).is_err());
    }
}
