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
