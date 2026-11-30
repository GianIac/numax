use std::time::Duration;

use crate::{NetError, NetResult};
use nx_sync::{NodeId, Op};
use serde::{Deserialize, Serialize};

/// Protocol version.
pub const PROTOCOL_VERSION: u32 = 10;

pub const MAX_GUEST_TOPIC: usize = 128;
pub const MAX_GUEST_PAYLOAD: usize = 16 * 1024;

pub(crate) fn validate_guest_message(topic: &str, payload: &[u8]) -> NetResult<()> {
    if topic.is_empty() || topic.len() > MAX_GUEST_TOPIC || payload.len() > MAX_GUEST_PAYLOAD {
        return Err(NetError::InvalidMessage(
            "invalid guest message size".into(),
        ));
    }
    Ok(())
}

const FORMAT_JSON: u8 = 0x01;
const FORMAT_BINCODE: u8 = 0x02;
const MIB: usize = 1024 * 1024;

/// Wire payload serialization format.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    wincode::SchemaRead,
    wincode::SchemaWrite,
)]
pub enum SerializationFormat {
    Json,
    Bincode,
}

impl SerializationFormat {
    fn to_wire_byte(self) -> u8 {
        match self {
            Self::Json => FORMAT_JSON,
            Self::Bincode => FORMAT_BINCODE,
        }
    }

    fn from_wire_byte(byte: u8) -> NetResult<Self> {
        match byte {
            FORMAT_JSON => Ok(Self::Json),
            FORMAT_BINCODE => Ok(Self::Bincode),
            other => Err(NetError::InvalidMessage(format!(
                "unknown serialization format byte: {other}"
            ))),
        }
    }
}

pub const DEFAULT_SUPPORTED_FORMATS: &[SerializationFormat] =
    &[SerializationFormat::Bincode, SerializationFormat::Json];

/// Size of a History frame using the transport encoder, including the codec
/// byte and four-byte length prefix. Transport payload limits exclude the prefix.
pub fn history_frame_len(
    message: &nx_sync::HistoryMessage,
    format: SerializationFormat,
) -> NetResult<usize> {
    Ok(encode_history_frame(message.clone(), format)?.len())
}

pub(crate) fn encode_history_frame(
    message: nx_sync::HistoryMessage,
    format: SerializationFormat,
) -> NetResult<Vec<u8>> {
    WireMessage {
        kind: WireMessageKind::History { message },
    }
    .to_bytes_with_format(format)
}

/// Structured error sent over the wire before closing or rejecting a request.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, wincode::SchemaRead, wincode::SchemaWrite,
)]
pub enum WireError {
    ProtocolMismatch { expected: u32, got: u32 },
    OpRejected { reason: String },
    RateLimited { retry_after_ms: Option<u64> },
    NotAuthorized { reason: String },
    Internal { reason: String },
}

/// Reconnect behavior implied by a structured wire error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WireRetryPolicy {
    Fatal,
    Retry,
    RetryAfter(Duration),
    RequestFatal,
}

impl WireError {
    pub fn protocol_mismatch(got: u32) -> Self {
        Self::ProtocolMismatch {
            expected: PROTOCOL_VERSION,
            got,
        }
    }

    pub fn retry_policy(&self) -> WireRetryPolicy {
        match self {
            Self::ProtocolMismatch { .. } | Self::NotAuthorized { .. } => WireRetryPolicy::Fatal,
            Self::RateLimited {
                retry_after_ms: Some(retry_after_ms),
            } => WireRetryPolicy::RetryAfter(Duration::from_millis(*retry_after_ms)),
            Self::RateLimited {
                retry_after_ms: None,
            }
            | Self::Internal { .. } => WireRetryPolicy::Retry,
            Self::OpRejected { .. } => WireRetryPolicy::RequestFatal,
        }
    }
}

impl std::fmt::Display for WireError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ProtocolMismatch { expected, got } => {
                write!(
                    formatter,
                    "protocol version mismatch: expected {expected}, got {got}"
                )
            }
            Self::OpRejected { reason } => write!(formatter, "op rejected: {reason}"),
            Self::RateLimited { retry_after_ms } => match retry_after_ms {
                Some(retry_after_ms) => write!(
                    formatter,
                    "rate limited: retry after {retry_after_ms} milliseconds"
                ),
                None => formatter.write_str("rate limited"),
            },
            Self::NotAuthorized { reason } => write!(formatter, "not authorized: {reason}"),
            Self::Internal { reason } => write!(formatter, "internal wire error: {reason}"),
        }
    }
}

/// Message type.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, wincode::SchemaRead, wincode::SchemaWrite,
)]
pub enum MessageKind {
    /// Initial handshake.
    Hello {
        node_id: NodeId,
        #[serde(alias = "version")]
        protocol_version: u32,
        supported_formats: Vec<SerializationFormat>,
        preferred_format: SerializationFormat,
    },

    /// Response to Hello.
    HelloAck {
        node_id: NodeId,
        #[serde(alias = "version")]
        protocol_version: u32,
        selected_format: SerializationFormat,
    },

    /// Send CRDT operations.
    PushOps { ops: Vec<Op> },

    /// Acknowledge ops reception.
    PushOpsAck { received_count: u64 },

    /// Request operations from a certain point.
    /// `since_op_id` is the last known op_id (None = I want everything).
    PullSince { since_op_id: Option<String> },

    /// Ping for keepalive.
    Ping,

    /// Response to Ping.
    Pong,

    /// Structured protocol error.
    Error { error: WireError },
}

/// Complete message with metadata.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, wincode::SchemaRead, wincode::SchemaWrite,
)]
pub struct Message {
    pub kind: MessageKind,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, wincode::SchemaRead, wincode::SchemaWrite,
)]
pub(crate) enum ProtocolWireError {
    ProtocolMismatch { expected: u32, got: u32 },
    OpRejected { reason: String },
    RateLimited { retry_after_ms: Option<u64> },
    NotAuthorized { reason: String },
    Internal { reason: String },
    BootstrapRejected { reason: String },
}

impl std::fmt::Display for ProtocolWireError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BootstrapRejected { reason } => {
                write!(formatter, "bootstrap request rejected: {reason}")
            }
            error => WireError::try_from(error.clone())
                .map_err(|_| std::fmt::Error)?
                .fmt(formatter),
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, wincode::SchemaRead, wincode::SchemaWrite,
)]
pub(crate) enum WireMessageKind {
    Hello {
        node_id: NodeId,
        #[serde(alias = "version")]
        protocol_version: u32,
        supported_formats: Vec<SerializationFormat>,
        preferred_format: SerializationFormat,
    },
    HelloAck {
        node_id: NodeId,
        #[serde(alias = "version")]
        protocol_version: u32,
        selected_format: SerializationFormat,
    },
    PushOps {
        ops: Vec<Op>,
    },
    PushOpsAck {
        received_count: u64,
    },
    PullSince {
        since_op_id: Option<String>,
    },
    Ping,
    Pong,
    Error {
        error: ProtocolWireError,
    },
    BootstrapHello {
        node_id: NodeId,
        protocol_version: u32,
        supported_formats: Vec<SerializationFormat>,
        preferred_format: SerializationFormat,
        cluster_id: String,
        advertised_endpoint: Option<String>,
        max_results: u32,
    },
    BootstrapAck {
        node_id: NodeId,
        protocol_version: u32,
        selected_format: SerializationFormat,
        cluster_id: String,
        candidates: Vec<String>,
        candidate_ttl_ms: u64,
    },
    History {
        message: nx_sync::HistoryMessage,
    },
    ControlHello {
        node_id: NodeId,
        protocol_version: u32,
        supported_formats: Vec<SerializationFormat>,
        preferred_format: SerializationFormat,
        request: crate::ControlRequest,
    },
    ControlAck {
        node_id: NodeId,
        protocol_version: u32,
        selected_format: SerializationFormat,
        reply: crate::ControlReply,
    },
    GuestMessage {
        topic: String,
        payload: Vec<u8>,
    },
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, wincode::SchemaRead, wincode::SchemaWrite,
)]
pub(crate) struct WireMessage {
    pub(crate) kind: WireMessageKind,
}

impl Message {
    pub fn hello(node_id: NodeId) -> Self {
        Self::hello_with_formats(
            node_id,
            DEFAULT_SUPPORTED_FORMATS.to_vec(),
            SerializationFormat::Bincode,
        )
    }

    pub fn hello_with_formats(
        node_id: NodeId,
        supported_formats: Vec<SerializationFormat>,
        preferred_format: SerializationFormat,
    ) -> Self {
        Self {
            kind: MessageKind::Hello {
                node_id,
                protocol_version: PROTOCOL_VERSION,
                supported_formats,
                preferred_format,
            },
        }
    }

    pub fn hello_ack(node_id: NodeId) -> Self {
        Self::hello_ack_with_format(node_id, SerializationFormat::Bincode)
    }

    pub fn hello_ack_with_format(node_id: NodeId, selected_format: SerializationFormat) -> Self {
        Self {
            kind: MessageKind::HelloAck {
                node_id,
                protocol_version: PROTOCOL_VERSION,
                selected_format,
            },
        }
    }

    pub fn push_ops(ops: Vec<Op>) -> Self {
        Self {
            kind: MessageKind::PushOps { ops },
        }
    }

    pub fn push_ops_ack(received_count: usize) -> Self {
        Self {
            kind: MessageKind::PushOpsAck {
                received_count: received_count as u64,
            },
        }
    }

    pub fn pull_since(since_op_id: Option<String>) -> Self {
        Self {
            kind: MessageKind::PullSince { since_op_id },
        }
    }

    pub fn ping() -> Self {
        Self {
            kind: MessageKind::Ping,
        }
    }

    pub fn pong() -> Self {
        Self {
            kind: MessageKind::Pong,
        }
    }

    pub fn wire_error(error: WireError) -> Self {
        Self {
            kind: MessageKind::Error { error },
        }
    }

    /// Serialize to bytes using the default production wire format.
    pub fn to_bytes(&self) -> NetResult<Vec<u8>> {
        self.to_bytes_with_format(SerializationFormat::Bincode)
    }

    /// Serialize to bytes using the JSON debug wire format.
    pub fn to_json_bytes(&self) -> NetResult<Vec<u8>> {
        self.to_bytes_with_format(SerializationFormat::Json)
    }

    /// Serialize to bytes (length-prefixed format byte + payload).
    pub fn to_bytes_with_format(&self, format: SerializationFormat) -> NetResult<Vec<u8>> {
        encode_frame(
            format,
            || serde_json::to_vec(self).map_err(NetError::from),
            || {
                Ok(wincode::config::serialize(
                    self,
                    wincode::config::Configuration::default().disable_preallocation_size_limit(),
                )?)
            },
        )
    }

    /// Deserialize from bytes without the length prefix.
    pub fn from_bytes(bytes: &[u8]) -> NetResult<Self> {
        let (_, msg) = Self::from_bytes_with_format(bytes)?;
        Ok(msg)
    }

    /// Deserialize from bytes without the length prefix, returning the detected format.
    pub fn from_bytes_with_format(bytes: &[u8]) -> NetResult<(SerializationFormat, Self)> {
        decode_frame(
            bytes,
            |payload| serde_json::from_slice(payload),
            deserialize_binary_message,
        )
    }
}

impl WireMessage {
    pub(crate) fn bootstrap_hello(
        node_id: NodeId,
        supported_formats: Vec<SerializationFormat>,
        preferred_format: SerializationFormat,
        cluster_id: String,
        advertised_endpoint: Option<String>,
        max_results: u32,
    ) -> Self {
        Self {
            kind: WireMessageKind::BootstrapHello {
                node_id,
                protocol_version: PROTOCOL_VERSION,
                supported_formats,
                preferred_format,
                cluster_id,
                advertised_endpoint,
                max_results,
            },
        }
    }

    pub(crate) fn bootstrap_ack(
        node_id: NodeId,
        selected_format: SerializationFormat,
        cluster_id: String,
        candidates: Vec<String>,
        candidate_ttl_ms: u64,
    ) -> Self {
        Self {
            kind: WireMessageKind::BootstrapAck {
                node_id,
                protocol_version: PROTOCOL_VERSION,
                selected_format,
                cluster_id,
                candidates,
                candidate_ttl_ms,
            },
        }
    }

    pub(crate) fn wire_error(error: ProtocolWireError) -> Self {
        Self {
            kind: WireMessageKind::Error { error },
        }
    }

    pub(crate) fn to_bytes_with_format(&self, format: SerializationFormat) -> NetResult<Vec<u8>> {
        self.validate_control()?;
        let bytes = encode_frame(
            format,
            || serde_json::to_vec(self).map_err(NetError::from),
            || {
                Ok(wincode::config::serialize(
                    self,
                    wincode::config::Configuration::default().disable_preallocation_size_limit(),
                )?)
            },
        )?;
        if self.is_control() {
            validate_payload_len(bytes.len() - 4, crate::MAX_CONTROL_FRAME)?;
        }
        Ok(bytes)
    }

    pub(crate) fn from_bytes_with_format(bytes: &[u8]) -> NetResult<(SerializationFormat, Self)> {
        let (format, message): (_, Self) = decode_frame(
            bytes,
            |payload| serde_json::from_slice(payload),
            deserialize_binary_wire_message,
        )?;
        if message.is_control() {
            validate_payload_len(bytes.len(), crate::MAX_CONTROL_FRAME)?;
        }
        message.validate_control()?;
        Ok((format, message))
    }

    fn is_control(&self) -> bool {
        matches!(
            self.kind,
            WireMessageKind::ControlHello { .. } | WireMessageKind::ControlAck { .. }
        )
    }

    fn validate_control(&self) -> NetResult<()> {
        match &self.kind {
            WireMessageKind::ControlHello {
                request,
                supported_formats,
                ..
            } => {
                if supported_formats.is_empty() || supported_formats.len() > 2 {
                    return Err(NetError::InvalidMessage("invalid control formats".into()));
                }
                request.validate()
            }
            WireMessageKind::ControlAck { reply, .. } => reply.validate(),
            _ => Ok(()),
        }
    }
}

impl From<WireError> for ProtocolWireError {
    fn from(error: WireError) -> Self {
        match error {
            WireError::ProtocolMismatch { expected, got } => {
                Self::ProtocolMismatch { expected, got }
            }
            WireError::OpRejected { reason } => Self::OpRejected { reason },
            WireError::RateLimited { retry_after_ms } => Self::RateLimited { retry_after_ms },
            WireError::NotAuthorized { reason } => Self::NotAuthorized { reason },
            WireError::Internal { reason } => Self::Internal { reason },
        }
    }
}

impl TryFrom<ProtocolWireError> for WireError {
    type Error = NetError;

    fn try_from(error: ProtocolWireError) -> Result<Self, Self::Error> {
        match error {
            ProtocolWireError::ProtocolMismatch { expected, got } => {
                Ok(Self::ProtocolMismatch { expected, got })
            }
            ProtocolWireError::OpRejected { reason } => Ok(Self::OpRejected { reason }),
            ProtocolWireError::RateLimited { retry_after_ms } => {
                Ok(Self::RateLimited { retry_after_ms })
            }
            ProtocolWireError::NotAuthorized { reason } => Ok(Self::NotAuthorized { reason }),
            ProtocolWireError::Internal { reason } => Ok(Self::Internal { reason }),
            ProtocolWireError::BootstrapRejected { .. } => Err(NetError::InvalidMessage(
                "bootstrap wire errors are not public protocol messages".into(),
            )),
        }
    }
}

impl From<Message> for WireMessage {
    fn from(message: Message) -> Self {
        let kind = match message.kind {
            MessageKind::Hello {
                node_id,
                protocol_version,
                supported_formats,
                preferred_format,
            } => WireMessageKind::Hello {
                node_id,
                protocol_version,
                supported_formats,
                preferred_format,
            },
            MessageKind::HelloAck {
                node_id,
                protocol_version,
                selected_format,
            } => WireMessageKind::HelloAck {
                node_id,
                protocol_version,
                selected_format,
            },
            MessageKind::PushOps { ops } => WireMessageKind::PushOps { ops },
            MessageKind::PushOpsAck { received_count } => {
                WireMessageKind::PushOpsAck { received_count }
            }
            MessageKind::PullSince { since_op_id } => WireMessageKind::PullSince { since_op_id },
            MessageKind::Ping => WireMessageKind::Ping,
            MessageKind::Pong => WireMessageKind::Pong,
            MessageKind::Error { error } => WireMessageKind::Error {
                error: error.into(),
            },
        };
        Self { kind }
    }
}

impl TryFrom<WireMessage> for Message {
    type Error = NetError;

    fn try_from(message: WireMessage) -> Result<Self, Self::Error> {
        let kind = match message.kind {
            WireMessageKind::Hello {
                node_id,
                protocol_version,
                supported_formats,
                preferred_format,
            } => MessageKind::Hello {
                node_id,
                protocol_version,
                supported_formats,
                preferred_format,
            },
            WireMessageKind::HelloAck {
                node_id,
                protocol_version,
                selected_format,
            } => MessageKind::HelloAck {
                node_id,
                protocol_version,
                selected_format,
            },
            WireMessageKind::PushOps { ops } => MessageKind::PushOps { ops },
            WireMessageKind::PushOpsAck { received_count } => {
                MessageKind::PushOpsAck { received_count }
            }
            WireMessageKind::PullSince { since_op_id } => MessageKind::PullSince { since_op_id },
            WireMessageKind::Ping => MessageKind::Ping,
            WireMessageKind::Pong => MessageKind::Pong,
            WireMessageKind::Error { error } => MessageKind::Error {
                error: error.try_into()?,
            },
            WireMessageKind::BootstrapHello { .. }
            | WireMessageKind::BootstrapAck { .. }
            | WireMessageKind::History { .. }
            | WireMessageKind::GuestMessage { .. }
            | WireMessageKind::ControlHello { .. }
            | WireMessageKind::ControlAck { .. } => {
                return Err(NetError::InvalidMessage(
                    "bootstrap wire messages are not public protocol messages".into(),
                ));
            }
        };
        Ok(Self { kind })
    }
}

fn encode_frame(
    format: SerializationFormat,
    json: impl FnOnce() -> NetResult<Vec<u8>>,
    binary: impl FnOnce() -> NetResult<Vec<u8>>,
) -> NetResult<Vec<u8>> {
    let payload = match format {
        SerializationFormat::Json => json()?,
        SerializationFormat::Bincode => binary()?,
    };
    let len = payload
        .len()
        .checked_add(1)
        .and_then(|len| u32::try_from(len).ok())
        .ok_or_else(|| NetError::InvalidMessage("message payload exceeds u32".to_string()))?;
    let mut buffer = Vec::with_capacity(4 + 1 + payload.len());
    buffer.extend_from_slice(&len.to_be_bytes());
    buffer.push(format.to_wire_byte());
    buffer.extend_from_slice(&payload);
    Ok(buffer)
}

fn decode_frame<T>(
    bytes: &[u8],
    json: impl FnOnce(&[u8]) -> Result<T, serde_json::Error>,
    binary: impl FnOnce(&[u8]) -> Result<T, wincode::ReadError>,
) -> NetResult<(SerializationFormat, T)> {
    let Some((&format_byte, payload)) = bytes.split_first() else {
        return Err(NetError::InvalidMessage(
            "message payload is missing serialization format byte".to_string(),
        ));
    };
    let format = SerializationFormat::from_wire_byte(format_byte)?;
    let message = match format {
        SerializationFormat::Json => json(payload)?,
        SerializationFormat::Bincode => binary(payload)?,
    };
    Ok((format, message))
}

pub(crate) fn validate_payload_len(len: usize, limit: usize) -> NetResult<()> {
    if len > limit {
        return Err(NetError::MessageTooLarge { len, limit });
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BinaryPreallocationLimit {
    Limit4MiB,
    Limit16MiB,
    Limit64MiB,
    Limit256MiB,
    Limit1024MiB,
    Disabled,
}

fn select_binary_preallocation_limit(declared_len: usize) -> BinaryPreallocationLimit {
    if declared_len <= 4 * MIB {
        BinaryPreallocationLimit::Limit4MiB
    } else if declared_len <= 16 * MIB {
        BinaryPreallocationLimit::Limit16MiB
    } else if declared_len <= 64 * MIB {
        BinaryPreallocationLimit::Limit64MiB
    } else if declared_len <= 256 * MIB {
        BinaryPreallocationLimit::Limit256MiB
    } else if declared_len <= 1024 * MIB {
        BinaryPreallocationLimit::Limit1024MiB
    } else {
        BinaryPreallocationLimit::Disabled
    }
}

macro_rules! binary_deserializer {
    ($name:ident, $message:ty) => {
        fn $name(payload: &[u8]) -> Result<$message, wincode::ReadError> {
            macro_rules! with_limit {
                ($limit:expr) => {
                    wincode::config::deserialize_exact(
                        payload,
                        wincode::config::Configuration::default()
                            .with_preallocation_size_limit::<$limit>(),
                    )
                };
            }

            match select_binary_preallocation_limit(payload.len()) {
                BinaryPreallocationLimit::Limit4MiB => with_limit!({ 4 * MIB }),
                BinaryPreallocationLimit::Limit16MiB => with_limit!({ 16 * MIB }),
                BinaryPreallocationLimit::Limit64MiB => with_limit!({ 64 * MIB }),
                BinaryPreallocationLimit::Limit256MiB => with_limit!({ 256 * MIB }),
                BinaryPreallocationLimit::Limit1024MiB => with_limit!({ 1024 * MIB }),
                BinaryPreallocationLimit::Disabled => wincode::config::deserialize_exact(
                    payload,
                    wincode::config::Configuration::default().disable_preallocation_size_limit(),
                ),
            }
        }
    };
}

binary_deserializer!(deserialize_binary_message, Message);
binary_deserializer!(deserialize_binary_wire_message, WireMessage);

#[cfg(test)]
mod tests {
    #[test]
    fn guest_frame_roundtrips_both_codecs_and_enforces_exact_limits() {
        let topic = "x".repeat(MAX_GUEST_TOPIC);
        let payload = vec![255; MAX_GUEST_PAYLOAD];
        assert!(validate_guest_message(&topic, &payload).is_ok());
        for format in [SerializationFormat::Json, SerializationFormat::Bincode] {
            let frame = WireMessage {
                kind: WireMessageKind::GuestMessage {
                    topic: topic.clone(),
                    payload: payload.clone(),
                },
            };
            let bytes = frame.to_bytes_with_format(format).unwrap();
            assert_eq!(
                u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize,
                bytes.len() - 4
            );
            assert_eq!(
                WireMessage::from_bytes_with_format(&bytes[4..]).unwrap(),
                (format, frame)
            );
        }
        assert!(validate_guest_message("", &[]).is_err());
        assert!(validate_guest_message(&(topic + "x"), &[]).is_err());
        assert!(validate_guest_message("x", &[0; MAX_GUEST_PAYLOAD + 1]).is_err());
    }
    use super::*;
    use nx_sync::{OpId, OpKind};

    #[test]
    fn binary_preallocation_limit_boundaries() {
        use BinaryPreallocationLimit::{
            Disabled, Limit4MiB, Limit16MiB, Limit64MiB, Limit256MiB, Limit1024MiB,
        };

        let cases = [
            (4 * MIB, Limit4MiB),
            (4 * MIB + 1, Limit16MiB),
            (16 * MIB, Limit16MiB),
            (16 * MIB + 1, Limit64MiB),
            (64 * MIB, Limit64MiB),
            (64 * MIB + 1, Limit256MiB),
            (256 * MIB, Limit256MiB),
            (256 * MIB + 1, Limit1024MiB),
            (1024 * MIB, Limit1024MiB),
            (1024 * MIB + 1, Disabled),
        ];

        for (declared_len, expected) in cases {
            assert_eq!(
                select_binary_preallocation_limit(declared_len),
                expected,
                "unexpected pre-allocation limit for {declared_len} bytes"
            );
        }
    }

    fn legacy_protocol_v5_messages() -> Vec<Message> {
        let origin = NodeId::new("node-a");
        let ops = vec![
            Op {
                id: OpId::new("op-1"),
                origin: origin.clone(),
                kind: OpKind::GCounterIncrement {
                    key: "counter".into(),
                    increment: 7,
                },
            },
            Op {
                id: OpId::new("op-2"),
                origin: origin.clone(),
                kind: OpKind::PNCounterIncrement {
                    key: "inventory".into(),
                    increment: 3,
                },
            },
            Op {
                id: OpId::new("op-3"),
                origin: origin.clone(),
                kind: OpKind::PNCounterDecrement {
                    key: "inventory".into(),
                    decrement: 2,
                },
            },
            Op {
                id: OpId::new("op-4"),
                origin: origin.clone(),
                kind: OpKind::LwwRegisterSet {
                    key: "status".into(),
                    value: b"ready".to_vec(),
                    timestamp_ms: 42,
                },
            },
            Op {
                id: OpId::new("op-5"),
                origin: origin.clone(),
                kind: OpKind::LwwMapSet {
                    key: "settings".into(),
                    field: "theme".into(),
                    value: b"dark".to_vec(),
                    timestamp_ms: 43,
                },
            },
            Op {
                id: OpId::new("op-6"),
                origin: origin.clone(),
                kind: OpKind::LwwMapRemove {
                    key: "settings".into(),
                    field: "theme".into(),
                    timestamp_ms: 44,
                },
            },
            Op {
                id: OpId::new("op-7"),
                origin: origin.clone(),
                kind: OpKind::ORSetAdd {
                    key: "tags".into(),
                    element: "rust".into(),
                    tag: "tag-1".into(),
                },
            },
            Op {
                id: OpId::new("op-8"),
                origin: origin.clone(),
                kind: OpKind::ORSetRemove {
                    key: "tags".into(),
                    element: "rust".into(),
                    observed_tags: vec!["tag-1".into()],
                },
            },
            Op {
                id: OpId::new("op-9"),
                origin: origin.clone(),
                kind: OpKind::RgaInsert {
                    key: "comments".into(),
                    id: "item-1".into(),
                    parent: None,
                    value: b"hello".to_vec(),
                },
            },
            Op {
                id: OpId::new("op-10"),
                origin: origin.clone(),
                kind: OpKind::RgaDelete {
                    key: "comments".into(),
                    id: "item-1".into(),
                },
            },
        ];

        let mut messages = vec![
            Message::hello(origin.clone()),
            Message::hello_ack(origin),
            Message::push_ops(ops),
            Message::push_ops_ack(10),
            Message::pull_since(None),
            Message::pull_since(Some("op-10".into())),
            Message::ping(),
            Message::pong(),
            Message::wire_error(WireError::ProtocolMismatch {
                expected: PROTOCOL_VERSION,
                got: PROTOCOL_VERSION - 1,
            }),
            Message::wire_error(WireError::OpRejected {
                reason: "invalid op".into(),
            }),
            Message::wire_error(WireError::RateLimited {
                retry_after_ms: Some(500),
            }),
            Message::wire_error(WireError::NotAuthorized {
                reason: "peer denied".into(),
            }),
            Message::wire_error(WireError::Internal {
                reason: "internal".into(),
            }),
        ];
        for message in &mut messages {
            match &mut message.kind {
                MessageKind::Hello {
                    protocol_version, ..
                }
                | MessageKind::HelloAck {
                    protocol_version, ..
                } => *protocol_version = 5,
                MessageKind::Error {
                    error: WireError::ProtocolMismatch { expected, got },
                } => {
                    *expected = 5;
                    *got = 4;
                }
                _ => {}
            }
        }
        messages
    }

    fn bootstrap_wire_messages() -> Vec<WireMessage> {
        vec![
            WireMessage::wire_error(ProtocolWireError::BootstrapRejected {
                reason: "wrong cluster".into(),
            }),
            WireMessage::bootstrap_hello(
                NodeId::new("bootstrap-client"),
                DEFAULT_SUPPORTED_FORMATS.to_vec(),
                SerializationFormat::Bincode,
                "cluster-a".into(),
                Some("client.example:9000".into()),
                32,
            ),
            WireMessage::bootstrap_ack(
                NodeId::new("bootstrap-seed"),
                SerializationFormat::Bincode,
                "cluster-a".into(),
                vec!["one.example:9000".into(), "two.example:9001".into()],
                60_000,
            ),
        ]
    }

    fn protocol_v014_fixture_messages() -> Vec<Message> {
        legacy_protocol_v5_messages()
            .into_iter()
            .map(|mut message| {
                match &mut message.kind {
                    MessageKind::Hello {
                        protocol_version, ..
                    }
                    | MessageKind::HelloAck {
                        protocol_version, ..
                    } => *protocol_version = 4,
                    MessageKind::Error {
                        error: WireError::ProtocolMismatch { expected, got },
                    } => {
                        *expected = 4;
                        *got = 3;
                    }
                    _ => {}
                }
                message
            })
            .collect()
    }

    #[test]
    fn test_hello_message() {
        let node_id = NodeId::new("test-node");
        let msg = Message::hello(node_id.clone());

        match &msg.kind {
            MessageKind::Hello {
                node_id: id,
                protocol_version,
                supported_formats,
                preferred_format,
            } => {
                assert_eq!(id, &node_id);
                assert_eq!(*protocol_version, PROTOCOL_VERSION);
                assert_eq!(supported_formats, DEFAULT_SUPPORTED_FORMATS);
                assert_eq!(*preferred_format, SerializationFormat::Bincode);
            }
            _ => panic!("wrong message kind"),
        }
    }

    #[test]
    fn hello_json_uses_explicit_protocol_version_field() {
        let value = serde_json::to_value(Message::hello(NodeId::new("test-node"))).unwrap();
        let hello = &value["kind"]["Hello"];

        assert_eq!(hello["protocol_version"], PROTOCOL_VERSION);
        assert!(hello.get("version").is_none());
    }

    #[test]
    fn test_message_roundtrip_json() {
        let node_id = NodeId::new("node-1");
        let msg = Message::hello(node_id);

        let bytes = msg.to_bytes_with_format(SerializationFormat::Json).unwrap();

        // Skip 4-byte length prefix
        let (format, parsed) = Message::from_bytes_with_format(&bytes[4..]).unwrap();

        assert_eq!(format, SerializationFormat::Json);
        assert_eq!(parsed, msg);
    }

    #[test]
    fn protocol_v5_messages_roundtrip_in_json() {
        for message in legacy_protocol_v5_messages() {
            let bytes = message
                .to_bytes_with_format(SerializationFormat::Json)
                .unwrap();
            let (format, parsed) = Message::from_bytes_with_format(&bytes[4..]).unwrap();
            assert_eq!(format, SerializationFormat::Json);
            assert_eq!(parsed, message);
        }
    }

    #[test]
    fn test_message_roundtrip_bincode() {
        let node = NodeId::new("node-1");
        let op = Op::gcounter_increment(node, "counter:test", 5);
        let msg = Message::push_ops(vec![op]);

        let bytes = msg
            .to_bytes_with_format(SerializationFormat::Bincode)
            .unwrap();

        // Skip 4-byte length prefix
        let (format, parsed) = Message::from_bytes_with_format(&bytes[4..]).unwrap();

        assert_eq!(format, SerializationFormat::Bincode);
        assert_eq!(parsed, msg);
    }

    #[test]
    fn protocol_v5_binary_encoding_matches_bincode_golden_hashes() {
        // The first thirteen fixtures are the complete public 0.1.4 message
        // surface encoded with the intentional protocol-version value 5.
        let expected_sha256 = [
            "d3cdccc16446588fd57d15139604980cb441667ab5604bd95dbc95de9a222934",
            "97cc49ef87c772c7eabb0e5e43fd9737460973e18c7e9ab2009dd5b0e6478ad1",
            "1953b5c9bfa1929dbe636c27e4e6d504d585c2eba0eb4f61d5a955974b57c31d",
            "7c16f5631b09eef6cfc2ecdfb0d5336adbaa187c45cf7b6c5e37c4b6dc98158d",
            "88420266dfd64d604627234a8a6c75cf6477c6fd5505df0d17c59959ae9ce234",
            "0dd60804260500069dbc38d3b7f3cc4c54ae6952e89b620a9c6d7378705e5b78",
            "2594b6a92ebfb1c3312deb7d01c015fb95e9fbe9bd7bc6b527af07813ec7b910",
            "7aa8ca4a02506da9133d8f889678b76f716ce45d02e22fdb7b70a15e56a0eff8",
            "aa39a5af59f8c5ce2b32cb8b742ecd8879697b7219a19a82cbeea01e8211bedc",
            "0239a8fac27cbe2066f549e3ef3bf654f34699e7338f328878dbdb5a956096ee",
            "169f3c91969ead0a7a678f98088e54519e7c8679ed6d8a5ade85d7a00c718e50",
            "678ff351757c2bbcba3d3aeb9aa6cef34c34dd07b122817509765742351ec3ab",
            "574f81f9e34c4b5f8d195759d62c42983380a5a83ddd77cfebe5e7dd84425ae0",
        ];
        let messages = legacy_protocol_v5_messages();
        assert_eq!(messages.len(), expected_sha256.len());

        for (message, expected_hash) in messages.into_iter().zip(expected_sha256) {
            let bytes = wincode::serialize(&message).unwrap();
            let actual_hash = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes));
            assert_eq!(actual_hash, expected_hash, "message: {message:?}");

            let decoded: Message = wincode::deserialize_exact(&bytes).unwrap();
            assert_eq!(decoded, message);
        }
    }

    #[test]
    fn public_codec_matches_frozen_v014_bincode_fixtures() {
        // Copied from the v0.1.4 release test. Do not regenerate these hashes
        // from the current implementation: they guard the legacy discriminants.
        let expected_sha256 = [
            "62cb7aa9f8be207d22c1b8e92bdf8096ddc4e1f1ed79a64b7e42047ae267df9a",
            "762558e92347d927b302e4a5a22de6a7f61feb74b25108d1adbe0037b93463f8",
            "1953b5c9bfa1929dbe636c27e4e6d504d585c2eba0eb4f61d5a955974b57c31d",
            "7c16f5631b09eef6cfc2ecdfb0d5336adbaa187c45cf7b6c5e37c4b6dc98158d",
            "88420266dfd64d604627234a8a6c75cf6477c6fd5505df0d17c59959ae9ce234",
            "0dd60804260500069dbc38d3b7f3cc4c54ae6952e89b620a9c6d7378705e5b78",
            "2594b6a92ebfb1c3312deb7d01c015fb95e9fbe9bd7bc6b527af07813ec7b910",
            "7aa8ca4a02506da9133d8f889678b76f716ce45d02e22fdb7b70a15e56a0eff8",
            "4779c171ec57c753c34e20aa6a17595fb121d7bea35261f990213a495ef9cca5",
            "0239a8fac27cbe2066f549e3ef3bf654f34699e7338f328878dbdb5a956096ee",
            "169f3c91969ead0a7a678f98088e54519e7c8679ed6d8a5ade85d7a00c718e50",
            "678ff351757c2bbcba3d3aeb9aa6cef34c34dd07b122817509765742351ec3ab",
            "574f81f9e34c4b5f8d195759d62c42983380a5a83ddd77cfebe5e7dd84425ae0",
        ];

        for (message, expected_hash) in protocol_v014_fixture_messages()
            .into_iter()
            .zip(expected_sha256)
        {
            let bytes = wincode::serialize(&message).unwrap();
            let actual_hash = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes));
            assert_eq!(actual_hash, expected_hash, "v0.1.4 message: {message:?}");
        }
    }

    #[test]
    fn private_wire_codec_matches_public_legacy_codec_in_both_formats() {
        for message in legacy_protocol_v5_messages() {
            for format in [SerializationFormat::Json, SerializationFormat::Bincode] {
                let public = message.to_bytes_with_format(format).unwrap();
                let private = WireMessage::from(message.clone())
                    .to_bytes_with_format(format)
                    .unwrap();
                assert_eq!(private, public, "message: {message:?}, format: {format:?}");

                let (_, decoded) = WireMessage::from_bytes_with_format(&private[4..]).unwrap();
                assert_eq!(Message::try_from(decoded).unwrap(), message);
            }
        }
    }

    #[test]
    fn bootstrap_wire_messages_roundtrip_but_are_not_public_messages() {
        for message in bootstrap_wire_messages() {
            for format in [SerializationFormat::Json, SerializationFormat::Bincode] {
                let bytes = message.to_bytes_with_format(format).unwrap();
                let (_, decoded) = WireMessage::from_bytes_with_format(&bytes[4..]).unwrap();
                assert_eq!(decoded, message);
                assert!(Message::from_bytes_with_format(&bytes[4..]).is_err());
            }
        }
    }

    #[test]
    fn protocol_v8_baseline_messages_roundtrip_json_and_bincode() {
        use nx_sync::{BaselineFailure, HistoryMessage};
        let request_id = nx_sync::OpId::new("baseline-attempt");
        let origin = NodeId::new("origin");
        let mut messages = vec![
            HistoryMessage::BaselineRequest {
                request_id: request_id.clone(),
                origin: origin.clone(),
                version: 1,
            },
            HistoryMessage::Baseline {
                request_id: request_id.clone(),
                origin: origin.clone(),
                version: 1,
                payload: vec![0, 1, 255],
                digest: [42; 32],
            },
        ];
        for reason in [
            BaselineFailure::UnsupportedVersion,
            BaselineFailure::SourceIncomplete,
            BaselineFailure::BudgetExceeded,
            BaselineFailure::CoverageConflict,
            BaselineFailure::InvalidState,
        ] {
            messages.push(HistoryMessage::BaselineUnavailable {
                request_id: request_id.clone(),
                origin: origin.clone(),
                reason,
            });
        }
        for message in messages {
            let wire = WireMessage {
                kind: WireMessageKind::History { message },
            };
            for format in [SerializationFormat::Json, SerializationFormat::Bincode] {
                let bytes = wire.to_bytes_with_format(format).unwrap();
                assert_eq!(
                    WireMessage::from_bytes_with_format(&bytes[4..]).unwrap().1,
                    wire
                );
            }
        }
    }

    #[test]
    fn protocol_v7_history_roundtrips_in_both_formats_without_changing_legacy_codec() {
        use nx_sync::{HistoryMessage, HistorySummary, OpPosition, SequencedOp};
        let origin = NodeId::new("origin");
        let operation = SequencedOp {
            op: Op {
                id: OpId::new("protocol-7-fixture-op"),
                origin: origin.clone(),
                kind: OpKind::GCounterIncrement {
                    key: "visits".into(),
                    increment: 1,
                },
            },
            position: OpPosition {
                generation: 3,
                sequence: 42,
            },
        };
        let messages = [
            HistoryMessage::SummaryRequest { after_origin: None },
            HistoryMessage::SummaryRequest {
                after_origin: Some(origin.as_str().to_owned()),
            },
            HistoryMessage::Push {
                ops: vec![operation.clone()],
            },
            HistoryMessage::Summary {
                entries: vec![HistorySummary {
                    baseline_required: false,
                    origin: origin.clone(),
                    high_sequence: 42,
                }],
            },
            HistoryMessage::Request {
                request_id: nx_sync::OpId::new("request-1"),
                origin: origin.clone(),
                start: 42,
                end: 42,
            },
            HistoryMessage::Replay {
                request_id: nx_sync::OpId::new("request-1"),
                origin: origin.clone(),
                start: 42,
                end: 42,
                ops: vec![operation],
            },
            HistoryMessage::Unavailable {
                request_id: nx_sync::OpId::new("request-2"),
                origin,
                start: 1,
                end: 41,
            },
        ];
        // Frozen protocol-7 frame hashes (JSON, Bincode). A layout change must
        // choose a new protocol version, not rewrite these references in place.
        let expected_hashes = [
            [
                "1c7c353ae1912598d36249d976325601c485ddd10214741e686bd87cbffded93",
                "f64fde74ad91c3530c0397928e3310b96f1a9209214e1164eaad1065e2e822f3",
            ],
            [
                "bdd3175b887915adadf94e86a22bb4a80ff137a1a479857255a9af068759faed",
                "ea6865d1fb4ddb84e6bfb1e8d73063ffbcaa49223ac485b259bf545fbab3af90",
            ],
            [
                "d1886991e28c2976b8de28685764e500763560faef36c1c2b7baba3acf96367e",
                "f4eb40c13e605c09de3d9b1eaacdb207fd3017a8d9efade7c7ccfd7e54cd8d16",
            ],
            [
                "c7b0c6e6ea3f41764430e7d1b847ecc5326d08812fbc36378360e9717da179c1",
                "df6f9b83751e4a7477b38f2d9161ccf81b5b94e581b62b7da9bde27867807150",
            ],
            [
                "82851acf9746868a578fca1e08fedcb1133619a84f94b8fa7ba4404647e8eb1c",
                "a3cfd5719d83e5cd28eba55f08c49ece3bef1899d892531a95781391e2256ced",
            ],
            [
                "9278d22cdaf92604e76f5cfa2629a89caa41cbb7a70cb9a848e3e7d513080a43",
                "79ba0a4afc4c1784a261ea992b7e34381df9ee47c45638f15d1abdb1b9cf28f0",
            ],
            [
                "933c8acec05e4b8d96c2959241733e8619706cc7805e53461d62ccb3a6156341",
                "5fd0bf090af52c544ffc7d6f5db124781757dafaafe5c69cf0575b4ea4f77d0a",
            ],
        ];
        assert_eq!(messages.len(), expected_hashes.len());
        for (message, expected) in messages.into_iter().zip(expected_hashes) {
            let wire = WireMessage {
                kind: WireMessageKind::History { message },
            };
            for (format, expected_hash) in [SerializationFormat::Json, SerializationFormat::Bincode]
                .into_iter()
                .zip(expected)
            {
                let bytes = wire.to_bytes_with_format(format).unwrap();
                assert_eq!(
                    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes)),
                    expected_hash,
                    "{format:?}: {wire:?}"
                );
                let (_, decoded) = WireMessage::from_bytes_with_format(&bytes[4..]).unwrap();
                assert_eq!(decoded, wire);
                assert!(Message::from_bytes_with_format(&bytes[4..]).is_err());
            }
        }
    }

    #[test]
    fn bincode_roundtrip_supports_payloads_above_wincode_default_limit() {
        let message = Message::push_ops(vec![Op {
            id: OpId::new("large-op"),
            origin: NodeId::new("node-a"),
            kind: OpKind::LwwRegisterSet {
                key: "large-value".into(),
                value: vec![0x5a; 5 * MIB],
                timestamp_ms: 42,
            },
        }]);

        let bytes = message
            .to_bytes_with_format(SerializationFormat::Bincode)
            .unwrap();
        let decoded = Message::from_bytes(&bytes[4..]).unwrap();
        assert_eq!(decoded, message);
    }

    #[test]
    fn rejects_unknown_serialization_format() {
        let err = Message::from_bytes(&[0xff, b'{', b'}']).unwrap_err();

        assert!(matches!(err, NetError::InvalidMessage(_)));
    }

    #[test]
    fn test_push_ops_message() {
        let node = NodeId::new("node-1");
        let op = Op::gcounter_increment(node, "counter:test", 5);
        let msg = Message::push_ops(vec![op]);

        match &msg.kind {
            MessageKind::PushOps { ops } => {
                assert_eq!(ops.len(), 1);
            }
            _ => panic!("wrong kind"),
        }
    }

    #[test]
    fn wire_error_roundtrips() {
        let msg = Message::wire_error(WireError::ProtocolMismatch {
            expected: PROTOCOL_VERSION,
            got: PROTOCOL_VERSION - 1,
        });

        let bytes = msg
            .to_bytes_with_format(SerializationFormat::Bincode)
            .unwrap();
        let (_, parsed) = Message::from_bytes_with_format(&bytes[4..]).unwrap();

        assert_eq!(parsed, msg);
    }

    #[test]
    fn wire_error_retry_policy_matches_semantics() {
        assert_eq!(
            WireError::ProtocolMismatch {
                expected: PROTOCOL_VERSION,
                got: PROTOCOL_VERSION - 1,
            }
            .retry_policy(),
            WireRetryPolicy::Fatal
        );
        assert_eq!(
            WireError::NotAuthorized {
                reason: "denied".into(),
            }
            .retry_policy(),
            WireRetryPolicy::Fatal
        );
        assert_eq!(
            WireError::RateLimited {
                retry_after_ms: Some(250),
            }
            .retry_policy(),
            WireRetryPolicy::RetryAfter(Duration::from_millis(250))
        );
        assert_eq!(
            WireError::RateLimited {
                retry_after_ms: None,
            }
            .retry_policy(),
            WireRetryPolicy::Retry
        );
        assert_eq!(
            WireError::Internal {
                reason: "temporary".into(),
            }
            .retry_policy(),
            WireRetryPolicy::Retry
        );
        assert_eq!(
            WireError::OpRejected {
                reason: "bad op".into(),
            }
            .retry_policy(),
            WireRetryPolicy::RequestFatal
        );
    }
}
