//! D-Bus packet coordinates and routing facts. The body stays in the
//! original packet, including when decoding the message failed.
use crate::bus::Header;
use crate::{MaterialId, Timestamp};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PacketRef {
    /// A correlated call can be in a different material from its reply.
    pub material: MaterialId,
    pub offset: u64,
    pub length: u64,
}

impl PacketRef {
    pub fn slice<'a>(&self, material: &'a [u8]) -> Option<&'a [u8]> {
        let start = usize::try_from(self.offset).ok()?;
        let length = usize::try_from(self.length).ok()?;
        material.get(start..start.checked_add(length)?)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Call {
    pub sequence: u64,
    pub received_at: Timestamp,
    pub packet: PacketRef,
    pub header: Header,
    /// Resolved when the call was observed, before any ownership changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_owner: Option<String>,
    /// GetNameOwner's queried name or a bootstrap GetAll's target interface.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_name: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Attribution {
    Matched,
    BrokerError,
    Unresolved,
    Conflict,
    Ambiguous,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 1, type = "bus.message", search = none, key = ["capture_uuid", "sequence"], replace = repeat, time = received_at, quality = captured)]
pub struct BusMessage {
    pub capture_uuid: String,
    pub sequence: u64,
    pub received_at: Timestamp,
    pub monotonic_ns: u64,
    pub packet: PacketRef,
    pub received_fds: u32,
    #[event(class = guarded)]
    pub header: Option<Header>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decode_error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sender_names: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub destination_names: Vec<String>,
    #[event(class = guarded)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<Call>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attribution: Option<Attribution>,
}

impl BusMessage {
    pub fn native_id(&self) -> String {
        format!("{}:{}", self.capture_uuid, self.sequence)
    }
}

/// One initial-state read. Its reply carries both packet references.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 1, type = "bus.bootstrap", search = none, key = ["native_id"], replace = repeat, time = received_at, quality = captured)]
pub struct BusBootstrap {
    pub native_id: String,
    pub received_at: Timestamp,
    #[event(class = guarded)]
    pub reply: BusMessage,
}

/// The server's response to a previously observed notification request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 1, type = "notification.reply", key = ["capture_uuid", "sequence"], replace = repeat, time = received_at, quality = captured)]
pub struct NotificationReply {
    pub capture_uuid: String,
    pub sequence: u64,
    pub received_at: Timestamp,
    pub call_sequence: u64,
    pub notification_id: Option<u32>,
    pub error_name: Option<String>,
}
