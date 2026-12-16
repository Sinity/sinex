//! Reads a monitor connection in packet order. Persistent maps share their
//! unchanged branches across records until the drain commits the next carry.
use imbl::{OrdMap, OrdSet};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sinex_model::Timestamp;
use sinex_model::bus::{self, Header};
use sinex_model::event_types::bus::{Attribution, BusBootstrap, BusMessage, Call, PacketRef};
use sinex_model::event_types::capture::Gap;
use sinex_source_core::drivers::pcapng::{self, Block};
use sinex_source_core::{Parser, RecordContext, RecordError, RecordResult};

const BROKER: &str = "org.freedesktop.DBus";
const PROPERTIES: &str = "org.freedesktop.DBus.Properties";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Section {
    pub capture_uuid: String,
    pub bootstrap: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Packet {
    pub monotonic_ns: u64,
    pub received_fds: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Statistics {
    pub gap: Option<Gap>,
}

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum BusEvent {
        Message(BusMessage),
        Bootstrap(BusBootstrap),
        Gap(Gap),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum Pending {
    One(Box<Call>),
    /// Reused before a reply. Even when only one answer is outstanding
    /// there is no evidence for which call it will answer.
    Ambiguous(u64),
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Carry {
    section: Option<Section>,
    last_sequence: Option<u64>,
    owners: OrdMap<String, String>,
    names: OrdMap<String, OrdSet<String>>,
    pending: OrdMap<String, OrdMap<u32, Pending>>,
}

impl Carry {
    pub fn outstanding(&self) -> u64 {
        self.pending
            .values()
            .flat_map(|calls| calls.values())
            .map(|pending| match pending {
                Pending::One(_) => 1,
                Pending::Ambiguous(count) => *count,
            })
            .sum()
    }

    pub fn encoded_bytes(&self) -> serde_json::Result<usize> {
        // Reporting memory pressure must not need a second buffer the size
        // of the outstanding call table.
        struct Counter(usize);
        impl std::io::Write for Counter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 += bytes.len();
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut count = Counter(0);
        serde_json::to_writer(&mut count, self)?;
        Ok(count.0)
    }

    fn begin(&mut self, section: Section) {
        if self
            .section
            .as_ref()
            .is_none_or(|s| s.capture_uuid != section.capture_uuid)
        {
            *self = Self::default();
        }
        self.section = Some(section);
    }

    fn change_owner(&mut self, name: &str, new: &str) {
        if name.starts_with(':') {
            if new.is_empty() {
                self.pending.remove(name);
                if let Some(names) = self.names.remove(name) {
                    for alias in names {
                        self.owners.remove(&alias);
                    }
                }
            }
            return;
        }
        if let Some(old) = self.owners.remove(name)
            && let Some(names) = self.names.get_mut(&old)
        {
            names.remove(name);
            if names.is_empty() {
                self.names.remove(&old);
            }
        }
        if !new.is_empty() {
            self.owners.insert(name.to_owned(), new.to_owned());
            self.names
                .entry(new.to_owned())
                .or_default()
                .insert(name.to_owned());
        }
    }

    fn owner<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        if name.starts_with(':') || name == BROKER {
            Some(name)
        } else {
            self.owners.get(name).map(String::as_str)
        }
    }

    fn aliases(&self, address: Option<&str>) -> Vec<String> {
        address
            .and_then(|name| self.owner(name))
            .and_then(|owner| self.names.get(owner))
            .map(|names| names.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn remember(&mut self, message: &BusMessage, header: &Header, args: &[Value], own: bool) {
        let Some(caller) = header.sender.as_ref() else {
            return;
        };
        if header.flags & 1 != 0 {
            return;
        }
        let owner = header
            .destination
            .as_deref()
            .and_then(|name| self.owner(name))
            .map(str::to_owned);
        let requested_name = if asks_owner(header) || (own && get_all(header)) {
            args.first().and_then(Value::as_str).map(str::to_owned)
        } else {
            None
        };
        let calls = self.pending.entry(caller.clone()).or_default();
        let pending = match calls.get(&header.serial) {
            Some(Pending::One(_)) => Pending::Ambiguous(2),
            Some(Pending::Ambiguous(n)) => Pending::Ambiguous(n + 1),
            None => Pending::One(Box::new(Call {
                sequence: message.sequence,
                received_at: message.received_at,
                packet: message.packet,
                header: header.clone(),
                destination_owner: owner,
                requested_name,
            })),
        };
        calls.insert(header.serial, pending);
    }

    fn answer(&mut self, header: &Header) -> (Option<Call>, Attribution) {
        let (Some(caller), Some(serial)) = (header.destination.as_deref(), header.reply_serial)
        else {
            return (None, Attribution::Unresolved);
        };
        let Some(calls) = self.pending.get_mut(caller) else {
            return (None, Attribution::Unresolved);
        };
        let Some(pending) = calls.remove(&serial) else {
            return (None, Attribution::Unresolved);
        };
        if let Pending::Ambiguous(n) = pending
            && n > 1
        {
            calls.insert(serial, Pending::Ambiguous(n - 1));
        }
        if calls.is_empty() {
            self.pending.remove(caller);
        }
        let Pending::One(call) = pending else {
            return (None, Attribution::Ambiguous);
        };
        let attribution = match (header.sender.as_deref(), call.destination_owner.as_deref()) {
            (Some(BROKER), _) if header.message_type == 3 => Attribution::BrokerError,
            (Some(actual), Some(expected)) if actual == expected => Attribution::Matched,
            (Some(_), Some(_)) => Attribution::Conflict,
            _ => Attribution::Unresolved,
        };
        (Some(*call), attribution)
    }

    fn observe(&mut self, mut message: BusMessage, args: &[Value]) -> Option<BusEvent> {
        let Some(header) = message.header.as_ref() else {
            return Some(BusEvent::Message(message));
        };
        let own = self
            .section
            .as_ref()
            .and_then(|s| s.bootstrap.as_deref())
            .is_some_and(|name| {
                header.sender.as_deref() == Some(name)
                    || header.destination.as_deref() == Some(name)
            });
        message.sender_names = self.aliases(header.sender.as_deref());
        message.destination_names = self.aliases(header.destination.as_deref());
        match (header.message_type, args) {
            (1, _) => self.remember(&message, header, args, own),
            (2 | 3, _) => {
                let (call, attribution) = self.answer(header);
                if header.message_type == 2
                    && attribution == Attribution::Matched
                    && let Some(call) = &call
                    && asks_owner(&call.header)
                    && let Some(name) = &call.requested_name
                    && let [Value::String(owner)] = args
                {
                    self.change_owner(name, owner);
                }
                message.call = call;
                message.attribution = Some(attribution);
            }
            (4, [Value::String(name), Value::String(_), Value::String(new)])
                if header.sender.as_deref() == Some(BROKER)
                    && header.interface.as_deref() == Some(BROKER)
                    && header.member.as_deref() == Some("NameOwnerChanged")
                    && header.path.as_deref() == Some("/org/freedesktop/DBus") =>
            {
                self.change_owner(name, new);
            }
            _ => {}
        }
        if !own {
            return Some(BusEvent::Message(message));
        }
        let call = &message.call.as_ref()?.header;
        if asks_owner(call)
            || get_all(call)
            || matches!(
                (call.interface.as_deref(), call.member.as_deref()),
                (Some(BROKER), Some("ListNames"))
                    | (Some("org.freedesktop.systemd1.Manager"), Some("ListUnits"))
            )
        {
            return Some(BusEvent::Bootstrap(BusBootstrap {
                native_id: message.native_id(),
                received_at: message.received_at,
                reply: message,
            }));
        }
        None
    }
}

fn asks_owner(header: &Header) -> bool {
    header.destination.as_deref() == Some(BROKER)
        && header.member.as_deref() == Some("GetNameOwner")
        && header.interface.as_deref().is_none_or(|i| i == BROKER)
}

fn get_all(header: &Header) -> bool {
    header.interface.as_deref() == Some(PROPERTIES) && header.member.as_deref() == Some("GetAll")
}

pub struct BusParser;

impl Parser for BusParser {
    type Record<'a> = &'a [u8];
    type Carry = Carry;
    type Payload = BusEvent;

    fn parse(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<BusEvent>, Carry), RecordError> {
        let (block, len) = pcapng::decode(record, true)
            .map_err(RecordError::new)?
            .record("empty pcapng block")?;
        if len != record.len() {
            return Err(RecordError::new("expected one pcapng block"));
        }
        let mut next = carry.clone();
        let event = match block {
            Block::Section { metadata } => {
                next.begin(serde_json::from_str(&metadata).record("invalid bus section")?);
                None
            }
            Block::Interface { link_type, .. } => {
                if link_type != pcapng::LINKTYPE_DBUS {
                    return Err(RecordError::new("expected a D-Bus interface"));
                }
                None
            }
            Block::Statistics { metadata, .. } => {
                let stats: Statistics =
                    serde_json::from_str(&metadata).record("invalid bus statistics")?;
                stats.gap.map(BusEvent::Gap)
            }
            Block::Packet {
                interface,
                timestamp_ns,
                packet_id,
                data,
                metadata,
            } => {
                if interface != 0 {
                    return Err(RecordError::new("unknown bus interface"));
                }
                if next.section.is_none() {
                    next.begin(
                        serde_json::from_value(context.manifest.detail("section").clone())
                            .record("missing bus section")?,
                    );
                }
                if next.last_sequence.is_some_and(|seq| seq >= packet_id) {
                    return Err(RecordError::new("non-increasing bus sequence"));
                }
                next.last_sequence = Some(packet_id);
                let packet: Packet =
                    serde_json::from_str(&metadata).record("invalid bus packet options")?;
                let location = context
                    .location
                    .record("bus packet without material location")?;
                let (header, args, decode_error) = match bus::decode_selected(data, |h| {
                    matches!(h.signature.as_deref(), Some("s" | "sss"))
                }) {
                    Ok(decoded) => match decoded.args {
                        Ok(args) => (Some(decoded.header), args, None),
                        Err(error) => (Some(decoded.header), vec![], Some(error.kind().to_owned())),
                    },
                    Err(error) => (None, vec![], Some(error.kind().to_owned())),
                };
                let message = BusMessage {
                    capture_uuid: next
                        .section
                        .as_ref()
                        .record("missing bus section")?
                        .capture_uuid
                        .clone(),
                    sequence: packet_id,
                    received_at: Timestamp::from_unix_ns(timestamp_ns.into())
                        .record("invalid bus timestamp")?,
                    monotonic_ns: packet.monotonic_ns,
                    received_fds: packet.received_fds,
                    packet: PacketRef {
                        material: location.material,
                        offset: location
                            .record_offset
                            .checked_add(pcapng::PACKET_OFFSET as u64)
                            .record("bus packet offset overflow")?,
                        length: data.len() as u64,
                    },
                    header,
                    decode_error,
                    sender_names: Vec::new(),
                    destination_names: Vec::new(),
                    call: None,
                    attribution: None,
                };
                next.observe(message, &args)
            }
        };
        Ok((event.into_iter().collect(), next))
    }
}

#[cfg(test)]
mod tests;
