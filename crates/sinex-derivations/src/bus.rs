//! Desktop readings from the cited packet and the ownership and call facts
//! known at that sequence. No live lookups or replay-time clocks.
use crate::derived_event::derived;
use crate::{ComputationError, Env, Input, PerEvent, Reads};
use serde_json::{Map, Value, json};
use sinex_model::bus::decode;
use sinex_model::event_types::bus::{Attribution, BusBootstrap, BusMessage, NotificationReply};
use sinex_model::event_types::session::{
    CaptureProgram, NotificationAction, NotificationClosed, NotificationShown, PlayerChanged,
    image_description,
};
use sinex_model::json::JsonExt;
use sinex_model::{Event, EventPayload};

const NOTIFICATIONS: &str = "org.freedesktop.Notifications";
const PROPERTIES: &str = "org.freedesktop.DBus.Properties";
const PLAYER: &str = "org.mpris.MediaPlayer2.Player";
const PLAYER_PATH: &str = "/org/mpris/MediaPlayer2";
const PREFIX: &str = "org.mpris.MediaPlayer2.";

pub struct DesktopBus;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reading {
    Shown,
    Reply,
    Closed,
    Action,
    Changed,
    Snapshot,
}

fn select(message: &BusMessage, bootstrap: bool) -> Option<Reading> {
    let header = message.header.as_ref()?;
    if message.decode_error.is_some() {
        return None;
    }
    if bootstrap {
        let call = message.call.as_ref()?;
        return (header.message_type == 2
            && matches!(message.attribution, Some(Attribution::Matched))
            && call.header.path.as_deref() == Some(PLAYER_PATH)
            && call.header.interface.as_deref() == Some(PROPERTIES)
            && call.header.member.as_deref() == Some("GetAll")
            && call.requested_name.as_deref() == Some(PLAYER))
        .then_some(Reading::Snapshot);
    }
    if matches!(header.message_type, 2 | 3) {
        let call = message.call.as_ref()?;
        return (matches!(
            message.attribution,
            Some(Attribution::Matched | Attribution::BrokerError)
        ) && call.header.interface.as_deref() == Some(NOTIFICATIONS)
            && call.header.member.as_deref() == Some("Notify"))
        .then_some(Reading::Reply);
    }
    match (
        header.message_type,
        header.interface.as_deref()?,
        header.member.as_deref()?,
    ) {
        (1, NOTIFICATIONS, "Notify") => Some(Reading::Shown),
        (4, NOTIFICATIONS, "NotificationClosed") => Some(Reading::Closed),
        (4, NOTIFICATIONS, "ActionInvoked") => Some(Reading::Action),
        (4, PROPERTIES, "PropertiesChanged") if header.path.as_deref() == Some(PLAYER_PATH) => {
            Some(Reading::Changed)
        }
        _ => None,
    }
}

fn message(event: &Event) -> Option<BusMessage> {
    event.payload_as::<BusMessage>().or_else(|| {
        event
            .payload_as::<BusBootstrap>()
            .map(|result| result.reply)
    })
}

impl PerEvent for DesktopBus {
    const NAME: &'static str = "bus.desktop";
    const VERSION: u32 = 1;
    const INPUTS: &'static [&'static str] = &[BusMessage::EVENT_TYPE, BusBootstrap::EVENT_TYPE];
    const OUTPUTS: &'static [&'static str] = &[
        NotificationShown::EVENT_TYPE,
        NotificationReply::EVENT_TYPE,
        NotificationClosed::EVENT_TYPE,
        NotificationAction::EVENT_TYPE,
        PlayerChanged::EVENT_TYPE,
    ];
    const READS: Reads = Reads::Material;

    fn reads_for(&self, event: &Event) -> Reads {
        if message(event)
            .and_then(|m| select(&m, event.event_type == BusBootstrap::EVENT_TYPE))
            .is_some()
        {
            Self::READS
        } else {
            Reads::Nothing
        }
    }

    fn derive(&self, input: Input<'_>, _: &Env) -> Result<Vec<Event>, ComputationError> {
        let parent = input.event;
        let message = message(parent).ok_or("invalid bus event")?;
        let Some(reading) = select(&message, parent.event_type == BusBootstrap::EVENT_TYPE) else {
            return Ok(vec![]);
        };
        let material = input
            .bytes
            .ok_or_else(|| ComputationError::Unavailable("bus material unavailable".into()))?;
        if parent.location().map(|(location, _)| location.material) != Some(message.packet.material)
        {
            return Err("bus packet belongs to a different material".into());
        }
        let packet = message
            .packet
            .slice(material)
            .ok_or("bus packet outside material")?;
        let decoded = decode(packet).map_err(|error| error.to_string())?;
        if Some(&decoded.header) != message.header.as_ref() {
            return Err("bus packet header differs from its reading".into());
        }
        let args = decoded.args.map_err(|error| error.to_string())?;
        read(parent, &message, reading, args)
    }
}

fn read(
    parent: &Event,
    message: &BusMessage,
    reading: Reading,
    args: Vec<Value>,
) -> Result<Vec<Event>, ComputationError> {
    let received_at = message.received_at;
    let header = message.header.as_ref().ok_or("no bus header")?;
    let sender = header.sender.as_deref().ok_or("no bus sender")?;
    let signature = header.signature.as_deref().unwrap_or_default();
    let output = match (reading, signature) {
        (Reading::Shown, "susssasa{sv}i") => {
            derived(&shown(message, sender, args)?, DesktopBus::NAME, [parent])?
        }
        (Reading::Shown, _) if args.len() != 8 => {
            return Err(format!("Notify with {} arguments, expected 8", args.len()).into());
        }
        (Reading::Reply, _) if header.message_type == 3 || signature == "u" => {
            let notification_id = if header.message_type == 3 {
                None
            } else {
                let (id,) = arguments(args)?;
                Some(id)
            };
            derived(
                &NotificationReply {
                    capture_uuid: message.capture_uuid.clone(),
                    sequence: message.sequence,
                    received_at,
                    call_sequence: message
                        .call
                        .as_ref()
                        .ok_or("missing notification call")?
                        .sequence,
                    notification_id,
                    error_name: header.error_name.clone(),
                },
                DesktopBus::NAME,
                [parent],
            )?
        }
        (Reading::Closed, "uu") => {
            let (notification_id, reason): (u32, u32) = arguments(args)?;
            derived(
                &NotificationClosed {
                    bus_message: Some(message.native_id()),
                    received_at,
                    notification_id,
                    reason: match reason {
                        1 => "expired",
                        2 => "dismissed",
                        3 => "closed",
                        _ => "undefined",
                    }
                    .into(),
                },
                DesktopBus::NAME,
                [parent],
            )?
        }
        (Reading::Action, "us") => {
            let (notification_id, action) = arguments(args)?;
            derived(
                &NotificationAction {
                    bus_message: Some(message.native_id()),
                    received_at,
                    notification_id,
                    action,
                },
                DesktopBus::NAME,
                [parent],
            )?
        }
        (Reading::Changed, "sa{sv}as") => {
            let (interface, properties, _): (String, Map<String, Value>, Vec<String>) =
                arguments(args)?;
            if interface != PLAYER {
                return Ok(vec![]);
            }
            let player = player_name(message, sender);
            derived(
                &changed(message, player.into(), properties, false),
                DesktopBus::NAME,
                [parent],
            )?
        }
        (Reading::Snapshot, "a{sv}") => {
            let (properties,): (Map<String, Value>,) = arguments(args)?;
            let player = message
                .call
                .as_ref()
                .and_then(|call| call.header.destination.as_deref())
                .filter(|name| name.starts_with(PREFIX))
                .unwrap_or_else(|| player_name(message, sender));
            derived(
                &changed(message, player.into(), properties, true),
                DesktopBus::NAME,
                [parent],
            )?
        }
        _ => return Err("unexpected desktop bus signature".into()),
    };
    Ok(vec![output])
}

// A unique connection can own several player names. An ambiguous
// signal or inventory reply only establishes the sender.
fn player_name<'a>(message: &'a BusMessage, sender: &'a str) -> &'a str {
    let mut names = message
        .sender_names
        .iter()
        .filter(|name| name.starts_with(PREFIX));
    match (names.next(), names.next()) {
        (Some(name), None) => name,
        _ => sender,
    }
}

fn arguments<T: serde::de::DeserializeOwned>(args: Vec<Value>) -> Result<T, ComputationError> {
    serde_json::from_value(Value::Array(args))
        .map_err(|error| format!("invalid desktop bus arguments: {error}").into())
}

fn shown(
    message: &BusMessage,
    sender: &str,
    args: Vec<Value>,
) -> Result<NotificationShown, ComputationError> {
    type Notify = (
        String,
        u32,
        String,
        String,
        String,
        Vec<String>,
        Map<String, Value>,
        i32,
    );
    let (app, replaces, icon, summary, body, actions, mut hints, expire_timeout_ms): Notify =
        arguments(args)?;
    for (name, hint) in &mut hints {
        if let Some(description) = image_description(name, hint) {
            *hint = description;
        }
    }
    let mut extra = Map::new();
    if let Some((product, delivery)) = signals::notifications::signal_origin(
        hints
            .iter()
            .filter_map(|(key, value)| Some((key.as_str(), value.as_str()?))),
    ) {
        extra.insert(
            "signal_origin".into(),
            json!({"product": product, "delivery": delivery}),
        );
    }
    Ok(NotificationShown {
        bus_message: Some(message.native_id()),
        captured_by: CaptureProgram::Sinex,
        received_at: message.received_at,
        app,
        notification_id: None,
        replaces_id: (replaces != 0).then_some(replaces),
        icon: (!icon.is_empty()).then_some(icon),
        summary,
        body,
        actions,
        hints,
        expire_timeout_ms,
        sender: sender.into(),
        extra,
    })
}

fn changed(
    message: &BusMessage,
    player: String,
    props: Map<String, Value>,
    snapshot: bool,
) -> PlayerChanged {
    let meta = props.object("Metadata");
    let s = |k: &str| {
        meta.and_then(|m| m.get(k))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    PlayerChanged {
        bus_message: Some(message.native_id()),
        captured_by: CaptureProgram::Sinex,
        received_at: message.received_at,
        player,
        status: props.str("PlaybackStatus").map(str::to_owned),
        title: s("xesam:title"),
        artists: meta
            .and_then(|m| m.get("xesam:artist"))
            .and_then(Value::as_array)
            .map(|xs| {
                xs.iter()
                    .filter_map(Value::as_str)
                    .filter(|a| !a.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default(),
        album: s("xesam:album"),
        url: s("xesam:url"),
        length_us: meta
            .and_then(|m| m.get("mpris:length"))
            .and_then(Value::as_i64),
        position_us: props.get("Position").and_then(Value::as_i64),
        snapshot,
        heartbeat: false,
        properties: props,
    }
}

#[cfg(test)]
mod tests;
