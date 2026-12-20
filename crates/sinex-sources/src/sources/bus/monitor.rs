//! A connection used for monitoring must send nothing after conversion.
use super::{bootstrap, writer::Writer};
use futures::StreamExt;
use sinex_model::Timestamp;
use sinex_source_core::Binding;
use sinex_source_core::capture::CaptureStop;
use sinex_source_core::discovery::DiscoveryContext;
use sinex_source_core::drivers::live_stream::{self, Outage};
use std::io;
use std::path::Path;
use std::time::Duration;
use zbus::{Connection, MessageStream, connection::Builder};

const BROKER: &str = "org.freedesktop.DBus";
const PATH: &str = "/org/freedesktop/DBus";

struct Bus {
    id: String,
    stream: MessageStream,
    inventory: Connection,
}

async fn connect(address: &str) -> zbus::Result<Bus> {
    let monitor = Builder::address(address)?.build().await?;
    let id = monitor
        .call_method(Some(BROKER), PATH, Some(BROKER), "GetId", &())
        .await?
        .body()
        .deserialize::<String>()?;
    let inventory = Builder::address(address)?.build().await?;
    let mut stream = MessageStream::from(&monitor);
    let reply = monitor
        .call_method(
            Some(BROKER),
            PATH,
            Some("org.freedesktop.DBus.Monitoring"),
            "BecomeMonitor",
            &(Vec::<String>::new(), 0_u32),
        )
        .await?;
    // The stream was attached before conversion. Leave every packet after
    // the acknowledgment queued, including messages received in the same read.
    while let Some(message) = stream.next().await {
        if message?.recv_position() == reply.recv_position() {
            return Ok(Bus {
                id,
                stream,
                inventory,
            });
        }
    }
    Err(zbus::Error::Failure(
        "bus closed before monitor acknowledgment".into(),
    ))
}

async fn stopped(stop: &CaptureStop) {
    while !stop.stopped() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn receive(
    bus: &mut Bus,
    writer: &mut Writer,
    stop: &CaptureStop,
) -> io::Result<Option<String>> {
    let inventory = bootstrap::run(&bus.inventory);
    tokio::pin!(inventory);
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            result = &mut inventory => return Ok(Some(result.err().unwrap_or_else(|| "bus subscription ended".into()))),
            _ = tick.tick() => {
                writer.check()?;
                if stop.stopped() { return Ok(None); }
            }
            next = bus.stream.next() => {
                let message = match next {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => return Ok(Some(error.to_string())),
                    None => return Ok(Some("bus disconnected".into())),
                };
                let bytes = message.data().to_vec();
                let descriptors = u32::try_from(message.data().fds().len()).map_err(io::Error::other)?;
                drop(message);
                writer.push(bytes, descriptors)?;
            }
        }
    }
}

async fn run(spool: &Path, address: &str, stop: &CaptureStop) -> io::Result<u64> {
    let mut total = 0;
    let mut delay = 1;
    while !stop.stopped() {
        let result = tokio::select! {
            result = connect(address) => result,
            () = stopped(stop) => break,
        };
        let reason = match result {
            Ok(mut bus) => {
                let unique = bus
                    .inventory
                    .unique_name()
                    .ok_or_else(|| io::Error::other("missing bus connection name"))?;
                let mut writer = Writer::open(spool, &bus.id, unique.as_str(), false)?;
                let end = receive(&mut bus, &mut writer, stop).await;
                drop(bus);
                let count = writer.close()?;
                total += count;
                if count > 0 {
                    delay = 1;
                }
                let Some(reason) = end? else { break };
                reason
            }
            Err(error) => format!(
                "monitor unavailable (requires bus ownership or a monitoring grant): {error}"
            ),
        };
        eprintln!("D-Bus capture: {reason}");
        live_stream::mark_unable(spool, Timestamp::now(), Outage::Disconnected, &reason)?;
        if stop.wait(Duration::from_secs(delay)) {
            break;
        }
        delay = (delay * 2).min(30);
    }
    Ok(total)
}

pub(super) fn capture(
    binding: &Binding,
    context: &DiscoveryContext,
    stop: &CaptureStop,
) -> Result<u64, String> {
    let address = context
        .environment
        .get("DBUS_SESSION_BUS_ADDRESS")
        .ok_or("session bus address is missing")?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .and_then(|runtime| runtime.block_on(run(&binding.input, address, stop)))
        .map_err(|error| format!("bus capture: {error}"))
}

#[cfg(test)]
pub(super) mod tests;
