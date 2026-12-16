//! Inventory requests use the non-monitor connection. Their wire replies
//! are the evidence, so no decoded snapshot is sent down a second path.
use futures::StreamExt;
use std::collections::HashMap;
use zbus::fdo::DBusProxy;
use zbus::proxy::{CacheProperties, MethodFlags};
use zbus::zvariant::{DynamicDeserialize, DynamicType, OwnedObjectPath, OwnedValue};
use zbus::{Connection, Proxy};

const MANAGER: &str = "org.freedesktop.systemd1";
const PLAYER_PREFIX: &str = "org.mpris.MediaPlayer2.";

// ListUnits returns a(ssssssouso). Check the full response, including the
// job object path, so a malformed result cannot stand in for an empty list.
type Unit = (
    String,
    String,
    String,
    String,
    String,
    String,
    OwnedObjectPath,
    u32,
    String,
    OwnedObjectPath,
);

async fn read<R: for<'a> DynamicDeserialize<'a>>(
    proxy: &Proxy<'_>,
    method: &'static str,
    body: &(impl serde::Serialize + DynamicType),
) -> Result<R, String> {
    let result = proxy
        .call_with_flags(method, MethodFlags::NoAutoStart.into(), body)
        .await
        .map_err(|error| format!("{}.{}: {error}", proxy.interface(), method))?;
    result.ok_or_else(|| format!("{}.{}: missing reply", proxy.interface(), method))
}

async fn manager(connection: &Connection, owner: &str) -> Result<(), String> {
    let proxy = Proxy::new(
        connection,
        owner,
        "/org/freedesktop/systemd1",
        "org.freedesktop.systemd1.Manager",
    )
    .await
    .map_err(|e| e.to_string())?;
    read::<()>(&proxy, "Subscribe", &()).await?;
    read::<Vec<Unit>>(&proxy, "ListUnits", &()).await?;
    Ok(())
}

async fn player(connection: &Connection, owner: &str) -> Result<(), String> {
    let proxy = Proxy::new(
        connection,
        owner,
        "/org/mpris/MediaPlayer2",
        "org.freedesktop.DBus.Properties",
    )
    .await
    .map_err(|e| e.to_string())?;
    for interface in ["org.mpris.MediaPlayer2", "org.mpris.MediaPlayer2.Player"] {
        read::<HashMap<String, OwnedValue>>(&proxy, "GetAll", &(interface,)).await?;
    }
    Ok(())
}

async fn acquired(
    broker: &Proxy<'_>,
    name: &str,
    owners: &mut HashMap<String, String>,
) -> Result<(), String> {
    let owner: String = read(broker, "GetNameOwner", &(name,)).await?;
    // Resolve each service once per acquisition. Address requests to that
    // unique owner so a replacement cannot answer half of a snapshot.
    if owners.get(name) == Some(&owner) {
        return Ok(());
    }
    if name == MANAGER {
        manager(broker.connection(), &owner).await?;
    } else if name.starts_with(PLAYER_PREFIX) {
        player(broker.connection(), &owner).await?;
    }
    owners.insert(name.to_owned(), owner);
    Ok(())
}

pub(super) async fn run(connection: &Connection) -> Result<(), String> {
    let broker = DBusProxy::builder(connection)
        .cache_properties(CacheProperties::No)
        .build()
        .await
        .map_err(|e| e.to_string())?;
    let mut changes = broker
        .receive_name_owner_changed()
        .await
        .map_err(|e| e.to_string())?;
    // Keep draining signals while an inventory call waits for its reply.
    // Otherwise a full signal queue can stall the very same connection.
    let (send, mut recv) = tokio::sync::mpsc::unbounded_channel();
    let watch = async {
        while let Some(signal) = changes.next().await {
            let args = signal.args().map_err(|e| e.to_string())?;
            let name = args.name().as_str();
            if !name.starts_with(':') {
                let owner = args
                    .new_owner()
                    .as_ref()
                    .map(|owner| owner.as_str().to_owned());
                send.send((name.to_owned(), owner))
                    .map_err(|error| format!("bus inventory stopped: {error}"))?;
            }
        }
        Err::<(), _>("bus ownership stream ended".to_owned())
    };
    let inventory = async {
        let proxy = broker.inner();
        let mut owners = HashMap::new();
        if read::<bool>(proxy, "NameHasOwner", &(MANAGER,)).await? {
            acquired(proxy, MANAGER, &mut owners).await?;
        }
        for name in read::<Vec<String>>(proxy, "ListNames", &()).await? {
            if !name.starts_with(':') && !owners.contains_key(&name) {
                acquired(proxy, &name, &mut owners).await?;
            }
        }
        while let Some((name, owner)) = recv.recv().await {
            match owner {
                None => {
                    owners.remove(&name);
                }
                Some(id) if owners.get(&name) != Some(&id) => {
                    acquired(proxy, &name, &mut owners).await?;
                }
                Some(_) => {}
            }
        }
        Err::<(), _>("bus ownership stream closed".to_owned())
    };
    tokio::try_join!(watch, inventory)?;
    Ok(())
}

#[cfg(test)]
mod tests;
