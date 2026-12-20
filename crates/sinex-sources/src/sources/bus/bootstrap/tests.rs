use super::*;
use crate::sources::bus::monitor::tests::private_bus;
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use zbus::connection::Builder;
use zbus::fdo::RequestNameFlags;
use zbus::message::{Flags, Header};

struct Manager {
    calls: UnboundedSender<&'static str>,
    deny: bool,
}

#[zbus::interface(name = "org.freedesktop.systemd1.Manager")]
impl Manager {
    fn subscribe(&self, #[zbus(header)] header: Header<'_>) -> zbus::fdo::Result<()> {
        assert!(header.primary().flags().contains(Flags::NoAutoStart));
        self.calls.send("subscribe").unwrap();
        if self.deny {
            return Err(zbus::fdo::Error::AccessDenied("synthetic refusal".into()));
        }
        Ok(())
    }

    fn list_units(&self, #[zbus(header)] header: Header<'_>) -> Vec<Unit> {
        assert!(header.primary().flags().contains(Flags::NoAutoStart));
        self.calls.send("list").unwrap();
        vec![]
    }
}

struct Root(UnboundedSender<&'static str>);

#[zbus::interface(name = "org.mpris.MediaPlayer2")]
impl Root {
    #[zbus(property)]
    fn identity(&self) -> String {
        self.0.send("root").unwrap();
        "Synthetic".into()
    }
}

struct Player(UnboundedSender<&'static str>);

#[zbus::interface(name = "org.mpris.MediaPlayer2.Player")]
impl Player {
    #[zbus(property)]
    fn playback_status(&self) -> String {
        self.0.send("player").unwrap();
        "Paused".into()
    }
}

async fn service(
    address: &str,
    deny: bool,
) -> (
    Connection,
    tokio::sync::mpsc::UnboundedReceiver<&'static str>,
) {
    let (calls, received) = unbounded_channel();
    let connection = Builder::address(address)
        .unwrap()
        .serve_at(
            "/org/freedesktop/systemd1",
            Manager {
                calls: calls.clone(),
                deny,
            },
        )
        .unwrap()
        .serve_at("/org/mpris/MediaPlayer2", Root(calls.clone()))
        .unwrap()
        .serve_at("/org/mpris/MediaPlayer2", Player(calls))
        .unwrap()
        .build()
        .await
        .unwrap();
    (connection, received)
}

#[devkit::test]
async fn inventory_tracks_new_players_and_resubscribes_on_manager_replacement() {
    let (_bus, address) = private_bus();
    let inventory = Builder::address(address.as_str())
        .unwrap()
        .build()
        .await
        .unwrap();
    let (first, mut original) = service(&address, false).await;
    first
        .request_name_with_flags(MANAGER, RequestNameFlags::AllowReplacement.into())
        .await
        .unwrap();
    let exercise = async {
        assert_eq!(original.recv().await, Some("subscribe"));
        assert_eq!(original.recv().await, Some("list"));
        let (next, mut changed) = service(&address, false).await;
        next.request_name("org.mpris.MediaPlayer2.Synthetic")
            .await
            .unwrap();
        assert_eq!(changed.recv().await, Some("root"));
        assert_eq!(changed.recv().await, Some("player"));
        next.request_name_with_flags(MANAGER, RequestNameFlags::ReplaceExisting.into())
            .await
            .unwrap();
        assert_eq!(changed.recv().await, Some("subscribe"));
        assert_eq!(changed.recv().await, Some("list"));
    };
    tokio::select! {
        result = run(&inventory) => panic!("inventory ended before replacement: {result:?}"),
        () = exercise => {},
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("no inventory after ownership change"),
    }
}

#[devkit::test]
async fn subscription_denial_is_a_visible_inventory_failure() {
    let (_bus, address) = private_bus();
    let inventory = Builder::address(address.as_str())
        .unwrap()
        .build()
        .await
        .unwrap();
    let (service, mut requests) = service(&address, true).await;
    service.request_name(MANAGER).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(15), run(&inventory))
        .await
        .expect("no inventory failure after refusal")
        .unwrap_err();
    assert!(
        error.contains("Subscribe") && error.contains("AccessDenied"),
        "{error}"
    );
    assert_eq!(requests.try_recv().unwrap(), "subscribe");
    assert!(requests.try_recv().is_err());
}
