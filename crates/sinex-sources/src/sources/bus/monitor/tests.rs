use super::*;
use crate::sources::bus::parser::Statistics;
use sinex_model::bus;
use sinex_model::event_types::capture::SequenceGap;
use sinex_source_core::capture::Child;
use sinex_source_core::drivers::pcapng::{self, Block};
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

struct Echo;

#[zbus::interface(name = "org.example.Echo")]
impl Echo {
    fn echo(&self, value: &str) -> String {
        value.to_owned()
    }
}

/// A private session bus configured entirely here, so it starts the same
/// with or without the host's D-Bus files (a hosted runner has no
/// `/etc/dbus-1/session.conf`). The standard session policy allows the
/// monitor to eavesdrop.
pub(in crate::sources::bus) fn private_bus() -> (Child, String) {
    // The daemon reads its configuration once, before it prints the address.
    let configuration = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        configuration.path(),
        r#"<busconfig>
  <type>session</type>
  <listen>unix:tmpdir=/tmp</listen>
  <auth>EXTERNAL</auth>
  <policy context="default">
    <allow send_destination="*" eavesdrop="true"/>
    <allow eavesdrop="true"/>
    <allow own="*"/>
  </policy>
</busconfig>"#,
    )
    .unwrap();
    let mut daemon = Child::spawn(
        Command::new("dbus-daemon")
            .arg("--config-file")
            .arg(configuration.path())
            .args(["--nofork", "--print-address=1"])
            .stdout(Stdio::piped()),
    )
    .unwrap();
    let mut address = String::new();
    BufReader::new(daemon.stdout().unwrap())
        .read_line(&mut address)
        .unwrap();
    assert!(address.starts_with("unix:"));
    (daemon, address.trim().to_owned())
}

#[devkit::test]
async fn private_bus_capture_keeps_every_message_and_counts_a_drop() {
    let (_daemon, address) = private_bus();
    let address = address.as_str();
    let (bus, packets) = tokio::time::timeout(Duration::from_secs(15), async {
        let server = Builder::address(address)
            .unwrap()
            .serve_at("/org/example/Echo", Echo)
            .unwrap()
            .build()
            .await
            .unwrap();
        let caller = Builder::address(address).unwrap().build().await.unwrap();
        let from = caller.unique_name().unwrap().as_str();
        let to = server.unique_name().unwrap().as_str();
        let mut bus = connect(address).await.unwrap();
        let reply = caller
            .call_method(
                Some(to),
                "/org/example/Echo",
                Some("org.example.Echo"),
                "Echo",
                &("synthetic",),
            )
            .await
            .unwrap();
        assert_eq!(reply.body().deserialize::<String>().unwrap(), "synthetic");

        // Include the broker's post-conversion traffic. The directed reply
        // fences the capture without a timing-based drain or a live bus.
        let mut packets = Vec::new();
        let mut call = None;
        loop {
            let message = bus.stream.next().await.unwrap().unwrap();
            assert!(message.data().fds().is_empty());
            let data = message.data().to_vec();
            let header = bus::decode_header(&data).unwrap();
            packets.push(data);
            if header.sender.as_deref() == Some(from) && header.destination.as_deref() == Some(to) {
                assert_eq!(header.member.as_deref(), Some("Echo"));
                assert!(call.replace(header.serial).is_none());
            } else if header.sender.as_deref() == Some(to)
                && header.destination.as_deref() == Some(from)
            {
                assert_eq!(header.message_type, 2);
                assert_eq!(
                    header.reply_serial,
                    Some(call.expect("unicast call before its reply"))
                );
                assert_eq!(message.data().to_vec(), reply.data().to_vec());
                break;
            }
        }
        (bus, packets)
    })
    .await
    .expect("private monitor did not deliver the call and reply");

    let bootstrap = bus.inventory.unique_name().unwrap().as_str();
    for overflow in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut writer = Writer::open(
            sinex_model::Timestamp::now,
            root.path(),
            &bus.id,
            bootstrap,
            false,
        )
        .unwrap();
        let accepted = packets.len() - usize::from(overflow);
        if overflow {
            writer.stall_until_close(accepted);
        }
        for packet in &packets {
            writer.push(packet.clone(), 0).unwrap();
        }
        assert_eq!(writer.close().unwrap(), accepted as u64);
        let bytes = std::fs::read(root.path().join("000000000000.pcapng")).unwrap();
        let mut stored = Vec::new();
        let mut gaps = Vec::new();
        for (start, end) in pcapng::frame(&bytes).0 {
            match pcapng::decode(&bytes[start..end], true).unwrap().unwrap().0 {
                Block::Packet {
                    packet_id, data, ..
                } => {
                    assert_eq!(packet_id, stored.len() as u64 + 1);
                    stored.push(data.to_vec());
                }
                Block::Statistics { metadata, .. } => {
                    let stats: Statistics = serde_json::from_str(&metadata).unwrap();
                    gaps.extend(stats.gap);
                }
                _ => {}
            }
        }
        assert_eq!(stored, &packets[..accepted]);
        assert_eq!(gaps.len(), usize::from(overflow));
        if overflow {
            let missing = packets.len() as u64;
            assert_eq!(gaps[0].reason, "overflow");
            assert_eq!(
                gaps[0].sequence,
                Some(SequenceGap {
                    first_missing: missing,
                    last_missing: missing,
                })
            );
        }
    }
}
