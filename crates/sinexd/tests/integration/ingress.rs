//! A real producer sees the daemon's durable reply, and readers see only admitted events.
use crate::support::daemon::{Daemon, OPERATOR};
use crate::support::producer::{Producer, grant, imported};
use serde_json::json;
use sinex_model::{FrameRefusal, MaterialId};
use sinex_protocol::FrameResult;

async fn setup() -> (Daemon, Producer) {
    let mut daemon = Daemon::new(&[]);
    daemon.grants = Some(json!({"kitty": grant("kitty"), "phone": grant("phone")}));
    daemon.start().await;
    let producer = Producer::connect(&daemon, "kitty").await;
    (daemon, producer)
}

#[devkit::test]
async fn materials_then_events_are_admitted_and_acknowledged_once() {
    let (daemon, producer) = setup().await;
    let mut confirmed = daemon.confirmed().await;
    let bytes = b": 1760788800:0;ls\n: 1760788801:0;pwd\n";
    let (material, frame) = producer.material("m1", bytes);
    let ack = producer.send(&frame).await;
    assert!(
        matches!(ack.result, FrameResult::Admitted { material: Some(id), .. } if id == material),
        "{ack:?}"
    );
    let events = producer.events(
        "e1",
        vec![imported(material, 0, "ls"), imported(material, 18, "pwd")],
    );
    let ack = producer.send(&events).await;
    assert!(
        matches!(ack.result, FrameResult::Admitted { counts, .. } if counts.admitted == 2),
        "{ack:?}"
    );
    assert_eq!(ack.admitted().len(), 2);
    let published = confirmed.event("command.imported").await;
    assert_eq!(published.event, ack.admitted()[0]);
    assert_eq!(published.class, sinex_model::Class::Open);
    let second = confirmed.event("command.imported").await;
    assert_eq!(second.event, ack.admitted()[1]);
    assert_eq!(second.commit_seq, ack.commit_seq().unwrap());
    confirmed.through(second.commit_seq).await;
    assert_eq!(producer.send(&events).await, ack);
    assert_eq!(
        producer
            .send_raw(serde_json::to_vec(&events).unwrap())
            .await,
        ack
    );
    let resent = producer.events("e2", vec![imported(material, 0, "ls")]);
    let repeated = producer.send(&resent).await;
    assert!(repeated.admitted().is_empty());
    assert!(
        matches!(repeated.result, FrameResult::Admitted { counts, .. } if counts.repeats == 1),
        "{repeated:?}"
    );
    let rows = daemon.rows(
        OPERATOR,
        "events where source = kitty | sort by offset | fields id, payload.command, offset",
    );
    assert_eq!(rows["total"], 2, "{rows}");
    for (index, command) in ["ls", "pwd"].iter().enumerate() {
        let row = &rows["rows"][index];
        assert_eq!(row["id"], ack.admitted()[index].to_string(), "{row}");
        assert_eq!(row["payload.command"], *command, "{row}");
        assert_eq!(row["offset"], index * 18);
    }
    let have = producer.recorded(&["m1", "e1", "never-sent"]).await;
    let names: Vec<&str> = have.iter().map(|a| a.frame.as_str()).collect();
    assert_eq!(names, ["m1", "e1"]);
    assert!(
        Producer::connect(&daemon, "phone")
            .await
            .recorded(&["e1"])
            .await
            .is_empty()
    );
}

#[devkit::test]
async fn invalid_frames_are_refused_and_recorded() {
    let (daemon, producer) = setup().await;
    let (material, frame) = producer.material("m1", b"x\n");
    assert!(producer.send(&frame).await.refusal().is_none());
    let mut wrong_type = imported(material, 0, "ls");
    wrong_type.kind.name = "not.declared".into();
    let mut missing_field = imported(material, 0, "ls");
    missing_field.payload = json!({"command": "ls"});
    let mut no_origin = imported(material, 0, "ls");
    no_origin.location = None;
    let unregistered = imported(MaterialId::new(), 0, "ls");
    for (name, event, expected) in [
        ("f-type", wrong_type, "namespace_refused"),
        ("f-schema", missing_field, "hostname"),
        ("f-origin", no_origin, "record location or parent"),
        ("f-material", unregistered, "not registered"),
    ] {
        let offered = producer.events(name, vec![event]);
        let ack = producer.send(&offered).await;
        let (kind, reason) = ack.refusal().expect("invalid frame refused");
        assert!(reason.contains(expected), "{name}: {reason}");
        if name == "f-schema" {
            assert_eq!(kind, FrameRefusal::Content);
            assert_eq!(producer.send(&offered).await, ack);
        }
        assert!(ack.admitted().is_empty());
        assert_eq!(producer.recorded(&[name]).await, vec![ack]);
    }
    let rows = daemon.rows(OPERATOR, "events where source = kitty");
    assert_eq!(
        rows["total"], 0,
        "no refused frame admitted anything: {rows}"
    );
    let garbage = producer.send_raw(b"{not json".to_vec()).await;
    assert_eq!(
        garbage.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Malformed)
    );
    let reason = garbage.refusal().unwrap().1;
    assert!(
        reason.starts_with("not a frame:") && reason.contains("at line"),
        "{reason}"
    );
}
