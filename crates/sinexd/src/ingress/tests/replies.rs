use super::*;
#[devkit::test]
async fn sixty_five_thousand_outputs_get_one_verified_ack(db: devkit::pg::TestDatabase) {
    const OUTPUTS: usize = 65_538;
    let h = Harness::start(db).await;
    let source = serde_json::to_vec(
        &(0..OUTPUTS)
            .map(|index| json!({"id":index,"command":"synthetic"}))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let (material, mut frame) = h.material_frame("bulk-material", &source);
    if let Ingress::Material { material, .. } = &mut frame {
        material.parser = "synthetic-command-array".into();
        material.parser_version = 1;
        material.input.kind = "provider-array".into();
        material.input.locator = "/synthetic/provider-array.json".into();
        material.manifest =
            sinex_model::Manifest::from_json(json!({"media_type":"application/json"}));
    }
    assert_eq!(h.send("kitty", &frame).await.refusal(), None);
    let events = (0..OUTPUTS)
        .map(|index| {
            let mut event = imported(material, 0, "synthetic");
            event.output_index = index as u64;
            event.payload["n"] = json!(index);
            event
        })
        .collect();
    let inner = Ingress::Events {
        source: Some(test_source("kitty")),
        frame: "bulk-outputs".into(),
        events,
        failures: vec![],
    };
    let bytes = serde_json::to_vec(&inner).unwrap();
    let blob = h.fixture_blob(&bytes);
    frame_bytes::write(
        &h.store_dir,
        "kitty",
        "bulk-outputs",
        &blob,
        bytes.len() as u64,
        bytes.as_slice(),
    )
    .unwrap();
    let outer = Ingress::LargeFrame {
        frame: "bulk-outputs".into(),
        blob,
        length: bytes.len() as u64,
    };
    // There is no ack subscriber for this admission. A later frame still completes.
    jetstream::new(h.client.clone())
        .publish(
            h.subjects.ingress("kitty"),
            serde_json::to_vec(&outer).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    let mut committed = PgConnection::connect(&h.url).await.unwrap();
    // Admitting 65,538 outputs takes tens of seconds on four loaded cores;
    // the per-test deadline is the hang bound, not a budget for this step.
    loop {
        let present=sqlx::query_scalar!(r#"SELECT EXISTS(SELECT 1 FROM core.ingress_frames WHERE producer='kitty' AND frame='bulk-outputs') AS "present!""#).fetch_one(&mut committed).await.unwrap();
        if present {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (_, probe) = h.material_frame("after-bulk", b"next capture\n");
    assert_eq!(h.send("kitty", &probe).await.refusal(), None);
    let mut acks = h.client.subscribe(h.subjects.ack("kitty")).await.unwrap();
    h.client.flush().await.unwrap();
    let ack = sinex_transport::producer::submit_frame(
        &h.client,
        &h.subjects,
        "kitty",
        &mut acks,
        &outer,
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(ack.refusal(), None);
    assert_eq!(ack.admitted().len(), OUTPUTS);
    assert_eq!(counts(&ack).admitted, OUTPUTS);
    assert!(ack.number > 0);
    assert_eq!(
        ack.admitted()
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        OUTPUTS
    );
    let producer = sinex_source_core::drivers::producer::Producer::connect(
        h.nats.url(),
        None,
        h.subjects.clone(),
        "kitty",
        &ProducerHello::default(),
    )
    .await
    .unwrap();
    let restored = producer.recorded(&["bulk-outputs".into()]).await.unwrap();
    assert_eq!(restored, vec![ack.clone()]);
    let repeated = sinex_transport::producer::submit_frame(
        &h.client,
        &h.subjects,
        "kitty",
        &mut acks,
        &outer,
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(repeated, ack);
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let count = sqlx::query_scalar!(
        "SELECT count(*) FROM core.events WHERE material_id=$1",
        material.0
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(count, Some(OUTPUTS as i64));
    let maximum = sqlx::query_scalar!(
        "SELECT max(output_index) FROM core.events WHERE material_id=$1",
        material.0
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(maximum, Some((OUTPUTS - 1) as i64));
}
#[devkit::test]
async fn replies_cannot_go_to_another_principal_inbox(db: devkit::pg::TestDatabase) {
    let grant = crate::ingress::fetch::Grants {
        indexed_catalog: None,
        public_context: false,
        kind_prefixes: vec!["command".into()],
        classes: vec![sinex_model::Class::Open],
        write: None,
    };
    let h = Harness::start_with_grants(
        db,
        std::collections::BTreeMap::from([("kitty".into(), grant)]),
    )
    .await;
    let (material, frame) = h.material_frame("private-material", b"source\n");
    h.send("kitty", &frame).await;
    let ack = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "private-event".into(),
                events: vec![imported(material, 0, "private event")],
                failures: vec![],
            },
        )
        .await;
    let inbox = "_INBOX.phone.other-principal";
    let mut other_inbox = h.client.subscribe(inbox).await.unwrap();
    h.client.flush().await.unwrap();
    h.client
        .publish_with_reply(
            h.subjects.request("kitty"),
            inbox,
            serde_json::to_vec(&command_surface::RunnableRequest::new(
                "event_page",
                json!({"events":[ack.admitted()[0]]}),
                sinex_model::OperationId::new().to_string(),
            ))
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    h.client.flush().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), other_inbox.next())
            .await
            .is_err()
    );
}

/// Frame names are unique per producer only. Two producers that pick the
/// same name for different frames each get their own durable
/// acknowledgment, and a resend returns it without admitting again.
#[devkit::test]
async fn producers_sharing_a_frame_name_each_get_their_own_ack(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let mut acks = Vec::new();
    for (producer, bytes) in [
        ("kitty", &b": 1760788800:0;ls\n"[..]),
        ("phone", b": 1760788801:0;pwd\n"),
    ] {
        let (material, frame) = h.material_for(producer, "shared-name", bytes);
        let Ingress::Material {
            material: frame_material,
            ..
        } = &frame
        else {
            unreachable!()
        };
        frame_bytes::write(
            &h.store_dir,
            producer,
            frame.frame(),
            &frame_material.blob,
            bytes.len() as u64,
            bytes,
        )
        .unwrap();
        let mut subscriber = h.client.subscribe(h.subjects.ack(producer)).await.unwrap();
        h.client.flush().await.unwrap();
        let submit = async |subscriber: &mut async_nats::Subscriber| {
            sinex_transport::producer::submit_frame(
                &h.client,
                &h.subjects,
                producer,
                subscriber,
                &frame,
                Duration::from_secs(20),
            )
            .await
        };
        let ack = submit(&mut subscriber).await.unwrap();
        assert_eq!(ack.refusal(), None, "{producer}: {ack:?}");
        assert_eq!(material_of(&ack), Some(material), "{producer}");
        assert_eq!(
            submit(&mut subscriber).await.unwrap(),
            ack,
            "{producer} resend"
        );
        acks.push(ack);
    }
    assert_ne!(acks[0], acks[1]);
    assert_eq!(
        h.count("SELECT count(*) FROM core.ingress_frames WHERE frame = 'shared-name'")
            .await,
        2
    );
}

fn material_of(ack: &Acknowledgment) -> Option<MaterialId> {
    super::material(ack)
}
