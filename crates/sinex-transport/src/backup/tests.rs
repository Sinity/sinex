use super::*;

fn boundary() -> Hold {
    Hold {
        id: sinex_model::OperationId(uuid::Uuid::now_v7()),
        actor: "synthetic-backup".into(),
        created_at: sinex_model::Timestamp::now(),
        released_at: None,
        commit_position: 7,
        schema_version: 1,
    }
}

#[devkit::test]
async fn paused_producer_backup_keeps_checkpoint_before_later_acknowledgment() {
    let broker = devkit::nats::test_nats().unwrap();
    let producer = broker.prefix().to_owned();
    let client = async_nats::connect(broker.url()).await.unwrap();
    let source = Arc::new(tempfile::tempdir().unwrap());
    std::fs::write(source.path().join("checkpoint"), b"before-hold").unwrap();
    std::fs::write(source.path().join("outbox"), b"stable-frame-id:raw-bytes").unwrap();
    let publication = Publication::default();
    let captured_source = source.clone();
    let responder = BackupResponder::start(
        client.clone(),
        Subjects::sinex(),
        producer.clone(),
        publication.clone(),
        Arc::new(move |cancel| {
            let directory = tempfile::tempdir().map_err(|e| e.to_string())?;
            let files = capture_tree(captured_source.path(), directory.path(), &cancel)?;
            Ok(Captured { directory, files })
        }),
    )
    .await
    .unwrap();
    let paused = PausedProducer::pause(client.clone(), Subjects::sinex(), producer.clone())
        .await
        .unwrap();
    // An acknowledgment arriving after P may not delete raw bytes or advance
    // this checkpoint.
    let later_source = source.clone();
    let (attempting, attempted) = tokio::sync::oneshot::channel();
    let advance = tokio::spawn(async move {
        attempting.send(()).unwrap();
        let _publication: tokio::sync::OwnedRwLockReadGuard<()> = publication.enter().await;
        std::fs::write(later_source.path().join("checkpoint"), b"after-hold").unwrap();
        std::fs::remove_file(later_source.path().join("outbox")).unwrap();
    });
    attempted.await.unwrap();
    let output = tempfile::tempdir().unwrap();
    let files = paused.acquire(&boundary(), output.path()).await.unwrap();
    assert_eq!(files.len(), 2);
    paused.release().await.unwrap();
    advance.await.unwrap();
    assert_eq!(
        std::fs::read(output.path().join("checkpoint")).unwrap(),
        b"before-hold"
    );
    assert_eq!(
        std::fs::read(output.path().join("outbox")).unwrap(),
        b"stable-frame-id:raw-bytes"
    );
    // Only captured producer bytes are restored alongside old core P. The later
    // checkpoint cannot cause the kept frame to be skipped on restart.
    std::fs::write(
        source.path().join("checkpoint"),
        std::fs::read(output.path().join("checkpoint")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        std::fs::read(source.path().join("checkpoint")).unwrap(),
        b"before-hold"
    );
    paused.release().await.unwrap();
    drop(responder);
}

#[devkit::test]
async fn producer_restart_refuses_the_old_pause_instead_of_copying_new_state() {
    let broker = devkit::nats::test_nats().unwrap();
    let producer = broker.prefix().to_owned();
    let client = async_nats::connect(broker.url()).await.unwrap();
    let callback: Arc<dyn Fn(Arc<AtomicBool>) -> Result<Captured, String> + Send + Sync> =
        Arc::new(|_cancel| {
            Ok(Captured {
                directory: tempfile::tempdir().map_err(|e| e.to_string())?,
                files: Vec::new(),
            })
        });
    let responder = BackupResponder::start(
        client.clone(),
        Subjects::sinex(),
        producer.clone(),
        Publication::default(),
        callback.clone(),
    )
    .await
    .unwrap();
    let paused = PausedProducer::pause(client.clone(), Subjects::sinex(), producer.clone())
        .await
        .unwrap();
    drop(responder);
    // Flush a new subscription only after the old task's abort has run.
    tokio::task::yield_now().await;
    let _restarted = BackupResponder::start(
        client,
        Subjects::sinex(),
        producer.clone(),
        Publication::default(),
        callback,
    )
    .await
    .unwrap();
    let output = tempfile::tempdir().unwrap();
    assert!(
        paused
            .acquire(&boundary(), output.path())
            .await
            .unwrap_err()
            .contains("did not copy its files")
    );
}

#[devkit::test]
fn captured_bytes_survive_source_deletion_and_reject_symlinks() {
    let source = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("raw"), b"kept-source-bytes").unwrap();
    let files = capture_tree(source.path(), output.path(), &AtomicBool::new(false)).unwrap();
    std::fs::remove_file(source.path().join("raw")).unwrap();
    assert_eq!(
        std::fs::read(output.path().join("raw")).unwrap(),
        b"kept-source-bytes"
    );
    let captured = Captured {
        directory: output,
        files,
    };
    validate(&captured, &AtomicBool::new(false)).unwrap();
    std::os::unix::fs::symlink("missing", source.path().join("link")).unwrap();
    let refused = tempfile::tempdir().unwrap();
    assert!(capture_tree(source.path(), refused.path(), &AtomicBool::new(false)).is_err());
}

#[devkit::test]
fn captured_spool_preserves_holes_and_hashes_logical_bytes() {
    use std::os::unix::fs::MetadataExt;
    let source = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let mut file = std::fs::File::create(source.path().join("spool")).unwrap();
    file.seek(SeekFrom::Start(1 << 20)).unwrap();
    std::io::Write::write_all(&mut file, b"record").unwrap();
    file.set_len(3 << 20).unwrap();
    file.sync_all().unwrap();
    let mut expected = vec![0; 3 << 20];
    expected[1 << 20..(1 << 20) + 6].copy_from_slice(b"record");
    let files = capture_tree(source.path(), output.path(), &AtomicBool::new(false)).unwrap();
    assert_eq!(
        files[0].blake3,
        blake3::hash(&expected).to_hex().to_string()
    );
    let copy = output.path().join("spool");
    assert_eq!(std::fs::read(&copy).unwrap(), expected);
    if let Ok((start, _)) = crate::sparse::data_range(&file, 0, 3 << 20)
        && start > 0
    {
        assert!(copy.metadata().unwrap().blocks() * 512 < 1 << 20);
    }
}

#[devkit::test]
fn cancellation_stops_copy_at_a_transfer_unit() {
    let flag = AtomicBool::new(false);
    let mut input = tempfile::tempfile().unwrap();
    std::io::Write::write_all(&mut input, &vec![7; 128 * 1024]).unwrap();
    let mut output = Vec::new();
    let error = crate::sparse::transfer(
        &mut input,
        128 * 1024,
        crate::sparse::data_range,
        || cancelled(&flag).map_err(std::io::Error::other),
        |_, bytes| {
            output.extend_from_slice(bytes);
            flag.store(true, Ordering::Release);
            Ok(())
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("cancelled"));
    assert_eq!(output, vec![7; 64 * 1024]);
    let source = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("raw"), b"producer bytes").unwrap();
    assert!(
        capture_tree(source.path(), destination.path(), &flag)
            .unwrap_err()
            .contains("cancelled")
    );
    assert!(!destination.path().join("raw").exists());
}

#[devkit::test]
async fn wait_markers_stay_outside_the_response_hash() {
    use sinex_protocol::replies::ReplyFrame;
    let broker = devkit::nats::test_nats().unwrap();
    let producer = broker.prefix().to_owned();
    let client = async_nats::connect(broker.url()).await.unwrap();
    let subject = broker.subject("backup.wait");
    let prefix = Subjects::sinex().backup_inbox(&producer);
    let mut incoming = client.subscribe(subject.clone()).await.unwrap();
    let mut observed = client.subscribe(format!("{prefix}.>")).await.unwrap();
    client.flush().await.unwrap();
    let (finish, finished) = tokio::sync::oneshot::channel();
    let daemon = client.clone();
    let server = tokio::spawn(async move {
        let message = incoming.next().await.unwrap();
        crate::replies::respond_json_wait(
            &daemon,
            message.reply.unwrap().to_string(),
            async move {
                finished.await.unwrap();
                Some(serde_json::json!({"generation":"sealed"}))
            },
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    });
    let observer = tokio::spawn(async move {
        while let Some(message) = observed.next().await {
            if matches!(
                serde_json::from_slice::<ReplyFrame>(&message.payload),
                Ok(ReplyFrame::Waiting { .. })
            ) {
                finish.send(()).unwrap();
                return;
            }
        }
        panic!("sealing never advertised its wait");
    });
    let value: serde_json::Value = crate::replies::request_inbox(
        &client,
        subject,
        prefix,
        b"{}".to_vec(),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(value, serde_json::json!({"generation":"sealed"}));
    observer.await.unwrap();
    server.await.unwrap();
}

#[devkit::test]
async fn unacknowledged_pause_reply_ends_that_backup_before_the_next_request() {
    use sinex_protocol::replies::{FlowAck, ReplyFrame};
    let broker = devkit::nats::test_nats().unwrap();
    let producer = broker.prefix().to_owned();
    let client = async_nats::connect(broker.url()).await.unwrap();
    let subjects = Subjects::sinex();
    let callback: Arc<dyn Fn(Arc<AtomicBool>) -> Result<Captured, String> + Send + Sync> =
        Arc::new(|_| {
            Ok(Captured {
                directory: tempfile::tempdir().map_err(|e| e.to_string())?,
                files: Vec::new(),
            })
        });
    let _responder = BackupResponder::start(
        client.clone(),
        subjects.clone(),
        producer.clone(),
        Publication::default(),
        callback,
    )
    .await
    .unwrap();
    let inbox = format!("{}.cancelled", subjects.backup_inbox(&producer));
    let mut response = client.subscribe(inbox.clone()).await.unwrap();
    client.flush().await.unwrap();
    client
        .publish_with_reply(
            subjects.backup(&producer),
            inbox.clone(),
            serde_json::to_vec(&Request::Pause {
                token: "abandoned-coordinator".into(),
            })
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    let frame = response.next().await.unwrap();
    let ReplyFrame::Data { stream, .. } =
        crate::chunks::reply(frame.headers.as_ref(), &frame.payload).unwrap()
    else {
        panic!("expected paused response data");
    };
    // Refuse acknowledgment of the pause reply. The producer must end that
    // backup before the daemon's next request, rather than waiting for expiry.
    client
        .publish(
            format!("{inbox}.flow"),
            serde_json::to_vec(&FlowAck::Cancel { stream })
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    let next = PausedProducer::pause(client, subjects, producer.clone())
        .await
        .unwrap();
    next.release().await.unwrap();
}
