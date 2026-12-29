//! The copies of some bytes read outside the daemon, against the daemon's own
//! read of them.
use super::*;
use sinex_model::event_types::library::{FileCopy, item_id, item_key};

fn name(bytes: &[u8]) -> String {
    format!("blake3:{}", blake3::hash(bytes).to_hex())
}

/// A scan's reading of `path`, with an explicit capture order.
fn copy(path: &std::path::Path, part_index: u32, bytes: &[u8], class: Class) -> Event {
    let root = path.parent().unwrap().to_str().unwrap();
    let key = item_key("h", root, path.file_name().unwrap().to_str().unwrap());
    Event::build(
        &FileCopy {
            scan: format!("scan-{part_index}"),
            part_index,
            item: item_id(&key),
            item_key: key,
            scanned_at: Timestamp::from_unix_secs(1_789_372_800 + i64::from(part_index)).unwrap(),
            host: "h".into(),
            root: root.into(),
            path: path.to_str().unwrap().into(),
            content: name(bytes),
            size: bytes.len() as u64,
            sha256: String::new(),
            md5: String::new(),
            media_type: "text/plain".into(),
            width: None,
            height: None,
            duration_ms: None,
            stored: false,
            device: None,
            inode: None,
            modified_at: None,
            moved_from: None,
            move_candidates: Vec::new(),
            previous_content: None,
            vanished_at: None,
        },
        "synthetic",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(i64::from(part_index)),
        *blake3::hash(format!("{path:?} {part_index}").as_bytes()).as_bytes(),
        class,
    )
    .unwrap()
}

/// The copies both ways read now for one token, once they agree.
async fn copies(w: &World, token: &str, grants: &str, content: &str) -> sinex_media::Copies {
    let mut conn = w.reads.acquire().await.unwrap();
    sinex_store::query::set_grants(&mut conn, grants)
        .await
        .unwrap();
    let inside = sinex_library::reads::copies_of(&mut conn, content)
        .await
        .unwrap();
    let (_directory, client) = serve(w, token);
    let outside = sinex_media::copies_of(&client, content, None)
        .await
        .unwrap();
    assert_eq!(json!(outside.copies), json!(inside), "{token}");
    outside
}

fn paths(copies: &sinex_media::Copies) -> Vec<&str> {
    copies
        .copies
        .iter()
        .map(|c| c.path.rsplit('/').next().unwrap())
        .collect()
}

#[devkit::test]
async fn copies_read_outside_equal_the_daemons(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let directory = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let bytes = b"same bytes";
    let content = name(bytes);
    // A name with query punctuation, a duplicate, a path rewritten since, a
    // file gone from the disk, and a copy only a grant shows.
    let quoted = root.join(r#"a "live" \ copy"#);
    let gone = root.join("b-gone");
    let changed = root.join("c-changed");
    let guarded = root.join("d-guarded");
    std::fs::write(&quoted, bytes).unwrap();
    let live = copy(&quoted, 1, bytes, Class::Open);
    let live_id = live.id;
    admit_events(
        &w,
        vec![
            copy(&gone, 2, bytes, Class::Open),
            live,
            copy(&changed, 3, bytes, Class::Open),
            copy(&changed, 9, b"other", Class::Open),
            copy(&guarded, 4, bytes, Class::Guarded),
        ],
    )
    .await;

    let read = copies(&w, READ, "", &content).await;
    assert_eq!(paths(&read), [r#"a "live" \ copy"#, "b-gone"]);
    let operator = copies(&w, OPERATOR, "guarded", &content).await;
    assert_eq!(
        paths(&operator),
        [r#"a "live" \ copy"#, "b-gone", "d-guarded"]
    );
    assert!(
        copies(&w, READ, "", &name(b"never seen"))
            .await
            .copies
            .is_empty()
    );

    // Of the recorded copies only the one that still holds the bytes opens.
    let (_directory, client) = serve(&w, READ);
    assert_eq!(
        sinex_media::verified_copy(&client, &content).await.unwrap(),
        Some(quoted.clone())
    );

    // Losing the external bytes does not change the recorded evidence. Even
    // a same-size replacement cannot be opened as the original.
    std::fs::write(&quoted, b"else bytes").unwrap();
    let unavailable = copies(&w, READ, "", &content).await;
    assert_eq!(unavailable.as_of, read.as_of);
    assert_eq!(json!(unavailable.copies), json!(read.copies));
    assert_eq!(
        sinex_media::verified_copy(&client, &content).await.unwrap(),
        None
    );
    std::fs::remove_file(&quoted).unwrap();
    assert_eq!(
        sinex_media::verified_copy(&client, &content).await.unwrap(),
        None
    );
    std::fs::write(&quoted, bytes).unwrap();

    // An archived copy is no longer one, except where it still was.
    let (status, archived) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(format!("sinex:ev/{live_id}"), "archive"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let now = copies(&w, READ, "", &content).await;
    assert_eq!(paths(&now), ["b-gone"]);
    assert!(now.as_of > read.as_of);
    let before = sinex_media::copies_of(&client, &content, Some(read.as_of))
        .await
        .unwrap();
    assert_eq!(json!(before.copies), json!(read.copies));
    assert_eq!(
        sinex_media::verified_copy(&client, &content).await.unwrap(),
        None,
        "the file is there, but nothing live says it is this item's"
    );
}
