use super::*;
use sqlx::Connection;
use std::io::Write;

#[devkit::test]
async fn put_then_read_range(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = std::env::temp_dir().join(format!("sinex-blobs-{}", uuid::Uuid::now_v7()));
    let blobs = Blobs::open(&dir).unwrap();
    let name = blobs.put(b"hello world").unwrap();
    assert_eq!(
        name,
        format!("blake3:{}", blake3::hash(b"hello world").to_hex())
    );
    assert_eq!(
        blobs
            .read_range(&blobs.locate(&mut conn, &name).await.unwrap(), 6, 5)
            .unwrap(),
        b"world"
    );
    assert!(blobs.contains(&mut conn, &name).await.unwrap());
    assert!(
        !blobs
            .contains(
                &mut conn,
                &format!("blake3:{}", blake3::hash(b"other").to_hex())
            )
            .await
            .unwrap()
    );
    assert!(blobs.contains(&mut conn, "sha256:00").await.is_err());
    std::fs::remove_dir_all(dir).unwrap();
}

/// A batch's names are checked together, committed and pending alike, and a
/// segment that no longer holds a committed extent's bytes reports it.
#[devkit::test]
async fn first_missing_checks_a_selection(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let first = blobs.put(b"first committed").unwrap();
    let second = blobs.put(b"second committed").unwrap();
    for name in [&first, &second] {
        sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,16,'present')")
            .bind(name)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    commit_pending_extents(&mut conn, &blobs, &[first.clone(), second.clone()])
        .await
        .unwrap();
    let pending = blobs.put(b"still pending").unwrap();
    let absent = format!("blake3:{}", blake3::hash(b"absent").to_hex());
    let held = vec![
        first.clone(),
        pending.clone(),
        second.clone(),
        first.clone(),
    ];
    assert_eq!(blobs.first_missing(&mut conn, &held).await.unwrap(), None);
    let mut with_absent = held.clone();
    with_absent.insert(2, absent.clone());
    assert_eq!(
        blobs.first_missing(&mut conn, &with_absent).await.unwrap(),
        Some(absent)
    );
    // Shorten the shared segment to end inside the second committed extent.
    let located = blobs.locate(&mut conn, &second).await.unwrap();
    let extent = located.extents().unwrap().remove(0);
    let segment = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join(&extent.segment))
        .unwrap();
    segment.set_len(extent.end() - 1).unwrap();
    assert_eq!(
        blobs.first_missing(&mut conn, &held).await.unwrap(),
        Some(second)
    );
}

#[devkit::test]
async fn plain_copy_and_stored_reader_keep_exact_bytes(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = std::env::temp_dir().join(format!("sinex-plain-copy-{}", uuid::Uuid::now_v7()));
    let blobs = Blobs::open(&dir).unwrap();
    let bytes: Vec<u8> = (0..(8 << 20)).map(|n| (n % 251) as u8).collect();
    let name = blobs.put(&bytes).unwrap();
    struct Compare<'a> {
        expected: &'a [u8],
        through: usize,
    }
    impl std::io::Write for Compare<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            assert_eq!(
                bytes,
                &self.expected[self.through..self.through + bytes.len()]
            );
            self.through += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut out = Compare {
        expected: &bytes,
        through: 0,
    };
    assert_eq!(
        blobs
            .copy_to(&blobs.locate(&mut conn, &name).await.unwrap(), &mut out)
            .unwrap(),
        bytes.len() as u64
    );
    assert_eq!(out.through, bytes.len());
    assert!(
        blobs
            .read_plain(
                &blobs.locate(&mut conn, &name).await.unwrap(),
                Some(bytes.len() as u64 + 1),
                || Ok(())
            )
            .is_err()
    );
    let mut reader = blobs
        .read_plain(
            &blobs.locate(&mut conn, &name).await.unwrap(),
            Some(bytes.len() as u64),
            || Ok(()),
        )
        .unwrap();
    let mut prefix = [0; 19];
    reader.read_exact(&mut prefix).unwrap();
    assert_eq!(prefix, bytes[..19]);
    drop(reader);
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
async fn checked_plain_copy_stops_after_its_consumer_cancels(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    use std::sync::atomic::{AtomicBool, Ordering};
    struct CancelAfterWrite {
        cancel: Arc<AtomicBool>,
        written: usize,
    }
    impl Write for CancelAfterWrite {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.written += bytes.len();
            self.cancel.store(true, Ordering::Relaxed);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let dir = std::env::temp_dir().join(format!("sinex-cancel-copy-{}", uuid::Uuid::now_v7()));
    let blobs = Blobs::open(&dir).unwrap();
    let length = 1 << 20;
    let name = blobs.put(&vec![b'x'; length]).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut output = CancelAfterWrite {
        cancel: cancel.clone(),
        written: 0,
    };
    let result = blobs.copy_to_checked(
        &blobs.locate(&mut conn, &name).await.unwrap(),
        &mut output,
        move || {
            if cancel.load(Ordering::Relaxed) {
                Err(std::io::Error::other("synthetic cancellation").into())
            } else {
                Ok(())
            }
        },
    );
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("synthetic cancellation")
    );
    assert!(output.written > 0 && output.written < length);
    std::fs::remove_dir_all(dir).unwrap();
}

mod chunks;
mod group_readback;
mod kept_segment;
mod rotation;

#[devkit::test]
async fn scoped_plain_seek_owns_verified_bytes_and_rechecks_cancellation_on_cached_reads(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = std::env::temp_dir().join(format!("sinex-plain-seek-{}", uuid::Uuid::now_v7()));
    let blobs = Blobs::open(&dir).unwrap();
    let bytes = b"first record\nsecond record\nthird record\n";
    let name = blobs.put(bytes).unwrap();
    assert!(
        blobs
            .read_plain_seek(
                &blobs.locate(&mut conn, &name).await.unwrap(),
                bytes.len() as u64 + 1,
                || Ok(())
            )
            .is_err()
    );
    let key = sinex_sealing::new_key().unwrap();
    let sealed = blobs
        .put_sealed_reader(std::io::Cursor::new(bytes), &key)
        .unwrap();
    assert!(
        blobs
            .read_plain_seek(
                &blobs.locate(&mut conn, &sealed).await.unwrap(),
                bytes.len() as u64,
                || Ok(())
            )
            .is_err()
    );
    let cancelled = Arc::new(AtomicBool::new(false));
    let check = cancelled.clone();
    let mut reader = blobs
        .read_plain_seek(
            &blobs.locate(&mut conn, &name).await.unwrap(),
            bytes.len() as u64,
            move || {
                if check.load(Ordering::Relaxed) {
                    return Err(hashed_blobs::Error::Io(std::io::Error::other("cancelled")));
                }
                Ok(())
            },
        )
        .unwrap();
    drop(blobs);
    reader.seek(SeekFrom::Start(13)).unwrap();
    let mut record = [0; 14];
    reader.read_exact(&mut record).unwrap();
    assert_eq!(&record, b"second record\n");
    reader.seek(SeekFrom::End(-13)).unwrap();
    let mut end = Vec::new();
    reader.read_to_end(&mut end).unwrap();
    assert_eq!(end, b"third record\n");
    assert!(reader.seek(SeekFrom::Start(0)).is_ok());
    cancelled.store(true, Ordering::Relaxed);
    assert!(reader.read(&mut record).is_err());
    assert!(reader.seek(SeekFrom::Start(0)).is_err());
    drop(reader);
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
async fn grouped_extents_commit_with_rows_and_recovery_truncates_only_the_tail(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let first = blobs.put(b"first stored bytes").unwrap();
    let second = blobs.put(b"second stored bytes").unwrap();
    assert!(
        !dir.path().join(SEGMENT).exists(),
        "preparation has no installed segment"
    );
    let mut tx = conn.begin().await.unwrap();
    let extent_commit = blobs
        .commit_extents(&mut tx, &[first.clone(), second.clone()])
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO core.blobs(hash,size,status) VALUES($1,20,'present'),($2,21,'present')",
    )
    .bind(&first)
    .bind(&second)
    .execute(&mut *tx)
    .await
    .unwrap();
    {
        let state = blobs.state().unwrap();
        assert_eq!(state.groups.len(), 1);
        assert_eq!(state.groups[0].extents.len(), 2);
        assert_eq!(state.groups[0].metrics.syncs, 1);
    }
    tx.commit().await.unwrap();
    blobs.acknowledge(extent_commit).unwrap();
    let committed = std::fs::metadata(dir.path().join(SEGMENT)).unwrap().len();
    let orphan = blobs.put(b"synced but no database commit").unwrap();
    let mut tx = conn.begin().await.unwrap();
    let uncommitted = blobs
        .commit_extents(&mut tx, std::slice::from_ref(&orphan))
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    drop(uncommitted);
    let published: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM core.blob_extents WHERE hash=$1)")
            .bind(&orphan)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let boundary: i64 =
        sqlx::query_scalar("SELECT committed_end FROM core.blob_segments WHERE segment=$1")
            .bind(SEGMENT)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(!published, "rollback cannot publish its appended extent");
    assert_eq!(
        boundary as u64, committed,
        "the extent and boundary roll back together"
    );
    assert!(std::fs::metadata(dir.path().join(SEGMENT)).unwrap().len() > committed);
    drop(blobs);
    let reopened = Blobs::open(dir.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(
        std::fs::metadata(dir.path().join(SEGMENT)).unwrap().len(),
        committed
    );
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &first).await.unwrap())
            .unwrap(),
        b"first stored bytes"
    );
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &second).await.unwrap())
            .unwrap(),
        b"second stored bytes"
    );
    assert!(!reopened.contains(&mut conn, &orphan).await.unwrap());
}

#[devkit::test]
async fn orphan_extents_are_marked_before_punch_and_committed_siblings_survive(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let keep = blobs.put(b"keep sibling").unwrap();
    let orphan = blobs.put(b"orphan").unwrap();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,12,'present')")
        .bind(&keep)
        .execute(&mut conn)
        .await
        .unwrap();
    commit_pending_extents(&mut conn, &blobs, &[keep.clone(), orphan.clone()])
        .await
        .unwrap();
    let result = delete_unreferenced_extents(&mut conn, &blobs)
        .await
        .unwrap();
    assert_eq!(result, std::slice::from_ref(&orphan));
    assert!(!blobs.contains(&mut conn, &orphan).await.unwrap());
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &keep).await.unwrap())
            .unwrap(),
        b"keep sibling"
    );
    drop(blobs);
    let reopened = Blobs::open(dir.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &keep).await.unwrap())
            .unwrap(),
        b"keep sibling"
    );
    assert!(!reopened.contains(&mut conn, &orphan).await.unwrap());
}

#[devkit::test]
async fn seekable_preparation_streams_from_its_current_position_without_appending_on_read(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    use std::io::{Seek, SeekFrom};
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let bytes = vec![b'x'; 2 * BLOB_FRAME_BYTES + 17];
    let mut input = std::io::Cursor::new([b"skip".as_slice(), bytes.as_slice()].concat());
    input.seek(SeekFrom::Start(4)).unwrap();
    let name = blobs.put_seekable(&mut input).unwrap();
    input.seek(SeekFrom::Start(4)).unwrap();
    assert_eq!(blobs.put_seekable(&mut input).unwrap(), name);
    assert_eq!(blobs.state().unwrap().prepared.len(), 1);
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &name).await.unwrap())
            .unwrap(),
        bytes
    );
    assert!(blobs.state().unwrap().groups.is_empty());
    assert!(
        !dir.path().join(SEGMENT).exists(),
        "a prepared read must not append"
    );
}

#[devkit::test]
async fn a_selected_extent_beyond_the_boundary_is_refused_without_changing_bytes(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let name = blobs.put(b"stored bytes").unwrap();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,14,'present')")
        .bind(&name)
        .execute(&mut conn)
        .await
        .unwrap();
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&name))
        .await
        .unwrap();
    let path = root.path().join(SEGMENT);
    let original = std::fs::read(&path).unwrap();
    drop(blobs);
    sqlx::query("UPDATE core.blob_segments SET committed_end=0")
        .execute(&mut conn)
        .await
        .unwrap();
    let reopened = Blobs::open(root.path()).unwrap();
    assert!(
        reopened
            .locate(&mut conn, &name)
            .await
            .err()
            .expect("the selected descriptor must be refused")
            .to_string()
            .contains("committed segment boundary")
    );
    assert_eq!(std::fs::read(path).unwrap(), original);
}

#[devkit::test]
async fn recovery_finishes_catalog_deletion_after_an_earlier_punch_removed_its_extent(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let name = Hash::of(b"already punched").to_string();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,15,'deleting')")
        .bind(&name)
        .execute(&mut conn)
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    blobs.recover(&mut conn).await.unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM core.blobs WHERE hash=$1")
        .bind(name)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(status, "removed");
}

#[devkit::test]
async fn an_unloaded_existing_index_never_truncates_stored_segments(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let original_name = blobs.put(b"original").unwrap();
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&original_name))
        .await
        .unwrap();
    drop(blobs);
    let path = root.path().join(SEGMENT);
    let original = std::fs::read(&path).unwrap();
    let reopened = Blobs::open(root.path()).unwrap();
    let later = reopened.put(b"later").unwrap();
    assert!(
        commit_pending_extents(&mut conn, &reopened, std::slice::from_ref(&later))
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(path).unwrap(), original);
}

#[devkit::test]
async fn readmitting_bytes_clears_a_failed_deletion_marker_in_the_same_commit(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let name = blobs.put(b"bytes kept after a failed punch").unwrap();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,31,'present')")
        .bind(&name)
        .execute(&mut conn)
        .await
        .unwrap();
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&name))
        .await
        .unwrap();
    sqlx::query("UPDATE core.blobs SET status='deleting' WHERE hash=$1")
        .bind(&name)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE core.blob_extents SET deleting=true WHERE hash=$1")
        .bind(&name)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(blobs.put(b"bytes kept after a failed punch").unwrap(), name);
    let mut tx = conn.begin().await.unwrap();
    crate::stages::register_unparsed(
        &mut tx,
        &crate::stages::Unparsed {
            id: sinex_model::MaterialId::new(),
            binding: "synthetic".into(),
            input: sinex_model::InputRef {
                kind: "file".into(),
                locator: "/synthetic".into(),
                host: "test".into(),
            },
            observation: Default::default(),
            blob: name.clone(),
            length: 31,
            manifest: Default::default(),
        },
    )
    .await
    .unwrap();
    let deleting: bool = sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
        .bind(&name)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert!(
        !deleting,
        "registration clears the marker before extent commit"
    );
    let extent_commit = blobs
        .commit_extents(&mut tx, std::slice::from_ref(&name))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    blobs.acknowledge(extent_commit).unwrap();
    drop(blobs);
    let reopened = Blobs::open(root.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &name).await.unwrap())
            .unwrap(),
        b"bytes kept after a failed punch"
    );
}

#[devkit::test]
async fn empty_material_has_one_extent_and_no_decoded_bytes(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let name = blobs.put(b"").unwrap();
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&name))
        .await
        .unwrap();
    let descriptors = blobs
        .descriptors(&blobs.locate(&mut conn, &name).await.unwrap())
        .unwrap();
    assert_eq!(descriptors.len(), 1);
    let extent = hashed_blobs::Extent::decode(&descriptors[0]).unwrap();
    assert_eq!(extent.decoded_len, 0);
    assert!(extent.len > 0);
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &name).await.unwrap())
            .unwrap(),
        b""
    );
}

#[devkit::test]
async fn extent_commit_records_a_new_extent_among_unrelated_catalog_history(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let name = blobs.put(b"existing bytes").unwrap();
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&name))
        .await
        .unwrap();
    // Unrelated rows need no segment bytes: this test never loads or reads them.
    sqlx::query("INSERT INTO core.blobs(hash,size,status) SELECT 'blake3:'||lpad(to_hex(n),64,'0'),1,'present' FROM generate_series(1,8192) n")
        .execute(&mut conn).await.unwrap();
    sqlx::query("INSERT INTO core.blob_extents(hash,descriptor,deleting) SELECT b.hash,x.descriptor,false FROM core.blobs b CROSS JOIN core.blob_extents x WHERE x.hash=$1")
        .bind(&name).execute(&mut conn).await.unwrap();
    let new = blobs.put(b"one new extent").unwrap();
    let mut tx = conn.begin().await.unwrap();
    let extent_commit = blobs
        .commit_extents(&mut tx, std::slice::from_ref(&new))
        .await
        .unwrap();
    let recorded: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM core.blob_extents WHERE hash=$1 AND NOT deleting)",
    )
    .bind(&new)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert!(recorded);
    let mismatched: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM core.blob_extents x JOIN core.blobs b ON b.hash=x.hash WHERE x.deleting IS DISTINCT FROM (b.status='deleting'))")
        .fetch_one(&mut *tx).await.unwrap();
    assert!(!mismatched);
    tx.commit().await.unwrap();
    blobs.acknowledge(extent_commit).unwrap();
}

#[devkit::test]
async fn new_extents_inherit_only_their_own_catalog_deletion_marker(db: devkit::pg::TestDatabase) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let deleting = blobs.put(b"deleted catalog").unwrap();
    let uncatalogued = blobs.put(b"uncatalogued chunk").unwrap();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,15,'deleting')")
        .bind(&deleting)
        .execute(&mut conn)
        .await
        .unwrap();
    commit_pending_extents(&mut conn, &blobs, &[deleting.clone(), uncatalogued.clone()])
        .await
        .unwrap();
    for (name, expected) in [(&deleting, true), (&uncatalogued, false)] {
        let actual: bool =
            sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
                .bind(name)
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(actual, expected);
    }
    // Independently marked orphan extents stay marked when another group commits.
    sqlx::query("UPDATE core.blob_extents SET deleting=true WHERE hash=$1")
        .bind(&uncatalogued)
        .execute(&mut conn)
        .await
        .unwrap();
    let new = blobs.put(b"unrelated new group").unwrap();
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&new))
        .await
        .unwrap();
    let marked: bool = sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
        .bind(&uncatalogued)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(marked);
}

#[devkit::test]
async fn a_failed_sync_group_crossed_by_another_admission_stays_private_until_retry(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(blobs.clone()));
    let first = b"first pending source";
    let second = b"unrelated admission";
    let a = material(&blobs.put(first).unwrap(), first.len() as u64);
    let b = material(&blobs.put(second).unwrap(), second.len() as u64);
    sqlx::raw_sql(
        "CREATE FUNCTION core.refuse_group() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN RAISE EXCEPTION 'fixture refused commit'; END $$;
         CREATE CONSTRAINT TRIGGER refuse_group AFTER INSERT ON core.blob_extents
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION core.refuse_group()",
    )
    .execute(&mut *writer)
    .await
    .unwrap();
    let mut failed = writer.begin().await.unwrap();
    failed.register_unparsed(&a).await.unwrap();
    assert!(
        failed
            .commit()
            .await
            .unwrap_err()
            .to_string()
            .contains("fixture refused commit")
    );
    sqlx::query("DROP TRIGGER refuse_group ON core.blob_extents")
        .execute(&mut *writer)
        .await
        .unwrap();
    assert_eq!(blobs.state().unwrap().groups.len(), 1);
    writer.begin().await.unwrap().commit().await.unwrap();
    let empty: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT FROM core.blob_extents) AND NOT EXISTS(SELECT FROM core.blob_segments)"
    ).fetch_one(&mut *writer).await.unwrap();
    assert!(
        empty,
        "an empty transaction must not publish the failed group"
    );
    let mut next = writer.begin().await.unwrap();
    next.register_unparsed(&b).await.unwrap();
    next.commit().await.unwrap();
    let catalog: Vec<String> = sqlx::query_scalar("SELECT hash FROM core.blob_extents")
        .fetch_all(&mut *writer)
        .await
        .unwrap();
    assert_eq!(catalog, std::slice::from_ref(&b.blob));
    let end = std::fs::metadata(root.path().join(SEGMENT)).unwrap().len();
    let mut retry = writer.begin().await.unwrap();
    retry.register_unparsed(&a).await.unwrap();
    retry.commit().await.unwrap();
    assert_eq!(
        std::fs::metadata(root.path().join(SEGMENT)).unwrap().len(),
        end
    );
    assert!(blobs.state().unwrap().crossed.is_empty());
    drop(writer);
    drop(blobs);
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let reopened = Blobs::open(root.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    for (name, bytes) in [(&a.blob, first.as_slice()), (&b.blob, second.as_slice())] {
        assert_eq!(
            reopened
                .read(&reopened.locate(&mut conn, name).await.unwrap())
                .unwrap(),
            bytes
        );
    }
}

#[devkit::test]
async fn admission_commits_only_its_material_and_empty_drain_keeps_unadmitted_bytes(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    // The source keeps its original until the material's admission answers.
    let original_a = b"source A awaiting admission";
    let a = blobs.put(original_a).unwrap();
    let original_b = b"source B admitted first";
    let b = blobs.put(original_b).unwrap();
    let b_material = material(&b, original_b.len() as u64);
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(blobs.clone()));
    let mut refused = writer.begin().await.unwrap();
    refused.register_unparsed(&b_material).await.unwrap();
    refused.rollback().await.unwrap();
    assert!(blobs.state().unwrap().groups.is_empty());
    // A real segment-open I/O failure leaves the transaction unacknowledged
    // and preparations owned by their source. Repair, then retry the same input.
    let obstruction = root.path().join("segments");
    std::fs::write(&obstruction, b"synthetic filesystem obstruction").unwrap();
    let mut failed = writer.begin().await.unwrap();
    failed.register_unparsed(&b_material).await.unwrap();
    assert!(matches!(
        failed.commit().await.unwrap_err(),
        crate::Error::Blob(hashed_blobs::Error::Io(_))
    ));
    let registered: i64 = sqlx::query_scalar("SELECT count(*) FROM raw.materials")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert_eq!(registered, 0);
    assert!(
        blobs.contains(&mut conn, &a).await.unwrap()
            && blobs.contains(&mut conn, &b).await.unwrap()
    );
    std::fs::remove_file(&obstruction).unwrap();
    let mut accepted = writer.begin().await.unwrap();
    accepted.register_unparsed(&b_material).await.unwrap();
    accepted.commit().await.unwrap();
    {
        let state = blobs.state().unwrap();
        assert!(state.prepared.contains_key(&parse(&a).unwrap()));
        assert!(!state.prepared.contains_key(&parse(&b).unwrap()));
        assert!(
            state.groups.is_empty(),
            "acknowledged descriptors leave pending memory"
        );
    }
    let end = std::fs::metadata(root.path().join(SEGMENT)).unwrap().len();
    writer.begin().await.unwrap().commit().await.unwrap();
    commit_pending_extents(&mut writer, &blobs, &[])
        .await
        .unwrap();
    delete_unreferenced_extents(&mut writer, &blobs)
        .await
        .unwrap();
    assert!(
        blobs
            .state()
            .unwrap()
            .prepared
            .contains_key(&parse(&a).unwrap())
    );
    assert_eq!(
        std::fs::metadata(root.path().join(SEGMENT)).unwrap().len(),
        end
    );
    writer.close().await.unwrap();
    drop(blobs);

    let reopened = Blobs::open(root.path()).unwrap();
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(reopened.clone()));
    reopened.recover(&mut writer).await.unwrap();
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &b).await.unwrap())
            .unwrap(),
        original_b
    );
    assert!(!reopened.contains(&mut conn, &a).await.unwrap());
    // Unadmitted A has no acknowledged cursor; its retained source retries it.
    assert_eq!(reopened.put(original_a).unwrap(), a);
    let mut retry = writer.begin().await.unwrap();
    retry
        .register_unparsed(&material(&a, original_a.len() as u64))
        .await
        .unwrap();
    retry.commit().await.unwrap();
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &a).await.unwrap())
            .unwrap(),
        original_a
    );
    let end = std::fs::metadata(root.path().join(SEGMENT)).unwrap().len();
    let mut repeat = writer.begin().await.unwrap();
    repeat
        .register_unparsed(&material(&a, original_a.len() as u64))
        .await
        .unwrap();
    repeat.commit().await.unwrap();
    assert_eq!(
        std::fs::metadata(root.path().join(SEGMENT)).unwrap().len(),
        end
    );
}

#[devkit::test]
async fn material_without_held_bytes_cannot_commit_an_acknowledged_reference(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let missing = format!("blake3:{}", blake3::hash(b"missing source bytes").to_hex());
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(blobs));
    let mut tx = writer.begin().await.unwrap();
    tx.register_unparsed(&crate::stages::Unparsed {
        id: sinex_model::MaterialId::new(),
        binding: "synthetic".into(),
        input: sinex_model::InputRef {
            kind: "file".into(),
            locator: "/synthetic".into(),
            host: "test".into(),
        },
        observation: Default::default(),
        blob: missing,
        length: 20,
        manifest: Default::default(),
    })
    .await
    .unwrap();
    let error = tx.commit().await.unwrap_err();
    assert!(
        matches!(error, crate::Error::Blob(hashed_blobs::Error::Refused(reason)) if reason.contains("has no synced extent"))
    );
    let materials: i64 = sqlx::query_scalar("SELECT count(*) FROM raw.materials")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert_eq!(materials, 0);
}

#[devkit::test]
async fn committed_pieces_leave_pending_memory_and_reopen_by_selected_hash(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let mut names = Vec::new();
    for index in 0..1000 {
        names.push(
            blobs
                .put(format!("synthetic held piece {index}").as_bytes())
                .unwrap(),
        );
    }
    commit_pending_extents(&mut conn, &blobs, &names)
        .await
        .unwrap();
    {
        let state = blobs.state().unwrap();
        assert!(state.prepared.is_empty());
        assert!(state.groups.is_empty());
        assert!(state.unrecorded_chunk_lists.is_empty());
    }
    let cold = Blobs::open(root.path()).unwrap();
    let selected = cold
        .locate_many(
            &mut conn,
            &[names[999].clone(), names[0].clone(), names[999].clone()],
        )
        .await
        .unwrap();
    for (located, expected) in selected.into_iter().zip([999, 0, 999]) {
        assert_eq!(
            cold.read(&located.unwrap()).unwrap(),
            format!("synthetic held piece {expected}").as_bytes()
        );
    }
    assert!(
        cold.state().unwrap().writer.is_none(),
        "cold point reads do not open a writer"
    );
}

#[devkit::test]
async fn selected_readers_survive_commit_ack_and_rollback_without_duplicate_append(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let mut reader = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let original = b"a reader owns exactly these source bytes".repeat(1000);
    let name = blobs.put(&original).unwrap();
    let prepared = blobs.locate(&mut reader, &name).await.unwrap();
    assert!(!root.path().join(SEGMENT).exists());
    let mut transaction = writer.begin().await.unwrap();
    let cancelled = blobs
        .commit_extents(&mut transaction, std::slice::from_ref(&name))
        .await
        .unwrap();
    let appended = std::fs::metadata(root.path().join(SEGMENT)).unwrap().len();
    transaction.rollback().await.unwrap();
    drop(cancelled);
    let mut transaction = writer.begin().await.unwrap();
    let committed = blobs
        .commit_extents(&mut transaction, std::slice::from_ref(&name))
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    // The SQL commit is visible before acknowledgement drops pending groups.
    // Hold two reader tasks behind a barrier, then acknowledge and let both read.
    let pending = blobs.locate(&mut reader, &name).await.unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let read = |located, barrier: Arc<tokio::sync::Barrier>| {
        let blobs = blobs.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            tokio::task::spawn_blocking(move || blobs.read(&located).unwrap())
                .await
                .unwrap()
        })
    };
    let first = read(prepared, barrier.clone());
    let second = read(pending, barrier.clone());
    blobs.acknowledge(committed).unwrap();
    barrier.wait().await;
    assert_eq!(first.await.unwrap(), original);
    assert_eq!(second.await.unwrap(), original);
    assert!(blobs.state().unwrap().groups.is_empty());
    assert_eq!(blobs.put(&original).unwrap(), name);
    commit_pending_extents(&mut writer, &blobs, std::slice::from_ref(&name))
        .await
        .unwrap();
    assert_eq!(
        std::fs::metadata(root.path().join(SEGMENT)).unwrap().len(),
        appended
    );
    let cold = Blobs::open(root.path()).unwrap();
    assert_eq!(
        cold.read(&cold.locate(&mut reader, &name).await.unwrap())
            .unwrap(),
        original
    );
}

/// A store with two committed admissions, returning the segment path and the
/// committed end after the first one.
async fn two_commits(conn: &mut sqlx::PgConnection, root: &std::path::Path) -> (PathBuf, u64) {
    let blobs = Blobs::open(root).unwrap();
    let first = blobs.put(b"first admission").unwrap();
    commit_pending_extents(conn, &blobs, std::slice::from_ref(&first))
        .await
        .unwrap();
    let path = root.join(SEGMENT);
    let first_end = std::fs::metadata(&path).unwrap().len();
    let second = blobs.put(b"second admission").unwrap();
    commit_pending_extents(conn, &blobs, std::slice::from_ref(&second))
        .await
        .unwrap();
    (path, first_end)
}

async fn refused_without_change(conn: &mut sqlx::PgConnection, root: &std::path::Path) {
    let path = root.join(SEGMENT);
    let before = std::fs::read(&path).unwrap();
    let reopened = Blobs::open(root).unwrap();
    let error = reopened.recover(conn).await.unwrap_err();
    assert!(
        matches!(error, crate::Error::SegmentAhead { .. }),
        "{error}"
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[devkit::test]
async fn a_database_without_a_segment_record_never_truncates_stored_bytes(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    two_commits(&mut conn, root.path()).await;
    sqlx::query("TRUNCATE core.blob_segments, core.blob_extents")
        .execute(&mut conn)
        .await
        .unwrap();
    refused_without_change(&mut conn, root.path()).await;
}

#[devkit::test]
async fn an_older_database_never_truncates_a_segment_committed_further(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let (_, first_end) = two_commits(&mut conn, root.path()).await;
    // A restored database that saw only the first admission.
    sqlx::query("UPDATE core.blob_segments SET committed_end=$1")
        .bind(first_end as i64)
        .execute(&mut conn)
        .await
        .unwrap();
    refused_without_change(&mut conn, root.path()).await;
}

fn material(blob: &str, length: u64) -> crate::stages::Unparsed {
    crate::stages::Unparsed {
        id: sinex_model::MaterialId::new(),
        binding: blob.to_owned(),
        input: sinex_model::InputRef {
            kind: "file".into(),
            locator: format!("/synthetic/{blob}"),
            host: "test".into(),
        },
        observation: Default::default(),
        blob: blob.to_owned(),
        length,
        manifest: Default::default(),
    }
}

/// A commit whose owner record cannot be synced is not acknowledged, and the
/// store refuses every later commit, including a resend of the same bytes,
/// until it is opened again and the record is replaced.
#[devkit::test]
async fn a_failed_owner_sync_refuses_the_commit_and_every_resend(db: devkit::pg::TestDatabase) {
    use std::sync::atomic::Ordering;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    two_commits(&mut conn, root.path()).await;
    let owner_before = std::fs::read_to_string(root.path().join(OWNER)).unwrap();

    let blobs = Blobs::open(root.path()).unwrap();
    blobs.recover(&mut conn).await.unwrap();
    let third = blobs.put(b"third admission").unwrap();
    super::faults::FAIL_OWNER_SYNC.store(true, Ordering::Release);
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&third))
        .await
        .unwrap_err();
    assert!(blobs.owner_unsynced());
    commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&third))
        .await
        .unwrap_err();
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(blobs.clone()));
    let refused = {
        let mut resend = writer.begin().await.unwrap();
        match resend
            .register_unparsed(&material(&third, b"third admission".len() as u64))
            .await
        {
            Err(_) => true,
            Ok(_) => resend.commit().await.is_err(),
        }
    };
    assert!(
        refused,
        "a resend after a failed owner sync must not commit"
    );
    writer.close().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(root.path().join(OWNER)).unwrap(),
        owner_before
    );
    drop(blobs);

    // Reopening replaces the record with the database's committed end.
    let reopened = Blobs::open(root.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    let fourth = reopened.put(b"fourth admission").unwrap();
    commit_pending_extents(&mut conn, &reopened, std::slice::from_ref(&fourth))
        .await
        .unwrap();
    let end = std::fs::metadata(root.path().join(SEGMENT)).unwrap().len();
    assert!(
        std::fs::read_to_string(root.path().join(OWNER))
            .unwrap()
            .contains(&format!("committed {end:020}"))
    );
}

/// An admission transaction's commit is not acknowledged when its owner
/// record cannot be synced.
#[devkit::test]
async fn an_admission_commit_fails_when_its_owner_record_cannot_be_synced(
    db: devkit::pg::TestDatabase,
) {
    use std::sync::atomic::Ordering;
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(blobs.clone()));
    blobs.recover(&mut writer).await.unwrap();
    let original = b"an original whose record fails";
    let name = blobs.put(original).unwrap();
    let mut tx = writer.begin().await.unwrap();
    tx.register_unparsed(&material(&name, original.len() as u64))
        .await
        .unwrap();
    super::faults::FAIL_OWNER_SYNC.store(true, Ordering::Release);
    tx.commit().await.unwrap_err();
    let mut resend = writer.begin().await.unwrap();
    let refused = match resend
        .register_unparsed(&material(&name, original.len() as u64))
        .await
    {
        Err(_) => true,
        Ok(_) => resend.commit().await.is_err(),
    };
    assert!(
        refused,
        "a resend after a failed owner sync must not commit"
    );
}

/// Each acknowledged commit moves the owner record's end to the committed
/// end; a record behind the database (an interruption between the database
/// commit and the record's sync, before acknowledgment) still lets the same
/// database cut its own uncommitted tail.
#[devkit::test]
async fn the_owner_record_follows_commits_and_an_earlier_end_still_recovers(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let (path, first_end) = two_commits(&mut conn, root.path()).await;
    let committed = |text: &str| -> u64 {
        text.lines()
            .find_map(|line| line.strip_prefix("committed "))
            .unwrap()
            .parse()
            .unwrap()
    };
    let owner = root.path().join(OWNER);
    let text = std::fs::read_to_string(&owner).unwrap();
    let end = std::fs::metadata(&path).unwrap().len();
    assert_eq!(committed(&text), end);

    let blobs = Blobs::open(root.path()).unwrap();
    blobs.recover(&mut conn).await.unwrap();
    let tail = blobs.put(b"appended, never committed").unwrap();
    let mut tx = conn.begin().await.unwrap();
    drop(blobs.commit_extents(&mut tx, &[tail]).await.unwrap());
    tx.rollback().await.unwrap();
    drop(blobs);
    let stale = text.replace(&format!("{end:020}"), &format!("{first_end:020}"));
    assert_ne!(stale, text);
    std::fs::write(&owner, &stale).unwrap();
    let reopened = Blobs::open(root.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), end);
}

#[devkit::test]
async fn a_segment_owned_by_another_database_is_not_truncated(db: devkit::pg::TestDatabase) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    two_commits(&mut conn, root.path()).await;
    let blobs = Blobs::open(root.path()).unwrap();
    blobs.recover(&mut conn).await.unwrap();
    let tail = blobs.put(b"appended, never committed").unwrap();
    let mut tx = conn.begin().await.unwrap();
    drop(blobs.commit_extents(&mut tx, &[tail]).await.unwrap());
    tx.rollback().await.unwrap();
    drop(blobs);
    let owner = root.path().join(OWNER);
    let text = std::fs::read_to_string(&owner).unwrap();
    let committed = text
        .lines()
        .find(|line| line.starts_with("committed"))
        .unwrap();
    std::fs::write(&owner, format!("database 1/1\n{committed}\n")).unwrap();
    refused_without_change(&mut conn, root.path()).await;
    // The same tail owned by this database is an interrupted append.
    std::fs::write(&owner, text).unwrap();
    let reopened = Blobs::open(root.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    let boundary: i64 = sqlx::query_scalar("SELECT committed_end FROM core.blob_segments")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        std::fs::metadata(root.path().join(SEGMENT)).unwrap().len(),
        boundary as u64
    );
}

#[devkit::test]
async fn abandoned_capture_releases_only_its_incoming_files(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap()
        .with_blobs(Some(blobs.clone()));
    let bytes = b"shared capture";
    let put = |owner: &Preparations| {
        owner
            .put_prepared(blobs.prepare_seekable(std::io::Cursor::new(bytes)).unwrap())
            .unwrap()
    };
    let one = blobs.preparations();
    let two = blobs.preparations();
    let name = put(&one);
    assert_eq!(name, put(&two));
    drop(one);
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut writer, &name).await.unwrap())
            .unwrap(),
        bytes
    );
    drop(two);
    assert!(!blobs.contains(&mut writer, &name).await.unwrap());

    let survivor = blobs.preparations();
    put(&survivor);
    let other = blobs.preparations();
    put(&other);
    drop(other);
    let mut admit = writer.begin().await.unwrap();
    admit
        .register_unparsed(&material(&name, bytes.len() as u64))
        .await
        .unwrap();
    admit.commit().await.unwrap();
    // A new registration for the same digest must outlive the old claim.
    let later = blobs.preparations();
    put(&later);
    drop(survivor);
    assert_eq!(blobs.state().unwrap().prepared.len(), 1);
    drop(later);
    assert!(blobs.state().unwrap().prepared.is_empty());
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut writer, &name).await.unwrap())
            .unwrap(),
        bytes
    );
}
