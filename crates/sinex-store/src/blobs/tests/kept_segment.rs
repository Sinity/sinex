//! A segment kept as bytes by the shared crate, catalogued and read as this
//! store does: existing stores hold such segments, so a change to how they are
//! written must not change how they are read.
use super::*;
use hashed_blobs::conformance::{self, Placed, Stored};

struct Store {
    blobs: Blobs,
    placed: Placed,
    _root: tempfile::TempDir,
}

/// The segment with its first content and the edited one as chunked blobs.
async fn store(conn: &mut sqlx::PgConnection) -> Store {
    let root = tempfile::tempdir().unwrap();
    let placed = conformance::place(root.path(), SEGMENT).unwrap();
    sqlx::query(
        "INSERT INTO core.blob_segments(segment,committed_end) VALUES($1,$2)
         ON CONFLICT(segment) DO NOTHING",
    )
    .bind(SEGMENT)
    .bind(placed.end as i64)
    .execute(&mut *conn)
    .await
    .unwrap();
    for stored in [&placed.first, &placed.edited, &placed.empty, &placed.sealed] {
        for extent in &stored.extents {
            sqlx::query(
                "INSERT INTO core.blob_extents(hash,descriptor) VALUES($1,$2)
                 ON CONFLICT(hash) DO NOTHING",
            )
            .bind(extent.hash.to_string())
            .bind(extent.encode())
            .execute(&mut *conn)
            .await
            .unwrap();
        }
    }
    for stored in [&placed.first, &placed.edited] {
        for (ordinal, extent) in stored.extents.iter().enumerate() {
            sqlx::query(
                "INSERT INTO core.blob_chunks(blob,ordinal,chunk) VALUES($1,$2,$3)
                 ON CONFLICT DO NOTHING",
            )
            .bind(name(stored))
            .bind(ordinal as i32)
            .bind(extent.hash.to_string())
            .execute(&mut *conn)
            .await
            .unwrap();
        }
    }
    Store {
        blobs: Blobs::open(root.path()).unwrap(),
        placed,
        _root: root,
    }
}

fn name(stored: &Stored) -> String {
    format!("blake3:{}", blake3::hash(&stored.bytes).to_hex())
}

#[devkit::test]
async fn both_revisions_the_empty_and_the_sealed_blob_read_back_exactly(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let Store { blobs, placed, .. } = &store(&mut conn).await;
    for stored in [&placed.first, &placed.edited, &placed.empty] {
        let located = blobs.locate(&mut conn, &name(stored)).await.unwrap();
        assert_eq!(blobs.read(&located).unwrap(), stored.bytes);
        assert_eq!(blobs.verify(&located).unwrap(), Verified::Intact);
    }
    for stored in [&placed.first, &placed.edited] {
        let located = blobs.locate(&mut conn, &name(stored)).await.unwrap();
        // Across the edge of the first chunk, and one byte at the end.
        let edge = stored.extents[0].decoded_len;
        let last = stored.bytes.len() as u64 - 1;
        for (from, length) in [(edge - 1, 2), (last, 1)] {
            assert_eq!(
                blobs.read_range(&located, from, length).unwrap(),
                stored.bytes[from as usize..(from + length) as usize]
            );
        }
    }
    let sealed = placed.sealed.extents[0].hash.to_string();
    let located = blobs.locate(&mut conn, &sealed).await.unwrap();
    assert!(located.is_sealed());
    assert_eq!(blobs.verify(&located).unwrap(), Verified::CiphertextIntact);
    let mut bytes = Vec::new();
    blobs
        .read_sealed(
            &located,
            Some(placed.sealed.bytes.len() as u64),
            &conformance::key(),
            SealedReadLimits {
                frame_bytes: BLOB_FRAME_BYTES,
                index_bytes: 1 << 20,
            },
            || Ok(()),
        )
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, placed.sealed.bytes);
    // Without its key the blob is refused, not returned as ciphertext.
    blobs.read(&located).unwrap_err();
}

/// Damage in the edited revision's own chunk is reported for that revision,
/// and the first one still reads.
#[devkit::test]
async fn a_changed_chunk_and_a_cut_frame_are_detected(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    for damage in [Placed::change_chunk, Placed::cut_frame] {
        let Store { blobs, placed, .. } = &store(&mut conn).await;
        let first = blobs.locate(&mut conn, &name(&placed.first)).await.unwrap();
        let edited = blobs
            .locate(&mut conn, &name(&placed.edited))
            .await
            .unwrap();
        damage(placed).unwrap();
        blobs.read(&edited).unwrap_err();
        assert_ne!(blobs.verify(&edited).unwrap(), Verified::Intact);
        assert_eq!(blobs.read(&first).unwrap(), placed.first.bytes);
        assert_eq!(blobs.verify(&first).unwrap(), Verified::Intact);
    }
}
