//! Raw capture through the real media spool reader and writer: screen and
//! audio bytes are stored exactly and survive a restart.
use super::*;
use sinex_source_core::drivers::media;
use sinex_sources::sources::media_capture;

fn wav() -> Vec<u8> {
    let samples = 8_000u32;
    let data = samples * 2;
    let mut bytes = Vec::new();
    bytes.extend(b"RIFF");
    bytes.extend((36 + data).to_le_bytes());
    bytes.extend(b"WAVEfmt ");
    bytes.extend(16u32.to_le_bytes());
    bytes.extend(1u16.to_le_bytes());
    bytes.extend(1u16.to_le_bytes());
    bytes.extend(8_000u32.to_le_bytes());
    bytes.extend(16_000u32.to_le_bytes());
    bytes.extend(2u16.to_le_bytes());
    bytes.extend(16u16.to_le_bytes());
    bytes.extend(b"data");
    bytes.extend(data.to_le_bytes());
    bytes.resize(44 + data as usize, 0);
    bytes
}
#[devkit::test]
async fn media_capture_keeps_exact_screen_and_audio_materials_after_restart(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let dir = std::env::temp_dir().join(format!("sinex-media-capture-{}", uuid::Uuid::now_v7()));
    let store = dir.join("store");
    let frame = b"P6\n1 1\n255\n\0\0\0".to_vec();
    let audio = wav();
    let settings = sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
        .expect("fixture day setting");
    let mut early = wav();
    early[44] = 1;
    // The recorder and reader both restart after the clock steps back.
    // The third pass verifies that reopening does not read either pair again.
    for pass in 0..3 {
        let mut bindings = Vec::new();
        for (kind, extension, mime, bytes, start, end) in [
            ("screen", "ppm", "image/x-portable-pixmap", &frame, 100, 100),
            (
                "audio",
                "wav",
                "audio/wav",
                if pass == 0 { &audio } else { &early },
                if pass == 0 { 100 } else { 40 },
                if pass == 0 { 101 } else { 41 },
            ),
        ] {
            let spool = dir.join(kind);
            std::fs::create_dir_all(&spool).unwrap();
            assert!(media::complete(&spool).unwrap().is_empty());
            if pass == 0 || (pass == 1 && kind == "audio") {
                let recording = media::Recording::begin(&spool).unwrap();
                std::fs::write(recording.partial(extension), bytes).unwrap();
                recording.publish(extension, json!({
                    "kind":kind,"started_ns":format!("{start}000000000"),
                    "ended_ns":format!("{end}000000000"), "mime":mime,"media_type":mime,
                    "width":(kind=="screen").then_some(1),"height":(kind=="screen").then_some(1),
                    "accessibility_text":(kind=="screen").then_some("synthetic widget")
                })).unwrap();
                assert_eq!(media::complete(&spool).unwrap().len(), 1);
            }
            let mut options = Settings::new("synthetic-media-host");
            options.options = json!({"kind":kind});
            let binding = Binding::of(&media_capture::SPEC, &spool, options).named(kind);
            bindings.push(BindingReader::new(&media_capture::FORMAT, binding).unwrap());
        }
        let mut ctx = ReaderContext::open(&url, &store, settings.clone())
            .await
            .unwrap();
        let sink = Sink(ctx.blobs.clone());
        let (_stop, stop) = watch::channel(false);
        let results = read(
            &mut ctx.read_conn,
            &ctx.blobs,
            &ctx.writer,
            &sink,
            &mut bindings,
            &mut crate::binding_reader::Rounds::default(),
            stop,
            Access::default(),
            crate::stage::ReadMode::ToEnd,
            &mut |_, _| {},
        )
        .await;
        for (name, result) in &results {
            if let Err(reason) = result {
                panic!("{name}: {reason}")
            }
        }
        assert_eq!(
            results.len(),
            2,
            "one successful result for each media binding"
        );
        let rows=sqlx::query!(r#"SELECT e.payload,e.material_id,e.record_offset,e.output_index,m.blob,m.length,m.manifest
      FROM core.events e JOIN raw.materials m ON m.id=e.material_id JOIN core.live_locations l ON l.event_id=e.id
      WHERE e.event_type='media.segment' ORDER BY e.payload->>'kind', e.commit_seq"#).fetch_all(&mut ctx.read_conn).await.unwrap();
        let mut expected = vec![("audio", &audio, "100000000000", "m00000000000000000001")];
        if pass > 0 {
            expected.push(("audio", &early, "40000000000", "m00000000000000000002"));
        }
        expected.push(("screen", &frame, "100000000000", "m00000000000000000001"));
        assert_eq!(rows.len(), expected.len());
        for (row, (kind, original, start, id)) in rows.into_iter().zip(expected) {
            assert_eq!(row.payload["kind"], kind);
            assert_eq!(row.manifest["media_segment"], id);
            assert_eq!(row.manifest["started_ns"], start);
            assert!(row.material_id.is_some());
            assert_eq!(row.record_offset, Some(0));
            assert_eq!(row.output_index, 0);
            assert_eq!(row.length as usize, original.len());
            assert_eq!(
                ctx.blobs
                    .read(
                        &ctx.blobs
                            .locate(&mut ctx.read_conn, &row.blob)
                            .await
                            .unwrap()
                    )
                    .unwrap(),
                *original
            );
            assert_eq!(row.payload["bytes"], original.len() as u64);
        }
        ctx.close().await.unwrap();
        drop(sink);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
