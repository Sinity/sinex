use super::*;

#[devkit::test]
fn graphics_count_spans_output_frames_without_counting_input() {
    let bytes = br#"{"version":3}
[0,"o","hello\u001b_"]
[1,"i","input"]
[0,"o","Ga=T;data\u001b\\"]
[1,"x","0"]
"#;
    let stats = inspect(bytes).unwrap().unwrap();
    assert_eq!(stats.frames, 4);
    assert_eq!(stats.graphics, b"\x1b_Ga=T;data\x1b\\".len());
    assert_eq!(stats.output, stats.graphics + 5);
}

#[devkit::test]
fn only_closed_recordings_can_be_text_controls() {
    let partial = "{\"version\":3}\n# comment\n[0,\"o\",\"ordinary text\"]\n";
    assert!(inspect(partial.as_bytes()).unwrap().is_none());
    let closed = format!("{partial}[0,\"x\",\"0\"]");
    let stats = inspect(closed.as_bytes()).unwrap().unwrap();
    assert_eq!((stats.frames, stats.graphics), (2, 0));
    assert!(inspect(format!("{closed}\n[0,\"o\",\"extra\"]").as_bytes()).is_err());
    assert!(inspect(format!("{partial}[0,").as_bytes()).is_err());
}

#[devkit::test]
fn each_arm_must_cover_the_same_cast_frames() {
    let cast = Cast {
        material: Material {
            id: "example".into(),
            blob: "synthetic".into(),
            length: 100,
        },
        stats: Stats {
            frames: 3,
            output: 8,
            graphics: 0,
        },
        path: PathBuf::new(),
    };
    let mut counts = json!({"failures":0,"sessions":1,"cast_bytes":100,"output":1,
        "span_frames":3,"screen":0,"search_modes":{"terminal.output":"none"},
        "search_indexes":["words"],"search_bytes":0});
    validate(&counts, &cast, false).unwrap();
    assert!(validate(&counts, &cast, true).is_err());
    counts["span_frames"] = json!(2);
    assert!(validate(&counts, &cast, false).is_err());
    counts["span_frames"] = Value::Null;
    counts["output"] = json!(3);
    counts["screen"] = json!(2);
    assert!(validate(&counts, &cast, true).is_err());
    counts["search_bytes"] = json!(8);
    validate(&counts, &cast, true).unwrap();
    validate(&counts, &cast, false).unwrap();
    counts["output"] = json!(2);
    assert!(validate(&counts, &cast, true).is_err());
}

#[devkit::test]
fn explicit_recordings_are_frozen_and_must_match_their_class() {
    let source = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let text = br#"{"version":3}
[0,"o","hello"]
[1,"x","0"]"#;
    let graphics = br#"{"version":3}
[0,"o","hello\u001b_"]
[1,"o","Ga=T;data\u001b\\"]
[1,"x","0"]"#;
    let save = |name: &str, data: &[u8]| {
        fs::write(source.path().join(format!("{name}.cast")), data).unwrap();
    };
    save("text", text);
    save("graphics", graphics);
    let [(_, first), (_, second)] = recordings(scratch.path(), source.path()).unwrap();
    save("text", graphics);
    assert_eq!(fs::read(first.path).unwrap(), text);
    assert_eq!(fs::read(second.path).unwrap(), graphics);
    assert_ne!(first.material.blob, second.material.blob);
    let other = tempfile::tempdir().unwrap();
    assert!(recordings(other.path(), source.path()).is_err());
}
