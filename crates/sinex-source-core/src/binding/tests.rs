use super::*;
use crate::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_model::Class;

const SPEC: SourceSpec = SourceSpec {
    name: "test.source",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::OnDemand,
    expires_after: None,
    purpose: "tests",
    class: Class::Open,
    parser: "test",
    parser_version: 1,
    event_types: &[],
    framer: crate::Framer::MEDIA,
};

#[devkit::test]
fn bindings_are_named_by_source_input_and_host() {
    let b = Binding::of(&SPEC, Path::new("/x/y.zip"), Settings::new("h"));
    assert_eq!(b.name, "test.source:/x/y.zip@h");
    assert_eq!(b.named("visits").name, "test.source:/x/y.zip#visits@h");
}

#[devkit::test]
fn per_file_reads_a_file_or_a_directorys_kept_files_in_order() {
    let dir = std::env::temp_dir().join(format!("sinex-binding-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["b.zip", "a.zip", "c.txt"] {
        std::fs::write(dir.join(name), b"x").unwrap();
    }
    let zips = Walk::default()
        .per_file(&SPEC, &dir, &Settings::new("h"), false, |p| {
            p.extension().is_some_and(|e| e == "zip")
        })
        .unwrap();
    let names: Vec<_> = zips
        .iter()
        .map(|b| b.input.file_name().unwrap().to_owned())
        .collect();
    assert_eq!(names, ["a.zip", "b.zip"]);
    let one = Walk::default()
        .per_file(&SPEC, &dir.join("c.txt"), &Settings::new("h"), false, any)
        .unwrap();
    assert_eq!(one.len(), 1);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[devkit::test]
fn settings_round_trip_and_keep_a_resolved_zone() {
    let s = Settings {
        class: None,
        zone: Some("Europe/Warsaw".into()),
        ..Settings::new("h")
    };
    let back: Settings = serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
    assert_eq!(back, s);
    assert_eq!(back.zone().unwrap().iana_name(), Some("Europe/Warsaw"));
    let local = jiff::tz::TimeZone::get("Pacific/Auckland").unwrap();
    let resolved = Settings::new("h").with_zone(Some(&local)).unwrap();
    assert_eq!(resolved.zone.as_deref(), Some("Pacific/Auckland"));
    assert_eq!(back.with_zone(Some(&local)).unwrap(), s);
    assert_eq!(Settings::new("h").zone().unwrap(), jiff::tz::TimeZone::UTC);
}

#[devkit::test]
fn removal_readers_require_original_locations_before_finishing_restore() {
    use crate::drivers::dir_snapshot::DirState;
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("note.md"), "synthetic note").unwrap();
    let driver = |removed_at_source| DirSnapshot {
        root: directory.path().to_owned(),
        host: "fixture".into(),
        directory: Directory {
            select: |_| true,
            removed_at_source,
        },
        part_bytes: 4096,
        locate: None,
    };
    let facts = driver(false)
        .poll(
            sinex_model::Timestamp::now,
            &Value::Null,
            &mut DirState::default(),
        )
        .unwrap()
        .memory
        .unwrap()
        .bytes;
    let Reading::Polled(mut reader) = walked(driver(true)) else {
        panic!("directory reader")
    };
    assert!(
        reader
            .restore_memory(
                &facts,
                None,
                Some(crate::drivers::dir_snapshot::saved_through(&facts).unwrap())
            )
            .unwrap()
    );
    assert!(
        reader
            .restored()
            .unwrap_err()
            .to_string()
            .contains("removal locations")
    );
    let complete = driver(true)
        .poll(
            sinex_model::Timestamp::now,
            &Value::Null,
            &mut DirState::default(),
        )
        .unwrap()
        .memory
        .unwrap()
        .bytes;
    let Reading::Polled(mut reader) = walked(driver(true)) else {
        panic!("directory reader")
    };
    assert!(
        !reader
            .restore_memory(
                &complete,
                None,
                Some(crate::drivers::dir_snapshot::saved_through(&complete).unwrap())
            )
            .unwrap()
    );
    reader.restored().unwrap();
}

#[devkit::test]
fn only_declared_boolean_options_convert_strings() {
    let mut settings = Settings::new("synthetic");
    settings.options =
        serde_json::json!({"follow":"true", "reference":false, "kind":"false", "bad":"yes"});
    assert_eq!(settings.boolean("follow").unwrap(), Some(true));
    assert_eq!(settings.boolean("reference").unwrap(), Some(false));
    assert_eq!(settings.option("kind"), Some("false"));
    assert!(settings.boolean("bad").is_err());
}

#[devkit::test]
fn a_walk_follows_a_directory_link_once_and_a_link_back_up_does_not_loop() {
    let root = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    std::fs::write(elsewhere.path().join("linked.txt"), "x").unwrap();
    std::fs::create_dir(root.path().join("a")).unwrap();
    std::fs::write(root.path().join("a/own.txt"), "x").unwrap();
    std::os::unix::fs::symlink(root.path(), root.path().join("a/up")).unwrap();
    std::os::unix::fs::symlink(elsewhere.path(), root.path().join("linked")).unwrap();
    let found = Walk::default()
        .files(root.path(), true, any, &Default::default())
        .unwrap();
    assert_eq!(
        found,
        vec![
            root.path().join("a/own.txt"),
            root.path().join("linked/linked.txt")
        ]
    );
    let without = Walk::default()
        .files(
            root.path(),
            true,
            any,
            &crate::input::InputAccess::within(vec![root.path().to_owned()]),
        )
        .unwrap();
    assert_eq!(
        without,
        vec![
            root.path().join("a/own.txt"),
            root.path().join("a/up"),
            root.path().join("linked"),
        ]
    );
}
