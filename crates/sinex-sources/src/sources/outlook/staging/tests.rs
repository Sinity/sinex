use super::*;
use sinex_source_core::test_support::NOW;
use std::os::unix::fs::PermissionsExt;

fn converter(root: &Path, fail: bool) -> PathBuf {
    let path = root.join(if fail { "failed-readpst" } else { "readpst" });
    std::fs::write(
        &path,
        format!(
            r##"#!/bin/sh
if [ "$1" = "-V" ]; then printf 'synthetic-readpst 1\n'; exit 0; fi
while [ "$1" != "-o" ]; do shift; done
out="$2"
input="$3"
printf '%s' "$out" > "$(dirname "$0")/last-stage"
{}
mkdir -p "$out/Inbox"
cat "$input" > "$out/Inbox/mbox"
"##,
            if fail { "exit 23" } else { ":" }
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}

fn message(subject: &str) -> Vec<u8> {
    format!("From sender@example.test Tue Sep 15 10:00:00 2026\nMessage-ID: <{subject}@example.test>\nFrom: sender@example.test\nDate: Tue, 15 Sep 2026 10:00:00 +0000\nSubject: {subject}\n\n{subject} body\n\n").into_bytes()
}

#[devkit::test]
fn same_named_exports_have_stable_bindings_and_independent_reader_owned_staging() {
    let root = tempfile::tempdir().unwrap();
    let converter = converter(root.path(), false);
    let inputs = root.path().join("inputs");
    std::fs::create_dir_all(inputs.join("a")).unwrap();
    std::fs::create_dir_all(inputs.join("b")).unwrap();
    let first = inputs.join("a/archive.pst");
    let second = inputs.join("b/archive.pst");
    let first_bytes = message("first");
    let second_bytes = message("second");
    std::fs::write(&first, &first_bytes).unwrap();
    std::fs::write(&second, &second_bytes).unwrap();
    let settings = Settings {
        host: "fixture".into(),
        ..Default::default()
    };
    let bindings = plan_with(&mut Default::default(), &inputs, &settings, &converter).unwrap();
    assert_eq!(bindings.len(), 2);
    assert_eq!(
        bindings,
        plan_with(&mut Default::default(), &inputs, &settings, &converter).unwrap(),
        "scratch names cannot become source identities"
    );
    assert_ne!(bindings[0].name, bindings[1].name);
    assert_eq!(bindings[0].input, first);
    assert_eq!(bindings[1].input, second);
    let clock = || sinex_model::Timestamp::from_unix_secs(1_730_000_123).unwrap();
    let Reading::Shared(mut a) = reader_with(clock, &bindings[0], &converter).unwrap() else {
        panic!("shared mbox reader");
    };
    assert_eq!(a.acquisition().unwrap().facts.observed_at, Some(clock()));
    let a_root = a.path().parent().unwrap().to_owned();
    assert_eq!(a_root.parent().unwrap(), std::env::temp_dir());
    let Reading::Shared(b) = reader_with(NOW, &bindings[1], &converter).unwrap() else {
        panic!("shared mbox reader");
    };
    let b_root = b.path().parent().unwrap().to_owned();
    assert_ne!(a_root, b_root);
    assert_eq!(std::fs::read(a.path()).unwrap(), first_bytes);
    assert_eq!(std::fs::read(b.path()).unwrap(), second_bytes);
    assert_eq!(std::fs::read(&first).unwrap(), first_bytes);
    assert_eq!(std::fs::read(&second).unwrap(), second_bytes);
    let changed = message("first revised");
    std::fs::write(&first, &changed).unwrap();
    a.refresh().unwrap();
    assert_eq!(a.acquisition().unwrap().facts.observed_at, Some(clock()));
    assert!(
        !a_root.exists(),
        "refresh releases the previous private conversion"
    );
    let refreshed_root = a.path().parent().unwrap().to_owned();
    assert_eq!(std::fs::read(a.path()).unwrap(), changed);
    assert_eq!(a.acquisition().unwrap().path, first);
    drop(a);
    assert!(
        !refreshed_root.exists(),
        "reader drop removes its private conversion"
    );
    assert_eq!(
        std::fs::read(b.path()).unwrap(),
        second_bytes,
        "another reader remains intact"
    );
    drop(b);
    assert!(!b_root.exists());
    assert!(first.is_file() && second.is_file());
}

#[devkit::test]
fn converter_failure_cleans_its_private_directory_and_preserves_the_export() {
    let root = tempfile::tempdir().unwrap();
    let converter = converter(root.path(), true);
    let input = root.path().join("archive.pst");
    let original = message("unchanged");
    std::fs::write(&input, &original).unwrap();
    let error = plan_with(
        &mut Default::default(),
        &input,
        &Settings::default(),
        &converter,
    )
    .unwrap_err();
    assert!(error.contains("23"), "{error}");
    let stage = std::fs::read_to_string(root.path().join("last-stage")).unwrap();
    assert!(!Path::new(&stage).exists());
    assert_eq!(std::fs::read(input).unwrap(), original);
}

#[devkit::test]
fn folders_of_one_revision_share_conversion_until_the_last_reader_closes() {
    let root = tempfile::tempdir().unwrap();
    let converter = converter(root.path(), false);
    let script = std::fs::read_to_string(&converter).unwrap().replace(
        "cat \"$input\" > \"$out/Inbox/mbox\"",
        "cat \"$input\" > \"$out/Inbox/mbox\"\nmkdir -p \"$out/Sent\"\ncat \"$input\" > \"$out/Sent/mbox\"\nprintf x >> \"$(dirname \"$0\")/conversions\"",
    );
    std::fs::write(&converter, script).unwrap();
    let input = root.path().join("archive.pst");
    std::fs::write(&input, message("shared folders")).unwrap();
    let bindings = plan_with(
        &mut Default::default(),
        &input,
        &Settings::default(),
        &converter,
    )
    .unwrap();
    assert_eq!(bindings.len(), 2);
    let Reading::Shared(a) = reader_with(NOW, &bindings[0], &converter).unwrap() else {
        panic!("shared reader");
    };
    let Reading::Shared(b) = reader_with(NOW, &bindings[1], &converter).unwrap() else {
        panic!("shared reader");
    };
    let stage = a.path().parent().unwrap().to_owned();
    assert_eq!(stage, b.path().parent().unwrap());
    assert_eq!(
        std::fs::read(root.path().join("conversions"))
            .unwrap()
            .len(),
        2,
        "one enumeration conversion and one shared acquisition conversion"
    );
    drop(a);
    assert!(
        b.path().is_file(),
        "another folder still owns its private conversion"
    );
    drop(b);
    assert!(
        !stage.exists(),
        "weak cache entries keep no scratch directory"
    );
}

#[devkit::test]
fn empty_conversion_still_binds_and_keeps_its_original_pst() {
    let root = tempfile::tempdir().unwrap();
    let converter = root.path().join("readpst");
    std::fs::write(
        &converter,
        "#!/bin/sh\nif [ \"$1\" = \"-V\" ]; then printf 'synthetic-readpst 1\\n'; fi\nexit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&converter, std::fs::Permissions::from_mode(0o700)).unwrap();
    let input = root.path().join("empty.pst");
    std::fs::write(&input, b"original empty PST fixture bytes").unwrap();
    let bindings = plan_with(
        &mut Default::default(),
        &input,
        &Settings::default(),
        &converter,
    )
    .unwrap();
    assert_eq!(
        bindings.len(),
        1,
        "empty exports are still recorded acquisitions"
    );
    let Reading::Shared(reader) = reader_with(NOW, &bindings[0], &converter).unwrap() else {
        panic!("shared reader");
    };
    let stage = reader.path().parent().unwrap().to_owned();
    assert_eq!(std::fs::metadata(reader.path()).unwrap().len(), 0);
    assert_eq!(reader.acquisition().unwrap().path, input);
    assert_eq!(
        std::fs::read(&input).unwrap(),
        b"original empty PST fixture bytes"
    );
    drop(reader);
    assert!(!stage.exists());
}

/// Folders whose names differ only after a dot are different folders: each
/// keeps its own name in its binding, its own messages and the original
/// store, and planning again from a new scratch directory names them the same.
#[devkit::test]
fn folders_named_alike_up_to_a_dot_keep_their_own_identity_and_messages() {
    let root = tempfile::tempdir().unwrap();
    let converter = converter(root.path(), false);
    let script = std::fs::read_to_string(&converter).unwrap().replace(
        "mkdir -p \"$out/Inbox\"\ncat \"$input\" > \"$out/Inbox/mbox\"",
        "mkdir -p \"$out/Invoices.2025\" \"$out/Invoices.2026\" \"$out/Invoices\"\nprintf 'From a@example.test Tue Sep 15 10:00:00 2026\\nSubject: 2025\\n\\nfirst year\\n' > \"$out/Invoices.2025/mbox\"\nprintf 'From a@example.test Tue Sep 15 10:00:00 2026\\nSubject: 2026\\n\\nsecond year\\n' > \"$out/Invoices.2026/mbox\"\nprintf 'From a@example.test Tue Sep 15 10:00:00 2026\\nSubject: plain\\n\\nno year\\n' > \"$out/Invoices/mbox\"",
    );
    assert!(
        script.contains("Invoices.2026"),
        "the fixture was rewritten"
    );
    std::fs::write(&converter, script).unwrap();
    let input = root.path().join("archive.pst");
    std::fs::write(&input, b"synthetic store").unwrap();
    let bindings = plan_with(
        &mut Default::default(),
        &input,
        &Settings::default(),
        &converter,
    )
    .unwrap();
    let folders: Vec<PathBuf> = bindings.iter().map(|b| folder(b).unwrap()).collect();
    assert_eq!(
        folders,
        ["Invoices.2025.mbox", "Invoices.2026.mbox", "Invoices.mbox"].map(PathBuf::from)
    );
    let read = |binding: &Binding| {
        let Reading::Shared(reader) = reader_with(NOW, binding, &converter).unwrap() else {
            panic!("shared reader");
        };
        let acquisition = reader.acquisition().unwrap();
        assert_eq!(acquisition.path, input);
        (
            String::from_utf8(std::fs::read(reader.path()).unwrap()).unwrap(),
            acquisition.manifest.detail("acquisition")["folder"].clone(),
            reader.path().parent().unwrap().to_owned(),
        )
    };
    let (first, first_folder, stage) = read(&bindings[0]);
    assert!(first.ends_with("first year\n"), "{first}");
    assert_eq!(first_folder, "Invoices.2025.mbox");
    let (second, second_folder, _) = read(&bindings[1]);
    assert!(second.ends_with("second year\n"), "{second}");
    assert_eq!(second_folder, "Invoices.2026.mbox");
    let (third, _, _) = read(&bindings[2]);
    assert!(third.ends_with("no year\n"), "{third}");
    // Every reader is closed: the conversion is gone, and a new plan from a
    // new scratch directory gives the same bindings.
    assert!(!stage.exists());
    let again = plan_with(
        &mut Default::default(),
        &input,
        &Settings::default(),
        &converter,
    )
    .unwrap();
    assert_eq!(again, bindings);
    let (first_again, _, new_stage) = read(&again[0]);
    assert_eq!(first_again, first);
    assert_ne!(new_stage, stage);
}

#[devkit::test]
fn confined_conversion_reads_the_open_store_and_refuses_a_replaced_input() {
    let root = tempfile::tempdir().unwrap();
    let converter = converter(root.path(), false);
    let script = std::fs::read_to_string(&converter).unwrap().replace(
        "input=\"$3\"",
        "input=\"$3\"\n[ \"$input\" != \"$(dirname \"$0\")/archive.pst\" ] || exit 24",
    );
    std::fs::write(&converter, script).unwrap();
    let input = root.path().join("archive.pst");
    let other = root.path().join("other.pst");
    let original = message("original");
    std::fs::write(&input, &original).unwrap();
    std::fs::write(&other, message("other")).unwrap();
    let settings = Settings {
        inputs: InputAccess::within(vec![input.clone()]),
        ..Default::default()
    };
    assert!(plan_with(&mut Default::default(), &other, &settings, &converter).is_err());
    let bindings = plan_with(&mut Default::default(), &input, &settings, &converter).unwrap();
    let Reading::Shared(mut reader) = reader_with(NOW, &bindings[0], &converter).unwrap() else {
        panic!("shared reader");
    };
    assert_eq!(std::fs::read(reader.path()).unwrap(), original);
    assert_eq!(reader.acquisition().unwrap().path, input);
    std::fs::remove_file(&input).unwrap();
    std::os::unix::fs::symlink(&other, &input).unwrap();
    assert!(reader.refresh().is_err());
    assert!(reader_with(NOW, &bindings[0], &converter).is_err());
    assert_eq!(std::fs::read(reader.path()).unwrap(), original);
}

#[devkit::test]
fn converted_folders_cannot_link_to_external_messages() {
    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("converted");
    std::fs::create_dir(&output).unwrap();
    let external = root.path().join("external");
    std::fs::write(&external, message("external")).unwrap();
    std::os::unix::fs::symlink(&external, output.join("mbox")).unwrap();
    assert!(collect(&output, &output, &mut Vec::new()).is_err());
}
