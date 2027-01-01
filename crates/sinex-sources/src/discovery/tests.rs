use super::*;
use sinex_model::Class;
use std::os::unix::fs::{PermissionsExt, symlink};

fn context(root: &Path) -> DiscoveryContext {
    DiscoveryContext {
        host: "fixture".into(),
        home: Some(root.into()),
        data_home: Some(root.join("data")),
        config_home: Some(root.join("config")),
        spool: root.join("spool"),
        ..Default::default()
    }
}
fn binding(context: &DiscoveryContext, source: &str) -> Vec<Binding> {
    discover(context)
        .unwrap()
        .into_iter()
        .filter(|input| input.source == source)
        .flat_map(|input| input.bindings)
        .collect()
}

#[devkit::test]
fn every_format_declares_discovery_or_is_written_on_request() {
    for format in sources::formats() {
        assert!(
            format.plan.is_none()
                || !format.discovery.locations.is_empty()
                || !format.discovery.streams.is_empty(),
            "{}",
            format.name
        );
        if format.capture.is_some() {
            assert!(!format.discovery.streams.is_empty(), "{}", format.name);
        }
    }
}

#[cfg(not(feature = "full"))]
#[devkit::test]
fn thin_discovery_validates_full_only_formats_without_opening_them() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    assert!(sources::format("atuin").is_none());
    context.inputs.insert("atuin".into(), Vec::new());
    context
        .exclude
        .insert("terminal.atuin-history".into(), None);
    assert!(
        discover(&context)
            .unwrap()
            .iter()
            .all(|input| input.format != "atuin")
    );

    context
        .inputs
        .insert("not-a-real-format".into(), Vec::new());
    assert!(
        validate(&context)
            .unwrap_err()
            .contains("not-a-real-format")
    );
}

#[cfg(feature = "full")]
#[devkit::test]
fn status_keeps_readable_siblings_and_names_each_failed_branch() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let nested = root.join("nested");
    let denied = root.join("denied");
    std::fs::create_dir(&nested).unwrap();
    std::fs::create_dir(&denied).unwrap();
    symlink(&root, nested.join("back")).unwrap();
    std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o000)).unwrap();
    for (format, file) in [
        ("srt", "sample.srt"),
        ("hledger", "sample.journal"),
        ("samsung-sms", "SMS_example.csv"),
    ] {
        let path = nested.join(file);
        std::fs::write(&path, "").unwrap();
        let mut ctx = context(&root);
        ctx.inputs.insert(format.into(), vec![root.clone()]);
        let inputs = status(&ctx).unwrap();
        let mut selected = inputs.iter().filter(|input| input.format == format);
        let bindings: Vec<_> = selected.clone().flat_map(|input| &input.bindings).collect();
        assert_eq!(bindings.len(), 1, "{format}: {bindings:?}");
        assert_eq!(bindings[0].input, path);
        let failed = selected
            .find(|input| input.input.as_ref() == Some(&denied))
            .unwrap();
        assert_eq!(
            failed.availability,
            Availability::Unavailable(Cause::PermissionDenied)
        );
        assert_eq!(failed.source, bindings[0].source);
        assert!(failed.reason.as_deref().unwrap().contains("denied"));
        assert!(failed.bindings.is_empty());
        assert!(
            sources::format(format)
                .unwrap()
                .plan(&root, &Settings::new("fixture"))
                .unwrap_err()
                .contains("denied")
        );
        std::fs::remove_file(path).unwrap();
    }
    std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[devkit::test]
fn discovers_late_inputs_and_distinguishes_empty_missing_and_unreadable() {
    let root = tempfile::tempdir().unwrap();
    let context = context(root.path());
    let states = || {
        discover(&context)
            .unwrap()
            .into_iter()
            .find(|input| input.format == "atuin")
            .unwrap()
    };
    assert_eq!(
        states().availability,
        Availability::Unavailable(Cause::NotPresent)
    );
    let path = context.data_home.as_ref().unwrap().join("atuin/history.db");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"").unwrap();
    assert_eq!(states().availability, Availability::Capturing);
    assert_eq!(states().bindings.len(), 1);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o0)).unwrap();
    assert_eq!(
        states().availability,
        Availability::Unavailable(Cause::PermissionDenied)
    );
    std::fs::remove_file(&path).unwrap();
    assert_eq!(
        states().availability,
        Availability::Unavailable(Cause::NotPresent)
    );
}

#[devkit::test]
fn every_browser_profile_and_shared_source_format_is_discovered() {
    let root = tempfile::tempdir().unwrap();
    let context = context(root.path());
    for browser in ["chromium", "google-chrome"] {
        for profile in ["Default", "Profile 1"] {
            let dir = context
                .config_home
                .as_ref()
                .unwrap()
                .join(browser)
                .join(profile);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("History"), b"").unwrap();
        }
    }
    assert_eq!(binding(&context, "browser.chromium-visits").len(), 4);
    assert_eq!(binding(&context, "browser.chromium-urls").len(), 4);
    let inputs = discover(&context).unwrap();
    assert!(
        inputs
            .iter()
            .any(|input| input.source == "desktop.clipboard" && input.format == "clipboard")
    );
    assert!(
        inputs
            .iter()
            .any(|input| input.source == "desktop.clipboard" && input.format == "sinnix-lake")
    );
}

#[devkit::test]
fn exclusion_reasoned_and_for_a_known_source() {
    let mut context = DiscoveryContext::default();
    context.exclude.insert(
        "desktop.clipboard".into(),
        Some(Exclusion {
            reason: " \n\t".into(),
        }),
    );
    assert!(discover(&context).unwrap_err().contains("non-whitespace"));
    context.exclude.insert(
        "desktop.clipboard".into(),
        Some(Exclusion {
            reason: "fixture choice".into(),
        }),
    );
    assert!(
        discover(&context)
            .unwrap()
            .iter()
            .filter(|input| input.source == "desktop.clipboard")
            .all(|input| input.availability == Availability::Excluded
                && input.reason.as_deref() == Some("fixture choice"))
    );
    context.exclude.insert("missing.source".into(), None);
    assert!(discover(&context).unwrap_err().contains("missing.source"));
}

#[devkit::test]
fn keeps_saved_spelling_suffix_and_name_when_settings_change() {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("real");
    let alias = root.path().join("alias");
    std::fs::write(&input, b"").unwrap();
    symlink(&input, &alias).unwrap();
    let format = sources::format("atuin").unwrap();
    let saved = format
        .plan(&alias, &Settings::new("fixture"))
        .unwrap()
        .remove(0)
        .named("table");
    let saved = SavedBinding::from(saved);
    let mut proposed = format
        .plan(&input, &Settings::new("fixture"))
        .unwrap()
        .remove(0)
        .named("table");
    proposed.settings.class = Some(Class::Guarded);
    let planned = reconcile(
        vec![(format, proposed.clone())],
        std::slice::from_ref(&saved),
    )
    .bindings;
    assert_eq!(planned[0].1.name, saved.name);
    assert_eq!(planned[0].1.input, alias);
    assert_eq!(planned[0].1.settings.class, Some(Class::Guarded));
    assert_eq!(
        reconcile(planned.clone(), std::slice::from_ref(&saved)).bindings[0]
            .1
            .name,
        saved.name
    );
    let other = format
        .plan(&input, &Settings::new("fixture"))
        .unwrap()
        .remove(0)
        .named("other");
    assert_eq!(
        reconcile(vec![(format, other.clone())], std::slice::from_ref(&saved)).bindings[0]
            .1
            .name,
        other.name
    );
    assert!(
        reconcile(
            vec![(format, proposed.clone())],
            &[saved.clone(), proposed.clone().into()]
        )
        .unavailable
        .iter()
        .any(|(_, reason)| reason.contains("several saved"))
    );
    // The saved binding keeps the key it was planned with after its own
    // spelling stops resolving: its name and cursor stay with the file it
    // read, which is now read through the planned spelling.
    std::fs::remove_file(alias).unwrap();
    let kept = reconcile(
        vec![(format, proposed.clone())],
        std::slice::from_ref(&saved),
    );
    assert_eq!(kept.bindings[0].1.name, saved.name);
    assert_eq!(kept.bindings[0].1.input, input);

    // Reusing the same spelling for different bytes must not transfer the
    // old checkpoint. Reading the original target through its own name is safe.
    let different = root.path().join("different");
    std::fs::write(&different, b"other").unwrap();
    symlink(&different, &saved.input).unwrap();
    let moved = format
        .plan(&saved.input, &Settings::new("fixture"))
        .unwrap()
        .remove(0)
        .named("table");
    let retargeted = reconcile([(format, moved)], std::slice::from_ref(&saved));
    assert!(retargeted.bindings.is_empty());
    assert_eq!(retargeted.unavailable[0].0.name, saved.name);
    assert!(retargeted.unavailable[0].1.contains("another input"));
    let original = reconcile([(format, proposed)], std::slice::from_ref(&saved));
    assert_eq!(original.bindings[0].1.name, saved.name);
    assert_eq!(original.bindings[0].1.input, input);
}

#[devkit::test]
fn new_aliases_are_deduplicated_only_within_the_same_parser() {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("real");
    let alias = root.path().join("alias");
    std::fs::write(&input, b"").unwrap();
    symlink(&input, &alias).unwrap();
    let format = sources::format("atuin").unwrap();
    let first = format
        .plan(&alias, &Settings::new("fixture"))
        .unwrap()
        .remove(0);
    let second = format
        .plan(&input, &Settings::new("fixture"))
        .unwrap()
        .remove(0);
    assert_eq!(
        reconcile(vec![(format, first.clone()), (format, second.clone())], &[])
            .bindings
            .len(),
        1
    );
    let mut other = second.clone();
    other.parser = "different-parser".into();
    assert_eq!(
        reconcile(vec![(format, first.clone()), (format, other)], &[])
            .bindings
            .len(),
        2
    );
    let mut changed = second;
    changed.settings.options = json!({"changed":true});
    assert!(
        reconcile(vec![(format, first), (format, changed)], &[])
            .unavailable
            .iter()
            .any(|(_, reason)| reason.contains("conflicting settings"))
    );
}

#[devkit::test]
fn session_captures_available_streams_without_selection_flags() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let runtime = root.path().join("run");
    std::fs::create_dir(&runtime).unwrap();
    for name in ["wayland-1", "bus", "pipewire-0"] {
        std::fs::write(runtime.join(name), b"").unwrap();
    }
    context.runtime_dir = Some(runtime.clone());
    context
        .environment
        .insert("WAYLAND_DISPLAY".into(), "wayland-1".into());
    context.environment.insert(
        "DBUS_SESSION_BUS_ADDRESS".into(),
        format!("unix:path={}", runtime.join("bus").display()),
    );
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    for name in ["wl-paste", "grim", "pw-record"] {
        let path = bin.join(name);
        std::fs::write(&path, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    context
        .environment
        .insert("PATH".into(), bin.display().to_string());
    assert!(
        !captures(&context, CapturedBy::Session)
            .unwrap()
            .bindings
            .iter()
            .any(|(_, binding)| binding.source == "machine.dbus")
    );
    context.exclude.insert("machine.dbus".into(), None);
    let selected = captures(&context, CapturedBy::Session).unwrap().bindings;
    let names: Vec<_> = selected
        .iter()
        .map(|(_, binding)| binding.name.clone())
        .collect();
    for suffix in [
        "clipboard#clipboard",
        "primary#primary",
        "dbus",
        "integrations",
        "screen#screen",
        "audio#audio",
    ] {
        assert!(
            names
                .iter()
                .any(|name| name.ends_with(&format!("/{suffix}@fixture"))),
            "{suffix}: {names:?}"
        );
    }
    context.exclude.insert(
        "desktop.clipboard".into(),
        Some(Exclusion {
            reason: "fixture".into(),
        }),
    );
    assert!(
        captures(&context, CapturedBy::Session)
            .unwrap()
            .bindings
            .iter()
            .all(|(_, binding)| binding.source != "desktop.clipboard")
    );
    assert!(
        captures(&DiscoveryContext::default(), CapturedBy::Session)
            .unwrap()
            .bindings
            .is_empty()
    );
}

#[devkit::test]
fn named_capture_paths_come_from_the_host_layout() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let dir = root.path().join("activity/terminal/scrollback");
    std::fs::create_dir_all(&dir).unwrap();
    let layout = root.path().join("layout.json");
    std::fs::write(
        &layout,
        br#"{"activity_lanes":{"kitty-scrollback":"terminal/scrollback"}}"#,
    )
    .unwrap();
    context.layout_file = Some(layout);
    context
        .input_roots
        .insert("realm".into(), vec![root.path().into()]);
    let inputs = discover(&context).unwrap();
    assert!(inputs.iter().any(|input| input.format == "kitty-scrollback"
        && input.input.as_ref() == Some(&dir)
        && input.availability == Availability::Capturing));
}

#[devkit::test]
fn missing_imap_credentials_are_unavailable_without_disabling_other_inputs() {
    let root = tempfile::tempdir().unwrap();
    let account = root.path().join("account.json");
    std::fs::write(&account,serde_json::to_vec(&json!({"host":"mail.example.test","username":"fixture","password_file":root.path().join("absent-secret")})).unwrap()).unwrap();
    let mut context = context(root.path());
    context.inputs.insert("imap".into(), vec![account]);
    let discovered = discover(&context).unwrap();
    assert!(discovered.iter().any(|input| {
        input.format == "imap"
            && input.availability == Availability::Unavailable(Cause::AwaitingCredentials)
            && input
                .reason
                .as_ref()
                .is_some_and(|reason| reason.contains("absent-secret"))
    }));
    assert!(
        discovered
            .iter()
            .any(|input| input.format == "forecast"
                && input.availability == Availability::OnDemand)
    );
}

#[devkit::test]
fn invalid_capture_settings_do_not_disable_other_streams() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let runtime = root.path().join("run");
    std::fs::create_dir(&runtime).unwrap();
    std::fs::write(runtime.join("wayland-test"), b"").unwrap();
    context.runtime_dir = Some(runtime);
    context
        .environment
        .insert("WAYLAND_DISPLAY".into(), "wayland-test".into());
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let grim = bin.join("grim");
    std::fs::write(&grim, b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(grim, std::fs::Permissions::from_mode(0o700)).unwrap();
    context
        .environment
        .insert("PATH".into(), bin.display().to_string());
    context.sources.insert(
        "session.media".into(),
        SourceConfig {
            options: json!({"kind":"invalid"}),
            ..Default::default()
        },
    );
    let inputs = discover(&context).unwrap();
    assert!(inputs.iter().any(|input| input.source == "session.media"
        && input.availability == Availability::Unavailable(Cause::Failed)));
    assert!(
        captures(&context, CapturedBy::Session)
            .unwrap()
            .bindings
            .iter()
            .any(|(_, binding)| binding.source == "session.integrations")
    );
    assert!(
        inputs.iter().any(|input| input.source == "library.request"
            && input.availability == Availability::OnDemand)
    );
}

#[devkit::test]
fn capture_selection_uses_the_formats_discovery_callback() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    const FORMAT: InputFormat = InputFormat {
        discover: |format, context| {
            CALLS.fetch_add(1, Ordering::Relaxed);
            let binding = format
                .plan(
                    &context.spool.join("dynamic-device"),
                    &Settings::new(&context.host),
                )
                .unwrap()
                .remove(0);
            let active = DiscoveredInput {
                format: format.name.into(),
                source: binding.source.clone(),
                input: Some(binding.input.clone()),
                settings: binding.settings.clone(),
                availability: Availability::Capturing,
                capture: Some(DiscoveredStream {
                    spool: "dynamic-device",
                    missing: Vec::new(),
                }),
                reason: None,
                bindings: vec![binding],
            };
            let absent = DiscoveredInput {
                input: Some(context.spool.join("offline")),
                availability: Availability::Unavailable(Cause::NotApplicable),
                capture: Some(DiscoveredStream {
                    spool: "offline",
                    missing: vec!["display", "helper"],
                }),
                reason: Some("independent reason".into()),
                bindings: vec![],
                ..active.clone()
            };
            vec![active, absent]
        },
        ..crate::sources::file_watch::FORMAT
    };
    let mut context = DiscoveryContext {
        host: "fixture".into(),
        spool: PathBuf::from("/synthetic/spool"),
        ..Default::default()
    };
    let captures = select_captures(&context, CapturedBy::Session, &[&FORMAT]);
    assert_eq!(CALLS.load(Ordering::Relaxed), 1);
    assert_eq!(captures.bindings.len(), 1);
    assert_eq!(
        captures.bindings[0].1.input,
        Path::new("/synthetic/spool/dynamic-device")
    );
    assert_eq!(captures.unavailable.len(), 1);
    let absent = captures.unavailable.values().next().unwrap();
    assert_eq!(absent.spool, context.spool.join("offline"));
    assert_eq!(absent.report.stream, "offline");
    assert_eq!(absent.report.missing, ["display", "helper"]);
    assert_eq!(absent.reason, "independent reason");
    context.exclude.insert(
        (FORMAT.specs)()[0].name.into(),
        Some(Exclusion {
            reason: "fixture exclusion".into(),
        }),
    );
    let excluded = select_captures(&context, CapturedBy::Session, &[&FORMAT]);
    assert!(excluded.bindings.is_empty());
    assert!(excluded.unavailable.is_empty());
}

#[devkit::test]
fn takeout_keeps_calendar_bindings_and_applies_calendar_settings_and_exclusions() {
    let root = tempfile::tempdir().unwrap();
    let archive = root.path().join("takeout.zip");
    std::fs::write(&archive, b"synthetic archive").unwrap();
    let mut context = context(root.path());
    context
        .inputs
        .insert("takeout".into(), vec![archive.clone()]);
    context.sources.insert(
        "calendar.export".into(),
        SourceConfig {
            zone: Some("Europe/Warsaw".into()),
            class: Some(Class::Guarded),
            ..Default::default()
        },
    );
    let calendars = binding(&context, "calendar.export");
    assert_eq!(calendars.len(), 1);
    assert_eq!(calendars[0].input, archive);
    assert_eq!(calendars[0].settings.zone.as_deref(), Some("Europe/Warsaw"));
    assert_eq!(calendars[0].settings.class, Some(Class::Guarded));
    context.exclude.insert(
        "calendar.export".into(),
        Some(Exclusion {
            reason: "fixture".into(),
        }),
    );
    assert!(binding(&context, "calendar.export").is_empty());
    assert!(!binding(&context, "google.fit").is_empty());
}

#[devkit::test]
fn producer_only_status_does_not_run_local_discovery() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    context.watch.push(root.path().into());
    let producer = InputFormat {
        discover: |_, _| panic!("producer-owned status must not invoke local discovery"),
        ..sources::file_watch::FORMAT
    };
    let inputs = status_format(&producer, &context);
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].availability, Availability::ProducerReported);
    assert_eq!(inputs[0].input, Some(context.spool.join("files")));
    assert!(inputs[0].bindings.is_empty());
}

#[devkit::test]
fn status_still_discovers_local_and_archived_inputs() {
    fn local(format: &InputFormat, context: &DiscoveryContext) -> Vec<DiscoveredInput> {
        let mut inputs = discover_format(format, context);
        for input in &mut inputs {
            if input.capture.is_none() {
                input.reason = Some("local discovery ran".into());
            }
        }
        inputs
    }
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let history = root.path().join("history");
    std::fs::write(&history, ": 1700000000:0;fixture\n").unwrap();
    context
        .inputs
        .insert("text-history".into(), vec![history.clone()]);
    let format = InputFormat {
        discover: local,
        ..sources::text_history::FORMAT
    };
    let inputs = status_format(&format, &context);
    assert!(
        inputs
            .iter()
            .any(|input| input.input.as_ref() == Some(&history)
                && input.availability == Availability::Capturing
                && input.reason.as_deref() == Some("local discovery ran"))
    );

    let archive = root.path().join("archived-spool");
    std::fs::create_dir(&archive).unwrap();
    context
        .inputs
        .insert("file-watch".into(), vec![archive.clone()]);
    let mixed = InputFormat {
        discover: local,
        ..sources::file_watch::FORMAT
    };
    let inputs = status_format(&mixed, &context);
    for input in &inputs {
        let wire = serde_json::to_value(input).unwrap();
        assert_eq!(wire["capture"], input.capture.is_some());
        assert!(wire.get("missing").is_none());
    }
    assert!(inputs.iter().any(|input| input.capture.is_none()
        && input.input.as_ref() == Some(&archive)
        && input.availability == Availability::Capturing
        && input.reason.as_deref() == Some("local discovery ran")));
    assert!(inputs.iter().any(|input| input.capture.is_some()
        && input.availability == Availability::ProducerReported
        && input.bindings.is_empty()));
}

#[devkit::test]
fn daemon_status_leaves_every_capture_stream_to_its_producer() {
    let root = tempfile::tempdir().unwrap();
    let context = context(root.path());
    let inputs = status(&context).unwrap();
    let captures: Vec<_> = inputs
        .iter()
        .filter(|input| input.capture.is_some())
        .collect();
    let mut seen = BTreeSet::new();
    for input in captures {
        let captured_by = sources::format(&input.format)
            .unwrap()
            .discovery
            .captured_by;
        seen.insert(format!("{captured_by:?}"));
        assert_eq!(
            input.availability,
            Availability::ProducerReported,
            "{input:?}"
        );
        assert!(input.bindings.is_empty());
        let producer = match captured_by {
            CapturedBy::System => "capture unit",
            CapturedBy::Session => "session producer",
        };
        assert_eq!(
            input.reason.as_deref(),
            Some(
                format!("capture status is reported by the {producer}; no status frame received")
                    .as_str()
            )
        );
    }
    assert_eq!(
        seen,
        BTreeSet::from(["Session".to_owned(), "System".to_owned()])
    );
}

#[devkit::test]
fn a_journal_written_by_its_capture_unit_is_read_without_journalctl_on_the_daemon_path() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    context
        .environment
        .insert("PATH".into(), bin.display().to_string());
    let spool = context.spool.join("journald");
    std::fs::create_dir_all(&spool).unwrap();
    let journal: Vec<_> = status(&context)
        .unwrap()
        .into_iter()
        .filter(|input| input.source == "machine.journald")
        .collect();
    assert!(
        journal
            .iter()
            .all(|input| !matches!(input.availability, Availability::Unavailable(_))),
        "{journal:?}"
    );
    let read = journal
        .iter()
        .find(|input| input.capture.is_none() && input.input.as_ref() == Some(&spool))
        .unwrap();
    assert_eq!(read.availability, Availability::Capturing);
    assert_eq!(read.bindings.len(), 1);
}

/// A home tree holding the inputs of several sources, as a host
/// would have them; everything is synthetic.
fn synthetic_home(root: &Path) -> DiscoveryContext {
    let mut context = context(root);
    let data = context.data_home.clone().unwrap();
    let config = context.config_home.clone().unwrap();
    for (path, bytes) in [
        (data.join("atuin/history.db"), &b""[..]),
        (config.join("chromium/Default/History"), b""),
        (root.join(".zsh_history"), b": 1:0;true\n"),
        (root.join("notes/today.md"), b"# synthetic\n"),
    ] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    context.environment.insert(
        "ZSH_HISTFILE".into(),
        root.join(".zsh_history").display().to_string(),
    );
    context
        .input_roots
        .insert("notes".into(), vec![root.join("notes")]);
    context
}

#[devkit::test]
fn default_total_on_a_fixture_host() {
    let root = tempfile::tempdir().unwrap();
    let context = synthetic_home(root.path());
    let inputs = discover(&context).unwrap();
    // No declared source is silently absent from discovery.
    for spec in sources::specs() {
        assert!(
            inputs.iter().any(|input| input.source == spec.name),
            "{} is missing from discovery",
            spec.name
        );
    }
    // Each input is capturing, or carries the reason it is not.
    for input in &inputs {
        match input.availability {
            Availability::Capturing | Availability::OnDemand => {}
            Availability::Unavailable(_) | Availability::Excluded => assert!(
                input
                    .reason
                    .as_deref()
                    .is_some_and(|reason| !reason.trim().is_empty()),
                "{} {:?} without a reason",
                input.source,
                input.availability
            ),
            Availability::ProducerReported => {
                panic!("discovery itself never defers to a producer")
            }
        }
    }
    // Every source whose input the fixture host has is captured,
    // with no per-source setting.
    for source in [
        "terminal.atuin-history",
        "browser.chromium-visits",
        "browser.chromium-urls",
        "terminal.zsh-history",
        "knowledge.notes-vault",
    ] {
        assert!(
            inputs.iter().any(|input| input.source == source
                && input.availability == Availability::Capturing
                && !input.bindings.is_empty()),
            "{source} is not captured"
        );
    }
    // A source whose input the host lacks is unavailable, not empty.
    assert!(
        inputs
            .iter()
            .any(|input| input.source == "desktop.activitywatch"
                && input.availability == Availability::Unavailable(Cause::NotPresent))
    );
}

#[devkit::test]
fn no_host_coupling_in_declared_locations() {
    const ROOTS: &[&str] = &[
        "home",
        "data",
        "config",
        "runtime",
        "environment",
        "input",
        "declared",
        "spool",
        "capture",
        "projects",
    ];
    let locations = sources::formats()
        .iter()
        .flat_map(|format| format.discovery.locations)
        .chain(
            crate::unimplemented::UNIMPLEMENTED
                .iter()
                .flat_map(|source| source.locations),
        );
    for location in locations {
        assert!(ROOTS.contains(&location.root), "{location:?}");
        assert!(
            !location.path.starts_with('/') && !location.path.starts_with('~'),
            "{location:?} is a host path"
        );
    }
    // Every root a location can name resolves only from what the deployment
    // supplies: an empty context finds nothing.
    let empty = DiscoveryContext::default();
    for format in sources::formats() {
        for location in format.discovery.locations {
            if location.root != "spool" {
                assert!(paths(location, &empty).unwrap().is_empty(), "{location:?}");
            }
        }
    }
}

#[devkit::test]
fn an_unreadable_layout_fails_the_declared_locations_by_name() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let layout = root.path().join("layout.json");
    std::fs::write(&layout, b"not json").unwrap();
    context.layout_file = Some(layout.clone());
    let error = declared_locations(&context).unwrap_err();
    assert!(error.contains(&layout.display().to_string()), "{error}");
}

/// A capture unit without a stream's program says which stream it cannot
/// run and why, once, and says when it can run it again.
#[devkit::test]
fn a_capture_stream_whose_program_is_missing_is_named_once_with_its_reason() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    context
        .environment
        .insert("PATH".into(), bin.display().to_string());
    let plan = captures(&context, CapturedBy::System).unwrap();
    assert_eq!(
        plan.unavailable.get("machine.journald (journald)"),
        Some(&UnavailableStream {
            report: sinex_protocol::nats::UnavailableStream {
                format: "journald".into(),
                stream: "journald".into(),
                missing: vec!["journalctl".into()]
            },
            spool: context.spool.join("journald"),
            reason: "capture requires journalctl".into()
        })
    );
    assert!(
        plan.bindings
            .iter()
            .all(|(_, binding)| binding.source != "machine.journald")
    );
    let said = plan.changes(&Default::default());
    assert!(
        said.contains(
            &"machine.journald (journald) is not captured: capture requires journalctl".to_owned()
        ),
        "{said:?}"
    );
    // The same plan again says nothing.
    assert_eq!(plan.changes(&plan.unavailable), Vec::<String>::new());

    // The program appears: the stream is planned, and its return is said.
    let program = bin.join("journalctl");
    std::fs::write(&program, b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
    let recovered = captures(&context, CapturedBy::System).unwrap();
    assert!(
        !recovered
            .unavailable
            .contains_key("machine.journald (journald)")
    );
    assert!(
        recovered
            .bindings
            .iter()
            .any(|(_, binding)| binding.source == "machine.journald")
    );
    assert!(
        recovered
            .changes(&plan.unavailable)
            .contains(&"machine.journald (journald) can be captured again".to_owned())
    );
}

/// A browser data directory declared outside the default locations, with two
/// profiles, and a History file declared on its own: each profile is bound
/// once per source, and a roster that cannot be listed is unavailable with
/// its reason.
#[devkit::test]
fn declared_chromium_roots_bind_each_profile_once_and_an_unlistable_roster_is_unavailable() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let data = root.path().join("browsers/work-data");
    for profile in ["Default", "Profile 3"] {
        std::fs::create_dir_all(data.join(profile)).unwrap();
        std::fs::write(data.join(profile).join("History"), b"").unwrap();
    }
    std::fs::create_dir_all(data.join("Crashpad")).unwrap();
    let copy = root.path().join("preserved/history-2026.sqlite");
    std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
    std::fs::write(&copy, b"").unwrap();
    context
        .inputs
        .insert("chromium".into(), vec![data.clone(), copy.clone()]);
    for source in ["browser.chromium-visits", "browser.chromium-urls"] {
        let bound = binding(&context, source);
        let mut inputs: Vec<&Path> = bound.iter().map(|b| b.input.as_path()).collect();
        inputs.sort();
        assert_eq!(
            inputs,
            [
                data.join("Default/History").as_path(),
                data.join("Profile 3/History").as_path(),
                copy.as_path()
            ],
            "{source}"
        );
        let names: BTreeSet<&str> = bound.iter().map(|b| b.name.as_str()).collect();
        assert_eq!(names.len(), 3, "{source}: {names:?}");
    }

    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o0)).unwrap();
    let unlistable: Vec<_> = discover(&context)
        .unwrap()
        .into_iter()
        .filter(|input| input.format == "chromium" && input.input.as_deref() == Some(&data))
        .collect();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755)).unwrap();
    // One entry for each source the roster would have fed.
    let sources: BTreeSet<&str> = unlistable.iter().map(|i| i.source.as_str()).collect();
    assert_eq!(
        sources,
        BTreeSet::from(["browser.chromium-urls", "browser.chromium-visits"])
    );
    for input in &unlistable {
        assert_eq!(
            input.availability,
            Availability::Unavailable(Cause::PermissionDenied)
        );
        assert!(input.bindings.is_empty());
        let reason = input.reason.as_deref().unwrap_or_default();
        assert!(
            reason.contains("work-data") && reason.contains("Permission denied"),
            "{reason}"
        );
    }
}

#[devkit::test]
fn machine_sampling_requires_an_explicit_choice_on_a_capture_node() {
    let root = tempfile::tempdir().unwrap();
    let mut context = context(root.path());
    let selected = |context: &DiscoveryContext| {
        captures(context, CapturedBy::System)
            .unwrap()
            .bindings
            .into_iter()
            .any(|(_, b)| b.source == "machine.resources")
    };
    assert!(!selected(&context));
    let source = "machine.resources";
    let excluded = status(&context)
        .unwrap()
        .into_iter()
        .find(|input| input.source == source)
        .unwrap();
    assert_eq!(excluded.availability, Availability::Excluded);
    assert!(excluded.reason.is_some_and(|reason| !reason.is_empty()));
    context.exclude.insert(source.into(), None);
    assert!(selected(&context));
    context.exclude.insert(
        source.into(),
        Some(Exclusion {
            reason: "operator choice".into(),
        }),
    );
    assert!(!selected(&context));
    assert!(
        status(&context)
            .unwrap()
            .iter()
            .any(|input| input.source == source
                && input.reason.as_deref() == Some("operator choice"))
    );
}

#[cfg(feature = "full")]
#[devkit::test]
fn an_undeclared_root_is_distinct_from_a_missing_path() {
    let dir = tempfile::tempdir().unwrap();
    let mut context = context(dir.path());
    let notes = |ctx: &DiscoveryContext| {
        status(ctx)
            .unwrap()
            .into_iter()
            .find(|input| input.format == "notes")
            .unwrap()
    };
    let undeclared = notes(&context);
    assert_eq!(
        undeclared.availability,
        Availability::Unavailable(Cause::UndeclaredRoot)
    );
    assert!(undeclared.reason.unwrap().contains("notes"));
    assert!(undeclared.bindings.is_empty());
    context
        .input_roots
        .insert("notes".into(), vec![dir.path().join("missing")]);
    assert_eq!(
        notes(&context).availability,
        Availability::Unavailable(Cause::NotPresent)
    );
}
