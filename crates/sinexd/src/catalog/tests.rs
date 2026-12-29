fn declared() -> super::Catalog {
    super::Catalog::declared(&Default::default()).unwrap()
}

#[devkit::test]
fn committed_catalog_is_current() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../nix/catalog.json");
    let committed = std::fs::read_to_string(path).unwrap_or_default();
    assert!(
        committed == super::render(&declared()),
        "nix/catalog.json is stale; regenerate it with `cargo xtask db exec -- \
         bash -c 'cargo run --locked --quiet -p sinexd -- admin catalog > nix/catalog.json'`"
    );
}

#[devkit::test]
fn every_source_has_discovery_and_shared_formats_keep_their_descriptions() {
    let catalog = super::catalog(&declared());
    let sources = catalog["sources"].as_array().unwrap();
    for source in sources {
        let descriptions = source["discovery"].as_array().unwrap();
        assert!(!descriptions.is_empty(), "{}", source["name"]);
        let mut names = std::collections::BTreeSet::new();
        for discovery in descriptions {
            let name = discovery["format"].as_str().unwrap();
            assert!(!name.is_empty() && names.insert(name), "{}", source["name"]);
            let description = &discovery["description"];
            assert!(
                source["expect"]["kind"] == "on_demand"
                    || !description["streams"].as_array().unwrap().is_empty()
                    || !description["locations"].as_array().unwrap().is_empty(),
                "{}",
                source["name"]
            );
            assert!(
                description["captured_by"] == "system" || description["captured_by"] == "session"
            );
        }
    }
    let clipboard = sources
        .iter()
        .find(|source| source["name"] == "desktop.clipboard")
        .unwrap();
    let formats = clipboard["discovery"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["format"].as_str().unwrap(),
                entry["capture"].as_bool().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(formats, [("sinnix-lake", false), ("clipboard", true)]);
}

/// Nix selects kinds by name across readers. A producer registration also
/// binds the kind version and keeps older parser declarations distinct.
#[devkit::test]
fn shared_readers_project_names_and_bind_exact_payload_versions() {
    use sinex_model::{Class, KindDeclaration, KindRef};
    use sinex_source_core::SourceSpec;
    use sinex_sources::sources::{clipboard, session_socket};

    let first = SourceSpec {
        name: "fixture.shared",
        parser: "first",
        event_types: &["fixture.a"],
        ..SourceSpec::of_class(Class::Open)
    };
    let second = SourceSpec {
        parser: "second",
        class: Class::Guarded,
        event_types: &["fixture.a", "fixture.b"],
        ..first.clone()
    };
    let readers = || {
        [
            (&clipboard::FORMAT, vec![&first]),
            (&session_socket::FORMAT, vec![&second]),
        ]
    };
    let kind = |name: &str, version| {
        KindDeclaration::schemaless(
            KindRef {
                name: name.into(),
                version,
            },
            "fixture".into(),
            None,
        )
    };
    let kinds = [kind("fixture.a", 1), kind("fixture.b", 1)];
    let merged = super::sources(readers());
    assert_eq!(merged.len(), 1);
    let metadata = merged[0].to_json();
    assert_eq!(
        metadata["eventTypes"],
        serde_json::json!(["fixture.a", "fixture.b"])
    );
    assert_eq!(metadata["class"], "guarded");
    assert_eq!(metadata["discovery"].as_array().unwrap().len(), 2);

    let original = super::declarations(readers(), &kinds);
    assert_eq!(original.len(), 1);
    assert_eq!(original[0].kinds, kinds);
    let revised = [kind("fixture.a", 2), kind("fixture.b", 1)];
    let changed = super::declarations(readers(), &revised);
    assert_eq!(changed[0].kinds, revised);
    assert_ne!(original[0].fingerprint(), changed[0].fingerprint());

    let next = SourceSpec {
        parser_version: 2,
        ..first.clone()
    };
    let versions = super::declarations(
        [
            (&session_socket::FORMAT, vec![&second]),
            (&clipboard::FORMAT, vec![&next]),
        ],
        &kinds,
    );
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0].source.version, 1);
    assert_eq!(versions[0].kinds, kinds);
    assert_eq!(versions[1].source.version, 2);
    assert_eq!(versions[1].kinds, kinds[..1]);

    let remaining = super::sources([(&clipboard::FORMAT, vec![&first])]);
    let metadata = remaining[0].to_json();
    assert_eq!(metadata["eventTypes"], serde_json::json!(["fixture.a"]));
    assert_eq!(metadata["class"], "open");
    assert_eq!(metadata["discovery"].as_array().unwrap().len(), 1);
    let single = super::declarations([(&clipboard::FORMAT, vec![&first])], &kinds);
    assert_eq!(single[0].kinds, kinds[..1]);
}

#[devkit::test]
fn execution_capture_publishes_only_declared_session_kinds() {
    use sinex_sources::sources::session_socket;
    let context = sinex_source_core::discovery::DiscoveryContext {
        environment: std::collections::BTreeMap::from([(
            "SINEX_EXECUTION_CAPTURE".into(),
            "1".into(),
        )]),
        ..Default::default()
    };
    let (_, binding) = sinex_sources::live::binding(
        session_socket::FORMAT.name,
        std::path::Path::new("/fixture/spool"),
        "fixture",
        serde_json::Value::Null,
    )
    .unwrap();
    let source = sinex_sources::sources::source_for(&binding).unwrap();
    let approved = source.publication_kinds(&context);
    let spec = source.spec();
    let catalog = super::catalog(&declared());
    let option = catalog["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["name"] == spec.name)
        .unwrap();
    let registration = super::source_declarations()
        .into_iter()
        .find(|entry| entry.source.name == spec.name && entry.source.version == spec.parser_version)
        .unwrap();
    for &kind in approved {
        assert!(
            option["eventTypes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|name| name == kind),
            "{kind}"
        );
        assert!(
            registration.kinds.iter().any(|d| d.kind.name == kind),
            "{kind}"
        );
    }
    let mut approved = approved.to_vec();
    approved.sort_unstable();
    assert_eq!(
        approved,
        ["capture.gap", "command.reported", "terminal.reported"]
    );
}
