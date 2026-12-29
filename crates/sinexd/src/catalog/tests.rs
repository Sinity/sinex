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

fn registered() -> impl Iterator<Item = (&'static str, &'static str, u64, &'static str)> {
    include_str!("registered.txt").lines().map(|line| {
        let [what @ ("kind" | "source"), name, version, hash] =
            line.split(' ').collect::<Vec<_>>()[..]
        else {
            panic!("malformed line {line:?}");
        };
        (what, name, version.parse().unwrap(), hash)
    })
}

/// A deployed database keeps every registered kind version's definition and
/// every source version's declaration unchanged, and refuses a build that
/// declares one differently. `registered.txt` lists their hashes as the
/// deployed database stored them; a test database is created fresh from this
/// build, so this list is what shows such a change before deployment. A doc
/// comment on a payload type is part of its kind's schema: rewording one, or
/// renaming a type its schema names, needs a new kind version.
///
/// Run cargo xtask gen to merge new registrations into this history.
#[devkit::test]
fn built_in_kinds_and_sources_match_their_registered_versions() {
    let kinds: std::collections::BTreeMap<(String, u64), String> =
        sinex_model::event_types::declarations()
            .iter()
            .map(|d| ((d.kind.name.clone(), d.kind.version), d.definition_hash()))
            .collect();
    let sources: std::collections::BTreeMap<(String, u64), String> = super::source_declarations()
        .iter()
        .map(|d| {
            (
                (d.source.name.clone(), u64::from(d.source.version)),
                d.fingerprint(),
            )
        })
        .collect();
    let mut differing = Vec::new();
    let mut newest = std::collections::BTreeMap::new();
    let mut listed = std::collections::BTreeSet::new();
    for (what, name, version, hash) in registered() {
        let declared = if what == "kind" { &kinds } else { &sources };
        if declared
            .get(&(name.to_owned(), version))
            .is_some_and(|declared| declared != hash)
        {
            differing.push(format!("{what} {name} version {version}"));
        }
        let top = newest.entry((what, name)).or_insert(0_u64);
        *top = (*top).max(version);
        listed.insert((what, name, version));
    }
    assert!(
        differing.is_empty(),
        "declared differently from the registered version: {differing:?}"
    );
    // A new definition must be above every registered version of its name.
    let mut reused = Vec::new();
    for (what, declared) in [("kind", &kinds), ("source", &sources)] {
        for (name, version) in declared.keys() {
            let top = newest.get(&(what, name.as_str())).copied().unwrap_or(0);
            if !listed.contains(&(what, name.as_str(), *version)) && *version <= top {
                reused.push(format!(
                    "{what} {name} version {version} (registered up to {top})"
                ));
            }
        }
    }
    assert!(
        reused.is_empty(),
        "unregistered versions at or below a registered one: {reused:?}"
    );
}

/// Readers that declare the same source name and version are merged into one
/// declaration, and a registered version never changes. A merge of readers
/// with different kinds is deliberate only when that merged declaration is
/// the one registered: otherwise a reader took a number another reader of the
/// name already has (as the session notifications reader once took the
/// lake lane's 6), the merged declaration differs from what was registered,
/// and a deployed database refuses to start.
#[devkit::test]
fn readers_sharing_a_source_version_are_a_registered_merge() {
    let mut seen: std::collections::BTreeMap<(&str, u32), Vec<&str>> =
        std::collections::BTreeMap::new();
    let mut merged = std::collections::BTreeSet::new();
    for spec in super::readers().flat_map(|(_, specs)| specs) {
        let mut kinds = spec.event_types.to_vec();
        kinds.sort_unstable();
        let key = (spec.name, spec.parser_version);
        if *seen.entry(key).or_insert_with(|| kinds.clone()) != kinds {
            merged.insert(key);
        }
    }
    let registered: std::collections::BTreeSet<_> = registered()
        .filter(|(what, ..)| *what == "source")
        .map(|(_, name, version, _)| (name, version))
        .collect();
    let unregistered: Vec<_> = merged
        .iter()
        .filter(|(name, version)| !registered.contains(&(*name, u64::from(*version))))
        .collect();
    assert!(
        unregistered.is_empty(),
        "readers with different kinds share an unregistered version: {unregistered:?}"
    );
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
