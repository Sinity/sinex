#[devkit::test]
fn committed_catalog_is_current() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../nix/catalog.json");
    let committed = std::fs::read_to_string(path).unwrap_or_default();
    assert!(
        committed == super::render(),
        "nix/catalog.json is stale; regenerate it with `cargo xtask db exec -- \
         bash -c 'cargo run --locked --quiet -p sinexd -- admin catalog > nix/catalog.json'`"
    );
}

#[devkit::test]
fn every_source_has_discovery_and_shared_formats_keep_their_descriptions() {
    let catalog = super::catalog();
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

/// A deployed database keeps every registered kind version's definition and
/// every source version's declaration unchanged, and refuses a build that
/// declares one differently. `registered.txt` lists their hashes as the
/// deployed database stored them; a test database is created fresh from this
/// build, so this list is what shows such a change before deployment. A doc
/// comment on a payload type is part of its kind's schema: rewording one, or
/// renaming a type its schema names, needs a new kind version.
///
/// Add newly deployed versions (lines are never removed or changed) with:
///
/// ```sql
/// SELECT line FROM (
///   SELECT 'kind' AS what, name, version, definition_hash AS hash
///     FROM registry.event_types WHERE declaring_producer = 'sinex'
///   UNION ALL
///   SELECT 'source', name, version, fingerprint FROM registry.source_declarations
/// ) r, LATERAL (SELECT what || ' ' || name || ' ' || version || ' ' || hash) l(line)
/// ORDER BY what COLLATE "C", name COLLATE "C", version;
/// ```
///
/// merged into this file with `LC_ALL=C sort -u -k1,1 -k2,2 -k3,3n`.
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
    for line in include_str!("registered.txt").lines() {
        let [what, name, version, hash] = line.split(' ').collect::<Vec<_>>()[..] else {
            panic!("malformed line {line:?}");
        };
        let key = (name.to_owned(), version.parse::<u64>().unwrap());
        let declared = match what {
            "kind" => kinds.get(&key),
            "source" => sources.get(&key),
            _ => panic!("malformed line {line:?}"),
        };
        if declared.is_some_and(|declared| declared != hash) {
            differing.push(format!("{what} {name} version {version}"));
        }
    }
    assert!(
        differing.is_empty(),
        "declared differently from the registered version: {differing:?}"
    );
    // A version this build declares that is not registered must be new: above
    // every registered version of its name. A lower or equal number may
    // already be deployed under another definition.
    let mut newest: std::collections::BTreeMap<(&str, String), u64> =
        std::collections::BTreeMap::new();
    let mut listed = std::collections::BTreeSet::new();
    for line in include_str!("registered.txt").lines() {
        let [what, name, version, _] = line.split(' ').collect::<Vec<_>>()[..] else {
            continue;
        };
        let version = version.parse::<u64>().unwrap();
        let top = newest.entry((what, name.to_owned())).or_default();
        *top = (*top).max(version);
        listed.insert((what, name.to_owned(), version));
    }
    let mut reused = Vec::new();
    for (what, declared) in [("kind", &kinds), ("source", &sources)] {
        for (name, version) in declared.keys() {
            let top = newest.get(&(what, name.clone())).copied().unwrap_or(0);
            if !listed.contains(&(what, name.clone(), *version)) && *version <= top {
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
    for format in sinex_sources::sources::formats() {
        for spec in (format.specs)() {
            let mut kinds: Vec<&str> = spec.event_types.to_vec();
            kinds.sort_unstable();
            let key = (spec.name, spec.parser_version);
            match seen.get(&key) {
                Some(earlier) if *earlier != kinds => {
                    merged.insert(key);
                }
                Some(_) => {}
                None => {
                    seen.insert(key, kinds);
                }
            }
        }
    }
    let registered: std::collections::BTreeSet<(String, u32)> = include_str!("registered.txt")
        .lines()
        .filter_map(|line| {
            let [what, name, version, _] = line.split(' ').collect::<Vec<_>>()[..] else {
                return None;
            };
            (what == "source").then(|| (name.to_owned(), version.parse().unwrap()))
        })
        .collect();
    let unregistered: Vec<_> = merged
        .iter()
        .filter(|(name, version)| !registered.contains(&((*name).to_owned(), *version)))
        .collect();
    assert!(
        unregistered.is_empty(),
        "readers with different kinds share an unregistered version: {unregistered:?}"
    );
}
