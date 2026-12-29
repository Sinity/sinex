//! The registries as data for the NixOS module: every source and derivation
//! with what an option needs to know about it. The module reads the generated
//! `nix/catalog.json`, so adding a source to the registry adds its option; a
//! test keeps the file current.
use crate::derivation_runner::Catalog;
use crate::{Error, Result};
use serde_json::{Value, json};
use sinex_source_core::{InputFormat, SourceSpec};
use sqlx::{Connection, PgConnection};

/// Install only the build's built-in catalog while the daemon holds the
/// writer claim. Request payloads cannot register sources of their own.
pub(crate) async fn install_built_in_sources(conn: &mut PgConnection) -> Result<()> {
    // Build the executable's vocabulary once, before the first reader's
    // deadline. Each snapshot still verifies its own registry declarations.
    sinex_query::QueryCatalog::bundled();
    let mut tx = conn
        .begin()
        .await
        .map_err(|error| Error::from(error).within("starting source catalog install"))?;
    sinex_store::registry::write_sources(&mut tx, &registry_sources())
        .await
        .map_err(|error| Error::from(error).within("writing the source registry"))?;
    sinex_store::source_declarations::register(&mut tx, &source_declarations())
        .await
        .map_err(|error| Error::from(error).within("registering built-in sources"))?;
    tx.commit()
        .await
        .map_err(|error| Error::from(error).within("committing source catalog"))
}

pub(crate) fn catalog() -> Value {
    let sources: Vec<Value> = sources(readers())
        .into_iter()
        .map(|s| s.to_json())
        .collect();
    let catalog = Catalog::declared();
    let keyed = catalog.keyed.iter().map(|d| {
        json!({
            "name": d.name(),
            "kind": "keyed",
            "history": d.history_policy(),
            "inputs": d.inputs_types(),
            "outputs": d.output_types(),
        })
    });
    let per_event = catalog.per_event.iter().map(|d| {
        json!({
            "name": d.name(),
            "kind": "per-event",
            "history": d.history_policy(),
            "inputs": d.inputs_types(),
            "outputs": d.output_types(),
        })
    });
    json!({
        "sources": sources,
        "derivations": keyed.chain(per_event).collect::<Vec<_>>(),
    })
}

/// One catalog entry: every declaration that shares a source name (one per
/// table it reads, or one per format that can read it), as one option.
struct CatalogSource<'a> {
    /// Registry order selects the default reader's purpose and cadence.
    first: &'a SourceSpec,
    shapes: Vec<&'static str>,
    class: sinex_model::Class,
    /// The newest parser version among its declarations.
    version: u32,
    event_types: Vec<&'static str>,
    discovery: Vec<Value>,
}

impl CatalogSource<'_> {
    fn to_json(&self) -> Value {
        json!({
            "name": self.first.name,
            "shapes": self.shapes,
            "purpose": self.first.purpose,
            "expect": {
                "kind": self.first.expect.name(),
                "silentAfterSeconds": self.first.expect.silent_after().map(|d| d.as_secs()),
                "everySeconds": self.first.expect.every().map(|d| d.as_secs()),
            },
            "expiresAfterSeconds": self.first.expires_after.map(|d| d.as_secs()),
            "class": self.class,
            "eventTypes": self.event_types,
            "discovery": self.discovery,
        })
    }
}

/// Both projections start with every reader. Deduplicating on source
/// name or parser here would lose declarations shared by several formats.
fn readers() -> impl Iterator<Item = (&'static InputFormat, &'static SourceSpec)> {
    sinex_sources::sources::formats()
        .iter()
        .flat_map(|&format| (format.specs)().into_iter().map(move |spec| (format, spec)))
}

fn sources<'a>(
    readers: impl IntoIterator<Item = (&'a InputFormat, &'a SourceSpec)>,
) -> Vec<CatalogSource<'a>> {
    let mut out: Vec<CatalogSource<'_>> = Vec::new();
    for (format, spec) in readers {
        let at = match out.iter().position(|s| s.first.name == spec.name) {
            Some(at) => at,
            None => {
                out.push(CatalogSource {
                    first: spec,
                    shapes: Vec::new(),
                    class: spec.class,
                    version: spec.parser_version,
                    event_types: Vec::new(),
                    discovery: Vec::new(),
                });
                out.len() - 1
            }
        };
        let entry = &mut out[at];
        assert!(
            format.plan.is_none()
                || !format.discovery.locations.is_empty()
                || !format.discovery.streams.is_empty(),
            "{}: neither discovered nor written on request",
            format.name
        );
        let description = json!({"format": format.name, "capture": format.capture.is_some(), "description": format.discovery});
        if !entry.discovery.contains(&description) {
            entry.discovery.push(description);
        }
        entry.version = entry.version.max(spec.parser_version);
        // A source read several ways is as private as its most private
        // declaration.
        entry.class = entry.class.max(spec.class);
        if let Some(shape) = spec.intake.shape()
            && !entry.shapes.contains(&shape.name())
        {
            entry.shapes.push(shape.name());
        }
        for event_type in spec.event_types {
            if !entry.event_types.contains(event_type) {
                entry.event_types.push(event_type);
            }
        }
    }
    out
}

/// The sources as `registry.sources` rows.
pub(crate) fn registry_sources() -> Vec<sinex_store::registry::Source> {
    sources(readers())
        .into_iter()
        .map(|s| sinex_store::registry::Source {
            name: s.first.name.to_owned(),
            shapes: s.shapes.iter().map(|shape| (*shape).to_owned()).collect(),
            version: i32::try_from(s.version).unwrap_or(i32::MAX),
            event_types: s.event_types.iter().map(|t| (*t).to_owned()).collect(),
            purpose: s.first.purpose.to_owned(),
            expect: s.first.expect,
            expires_after: s.first.expires_after,
        })
        .collect()
}

/// The catalog as committed: pretty JSON with a trailing newline.
pub(crate) fn render() -> String {
    let mut catalog = catalog();
    catalog.sort_all_objects();
    let mut text = serde_json::to_string_pretty(&catalog).expect("catalog serializes");
    text.push('\n');
    text
}

#[cfg(test)]
mod tests;

/// Every built-in declaration version, without collapsing older formats
/// into the newest parser selected by the current-source view.
pub(crate) fn source_declarations() -> Vec<sinex_model::SourceDeclaration> {
    declarations(readers(), sinex_model::event_types::declarations())
}

fn declarations<'a>(
    readers: impl IntoIterator<Item = (&'a InputFormat, &'a SourceSpec)>,
    kinds: &[sinex_model::KindDeclaration],
) -> Vec<sinex_model::SourceDeclaration> {
    let mut declarations: std::collections::BTreeMap<
        (String, u32),
        sinex_model::SourceDeclaration,
    > = std::collections::BTreeMap::new();
    for (_, spec) in readers {
        let declaration = declarations
            .entry((spec.name.into(), spec.parser_version))
            .or_insert_with(|| sinex_model::SourceDeclaration {
                source: sinex_model::SourceRef {
                    name: spec.name.into(),
                    version: spec.parser_version,
                },
                family: "sinex".into(),
                kinds: Vec::new(),
            });
        for emitted in spec.event_types {
            let kind = kinds
                .iter()
                .find(|kind| kind.kind.name == *emitted)
                .unwrap_or_else(|| {
                    panic!(
                        "built-in source {} emits unregistered kind {}",
                        spec.name, emitted
                    )
                });
            if !declaration
                .kinds
                .iter()
                .any(|known| known.kind == kind.kind)
            {
                declaration.kinds.push(kind.clone());
            }
        }
    }
    declarations.into_values().collect()
}
