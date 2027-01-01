//! Google Takeout products, each its own source over the same archives. Chrome
//! history is `takeout_chrome`, mail is `mail`, calendars are `calendar`.
pub mod access;
pub mod activity;
pub mod assistant;
pub mod cells;
pub mod fit;
pub mod keep;
pub mod location;
pub mod purchases;
pub mod tasks;
use sinex_source_core::InputFormat;
use sinex_source_core::binding::{Binding, shared};
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::ExportArchive;
use sinex_source_core::registry::SourceSpec;
use sinex_source_core::stage::Structure;
use sinex_source_core::{Source, Stateless, binding};

/// Each product read from a Takeout archive: its spec, its parser and its
/// member selector.
type Product = (
    &'static SourceSpec,
    fn(SourceSpec) -> Box<dyn Source>,
    fn(&str) -> bool,
);

const PRODUCTS: &[Product] = &[
    (
        &access::SPEC,
        |spec| spec.boxed(access::AccessParser),
        access::select,
    ),
    (
        &activity::MY_ACTIVITY,
        |spec| spec.boxed(Stateless(activity::MyActivityParser)),
        activity::select_my_activity,
    ),
    (
        &activity::YOUTUBE,
        |spec| spec.boxed(Stateless(activity::YouTubeParser)),
        activity::select_youtube,
    ),
    (
        &keep::SPEC,
        |spec| spec.boxed(Stateless(keep::KeepParser)),
        keep::select,
    ),
    (
        &assistant::SPEC,
        |spec| spec.boxed(Stateless(assistant::AssistantParser)),
        assistant::select,
    ),
    (
        &tasks::SPEC,
        |spec| spec.boxed(tasks::TasksParser),
        tasks::select,
    ),
    (
        &purchases::PLAY_STORE,
        |spec| spec.boxed(Stateless(purchases::PurchasesParser)),
        purchases::select_play_store,
    ),
    (
        &purchases::PURCHASES,
        |spec| spec.boxed(Stateless(purchases::PurchasesParser)),
        purchases::select_purchases,
    ),
    (
        &location::SPEC,
        |spec| spec.boxed(Stateless(location::LocationParser)),
        location::select,
    ),
    (
        &fit::SPEC,
        |spec| spec.boxed(Stateless(fit::FitParser)),
        fit::select,
    ),
];

fn product(b: &Binding) -> Result<&'static Product, String> {
    PRODUCTS
        .iter()
        .find(|p| p.0.name == b.source)
        .ok_or_else(|| format!("{}: not a Takeout product", b.source))
}

/// The product reader shared by staging and resumed archive passes.
pub fn driver(binding: &Binding) -> Result<ExportArchive, String> {
    let (spec, _, select) = *product(binding)?;
    spec.framer.archive_driver(binding, select)
}

/// Whether an archive member is laid out as Google Takeout writes it: every
/// product under the archive's `Takeout/` directory.
pub fn takeout_member(member: &str) -> bool {
    member.starts_with("Takeout/")
}

/// `stage --parser takeout PATH`: every product of each Takeout archive in PATH,
/// plus the calendars in it; each product its own binding, so each keeps its
/// own cursor.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "takeout")]),
    accepts: &[Structure::ArchiveLayout(takeout_member)],
    plan: Some(|input, settings, walk| {
        let zoned = settings.clone().with_zone(walk.local_zone.as_ref())?;
        let mut out = Vec::new();
        for file in walk.files(input, false, binding::any, &settings.inputs)? {
            out.push(Binding::of(&super::calendar::SPEC, &file, zoned.clone()));
            out.extend(
                PRODUCTS
                    .iter()
                    .map(|p| Binding::of(p.0, &file, settings.clone())),
            );
        }
        Ok(out)
    }),
    reader: Some(|clock, b| {
        if b.source == super::calendar::SPEC.name {
            return (super::calendar::FORMAT.reader.expect("calendar reads"))(clock, b);
        }
        driver(b).map(shared)
    }),
    ..crate::sources::declare(
        "takeout",
        || PRODUCTS.iter().map(|p| p.0).collect(),
        |b| {
            if b.source == super::calendar::SPEC.name {
                return (super::calendar::FORMAT.source)(b);
            }
            let (spec, source, _) = *product(b)?;
            Ok(source(spec.clone()))
        },
    )
};
