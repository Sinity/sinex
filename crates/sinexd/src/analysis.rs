//! Stored analysis products and their presentation. Requests keep their
//! source bytes; the keyed product derivation maintains panels, answers,
//! findings and context packs through the admission lifecycle.
use crate::{Error, Result};
use sinex_model::span::Span;
use sinex_model::time_settings::TimeSettings;

mod access;
use sinex_sources::sources::analysis as request;
mod brief;
mod panel;
mod recipes;
pub(crate) mod stored;

pub(crate) use access::materialize;
pub(crate) use access::question;
pub(crate) use brief::{history_start, render_pack, why_not};
pub(crate) use panel::{panel, table};
pub(crate) use recipes::{Recipe, answer, tracked};

/// The day setting the figures are derived under.
#[derive(Clone)]
pub(crate) struct Settings {
    pub time_settings: TimeSettings,
}

impl Settings {
    /// The effective day boundary and named zone, reported with every answer.
    pub(crate) fn label(&self) -> String {
        self.time_settings.label()
    }

    #[cfg(test)]
    pub(crate) fn operator_default() -> Self {
        let time_settings = TimeSettings::new("Europe/Warsaw", 4, 0).expect("fixture day setting");
        Self { time_settings }
    }

    pub(crate) fn day_span(
        &self,
        from: jiff::civil::Date,
        to_inclusive: jiff::civil::Date,
    ) -> Result<Span> {
        Ok(self.time_settings.day_span(from, to_inclusive)?)
    }
}

pub(crate) fn parse_day(s: &str) -> Result<jiff::civil::Date> {
    s.parse()
        .map_err(|e| Error::internal(format!("`{s}` is not a date like 2026-10-18: {e}")))
}

#[cfg(test)]
mod tests;

/// The daemon's complete keyed catalog, including analyses over derived figures.
pub(crate) fn keyed_with(
    configuration: &sinex_derivations::Configuration,
) -> Vec<Box<dyn sinex_derivations::AnyKeyed>> {
    let mut all = sinex_derivations::keyed_with(configuration);
    all.push(Box::new(stored::StoredProducts));
    all
}

#[cfg(test)]
pub(crate) fn keyed() -> Vec<Box<dyn sinex_derivations::AnyKeyed>> {
    keyed_with(&sinex_derivations::Configuration::default())
}
