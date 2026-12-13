//! Stored analysis products and their presentation. Requests keep their
//! source bytes; the keyed product derivation maintains panels, answers,
//! findings and context packs through the admission lifecycle.
use crate::{Error, Result};
use sinex_analysis::Span;
use sinex_model::Timestamp;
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
pub(crate) use panel::{gaps, panel, table};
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
        let start = self.time_settings.day_start(from)?;
        let end = self.time_settings.day_end(to_inclusive)?;
        Ok(Span::new(micros(start), micros(end)))
    }
}

pub(crate) fn parse_day(s: &str) -> Result<jiff::civil::Date> {
    s.parse()
        .map_err(|e| Error::internal(format!("`{s}` is not a date like 2026-10-18: {e}")))
}

fn micros(t: Timestamp) -> i64 {
    i64::try_from(t.unix_ns() / 1000).unwrap_or(i64::MAX)
}

fn rfc3339(us: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(us) * 1000)
        .ok()
        .and_then(|t| {
            t.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_default()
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
