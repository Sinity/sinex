//! Statistics over derived events, as pure code. The daily metric figures are
//! derived events; this crate turns them into cells that tell zero from
//! missing by the coverage of each metric's sources, runs registered methods
//! that estimate stated questions and refuse when they cannot, writes
//! findings as typed statements, and compiles them into briefs. The
//! daemon stores results as panels, answers, findings and context packs, and
//! an application outside it computes the same recipes from figures and
//! coverage read through the public client. A cell depends on explicit source
//! coverage events. Nothing here does IO.
pub mod cell;
pub mod draft;
pub mod finding;
pub mod forecast;
pub mod methods;
pub mod panel;
pub mod recipes;

pub use cell::{Cell, Eligibility, Exclusion, Missing};
pub use panel::{CitedFigure, DayFigure, PanelCell, Unit};
pub use recipes::{Evaluation, Recipe};
