//! Source families and the live capture loop, built over sinex-source-core.
pub mod discovery;
pub mod live;
mod media_type;
pub mod sources;
#[cfg(feature = "full")]
pub mod stage;
pub mod unimplemented;

#[cfg(test)]
mod test_sockets;

#[cfg(test)]
use sinex_source_core::test_support;
