//! The daemon's integration tests: one binary, one module per area.
mod support;

mod capture_client;
mod crash;
mod deadlines;
mod diagnostics;
mod documents;
mod end_to_end;
mod fixture;
mod ingress;
mod moved_reads;
mod output_ordinals;
mod paused_derivation;
mod shutdown;
mod signals;
mod staged_derivation;
mod staging;
mod startup_refusals;
mod telemetry;
