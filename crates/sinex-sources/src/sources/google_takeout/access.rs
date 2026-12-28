//! Google Takeout's Access Log Activity. The two CSVs can be in separate
//! archive parts. Background requests and foreground activity are both logged.
use crate::sources::fields;
use serde::{Deserialize, Serialize};
use sinex_model::Class;
use sinex_model::event_types::account::{AccountDevice, ServiceAccessed};
use sinex_model::json::JsonExt;
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{DeclaredSource, Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, Parser, RecordContext, RecordError, RecordResult};
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "google.access-log",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "Google service accesses and account device snapshots",
    parser: "google-access-log",
    parser_version: 1,
    event_types: &["service.accessed", "account.device"],
    framer: Framer::export(frame, Framing::Csv),
    ..SourceSpec::of_class(Class::Guarded)
};

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum AccessEvent {
        Access(ServiceAccessed),
        Device(AccountDevice),
    }
}

pub struct AccessParser;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Header {
    member: Option<(String, Option<u64>)>,
    columns: Vec<String>,
}

impl Parser for AccessParser {
    type Record<'a> = &'a [u8];
    type Carry = Header;
    type Payload = AccessEvent;

    fn parse(
        &self,
        record: &&[u8],
        header: &Header,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<AccessEvent>, Header), RecordError> {
        let row = fields::csv_cells(record)?;
        let member = context.path().map(|p| {
            (
                p.to_owned(),
                context.member.and_then(|m| m.details.u64("member_index")),
            )
        });
        if header.columns.is_empty() || header.member != member {
            let has = |name| row.iter().any(|c| c == name);
            if !has("Gaia ID")
                || has("Activity Timestamp") == has("Device Type")
                || row.iter().enumerate().any(|(i, c)| row[..i].contains(c))
            {
                return Err(RecordError::new(
                    "unrecognized or ambiguous access log header",
                ));
            }
            return Ok((
                vec![],
                Header {
                    member,
                    columns: row,
                },
            ));
        }
        if row.len() != header.columns.len() {
            return Err(RecordError::new("access log row width differs from header"));
        }
        let get = |name: &str| {
            header
                .columns
                .iter()
                .position(|c| c == name)
                .map(|i| row[i].as_str())
                .filter(|v| !v.is_empty())
        };
        let field = |name| get(name).map(str::to_owned);
        let gaia_id = field("Gaia ID").record("missing Gaia ID")?;
        let event = if header.columns.iter().any(|c| c == "Activity Timestamp") {
            let stamp = get("Activity Timestamp")
                .and_then(|v| v.strip_suffix(" UTC"))
                .record("expected UTC activity timestamp")?;
            let at = fields::rfc3339(&format!("{}Z", stamp.replacen(' ', "T", 1)))?;
            let non_routable = match get("Is Non-routable IP Address") {
                Some("Yes") => Some(true),
                Some("No") => Some(false),
                None => None,
                _ => return Err(RecordError::new("unknown non-routable flag")),
            };
            AccessEvent::Access(ServiceAccessed {
                gaia_id,
                at,
                ip: field("IP Address"),
                proxied_host_ip: field("Proxiedhost IP Address"),
                non_routable,
                country: field("Activity Country"),
                region: field("Activity Region"),
                city: field("Activity City"),
                user_agent: field("User Agent String"),
                product: field("Product Name"),
                sub_product: field("Sub-Product Name"),
                activity_type: field("Activity Type"),
                gmail_channel: field("Gmail Access Channel"),
            })
        } else {
            AccessEvent::Device(AccountDevice {
                gaia_id,
                device_type: field("Device Type"),
                brand: field("Brand Name"),
                marketing_name: field("Marketing Name"),
                os: field("OS"),
                os_version: field("OS Version"),
                model: field("Device Model"),
                name: field("User Given Name"),
                last_location: field("Device Last Location"),
            })
        };
        Ok((vec![event], header.clone()))
    }
}

pub fn source() -> DeclaredSource<AccessParser> {
    DeclaredSource {
        spec: SPEC,
        parser: AccessParser,
    }
}

pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Csv.frame(bytes, true)
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select: |m| {
            m.strip_prefix("Takeout/Access Log Activity/")
                .and_then(|s| s.strip_suffix(".csv"))
                .is_some_and(|s| {
                    !s.contains('/')
                        && (s == "Activities"
                            || s == "Devices"
                            || s.starts_with("Activities - ")
                            || s.starts_with("Devices - "))
                })
        },
        framing: Framing::Csv,
        part_bytes: PART_BYTES,
    }
}

#[cfg(test)]
mod tests;
