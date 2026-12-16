//! Shell commands as captured (Atuin, and the zsh, bash and fish history
//! files) and the shell sessions derived from fused commands.
use crate::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// A command run in a shell, as Atuin recorded it. Atuin updates rows in place
/// (duration and exit arrive when the command ends; `deleted_at` when the
/// operator deletes it), so a newer reading with different content replaces
/// the live one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "command.executed",
    index_text = words_and_trigram,
    key = ["native_id"],
    replace = newer,
    time = started_at,
    quality = intrinsic,
    removed_when = deleted_at
)]
pub struct CommandExecuted {
    /// Atuin's own row ID.
    pub native_id: String,
    pub command: String,
    pub cwd: String,
    pub session: String,
    pub hostname: String,
    pub started_at: Timestamp,
    /// `None` while the command is still running (Atuin stores -1).
    pub duration_ns: Option<i64>,
    /// `None` while the command is still running. Exit codes are signed: a
    /// signal-killed command is negative.
    pub exit_code: Option<i64>,
    pub deleted_at: Option<Timestamp>,
    pub author: Option<String>,
    pub intent: Option<String>,
    pub shell: Option<String>,
    /// Columns this parser does not know yet, kept by name.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// One finished command execution, reported by the shell integration Sinex
/// ships (zsh, bash and fish hooks) through the session integration socket.
/// The integration mints the execution token when the command starts and
/// hands it to every other observer it can reach: the terminal records it
/// (kitty's `sinex_execution` user variable), and the Atuin row ID started
/// for the same execution is recorded beside it, so fusion matches these
/// observers by identifier instead of by time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "command.reported",
    index_text = words_and_trigram,
    key = ["host", "execution"],
    replace = repeat,
    time = started_at,
    quality = intrinsic
)]
pub struct CommandReported {
    /// A UUIDv7 minted by the shell for this execution.
    pub execution: String,
    /// `zsh`, `bash` or `fish`.
    pub shell: String,
    pub host: String,
    /// The command line as the shell received it.
    pub command: String,
    pub cwd: Option<String>,
    pub started_at: Timestamp,
    pub duration_ns: Option<i64>,
    pub exit_code: Option<i64>,
    /// The shell's process ID, which tells concurrent shells apart.
    pub session: Option<String>,
    /// The Atuin history row started for this execution, when Atuin's hook
    /// ran in the same shell.
    pub atuin_id: Option<String>,
    /// Repository facts observed beside the cwd when the report was sent.
    pub git_identity: Option<crate::event_types::work::GitIdentity>,
    /// Fields the integration sent that this type does not name, kept by name.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// A command from a shell's history file: zsh (plain or extended), bash
/// (with or without `#` timestamp lines) or fish. The source names the shell.
/// Timed records keep their equivalence key across materials; untimed records use
/// their material location because neither text nor an unknown start
/// identifies a record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CommandImported {
    pub command: String,
    pub hostname: String,
    /// Absent in plain history; acquisition time is not a command start.
    pub started_at: Option<Timestamp>,
    /// zsh's elapsed seconds field as written. With SHARE_HISTORY zsh writes 0
    /// before the command ends, so this is not a duration.
    pub header_elapsed: Option<i64>,
    /// The arguments fish recorded as existing paths, in its order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
    /// Which record this is among records with the same start second and
    /// command, in file order (the same command run twice in one second is
    /// two runs). Untimed records use their material location instead; this
    /// discriminator is zero and unused for them.
    /// With host, start and command it identifies the timed record
    /// wherever it is read from, so a re-read from the start (a lost position,
    /// bytes stored again) is a repeat, not a new command.
    pub n: u32,
}

impl crate::EventPayload for CommandImported {
    const VERSION: u64 = 2;
    const SEARCH_FIELDS: Option<crate::kinds::SearchFields> = Some(crate::kinds::SearchFields {
        mode: crate::kinds::Search::WordsAndTrigram,
        fields: &[],
    });
    const EVENT_TYPE: &'static str = "command.imported";
    const REPLACE: crate::ReplaceRule = crate::ReplaceRule::SuppressRepeat;

    fn declaration() -> &'static crate::KindDeclaration {
        static DECLARATION: std::sync::OnceLock<crate::KindDeclaration> =
            std::sync::OnceLock::new();
        DECLARATION.get_or_init(|| crate::KindDeclaration {
            recall_class: None,
            kind: crate::KindRef {
                name: Self::EVENT_TYPE.into(),
                version: Self::VERSION,
            },
            declaring_producer: "sinex".into(),
            payload_schema: Some(Self::payload_schema()),
            normalization: crate::kinds::Normalization::Rust,
            key_rule: Some(crate::kinds::KeyRule::WhenPresent {
                field: "started_at".into(),
                fields: ["hostname", "started_at", "command", "n"]
                    .map(String::from)
                    .to_vec(),
            }),
            replace_rule: Some(Self::REPLACE),
            time_rule: Some(crate::kinds::TimeRule::FirstPresent {
                fields: vec!["started_at".into()],
                quality: crate::TimeQuality::Intrinsic,
            }),
            field_hints: Self::FIELD_HINTS
                .iter()
                .map(|(field, class)| crate::kinds::FieldHint {
                    field: (*field).into(),
                    class: *class,
                })
                .collect(),
            removed_rule: Some(crate::kinds::RemovedRule::Never),
            keep_known: vec![],
            owned_blobs: vec![],
            search: Self::SEARCH,
        })
    }

    fn payload_schema() -> Value {
        serde_json::to_value(schemars::schema_for!(Self)).expect("schemas serialize")
    }
}

/// A run of shell commands in one terminal session on one host with no gap
/// longer than the session rule's gap between one command's end and the next
/// command's start. Derived from fused commands; identified by host, captured
/// session identity and start (its end moves as it grows; its start does not),
/// so a session that grows replaces its earlier reading.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 4,
    type = "shell.session",
    key = ["host", "session", "started_at"],
    replace = newer,
    time = started_at,
    quality = intrinsic
)]
pub struct ShellSession {
    pub host: String,
    /// The shell's or terminal's own session identity shared by every member
    /// command; absent when the commands recorded none.
    pub session: Option<String>,
    pub started_at: Timestamp,
    /// The latest recorded end of any member command (a command without a
    /// duration counts as a point).
    pub ended_at: Timestamp,
    /// The last member command has no recorded duration, so the session may end later.
    pub end_is_lower_bound: bool,
    /// The logical day the session belongs to (`YYYY-MM-DD`).
    pub day: String,
    pub commands: u32,
    /// Commands that exited non-zero.
    pub failed: u32,
    /// Working directories in first-seen order.
    pub cwds: Vec<String>,
}

#[cfg(test)]
mod tests;
