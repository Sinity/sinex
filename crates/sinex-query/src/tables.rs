//! Tables and their fields. Every table is one table of fields; the parser, the
//! compiler, the read-back and every surface read the same table, so they
//! cannot disagree. The SQL each field lowers to lives in `sinex-store::query`,
//! matched exhaustively on its [`FieldId`], so a field without SQL fails the
//! build.
use sinex_model::{ArchiveReason, Class, DbCheck, RecordState, TimeQuality};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldType {
    Id,
    Text,
    TextList,
    /// A path: `^` means "is or lies under", by whole components.
    Path,
    /// Recorded paths: equality or component-prefix matches any member.
    PathList,
    Integer,
    Number,
    Bool,
    Time,
    /// A closed set: a value outside it is refused, never answered empty.
    Enum(&'static [&'static str]),
    IdList,
    /// The payload object itself; compared through `payload.<path>`.
    Json,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Field {
    pub id: FieldId,
    pub name: &'static str,
    pub ty: FieldType,
    /// How the field reads in a sentence: "exit code", "when it happened".
    pub phrase: &'static str,
    duration: bool,
}

impl Field {
    const fn seconds(mut self) -> Self {
        self.duration = true;
        self
    }

    pub fn kind(&self) -> query_language::catalog::FieldKind {
        if self.duration {
            query_language::catalog::FieldKind::Duration
        } else {
            super::syntax::field_kind(self.ty)
        }
    }
}

const fn seconds(name: &'static str, phrase: &'static str) -> Field {
    f(name, FieldType::Number, phrase).seconds()
}

/// A field an alias promotes from the payload.
const fn f(name: &'static str, ty: FieldType, phrase: &'static str) -> Field {
    Field {
        id: FieldId::Promoted,
        duration: false,
        name,
        ty,
        phrase,
    }
}

const ORIGINS: &[&str] = &["material", "derived"];
const RUN_STATUS: &[&str] = &["running", "finished"];
/// Why a stated time looks implausible: later than Sinex read it, or the
/// Unix epoch itself, which a reader that found no time often writes. A label
/// only; the time is kept as stated.
const TIME_SUSPECT: &[&str] = &["future", "epoch zero"];
const DUPLICATE_STRATEGIES: &[&str] = &["identifier", "window", "fallback", "decision"];
const PAIR_STATES: &[&str] = &["undecided", "same", "distinct"];

/// Which declared field a field is. The store lowers fields by an exhaustive
/// match on it, so a field declared without SQL fails the build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldId {
    Event(EventField),
    Archive(ArchiveField),
    Material(MaterialField),
    Run(RunField),
    Source(SourceField),
    Gap(GapField),
    Operation(OperationField),
    Failure(FailureField),
    /// A payload field an alias promotes; the alias owns its SQL.
    Promoted,
}

/// One table's own fields, each declared once: the identity enum and the
/// table's field list, after the fields it inherits.
macro_rules! table {
    ($array:ident, $enum:ident, $id:ident, [$($inherited:expr,)*] {
        $($variant:ident = ($name:expr, $ty:expr, $phrase:expr $(, $unit:ident)?),)*
    }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum $enum {
            $($variant,)*
        }
        const $array: &[Field] = &[
            $($inherited,)*
            $(Field { id: FieldId::$id($enum::$variant), name: $name, ty: $ty, phrase: $phrase, duration: false }$(.$unit())?,)*
        ];
    };
}

/// The fields every event table has, handed to `$then` as its own fields.
macro_rules! event_fields {
    ($then:ident!($($args:tt)*)) => {
        $then!($($args)* {
            Id = ("id", FieldType::Id, "event ID"),
            RecallClass = ("recall_class", FieldType::Text, "role in recall"),
            EventType = ("event_type", FieldType::Text, "event type"),
            KindVersion = ("kind_version", FieldType::Integer, "kind version"),
            Validation = ("validation", FieldType::Enum(sinex_model::Validation::VALUES), "validation"),
            Source = ("source", FieldType::Text, "source"),
            Host = ("host", FieldType::Text, "host"),
            When = ("when", FieldType::Time, "time it happened"),
            TimeQuality = ("time_quality", FieldType::Enum(TimeQuality::VALUES), "time quality"),
            TimeSuspect = ("time_suspect", FieldType::Enum(TIME_SUSPECT), "why its time looks wrong"),
            Seen = ("seen", FieldType::Time, "time Sinex read it"),
            Written = ("written", FieldType::Time, "time it was written"),
            Origin = ("origin", FieldType::Enum(ORIGINS), "origin"),
            Material = ("material", FieldType::Id, "material"),
            Offset = ("offset", FieldType::Integer, "byte offset"),
            Output = ("output", FieldType::Integer, "output number"),
            Parents = ("parents", FieldType::IdList, "parent events"),
            Producer = ("producer", FieldType::Text, "producer"),
            ProducerVersion = ("producer_version", FieldType::Text, "producer version"),
            Run = ("run", FieldType::Id, "run"),
            Text = ("text", FieldType::Text, "text"),
            Key = ("key", FieldType::Text, "equivalence key"),
            Class = ("class", FieldType::Enum(Class::VALUES), "privacy class"),
            State = ("state", FieldType::Enum(RecordState::VALUES), "record state"),
            CommitSeq = ("commit_seq", FieldType::Integer, "commit position"),
            Payload = ("payload", FieldType::Json, "payload"),
        });
    };
}

/// The archive's rows are events: the event fields, then its own.
macro_rules! archive_table {
    ({ $($variant:ident = ($name:expr, $ty:expr, $phrase:expr),)* }) => {
        table!(ARCHIVE, ArchiveField, Archive, [
            $(Field { id: FieldId::Event(EventField::$variant), name: $name, ty: $ty, phrase: $phrase, duration: false },)*
        ] {
            Archived = ("archived", FieldType::Time, "time it left the live set"),
            Reason = ("reason", FieldType::Enum(ArchiveReason::VALUES), "archive reason"),
            Operation = ("operation", FieldType::Id, "operation"),
            ReplacedBy = ("replaced_by", FieldType::Id, "replacing event"),
            ArchivedSeq = ("archived_seq", FieldType::Integer, "commit position it left at"),
        });
    };
}

event_fields!(table!(EVENTS, EventField, Event, []));
event_fields!(archive_table!());
table!(MATERIALS, MaterialField, Material, [] {
    Id = ("id", FieldType::Id, "material ID"),
    Binding = ("binding", FieldType::Text, "binding"),
    Parser = ("parser", FieldType::Text, "parser"),
    ParserVersion = ("parser_version", FieldType::Integer, "parser version"),
    Hash = ("hash", FieldType::Text, "content hash"),
    Size = ("size", FieldType::Integer, "size in bytes"),
    Stored = ("stored", FieldType::Time, "time it was stored"),
    OriginPath = ("origin_path", FieldType::Path, "path it was read from"),
    Host = ("host", FieldType::Text, "host"),
    Part = ("part", FieldType::Integer, "part number"),
    PreviousPart = ("previous_part", FieldType::Id, "previous part"),
    Events = ("events", FieldType::Integer, "live events"),
    First = ("first", FieldType::Time, "earliest event time"),
    Last = ("last", FieldType::Time, "latest event time"),
});
table!(RUNS, RunField, Run, [] {
    Id = ("id", FieldType::Id, "run ID"),
    Producer = ("producer", FieldType::Text, "producer"),
    ProducerVersion = ("producer_version", FieldType::Text, "producer version"),
    Host = ("host", FieldType::Text, "host"),
    Started = ("started", FieldType::Time, "start"),
    Ended = ("ended", FieldType::Time, "end"),
    Status = ("status", FieldType::Enum(RUN_STATUS), "status"),
    Events = ("events", FieldType::Integer, "events emitted"),
    Failed = ("failed", FieldType::Integer, "records that failed"),
});
table!(SOURCES, SourceField, Source, [] {
    State = ("state", FieldType::Enum(sinex_model::SourceState::VALUES), "input state"),
    StateSince = ("state_since", FieldType::Time, "time a deadline passed or the current missing read was reported"),
    Reason = ("reason", FieldType::Text, "reason for the input state"),
    LastError = ("last_error", FieldType::Text, "the current missing input's error"),
    WaitingBytes = ("waiting_bytes", FieldType::Integer, "existing bytes of found inputs waiting for acceptance"),
    Exclusion = ("exclusion", FieldType::Text, "configured exclusion reason"),
    Gaps = ("gaps", FieldType::Integer, "recorded capture gaps"),
    Drift = ("drift", FieldType::Json, "recorded payload schema changes"),
    RecordFailures = ("record_failures", FieldType::Integer, "records that failed to parse"),
    Binding = ("binding", FieldType::Text, "binding"),
    Source = ("source", FieldType::Text, "source"),
    Shapes = ("shapes", FieldType::Text, "input shapes of its declarations; empty when written only on request"),
    Version = ("version", FieldType::Integer, "version"),
    EventTypes = ("event_types", FieldType::Text, "event types"),
    Purpose = ("purpose", FieldType::Text, "purpose"),
    Expectation = ("expectation", FieldType::Enum(sinex_model::source::Expectation::NAMES), "when it should have something"),
    SilentAfter = ("silent_after", FieldType::Integer, "seconds without a record after which a continuous source is suspicious", seconds),
    Every = ("every", FieldType::Integer, "seconds without a read after which a scheduled source is suspicious", seconds),
    ExpiresAfter = ("expires_after", FieldType::Integer, "seconds the provider keeps its own records", seconds),
    ExpiryMargin = ("expiry_margin", FieldType::Integer, "seconds until provider expiry catches up with the last capture", seconds),
    LastCapturedHour = ("last_captured_hour", FieldType::Time, "newest UTC hour with recorded activity in the coverage model"),
    ExportAge = ("export_age", FieldType::Integer, "seconds since the latest export reading", seconds),
    Events = ("events", FieldType::Integer, "live events"),
    First = ("first", FieldType::Time, "oldest event time of any reading"),
    LastEvent = ("last_event", FieldType::Time, "newest event time of any reading"),
    LastSeen = ("last_seen", FieldType::Time, "time the newest reading was read"),
    Failed24h = ("failed_24h", FieldType::Integer, "failures in the last 24 hours"),
});
table!(GAPS, GapField, Gap, [] {
    Source = ("source", FieldType::Text, "source"),
    Stream = ("stream", FieldType::Text, "affected stream reported by the capture"),
    Run = ("run", FieldType::Id, "run that admitted the gap"),
    Start = ("start", FieldType::Time, "recorded gap start, if known"),
    End = ("end", FieldType::Time, "recorded gap end, if known"),
    Reason = ("reason", FieldType::Text, "reason"),
});
table!(OPERATIONS, OperationField, Operation, [] {
    Id = ("id", FieldType::Id, "operation ID"),
    Kind = ("kind", FieldType::Text, "kind"),
    Actor = ("actor", FieldType::Text, "actor"),
    Scope = ("scope", FieldType::Text, "scope"),
    Started = ("started", FieldType::Time, "start"),
});
table!(FAILURES, FailureField, Failure, [] {
    Id = ("id", FieldType::Integer, "failure ID"),
    When = ("when", FieldType::Time, "time it failed"),
    Source = ("source", FieldType::Text, "source"),
    Material = ("material", FieldType::Id, "material"),
    Offset = ("offset", FieldType::Integer, "byte offset"),
    Reason = ("reason", FieldType::Text, "reason"),
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Table {
    Events,
    Archive,
    Materials,
    Runs,
    Sources,
    Operations,
    Failures,
    Gaps,
    Drift,
}

impl Table {
    pub const ALL: [Table; 9] = [
        Table::Events,
        Table::Archive,
        Table::Materials,
        Table::Runs,
        Table::Sources,
        Table::Operations,
        Table::Failures,
        Table::Gaps,
        Table::Drift,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Table::Events => "events",
            Table::Archive => "archive",
            Table::Materials => "materials",
            Table::Runs => "runs",
            Table::Sources => "sources",
            Table::Operations => "operations",
            Table::Failures => "failures",
            Table::Gaps => "gaps",
            Table::Drift => "drift",
        }
    }

    pub fn from_name(name: &str) -> Option<Table> {
        Table::ALL.into_iter().find(|u| u.name() == name)
    }

    /// What the table reads as in a sentence.
    pub fn phrase(self) -> &'static str {
        match self {
            Table::Events => "live events",
            Table::Archive => "archived readings",
            Table::Materials => "stored materials",
            Table::Runs => "runs",
            Table::Sources => "sources",
            Table::Operations => "operations",
            Table::Failures => "records that failed",
            Table::Gaps => "recorded capture gaps",
            Table::Drift => "events with parser-recorded unknown fields",
        }
    }

    pub fn fields(self) -> &'static [Field] {
        match self {
            Table::Events | Table::Drift => EVENTS,
            Table::Gaps => GAPS,
            Table::Archive => ARCHIVE,
            Table::Materials => MATERIALS,
            Table::Runs => RUNS,
            Table::Sources => SOURCES,
            Table::Operations => OPERATIONS,
            Table::Failures => FAILURES,
        }
    }

    /// The time `since`, `until` and `in` apply to when no field is named.
    pub fn main_time(self) -> &'static str {
        match self {
            Table::Events | Table::Archive | Table::Drift | Table::Failures => "when",
            Table::Gaps => "start",
            Table::Materials => "stored",
            Table::Runs | Table::Operations => "started",
            Table::Sources => "last_event",
        }
    }

    /// Whether the query exposes general event fields, payloads and text.
    pub fn is_events(self) -> bool {
        matches!(self, Table::Events | Table::Archive | Table::Drift)
    }

    /// Each base row identifies one reading, even when the table exposes
    /// only a restricted view of it, as with capture gaps.
    pub fn has_event_identity(self) -> bool {
        self.is_events() || self == Table::Gaps
    }

    /// Fields shown when the query names none.
    pub fn default_fields(self) -> &'static [&'static str] {
        match self {
            Table::Gaps => &["source", "stream", "run", "start", "end", "reason"],
            Table::Events | Table::Drift => &[
                "id",
                "event_type",
                "kind_version",
                "validation",
                "source",
                "when",
                "payload",
            ],
            Table::Archive => &[
                "id",
                "event_type",
                "kind_version",
                "validation",
                "source",
                "when",
                "archived",
                "reason",
                "payload",
            ],
            Table::Materials => &["id", "binding", "parser", "size", "stored", "events"],
            Table::Runs => &[
                "id", "producer", "host", "started", "ended", "status", "events",
            ],
            Table::Sources => &[
                "binding",
                "state",
                "state_since",
                "expiry_margin",
                "export_age",
                "last_captured_hour",
                "reason",
                "last_error",
                "exclusion",
                "shapes",
                "expectation",
                "event_types",
                "events",
                "last_event",
                "last_seen",
                "failed_24h",
            ],
            Table::Operations => &["id", "kind", "actor", "scope", "started"],
            Table::Failures => &["id", "when", "source", "material", "offset", "reason"],
        }
    }

    pub fn field(self, name: &str) -> Option<&'static Field> {
        self.fields().iter().find(|f| f.name == name)
    }
}

/// A table alias: `events` with fixed kinds and a few promoted fields. Adding
/// one is a line here and its field SQL in the store; never a code path.
#[derive(Debug, PartialEq)]
pub struct Alias {
    pub name: &'static str,
    pub kinds: &'static [&'static str],
    pub phrase: &'static str,
    pub fields: &'static [Field],
    /// Whether rows have a span (`start`, `end`), for `during` and `containing`.
    pub spans: bool,
    /// A fixed condition beyond the kind, `(field, value)`, over a field's SQL
    /// in the store, listed in `fields` or not: `now` is `intervals` whose
    /// `open` is `true`.
    pub only: Option<(&'static str, &'static str)>,
    /// A fusion family's fused kind: the alias leaves out every row a live
    /// record of that kind names as a parent, so each occurrence is one row.
    pub fused: Option<&'static str>,
    /// Which rows of a listed kind the alias keeps; kinds not named here
    /// keep every row.
    pub kind_rows: &'static [KindRows],
}

/// Conditions over top-level payload fields that every kept row of `kind`
/// meets.
#[derive(Debug, PartialEq, Eq)]
pub struct KindRows {
    pub kind: &'static str,
    /// Fields that must hold exactly this text.
    pub equal: &'static [(&'static str, &'static str)],
    /// Fields that must be present and not null.
    pub present: &'static [&'static str],
    /// Fields whose text, when present, must be none of these values.
    pub not_in: &'static [(&'static str, &'static [&'static str])],
}

pub const ALIASES: &[Alias] = &[
    Alias {
        name: "telemetry",
        kinds: &["sinex.telemetry"],
        phrase: "samples of Sinex's own state",
        fields: &[
            f("component", FieldType::Text, "component"),
            f("name", FieldType::Text, "component name"),
            f("keys_computed", FieldType::Number, "keys computed"),
            f("inputs_read", FieldType::Number, "inputs read"),
            f("outputs_written", FieldType::Number, "committed outputs"),
            f("read_s", FieldType::Number, "seconds reading"),
            f("compute_s", FieldType::Number, "seconds computing"),
            f("write_s", FieldType::Number, "seconds writing"),
        ],
        spans: false,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "commands",
        kinds: &[
            "command.fused",
            "command.reported",
            "command.executed",
            "command.imported",
        ],
        phrase: "commands, each once however many shells saw it",
        fields: &[
            f("command", FieldType::Text, "command"),
            f("cwd", FieldType::Path, "working directory"),
            f("exit_code", FieldType::Integer, "exit code"),
            seconds("duration", "duration in seconds"),
            f("start", FieldType::Time, "start"),
            f("end", FieldType::Time, "end"),
            f("session", FieldType::Text, "shell session"),
            f("observed_by", FieldType::Text, "observing sources"),
        ],
        spans: true,
        only: None,
        fused: Some("command.fused"),
        kind_rows: &[],
    },
    Alias {
        name: "duplicates",
        kinds: &["fusion.considered_pair"],
        phrase: "pairs a fusion family had to choose about, and their duplicate decisions",
        fields: &[
            f("family", FieldType::Text, "fusion family"),
            f("left", FieldType::Text, "first record"),
            f("right", FieldType::Text, "second record"),
            f("left_source", FieldType::Text, "first record's source"),
            f("right_source", FieldType::Text, "second record's source"),
            f(
                "strategy",
                FieldType::Enum(DUPLICATE_STRATEGIES),
                "matching strategy",
            ),
            f("candidates", FieldType::Integer, "candidates chosen among"),
            seconds("distance", "time distance in seconds"),
            f("chosen", FieldType::Bool, "joined in a fused record"),
            f(
                "decision",
                FieldType::Enum(PAIR_STATES),
                "duplicate decision",
            ),
            f("decided_by", FieldType::Text, "decision author"),
        ],
        spans: false,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "shell-sessions",
        kinds: &["shell.session"],
        phrase: "recorded shell command groups",
        fields: &[
            f("host", FieldType::Text, "host"),
            f(
                "session",
                FieldType::Text,
                "captured terminal session identity",
            ),
            f("start", FieldType::Time, "first recorded command start"),
            f(
                "observed_until",
                FieldType::Time,
                "latest recorded command extent",
            ),
            seconds("duration", "observed extent in seconds"),
            f("day", FieldType::Text, "logical day"),
            f("commands", FieldType::Integer, "member commands"),
            f("failed", FieldType::Integer, "failed member commands"),
            f("cwds", FieldType::PathList, "member working directories"),
        ],
        spans: true,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "intervals",
        kinds: &["state.interval"],
        phrase: "state intervals",
        fields: &[
            f("start", FieldType::Time, "start"),
            f("end", FieldType::Time, "end"),
            seconds("duration", "duration in seconds"),
            f("state", FieldType::Text, "state"),
            f("subject", FieldType::Text, "subject"),
            f("open", FieldType::Bool, "still open"),
        ],
        spans: true,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "now",
        kinds: &["state.interval"],
        phrase: "intervals still open",
        fields: &[
            f("start", FieldType::Time, "start"),
            f("end", FieldType::Time, "end"),
            seconds("duration", "duration in seconds"),
            f("state", FieldType::Text, "state"),
            f("subject", FieldType::Text, "subject"),
            f("open", FieldType::Bool, "still open"),
        ],
        spans: true,
        only: Some(("open", "true")),
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "figures",
        kinds: &["metric.figure"],
        phrase: "metric figures per hour and per day",
        fields: &[
            f("metric", FieldType::Text, "metric"),
            f("grain", FieldType::Enum(&["hour", "day"]), "grain"),
            f("day", FieldType::Text, "logical day"),
            f("dimension", FieldType::Text, "breakdown field"),
            f("dimension_value", FieldType::Text, "breakdown value"),
            f("value", FieldType::Number, "value"),
            f("numerator", FieldType::Number, "numerator"),
            f("denominator", FieldType::Number, "denominator"),
            f("rows", FieldType::Integer, "events counted"),
            f("start", FieldType::Time, "period start"),
            f("end", FieldType::Time, "period end"),
        ],
        spans: true,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "focus",
        kinds: &["state.interval", "window.span"],
        phrase: "window focus as each source recorded it",
        fields: &[
            f("app", FieldType::Text, "application"),
            f("title", FieldType::Text, "window title"),
            f("start", FieldType::Time, "start"),
            f("end", FieldType::Time, "end"),
            seconds("duration", "duration in seconds"),
        ],
        spans: true,
        only: None,
        fused: None,
        kind_rows: &[KindRows {
            kind: "state.interval",
            equal: &[("state_kind", "desktop.focus")],
            present: &[],
            not_in: &[],
        }],
    },
    Alias {
        name: "visits",
        kinds: &["browser.visit", "browser.history_entry", "link.followed"],
        phrase: "page visits as each source recorded them",
        fields: &[
            f("url", FieldType::Text, "address"),
            f("title", FieldType::Text, "page title"),
        ],
        spans: false,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "plays",
        kinds: &["music.played", "player.changed"],
        phrase: "tracks played as each source recorded them",
        fields: &[
            f("title", FieldType::Text, "track title"),
            f("artist", FieldType::Text, "artist"),
            f("album", FieldType::Text, "album"),
            f("player", FieldType::Text, "player"),
            f("start", FieldType::Time, "start"),
            f("end", FieldType::Time, "end"),
            seconds("duration", "duration in seconds"),
        ],
        spans: true,
        only: None,
        fused: None,
        // A player's report of a track starting or playing.
        kind_rows: &[KindRows {
            kind: "player.changed",
            equal: &[],
            present: &["title"],
            not_in: &[("status", &["Paused", "Stopped"])],
        }],
    },
    Alias {
        name: "items",
        kinds: &["library.item"],
        phrase: "library items",
        fields: &[
            f("item", FieldType::Text, "item"),
            f("label", FieldType::Text, "label"),
            f(
                "revision",
                FieldType::Text,
                "content hash naming the revision",
            ),
            f("content", FieldType::Text, "content hash"),
            f("media_type", FieldType::Text, "media type"),
        ],
        spans: false,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "media",
        kinds: &["library.copy"],
        phrase: "files seen in library folders",
        fields: &[
            f("path", FieldType::Path, "path"),
            f("media_type", FieldType::Text, "media type"),
            f("size", FieldType::Integer, "size in bytes"),
            f("width", FieldType::Integer, "width"),
            f("height", FieldType::Integer, "height"),
            seconds("duration", "duration in seconds"),
            f("content", FieldType::Text, "content hash"),
            f("stored", FieldType::Bool, "bytes stored"),
        ],
        spans: false,
        only: None,
        fused: None,
        kind_rows: &[],
    },
    Alias {
        name: "curation",
        kinds: &["library.curation"],
        phrase: "library curation records",
        fields: &[
            f("item", FieldType::Text, "target item"),
            f(
                "kind",
                FieldType::Enum(&[
                    "tag",
                    "property",
                    "note",
                    "rating",
                    "comparison",
                    "entry",
                    "collection",
                    "scale",
                    "property_definition",
                    "tag_definition",
                    "tag_relation",
                    "dismissal",
                    "withdrawal",
                ]),
                "kind",
            ),
            // `key` and `origin` are core event fields (the equivalence key,
            // material or derived), so the record's own are named apart.
            f(
                "name",
                FieldType::Text,
                "tag, property, scale or collection",
            ),
            f("value", FieldType::Text, "value"),
            f(
                "value_origin",
                FieldType::Enum(&["authored", "imported", "proposed"]),
                "authored, imported or proposed",
            ),
            f("author", FieldType::Text, "author"),
            f("request", FieldType::Text, "request"),
        ],
        spans: false,
        only: None,
        fused: None,
        kind_rows: &[],
    },
];

impl Alias {
    pub fn from_name(name: &str) -> Option<&'static Alias> {
        ALIASES.iter().find(|a| a.name == name)
    }

    pub fn field(&self, name: &str) -> Option<&'static Field> {
        self.fields.iter().find(|f| f.name == name)
    }
}

/// Words that start a command rather than a query: a query beginning with one
/// is that command, never a search for the word.
pub const COMMAND_WORDS: &[&str] = &[
    "recall",
    "panel",
    "compute",
    "brief",
    "context",
    "related",
    "follow",
    "trace",
    "descendants",
    "parents",
    "walk",
    "duplicates",
];
