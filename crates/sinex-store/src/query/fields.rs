//! The SQL each field of each table lowers to, matched on the field
//! identities `sinex_query::tables` declares.
//!
//! Templates name the table's table alias `{t}` and, for the archive, the
//! archive row `{a}`; the compiler substitutes a distinct alias per nesting
//! level, so an inner query of a time join never shadows the outer one.
use sinex_query::{
    ArchiveField, EventField, FailureField, FieldId, GapField, MaterialField, OperationField,
    RunField, SourceField, Table,
};

/// Text that can quote input which never became a reading, or a caller's
/// query. Nothing classified it, so it reads as guarded. Filters and sorts use
/// the same expression and cannot probe it either.
macro_rules! unclassed {
    ($column:literal, $withheld:literal) => {
        concat!(
            "(CASE WHEN core.class_visible('guarded') THEN ",
            $column,
            " WHEN ",
            $column,
            " IS NOT NULL THEN '",
            $withheld,
            "; the guarded grant shows the text' END)"
        )
    };
}

/// The `FROM` clause of a table, with `{t}` (and `{a}`) for its aliases.
pub(crate) fn from(table: Table, current_health: bool) -> &'static str {
    match table {
        Table::Events | Table::Drift | Table::Gaps => "core.visible_events {t}",
        Table::Archive => {
            "core.visible_events {t} JOIN audit.archive_changes {a} ON {a}.event_id = {t}.id"
        }
        Table::Materials => {
            "raw.materials {t} LEFT JOIN raw.inputs {t}_i ON {t}_i.id = {t}.input_id \
             LEFT JOIN raw.revisions {t}_v ON {t}_v.id = {t}.revision_id"
        }
        Table::Runs => "core.runs {t} LEFT JOIN core.manifests {t}_m ON {t}_m.id = {t}.manifest_id",
        Table::Sources if current_health => super::source_views::CURRENT.as_str(),
        Table::Sources => super::source_views::HISTORICAL,
        Table::Operations => "core.operations {t}",
        Table::Failures => {
            "raw.failures {t} LEFT JOIN raw.materials {t}_m ON {t}_m.id = {t}.material_id \
             LEFT JOIN raw.inputs {t}_i ON {t}_i.id = {t}_m.input_id"
        }
    }
}

/// A row's own tie-breaking key, so equal sort values never split differently
/// between pages.
pub(crate) fn tiebreak(table: Table) -> &'static str {
    match table {
        Table::Sources => "{t}.name",
        _ => "{t}.id",
    }
}

// A stored bound must carry its own zone. Relative times and invalid old
// payloads cannot turn the reader's wall clock into capture evidence.
fn gap_bound(key: &str) -> String {
    let bound = format!("{{t}}.payload->>'{key}'");
    format!(
        "(CASE WHEN ({bound}) ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}T[0-9:]{{8}}([.][0-9]+)?(Z|[+-][0-9]{{2}}:[0-9]{{2}})$'
          AND pg_input_is_valid({bound}, 'timestamptz') THEN ({bound})::timestamptz END)"
    )
}

// Use the visible payload for promotions so withheld priorities stay private.
static RECALL_CLASS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let literal = |text: &str| format!("'{}'", text.replace('\'', "''"));
    let mut sql = String::from("(CASE ");
    let mut groups = std::collections::BTreeMap::<_, Vec<_>>::new();
    for kind in sinex_model::event_types::ALL {
        let name = literal(kind.event_type);
        for rule in kind.incidents {
            let values = rule
                .values
                .iter()
                .map(|value| literal(value))
                .collect::<Vec<_>>()
                .join(",");
            let field = literal(rule.field);
            sql.push_str(&format!("WHEN {{t}}.event_type = {name} AND {{t}}.payload->>{field} IN ({values}) THEN 'incident' "));
        }
        groups
            .entry(sinex_model::DbCheck::as_db(&kind.recall_class))
            .or_default()
            .push(name);
    }
    for (class, kinds) in groups {
        sql.push_str(&format!(
            "WHEN {{t}}.event_type IN ({}) THEN '{class}' ",
            kinds.join(",")
        ));
    }
    sql.push_str("ELSE (SELECT k.recall_class FROM registry.event_types k WHERE k.name={t}.event_type AND k.version={t}.kind_version) END)");
    sql
});

pub(super) fn recall_class(kind: &str, version: &str, payload: &str) -> String {
    RECALL_CLASS
        .replace("{t}.event_type", kind)
        .replace("{t}.kind_version", version)
        .replace("{t}.payload", payload)
}

/// The SQL of a declared field. The match is exhaustive, so a field the model
/// declares without SQL here fails the build; a payload field an alias
/// promotes has its SQL in [`alias_field`].
pub(crate) fn field(id: FieldId) -> Option<String> {
    let event = |field: EventField| -> &'static str {
        match field {
            EventField::Id => "{t}.id",
            EventField::RecallClass => &RECALL_CLASS,
            EventField::EventType => "{t}.event_type",
            EventField::KindVersion => "{t}.kind_version",
            EventField::Validation => "{t}.validation",
            EventField::Source => "{t}.source",
            EventField::Host => "(SELECT r.host FROM core.runs r WHERE r.id = {t}.run_id)",
            EventField::When => "{t}.ts_orig",
            EventField::TimeQuality => "{t}.ts_quality",
            EventField::TimeSuspect => {
                "(CASE WHEN {t}.ts_orig > {t}.ts_coided + interval '5 minutes' THEN 'future' \
                  WHEN {t}.ts_orig = 'epoch'::timestamptz THEN 'epoch zero' END)"
            }
            EventField::Seen => "{t}.ts_coided",
            EventField::Written => "{t}.ts_persisted",
            EventField::Origin => {
                "(CASE WHEN {t}.material_id IS NULL THEN 'derived' ELSE 'material' END)"
            }
            EventField::Material => "{t}.material_id",
            EventField::Offset => "{t}.record_offset",
            EventField::Output => "{t}.output_index::bigint",
            EventField::Parents => {
                "(CASE WHEN {t}.material_id IS NULL THEN core.event_parent_ids({t}.id) END)"
            }
            EventField::Producer => "(SELECT r.name FROM core.runs r WHERE r.id = {t}.run_id)",
            EventField::ProducerVersion => {
                "(SELECT m.version FROM core.runs r JOIN core.manifests m ON m.id = r.manifest_id \
                  WHERE r.id = {t}.run_id)"
            }
            EventField::Run => "{t}.run_id",
            EventField::Text => {
                "(SELECT string_agg(s.text, ' ' ORDER BY s.part) FROM core.visible_search_text s WHERE s.event_id = {t}.id)"
            }
            EventField::Key => "{t}.equivalence_key",
            EventField::Class => "{t}.class",
            EventField::State => "{t}.record_state",
            EventField::CommitSeq => "{t}.commit_seq",
            EventField::Payload => "{t}.payload",
        }
    };
    let sql: &str = match id {
        FieldId::Event(field) => event(field),
        FieldId::Archive(field) => match field {
            ArchiveField::Archived => "{a}.recorded_at",
            ArchiveField::Reason => "{a}.reason",
            ArchiveField::Operation => "{a}.operation_id",
            ArchiveField::ReplacedBy => "{a}.replaced_by",
            ArchiveField::ArchivedSeq => "{a}.commit_seq",
        },
        FieldId::Gap(field) => match field {
            GapField::Source => "{t}.source",
            GapField::Stream => "{t}.payload->>'stream'",
            GapField::Run => "{t}.run_id",
            GapField::Start => return Some(gap_bound("start")),
            GapField::End => return Some(gap_bound("end")),
            GapField::Reason => "{t}.payload->>'reason'",
        },
        FieldId::Material(field) => match field {
            MaterialField::Id => "{t}.id",
            MaterialField::Binding => "{t}_i.binding",
            MaterialField::Parser => "{t}.parser",
            MaterialField::ParserVersion => "{t}.parser_version::bigint",
            MaterialField::Hash => "{t}.blob",
            MaterialField::Size => "{t}.length",
            MaterialField::Stored => "{t}_v.started_at",
            MaterialField::OriginPath => "{t}_i.locator",
            MaterialField::Host => "{t}_i.host",
            MaterialField::Part => "{t}.part_index::bigint",
            MaterialField::PreviousPart => "{t}.previous_part_id",
            MaterialField::Events => {
                "(SELECT count(*) FROM core.visible_events me WHERE me.material_id = {t}.id \
              AND NOT EXISTS (SELECT 1 FROM audit.archived ma WHERE ma.event_id = me.id))"
            }
            MaterialField::First => {
                "(SELECT min(me.ts_orig) FROM core.visible_events me WHERE me.material_id = {t}.id \
              AND NOT EXISTS (SELECT 1 FROM audit.archived ma WHERE ma.event_id = me.id))"
            }
            MaterialField::Last => {
                "(SELECT max(me.ts_orig) FROM core.visible_events me WHERE me.material_id = {t}.id \
              AND NOT EXISTS (SELECT 1 FROM audit.archived ma WHERE ma.event_id = me.id))"
            }
        },
        FieldId::Run(field) => match field {
            RunField::Id => "{t}.id",
            RunField::Producer => "{t}.name",
            RunField::ProducerVersion => "{t}_m.version",
            RunField::Host => "{t}.host",
            RunField::Started => "{t}.started_at",
            RunField::Ended => "{t}.ended_at",
            RunField::Status => {
                "(CASE WHEN {t}.ended_at IS NULL THEN 'running' ELSE 'finished' END)"
            }
            RunField::Events => "{t}.events",
            RunField::Failed => "(SELECT count(*) FROM raw.failures rf WHERE rf.run_id = {t}.id)",
        },
        FieldId::Operation(field) => match field {
            OperationField::Id => "{t}.id",
            OperationField::Kind => "{t}.kind",
            OperationField::Actor => "{t}.actor",
            OperationField::Scope => unclassed!("{t}.scope::text", "withheld"),
            OperationField::Started => "{t}.at",
        },
        FieldId::Failure(field) => match field {
            FailureField::Id => "{t}.id",
            FailureField::When => "{t}.failed_at",
            FailureField::Source => {
                "coalesce((SELECT b.source FROM raw.bindings b WHERE b.binding={t}_i.binding), \
                  (SELECT f.source_name FROM core.ingress_frames f \
                   WHERE f.material_id={t}.material_id ORDER BY f.number LIMIT 1))"
            }
            FailureField::Material => "{t}.material_id",
            FailureField::Offset => "{t}.record_offset",
            FailureField::Reason => unclassed!("{t}.reason", "unreadable record"),
        },
        FieldId::Source(field) => {
            return Some(match field {
                SourceField::State => "{t}.state".to_string(),
                SourceField::StateSince => "{t}.state_since".to_string(),
                SourceField::ExpiryMargin => "floor(extract(epoch FROM {t}.expires_at - {t}.evaluated_at))::bigint".to_string(),
                SourceField::LastCapturedHour => "(CASE WHEN {t}.evaluated_at IS NOT NULL THEN (SELECT max(h.hour) FROM core.visible_coverage_hours h WHERE h.source = {t}.name) END)".to_string(),
                SourceField::ExportAge => "(CASE WHEN {t}.expectation = 'export' THEN floor(extract(epoch FROM {t}.evaluated_at - {t}.last_seen))::bigint END)".to_string(),
                SourceField::Reason => "{t}.reason".to_string(),
                SourceField::LastError => "{t}.last_error".to_string(),
                SourceField::WaitingBytes => "{t}.waiting_bytes".to_string(),
                SourceField::Exclusion => "{t}.exclusion".to_string(),
                SourceField::Gaps => super::source_views::gaps(),
                SourceField::Drift => super::source_views::drift(),
                SourceField::RecordFailures => super::source_views::record_failures(),
                SourceField::Binding | SourceField::Source => "{t}.name".to_string(),
                SourceField::Shapes => "array_to_string({t}.shapes, ',')".to_string(),
                SourceField::Expectation => "{t}.expectation".to_string(),
                SourceField::SilentAfter => {
                    "extract(epoch FROM {t}.silent_after)::bigint".to_string()
                }
                SourceField::Every => "extract(epoch FROM {t}.every)::bigint".to_string(),
                SourceField::ExpiresAfter => {
                    "extract(epoch FROM {t}.expires_after)::bigint".to_string()
                }
                SourceField::Version => "{t}.version::bigint".to_string(),
                SourceField::EventTypes => "array_to_string({t}.event_types, ',')".to_string(),
                SourceField::Purpose => "{t}.purpose".to_string(),
                SourceField::Events => "{t}.events".to_string(),
                SourceField::First => "{t}.first_event".to_string(),
                SourceField::LastEvent => "{t}.last_event".to_string(),
                SourceField::LastSeen => "{t}.last_seen".to_string(),
                SourceField::Failed24h => format!(
                    "(CASE WHEN {{t}}.evaluated_at IS NOT NULL THEN (SELECT count(*) FROM raw.failures sf \
                      WHERE {} AND sf.failed_at > {{t}}.evaluated_at - interval '24 hours') END)",
                    super::source_views::FAILURE_OF_SOURCE.replace("{f}", "sf")
                )
                    .to_string(),
            });
        }
        FieldId::Promoted => return None,
    };
    Some(sql.to_string())
}

/// A payload value read as text, a number or a time, `None` when it is absent
/// or of another type (three-valued: unknown, never coerced).
fn payload_text(path: &str) -> String {
    format!("({{t}}.payload #>> '{{{path}}}')")
}

fn payload_number(path: &str) -> String {
    format!(
        "(CASE WHEN jsonb_typeof({{t}}.payload #> '{{{path}}}') = 'number' THEN ({{t}}.payload #>> '{{{path}}}')::numeric END)"
    )
}

fn payload_time(path: &str) -> String {
    format!("core.payload_time({{t}}.payload #>> '{{{path}}}')")
}

fn payload_bool(path: &str) -> String {
    format!(
        "(CASE WHEN jsonb_typeof({{t}}.payload #> '{{{path}}}') = 'boolean' THEN ({{t}}.payload #>> '{{{path}}}')::boolean END)"
    )
}

/// A promoted field of an alias.
pub(crate) fn alias_field(alias: &str, name: &str) -> Option<String> {
    Some(match (alias, name) {
        ("telemetry", "component" | "name") => payload_text(name),
        ("telemetry", measure) => {
            let field = sinex_query::Alias::from_name(alias)?.field(measure)?;
            payload_number(&format!("measures,{}", field.name))
        }
        ("shell-sessions", "host" | "session" | "day") => payload_text(name),
        ("shell-sessions", "commands" | "failed") => payload_number(name),
        ("shell-sessions", "start") => payload_time("started_at"),
        ("shell-sessions", "observed_until") => payload_time("ended_at"),
        ("shell-sessions", "duration") => format!(
            "extract(epoch from ({} - {}))", payload_time("ended_at"), payload_time("started_at")
        ),
        ("shell-sessions", "cwds") => "(CASE WHEN jsonb_typeof({t}.payload -> 'cwds') = 'array' THEN ARRAY(SELECT jsonb_array_elements_text({t}.payload -> 'cwds')) END)".to_string(),
        ("commands", "command") => payload_text("command"),
        ("commands", "cwd") => payload_text("cwd"),
        ("commands", "exit_code") => payload_number("exit_code"),
        ("commands", "duration") => format!("({} / 1e9)", payload_number("duration_ns")),
        ("commands", "start") => payload_time("started_at"),
        // A command without a recorded duration (a history file, or a shell
        // that did not report one) is placed at its start instant; an unknown
        // end must not read as a command still running.
        ("commands", "end") => format!(
            "coalesce({start} + make_interval(secs => {} / 1e9), {start})",
            payload_number("duration_ns"),
            start = payload_time("started_at"),
        ),
        ("commands", "session") => payload_text("session"),
        // A fused command was observed by its members' sources; a command
        // record no fused command joins, by its own source.
        ("commands", "observed_by") => {
            "coalesce((SELECT string_agg(m ->> 'source', ',' ORDER BY n) FROM jsonb_array_elements(\
              CASE WHEN jsonb_typeof({t}.payload -> 'members') = 'array' THEN {t}.payload -> 'members' END) WITH ORDINALITY AS x(m, n)), {t}.source)"
                .to_string()
        }
        ("duplicates", "family" | "left" | "right" | "left_source" | "right_source" | "strategy" | "decided_by") => {
            payload_text(name)
        }
        ("duplicates", "candidates") => payload_number(name),
        ("duplicates", "distance") => format!("({} / 1e9)", payload_number("distance_ns")),
        ("duplicates", "chosen") => payload_bool(name),
        ("duplicates", "decision") => payload_text("state"),
        ("focus", "app") => format!("coalesce({}, {})", payload_text("attributes,class"), payload_text("app")),
        ("focus", "title") => format!("coalesce({}, {})", payload_text("attributes,title"), payload_text("title")),
        ("visits", "url") => format!("coalesce({}, {})", payload_text("url"), payload_text("to_url")),
        ("visits", "title") => format!("coalesce({}, {})", payload_text("title"), payload_text("to_title")),
        ("plays", "title") => format!(
            "coalesce({}, {}, {})",
            payload_text("track_name"),
            payload_text("episode_name"),
            payload_text("title")
        ),
        ("plays", "artist") => format!(
            "coalesce({}, {}, {})",
            payload_text("artist_name"),
            payload_text("show_name"),
            payload_text("artists,0")
        ),
        ("plays", "album") => format!("coalesce({}, {})", payload_text("album_name"), payload_text("album")),
        ("plays", "player") => payload_text("player"),
        ("plays", "start") => "{t}.ts_orig".to_string(),
        // A streaming export records its play's end. A player's report
        // lasts until the same player's next report, at most its track's
        // length; the last report of unknown length is ongoing. The end is
        // the one `core.live_intervals` keeps, as of the read position.
        ("plays", "end") => format!("coalesce({}, {REPORT_END})", payload_time("ended_at")),
        ("focus", "start") => payload_time("started_at"),
        ("focus", "end") => payload_time("ended_at"),
        ("focus" | "plays", "duration") => format!(
            "extract(epoch from ({} - {}))",
            alias_field(alias, "end")?,
            alias_field(alias, "start")?
        ),
        ("items", "item" | "label" | "revision" | "content" | "media_type") => payload_text(name),
        ("media", "path" | "media_type" | "content") => payload_text(name),
        ("media", "size" | "width" | "height") => payload_number(name),
        ("media", "duration") => format!("({} / 1e3)", payload_number("duration_ms")),
        ("media", "stored") => payload_bool(name),
        ("curation", "item") => payload_text("target,item"),
        ("curation", "name") => payload_text("key"),
        ("curation", "value_origin") => payload_text("origin"),
        ("curation", "kind" | "value" | "author" | "request") => payload_text(name),
        ("figures", "metric" | "grain" | "day" | "dimension" | "dimension_value") => {
            payload_text(name)
        }
        ("figures", "value" | "numerator" | "denominator" | "rows") => payload_number(name),
        ("figures", "start") => payload_time("period_start"),
        ("figures", "end") => payload_time("period_end"),
        ("intervals" | "now", "start") => payload_time("started_at"),
        ("intervals" | "now", "end") => payload_time("ended_at"),
        ("intervals" | "now", "duration") => format!(
            "extract(epoch from ({} - {}))",
            payload_time("ended_at"),
            payload_time("started_at")
        ),
        ("intervals" | "now", "state") => payload_text("state_kind"),
        ("intervals" | "now", "subject") => payload_text("label"),
        ("intervals" | "now", "open") => {
            "(coalesce(jsonb_typeof({t}.payload -> 'ended_at'), 'null') = 'null' AND coalesce(jsonb_typeof({t}.payload -> 'fenced_at'), 'null') = 'null')".to_string()
        }
        _ => return None,
    })
}

/// Where a field's SQL needs the end of a report that lasts until the next
/// report; [`report_end`] gives it for the read position.
pub(crate) const REPORT_END: &str = "{report_end}";

/// The end of a row's report, null for other kinds or an ongoing report. At
/// the store's head it is the end `core.live_intervals` keeps; at an earlier
/// position it is computed from the reports live there (`{seq}`), by the
/// same rule: the first strictly later report with the same narrowing
/// value, capped by the recorded length.
pub(crate) fn report_end(at_head: bool) -> String {
    let kinds: Vec<_> = sinex_model::clock::INTERVAL_KINDS
        .iter()
        .filter(|kind| matches!(kind.end, sinex_model::clock::IntervalEnd::UntilNext(_)))
        .collect();
    if at_head {
        let types: Vec<String> = kinds
            .iter()
            .map(|k| format!("'{}'", k.event_type))
            .collect();
        return format!(
            "(CASE WHEN {{t}}.event_type IN ({}) THEN \
             (SELECT li.ended_at FROM core.live_intervals li WHERE li.event_id = {{t}}.id) END)",
            types.join(", ")
        );
    }
    let mut out = String::from("(CASE");
    for kind in kinds {
        let narrowing = kind
            .narrowed_by
            .expect("a report kind names what orders its reports");
        out.push_str(&format!(
            " WHEN {{t}}.event_type = '{kind}' THEN least(\
               core.interval_end('{rule}', {{t}}.ts_orig, {{t}}.payload -> '{field}'), \
               (SELECT min(n.ts_orig) FROM core.events n WHERE n.event_type = '{kind}' \
                AND n.payload ->> '{narrowing}' = {{t}}.payload ->> '{narrowing}' \
                AND n.ts_orig > {{t}}.ts_orig AND n.commit_seq <= {{seq}} \
                AND NOT audit.is_archived_at(n.id, {{seq}})))",
            kind = kind.event_type,
            rule = kind.end.rule(),
            field = kind.end.field(),
        ));
    }
    out.push_str(" END)");
    out
}

/// The span of a row, for `during` and `containing`: `(start, end)`. An end
/// that is unknown is an open span. The boolean marks an included upper bound.
pub(crate) fn span(table: Table, alias: Option<&str>) -> Option<(String, String, bool)> {
    match (table, alias) {
        (Table::Events, Some(a @ ("intervals" | "now"))) => Some((
            alias_field(a,"start")?,
            "coalesce(core.payload_time({t}.payload ->> 'ended_at'), core.payload_time({t}.payload ->> 'fenced_at'))".into(),
            false,
        )),
        (Table::Events, Some(a)) => Some((
            alias_field(a, "start")?,
            alias_field(
                a,
                if a == "shell-sessions" {
                    "observed_until"
                } else {
                    "end"
                },
            )?,
            a == "shell-sessions",
        )),
        (Table::Runs, None) => Some(("{t}.started_at".into(), "{t}.ended_at".into(), false)),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
