use super::*;
use jiff::Timestamp;

fn ctx() -> Context {
    Context::new(
        "2026-09-14T10:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    )
}

fn q(text: &str) -> Plan {
    bind(text, &ctx()).unwrap_or_else(|e| panic!("{text}: {e:?}"))
}

fn parse_query(text: &str) -> Plan {
    template::parse(text, &ctx())
        .and_then(|template| crate::template::bind(&template, &ctx()))
        .unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn template_err(text: &str) -> QueryError {
    template::parse(text, &ctx())
        .and_then(|template| crate::template::bind(&template, &ctx()))
        .expect_err(text)
}

fn err(text: &str) -> QueryError {
    bind(text, &ctx()).expect_err(text)
}

fn ts(s: &str) -> Timestamp {
    s.parse().unwrap()
}

#[devkit::test]
fn bare_words_search_events() {
    let query = q("harbor tide");
    assert_eq!(
        query.source,
        Source::Table {
            table: Table::Events,
            alias: None
        }
    );
    assert!(query.ranked);
    let Some(Expr::And(terms)) = &query.filter else {
        panic!("two words are joined with and")
    };
    assert!(
        terms
            .iter()
            .any(|term| matches!(term, Expr::Words(w) if w.words == ["harbor"] && !w.phrase()))
    );
    assert!(
        terms
            .iter()
            .any(|term| matches!(term, Expr::Words(w) if w.words == ["tide"] && !w.phrase()))
    );
}

#[devkit::test]
fn quoted_phrases_and_prefixes() {
    let query = q(r#""cargo test" deploy*"#);
    let Some(Expr::And(terms)) = &query.filter else {
        panic!()
    };
    assert!(
        terms.iter().any(
            |term| matches!(term, Expr::Words(w) if w.phrase() && w.words == ["cargo", "test"])
        )
    );
    assert!(
        terms
            .iter()
            .any(|term| matches!(term, Expr::Words(w) if w.prefix() && w.words == ["deploy"]))
    );
}

#[devkit::test]
fn a_command_word_is_never_a_search() {
    let e = err("related sinex:ev/0190");
    assert_eq!(e.kind, QueryErrorKind::NotBuilt, "{e}");
    // Quoted, it is a search for the word.
    assert!(matches!(q(r#""related""#).filter, Some(Expr::Words(_))));
}

#[devkit::test]
fn a_misspelled_table_is_refused_with_a_suggestion() {
    // The correction travels as the error's runnable suggestion.
    let e = err("comands where since:7d");
    assert!(
        e.suggestion().is_some_and(|s| s.contains("commands")),
        "{e:?}"
    );
    let e = err("comands");
    assert_eq!(
        e.kind,
        QueryErrorKind::Language(query_language::ErrorKind::NotAQuery),
        "{e}"
    );
    assert_eq!(e.suggestion(), Some("commands"), "{e}");
    assert_eq!(q("commands").source.alias().unwrap().name, "commands");
    assert!(matches!(q(r#""comands""#).filter, Some(Expr::Words(_))));
    assert!(matches!(
        q("events where comands").filter,
        Some(Expr::Words(_))
    ));
}

#[devkit::test]
fn projected_sets_require_matching_types_in_the_product_catalog() {
    let context = ctx();
    let catalog = syntax::catalog(&context);
    for operator in ["union", "intersect", "except", "diff"] {
        let incompatible =
            format!("events | fields id | {operator} (events | fields text(id) as id)");
        // Shared semantics: `intersect` and `except` over the same row
        // domain compare row identities whatever each side projects; projected
        // `union` and `diff` operands need the same names and declared types.
        if matches!(operator, "intersect" | "except") {
            let parsed = syntax::parse(&incompatible, &context).unwrap();
            query_language::bind::bind(&parsed, catalog).unwrap();
            continue;
        }
        let error = syntax::parse(&incompatible, &context).unwrap_err();
        assert!(error.message.contains("same projected fields and types"));
        let compatible =
            format!("events | fields text(id) as id | {operator} (events | fields text(id) as id)");
        let parsed = syntax::parse(&compatible, &context).unwrap();
        query_language::bind::bind(&parsed, catalog).unwrap();
    }
}

#[devkit::test]
fn table_with_filter_and_clauses() {
    let query =
        q("commands where exit_code != 0 AND cwd ^ /src/tide | sort by when desc | limit 20");
    assert_eq!(query.source.alias().unwrap().name, "commands");
    let Some(Expr::And(terms)) = &query.filter else {
        panic!()
    };
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Field(field)), op: Op::Ne, rhs: Value::Text(value) }
        if field.name == "exit_code" && field.ty == FieldType::Integer && value == "0"
    )));
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Field(field)), op: Op::Prefix, rhs: Value::Text(path) }
        if field.name == "cwd" && path == "/src/tide"
    )));
    assert_eq!(query.stages.len(), 2);
    assert!(matches!(&query.stages[0], Stage::Sort(k) if k[0].descending));
    assert_eq!(query.stages[1], Stage::Limit(20));
}

#[devkit::test]
fn a_star_in_a_source_name_needs_a_pattern_or_quotes() {
    let text = "events where source:terminal.*";
    let error = err(text);
    assert_eq!(
        error.suggestion(),
        Some(r#"events where source ^ "terminal.""#)
    );
    q(error.suggestion().unwrap());
    let recall = "recall mark 2 where source:terminal.*";
    let error = template_err(recall);
    assert_eq!(error.at, recall.find("source"));
    assert_eq!(
        error.suggestion(),
        Some(r#"recall mark 2 where source ^ "terminal.""#)
    );
    parse_query(error.suggestion().unwrap());
    let query = q(r#"events where source:"terminal.*""#);
    assert!(matches!(
        query.filter,
        Some(Expr::Compare { op: Op::Eq, rhs: Value::Text(ref g), .. }) if g == "terminal.*"
    ));
}

#[devkit::test]
fn every_catalog_field_states_what_an_unquoted_star_does() {
    use query_language::catalog::FieldKind as K;
    let context = ctx();
    let mut failures = Vec::new();
    let mut payload = (0, 0);
    for unit in &syntax::catalog(&context).units {
        for field in &unit.fields {
            let name = field.name.as_str();
            // The other units offer the same paths, but refuse those their
            // kinds do not declare, with a star or without one.
            if name.starts_with("payload.") && unit.name != "events" {
                continue;
            }
            for star in ["pre*", "pre*fix"] {
                let input = format!("{} where {name}:{star}", unit.name);
                let inner = star.trim_matches('*');
                let middle = inner.contains('*');
                let glob = Some(format!("glob({name}, \"{star}\") = true"));
                let result = syntax::parse(&input, &context);
                let suggestion = result.as_ref().err().and_then(|error| error.suggestion());
                let ambiguous = result
                    .as_ref()
                    .is_err_and(|error| error.to_string().contains("is ambiguous"));
                let expected = match &field.kind {
                    _ if !field.values.is_empty() => {
                        assert!(!ambiguous, "{input}");
                        continue;
                    }
                    K::Text | K::Substring | K::Words if !middle => {
                        Some(format!("{name} ~ \"{inner}\""))
                    }
                    K::Exact if !middle => Some(format!("{name} ^ \"{inner}\"")),
                    K::Text | K::Substring | K::Words | K::Exact | K::Subtree | K::Reference => {
                        glob
                    }
                    // Either answer is right for a payload path here. The
                    // next test names paths of both sorts.
                    K::Json if name.starts_with("payload.") => {
                        if suggestion.is_some() {
                            payload.0 += 1;
                            glob
                        } else {
                            payload.1 += 1;
                            None
                        }
                    }
                    K::Json | K::List(_) => None,
                    _ => {
                        assert!(!ambiguous, "{input}");
                        continue;
                    }
                }
                .map(|predicate| format!("{} where {predicate}", unit.name));
                if !ambiguous || suggestion != expected.as_deref() {
                    failures.push(format!(
                        "{input}: {ambiguous} {suggestion:?}, not {expected:?}"
                    ));
                } else if let Some(query) = &expected
                    && let Err(why) = bind(query, &context)
                {
                    failures.push(format!("{input} -> {query}: {why}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(payload.0 > 0 && payload.1 > 0, "{payload:?}");
}

#[devkit::test]
fn an_interval_state_is_not_the_record_state_of_its_event() {
    for unit in ["intervals", "now"] {
        q(&format!("{unit} where state = focused"));
        q(&format!("{unit} where state:focused"));
    }
    assert!(
        err("events where state:focused")
            .to_string()
            .contains("is one of")
    );
}

#[devkit::test]
fn a_payload_path_takes_a_pattern_where_every_kind_holds_text() {
    let error = err("events where payload.cwd:feature*");
    assert_eq!(
        error.suggestion(),
        Some(r#"events where glob(payload.cwd, "feature*") = true"#)
    );
    // A command is text in one kind and a list of words in another.
    for path in ["payload.command", "payload.exit_code", "payload", "parents"] {
        let error = err(&format!("events where {path}:feature*"));
        assert!(
            error.to_string().contains("is ambiguous"),
            "{path}: {error}"
        );
        assert_eq!(error.suggestion(), None, "{path}");
    }
}

#[devkit::test]
fn and_binds_tighter_than_or_and_both_bounds_are_kept() {
    let query = q("events where source = a OR source = b AND event_type = c");
    let Some(Expr::Or(branches)) = &query.filter else {
        panic!("or at the top")
    };
    assert!(branches.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Field(field)), op: Op::Eq, rhs: Value::Text(value) }
        if field.name == "source" && value == "a"
    )));
    let grouped = branches
        .iter()
        .find_map(|term| match term {
            Expr::And(items) => Some(items),
            _ => None,
        })
        .expect("the AND branch stays grouped under OR");
    assert!(grouped.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Field(field)), op: Op::Eq, rhs: Value::Text(value) }
        if field.name == "source" && value == "b"
    )));
    assert!(grouped.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Field(field)), op: Op::Eq, rhs: Value::Text(value) }
        if field.name == "event_type" && value == "c"
    )));
    // Two time bounds are both required.
    let query = q("events where when > 2026-09-01 AND when < 2026-09-10");
    assert!(matches!(query.filter, Some(Expr::And(..))));
}

#[devkit::test]
fn unknown_fields_are_refused_listing_the_fields() {
    let e = err("commands where exit_cod = 0");
    assert!(e.message.contains("exit_code"), "{e}");
    assert!(e.at.is_some());
}

#[devkit::test]
fn closed_sets_refuse_outside_values_naming_where_they_belong() {
    let e = err("runs where status = newer_reading");
    assert!(e.message.contains("archive.reason"), "{e}");
}

#[devkit::test]
fn every_written_archive_reason_can_be_asked_for() {
    for reason in <sinex_model::ArchiveReason as sinex_model::DbCheck>::VALUES {
        q(&format!("archive where reason = {reason}"));
    }
    err("archive where reason = unknown_reason");
}

#[devkit::test]
fn times_resolve_once_against_the_context() {
    // since 7d is [now - 7d, ...).
    let query = q("events where since:7d");
    let Some(Expr::Compare {
        rhs: Value::Time(t),
        op: Op::Ge,
        ..
    }) = query.filter.as_ref()
    else {
        panic!("{query:?}")
    };
    assert_eq!(*t, ts("2026-09-07T10:00:00Z"));
    // A date is the start of its logical day in the zone: 04:00 Warsaw.
    let query = q("events where when >= 2026-09-14");
    assert!(matches!(
        query.filter,
        Some(Expr::Compare { rhs: Value::Time(t), .. }) if t == ts("2026-09-14T02:00:00Z")
    ));
    // A date with a clock time is one instant.
    let query = q("events where when >= 2026-09-14 14:05");
    assert!(matches!(
        query.filter,
        Some(Expr::Compare { rhs: Value::Time(t), .. }) if t == ts("2026-09-14T12:05:00Z")
    ));
}

#[devkit::test]
fn ranges_are_half_open_logical_days() {
    let query = q("events where when in yesterday");
    let Some(Expr::Within { from, to, .. }) = query.filter else {
        panic!()
    };
    assert_eq!(from, ts("2026-09-13T02:00:00Z"));
    assert_eq!(to, ts("2026-09-14T02:00:00Z"));
    let query = q("events where when in last 7d");
    let Some(Expr::Within { from, to, .. }) = query.filter else {
        panic!()
    };
    assert_eq!(to, ts("2026-09-14T10:00:00Z"));
    assert_eq!(to.duration_since(from).as_secs(), 7 * 86_400);
    let query = q("events where when in 2026-08");
    let Some(Expr::Within { from, .. }) = query.filter else {
        panic!()
    };
    assert_eq!(from, ts("2026-08-01T02:00:00Z"));
}

#[devkit::test]
fn a_bare_duration_with_an_ordering_is_refused() {
    let e = err("events where when > 7d");
    assert!(
        e.message.contains("a bare duration is not a time instant"),
        "{e}"
    );
    assert_eq!(
        e.kind,
        QueryErrorKind::Language(query_language::ErrorKind::BadValue)
    );
    assert!(
        e.suggestion()
            .is_some_and(|s| s.contains("when in last 7d")),
        "{e:?}"
    );
}

#[devkit::test]
fn payload_paths_use_their_schema_types() {
    let query = q("events where payload.exit_code > 0 AND payload.url ~ github");
    let Some(Expr::And(terms)) = &query.filter else {
        panic!()
    };
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Payload { path, ty: FieldType::Integer }), op: Op::Gt, rhs: Value::Text(value) }
        if path == &["exit_code"] && value == "0"
    )));
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Payload { path, ty: FieldType::Text }), op: Op::Contains, rhs: Value::Text(value) }
        if path == &["url"] && value == "github"
    )));
    let text = "materials where payload.x = 1";
    let error = err(text);
    assert!(
        error
            .message
            .contains("unknown field `payload.x` on `materials`"),
        "{error}"
    );
    assert_eq!(error.at, text.find("payload.x"));
}

#[devkit::test]
fn lists_and_exists() {
    let query =
        q("events where event_type = (command.executed |command.imported) AND NOT material:known");
    let Some(Expr::And(terms)) = &query.filter else {
        panic!()
    };
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Field(FieldRef::Field(field)), op: Op::Eq, rhs: Value::List(values) }
        if field.name == "event_type" && values == &[Value::Text("command.executed".into()), Value::Text("command.imported".into())]
    )));
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Not(inner) if matches!(&**inner, Expr::Exists(Operand::Field(FieldRef::Field(field))) if field.name == "material")
    )));
}

#[devkit::test]
fn time_functions_and_differences() {
    let query = q("events where hour(when) >= 1 AND weekday(when) = Saturday AND seen - when > 1d");
    fn terms(expr: &Expr) -> Vec<&Expr> {
        match expr {
            Expr::And(items) => items.iter().flat_map(terms).collect(),
            _ => vec![expr],
        }
    }
    let filter = query.filter.unwrap();
    let terms = terms(&filter);
    assert_eq!(terms.len(), 3);
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::Arithmetic { operator: query_language::ast::Arithmetic::Subtract, left, right, .. }, op: Op::Gt, rhs: Value::Text(seconds) }
        if matches!(&**left, Operand::Field(FieldRef::Field(a)) if a.name == "seen") && matches!(&**right, Operand::Field(FieldRef::Field(b)) if b.name == "when") && seconds == "86400"
    )));
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::TimeFn(TimeFn::Hour, FieldRef::Field(field)), op: Op::Ge, rhs: Value::Integer(1) }
        if field.name == "when"
    )));
    assert!(terms.iter().any(|term| matches!(term,
        Expr::Compare { lhs: Operand::TimeFn(TimeFn::Weekday, FieldRef::Field(field)), op: Op::Eq, rhs: Value::Text(day) }
        if field.name == "when" && day == "sat"
    )));
}

#[devkit::test]
fn joins_take_an_inner_relation_and_expose_its_matched_schema() {
    let query = q(
        r#"events where source != terminal.* | join near (commands where command ~ "cargo test") within 5m"#,
    );
    let Some(Stage::Join(join)) = query.stages.first() else {
        panic!("pair join")
    };
    assert!(matches!(
        join.on,
        JoinOn::Order {
            relation: JoinKind::Near,
            within_secs: Some(ref seconds),
            at: TimePoint::When
        } if seconds=="300"
    ));
    assert_eq!(join.inner.source.alias().unwrap().name, "commands");
    let query = q("commands | join during (intervals where state = present)");
    assert!(
        matches!(query.stages.first(), Some(Stage::Join(join)) if matches!(join.on, JoinOn::Order { relation: JoinKind::During, .. }))
    );
    // Span membership can be unbounded; proximity requires an explicit distance.
    let query = q("events | join during (commands)");
    assert!(
        matches!(query.stages.first(), Some(Stage::Join(join)) if matches!(join.on, JoinOn::Order { within_secs: None, .. }))
    );
    assert!(
        err("events | join near (commands)")
            .message
            .contains("distance")
    );
    let query = q(
        "events | join near (commands | fields id, exit_code) within 5m | fields when, match.id, match.exit_code | sort by match.exit_code",
    );
    let Stage::Fields(columns) = &query.stages[1] else {
        panic!("projection")
    };
    assert_eq!(
        columns.iter().map(Operand::column).collect::<Vec<_>>(),
        ["when", "match.id", "match.exit_code"]
    );
    assert!(
        matches!(columns[1].unnamed(), Operand::Field(FieldRef::Output(column)) if column.field_type() == FieldType::Id)
    );
    assert!(
        err("events | join near (commands | fields command) within 5m | fields match.id")
            .message
            .contains("match.id")
    );
}

#[devkit::test]
fn grouping_makes_a_relation_of_groups() {
    let query =
        q("commands | group by cwd | count | where count > 1 | sort by count desc | limit 5");
    assert!(matches!(&query.stages[0], Stage::Group(g) if g.keys.len() == 1));
    assert!(
        matches!(&query.stages[1], Stage::Where(Expr::Compare { lhs: Operand::Field(FieldRef::Output(c)), .. }) if c.name() == "count" && c.field_type() == FieldType::Integer)
    );
    // After grouping, row fields are gone.
    assert!(
        err("commands | group by cwd | where exit_code = 0")
            .message
            .contains("grouped")
    );
    let query = q("commands | group by day(when) | agg sum(duration)");
    assert!(
        matches!(&query.stages[0], Stage::Group(g) if g.aggregates[0].column() == "sum_duration")
    );
    assert!(
        err("commands | group by cwd | fill")
            .message
            .contains("time bucket")
    );
    let query = q("commands | count");
    assert!(matches!(&query.stages[0], Stage::Group(g) if g.keys.is_empty()));
}

#[devkit::test]
fn as_of_takes_a_time_or_a_commit_position() {
    let query = q("commands where when > 2026-02-01 | as of 2026-03-01");
    assert!(matches!(
        query.stages.last(),
        Some(Stage::AsOf(AsOf::Time(_)))
    ));
    let query = q("events | as of seq 42");
    assert_eq!(query.stages.last(), Some(&Stage::AsOf(AsOf::Seq(42))));
}

#[devkit::test]
fn walks_and_references() {
    let id = "0190a0b0-0000-7000-8000-000000000001";
    let query = parse_query(&format!("trace sinex:ev/{id}"));
    assert!(matches!(
        query.source,
        Source::Walk {
            walk: Walk::Trace,
            reference: Reference::Event(_)
        }
    ));
    let query = parse_query(&format!("descendants {id}"));
    assert!(matches!(
        query.source,
        Source::Walk {
            walk: Walk::Descendants,
            ..
        }
    ));
    let r = parse_reference(&format!("sinex:record/{id}/120/command.executed/0")).unwrap();
    assert!(matches!(
        r,
        Reference::Record {
            offset: 120,
            output: Some(0),
            ..
        }
    ));
    let r = parse_reference("sinex:key/terminal.atuin/command.executed/a/b").unwrap();
    assert!(matches!(r, Reference::Key { ref key, .. } if key == "a/b"));
    assert!(parse_reference("sinex:at/2026-09-14/session").is_err());
}

/// A source record key may hold any text, including the grammar's own `@`,
/// `#` and `%`: printed through the shared grammar it parses back unchanged.
#[devkit::test]
fn key_citations_escape_the_grammar_and_parse_back() {
    for key in ["<a1@mail.example>", "thread#7/50% done", "plain"] {
        let printed = citation("key", &format!("mail.imap/mail.message/{key}"));
        assert_eq!(
            parse_reference(&printed).unwrap(),
            Reference::Key {
                source: "mail.imap".into(),
                event_type: "mail.message".into(),
                key: key.into(),
            },
            "{printed}"
        );
    }
    assert!(parse_reference("polylogue:session/claude-code:abc").is_err());
    assert!(parse_reference("sinex:ev/0190a1b2-0000-7000-8000-000000000000@2").is_err());
}

#[devkit::test]
fn recall_windows() {
    let query = parse_query("recall 2026-03-02 14:05 ±20m");
    let Source::Recall { from, to } = query.source else {
        panic!()
    };
    assert_eq!(from, ts("2026-03-02T12:45:00Z"));
    assert_eq!(to, ts("2026-03-02T13:25:00Z"));
    let query = parse_query("recall yesterday");
    let Source::Recall { from, .. } = query.source else {
        panic!()
    };
    assert_eq!(from, ts("2026-09-13T02:00:00Z"));
    // docs/recall.md: a moment has a radius, "default ±15 min".
    let query = parse_query("recall");
    let Source::Recall { from, to } = query.source else {
        panic!()
    };
    assert_eq!(to.duration_since(from).as_secs(), 1800);
    assert!(matches!(
        parse_query("recall latest").source,
        Source::RecallLast { filter: None }
    ));
    assert!(matches!(
        parse_query("recall mark").source,
        Source::RecallMark { number: 1, .. }
    ));
}

#[devkit::test]
fn reserved_words_must_be_quoted_to_search() {
    let error = err("offset algorithm");
    assert!(error.message.contains("`offset` is a field"), "{error}");
    assert_eq!(error.at, Some(0));
    assert!(q(r#""offset" algorithm"#).ranked);
}

#[devkit::test]
fn reads_back_as_a_sentence() {
    let s = read_as(
        &q("commands where exit_code != 0 | sort by when desc | limit 5"),
        &jiff::tz::TimeZone::UTC,
    );
    assert_eq!(
        s,
        "commands, each once however many shells saw it where exit code is not 0, sorted by time it happened descending, the first 5, as currently recorded"
    );
    let s = read_as(&q("tide"), &jiff::tz::TimeZone::UTC);
    assert!(s.contains("most relevant first"), "{s}");
}

#[devkit::test]
fn an_unknown_field_fails_as_unknown_field_with_a_caret_under_it() {
    let text = "commands where exit_cod = 0";
    let failure = err(text).failure(text);
    assert_eq!(failure.kind, command_surface::FailureKind::UnknownField);
    assert_eq!(failure.position.map(|span| span.offset), Some(15));
    let caret = failure.caret().unwrap();
    assert!(
        caret.ends_with(&format!("\n{}^^^^^^^^", " ".repeat(15))),
        "{caret}"
    );
}

#[devkit::test]
fn every_field_name_is_unique_within_its_table() {
    for table in Table::ALL {
        let mut names: Vec<&str> = table.fields().iter().map(|f| f.name).collect();
        names.sort_unstable();
        let before = names.len();
        names.dedup();
        assert_eq!(before, names.len(), "{}", table.name());
        for d in table.default_fields() {
            assert!(table.field(d).is_some(), "{}: default {d}", table.name());
        }
        assert!(table.field(table.main_time()).is_some());
    }
}

mod sessions;

#[devkit::test]
fn every_alias_reads_registered_event_types() {
    for alias in ALIASES {
        for kind in alias.kinds {
            assert!(
                sinex_model::event_types::find(kind).is_some(),
                "{} reads {kind}, which no type declares",
                alias.name
            );
        }
    }
}

mod gaps;

#[devkit::test]
fn record_citations_preserve_wide_unsigned_output_ordinals() {
    let material = uuid::Uuid::nil();
    for output in [
        0,
        32_768,
        65_536,
        u64::try_from(i64::MAX).unwrap(),
        u64::MAX,
    ] {
        let citation = format!("sinex:record/{material}/120/command.imported/{output}");
        assert!(matches!(parse_reference(&citation).unwrap(),
            Reference::Record {offset:120, output:Some(actual),..} if actual==output));
    }
    for output in ["-1", "18446744073709551616"] {
        assert!(
            parse_reference(&format!(
                "sinex:record/{material}/120/command.imported/{output}"
            ))
            .is_err()
        );
    }
}

#[devkit::test]
fn shared_until_dates_and_explicit_comparisons_keep_distinct_boundaries() {
    let until = q("events where until:2026-09-14");
    let before = q("events where when < 2026-09-14");
    let get = |q: Plan| match q.filter.or_else(|| {
        q.stages.into_iter().find_map(|s| {
            if let Stage::Where(e) = s {
                Some(e)
            } else {
                None
            }
        })
    }) {
        Some(Expr::Compare {
            op: Op::Lt,
            rhs: Value::Time(t),
            ..
        }) => t,
        _ => panic!("exclusive upper time bound"),
    };
    assert_eq!(get(until), ts("2026-09-15T02:00:00Z"));
    assert_eq!(get(before), ts("2026-09-14T02:00:00Z"));
    assert_eq!(
        get(q("events where until:2026-09-14T10:00:00Z")),
        ts("2026-09-14T10:00:01Z")
    );
    assert_eq!(
        get(q("events where until:2026-09-14T10:00:00.000Z")),
        ts("2026-09-14T10:00:00Z")
    );
}
#[devkit::test]
fn shared_similarity_directives_cannot_change_filter_membership() {
    let id = "00000000-0000-0000-0000-000000000001";
    let query = q(&format!(
        "events where source = synthetic AND similar:sinex:ev/{id}"
    ));
    assert!(query.ranked);
    assert_eq!(
        query.similar_reference().unwrap(),
        Some(id.parse().unwrap())
    );
    for text in [
        format!("events where source = synthetic OR similar:sinex:ev/{id}"),
        format!("events where NOT similar:sinex:ev/{id}"),
        "events where similar:unprovided-text".into(),
    ] {
        assert!(bind(&text, &ctx()).is_err(), "{text}");
    }
}

#[devkit::test]
fn shared_repeated_groups_bind_aggregates_to_their_incoming_relation() {
    let query = q("events | group by source | count | group by count | agg sum(count)");
    let Stage::Group(group) = &query.stages[1] else {
        panic!("second group")
    };
    assert!(
        matches!(&group.aggregates[0].argument,Some(Operand::Field(FieldRef::Output(column))) if column.name()=="count" && column.field_type()==FieldType::Integer)
    );
}

#[devkit::test]
fn shared_match_unknown_and_any_keep_their_explicit_predicate_meanings() {
    assert!(matches!(
        q("events where when:unknown").filter,
        Some(Expr::Not(_))
    ));
    assert!(matches!(
        q("events where when:*").filter,
        Some(Expr::Truth {
            value: query_language::semantics::Truth::True,
            ..
        })
    ));
    assert!(matches!(
        q("events where when = unknown").filter,
        Some(Expr::Compare {
            rhs: Value::Unknown,
            ..
        })
    ));
}

#[devkit::test]
fn scalar_quotes_preserve_exact_identifiers_and_literal_payload_operators() {
    for text in [
        "events where source = terminal.*",
        "events where source = \"terminal.*\"",
        "events where event_type = metric.*",
        "events where event_type = \"metric.*\"",
    ] {
        assert!(
            matches!(
                q(text).filter,
                Some(Expr::Compare {
                    rhs: Value::Text(_),
                    ..
                })
            ),
            "{text}"
        );
    }
    for text in [
        "events where payload.note = alpha*beta",
        "events where payload.note = \"alpha*beta\"",
        "events where payload.note != alpha*beta",
        "events where payload.note ~ alpha*beta",
        "events where payload.note ^ alpha*beta",
    ] {
        assert!(
            matches!(q(text).filter, Some(Expr::Compare {rhs:Value::Text(ref value), ..}) if value == "alpha*beta"),
            "{text}"
        );
    }
    for text in [
        "commands where payload.exit_code = 42",
        "commands where payload.exit_code = \"42\"",
    ] {
        assert!(
            matches!(
                q(text).filter,
                Some(Expr::Compare {
                    rhs: Value::Text(ref value),
                    ..
                }) if value == "42"
            ),
            "{text}"
        );
    }
}

#[devkit::test]
fn numeric_looking_payload_text_keeps_its_literal_spelling() {
    for value in ["001", "1.00", "-0.0"] {
        for literal in [value.to_string(), format!("\"{value}\"")] {
            let text = format!("events where payload.note = {literal}");
            assert!(
                matches!(q(&text).filter,
                    Some(Expr::Compare { rhs: Value::Text(ref actual), .. }) if actual == value
                ),
                "{text}"
            );
        }
    }
}

mod literals;

#[devkit::test]
fn curation_fields_bind_without_shadowing_core_fields() {
    let curation = Alias::from_name("curation").unwrap();
    for field in curation.fields {
        assert!(
            Table::Events.field(field.name).is_none(),
            "curation.{} is also a core event field",
            field.name
        );
    }
    q("curation where value_origin = imported");
    q("curation where name = favourites AND kind = collection");
    // `origin` stays the core field: material or derived.
    q("curation where origin = material");
    assert!(
        err("curation where origin = imported")
            .message
            .contains("origin")
    );
}

mod expressions;
mod requirements;

mod depth {
    use super::*;

    #[devkit::test]
    fn deeply_nested_negations_bind_and_read_back_without_overflowing_the_stack() {
        let text = format!("events where {}source = 'synthetic'", "NOT ".repeat(20_000));
        let query = q(&text);
        assert!(read_as(&query, &jiff::tz::TimeZone::UTC).contains("not ("));
    }

    #[devkit::test]
    fn deeply_nested_parentheses_bind_without_overflowing_the_stack() {
        let depth = 3_000;
        let text = format!(
            "events where {}source = 'synthetic'{}",
            "(".repeat(depth),
            ")".repeat(depth)
        );
        assert!(read_as(&q(&text), &jiff::tz::TimeZone::UTC).contains("synthetic"));
    }

    #[devkit::test]
    fn a_small_stack_checks_and_renders_nested_scalar_operands() {
        let context = ctx();
        QueryCatalog::bundled();
        small_stack(move || {
            let depth = 1_000;
            let arithmetic = format!(
                "commands | fields {}exit_code as total",
                "exit_code + ".repeat(depth)
            );
            let absolute = format!(
                "commands | fields {}exit_code{} as total",
                "abs(".repeat(depth),
                ")".repeat(depth),
            );
            for (text, marker, kind) in [
                (
                    arithmetic,
                    " + ",
                    query_language::catalog::FieldKind::Integer,
                ),
                (
                    absolute,
                    "the magnitude of ",
                    query_language::catalog::FieldKind::Integer,
                ),
            ] {
                let query = bind(&text, &context).unwrap();
                assert_eq!(query.clone(), query);
                let [Stage::Fields(fields)] = query.stages.as_slice() else {
                    panic!("expected a projection");
                };
                let [field] = fields.as_slice() else {
                    panic!("expected one field");
                };
                assert_eq!(field.field_type().unwrap(), FieldType::Integer);
                assert_eq!(field.kind(), kind);
                let unnamed = field.unnamed();
                if marker == " + " {
                    assert_eq!(unnamed.name().matches(" + ").count(), depth);
                    assert_eq!(unnamed.column().matches("_plus_").count(), depth);
                } else {
                    assert_eq!(unnamed.name().matches("abs(").count(), depth);
                    assert_eq!(unnamed.column(), "abs");
                }
                let mut found = 0;
                field.visit_fields(&mut |field| {
                    assert_eq!(field.name(), "exit_code");
                    found += 1;
                });
                assert_eq!(found, if marker == " + " { depth + 1 } else { 1 });
                assert_eq!(
                    read_as(&query, &jiff::tz::TimeZone::UTC)
                        .matches(marker)
                        .count(),
                    depth,
                );
                drop(query);
            }
        });
    }

    #[devkit::test]
    fn a_small_stack_validates_and_expands_a_saved_nested_filter() {
        let context = ctx();
        QueryCatalog::bundled();
        small_stack(move || {
            let depth = 2_000;
            let saved = saved::from_text(
                "deep".into(),
                format!("events where {}source = $name", "NOT ".repeat(depth)),
                vec![saved::parameter("name:text").unwrap()],
                &context,
            )
            .unwrap();
            saved::validate(&saved, &context).unwrap();
            let identity = template::identity(&saved.template).unwrap();
            let mut condition = &identity["relation"]["source"]["condition"];
            for _ in 0..depth {
                assert!(condition.get("span").is_none());
                assert_eq!(condition["kind"]["kind"], "not");
                condition = &condition["kind"]["condition"];
            }
            assert_eq!(condition["kind"]["kind"], "compare");
            assert!(condition.get("span").is_none());
            query_language::depth::json::drop(identity);
            let query = saved::bind_saved(
                "query:deep(name=synthetic)",
                &context,
                &std::collections::BTreeMap::from([("deep".into(), saved)]),
            )
            .unwrap();
            let description = read_as(&query, &jiff::tz::TimeZone::UTC);
            assert_eq!(description.matches("not (").count(), depth);
            assert!(description.contains("synthetic"));
            drop(query);
        });
    }

    #[devkit::test]
    fn nested_kind_predicates_keep_unknown_names_without_widening_payload_types() {
        let left = (0..256)
            .map(|i| format!("(event_type = synthetic.kind{i} OR "))
            .collect::<String>();
        let text = format!(
            "events where {left}event_type = command.executed{} | fields payload.exit_code",
            ")".repeat(256),
        );
        let query = q(&text);
        assert!(read_as(&query, &jiff::tz::TimeZone::UTC).contains("synthetic.kind255"));
        let [Stage::Fields(fields)] = query.stages.as_slice() else {
            panic!("expected a projection");
        };
        assert_eq!(fields[0].field_type().unwrap(), FieldType::Integer);
    }

    fn small_stack(f: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }

    #[devkit::test]
    fn a_small_stack_binds_and_reads_nested_boolean_conditions() {
        let context = ctx();
        QueryCatalog::bundled();
        small_stack(move || {
            let negated = format!("events where {}synthetic", "NOT ".repeat(1_000));
            let nested = format!(
                "events where {}source = synthetic{}",
                "(source = other OR (source = other AND ".repeat(1_000),
                "))".repeat(1_000)
            );
            for (text, search_text) in [(negated, true), (nested, false)] {
                let query = bind(&text, &context).unwrap();
                assert!(!query.ranked);
                assert_eq!(query.read_dependencies(true).search_text, search_text);
                assert_eq!(query.retained_dependencies(true).search_text, search_text);
                assert_eq!(query.clone(), query);
                assert!(format!("{query:?}").contains("synthetic"));
                assert!(read_as(&query, &jiff::tz::TimeZone::UTC).contains("synthetic"));
                drop(query);
            }
        });
    }

    #[devkit::test]
    fn a_long_chain_of_conditions_binds_reads_back_and_drops() {
        let text = format!(
            "events where {}",
            (0..20_000)
                .map(|i| format!("source = 's{i}'"))
                .collect::<Vec<_>>()
                .join(" AND ")
        );
        let query = q(&text);
        let Some(Expr::And(terms)) = &query.filter else {
            panic!("expected a conjunction");
        };
        assert_eq!(terms.len(), 20_000);
        let mut fields = 0;
        query.visit_fields(&mut |_| fields += 1);
        assert_eq!(fields, terms.len());
        assert_eq!(query.clone(), query);
        assert!(format!("{query:?}").contains("s19999"));
        assert!(read_as(&query, &jiff::tz::TimeZone::UTC).contains("s19999"));
        drop(query);
    }
}

#[test]
fn fixed_source_query_matches_bound_query() {
    assert_eq!(
        Plan::sources(),
        bind("sources | sort by binding", &ctx()).unwrap()
    );
}
