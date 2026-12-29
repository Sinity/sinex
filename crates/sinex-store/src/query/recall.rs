//! Recall selects its shell session through the same compiler and commit view
//! as other queries. Its bounds describe recorded extent, not a known end.
use super::signals::{Purpose, Scope, check_sql};
use super::*;
use sinex_query::{Alias, Op, SortBy, SortKey, Value};

pub(super) enum Selection {
    Window {
        from: jiff::Timestamp,
        to: jiff::Timestamp,
        inclusive: bool,
        session: Option<Json>,
    },
    NoKnownSession,
    NoKnownMark,
}

pub(super) async fn select(
    conn: &mut PgConnection,
    source: &Source,
    ctx: &Context,
    seq: i64,
    scope: Option<Scope>,
) -> Result<Selection> {
    match source {
        Source::Recall { from, to } => Ok(Selection::Window {
            from: *from,
            to: *to,
            inclusive: false,
            session: None,
        }),
        Source::RecallLast { filter } => {
            let (sql, params) = latest(conn, filter.clone(), ctx, seq, scope)
                .await?
                .render();
            let Some(session) = sql::bind_scalar(sqlx::query_scalar::<_, Json>(&sql), params)
                .fetch_optional(conn)
                .await?
            else {
                return Ok(Selection::NoKnownSession);
            };
            let time = |field: &str| -> Result<jiff::Timestamp> {
                session[field]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| {
                        Error::Invalid(
                            "the selected shell session's times are unavailable to this caller"
                                .into(),
                        )
                    })
            };
            Ok(Selection::Window {
                from: time("start")?,
                to: time("observed_until")?,
                inclusive: true,
                session: Some(session),
            })
        }
        Source::RecallMark { number, window } => {
            let offset = mark_offset(*number)?;
            let mark = sqlx::query_scalar!(
                r#"SELECT jsonb_build_object('id',id,'source',source,'event_type',event_type,'key',equivalence_key,'material',material_id,'offset',record_offset,'output',output_index,'when',ts_orig,'payload',payload) AS "row!"
                FROM core.visible_events WHERE event_type=$3 AND ts_orig IS NOT NULL
                AND payload IS NOT NULL AND NOT payload ? 'withheld'
                AND commit_seq <= $1 AND NOT audit.is_archived_at(id,$1)
                ORDER BY ts_orig DESC, id DESC OFFSET $2 LIMIT 1"#,
                seq,
                offset,
                <sinex_model::event_types::query::Mark as sinex_model::EventPayload>::EVENT_TYPE
            )
            .fetch_optional(&mut *conn)
            .await?;
            let Some(mark) = mark else {
                return Ok(Selection::NoKnownMark);
            };
            let at: jiff::Timestamp = mark["when"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| Error::Invalid("mark time is unavailable".into()))?;
            let width = jiff::SignedDuration::from_secs_f64(*window);
            let from = at
                .checked_sub(width)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            let to = at
                .checked_add(width)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            Ok(Selection::Window {
                from,
                to,
                inclusive: false,
                session: Some(serde_json::json!({"mark":mark})),
            })
        }
        _ => unreachable!("recall reader takes a recall source"),
    }
}

impl Selection {
    pub(super) fn filter(&self) -> Expr {
        let when = || {
            Operand::Field(FieldRef::Field(
                Table::Events.field("when").expect("when declared"),
            ))
        };
        match self {
            Self::NoKnownSession | Self::NoKnownMark => {
                // An empty input relation still runs the caller's stages,
                // including count, fields and grouping.
                let known = Expr::Exists(when());
                Expr::And(vec![known.clone(), Expr::Not(Box::new(known))])
            }
            Self::Window {
                from,
                to,
                inclusive: true,
                ..
            } => Expr::Or(vec![
                observed_window(*from, *to),
                Expr::Overlaps {
                    from: *from,
                    to: Some(*to),
                },
            ]),
            Self::Window { from, to, .. } => Expr::Or(vec![
                Expr::Within {
                    lhs: when(),
                    from: *from,
                    to: *to,
                },
                Expr::Overlaps {
                    from: *from,
                    to: Some(*to),
                },
            ]),
        }
    }

    pub(super) async fn account(
        &self,
        conn: &mut PgConnection,
        seq: i64,
        rows: &Plan,
        ctx: &Context,
    ) -> Result<(Json, std::collections::BTreeSet<String>)> {
        match self {
            Self::NoKnownMark => Ok((
                serde_json::json!({"mark":null,"status":"no_known_moment_mark","reason":"No visible moment mark matches this number."}),
                Default::default(),
            )),
            Self::NoKnownSession => Ok((
                serde_json::json!({
                    "session": null, "status": "no_known_timed_shell_session",
                    "reason": "No matching timed shell session; untimed observations or pending derivations may still exist."
                }),
                Default::default(),
            )),
            Self::Window {
                from,
                to,
                inclusive,
                session,
            } => {
                let (mut account, present) =
                    walk::recall_summary(conn, *from, *to, seq, *inclusive, rows, ctx).await?;
                if let Some(session) = session {
                    if let Some(mark) = session.get("mark") {
                        account["mark"] = mark.clone();
                        account["links"] = mark_links(conn, mark, *from, seq).await?;
                    } else {
                        account["session"] =
                            serde_json::json!({"bounds":"recorded_commands","row":session});
                    }
                }
                account["citation"] = serde_json::json!(format!("sinex:window/{from}/{to}"));
                Ok((account, present))
            }
        }
    }
}

/// Current source policy and liveness over a time span are different facts.
/// Only continuous observation of the entire span can establish quiet.
pub(super) async fn explain_absences(
    conn: &mut PgConnection,
    present: &std::collections::BTreeSet<String>,
    coverage: &mut sinex_model::query_reply::CoverageFacet,
    seq: i64,
    ctx: &Context,
    scope: &sinex_query::CoverageScope,
) -> Result<()> {
    use sinex_model::query_reply::{Absence, WindowCoverage as State};
    use sinex_model::{DbCheck, SourceState};
    #[derive(sqlx::FromRow)]
    struct Health {
        name: String,
        state: String,
        reason: Option<String>,
        outside: bool,
    }
    let source = super::source_views::current(ctx)
        .replace("{t}", "s")
        .replace("{now}", "$1::text");
    let sql = format!("SELECT name, state, reason,
        coalesce(last_event < $2::text::timestamptz OR first_event >= $3::text::timestamptz, false) AS outside FROM {source}");
    let states = sqlx::query_as::<_, Health>(&sql)
        .bind(ctx.now.to_string())
        .bind(scope.from.to_string())
        .bind(scope.to.to_string())
        .fetch_all(conn)
        .await?;
    let current: std::collections::BTreeMap<_, _> =
        states.iter().map(|r| (r.name.as_str(), r)).collect();
    for row in &mut coverage.sources {
        if present.contains(row.source.as_str()) {
            continue;
        }
        let now = current.get(row.source.as_str());
        let (state, reason) = if let Some(gap) = row.gaps.first() {
            (
                State::Gap,
                format!(
                    "recording gap since {} ({})",
                    gap.from.as_deref().unwrap_or("unknown time"),
                    gap.reason
                ),
            )
        } else if row.empty_hours == row.hours && row.hours > 0 && coverage.through == seq {
            (State::Quiet, "recording was live and quiet".into())
        } else if let Some(source) = now
            && let Some(state) =
                SourceState::from_db(&source.state).and_then(|current| match current {
                    SourceState::Excluded => Some(State::Excluded),
                    SourceState::Waiting => Some(State::NotYet),
                    SourceState::Unavailable => Some(State::Unavailable),
                    SourceState::Stalled | SourceState::Capturing | SourceState::Quiet => None,
                })
        {
            (
                state,
                format!(
                    "currently {} ({}), coverage is unknown for this window",
                    source.state,
                    source.reason.as_deref().unwrap_or("reason unavailable")
                ),
            )
        } else if now.is_some_and(|r| r.outside) {
            (
                State::OutsideSpan,
                "recorded times lie outside this window, coverage is unknown".into(),
            )
        } else {
            (State::Unknown, "coverage is unknown".into())
        };
        row.absence = Some(Absence { state, reason });
    }
    Ok(())
}

fn mark_offset(number: u64) -> Result<i64> {
    i64::try_from(number.saturating_sub(1)).map_err(|error| {
        Error::Invalid(format!(
            "mark number is outside the archive's row range: {error}"
        ))
    })
}

/// A dynamic window belongs to the evaluation snapshot. Its selector
/// and the authored event relation can both be checked without reading it.
pub(super) async fn watch_events(
    conn: &mut PgConnection,
    plan: &mut Plan,
    ctx: &Context,
    seq: i64,
    scope: Scope,
) -> Result<()> {
    match (&plan.source, scope.purpose) {
        (Source::Table { .. } | Source::Walk { .. }, _) => return Ok(()),
        (Source::RecallLast { filter }, Purpose::Author) => {
            let sql = latest(conn, filter.clone(), ctx, seq, Some(scope)).await?;
            check_sql(conn, sql).await?;
        }
        (Source::RecallMark { number, .. }, Purpose::Author) => {
            mark_offset(*number)?;
        }
        _ => {
            let window = select(conn, &plan.source, ctx, seq, Some(scope))
                .await?
                .filter();
            plan.filter = Some(match plan.filter.take() {
                Some(filter) => Expr::And(vec![window, filter]),
                None => window,
            });
        }
    }
    plan.source = Source::Table {
        table: Table::Events,
        alias: None,
    };
    Ok(())
}

async fn latest(
    conn: &mut PgConnection,
    filter: Option<Expr>,
    ctx: &Context,
    seq: i64,
    scope: Option<Scope>,
) -> Result<SqlFragment> {
    let alias = Alias::from_name("shell-sessions").expect("shell sessions declared");
    let selector = Plan {
        source: Source::Table {
            table: Table::Events,
            alias: Some(alias),
        },
        filter,
        stages: vec![
            Stage::Sort(vec![SortKey {
                key: SortBy::Operand(Operand::Field(FieldRef::Field(
                    Table::Events.field("when").expect("when declared"),
                ))),
                descending: true,
            }]),
            Stage::Limit(1),
        ],
        ranked: false,
    };
    let compiled = match scope {
        Some(scope) => compile::calendar::compile_watch(conn, ctx, seq, &selector, scope).await?,
        None => super::compile_query(conn, ctx, seq, &selector).await?,
    };
    let select = format!("SELECT {}", compiled.json_object());
    Ok(compiled.project(select))
}

/// A shell session can consist of one point, or end at its last command of
/// unknown duration. Both recorded ends belong to the window.
fn observed_window(from: jiff::Timestamp, to: jiff::Timestamp) -> Expr {
    let when = || {
        Operand::Field(FieldRef::Field(
            Table::Events.field("when").expect("when declared"),
        ))
    };
    Expr::And(vec![
        Expr::Compare {
            lhs: when(),
            op: Op::Ge,
            rhs: Value::Time(from),
        },
        Expr::Compare {
            lhs: when(),
            op: Op::Le,
            rhs: Value::Time(to),
        },
    ])
}

async fn mark_links(
    conn: &mut PgConnection,
    mark: &Json,
    from: jiff::Timestamp,
    seq: i64,
) -> Result<Json> {
    let at = mark["when"]
        .as_str()
        .ok_or_else(|| Error::Invalid("mark time unavailable".into()))?;
    // Timestamp diagnostics can quote private mark content.
    let Ok(at) = at.parse::<jiff::Timestamp>() else {
        return Err(Error::Invalid("mark time invalid".into()));
    };
    let ctx = Context::utc(at);
    let quote = |s: &str| serde_json::to_string(s).expect("strings serialize");
    let mut questions = Vec::new();
    if let Some(host) = mark["payload"]["host"].as_str() {
        questions.push((
            "session",
            format!(
                "shell-sessions where host = {} AND overlaps {at}",
                quote(host)
            ),
        ));
    }
    let mut focus = format!("focus where overlaps {at}");
    for field in ["app", "title"] {
        if let Some(value) = mark["payload"][field].as_str() {
            focus.push_str(&format!(" AND {field} = {}", quote(value)));
        }
    }
    questions.push(("focus", focus));
    if let Some(command) = mark["payload"]["command"].as_str() {
        let mut text = format!(
            "commands where command = {} AND when >= {from} AND when <= {at}",
            quote(command)
        );
        if let Some(cwd) = mark["payload"]["cwd"].as_str() {
            text.push_str(&format!(" AND cwd = {}", quote(cwd)));
        }
        text.push_str(" | sort by when desc | limit 1");
        questions.push(("command", text));
    }
    let mut links = serde_json::Map::new();
    for (name, text) in questions {
        let text = format!("{text} | fields id,event_type,source,key,material,offset,output");
        let query = sinex_query::bind(&text, &ctx).map_err(|e| Error::Invalid(e.message))?;
        let (text, values) = {
            let compiled = super::compile_query(conn, &ctx, seq, &query).await?;
            let select = format!("SELECT {}", compiled.json_object());
            compiled.project(select).render()
        };
        let mut rows: Vec<Json> = super::sql::bind_scalar(sqlx::query_scalar(&text), values)
            .fetch_all(&mut *conn)
            .await?;
        for row in &mut rows {
            row["citation"] = if name == "session" {
                serde_json::json!(format!(
                    "sinex:at/{at}/{}",
                    row["event_type"].as_str().unwrap_or("")
                ))
            } else if let (Some(source), Some(kind), Some(key)) = (
                row["source"].as_str(),
                row["event_type"].as_str(),
                row["key"].as_str(),
            ) {
                serde_json::json!(sinex_query::citation(
                    "key",
                    &format!("{source}/{kind}/{key}")
                ))
            } else {
                serde_json::json!(format!("sinex:ev/{}", row["id"].as_str().unwrap_or("")))
            };
        }
        links.insert(name.into(), Json::Array(rows));
    }
    Ok(Json::Object(links))
}

/// Questions, definitions and presentation products are not activity.
pub(super) fn bookkeeping_types() -> Vec<&'static str> {
    use sinex_model::event_types::{ALL, RecallClass};
    ALL.iter()
        .filter(|kind| kind.recall_class == RecallClass::Presentation)
        .map(|kind| kind.event_type)
        .collect()
}

pub(super) fn input_filter() -> Expr {
    Expr::Not(Box::new(Expr::Compare {
        lhs: Operand::Field(FieldRef::Field(
            Table::Events
                .field("event_type")
                .expect("event type declared"),
        )),
        op: Op::Eq,
        rhs: Value::List(
            bookkeeping_types()
                .iter()
                .map(|kind| Value::Text((*kind).into()))
                .collect(),
        ),
    }))
}

fn record_reference(row: &Json) -> Result<Json> {
    if let (Some(source), Some(kind), Some(key)) = (
        row["source"].as_str(),
        row["event_type"].as_str(),
        row["key"].as_str(),
    ) {
        return Ok(serde_json::json!({"source":source,"event_type":kind,"key":key}));
    }
    if row["material"].is_string() && row["offset"].is_number() {
        return Ok(
            serde_json::json!({"material":row["material"],"offset":row["offset"],"output":row["output"],"event_type":row["event_type"]}),
        );
    }
    row["id"]
        .as_str()
        .map(|id| serde_json::json!({"event":id}))
        .ok_or_else(|| Error::Invalid("selected context has no record coordinates".into()))
}

impl Selection {
    pub(super) fn to_stored(&self, source: &Source) -> Result<Json> {
        Ok(match self {
            Self::NoKnownSession => serde_json::json!({"kind":"no_session"}),
            Self::NoKnownMark => serde_json::json!({"kind":"no_mark"}),
            Self::Window {
                from,
                to,
                inclusive,
                session: None,
            } => {
                serde_json::json!({"kind":"window","from":from.to_string(),"to":to.to_string(),"inclusive":inclusive})
            }
            Self::Window {
                session: Some(row), ..
            } => {
                if let Some(mark) = row.get("mark") {
                    let radius = match source {
                        Source::RecallMark { window, .. } => *window,
                        _ => return Err(Error::Invalid("mark selection has no radius".into())),
                    };
                    serde_json::json!({"kind":"mark","around":record_reference(mark)?,"radius_seconds":radius})
                } else {
                    serde_json::json!({"kind":"session","around":record_reference(row)?})
                }
            }
        })
    }

    pub(super) fn around_ids(&self) -> Vec<uuid::Uuid> {
        let Self::Window {
            session: Some(row), ..
        } = self
        else {
            return vec![];
        };
        let row = row.get("mark").unwrap_or(row);
        row["id"]
            .as_str()
            .and_then(|id| id.parse().ok())
            .into_iter()
            .collect()
    }
}
